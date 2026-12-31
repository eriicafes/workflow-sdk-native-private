//! Stream reads on `http` types.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use ciborium::value::Value;
use http::{StatusCode, Uri, header};
use tokio::sync::mpsc;
use workflow_sdk_rs_core::protocol::client::StreamChunk;
use workflow_sdk_rs_core::protocol::ids::RunId;

use super::server::refuse;
use crate::reader::Pager;
use crate::wire::{self, Failure, Frame, int, join_chunks, map};
use crate::worlds::World;

/// How long a stream read waits for a chunk before it sends a ping.
const PING_INTERVAL: Duration = Duration::from_secs(10);

/// How long the head of a streamed answer waits for its first frames, to go
/// out in one write with them. Written apart, frames that are ready at once
/// would wait, on a connection without `TCP_NODELAY`, until the reader
/// acknowledges the head, which it can put off for 40 ms.
const HEAD_WAIT: Duration = Duration::from_millis(10);

/// Answers `GET <base>/rpc/streams.read?runId=&name=&startIndex=`: the
/// stream's chunks from `startIndex`, negative to count back from its end,
/// in frames as they arrive, until the stream ends or the reader goes.
pub(super) async fn read(world: Arc<dyn World>, uri: &Uri) -> http::Response<Body> {
    let Some(run_id) = query(uri, "runId").filter(|id| !id.is_empty()) else {
        return refuse(StatusCode::BAD_REQUEST, "runId is required");
    };
    let start_index = match query(uri, "startIndex").map(|index| index.parse::<i64>()) {
        None => 0,
        Some(Ok(index)) => index,
        Some(Err(_)) => return refuse(StatusCode::BAD_REQUEST, "startIndex must be an integer"),
    };
    let (sender, receiver) = mpsc::channel::<Bytes>(16);
    let sending = send_stream(
        world,
        RunId(run_id),
        query(uri, "name").unwrap_or_default(),
        start_index,
        sender,
    );
    Body::streaming(sending, receiver).await
}

/// The body of an RPC answer: a stream of byte chunks, one for a call's
/// answer and one for each group of frames of a stream read or an event
/// feed as they arrive, which a framework sends as they come, such as with
/// axum's `Body::from_stream`. Dropping it stops the read.
pub struct Body(Content);

enum Content {
    Full(Bytes),
    /// The first frames, once received, and those to come.
    Frames(Option<Bytes>, mpsc::Receiver<Bytes>),
}

impl Body {
    pub(super) fn full(bytes: impl Into<Bytes>) -> Self {
        Body(Content::Full(bytes.into()))
    }

    /// Returns the response of the frames that `sending` sends to
    /// `receiver`, once it sent the first or [`HEAD_WAIT`] passed, and
    /// leaves the rest to a task.
    pub(super) async fn streaming(
        sending: impl Future<Output = ()> + Send + 'static,
        mut receiver: mpsc::Receiver<Bytes>,
    ) -> http::Response<Self> {
        let mut sending = Box::pin(sending);
        let first = tokio::select! {
            // In this order, so that an answer which ends with its first
            // frames has its whole body ready.
            biased;
            () = &mut sending => None,
            first = receiver.recv() => {
                tokio::spawn(sending);
                first
            }
            () = tokio::time::sleep(HEAD_WAIT) => {
                tokio::spawn(sending);
                None
            }
        };
        http::Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::CACHE_CONTROL, "no-store")
            .header("x-accel-buffering", "no")
            .body(Body(Content::Frames(first, receiver)))
            .expect("a valid response")
    }
}

impl futures_util::Stream for Body {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.0 {
            Content::Full(bytes) if bytes.is_empty() => Poll::Ready(None),
            Content::Full(bytes) => Poll::Ready(Some(Ok(std::mem::take(bytes)))),
            Content::Frames(first, receiver) => match first.take() {
                Some(first) => Poll::Ready(Some(Ok(first))),
                None => receiver.poll_recv(cx).map(|frame| frame.map(Ok)),
            },
        }
    }
}

#[cfg(feature = "server")]
impl From<Body> for axum::body::Body {
    fn from(body: Body) -> Self {
        match body.0 {
            Content::Full(bytes) => bytes.into(),
            frames => axum::body::Body::from_stream(Body(frames)),
        }
    }
}

/// Sends a stream's frames until it ends, the read fails or the reader
/// goes.
async fn send_stream(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    start_index: i64,
    sender: mpsc::Sender<Bytes>,
) {
    let mut pager = Pager::new(world, run_id, name, start_index);
    loop {
        let data = match pager.next_page(PING_INTERVAL).await {
            Ok(data) => data,
            Err(error) => {
                let meta = map(vec![
                    ("type", Value::Text("error".into())),
                    ("error", wire::rpc_error(&Failure::from(error))),
                ]);
                let _ = sender.send(Frame::meta(meta).encode().into()).await;
                return;
            }
        };
        let mut frames = chunk_frames(&data);
        let ended = pager.ended();
        if ended {
            frames.push(Frame::meta(map(vec![("type", Value::Text("end".into()))])));
        } else if data.is_empty() {
            frames.push(Frame::meta(map(vec![("type", Value::Text("ping".into()))])));
        }
        // A page's frames go in one write, so a reader sees the end with
        // the last chunks.
        let bytes: Vec<u8> = frames.iter().flat_map(Frame::encode).collect();
        if sender.send(bytes.into()).await.is_err() || ended {
            return;
        }
    }
}

/// The chunks frames of a page: one for each run of consecutive indexes.
fn chunk_frames(chunks: &[StreamChunk]) -> Vec<Frame> {
    let mut frames = Vec::new();
    let mut start = 0;
    while start < chunks.len() {
        let mut end = start + 1;
        while end < chunks.len() && chunks[end].index == chunks[end - 1].index + 1 {
            end += 1;
        }
        let run = &chunks[start..end];
        frames.push(Frame {
            meta: map(vec![
                ("type", Value::Text("chunks".into())),
                ("index", int(run[0].index as i64)),
                ("numChunks", int(run.len() as i64)),
            ]),
            body: join_chunks(run.iter().map(|chunk| chunk.data.as_bytes())),
        });
        start = end;
    }
    frames
}

/// Returns a query parameter, percent-decoded.
pub(crate) fn query(uri: &Uri, key: &str) -> Option<String> {
    uri.query()?.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        (decode_component(name) == key).then(|| decode_component(value))
    })
}

/// Percent-decodes a URL component, reading `+` as a space.
fn decode_component(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                match u8::from_str_radix(&text[index + 1..index + 3], 16) {
                    Ok(byte) => {
                        out.push(byte);
                        index += 3;
                        continue;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            b'+' => out.push(b' '),
            byte => out.push(byte),
        }
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{FutureExt, StreamExt};
    use tokio::time::Instant;

    fn bytes(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_that_ends_at_once_has_its_whole_body_ready() {
        for frames in [&[][..], &["end"], &["a", "b", "end"]] {
            let (sender, receiver) = mpsc::channel(16);
            let sending = async move {
                for frame in frames {
                    sender.send(bytes(frame)).await.unwrap();
                }
            };
            let started = Instant::now();
            let mut body = Body::streaming(sending, receiver).await.into_body();
            assert_eq!(started.elapsed(), Duration::ZERO);
            for frame in frames {
                let next = body.next().now_or_never().expect("a ready frame");
                assert_eq!(next, Some(Ok(bytes(frame))));
            }
            assert_eq!(body.next().now_or_never(), Some(None));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_head_waits_no_longer_than_its_limit_and_each_frame_goes_as_it_comes() {
        for first in [HEAD_WAIT / 2, HEAD_WAIT * 2, Duration::from_secs(5)] {
            let (sender, receiver) = mpsc::channel(16);
            let started = Instant::now();
            let gap = Duration::from_secs(1);
            let sending = async move {
                tokio::time::sleep(first).await;
                for frame in ["a", "b", "c"] {
                    sender.send(bytes(frame)).await.unwrap();
                    tokio::time::sleep(gap).await;
                }
            };
            let mut body = Body::streaming(sending, receiver).await.into_body();
            assert_eq!(started.elapsed(), first.min(HEAD_WAIT));
            for (at, frame) in ["a", "b", "c"].into_iter().enumerate() {
                assert_eq!(body.next().await, Some(Ok(bytes(frame))));
                assert_eq!(started.elapsed(), first + gap * at as u32);
            }
            assert_eq!(body.next().await, None);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_dropped_before_its_head_stops_the_read() {
        let (sender, receiver) = mpsc::channel(16);
        let probe = sender.clone();
        let sending = async move {
            let _sender = sender;
            std::future::pending::<()>().await;
        };
        assert!(Body::streaming(sending, receiver).now_or_never().is_none());
        assert!(probe.is_closed());
        assert_eq!(probe.strong_count(), 1);
    }
}
