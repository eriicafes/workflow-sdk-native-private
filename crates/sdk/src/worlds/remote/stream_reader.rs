//! Stream reads over the stream read route, `GET {base}/rpc/streams.read`,
//! as `@eriicafes/workflow-world-remote` reads them.

use std::time::Duration;

use futures_util::StreamExt;
use tokio::time::timeout;
use workflow_sdk_rs_core::protocol::client::StreamChunk;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::world::WorldError;

use super::world::{End, StreamRead};
use crate::rpc::{Client, transport};
use crate::worlds::OpenRead;

/// Reads a stream from `start_index` over one response, which it holds until
/// the stream ends or the read is dropped, and asks for more of its body only
/// when it is polled. A read that loses its response before an end or error
/// frame is made again from the index after the last chunk.
pub(super) fn read_stream(
    client: Client,
    run_id: &RunId,
    name: &str,
    start_index: i64,
) -> OpenRead {
    read_with(client, run_id, name, start_index, RETRY)
}

fn read_with(
    client: Client,
    run_id: &RunId,
    name: &str,
    start_index: i64,
    retry: Retry,
) -> OpenRead {
    let reader = StreamReader {
        client,
        run_id: run_id.0.clone(),
        name: name.to_owned(),
        retry,
        read: StreamRead::new(start_index),
        response: None,
        failed: None,
        failures: 0,
    };
    futures_util::stream::unfold(reader, |mut reader| async move {
        let chunks = reader.next().await.transpose()?;
        Some((chunks, reader))
    })
    .fuse()
    .boxed()
}

/// How a read that lost its response is made again.
#[derive(Clone, Copy)]
struct Retry {
    /// The first wait, which doubles with each read lost in a row.
    initial: Duration,
    /// The longest wait.
    max: Duration,
    /// How many times in a row a read is made again.
    attempts: u32,
    /// How long a response may bring nothing before it counts as lost.
    silence: Duration,
}

/// The waits and attempts of `@eriicafes/workflow-world-remote`, and the
/// silence after which Node.js's `fetch`, which it reads with, fails a
/// response's headers or body. The server pings at most 15 seconds apart, so
/// only a connection that no longer carries anything is that silent.
const RETRY: Retry = Retry {
    initial: Duration::from_millis(100),
    max: Duration::from_secs(2),
    attempts: 10,
    silence: Duration::from_secs(300),
};

impl Retry {
    /// The wait after the `failures`th response lost in a row, from 1.
    fn wait(&self, failures: u32) -> Duration {
        let doubled = 2u32.saturating_pow(failures.saturating_sub(1));
        self.initial.saturating_mul(doubled).min(self.max)
    }
}

/// A stream read and the response it reads.
struct StreamReader {
    client: Client,
    run_id: String,
    name: String,
    retry: Retry,
    read: StreamRead,
    response: Option<reqwest::Response>,
    /// The error that came with the last chunks, returned after them.
    failed: Option<WorldError>,
    /// The responses lost since the last frame.
    failures: u32,
}

/// Why no bytes of a response came.
enum Failure {
    /// The response was lost: the read is made again.
    Lost(String),
    /// The server refused the read with a status.
    Refused(reqwest::StatusCode),
}

impl StreamReader {
    /// Returns the next chunks, or `None` once the stream ended. After an
    /// error, the next call makes the read again.
    async fn next(&mut self) -> Result<Option<Vec<StreamChunk>>, WorldError> {
        let next = self.read_chunks().await;
        if next.is_err() {
            self.drop_response();
            self.failures = 0;
        }
        next
    }

    async fn read_chunks(&mut self) -> Result<Option<Vec<StreamChunk>>, WorldError> {
        loop {
            if !self.read.chunks.is_empty() {
                return Ok(Some(std::mem::take(&mut self.read.chunks)));
            }
            if let Some(error) = self.failed.take() {
                return Err(error);
            }
            if self.read.end == Some(End::End) {
                return Ok(None);
            }
            match self.receive().await {
                Ok(bytes) => match self.read.push(&bytes) {
                    Ok(0) => {}
                    Ok(_) => self.failures = 0,
                    Err(error) => self.failed = Some(error),
                },
                Err(Failure::Refused(status)) => {
                    return Err(transport(format!("stream read answered {status}")));
                }
                Err(Failure::Lost(reason)) => {
                    self.drop_response();
                    self.failures += 1;
                    if self.failures > self.retry.attempts {
                        return Err(transport(format!(
                            "stream read kept losing its connection: {reason}"
                        )));
                    }
                    tokio::time::sleep(self.retry.wait(self.failures)).await;
                }
            }
        }
    }

    /// Returns the next bytes of the response, making the request when there
    /// is none.
    async fn receive(&mut self) -> Result<bytes::Bytes, Failure> {
        let limit = self.retry.silence;
        let silent = |_| Failure::Lost(format!("nothing arrived for {limit:?}"));
        let lost = |error: reqwest::Error| Failure::Lost(error.to_string());
        let response = match &mut self.response {
            Some(response) => response,
            None => {
                let request = self
                    .client
                    .read_stream(&self.run_id, &self.name, self.read.next);
                let response = timeout(limit, request.send())
                    .await
                    .map_err(silent)?
                    .map_err(lost)?;
                let status = response.status();
                if !status.is_success() {
                    return Err(Failure::Refused(status));
                }
                self.response.insert(response)
            }
        };
        timeout(limit, response.chunk())
            .await
            .map_err(silent)?
            .map_err(lost)?
            .ok_or_else(|| Failure::Lost("the body was cut off".to_owned()))
    }

    /// Drops the response and the part of a frame read from it, so the next
    /// request starts after the last chunk.
    fn drop_response(&mut self) {
        self.response = None;
        self.read = StreamRead::new(self.read.next);
    }
}

#[cfg(all(test, feature = "server", feature = "local"))]
#[path = "stream_reader_tests.rs"]
mod tests;
