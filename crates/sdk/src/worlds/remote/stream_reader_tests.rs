//! Stream reads over the stream read route, against a scripted server.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use ciborium::value::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use workflow_sdk_rs_core::protocol::client::StreamsCloseInput;
use workflow_sdk_rs_core::protocol::queue::{QueueHandlerResult, QueueMeta, QueuePayload};
use workflow_sdk_rs_core::protocol::world::StreamsWriteMultiInput;

use super::*;
use crate::reader::Pager;
use crate::runtime::{Executor, Runtime};
use crate::wire::{Frame, int, join_chunks, map};
use crate::worlds::local::LocalWorld;
use crate::worlds::remote::{Config, RemoteWorld, ServeOptions, serve};
use crate::worlds::{BoxFuture, World};

const FAST: Retry = Retry {
    initial: Duration::from_millis(1),
    max: Duration::from_millis(5),
    attempts: 3,
    silence: Duration::from_secs(10),
};

#[tokio::test]
async fn frames_are_read_however_the_network_splits_them() {
    let body = [
        chunks(0, &["a", "", "bc"]),
        ping(),
        chunks(3, &["d"]),
        end(),
    ]
    .concat();
    let mut pieces: Vec<Vec<u8>> = body[..40].iter().map(|byte| vec![*byte]).collect();
    pieces.push(body[40..].to_vec());
    for pieces in [pieces, vec![body]] {
        let server = Server::start(vec![Answer::Body(pieces, Then::Hold)]).await;
        let read = read_all(server.read(0, FAST)).await.unwrap();
        assert_eq!(read, indexed(0, &["a", "", "bc", "d"]));
        assert_eq!(server.starts(), [0]);
    }
}

#[tokio::test]
async fn an_empty_stream_ends_without_chunks() {
    let server = Server::start(vec![Answer::Body(vec![end()], Then::Hold)]).await;
    assert_eq!(read_all(server.read(0, FAST)).await.unwrap(), []);
    assert_eq!(server.starts(), [0]);
}

#[tokio::test]
async fn an_error_frame_fails_after_the_chunks_before_it() {
    let error = map(vec![
        ("code", Value::Text("not_found".into())),
        ("message", Value::Text("stream expired".into())),
        ("sentinel", Value::Text("stream_expired".into())),
    ]);
    let error = Frame::meta(map(vec![
        ("type", Value::Text("error".into())),
        ("error", error),
    ]))
    .encode();
    let body = [chunks(0, &["a"]), error].concat();
    let server = Server::start(vec![
        Answer::Body(vec![body], Then::Hold),
        Answer::Body(vec![chunks(1, &["b"]), end()], Then::Hold),
    ])
    .await;
    let mut read = server.read(0, FAST);
    assert_eq!(
        plain(read.next().await.unwrap().unwrap()),
        indexed(0, &["a"])
    );
    let error = read.next().await.unwrap().unwrap_err();
    assert_eq!(
        error.code,
        workflow_sdk_rs_core::protocol::world::WorldErrorCode::NotFound
    );
    assert_eq!(server.starts(), [0]);
    // A read polled again after its error goes on after the last chunk.
    assert_eq!(read_all(read).await.unwrap(), indexed(1, &["b"]));
    assert_eq!(server.starts(), [0, 1]);
}

#[tokio::test]
async fn a_cut_off_read_goes_on_after_the_last_chunk() {
    for cut in [Then::Finish, Then::Cut] {
        let mut first = [chunks(5, &["a", "b"]), chunks(7, &["c"])].concat();
        first.truncate(first.len() - 3);
        let server = Server::start(vec![
            Answer::Body(vec![first], cut),
            Answer::Body(vec![], cut),
            Answer::Drop,
            Answer::Body(vec![chunks(7, &["c"]), end()], Then::Hold),
        ])
        .await;
        let read = read_all(server.read(5, FAST)).await.unwrap();
        assert_eq!(read, indexed(5, &["a", "b", "c"]));
        assert_eq!(server.starts(), [5, 7, 7, 7]);
    }
}

#[tokio::test]
async fn a_negative_start_is_asked_again_until_a_chunk_gives_the_index() {
    let server = Server::start(vec![
        Answer::Drop,
        Answer::Body(vec![ping()], Then::Cut),
        Answer::Body(vec![chunks(4, &["a"])], Then::Cut),
        Answer::Body(vec![chunks(5, &["b", "c"]), end()], Then::Hold),
    ])
    .await;
    let read = read_all(server.read(-3, FAST)).await.unwrap();
    assert_eq!(read, indexed(4, &["a", "b", "c"]));
    assert_eq!(server.starts(), [-3, -3, -3, 5]);
}

#[tokio::test]
async fn a_read_gives_up_after_its_attempts_in_a_row() {
    // A frame, even a ping, starts the count again.
    let mut answers = vec![Answer::Drop, Answer::Drop, Answer::Drop];
    answers.push(Answer::Body(vec![ping()], Then::Cut));
    // The ping's response is the first lost in a row, then three more.
    answers.extend([Answer::Drop, Answer::Drop, Answer::Drop, Answer::Drop]);
    let server = Server::start(answers).await;
    let error = read_all(server.read(0, FAST)).await.unwrap_err();
    let message = error.message;
    assert!(message.contains("kept losing its connection"), "{message}");
    assert_eq!(server.starts().len(), 7);
}

#[tokio::test]
async fn a_refused_read_is_not_made_again() {
    for status in [401, 404, 503] {
        let server = Server::start(vec![
            Answer::Body(vec![chunks(0, &["a"])], Then::Cut),
            Answer::Status(status),
        ])
        .await;
        let mut read = server.read(0, FAST);
        assert!(read.next().await.unwrap().is_ok());
        let message = read.next().await.unwrap().unwrap_err().message;
        let expected = format!("stream read answered {status}");
        assert!(message.contains(&expected), "{message}");
        assert_eq!(server.starts(), [0, 1]);
    }
}

#[tokio::test]
async fn a_silent_connection_counts_as_lost() {
    let retry = Retry {
        silence: Duration::from_millis(200),
        ..FAST
    };
    let server = Server::start(vec![
        Answer::Silent,
        Answer::Body(vec![chunks(0, &["a"])], Then::Hold),
        Answer::Body(vec![chunks(1, &["b"]), end()], Then::Hold),
    ])
    .await;
    let read = read_all(server.read(0, retry)).await.unwrap();
    assert_eq!(read, indexed(0, &["a", "b"]));
    assert_eq!(server.starts(), [0, 0, 1]);
}

#[tokio::test]
async fn dropping_a_read_closes_its_request() {
    let mut server = Server::start(vec![Answer::Body(vec![chunks(0, &["a"])], Then::Hold)]).await;
    let mut read = server.read(0, FAST);
    assert!(read.next().await.unwrap().is_ok());
    // A poll that waits for the next chunk is dropped with the read.
    let waited = timeout(Duration::from_millis(20), read.next()).await;
    assert!(waited.is_err());
    assert!(server.closed.try_recv().is_err());
    drop(read);
    timeout(Duration::from_secs(10), server.closed.recv())
        .await
        .expect("the connection closes")
        .unwrap();
}

#[tokio::test]
async fn a_reader_that_stops_reading_stops_the_server() {
    const CHUNK: usize = 1 << 20;
    const CHUNKS: usize = 256;
    let text = "x".repeat(CHUNK);
    let mut pieces: Vec<_> = (0..CHUNKS).map(|at| chunks(at as i64, &[&text])).collect();
    pieces.push(end());
    let server = Server::start(vec![Answer::Body(pieces, Then::Hold)]).await;
    let mut read = server.read(0, FAST);
    let mut count = read.next().await.unwrap().unwrap().len();
    // What is sent settles once the sockets' buffers are full.
    let mut sent = 0;
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let now = server.sent.load(Ordering::SeqCst);
        if now == sent {
            break;
        }
        sent = now;
    }
    assert!(sent < CHUNKS * CHUNK / 2, "{sent} bytes were sent");
    while let Some(chunks) = read.next().await {
        count += chunks.unwrap().len();
    }
    assert_eq!(count, CHUNKS);
    assert_eq!(server.starts(), [0]);
}

#[test]
fn the_waits_double_to_the_longest() {
    let waits: Vec<_> = (1..=RETRY.attempts)
        .map(|n| RETRY.wait(n).as_millis())
        .collect();
    assert_eq!(
        waits,
        [100, 200, 400, 800, 1600, 2000, 2000, 2000, 2000, 2000]
    );
}

/// A pager over a remote World returns when its wait passes, as a server
/// that pings its own reader needs, and keeps the one request.
#[tokio::test]
async fn a_pagers_wait_leaves_the_read_open() {
    let local: Arc<dyn World> = Arc::new(LocalWorld::open_temp(Idle));
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = reads.clone();
    let options = ServeOptions {
        token: None,
        ..ServeOptions::default()
    };
    let app = serve(local.clone(), options).layer(axum::middleware::from_fn(
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            if request.uri().path().ends_with("streams.read") {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            next.run(request)
        },
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = Client::new(format!("http://{}", listener.local_addr().unwrap()));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let remote = RemoteWorld::connect(client, Config::default())
        .await
        .unwrap();
    let run_id = RunId("wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV".into());
    let mut pager = Pager::new(Arc::new(remote), run_id.clone(), "s".into(), 0);
    let long = Duration::from_secs(10);
    for text in ["a", "b", "c"] {
        let page = pager.next_page(Duration::from_millis(100)).await.unwrap();
        assert!(page.is_empty() && !pager.ended());
        let write = StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: "s".into(),
            chunks: vec![text.as_bytes().to_vec().into()],
        };
        local.streams().write_multi(write).await.unwrap();
        let page = plain(pager.next_page(long).await.unwrap());
        assert_eq!(page[0].1, text);
    }
    let close = StreamsCloseInput {
        run_id,
        name: "s".into(),
    };
    local.streams().close(close).await.unwrap();
    assert!(pager.next_page(long).await.unwrap().is_empty());
    assert!(pager.ended());
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}

/// What the server answers a request.
enum Answer {
    /// It closes the connection without a response.
    Drop,
    /// It holds the connection without a response.
    Silent,
    /// It refuses the read.
    Status(u16),
    /// It sends the pieces of a body.
    Body(Vec<Vec<u8>>, Then),
}

/// What the server does after a body's pieces.
#[derive(Clone, Copy)]
enum Then {
    /// It holds the connection open.
    Hold,
    /// It ends the body as a whole one.
    Finish,
    /// It closes the connection inside the body.
    Cut,
}

/// A server that answers each stream read with the next of its answers.
struct Server {
    client: Client,
    starts: Arc<Mutex<Vec<i64>>>,
    /// The bytes of bodies sent.
    sent: Arc<AtomicUsize>,
    /// The held connections their client closed.
    closed: mpsc::UnboundedReceiver<()>,
}

impl Server {
    async fn start(answers: Vec<Answer>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Client::new(format!("http://{}", listener.local_addr().unwrap()));
        let starts = Arc::new(Mutex::new(Vec::new()));
        let sent = Arc::new(AtomicUsize::new(0));
        let (closing, closed) = mpsc::unbounded_channel();
        let (seen, count) = (starts.clone(), sent.clone());
        tokio::spawn(async move {
            for answer in answers {
                let (mut socket, _) = listener.accept().await.unwrap();
                let start = start_index(&mut socket).await;
                seen.lock().unwrap().push(start);
                tokio::spawn(respond(socket, answer, count.clone(), closing.clone()));
            }
        });
        Server {
            client,
            starts,
            sent,
            closed,
        }
    }

    fn read(&self, start_index: i64, retry: Retry) -> OpenRead {
        let run_id = RunId("wrun_1".into());
        read_with(self.client.clone(), &run_id, "s", start_index, retry)
    }

    /// The start index of each request.
    fn starts(&self) -> Vec<i64> {
        self.starts.lock().unwrap().clone()
    }
}

/// Reads a request, and returns the start index it asks for.
async fn start_index(socket: &mut TcpStream) -> i64 {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(socket.read_u8().await.unwrap());
    }
    let request = String::from_utf8(request).unwrap();
    let query = request.split("startIndex=").nth(1).unwrap();
    query.split(' ').next().unwrap().parse().unwrap()
}

async fn respond(
    mut socket: TcpStream,
    answer: Answer,
    sent: Arc<AtomicUsize>,
    closing: mpsc::UnboundedSender<()>,
) {
    let (pieces, then) = match answer {
        Answer::Drop => return,
        Answer::Silent => (None, Then::Hold),
        Answer::Status(status) => {
            let head = format!("HTTP/1.1 {status} No\r\ncontent-length: 0\r\n\r\n");
            socket.write_all(head.as_bytes()).await.unwrap();
            return;
        }
        Answer::Body(pieces, then) => (Some(pieces), then),
    };
    if let Some(pieces) = pieces {
        let head = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n";
        socket.write_all(head).await.unwrap();
        for piece in pieces {
            let size = format!("{:x}\r\n", piece.len());
            let piece = [size.as_bytes(), &piece, b"\r\n"].concat();
            if socket.write_all(&piece).await.is_err() {
                return;
            }
            sent.fetch_add(piece.len(), Ordering::SeqCst);
        }
    }
    match then {
        Then::Hold => {
            // The client sends nothing more, so a read ends when it closes.
            let _ = socket.read(&mut [0]).await;
            let _ = closing.send(());
        }
        Then::Finish => socket.write_all(b"0\r\n\r\n").await.unwrap(),
        Then::Cut => {}
    }
}

fn chunks(index: i64, texts: &[&str]) -> Vec<u8> {
    Frame {
        meta: map(vec![
            ("type", Value::Text("chunks".into())),
            ("index", int(index)),
            ("numChunks", int(texts.len() as i64)),
        ]),
        body: join_chunks(texts.iter().map(|text| text.as_bytes())),
    }
    .encode()
}

fn ping() -> Vec<u8> {
    Frame::meta(map(vec![("type", Value::Text("ping".into()))])).encode()
}

fn end() -> Vec<u8> {
    Frame::meta(map(vec![("type", Value::Text("end".into()))])).encode()
}

async fn read_all(mut read: OpenRead) -> Result<Vec<(u64, String)>, WorldError> {
    let mut all = Vec::new();
    while let Some(chunks) = read.next().await {
        all.extend(plain(chunks?));
    }
    Ok(all)
}

fn plain(chunks: Vec<StreamChunk>) -> Vec<(u64, String)> {
    chunks
        .into_iter()
        .map(|chunk| {
            (
                chunk.index,
                String::from_utf8(chunk.data.0.to_vec()).unwrap(),
            )
        })
        .collect()
}

fn indexed(from: u64, texts: &[&str]) -> Vec<(u64, String)> {
    (from..)
        .zip(texts.iter().map(|text| text.to_string()))
        .collect()
}

/// Executes nothing: the tests write the streams themselves.
struct Idle;

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, crate::Error>> {
        Box::pin(std::future::pending())
    }
}
