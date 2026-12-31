//! Stream readers: of a [`Run`]'s streams from outside it, of the running
//! step's run, and of the [`ReadableStream`] handles steps and workflow
//! code pass around.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope::{self, RunKeys};
use workflow_sdk_rs_core::protocol::client::{
    ResolveData, StreamChunk, StreamsGetChunksInput, StreamsGetInfoInput,
};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::time::Millis;
use workflow_sdk_rs_core::protocol::world::{RunsGetInput, WorldError, WorldErrorCode};

use crate::argument_streams::Pipe;
use crate::client::{Client, Run, sentinel_name, world_failure};
use crate::devalue::{Uint8Array, Value};
use crate::limits::ReconnectLimits;
use crate::telemetry::{SpanValue, stream_span};
use crate::worlds::World;
use crate::writer::{Marker, StreamWriter, open_writer, reduced, step_scope, user_stream_name};
use crate::{Error, executor};

/// The longest one read of a stream's chunks is held while there is none.
const MAX_WAIT: Duration = Duration::from_secs(30);

/// How often a held read reads again when the World answers at once.
const POLL: Duration = Duration::from_millis(100);

/// How long a reader's read waits for chunks before it asks again.
const READ_WAIT: Duration = Duration::from_secs(10);

/// The framing of a byte stream whose chunks are each prefixed with their
/// big-endian u32 length.
pub(crate) const FRAMED_V1: &str = "framed-v1";

/// Reads a page of a stream's chunks, holding the call up to its `wait`,
/// at most 30 seconds, while there is no chunk and the stream is open. A
/// World that answers at once is read again until the wait passes.
pub(crate) async fn get_chunks(
    world: &dyn World,
    mut input: StreamsGetChunksInput,
) -> Result<workflow_sdk_rs_core::protocol::client::StreamChunksResponse, WorldError> {
    let wait = input
        .wait
        .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
        .min(MAX_WAIT);
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        input.wait = (!left.is_zero()).then_some(Millis(left.as_millis() as u64));
        let page = world.streams().get_chunks(input.clone()).await?;
        let now = tokio::time::Instant::now();
        if !page.data.is_empty() || page.done || now >= deadline {
            return Ok(page);
        }
        tokio::time::sleep_until((now + POLL).min(deadline)).await;
    }
}

/// The `streams.getChunks` cursor of World Remote that goes on at a chunk's
/// index.
#[cfg(feature = "handlers")]
pub(crate) fn index_cursor(index: i64) -> String {
    format!("{INDEX_CURSOR}{index}")
}

/// The chunk index an [`index_cursor`] goes on at, `None` for a World's own
/// cursor.
#[cfg(feature = "handlers")]
pub(crate) fn index_of_cursor(cursor: &str) -> Option<i64> {
    cursor.strip_prefix(INDEX_CURSOR)?.parse().ok()
}

#[cfg(feature = "handlers")]
const INDEX_CURSOR: &str = "index:";

/// Reads a stream's chunks a page at a time, from a start index, with the
/// World's cursor once it gives one: what every stream read shares.
pub(crate) struct Pager {
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    cursor: Option<String>,
    next: i64,
    ended: bool,
    reconnects: Option<Reconnects>,
}

/// How often a [`Pager`] has read again after a failed read.
#[derive(Default)]
struct Reconnects {
    /// Whether a read has answered. Until one has, an answer the World
    /// gave, and not a lost read, is final.
    opened: bool,
    /// Those since the last chunk.
    consecutive: u32,
    total: u32,
}

impl Pager {
    /// Starts at `start_index`, negative to count back from the end.
    pub(crate) fn new(
        world: Arc<dyn World>,
        run_id: RunId,
        name: String,
        start_index: i64,
    ) -> Self {
        Pager {
            world,
            run_id,
            name,
            cursor: None,
            next: start_index,
            ended: false,
            reconnects: None,
        }
    }

    /// Reads again after a failed read, from the chunk after the last one
    /// delivered, as the Workflow SDK's `createReconnectingFramedStream`
    /// does, as often as [`ReconnectLimits`] allows. A read
    /// that counts back from the end fails, as its place isn't known.
    pub(crate) fn reconnecting(mut self) -> Self {
        self.reconnects = (self.next >= 0).then(Reconnects::default);
        self
    }

    /// Reports that the stream is closed and every chunk was read.
    pub(crate) fn ended(&self) -> bool {
        self.ended
    }

    /// Reads the next page, waiting up to `wait` for a chunk while there is
    /// none and the stream is open.
    pub(crate) async fn next_page(
        &mut self,
        wait: Duration,
    ) -> Result<Vec<StreamChunk>, WorldError> {
        let input = StreamsGetChunksInput {
            run_id: self.run_id.clone(),
            name: self.name.clone(),
            cursor: self.cursor.clone(),
            start_index: self.cursor.is_none().then_some(self.next),
            limit: None,
            wait: Some(Millis(wait.as_millis() as u64)),
        };
        let page = loop {
            match get_chunks(self.world.as_ref(), input.clone()).await {
                Ok(page) => break page,
                Err(error) => self.reconnect(error)?,
            }
        };
        if let Some(reconnects) = &mut self.reconnects {
            reconnects.opened = true;
            if !page.data.is_empty() {
                reconnects.consecutive = 0;
            }
        }
        if let Some(last) = page.data.last() {
            self.next = last.index as i64 + 1;
        }
        self.ended = page.done && !page.has_more;
        // A World's cursor continues the read; without one, the next index
        // does.
        self.cursor = page.cursor.filter(|cursor| !cursor.is_empty());
        Ok(page.data)
    }

    /// Counts a read again after `error`, or fails with it when reading
    /// again can't help.
    fn reconnect(&mut self, error: WorldError) -> Result<(), WorldError> {
        let Some(reconnects) = &mut self.reconnects else {
            return Err(error);
        };
        let name = error.name.as_deref();
        let final_answer = name.or_else(|| sentinel_name(&error.sentinel))
            == Some("StreamExpiredError")
            || (!reconnects.opened
                && (error.code != WorldErrorCode::Internal || error.status.is_some()));
        if final_answer {
            return Err(error);
        }
        reconnects.consecutive += 1;
        reconnects.total += 1;
        let limits = ReconnectLimits::from_env();
        for (count, max, kind) in [
            (reconnects.consecutive, limits.consecutive, "maximum"),
            (reconnects.total, limits.total, "maximum total"),
        ] {
            if count > max {
                return Err(WorldError {
                    name: Some("StreamError".into()),
                    message: format!(
                        "Stream \"{}\" exceeded {kind} reconnection attempts ({max}): {}",
                        self.name, error.message
                    ),
                    ..error
                });
            }
        }
        Ok(())
    }
}

/// The options of a stream read, as the Workflow SDK's
/// `ReadOptions` holds them: [`ReadOptions::new`] reads
/// the run's default stream from its start, and each method sets one
/// option.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadOptions {
    namespace: String,
    start_index: i64,
}

impl ReadOptions {
    /// Returns the options of a read of the run's default stream from its
    /// start.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reads the stream `namespace`, as a writer of the same name writes
    /// it, instead of the run's default stream.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    /// Starts at the chunk `start_index`, each write being one chunk. A
    /// negative index counts back from the stream's end, so `-3` reads the
    /// last three chunks.
    pub fn start_index(mut self, start_index: i64) -> Self {
        self.start_index = start_index;
        self
    }
}

/// A chunk a reader read: its index in the stream and its value. A chunk
/// that holds several values gives each its index.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadChunk<T> {
    /// The chunk's index, from 0.
    pub index: u64,
    /// The value.
    pub value: T,
}

/// Returns a reader of a stream of the running step's run: its default stream, or the stream
/// [`options.namespace`](ReadOptions::namespace), from
/// [`options.start_index`](ReadOptions::start_index).
///
/// It must be called in step code; it fails in workflow code and outside a
/// run.
pub fn reader<T>(options: ReadOptions) -> Result<StreamReader<T>, Error> {
    let step = step_scope("workflow::stream::reader")?;
    let run = &step.invocation.run;
    let name = user_stream_name(&run.run_id, &options.namespace);
    Ok(StreamReader::of_stream(
        step.world.clone(),
        run.run_id.clone(),
        Some(run.deployment_id.clone()),
        name,
        Framing::Values,
        options.start_index,
    ))
}

/// Returns a writer of a new stream of the running step's run and a
/// [`ReadableStream`] handle of it, as a Workflow SDK step that returns a
/// `ReadableStream` makes one: the stream is named `strm_` and a ULID, and
/// closed when the step returns.
///
/// Return the handle, or pass it on, for workflow code to hand to other
/// steps or return from the run, and read it with
/// [`ReadableStream::get_reader`] in a step of the run or
/// [`Run::reader_of`] from outside. It must be called in step code.
pub async fn readable_stream<T>() -> Result<(StreamWriter, ReadableStream<T>), Error> {
    let step = step_scope("workflow::stream::readable_stream")?;
    let run = &step.invocation.run;
    let keys = Client::from_arc(step.world.clone())
        .run_keys(&run.run_id, &run.deployment_id)
        .await?;
    let key = keys.map_or(crate::resume::WriteKey::None, crate::resume::WriteKey::Run);
    let name = format!("strm_{}", crate::client::ulid());
    let writer = open_writer(step.world.clone(), run.run_id.clone(), name.clone(), key).await?;
    writer.end_stream_on_return();
    crate::writer::register(&step, &writer);
    let binding = Binding::of_step(&step);
    Ok((writer, ReadableStream::named(name).bound_to(binding)))
}

impl<T> Run<T> {
    /// Returns a stream of the run to read, as the Workflow SDK's
    /// `run.getReadable({ namespace, startIndex })` does: the run's default stream, or the stream
    /// [`options.namespace`](ReadOptions::namespace), from
    /// [`options.start_index`](ReadOptions::start_index).
    ///
    /// Each value read is one write's, decoded into `V`, which may be
    /// [`Value`] for any; the run's key is read when a frame is encrypted.
    /// A read waits until a chunk is written and ends once the stream is
    /// closed and read. It fails in workflow code.
    pub fn get_readable<V>(&self, options: ReadOptions) -> Result<StreamReader<V>, Error> {
        refuse_in_workflow("Run::get_readable")?;
        let name = user_stream_name(&self.id, &options.namespace);
        Ok(StreamReader::of_stream(
            self.world.clone(),
            self.id.clone(),
            None,
            name,
            Framing::Values,
            options.start_index,
        ))
    }

    /// Returns a reader of a [`ReadableStream`] the run holds, such as one
    /// its steps created and the run returned. It fails in workflow code.
    pub fn reader_of<V>(&self, stream: &ReadableStream<V>) -> Result<StreamReader<V>, Error> {
        refuse_in_workflow("Run::reader_of")?;
        Ok(stream.reader_in(self.world.clone(), self.id.clone(), None))
    }

    /// Returns a [`ReadableStream`] handle of a stream of the run, to pass
    /// to other runs, as the Workflow SDK's `run.readable` is passed: the
    /// run's default stream, or the stream
    /// [`options.namespace`](ReadOptions::namespace), from
    /// [`options.start_index`](ReadOptions::start_index).
    ///
    /// The handle is bound to the run: [`ReadableStream::get_reader`] reads it,
    /// and passed to a [`start`](crate::start()) it is copied into the run
    /// the start creates, from its start index, until the stream is closed.
    /// It fails in workflow code.
    pub fn readable<V>(&self, options: ReadOptions) -> Result<ReadableStream<V>, Error> {
        refuse_in_workflow("Run::readable")?;
        let mut stream = ReadableStream::named(user_stream_name(&self.id, &options.namespace));
        stream.start_index = (options.start_index != 0).then_some(options.start_index);
        Ok(stream.bound_to(Binding {
            world: self.world.clone(),
            run_id: self.id.clone(),
            deployment_id: None,
        }))
    }
}

/// The run a [`ReadableStream`] handle's stream belongs to: the run whose
/// step, workflow code or result decoded it.
#[derive(Clone)]
pub(crate) struct Binding {
    pub(crate) world: Arc<dyn World>,
    pub(crate) run_id: RunId,
    /// The run's deployment, when known, to read its key with.
    pub(crate) deployment_id: Option<String>,
}

impl Binding {
    /// The run of a step.
    pub(crate) fn of_step(step: &crate::step::StepScope) -> Self {
        let run = &step.invocation.run;
        Binding {
            world: step.world.clone(),
            run_id: run.run_id.clone(),
            deployment_id: Some(run.deployment_id.clone()).filter(|id| !id.is_empty()),
        }
    }

    /// The run a handle decoded now belongs to: the run whose value
    /// [`decoding_for`] decodes, else the running step's run, else the run
    /// of the workflow code.
    fn current() -> Option<Self> {
        if let Some(binding) = DECODING.with(|decoding| decoding.borrow().clone()) {
            return Some(binding);
        }
        if let Some(step) = crate::step::scope() {
            return Some(Binding::of_step(&step));
        }
        executor::with_replay(|replay| Binding {
            world: replay.world.clone(),
            run_id: replay.run.run_id.clone(),
            deployment_id: Some(replay.run.deployment_id.clone()).filter(|id| !id.is_empty()),
        })
    }
}

/// A handle's binding, which its clones share: its run, and the copy of
/// its stream the latest start it was passed to makes.
pub(crate) struct Bound {
    pub(crate) run: Binding,
    pub(crate) copied: Mutex<Option<Arc<Pipe>>>,
}

thread_local! {
    /// The run whose value is being decoded, which the handles decoded
    /// belong to.
    static DECODING: RefCell<Option<Binding>> = const { RefCell::new(None) };
}

/// Runs `decode`, binding the handles it decodes to the run of `binding`.
pub(crate) fn decoding_for<R>(binding: Binding, decode: impl FnOnce() -> R) -> R {
    let outer = DECODING.with(|decoding| decoding.replace(Some(binding)));
    let decoded = decode();
    DECODING.with(|decoding| decoding.replace(outer));
    decoded
}

fn refuse_in_workflow(what: &str) -> Result<(), Error> {
    if executor::in_workflow() {
        return Err(Error::wrong_context(
            what,
            crate::error::CallContext::NotWorkflow,
        ));
    }
    Ok(())
}

/// How a stream's chunks hold their values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Framing {
    /// Payloads, each behind its big-endian u32 length: the values of an
    /// object stream, as writers write them.
    Values,
    /// The bytes of a byte stream, as they were written.
    Bytes,
    /// The bytes of a byte stream, each write behind its big-endian u32
    /// length (`framed-v1`).
    FramedBytes,
}

/// Where a reader's chunks come from.
enum Source {
    /// A run's stream.
    Stream(Box<RunStream>),
    /// A body held in the handle itself, read as one chunk.
    Body(Option<Vec<u8>>),
}

/// A run's stream a reader reads.
struct RunStream {
    pager: Pager,
    /// The run's deployment, when known, to read its key with.
    deployment_id: Option<String>,
    /// The run's keys, once read.
    keys: Option<Option<RunKeys>>,
}

/// Reads a run's stream, one written value at a time, as the Workflow
/// SDK's `StreamReader` does; it pairs with [`StreamWriter`].
///
/// [`next`](Self::next) waits until a chunk is written and returns `None`
/// once the stream is closed and read. Each value is decoded into `T`:
/// the value a writer wrote with
/// [`write_value`](StreamWriter::write_value), or the bytes it wrote with
/// [`write`](StreamWriter::write) as a [`Uint8Array`], which
/// `T = Uint8Array` reads. Use [`Value`] for any value.
///
/// A reader is also a [`Stream`](futures_util::Stream) of its values, which
/// ends once the stream is closed and read, or after an error, for the
/// stream combinators; its own [`next`](Self::next) shadows
/// `StreamExt::next`.
pub struct StreamReader<T> {
    /// The state, while no read is in flight.
    state: Option<Box<ReaderState<T>>>,
    /// The read in flight, which returns the state with its chunk.
    reading: Option<Reading<T>>,
    /// The stream's run and stored name, for [`get_tail_index`](Self::get_tail_index).
    stream: Option<(Arc<dyn World>, RunId, String)>,
    /// Whether the reader's [`Stream`](futures_util::Stream) ended after an
    /// error.
    failed: bool,
}

/// A read in flight of a [`StreamReader`].
type Reading<T> =
    crate::worlds::BoxFuture<'static, (Box<ReaderState<T>>, Result<Option<ReadChunk<T>>, Error>)>;

impl<T> StreamReader<T> {
    fn of_stream(
        world: Arc<dyn World>,
        run_id: RunId,
        deployment_id: Option<String>,
        name: String,
        framing: Framing,
        start_index: i64,
    ) -> Self {
        Self::from_state(ReaderState::of_stream(
            world,
            run_id,
            deployment_id,
            name,
            framing,
            start_index,
        ))
    }

    fn from_state(state: ReaderState<T>) -> Self {
        let stream = match &state.source {
            Source::Stream(stream) => Some((
                stream.pager.world.clone(),
                stream.pager.run_id.clone(),
                stream.pager.name.clone(),
            )),
            Source::Body(_) => None,
        };
        StreamReader {
            state: Some(Box::new(state)),
            reading: None,
            stream,
            failed: false,
        }
    }

    /// The stored name of the stream, or an empty string for a body held
    /// in its handle.
    pub fn name(&self) -> &str {
        self.stream
            .as_ref()
            .map_or("", |(_, _, name)| name.as_str())
    }

    /// Returns the index of the stream's last chunk, or -1 when it has
    /// none, as the Workflow SDK's `getTailIndex()` does. A client that
    /// reconnects resumes from the index after the last chunk it received.
    pub async fn get_tail_index(&self) -> Result<i64, Error> {
        let Some((world, run_id, name)) = &self.stream else {
            return Ok(0);
        };
        let input = StreamsGetInfoInput {
            run_id: run_id.clone(),
            name: name.clone(),
        };
        let info = world
            .streams()
            .get_info(input)
            .await
            .map_err(world_failure)?;
        Ok(info.tail_index)
    }
}

impl<T: DeserializeOwned + Send + 'static> StreamReader<T> {
    /// Returns the next value, waiting until one is written, or `None` once
    /// the stream is closed and read.
    pub async fn next(&mut self) -> Result<Option<T>, Error> {
        Ok(self.next_chunk().await?.map(|chunk| chunk.value))
    }

    /// Returns the next value with its chunk's index, waiting until one is
    /// written, or `None` once the stream is closed and read.
    pub async fn next_chunk(&mut self) -> Result<Option<ReadChunk<T>>, Error> {
        std::future::poll_fn(|cx| self.poll_chunk(cx)).await
    }

    /// Reads every value until the stream is closed.
    pub async fn read_all(mut self) -> Result<Vec<T>, Error> {
        let mut values = Vec::new();
        while let Some(value) = self.next().await? {
            values.push(value);
        }
        Ok(values)
    }

    /// Polls the read in flight, starting one when none is.
    fn poll_chunk(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Option<ReadChunk<T>>, Error>> {
        let reading = match &mut self.reading {
            Some(reading) => reading,
            None => {
                let Some(mut state) = self.state.take() else {
                    return std::task::Poll::Ready(Ok(None));
                };
                self.reading.insert(Box::pin(async move {
                    let read = state.next_chunk().await;
                    (state, read)
                }))
            }
        };
        let (state, read) = std::task::ready!(reading.as_mut().poll(cx));
        self.reading = None;
        self.state = Some(state);
        std::task::Poll::Ready(read)
    }
}

impl<T: DeserializeOwned + Send + 'static> futures_util::Stream for StreamReader<T> {
    type Item = Result<T, Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.failed {
            return std::task::Poll::Ready(None);
        }
        match std::task::ready!(self.poll_chunk(cx)) {
            Ok(chunk) => std::task::Poll::Ready(chunk.map(|chunk| Ok(chunk.value))),
            Err(error) => {
                self.failed = true;
                std::task::Poll::Ready(Some(Err(error)))
            }
        }
    }
}

/// What a [`StreamReader`] reads from and has read.
struct ReaderState<T> {
    source: Source,
    framing: Framing,
    start_index: i64,
    buffered: VecDeque<ReadChunk<T>>,
    trace: ReadTrace,
}

/// What a reader's spans record.
#[derive(Default)]
struct ReadTrace {
    /// When the first read asked for chunks.
    started: Option<(SystemTime, Instant)>,
    first_chunk: bool,
    completed: bool,
    chunks: i64,
    bytes: i64,
}

impl<T> ReaderState<T> {
    fn of_stream(
        world: Arc<dyn World>,
        run_id: RunId,
        deployment_id: Option<String>,
        name: String,
        framing: Framing,
        start_index: i64,
    ) -> Self {
        let mut pager = Pager::new(world, run_id, name, start_index);
        // As in the Workflow SDK, a byte stream's reader doesn't reconnect.
        if framing == Framing::Values {
            pager = pager.reconnecting();
        }
        ReaderState {
            source: Source::Stream(Box::new(RunStream {
                pager,
                deployment_id: deployment_id.filter(|id| !id.is_empty()),
                keys: None,
            })),
            framing,
            start_index,
            buffered: VecDeque::new(),
            trace: ReadTrace::default(),
        }
    }
}

impl<T: DeserializeOwned> ReaderState<T> {
    /// Returns the next value with its chunk's index, waiting until one is
    /// written, or `None` once the stream is closed and read.
    async fn next_chunk(&mut self) -> Result<Option<ReadChunk<T>>, Error> {
        loop {
            if let Some(chunk) = self.buffered.pop_front() {
                return Ok(Some(chunk));
            }
            if !self.fill().await? {
                self.record_complete();
                return Ok(None);
            }
        }
    }

    /// Reads the next page into the buffer, and reports whether the stream
    /// may hold more.
    async fn fill(&mut self) -> Result<bool, Error> {
        let chunks = match &mut self.source {
            Source::Body(body) => {
                let Some(bytes) = body.take() else {
                    return Ok(false);
                };
                if !bytes.is_empty() {
                    self.buffered.push_back(ReadChunk {
                        index: 0,
                        value: bytes_value(&bytes)?,
                    });
                }
                return Ok(true);
            }
            Source::Stream(stream) => {
                let pager = &mut stream.pager;
                if pager.ended() {
                    return Ok(false);
                }
                if self.trace.started.is_none() {
                    self.trace.started = Some((SystemTime::now(), Instant::now()));
                }
                pager.next_page(READ_WAIT).await.map_err(world_failure)?
            }
        };
        for chunk in chunks {
            let data = &chunk.data.0;
            if data.is_empty() {
                continue;
            }
            if !self.trace.first_chunk {
                self.trace.first_chunk = true;
                self.record_first_chunk();
            }
            self.trace.chunks += 1;
            self.trace.bytes += data.len() as i64;
            for value in self.decode(data).await? {
                self.buffered.push_back(ReadChunk {
                    index: chunk.index,
                    value,
                });
            }
        }
        Ok(true)
    }

    /// The values one stored chunk holds, reading the run's keys when one
    /// of its frames is encrypted.
    async fn decode(&mut self, data: &[u8]) -> Result<Vec<T>, Error> {
        let keys = if self.framing == Framing::Values && encrypted(data)? {
            self.keys().await?
        } else {
            None
        };
        decode_chunk(data, self.framing, keys.as_ref())
    }

    /// The run's keys, read once, with a `workflow.stream.read.resolve_key`
    /// span.
    async fn keys(&mut self) -> Result<Option<RunKeys>, Error> {
        let Source::Stream(stream) = &mut self.source else {
            return Ok(None);
        };
        if let Some(keys) = &stream.keys {
            return Ok(keys.clone());
        }
        let pager = &stream.pager;
        let started = SystemTime::now();
        let looked_up =
            lookup_keys(&pager.world, &pager.run_id, stream.deployment_id.as_deref()).await;
        stream_span(
            "workflow.stream.read.resolve_key",
            started,
            &pager.run_id.0,
            &pager.name,
            &[(
                "workflow.stream.read.key_succeeded",
                SpanValue::Bool(looked_up.is_ok()),
            )],
        );
        let found = looked_up?;
        stream.keys = Some(found.clone());
        Ok(found)
    }

    /// Records the `workflow.stream.read` span: from the first read to the
    /// first chunk with data.
    fn record_first_chunk(&self) {
        let (Source::Stream(stream), Some((started, clock))) = (&self.source, self.trace.started)
        else {
            return;
        };
        let (run_id, name) = (&stream.pager.run_id, &stream.pager.name);
        let mut attributes = vec![
            ("workflow.stream.operation", SpanValue::Text("read")),
            (
                "workflow.stream.read.ttfc_ms",
                SpanValue::Int(clock.elapsed().as_millis() as i64),
            ),
        ];
        if self.start_index != 0 {
            attributes.push((
                "workflow.stream.start_index",
                SpanValue::Int(self.start_index),
            ));
        }
        stream_span(
            "workflow.stream.read",
            started,
            &run_id.0,
            name,
            &attributes,
        );
    }

    /// Records the `workflow.stream.read.complete` span once, when the
    /// reader reaches the stream's end: the whole read.
    fn record_complete(&mut self) {
        let (Source::Stream(stream), Some((started, clock))) = (&self.source, self.trace.started)
        else {
            return;
        };
        let (run_id, name) = (&stream.pager.run_id, &stream.pager.name);
        if self.trace.completed {
            return;
        }
        self.trace.completed = true;
        stream_span(
            "workflow.stream.read.complete",
            started,
            &run_id.0,
            name,
            &[
                (
                    "workflow.stream.operation",
                    SpanValue::Text("read_complete"),
                ),
                (
                    "workflow.stream.read.total_ms",
                    SpanValue::Int(clock.elapsed().as_millis() as i64),
                ),
                (
                    "workflow.stream.read.chunks",
                    SpanValue::Int(self.trace.chunks),
                ),
                (
                    "workflow.stream.read.bytes",
                    SpanValue::Int(self.trace.bytes),
                ),
            ],
        );
    }
}

/// Reports whether a chunk of payload frames holds an encrypted one.
fn encrypted(data: &[u8]) -> Result<bool, Error> {
    Ok(split_frames(data)?.into_iter().any(encrypted_payload))
}

/// Reports whether a payload is encrypted.
pub(crate) fn encrypted_payload(payload: &[u8]) -> bool {
    matches!(
        envelope::outer_prefix(payload),
        Some(b"encr") | Some(b"encp")
    )
}

/// The devalue text a stream's payload holds, opened with `keys`.
pub(crate) fn open_payload(payload: &[u8], keys: Option<&RunKeys>) -> Result<String, Error> {
    let text = envelope::open(payload, keys)
        .map_err(|error| Error::new(format!("open a stream chunk: {error}")))?;
    String::from_utf8(text).map_err(|_| Error::new("a stream chunk is not UTF-8 devalue text"))
}

/// The values one stored chunk of a stream framed as `framing` holds,
/// payloads opened with `keys`.
fn decode_chunk<T: DeserializeOwned>(
    data: &[u8],
    framing: Framing,
    keys: Option<&RunKeys>,
) -> Result<Vec<T>, Error> {
    match framing {
        Framing::Bytes => Ok(vec![bytes_value(data)?]),
        Framing::FramedBytes => split_frames(data)?.into_iter().map(bytes_value).collect(),
        Framing::Values => split_frames(data)?
            .into_iter()
            .map(|payload| Ok(crate::devalue::from_str(&open_payload(payload, keys)?)?))
            .collect(),
    }
}

/// Reads the keys of run `run_id`, reading the run for its deployment when
/// it isn't known.
pub(crate) async fn lookup_keys(
    world: &Arc<dyn World>,
    run_id: &RunId,
    deployment_id: Option<&str>,
) -> Result<Option<RunKeys>, Error> {
    let deployment_id = match deployment_id {
        Some(id) => id.to_owned(),
        None => {
            let input = RunsGetInput {
                run_id: run_id.clone(),
                resolve_data: ResolveData::None,
            };
            world
                .runs()
                .get(input)
                .await
                .map_err(world_failure)?
                .deployment_id
        }
    };
    Client::from_arc(world.clone())
        .run_keys(run_id, &deployment_id)
        .await
}

/// Splits a stored chunk into the frames it holds, each behind its
/// big-endian u32 length.
pub(crate) fn split_frames(mut chunk: &[u8]) -> Result<Vec<&[u8]>, Error> {
    let mut frames = Vec::new();
    while !chunk.is_empty() {
        let cut = || Error::new("a stream frame is cut off");
        let length = chunk
            .get(..4)
            .map(|bytes| u32::from_be_bytes(bytes.try_into().expect("four bytes")) as usize)
            .ok_or_else(cut)?;
        let frame = chunk.get(4..4 + length).ok_or_else(cut)?;
        frames.push(frame);
        chunk = &chunk[4 + length..];
    }
    Ok(frames)
}

/// Reads the whole of run `run_id`'s byte stream `name` once it is
/// closed, unframing a `framed-v1` one.
pub(crate) async fn read_byte_stream(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    framed: bool,
) -> Result<Vec<u8>, Error> {
    let mut pager = Pager::new(world, run_id, name, 0);
    let mut out = Vec::new();
    while !pager.ended() {
        for chunk in pager.next_page(READ_WAIT).await.map_err(world_failure)? {
            if framed {
                for frame in split_frames(&chunk.data.0)? {
                    out.extend_from_slice(frame);
                }
            } else {
                out.extend_from_slice(&chunk.data.0);
            }
        }
    }
    Ok(out)
}

/// Reads the first frame of run `run_id`'s stream `name`, waiting until
/// one is written: `None` when the stream closes with none.
#[cfg(feature = "handlers")]
pub(crate) async fn read_first_frame(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
) -> Result<Option<Vec<u8>>, Error> {
    let mut pager = Pager::new(world, run_id, name, 0);
    while !pager.ended() {
        for chunk in pager.next_page(READ_WAIT).await.map_err(world_failure)? {
            if let Some(frame) = split_frames(&chunk.data.0)?.first() {
                return Ok(Some(frame.to_vec()));
            }
        }
    }
    Ok(None)
}

/// Decodes bytes into `T` as a `Uint8Array` of them.
fn bytes_value<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    let text = crate::devalue::to_string(&Uint8Array(bytes.to_vec()))?;
    Ok(crate::devalue::from_str(&text)?)
}

/// A handle of a run's stream that steps read, as the Workflow SDK's
/// `ReadableStream` passes between steps and workflow code: it holds the
/// stream's name, and serializes as the SDK's `ReadableStream` value, so
/// the SDK's steps and clients read it too.
///
/// A step makes one with [`readable_stream`](crate::stream::readable_stream) and
/// returns it, and workflow code passes it on to other steps, which read it
/// with [`get_reader`](Self::get_reader), or returns it, for a client to read
/// with [`get_reader`](Self::get_reader) or [`Run::reader_of`]. A client gets
/// one of a run's stream with [`Run::readable`]. `T` is the type its values are
/// decoded into.
///
/// A handle is bound to the run whose stream it names: the run of the step
/// or workflow code that decoded it, or the run whose result
/// [`Run::return_value`] decoded. Passed within its run, between workflow code
/// and steps, it keeps naming the run's stream. Passed to another run, as
/// the Workflow SDK passes a `ReadableStream`, it names a copy of the
/// stream in that run, from the handle's start index, which is written
/// until the stream is closed:
///
/// - in the arguments of a [`start`](crate::start()), from a client, a
///   step or workflow code, the copy is a new stream of the run started,
///   written once the run is created, and, with a hook, admitted;
/// - in a step's return value, a handle of another run's stream is copied
///   into the step's run in the background, the step's completion not
///   waiting for it, each attempt into a fresh stream, as are the handles
///   of a run's result a workflow waits for;
/// - in a hook's payload, it is copied into the hook's run, and the resume
///   waits until the copy is written and closed before it sends the
///   payload.
///
/// The values copied are sealed to the run they are copied into, and the
/// handles they hold of the stream's run are copied too. A handle that is
/// not bound to a run, such as one decoded outside a run with
/// [`devalue::from_str`](crate::devalue::from_str), can't be passed to
/// another run. [`piped`](Self::piped) waits for the copy the latest start
/// made.
///
/// A handle a Workflow SDK step made of a body in memory (`bodyInit`), such
/// as a `Response`'s, reads that body as one chunk.
pub struct ReadableStream<T = Value> {
    name: Option<String>,
    kind: Option<String>,
    start_index: Option<i64>,
    framing: Option<String>,
    body_init: Option<Value>,
    /// The source a start pipes into the stream, for a handle made of one.
    pipe: Option<Arc<Pipe>>,
    /// The run whose stream the handle names.
    bound: Option<Arc<Bound>>,
    _value: Marker<T>,
}

impl<T> ReadableStream<T> {
    /// A handle of the object stream `name`.
    pub(crate) fn named(name: String) -> Self {
        ReadableStream {
            name: Some(name),
            kind: None,
            start_index: None,
            framing: None,
            body_init: None,
            pipe: None,
            bound: None,
            _value: Marker::default(),
        }
    }

    /// The handle bound to the run of `binding`.
    pub(crate) fn bound_to(mut self, binding: Binding) -> Self {
        self.bound = Some(Arc::new(Bound {
            run: binding,
            copied: Mutex::new(None),
        }));
        self
    }

    /// The handle's binding.
    pub(crate) fn binding(&self) -> Option<&Arc<Bound>> {
        self.bound.as_ref()
    }

    /// The index of the chunk the handle starts at.
    pub(crate) fn start_index(&self) -> i64 {
        self.start_index.unwrap_or(0)
    }

    /// A handle of a new stream that a start pipes `pipe`'s source into: a
    /// byte stream framed as `framing`, or an object stream without one.
    pub(crate) fn piped_from(framing: Option<&str>, pipe: Arc<Pipe>) -> Self {
        ReadableStream {
            name: Some(format!("strm_{}", crate::client::ulid())),
            kind: framing.map(|_| "bytes".to_owned()),
            start_index: None,
            framing: framing.map(str::to_owned),
            body_init: None,
            pipe: Some(pipe),
            bound: None,
            _value: Marker::default(),
        }
    }

    /// The source a start pipes into the stream, for a handle made of one.
    pub(crate) fn pipe(&self) -> Option<&Arc<Pipe>> {
        self.pipe.as_ref()
    }

    /// The stream's stored name, or `None` for a body held in the handle.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Reports whether the stream is a byte stream (`type: 'bytes'`), whose
    /// chunks are bytes rather than payloads.
    pub fn is_bytes(&self) -> bool {
        self.kind.as_deref() == Some("bytes")
    }

    /// The same handle, decoding its values into `V`.
    pub fn cast<V>(self) -> ReadableStream<V> {
        ReadableStream {
            name: self.name,
            kind: self.kind,
            start_index: self.start_index,
            framing: self.framing,
            body_init: self.body_init,
            pipe: self.pipe,
            bound: self.bound,
            _value: Marker::default(),
        }
    }

    /// Returns a reader of the stream: of the run the handle is bound to,
    /// or, for one that is not bound, of the running step's run. It fails
    /// in workflow code.
    pub fn get_reader(&self) -> Result<StreamReader<T>, Error> {
        if let Some(bound) = &self.bound {
            refuse_in_workflow("ReadableStream::get_reader")?;
            let run = &bound.run;
            return Ok(self.reader_in(
                run.world.clone(),
                run.run_id.clone(),
                run.deployment_id.clone(),
            ));
        }
        let step = step_scope("ReadableStream::get_reader")?;
        let run = &step.invocation.run;
        Ok(self.reader_in(
            step.world.clone(),
            run.run_id.clone(),
            Some(run.deployment_id.clone()),
        ))
    }

    /// Reads the whole of a byte stream's bytes once it is closed, as a
    /// webhook's request and response bodies are read: its `bodyInit`, or
    /// the stream of run `run_id` it names.
    pub(crate) async fn read_bytes(
        &self,
        world: Arc<dyn World>,
        run_id: RunId,
    ) -> Result<Vec<u8>, Error> {
        match &self.name {
            Some(name) => {
                let framed = self.framing.as_deref() == Some(FRAMED_V1);
                read_byte_stream(world, run_id, name.clone(), framed).await
            }
            None => Ok(body_bytes(self.body_init.as_ref())),
        }
    }

    fn reader_in(
        &self,
        world: Arc<dyn World>,
        run_id: RunId,
        deployment_id: Option<String>,
    ) -> StreamReader<T> {
        let framing = match (self.is_bytes(), self.framing.as_deref()) {
            (false, _) => Framing::Values,
            (true, Some(FRAMED_V1)) => Framing::FramedBytes,
            (true, _) => Framing::Bytes,
        };
        match &self.name {
            Some(name) => StreamReader::of_stream(
                world,
                run_id,
                deployment_id,
                name.clone(),
                framing,
                self.start_index.unwrap_or(0),
            ),
            None => StreamReader::from_state(ReaderState {
                source: Source::Body(Some(body_bytes(self.body_init.as_ref()))),
                framing,
                start_index: 0,
                buffered: VecDeque::new(),
                trace: ReadTrace::default(),
            }),
        }
    }
}

impl<T> ReadableStream<T> {
    /// The handle bound to the run it is decoded in, when it names a
    /// stream.
    fn bound_to_current(self) -> Self {
        match Binding::current() {
            Some(binding) if self.name.is_some() => self.bound_to(binding),
            _ => self,
        }
    }
}

/// The bytes of a `bodyInit`: a string's UTF-8, or a byte array's bytes.
fn body_bytes(body: Option<&Value>) -> Vec<u8> {
    let Some(body) = body else {
        return Vec::new();
    };
    if let Some(text) = body.as_str() {
        return text.as_bytes().to_vec();
    }
    crate::devalue::from_value::<Uint8Array>(body.clone())
        .map(|bytes| bytes.0)
        .unwrap_or_default()
}

impl<T> Clone for ReadableStream<T> {
    fn clone(&self) -> Self {
        ReadableStream {
            name: self.name.clone(),
            kind: self.kind.clone(),
            start_index: self.start_index,
            framing: self.framing.clone(),
            body_init: self.body_init.clone(),
            pipe: self.pipe.clone(),
            bound: self.bound.clone(),
            _value: Marker::default(),
        }
    }
}

impl<T> std::fmt::Debug for ReadableStream<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadableStream")
            .field("name", &self.name)
            .field("type", &self.kind)
            .field("start_index", &self.start_index)
            .field("framing", &self.framing)
            .field("body_init", &self.body_init)
            .field("piped", &self.pipe.is_some())
            .field(
                "run_id",
                &self.bound.as_ref().map(|bound| &bound.run.run_id.0),
            )
            .finish()
    }
}

impl<T> PartialEq for ReadableStream<T> {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.kind == other.kind
            && self.start_index == other.start_index
            && self.framing == other.framing
            && self.body_init == other.body_init
    }
}

/// The Workflow SDK's `ReadableStream` value.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadableWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    start_index: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    framing: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body_init: Option<Value>,
}

impl<T> Serialize for ReadableStream<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut wire = ReadableWire {
            name: self.name.clone(),
            kind: self.kind.clone(),
            start_index: self.start_index,
            framing: self.framing.clone(),
            body_init: self.body_init.clone(),
        };
        if let (Some(pipe), Some(name)) = (&self.pipe, &self.name) {
            crate::argument_streams::claim(name, pipe).map_err(serde::ser::Error::custom)?;
        } else if let Some(copy) =
            crate::argument_streams::copy(self).map_err(serde::ser::Error::custom)?
        {
            // A copy starts at the handle's start index.
            wire.name = Some(copy);
            wire.start_index = None;
        }
        serializer.serialize_newtype_struct("$workflow::devalue::ReadableStream", &wire)
    }
}

impl<'de, T> Deserialize<'de> for ReadableStream<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire: ReadableWire = reduced(deserializer, "ReadableStream")?;
        if wire.name.as_deref().is_none_or(str::is_empty) && wire.body_init.is_none() {
            return Err(serde::de::Error::custom(
                "a ReadableStream with neither a name nor a bodyInit",
            ));
        }
        Ok(ReadableStream {
            name: wire.name.filter(|name| !name.is_empty()),
            kind: wire.kind,
            start_index: wire.start_index,
            framing: wire.framing,
            body_init: wire.body_init,
            pipe: None,
            bound: None,
            _value: Marker::default(),
        }
        .bound_to_current())
    }
}

#[cfg(test)]
mod tests {
    use workflow_sdk_rs_core::envelope::{Compression, Encryption};

    use super::*;
    use crate::client::wrap_compressed;

    fn frame(text: &str, encryption: Encryption<'_>) -> Vec<u8> {
        let payload = wrap_compressed(text, Compression::None, encryption).0;
        let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&payload);
        frame
    }

    #[test]
    fn chunks_open_with_the_runs_keys() {
        let keys = RunKeys::new(&[9; 32]);
        let public = keys.public_key();
        let mut chunk = frame(r#"["sealed"]"#, Encryption::Sealed(&public));
        chunk.extend(frame(r#"["encrypted"]"#, Encryption::Run(&keys)));
        chunk.extend(frame(r#"["plain"]"#, Encryption::None));
        assert!(encrypted(&chunk).unwrap());
        let values: Vec<String> = decode_chunk(&chunk, Framing::Values, Some(&keys)).unwrap();
        assert_eq!(values, ["sealed", "encrypted", "plain"]);
        // Without the keys, an encrypted frame can't be read.
        assert!(decode_chunk::<String>(&chunk, Framing::Values, None).is_err());
        let plain = frame(r#"["plain"]"#, Encryption::None);
        assert!(!encrypted(&plain).unwrap());
    }

    #[test]
    fn cut_frames_fail() {
        assert!(split_frames(&[0, 0, 0, 9, 1]).is_err());
        assert!(split_frames(&[0, 0]).is_err());
        assert_eq!(split_frames(&[]).unwrap(), Vec::<&[u8]>::new());
    }
}
