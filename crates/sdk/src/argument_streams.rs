//! Streams passed from one run to another, as the Workflow SDK passes a
//! `ReadableStream` in a start's arguments, a step's return value or a
//! hook's payload.
//!
//! [`ReadableStream::from_stream`] and [`ReadableStream::from_byte_stream`]
//! make a handle of a source of chunks. A handle made of a source
//! serializes as the SDK's `ReadableStream` value: the name of a new
//! stream, `strm_` and a ULID. Serializing it claims its source for the
//! value being serialized, which pipes it in the background once that value
//! is delivered: once a start's run is created, and, for a start with a
//! hook, admitted, or once a step completes, in the background, and before
//! a hook's payload is sent, which waits for every pipe. A start that fails
//! or is refused never reads the source, nor does an attempt that fails.
//!
//! A handle bound to a run, which names that run's stream, is copied the
//! same way: it serializes as the name of a new stream of the run the value
//! is delivered to, into which the stream is copied from the handle's start
//! index until it is closed. A handle passed within its own run keeps its
//! name, in a step's return value and a hook's payload too. Each attempt of
//! a step names new copies, so a retried attempt copies into a fresh
//! stream. In workflow code, the copies of a child run's arguments are named
//! from the run's seed, so a replay and a retried start step name the same,
//! and the start step copies them once it creates the child, continuing
//! after the chunks an earlier attempt copied.

use std::cell::RefCell;
use std::sync::{Arc, Mutex};

use futures_util::stream::{BoxStream, Stream, StreamExt};
use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope::{Compression, RunKeys};
use workflow_sdk_rs_core::protocol::client::StreamsGetInfoInput;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply};

use crate::client::{world_failure, wrap_compressed};
use crate::devalue::{Uint8Array, Value};
use crate::reader::{
    Binding, FRAMED_V1, Pager, ReadableStream, decoding_for, encrypted_payload, lookup_keys,
    open_payload, split_frames,
};
use crate::resume::WriteKey;
use crate::worlds::{BoxFuture, World};
use crate::writer::{frame, open_writer};
use crate::{Error, devalue, executor};

/// A value of a source's, encoded when the pipe writes it, so a stream in
/// it is claimed by the same run.
type Encode = Box<dyn FnOnce() -> Result<String, devalue::Error> + Send>;

/// The chunks of a source.
enum Source {
    /// Values, each written as one payload frame.
    Values(BoxStream<'static, Result<Encode, Error>>),
    /// Bytes, each written as one `framed-v1` frame.
    Bytes(BoxStream<'static, Result<Vec<u8>, Error>>),
    /// A run's stream, copied chunk by chunk.
    Stream(RunStream),
}

/// A stream of a run that is copied into another run.
struct RunStream {
    run: Binding,
    name: String,
    start_index: i64,
    /// Reports a byte stream, whose chunks are copied as they are.
    bytes: bool,
    /// Skips the chunks the copy already holds, so a retried start that
    /// copies again into the same stream continues it.
    resume: bool,
}

/// The source of a handle made with [`ReadableStream::from_stream`] or
/// [`ReadableStream::from_byte_stream`] until a value claims it, or of a
/// copy of a run's stream, and how its pipe ended.
pub(crate) struct Pipe {
    source: Mutex<Option<Source>>,
    outcome: tokio::sync::watch::Sender<Option<Outcome>>,
}

/// How a pipe ended.
#[derive(Clone)]
enum Outcome {
    /// The source was written and the stream closed.
    Piped,
    /// The source or a write failed, and the stream was aborted.
    Failed(Error),
    /// The start the handle was passed to failed or was refused, so the
    /// source was never read.
    NotPiped,
}

impl Pipe {
    fn new(source: Option<Source>) -> Arc<Pipe> {
        Arc::new(Pipe {
            source: Mutex::new(source),
            outcome: tokio::sync::watch::channel(None).0,
        })
    }

    fn end(&self, outcome: Outcome) {
        self.outcome.send_replace(Some(outcome));
    }

    /// Waits for the pipe to end.
    pub(crate) async fn wait(&self) -> Result<(), Error> {
        let mut outcome = self.outcome.subscribe();
        let ended = outcome
            .wait_for(Option::is_some)
            .await
            .expect("the pipe holds its sender")
            .clone();
        match ended.expect("the outcome is set") {
            Outcome::Piped => Ok(()),
            Outcome::Failed(error) => Err(error),
            Outcome::NotPiped => Err(Error::new(
                "the stream was not piped because its start failed",
            )),
        }
    }
}

impl<T> ReadableStream<T> {
    /// Returns a handle of a new object stream that a start pipes `source`
    /// into, for passing a stream in a run's arguments, as the Workflow
    /// SDK's `start` takes a `ReadableStream`:
    ///
    /// ```ignore
    /// let lines = futures::stream::iter(["a", "b"].map(|line| Ok::<_, workflow::Error>(line.to_owned())));
    /// let run = workflow::start(summarize, ReadableStream::from_stream(lines)).await?;
    /// ```
    ///
    /// The workflow receives the handle as a `ReadableStream<T>` and reads it
    /// in a step with [`get_reader`](Self::get_reader). Once the start
    /// succeeds, and, with a hook, once its run is admitted, the source's
    /// values are written to the run's stream in the background, encrypted for
    /// the run as [`Run::writer`](crate::Run::writer) encrypts them, and the
    /// stream is closed when the source ends. A source error leaves the stream
    /// open with what was written, as the SDK aborts it, and is logged;
    /// [`piped`](Self::piped) reports how the pipe ended.
    ///
    /// The handle is passed once, outside workflow code, whose replays
    /// can't read a source: to a start, as a step's return value, piped
    /// into the step's run once the step completes, or in a hook's payload,
    /// piped into the hook's run before the payload is sent. Serializing
    /// it anywhere else fails.
    pub fn from_stream<S, E>(source: S) -> Self
    where
        S: Stream<Item = Result<T, E>> + Send + 'static,
        T: Serialize + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let values = source.map(|item| match item {
            Ok(value) => Ok(Box::new(move || devalue::to_string(&value)) as Encode),
            Err(error) => Err(source_error(error)),
        });
        ReadableStream::piped_from(None, Pipe::new(Some(Source::Values(values.boxed()))))
    }

    /// Waits until the stream a start passed the handle to is piped: `Ok`
    /// once it was written and closed, and the source's, the read's or the
    /// write's error when the pipe failed. A handle whose start failed or
    /// was refused fails at once, its source unread. For a handle made with
    /// [`from_stream`](Self::from_stream) or
    /// [`from_byte_stream`](ReadableStream::from_byte_stream), call it on a
    /// clone of the handle passed; it waits until that start ends. For a
    /// handle of a run's stream, it waits for the copy the latest start it
    /// was passed to made, which ends once the stream is closed. Any other
    /// handle is ready at once.
    pub async fn piped(&self) -> Result<(), Error> {
        let copied = self.binding().and_then(|bound| {
            bound
                .copied
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        });
        match self.pipe().or(copied.as_ref()) {
            Some(pipe) => pipe.wait().await,
            None => Ok(()),
        }
    }
}

impl ReadableStream<Uint8Array> {
    /// Returns a handle of a new byte stream (`type: 'bytes'`) that a start
    /// pipes `source` into, as [`from_stream`](ReadableStream::from_stream)
    /// does for values: each chunk is written as it is, in the `framed-v1`
    /// framing, and read as a [`Uint8Array`]. A byte stream's chunks are
    /// not encrypted, as the Workflow SDK writes them.
    pub fn from_byte_stream<S, B, E>(source: S) -> Self
    where
        S: Stream<Item = Result<B, E>> + Send + 'static,
        B: Into<Vec<u8>>,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let bytes = source.map(|item| item.map(Into::into).map_err(source_error));
        ReadableStream::piped_from(
            Some(FRAMED_V1),
            Pipe::new(Some(Source::Bytes(bytes.boxed()))),
        )
    }
}

fn source_error(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    let error: Box<dyn std::error::Error + Send + Sync> = error.into();
    Error::from_dyn(error.as_ref())
}

/// Where the value being serialized is delivered.
pub(crate) enum Target {
    /// To a run outside workflow code: the run a start creates, the step's
    /// run its return value is recorded in, or a hook's run. The handles of
    /// the run it names, when it names one, keep their names; any other
    /// run's are copied.
    Run(Option<RunId>),
    /// To a child run workflow code starts, whose copies the start step
    /// makes: the handles of the workflow's run name copies named from the
    /// run's seed.
    Child,
}

/// The streams the value being serialized claims.
struct Collector {
    target: Target,
    streams: ArgumentStreams,
}

thread_local! {
    /// The streams claimed by the value being serialized for another run.
    static CLAIMED: RefCell<Option<Collector>> = const { RefCell::new(None) };
}

/// A source a value claimed, under the name of its stream.
struct Claimed {
    name: String,
    pipe: Arc<Pipe>,
    source: Option<Source>,
    /// The handle's binding, stream and start index, for a copy, so a
    /// handle serialized again names the same copy.
    copy_of: Option<(usize, String, i64)>,
}

impl Drop for Claimed {
    fn drop(&mut self) {
        if self.source.is_some() {
            self.pipe.end(Outcome::NotPiped);
        }
    }
}

/// A stream of a run that a child run's start step copies into the child:
/// the stream `name` from `start_index`, as the stream `copy`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ChildStream {
    name: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    start_index: i64,
    /// Reports a byte stream.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    bytes: bool,
    copy: String,
}

fn is_zero(index: &i64) -> bool {
    *index == 0
}

/// The sources a value claimed, piped into the run it is delivered to once
/// it is. Dropped unpiped, each reports it was not piped.
#[derive(Default)]
pub(crate) struct ArgumentStreams {
    claimed: Vec<Claimed>,
    children: Vec<ChildStream>,
}

/// Runs `serialize` for `target`, collecting the sources of the handles it
/// serializes.
pub(crate) fn collect<R>(target: Target, serialize: impl FnOnce() -> R) -> (R, ArgumentStreams) {
    let collector = Collector {
        target,
        streams: ArgumentStreams::default(),
    };
    let outer = CLAIMED.with(|claimed| claimed.replace(Some(collector)));
    let serialized = serialize();
    let collector = CLAIMED.with(|claimed| claimed.replace(outer));
    let streams = collector.map(|collector| collector.streams);
    (serialized, streams.unwrap_or_default())
}

/// Claims `pipe`'s source for the value being serialized, as the stream
/// `name`.
pub(crate) fn claim(name: &str, pipe: &Arc<Pipe>) -> Result<(), String> {
    CLAIMED.with(|claimed| {
        let mut claimed = claimed.borrow_mut();
        let Some(Collector {
            target: Target::Run(_),
            streams,
        }) = claimed.as_mut()
        else {
            return Err("a ReadableStream made from a source is passed only outside workflow code, to a start, a hook's resume or as a step's return value".to_owned());
        };
        if streams
            .claimed
            .iter()
            .any(|other| Arc::ptr_eq(&other.pipe, pipe))
        {
            return Ok(());
        }
        let source = pipe
            .source
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .ok_or("a ReadableStream made from a source is passed once only")?;
        streams.claimed.push(Claimed {
            name: name.to_owned(),
            pipe: pipe.clone(),
            source: Some(source),
            copy_of: None,
        });
        Ok(())
    })
}

/// Returns the name of the copy of `handle`'s stream the value being
/// serialized delivers, or `None` when the handle keeps its name: outside
/// such a value, for a body, and within the handle's own run.
pub(crate) fn copy<T>(handle: &ReadableStream<T>) -> Result<Option<String>, String> {
    let Some(name) = handle.name() else {
        return Ok(None);
    };
    let bound = handle.binding();
    let start_index = handle.start_index();
    let bytes = handle.is_bytes();
    CLAIMED.with(|claimed| {
        let mut claimed = claimed.borrow_mut();
        let Some(collector) = claimed.as_mut() else {
            return Ok(None);
        };
        match &collector.target {
            Target::Run(keep) => {
                let Some(bound) = bound else {
                    return Err(format!(
                        "the ReadableStream {name:?} is not bound to a run, so it can't be passed to another run: pass one a step, workflow code or a run's result decoded, or one Run::readable returns"
                    ));
                };
                if keep.as_ref() == Some(&bound.run.run_id) {
                    return Ok(None);
                }
                let key = (Arc::as_ptr(bound) as usize, name.to_owned(), start_index);
                let streams = &mut collector.streams;
                if let Some(copied) = streams
                    .claimed
                    .iter()
                    .find(|claimed| claimed.copy_of.as_ref() == Some(&key))
                {
                    return Ok(Some(copied.name.clone()));
                }
                let copy = format!("strm_{}", crate::client::ulid());
                let pipe = Pipe::new(None);
                *bound
                    .copied
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(pipe.clone());
                streams.claimed.push(Claimed {
                    name: copy.clone(),
                    pipe,
                    source: Some(Source::Stream(RunStream {
                        run: bound.run.clone(),
                        name: name.to_owned(),
                        start_index,
                        bytes,
                        resume: false,
                    })),
                    copy_of: Some(key),
                });
                Ok(Some(copy))
            }
            Target::Child => {
                let current = executor::with_replay(|replay| replay.run.run_id.clone());
                if let Some(bound) = bound
                    && Some(&bound.run.run_id) != current.as_ref()
                {
                    return Err(format!(
                        "the ReadableStream {name:?} names a stream of run {}, not of the workflow's run",
                        bound.run.run_id.0
                    ));
                }
                let children = &mut collector.streams.children;
                if let Some(child) = children
                    .iter()
                    .find(|child| child.name == name && child.start_index == start_index)
                {
                    return Ok(Some(child.copy.clone()));
                }
                let ulid = executor::with_replay(|replay| replay.command(Command::Ulid));
                let Some(Some(CommandReply::Ulid { ulid })) = ulid else {
                    return Err("the workflow's run stopped".to_owned());
                };
                let copy = format!("strm_{ulid}");
                children.push(ChildStream {
                    name: name.to_owned(),
                    start_index,
                    bytes,
                    copy: copy.clone(),
                });
                Ok(Some(copy))
            }
        }
    })
}

/// Pipes the streams a step's return value claimed into the step's run in
/// the background, values sealed to the run's public key, as the Workflow
/// SDK's step pipes a `ReadableStream` it returns into a new stream of its
/// run without waiting for it. Each attempt names new streams, so a retried
/// step leaves an earlier attempt's copies unread.
pub(crate) fn spawn_returned(step: Arc<crate::step::StepScope>, streams: ArgumentStreams) {
    if streams.is_empty() {
        return;
    }
    tokio::spawn(async move {
        let run_id = step.invocation.run.run_id.clone();
        match crate::writer::own_key(&step).await {
            Ok(key) => {
                let key = match key {
                    WriteKey::Run(keys) => WriteKey::Sealed(keys.public_key()),
                    key => key,
                };
                streams.spawn(&step.world, &run_id, &key);
            }
            Err(error) => tracing::warn!(
                workflow_run_id = %run_id.0,
                error = %error,
                "streams a step returned were not piped"
            ),
        }
    });
}

/// Returns devalue text read from a value of `source`'s run with the
/// handles it holds bound to that run, so the value being serialized
/// copies them, and its writers that name no run given that run's ID.
pub(crate) fn rebind(text: &str, source: &Binding) -> Result<String, devalue::Error> {
    if !text.contains("\"ReadableStream\"") && !text.contains("\"WritableStream\"") {
        return Ok(text.to_owned());
    }
    let mut value: Value = devalue::from_str(text)?;
    rebind_value(&mut value, source)?;
    devalue::to_string(&value)
}

fn rebind_value(value: &mut Value, source: &Binding) -> Result<(), devalue::Error> {
    match value {
        Value::Typed(tag, _) if tag == "ReadableStream" => {
            let handle: ReadableStream<Value> =
                decoding_for(source.clone(), || devalue::from_value(value.clone()))?;
            *value = devalue::to_value(&handle)?;
        }
        Value::Typed(tag, inner) if tag == "WritableStream" => {
            if let Value::Object(fields) = inner.as_mut()
                && !fields.iter().any(|(key, _)| key == "runId")
            {
                fields.push(("runId".to_owned(), Value::String(source.run_id.0.clone())));
            }
        }
        Value::Typed(_, inner) => rebind_value(inner, source)?,
        Value::Array(items) => {
            for item in items {
                rebind_value(item, source)?;
            }
        }
        Value::Object(fields) => {
            for (_, field) in fields {
                rebind_value(field, source)?;
            }
        }
        _ => {}
    }
    Ok(())
}

impl ArgumentStreams {
    /// The streams of the workflow's run a child's start step copies.
    pub(crate) fn into_children(self) -> Vec<ChildStream> {
        let ArgumentStreams { claimed, children } = self;
        debug_assert!(claimed.is_empty(), "workflow code claims no sources");
        children
    }

    /// The copies a child's start step makes of the streams `children` of
    /// the run `parent`, continuing those an earlier attempt made.
    pub(crate) fn of_children(parent: &Binding, children: Vec<ChildStream>) -> Self {
        let claimed = children
            .into_iter()
            .map(|child| Claimed {
                name: child.copy,
                pipe: Pipe::new(None),
                source: Some(Source::Stream(RunStream {
                    run: parent.clone(),
                    name: child.name,
                    start_index: child.start_index,
                    bytes: child.bytes,
                    resume: true,
                })),
                copy_of: None,
            })
            .collect();
        ArgumentStreams {
            claimed,
            children: Vec::new(),
        }
    }

    /// Reports that the value claimed no streams.
    pub(crate) fn is_empty(&self) -> bool {
        self.claimed.is_empty() && self.children.is_empty()
    }

    /// Pipes each source into its stream of run `run_id`, as
    /// [`spawn`](Self::spawn) does, and waits until every pipe ends: a copy
    /// once its stream is closed. It fails with the first pipe's error.
    pub(crate) async fn pipe(
        self,
        world: &Arc<dyn World>,
        run_id: &RunId,
        key: &WriteKey,
    ) -> Result<(), Error> {
        let pipes: Vec<_> = self
            .claimed
            .iter()
            .map(|claimed| claimed.pipe.clone())
            .collect();
        self.spawn(world, run_id, key);
        for pipe in pipes {
            pipe.wait().await?;
        }
        Ok(())
    }

    /// Pipes each source into its stream of run `run_id` in the
    /// background, writing values with `key`. A pipe that fails aborts its
    /// stream and logs a warning.
    pub(crate) fn spawn(self, world: &Arc<dyn World>, run_id: &RunId, key: &WriteKey) {
        for mut claimed in self.claimed {
            let Some(source) = claimed.source.take() else {
                continue;
            };
            let pipe = claimed.pipe.clone();
            let name = std::mem::take(&mut claimed.name);
            let run_id = run_id.clone();
            let piping = pipe_into(
                world.clone(),
                run_id.clone(),
                name.clone(),
                source,
                key.clone(),
            );
            tokio::spawn(async move {
                match piping.await {
                    Ok(()) => pipe.end(Outcome::Piped),
                    Err(error) => {
                        tracing::warn!(
                            workflow_run_id = %run_id.0,
                            stream = %name,
                            error = %error,
                            "Background flush of workflow argument streams failed"
                        );
                        pipe.end(Outcome::Failed(error));
                    }
                }
            });
        }
    }
}

/// Writes `source` to run `run_id`'s stream `name` and closes it, or, when
/// the source or a write fails, stores what was written and aborts. A copy
/// that resumes continues after the chunks the stream holds, and does
/// nothing once it is closed.
fn pipe_into(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    source: Source,
    key: WriteKey,
) -> BoxFuture<'static, Result<(), Error>> {
    Box::pin(async move {
        let mut skip = 0;
        if let Source::Stream(stream) = &source
            && stream.resume
        {
            let target = StreamsGetInfoInput {
                run_id: run_id.clone(),
                name: name.clone(),
            };
            let info = world
                .streams()
                .get_info(target)
                .await
                .map_err(world_failure)?;
            if info.done {
                return Ok(());
            }
            skip = (info.tail_index + 1).max(0) as u64;
        }
        let writer = open_writer(world.clone(), run_id.clone(), name, key.clone()).await?;
        let written = async {
            match source {
                Source::Values(mut values) => {
                    while let Some(encode) = values.next().await {
                        let (text, nested) = collect(Target::Run(None), encode?);
                        nested.spawn(&world, &run_id, &key);
                        writer.write_encoded(&text?).await?;
                    }
                }
                Source::Bytes(mut chunks) => {
                    while let Some(chunk) = chunks.next().await {
                        writer.write_raw(frame(&chunk?)).await?;
                    }
                }
                Source::Stream(stream) => {
                    copy_stream(&world, &run_id, &writer, stream, skip, &key).await?;
                }
            }
            Ok::<_, Error>(())
        }
        .await;
        match written {
            Ok(()) => writer.close().await,
            Err(error) => {
                writer.abort().await;
                Err(error)
            }
        }
    })
}

/// Copies `stream` into `writer`'s stream of run `run_id`, each chunk as one
/// chunk, after the first `skip`: a byte stream's chunks as they are, and an
/// object stream's values written with `key`, the handles they hold of the
/// stream's run copied into run `run_id` too. It waits for the chunks
/// written while it copies, until the stream is closed.
async fn copy_stream(
    world: &Arc<dyn World>,
    run_id: &RunId,
    writer: &crate::writer::StreamWriter,
    stream: RunStream,
    skip: u64,
    key: &WriteKey,
) -> Result<(), Error> {
    let source = stream.run;
    let mut pager = Pager::new(
        source.world.clone(),
        source.run_id.clone(),
        stream.name,
        stream.start_index,
    );
    if !stream.bytes {
        pager = pager.reconnecting();
    }
    let mut keys: Option<Option<RunKeys>> = None;
    let mut copied = 0u64;
    while !pager.ended() {
        let chunks = pager.next_page(COPY_WAIT).await.map_err(world_failure)?;
        for chunk in chunks {
            let data = chunk.data.0;
            if data.is_empty() {
                continue;
            }
            copied += 1;
            if copied <= skip {
                continue;
            }
            if stream.bytes {
                writer.write_raw(data.to_vec()).await?;
                continue;
            }
            let mut out = Vec::with_capacity(data.len());
            for payload in split_frames(&data)? {
                if keys.is_none() && encrypted_payload(payload) {
                    let found = lookup_keys(
                        &source.world,
                        &source.run_id,
                        source.deployment_id.as_deref(),
                    )
                    .await?;
                    keys = Some(found);
                }
                let text = open_payload(payload, keys.clone().flatten().as_ref())?;
                let (text, nested) = collect(Target::Run(None), || rebind(&text, &source));
                nested.spawn(world, run_id, key);
                let sealed = wrap_compressed(&text?, Compression::None, key.encryption());
                out.extend(frame(&sealed.0));
            }
            writer.write_raw(out).await?;
        }
    }
    Ok(())
}

/// How long a copy's read waits for chunks before it asks again.
const COPY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

#[cfg(all(test, feature = "local"))]
mod tests {
    use workflow_sdk_rs_core::protocol::queue::{QueueHandlerResult, QueueMeta, QueuePayload};
    use workflow_sdk_rs_core::protocol::world::StreamsWriteMultiInput;

    use super::*;
    use crate::runtime::{Executor, Runtime};
    use crate::worlds::local::LocalWorld;
    use workflow_sdk_rs_core::protocol::client::StreamsCloseInput;

    /// Executes nothing: the test writes the streams itself.
    struct Idle;

    impl Executor for Idle {
        fn execute<'a>(
            &'a self,
            _: &'a Runtime,
            _: QueuePayload,
            _: QueueMeta,
        ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
            Box::pin(std::future::pending())
        }
    }

    fn value_frame(text: &str) -> Vec<u8> {
        frame(&wrap_compressed(text, Compression::None, WriteKey::None.encryption()).0)
    }

    async fn write(
        world: &Arc<dyn World>,
        run_id: &RunId,
        name: &str,
        texts: &[&str],
        close: bool,
    ) {
        let input = StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.to_owned(),
            chunks: texts.iter().map(|text| value_frame(text).into()).collect(),
        };
        world.streams().write_multi(input).await.unwrap();
        if close {
            let stream = StreamsCloseInput {
                run_id: run_id.clone(),
                name: name.to_owned(),
            };
            world.streams().close(stream).await.unwrap();
        }
    }

    async fn values(world: &Arc<dyn World>, run_id: &RunId, name: &str) -> Vec<String> {
        let mut pager = Pager::new(world.clone(), run_id.clone(), name.to_owned(), 0);
        let mut values = Vec::new();
        while !pager.ended() {
            for chunk in pager.next_page(std::time::Duration::ZERO).await.unwrap() {
                for payload in split_frames(&chunk.data.0).unwrap() {
                    values.push(open_payload(payload, None).unwrap());
                }
            }
        }
        values
    }

    /// Spawns the copies a child's start step makes, and waits for them.
    async fn copy_into_child(world: &Arc<dyn World>, parent: &Binding, child: &RunId) {
        let children = vec![ChildStream {
            name: "strm_source".to_owned(),
            start_index: 0,
            bytes: false,
            copy: "strm_copy".to_owned(),
        }];
        let streams = ArgumentStreams::of_children(parent, children);
        let pipes: Vec<_> = streams
            .claimed
            .iter()
            .map(|claimed| claimed.pipe.clone())
            .collect();
        streams.spawn(world, child, &WriteKey::None);
        for pipe in pipes {
            pipe.wait().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_retried_copy_continues_after_the_chunks_copied() {
        let world: Arc<dyn World> = Arc::new(LocalWorld::open_temp(Idle));
        let parent = RunId("wrun_01KPARENT0000000000000000".to_owned());
        let child = RunId("wrun_01KCHILD00000000000000000".to_owned());
        let source = Binding {
            world: world.clone(),
            run_id: parent.clone(),
            deployment_id: None,
        };
        write(&world, &parent, "strm_source", &["1", "2", "3", "4"], true).await;
        // An earlier attempt copied the first two chunks before it ended.
        write(&world, &child, "strm_copy", &["1", "2"], false).await;
        copy_into_child(&world, &source, &child).await;
        assert_eq!(
            values(&world, &child, "strm_copy").await,
            ["1", "2", "3", "4"]
        );
        // A copy that finished is not written again.
        copy_into_child(&world, &source, &child).await;
        assert_eq!(
            values(&world, &child, "strm_copy").await,
            ["1", "2", "3", "4"]
        );
    }
}
