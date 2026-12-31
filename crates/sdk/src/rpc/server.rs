//! [`Server`]: answers the RPC of a World.

use bytes::Bytes;
use ciborium::value::Value;
use http::{StatusCode, header};
use serde::de::DeserializeOwned;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use workflow_sdk_rs_core::protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_sdk_rs_core::protocol::entities::{self, Hook};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::queue::{QueueBatchInput, QueueInput};
use workflow_sdk_rs_core::protocol::world::Spec;

use super::server_events::{event_options, event_write};
use super::server_streams_write_session::{self, chunk_seq, write_dedupe};
use super::{Body, PATH, VERSION, VERSION_HEADER, server_events_subscribe, server_streams_read};
use crate::DeploymentId;
use crate::reader::{get_chunks, index_cursor, index_of_cursor};
use crate::start::start_deployment_id;
use crate::wire::{
    self, Failure, drop_empty, from_wire, get, incoming, int, integer, invalid, map, set, take,
    text, to_wire,
};
use crate::worlds::{
    EventsCreateInput, EventsGetInput, HooksGetByTokenInput, LocksTickInput, ResolveData,
    RunsCancelManyInput, RunsGetEncryptionKeyInput, RunsGetInput, RunsGetManyInput,
    RunsWaitForTerminalStatusInput, StreamsCreateWriteSessionInput, StreamsWriteMultiInput, World,
    WorldCapabilities, WorldError, WorldErrorCode, create_stream_write_session, unsupported,
    world_error,
};

/// The longest a request is held for `runs.waitForTerminalStatus` or
/// `streams.getChunks`.
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(30);

/// The inputs' lists, which a client may send as null when empty.
const LISTS: [&str; 5] = ["events", "runIds", "eventIds", "chunks", "messages"];

/// The largest RPC request body, which a framework should read at most.
pub const MAX_BODY: usize = 8 << 20;

/// Answers the RPC of a World: its calls at `POST <base>/rpc/{method}`, its
/// stream reads at `GET <base>/rpc/streams.read`, its stream writers' sockets
/// at `GET <base>/rpc/streams.writeSession` and, on a World with a feed, its
/// event feed at `GET <base>/rpc/events.subscribe`.
///
/// It reads the method from the end of the request's path, so it works
/// mounted under any base path, and does no authorization: mount it behind
/// the app's own check, since the RPC can read and change every run.
/// Clones share the World.
///
/// A socket needs the upgrade hyper adds to a request's extensions, so pass
/// the framework's extensions on. Without it, as on a framework or platform
/// that takes no WebSockets, the socket is refused and writers use the calls.
#[derive(Clone)]
pub struct Server {
    pub(crate) world: Arc<dyn World>,
    /// Set once a write session of the World proved to be no deduper, so
    /// that later writes open none.
    plain_sessions: Arc<AtomicBool>,
}

impl Server {
    /// Returns the server of `world`.
    pub fn new(world: impl World) -> Self {
        Server {
            world: Arc::new(world),
            plain_sessions: Arc::default(),
        }
    }

    /// Answers a request: a call's CBOR answer, or the frames of a stream
    /// read or an event feed as they arrive. It answers 404 for a path
    /// without a method, 405 for another HTTP method, 413 for a body over
    /// [`MAX_BODY`], 415 for a body that is not CBOR and 400 for a read
    /// whose query does not decode.
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Body> {
        self.world.use_request(request.headers());
        let uri = request.uri();
        let method = match uri.path().rfind(PATH) {
            Some(at) => &uri.path()[at + PATH.len()..],
            None => "",
        };
        match (request.method(), method) {
            (_, "") => refuse(StatusCode::NOT_FOUND, "not an RPC path"),
            (&http::Method::GET, "streams.read") => {
                server_streams_read::read(self.world.clone(), uri).await
            }
            (&http::Method::GET, "streams.writeSession") => {
                server_streams_write_session::upgrade(self.world.clone(), request)
            }
            (&http::Method::GET, "events.subscribe") => {
                server_events_subscribe::feed(self.world.clone(), uri).await
            }
            (&http::Method::POST, method) => self.call(method, &request).await,
            _ => {
                let mut response = refuse(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
                response
                    .headers_mut()
                    .insert(header::ALLOW, http::HeaderValue::from_static("POST"));
                response
            }
        }
    }

    /// Answers `POST /rpc/{method}`.
    async fn call(&self, method: &str, request: &http::Request<Bytes>) -> http::Response<Body> {
        if request.body().len() > MAX_BODY {
            return refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                "RPC request body is too large",
            );
        }
        let media_type = request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(|value| value.trim().to_ascii_lowercase());
        if media_type.as_deref() != Some(wire::CONTENT_TYPE) {
            return refuse(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Content-Type must be application/cbor",
            );
        }
        let answer = match self.answer(method, request).await {
            Ok(output) => map(vec![("output", output)]),
            Err(failure) => map(vec![("error", wire::rpc_error(&failure))]),
        };
        http::Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, wire::CONTENT_TYPE)
            .body(Body::full(wire::encode(&answer)))
            .expect("a valid response")
    }

    async fn answer(&self, method: &str, request: &http::Request<Bytes>) -> Result<Value, Failure> {
        if let Some(version) = request.headers().get(VERSION_HEADER)
            && version.as_bytes() != VERSION.to_string().as_bytes()
        {
            return Err(invalid(format!(
                "RPC version does not match server: client={} server={}",
                String::from_utf8_lossy(version.as_bytes()),
                VERSION
            )));
        }
        let input = if request.body().is_empty() {
            Value::Null
        } else {
            wire::decode(request.body()).map_err(invalid)?
        };
        let mut input = if input.is_null() { empty() } else { input };
        for list in LISTS {
            if get(&input, list).is_some_and(Value::is_null) {
                set(&mut input, list, Value::Array(Vec::new()));
            }
        }
        self.dispatch(method, input).await
    }

    /// Answers an RPC request.
    async fn dispatch(&self, method: &str, input: Value) -> Result<Value, Failure> {
        let world = &self.world;
        match method {
            "world.spec" => Ok(self.spec()),
            "world.getDeploymentId" => Ok(Value::Text(world.get_deployment_id())),
            "world.resolveLatestDeploymentId" => Ok(Value::Text(
                start_deployment_id(&**world, DeploymentId::Latest).await?,
            )),
            "world.createRunId" => {
                let region = text(&input, "region").unwrap_or_default();
                let id = match text(&input, "runId") {
                    Some(id) if !id.is_empty() => world.tag_run_id(id.to_owned(), region).await?,
                    _ => world.create_run_id(region).await?,
                };
                Ok(Value::Text(id))
            }
            "runs.get" => {
                let input = incoming(input, None);
                let run_id = run_id(&input)?;
                let resolve_data = if resolve_none(&input) {
                    ResolveData::None
                } else {
                    ResolveData::All
                };
                Ok(to_wire(&self.run(&run_id, resolve_data).await?))
            }
            "runs.list" => {
                let mut input = incoming(input, None);
                drop_empty(&mut input, &["workflowName"]);
                self.client_call("runs.list", input).await
            }
            "runs.waitForTerminalStatus" => {
                let input = incoming(input, None);
                let run_id = run_id(&input)?;
                let timeout = integer(&input, "timeout").unwrap_or(0).max(0) as u64;
                let wait = RunsWaitForTerminalStatusInput {
                    run_id,
                    timeout: Duration::from_millis(timeout).min(MAX_WAIT),
                    resolve_data: if resolve_none(&input) {
                        ResolveData::None
                    } else {
                        ResolveData::All
                    },
                };
                Ok(to_wire(&world.runs().wait_for_terminal_status(wait).await?))
            }
            "runs.getMany" => {
                if !world.features().get_many {
                    return Err(unsupported(method).into());
                }
                let input = incoming(input, None);
                let run_ids = run_ids(&input)?;
                let many = RunsGetManyInput {
                    run_ids,
                    resolve_data: if resolve_none(&input) {
                        ResolveData::None
                    } else {
                        ResolveData::All
                    },
                };
                let runs = world.runs().get_many(many).await?;
                Ok(Value::Array(
                    runs.iter()
                        .map(|run| run.as_ref().map_or(Value::Null, to_wire))
                        .collect(),
                ))
            }
            "runs.cancelMany" => {
                if !world.features().cancel_many {
                    return Err(unsupported(method).into());
                }
                let input: RunsCancelManyInput = decode(incoming(input, None))?;
                Ok(to_wire(&world.runs().cancel_many(input).await?))
            }
            "runs.setAttributes" => {
                let attributes = self.client_call(method, incoming(input, None)).await?;
                Ok(map(vec![("attributes", attributes)]))
            }
            "runs.deleteDataMany"
            | "steps.get"
            | "steps.list"
            | "hooks.get"
            | "streams.getInfo"
            | "streams.list" => self.client_call(method, incoming(input, None)).await,
            "runs.getEncryptionKey" => {
                let input = incoming(input, None);
                let key = RunsGetEncryptionKeyInput {
                    run_id: run_id(&input)?,
                    deployment_id: text(&input, "deploymentId").unwrap_or_default().to_owned(),
                };
                match world.get_encryption_key_for_run(key).await {
                    Ok(Some(key)) => Ok(Value::Bytes(key.0.to_vec())),
                    Ok(_) => Ok(Value::Null),
                    Err(error) if error.code == WorldErrorCode::Unimplemented => Ok(Value::Null),
                    Err(error) => Err(error.into()),
                }
            }
            "events.create" => {
                let mut input = incoming(input, None);
                let resolve = get(&input, "options").is_some_and(resolve_none);
                if let Some(options) = get(&input, "options").cloned() {
                    set(&mut input, "options", event_options(options));
                }
                if let Some(mut event) = take(&mut input, "event") {
                    // A run_created creates its run at the World's spec
                    // version unless it names one, and under a new ID when
                    // it names none.
                    if text(&event, "eventType") == Some("run_created") {
                        if integer(&event, "specVersion").unwrap_or(0) == 0 {
                            set(
                                &mut event,
                                "specVersion",
                                int(i64::from(world.spec_version())),
                            );
                        }
                        if text(&input, "runId").is_none_or(str::is_empty) {
                            set(
                                &mut input,
                                "runId",
                                Value::Text(world.create_run_id("").await?),
                            );
                        }
                    }
                    set(&mut input, "event", event_write(event));
                }
                let input: EventsCreateInput = decode(input)?;
                let run_id = input.run_id.clone();
                let result = world.events().create(input).await;
                self.event_answer(&run_id, result, resolve).await
            }
            "events.createBatch" => self.create_batch(incoming(input, None)).await,
            "events.get" => {
                let input = incoming(input, None);
                let get = EventsGetInput {
                    run_id: run_id(&input)?,
                    event_id: text(&input, "eventId").unwrap_or_default().into(),
                };
                let mut event = world.events().get(get).await.map_err(refusal)?.event;
                if resolve_none(&input) {
                    event.iter_mut().for_each(|event| event.strip_data());
                }
                Ok(to_wire(&event))
            }
            "events.list" => {
                let mut input = incoming(input, None);
                drop_empty(&mut input, &["runId"]);
                let input = decode(list_input(input))?;
                Ok(to_wire(&world.events().list(input).await?))
            }
            "events.listByCorrelationId" | "hooks.list" => {
                let mut input = incoming(input, None);
                drop_empty(&mut input, &["runId"]);
                self.client_call(method, input).await
            }
            "hooks.getByToken" => {
                let input = incoming(input, None);
                let token = text(&input, "token").unwrap_or_default();
                let mut hook = self.hook(token).await?;
                if resolve_none(&input) {
                    hook.strip_data();
                }
                Ok(to_wire(&hook))
            }
            "queue.queue" => {
                let input: QueueInput = decode(incoming(input, None))?;
                let result = world.queue(input).await?;
                Ok(map(vec![("messageId", Value::Text(result.message_id))]))
            }
            "queue.queueBatch" => self.queue_batch(decode(incoming(input, None))?).await,
            "locks.tick" => {
                let input: LocksTickInput = decode(incoming(input, None))?;
                let locks = world.locks().ok_or_else(|| unsupported("locks.tick"))?;
                Ok(to_wire(&locks.tick(input).await?))
            }
            "streams.write" | "streams.writeMulti" => {
                let input = incoming(input, None);
                let chunks = match get(&input, "chunks") {
                    Some(Value::Array(chunks)) => chunks.clone(),
                    _ => get(&input, "chunk").cloned().into_iter().collect(),
                };
                let chunks = chunks
                    .into_iter()
                    .map(|chunk| match chunk {
                        Value::Bytes(bytes) => Ok(Payload::from(bytes)),
                        _ => Err(invalid("a chunk is not bytes")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let run_id = run_id(&input)?;
                let name = text(&input, "name").unwrap_or_default().to_owned();
                let writer_id = text(&input, "writerId").unwrap_or_default().to_owned();
                if !writer_id.is_empty() && !self.plain_sessions.load(Ordering::Relaxed) {
                    let writer = StreamsCreateWriteSessionInput {
                        run_id: run_id.clone(),
                        name: name.clone(),
                        writer_id,
                    };
                    let mut session =
                        create_stream_write_session(self.world.clone(), writer).await?;
                    let result = match session.deduper() {
                        Some(deduper) => {
                            Some(write_dedupe(deduper, chunk_seq(&input), chunks.clone()).await)
                        }
                        None => None,
                    };
                    let _ = session.release().await;
                    if let Some(dedupe) = result {
                        return Ok(map(vec![("dedupe", Value::Text(dedupe?.to_owned()))]));
                    }
                    self.plain_sessions.store(true, Ordering::Relaxed);
                }
                let write = StreamsWriteMultiInput {
                    run_id,
                    name,
                    chunks,
                };
                world.streams().write_multi(write).await?;
                Ok(empty())
            }
            "streams.close" => {
                self.client_call(method, incoming(input, None)).await?;
                Ok(empty())
            }
            "streams.getChunks" => {
                let input: StreamsGetChunksInput = decode(chunks_input(incoming(input, None)))?;
                read_chunks(world.as_ref(), input).await
            }
            "analytics.usage.getRun" => {
                let input = incoming(input, None);
                crate::worlds::usage::run_usage(world.as_ref(), &run_id(&input)?).await
            }
            method if method.starts_with("analytics.") => {
                if !world.features().analytics {
                    return Err(unsupported(method).into());
                }
                self.client_call(method, incoming(input, None)).await
            }
            _ => Err(invalid(format!("unknown method {method:?}"))),
        }
    }

    /// The handshake.
    fn spec(&self) -> Value {
        // The RPC has no form for what these need: an invoke call, a held
        // message, a run's workflow code, and a hook resume that is refused
        // unless it is deduplicated.
        let capabilities = WorldCapabilities {
            invoke: false,
            experimental_queue_hold: false,
            dynamic_workflow_code: false,
            resolved_hook_resume: false,
            ..self.world.capabilities()
        };
        to_wire(&Spec {
            rpc_version: VERSION,
            spec_version: self.world.spec_version(),
            deployment_id: self.world.get_deployment_id(),
            environment: self.world.get_environment(),
            capabilities,
            features: self.world.features(),
        })
    }

    /// Makes a client call from its RPC input, and answers its result.
    async fn client_call(&self, method: &str, input: Value) -> Result<Value, Failure> {
        let mut input = list_input(input);
        if method == "analytics.runs.list" {
            one_status(&mut input)?;
        }
        let call: ClientCall = decode(map(vec![
            ("method", Value::Text(method.to_owned())),
            ("input", input),
        ]))?;
        let result = match crate::worlds::client_call(self.world.as_ref(), call).await {
            Err(error) if error.code == WorldErrorCode::NotFound && method == "hooks.get" => {
                return Err(Failure {
                    error: Box::new(
                        WorldErrorCode::NotFound.into_error("hook_not_found", error.message),
                    ),
                    details: None,
                    also: Vec::new(),
                });
            }
            result => result.map_err(refusal)?,
        };
        Ok(client_output(result))
    }

    /// Reads a run, with its payloads unless `resolve_data` leaves them
    /// out.
    pub(crate) async fn run(
        &self,
        run_id: &RunId,
        resolve_data: ResolveData,
    ) -> Result<entities::Run, Failure> {
        let input = RunsGetInput {
            run_id: run_id.clone(),
            resolve_data,
        };
        Ok(self.world.runs().get(input).await?)
    }

    /// Looks a hook up by its token.
    pub(crate) async fn hook(&self, token: &str) -> Result<Hook, Failure> {
        let input = HooksGetByTokenInput {
            token: token.to_owned(),
            ..HooksGetByTokenInput::default()
        };
        self.world
            .hooks()
            .get_by_token(input)
            .await
            .map_err(|error| match error.code {
                WorldErrorCode::NotFound => hook_not_found(token, error.message),
                _ => error.into(),
            })
    }

    /// Adds the details of an error that has some.
    pub(super) async fn detailed(&self, run_id: &RunId, error: WorldError) -> Failure {
        let details = match error.sentinel.as_str() {
            "run_expired" => match self.run(run_id, ResolveData::None).await {
                Ok(run) => Some(map(vec![
                    ("runId", Value::Text(run.run_id.0.clone())),
                    ("runStatus", to_wire(&run.status)),
                    (
                        "expiredAt",
                        run.expired_at.map_or(Value::Null, |at| wire::time(at.0)),
                    ),
                ])),
                Err(_) => None,
            },
            "too_early" => error.retry_after.map(|after| {
                map(vec![(
                    "retryAfter",
                    Value::Integer(
                        (u128::from(after.0) * 1_000_000)
                            .min(u64::MAX as u128)
                            .try_into()
                            .unwrap_or(u64::MAX.into()),
                    ),
                )])
            }),
            _ => None,
        };
        let mut failure = refusal(error);
        if details.is_some() {
            failure.details = details;
        }
        for (_, details) in &mut failure.also {
            if let Some(details) = details {
                set(details, "runId", Value::Text(run_id.0.clone()));
            }
        }
        failure
    }

    /// `queue.queueBatch`: the World's batch, or one message at a time on a
    /// World without one.
    async fn queue_batch(&self, input: QueueBatchInput) -> Result<Value, Failure> {
        let results = self.world.queue_batch(input).await?;
        Ok(Value::Array(
            results
                .into_iter()
                .map(|result| match result {
                    Ok(queued) => map(vec![("messageId", Value::Text(queued.message_id))]),
                    Err(error) => {
                        let retryable = matches!(
                            error.code,
                            WorldErrorCode::Internal
                                | WorldErrorCode::DeadlineExceeded
                                | WorldErrorCode::ResourceExhausted
                                | WorldErrorCode::Cancelled
                        );
                        map(vec![
                            ("messageId", Value::Text(String::new())),
                            ("error", Value::Text(error.message.clone())),
                            ("retryable", Value::Bool(retryable)),
                        ])
                    }
                })
                .collect(),
        ))
    }
}

/// Refuses a request the RPC can't answer.
pub(super) fn refuse(status: StatusCode, message: &'static str) -> http::Response<Body> {
    http::Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::full(message))
        .expect("a valid response")
}

/// Reads a client call's result as the RPC answers it.
fn client_output(result: ClientResult) -> Value {
    match result {
        ClientResult::Runs(page) => to_wire(&page),
        ClientResult::Attributes(attributes) => to_wire(&attributes),
        ClientResult::DeletedData(result) => to_wire(&result),
        ClientResult::Step(step) => to_wire(&step),
        ClientResult::Steps(page) => to_wire(&page),
        ClientResult::CorrelatedEvents(page) => to_wire(&page),
        ClientResult::Hook(hook) => to_wire(&hook),
        ClientResult::Hooks(page) => to_wire(&page),
        ClientResult::StreamChunks(page) => to_wire(&page),
        ClientResult::StreamInfo(info) => to_wire(&info),
        ClientResult::StreamNames(names) => to_wire(&names),
        ClientResult::AnalyticsRun(run) => to_wire(&run),
        ClientResult::AnalyticsRuns(page) => to_wire(&page),
        ClientResult::AnalyticsAttributes(page) => to_wire(&page),
        ClientResult::AnalyticsStep(step) => to_wire(&step),
        ClientResult::AnalyticsSteps(page) => to_wire(&page),
        ClientResult::AnalyticsEvent(event) => to_wire(&event),
        ClientResult::AnalyticsEventsByIds(events) => to_wire(&events),
        ClientResult::AnalyticsEvents(page) => to_wire(&page),
        ClientResult::AnalyticsHook(hook) => to_wire(&hook),
        ClientResult::AnalyticsHooks(page) => to_wire(&page),
        ClientResult::AnalyticsWait(wait) => to_wire(&wait),
        ClientResult::AnalyticsWaits(page) => to_wire(&page),
        ClientResult::Done => empty(),
    }
}

/// Leaves only a `resolveData` of `none`. The Workflow SDK's Worlds read any
/// other value as `all`, such as a replay's `skip-step-inputs`, which lets
/// a World leave out step inputs.
pub(super) fn read_resolve_data(input: &mut Value) {
    if let Some(value) = take(input, "resolveData")
        && value.as_text() == Some("none")
    {
        set(input, "resolveData", value);
    }
}

/// `streams.getChunks`. Its cursor goes on after the page even when no more
/// chunks are written, which a World's may not: the next chunk's index then
/// stands in for it.
async fn read_chunks(
    world: &dyn World,
    mut input: StreamsGetChunksInput,
) -> Result<Value, Failure> {
    if let Some(index) = input.cursor.as_deref().and_then(index_of_cursor) {
        input.cursor = None;
        input.start_index = Some(index);
    }
    let asked = input.cursor.clone();
    let start = input.start_index.unwrap_or(0);
    let mut page = get_chunks(world, input).await?;
    if page.cursor.as_ref().is_none_or(String::is_empty) {
        page.cursor = match page.data.last() {
            Some(last) => Some(index_cursor(last.index as i64 + 1)),
            None if asked.is_some() => asked,
            // An index from the end has no place until there are chunks.
            None => (start >= 0).then(|| index_cursor(start)),
        };
    }
    Ok(to_wire(&page))
}

/// Reads `analytics.runs.list`'s `status`, a list on the wire, as the one
/// status a World filters by.
fn one_status(input: &mut Value) -> Result<(), Failure> {
    match take(input, "status") {
        Some(Value::Array(mut statuses)) if statuses.len() <= 1 => {
            if let Some(status) = statuses.pop() {
                set(input, "status", status);
            }
        }
        Some(Value::Array(_)) => return Err(invalid("more than one status")),
        Some(status) => set(input, "status", status),
        None => {}
    }
    Ok(())
}

/// Names the errors of a World rules' refusal that only its message tells,
/// so that a client can check for them.
pub(super) fn refusal(mut error: WorldError) -> Failure {
    let message = error.message.as_str();
    let missing = |entity: &str| message.starts_with(entity) && message.ends_with(" not found");
    let mut also = Vec::new();
    match error.sentinel.as_str() {
        "entity_conflict" => {
            if message.starts_with("Workflow run ") && message.ends_with(" already exists") {
                error.sentinel = "run_already_exists".into();
            } else if let Some(status) = finished_status(message) {
                let details = map(vec![("runStatus", Value::Text(status.to_owned()))]);
                also.push(("run_expired", Some(details)));
            }
        }
        "" if matches!(error.name.as_deref(), None | Some("WorkflowWorldError")) => {
            let sentinel = if missing("Step ") {
                "step_not_found"
            } else if missing("Wait ") || missing("Event ") {
                "event_not_found"
            } else if message.starts_with("Invalid runId")
                || error.code == WorldErrorCode::InvalidArgument
            {
                "event_invalid"
            } else {
                ""
            };
            error.sentinel = sentinel.into();
        }
        _ => {}
    }
    Failure {
        also,
        ..Failure::from(error)
    }
}

/// The status of the finished run a refusal's message names.
fn finished_status(message: &str) -> Option<&str> {
    let (before, after) = message.split_once("terminal state \"")?;
    let of_run = before.ends_with("run from ") || before.ends_with("run in ");
    after.strip_suffix('"').filter(|_| of_run)
}

/// Reads `streams.getChunks`'s input: an empty cursor is none, and `limit`
/// 0 the World's default.
fn chunks_input(mut input: Value) -> Value {
    drop_empty(&mut input, &["cursor", "limit", "wait"]);
    input
}

pub(super) fn decode<T: DeserializeOwned>(value: Value) -> Result<T, Failure> {
    from_wire(value).map_err(|error| invalid(format!("decode input: {error}")))
}

fn run_id(input: &Value) -> Result<RunId, Failure> {
    match text(input, "runId") {
        Some(id) => Ok(RunId(id.to_owned())),
        None => Err(invalid("missing runId")),
    }
}

fn run_ids(input: &Value) -> Result<Vec<RunId>, Failure> {
    match get(input, "runIds") {
        Some(Value::Array(ids)) => ids
            .iter()
            .map(|id| match id {
                Value::Text(id) => Ok(RunId(id.clone())),
                _ => Err(invalid("a run ID is not text")),
            })
            .collect(),
        _ => Err(invalid("missing runIds")),
    }
}

fn resolve_none(input: &Value) -> bool {
    text(input, "resolveData") == Some("none")
}

fn empty() -> Value {
    Value::Map(Vec::new())
}

fn hook_not_found(token: &str, message: String) -> Failure {
    Failure {
        error: Box::new(WorldErrorCode::NotFound.into_error("hook_not_found", message)),
        details: Some(map(vec![("token", Value::Text(token.to_owned()))])),
        also: Vec::new(),
    }
}

/// Builds World errors with a sentinel.
trait IntoError {
    fn into_error(
        self,
        sentinel: &str,
        message: String,
    ) -> workflow_sdk_rs_core::protocol::world::WorldError;
}

impl IntoError for WorldErrorCode {
    fn into_error(
        self,
        sentinel: &str,
        message: String,
    ) -> workflow_sdk_rs_core::protocol::world::WorldError {
        workflow_sdk_rs_core::protocol::world::WorldError {
            sentinel: sentinel.to_owned(),
            ..world_error(self, message)
        }
    }
}

/// Drops a list call's empty pagination fields and reads its `resolveData`.
fn list_input(mut input: Value) -> Value {
    if let Some(mut pagination) = take(&mut input, "pagination") {
        drop_empty(&mut pagination, &["cursor", "limit", "sortOrder"]);
        set(&mut input, "pagination", pagination);
    }
    read_resolve_data(&mut input);
    input
}
