//! Runs to read and wait for, and hooks to resume.

use std::marker::PhantomData;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope::{self, Compression, Encryption, Entropy, RunKeys};
use workflow_sdk_rs_core::protocol::entities;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::status::Status;
use workflow_sdk_rs_core::protocol::world::{
    RunsGetEncryptionKeyInput, RunsGetInput, WorldError, WorldErrorCode,
};

use crate::builtin_steps::{self, BUILTIN_STEPS};
use crate::error::CallContext;
use crate::registry::StepEntry;
use crate::worlds::{ResolveData, RunsWaitForTerminalStatusInput, World};
use crate::{Error, executor};

/// The World a call of the SDK goes to. Clones share it.
#[derive(Clone)]
pub(crate) struct Client {
    pub(crate) world: Arc<dyn World>,
}

impl Client {
    /// Returns a client of a World.
    pub(crate) fn new(world: impl World) -> Self {
        Client::from_arc(Arc::new(world))
    }

    pub(crate) fn from_arc(world: Arc<dyn World>) -> Self {
        Client { world }
    }

    /// Returns a handle to the run `run_id`, as the Workflow SDK's `getRun`.
    pub(crate) fn get_run<T>(&self, run_id: impl Into<String>) -> Run<T> {
        Run {
            id: RunId(run_id.into()),
            world: self.world.clone(),
            parent: None,
            _output: PhantomData,
        }
    }

    /// Reports whether a run has finished. A run that cannot be found is
    /// reported as finished.
    pub(crate) async fn run_finished(&self, run_id: &str) -> Result<bool, Error> {
        let input = RunsGetInput {
            run_id: RunId(run_id.to_owned()),
            resolve_data: ResolveData::None,
        };
        match self.world.runs().get(input).await {
            Ok(run) => Ok(!matches!(run.status, Status::Pending | Status::Running)),
            Err(error) if error.code == WorldErrorCode::NotFound => Ok(true),
            Err(error) => Err(world_failure(error)),
        }
    }

    pub(crate) async fn resume_hook<T: Serialize + ?Sized>(
        &self,
        token: &str,
        payload: &T,
    ) -> Result<(), Error> {
        if executor::in_workflow() {
            return Err(Error::wrong_context(
                "workflow::resume_hook",
                CallContext::NotWorkflow,
            ));
        }
        // The payload's handles of sources and of other runs' streams name
        // new streams of the hook's run, piped before the payload is sent,
        // as the Workflow SDK's `resumeHook` finishes its stream uploads
        // before it records the payload. Handles of the hook's run keep
        // their names.
        let hook = crate::resume::target(self, token)
            .await
            .map_err(|error| world_failure(error).with_token(token))?;
        let (text, streams) = crate::argument_streams::collect(
            crate::argument_streams::Target::Run(Some(hook.run_id.clone())),
            || crate::api::encode_payload(payload),
        );
        let text = text?;
        if !streams.is_empty() {
            let key = crate::resume::WriteKey::for_run(
                self,
                &hook.run_id,
                &hook.resume_context.deployment_id,
                &hook.resume_context.encryption_public_key,
            )
            .await?;
            streams.pipe(&self.world, &hook.run_id, &key).await?;
        }
        self.resume_hook_text(token, text)
            .await
            .map_err(|error| world_failure(error).with_token(token))
    }

    #[cfg(feature = "handlers")]
    pub(crate) async fn resume_webhook(
        &self,
        token: &str,
        request: http::Request<bytes::Bytes>,
    ) -> Result<http::Response<bytes::Bytes>, Error> {
        if executor::in_workflow() {
            return Err(Error::wrong_context(
                "workflow::resume_webhook",
                CallContext::NotWorkflow,
            ));
        }
        crate::handlers::webhook::resume(self, token, request)
            .await
            .map_err(|refusal| refusal.error)
    }

    /// Resumes a hook with a payload as devalue text, as the Workflow SDK's
    /// `resumeHook` does. See [`crate::resume::resume_text`].
    pub(crate) async fn resume_hook_text(
        &self,
        token: &str,
        text: String,
    ) -> Result<(), WorldError> {
        crate::resume::resume_text(self, token, &text, None)
            .await
            .map(|_| ())
    }

    /// Resumes a hook with a payload wrapped for its run: appends the
    /// hook's `hook_received`, deduplicated by `resume_id` when the World
    /// deduplicates resumes, and queues its run's orchestrator. See
    /// [`crate::resume::deliver`].
    #[cfg(feature = "handlers")]
    pub(crate) async fn resume(
        &self,
        hook: &entities::Hook,
        payload: Payload,
        resume_id: Option<String>,
    ) -> Result<(), WorldError> {
        crate::resume::deliver(self, hook, payload, resume_id).await
    }

    /// Reads a run's key, or `None` for a run that is not encrypted.
    pub(crate) async fn run_keys(
        &self,
        run_id: &RunId,
        deployment_id: &str,
    ) -> Result<Option<RunKeys>, Error> {
        let input = RunsGetEncryptionKeyInput {
            run_id: run_id.clone(),
            deployment_id: deployment_id.to_owned(),
        };
        match self.world.get_encryption_key_for_run(input).await {
            Ok(Some(Payload(key))) => {
                let key = <[u8; 32]>::try_from(&key[..]).map_err(|_| {
                    Error::new(format!("the run's key is {} bytes, not 32", key.len()))
                })?;
                Ok(Some(RunKeys::new(&key)))
            }
            Ok(_) => Ok(None),
            Err(error) if error.code == WorldErrorCode::Unimplemented => Ok(None),
            Err(error) => Err(world_failure(error)),
        }
    }
}

/// A run of a workflow that returns `T`.
pub struct Run<T> {
    pub(crate) id: RunId,
    pub(crate) world: Arc<dyn World>,
    /// The run that started this one in workflow code.
    pub(crate) parent: Option<RunId>,
    pub(crate) _output: PhantomData<fn() -> T>,
}

impl<T> Clone for Run<T> {
    fn clone(&self) -> Self {
        Run {
            id: self.id.clone(),
            world: self.world.clone(),
            parent: self.parent.clone(),
            _output: PhantomData,
        }
    }
}

/// How a finished run ended: its output as devalue text, the error it
/// failed with, or the error waiting for it ends with otherwise, such as
/// its cancellation.
pub(crate) enum RunOutcome {
    Completed(String),
    Failed {
        error: Error,
        error_code: Option<String>,
    },
    Ended(Error),
}

impl RunOutcome {
    /// The error waiting for the run `run_id` returns, as the Workflow
    /// SDK's `returnValue` throws it: a failure as a
    /// `WorkflowRunFailedError` whose cause is the run's error.
    pub(crate) fn into_error(self, run_id: &str) -> Option<Error> {
        match self {
            RunOutcome::Completed(_) => None,
            RunOutcome::Failed { error, error_code } => {
                Some(Error::run_failed(run_id, error, error_code))
            }
            RunOutcome::Ended(error) => Some(error),
        }
    }
}

/// Where a run is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum WorkflowRunStatus {
    /// Queued, not started.
    Pending,
    /// Started.
    Running,
    /// Returned.
    Completed,
    /// Failed.
    Failed,
    /// Cancelled.
    Cancelled,
}

impl<T: DeserializeOwned> Run<T> {
    /// The run's ID, as the Workflow SDK's `runId`.
    pub fn run_id(&self) -> &str {
        &self.id.0
    }

    /// Reads the run's status; in workflow code, in a step.
    pub async fn status(&self) -> Result<WorkflowRunStatus, Error> {
        let client = Client::from_arc(self.world.clone());
        builtin_steps::client_call(&RUN_STATUS, &client, self.id.0.clone(), run_status).await
    }

    /// Waits for the run to end and returns what the workflow returned, or
    /// the error it failed with, as the Workflow SDK's `returnValue`.
    ///
    /// In workflow code, a run this run started is waited for on the run's
    /// child-run completion hook, which every child resumes when it
    /// finishes, so waiting holds no worker; a step then reads its outcome.
    /// Any other run is waited for by a step.
    pub async fn return_value(&self) -> Result<T, Error> {
        if executor::in_workflow() {
            let current = executor::with_replay(|replay| replay.run.run_id.clone());
            let child = self.parent.is_some() && self.parent == current;
            let text = crate::children::wait(&self.id, child).await?;
            return Ok(crate::devalue::from_str(&text)?);
        }
        match self.outcome().await? {
            RunOutcome::Completed(text) => {
                // The handles the result holds name the run's streams.
                let binding = crate::reader::Binding {
                    world: self.world.clone(),
                    run_id: self.id.clone(),
                    deployment_id: None,
                };
                Ok(crate::reader::decoding_for(binding, || {
                    crate::devalue::from_str(&text)
                })?)
            }
            ended => Err(ended
                .into_error(&self.id.0)
                .unwrap_or_else(|| Error::new("internal error: a run both completed and failed"))),
        }
    }

    pub(crate) fn with_parent(mut self, parent: RunId) -> Self {
        self.parent = Some(parent);
        self
    }
}

impl<T> Run<T> {
    pub(crate) async fn read_status(&self) -> Result<WorkflowRunStatus, Error> {
        Ok(status(&self.read(ResolveData::None).await?))
    }

    /// Waits for the run to end and returns how it ended, as the Workflow
    /// SDK's `returnValue` does: with the World's
    /// `runs.waitForTerminalStatus`, again until the run has ended, then
    /// one read of its payloads. A run whose creation did not land yet is
    /// read again after 50 ms, doubling up to a second; a World call that
    /// fails retryably is tried again, after the poll interval and doubling
    /// up to 30 s, until it fails 10 times in a row. A run whose data is
    /// gone, deleted or past its retention, ends in a `RunExpiredError`,
    /// whatever its status.
    pub(crate) async fn outcome(&self) -> Result<RunOutcome, Error> {
        const POLL_INTERVAL: Duration = Duration::from_secs(1);
        const WAIT_TIMEOUT: Duration = Duration::from_secs(50);
        const TRANSIENT_MAX_RETRIES: u32 = 10;
        const TRANSIENT_MAX_BACKOFF: Duration = Duration::from_secs(30);
        let mut not_found_delay = Duration::from_millis(50);
        let mut transient = 0;
        loop {
            let started = tokio::time::Instant::now();
            let wait = RunsWaitForTerminalStatusInput {
                run_id: self.id.clone(),
                timeout: WAIT_TIMEOUT,
                resolve_data: ResolveData::None,
            };
            match self.world.runs().wait_for_terminal_status(wait).await {
                Ok(run) if run.status.is_terminal() => {
                    let run = self.read(ResolveData::All).await?;
                    return self.ended(&run).await;
                }
                Ok(_) => {
                    // A World whose wait returns early is read again at most
                    // once a poll interval.
                    transient = 0;
                    tokio::time::sleep_until(started + POLL_INTERVAL).await;
                }
                // A run whose creation did not land yet.
                Err(error) if error.code == WorldErrorCode::NotFound => {
                    transient = 0;
                    tokio::time::sleep(not_found_delay).await;
                    not_found_delay = (not_found_delay * 2).min(POLL_INTERVAL);
                }
                Err(error)
                    if transient < TRANSIENT_MAX_RETRIES && crate::runs::retryable(&error) =>
                {
                    let backoff = (POLL_INTERVAL * 2u32.pow(transient)).min(TRANSIENT_MAX_BACKOFF);
                    let asked = error
                        .retry_after
                        .map(|millis| Duration::from_millis(millis.0))
                        .unwrap_or_default()
                        .min(Duration::from_secs(300));
                    transient += 1;
                    tokio::time::sleep(backoff.max(asked)).await;
                }
                Err(error) => return Err(world_failure(error)),
            }
        }
    }

    /// How a run that has ended ended.
    async fn ended(&self, run: &entities::Run) -> Result<RunOutcome, Error> {
        if run.expired_at.is_some_and(|at| at <= crate::runtime::now()) {
            return Ok(RunOutcome::Ended(expired(run)));
        }
        match status(run) {
            WorkflowRunStatus::Completed => {
                let text = self.open(run.output.as_ref(), run).await?;
                Ok(RunOutcome::Completed(
                    text.unwrap_or_else(|| "-1".to_owned()),
                ))
            }
            WorkflowRunStatus::Failed => {
                // An error that can't be read is reported as the Workflow
                // SDK reports it, keeping the run's error code.
                let cause = match self.open(run.error.as_ref(), run).await {
                    Ok(Some(text)) => Error::from_devalue(&text),
                    Ok(None) => Error::new("Unknown error"),
                    Err(_) => Error::new("Failed to hydrate workflow run error"),
                };
                Ok(RunOutcome::Failed {
                    error: cause,
                    error_code: Some(run.error_code.clone()).filter(|code| !code.is_empty()),
                })
            }
            WorkflowRunStatus::Cancelled => Ok(RunOutcome::Ended(Error::run_cancelled(&self.id.0))),
            WorkflowRunStatus::Pending | WorkflowRunStatus::Running => Err(Error::named(
                "WorkflowRunNotCompletedError",
                format!("Workflow run \"{}\" has not completed", self.id),
            )),
        }
    }

    async fn read(&self, resolve_data: ResolveData) -> Result<entities::Run, Error> {
        let input = RunsGetInput {
            run_id: self.id.clone(),
            resolve_data,
        };
        match self.world.runs().get(input).await {
            Ok(run) => Ok(run),
            Err(error) if error.code == WorldErrorCode::NotFound => {
                Err(Error::run_not_found(&self.id.0))
            }
            Err(error) => Err(world_failure(error)),
        }
    }

    async fn open(
        &self,
        payload: Option<&Payload>,
        run: &entities::Run,
    ) -> Result<Option<String>, Error> {
        let Some(payload) = payload else {
            return Ok(None);
        };
        let client = Client::from_arc(self.world.clone());
        let keys = if run.encryption_public_key.is_empty() {
            None
        } else {
            client.run_keys(&run.run_id, &run.deployment_id).await?
        };
        let text = envelope::open(&payload.0, keys.as_ref())
            .map_err(|error| Error::new(format!("open the run's payload: {error}")))?;
        Ok(Some(String::from_utf8_lossy(&text).into_owned()))
    }
}

#[linkme::distributed_slice(BUILTIN_STEPS)]
static RUN_STATUS: StepEntry = StepEntry {
    name: "step//workflow//run_status",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, run_status)),
};

/// Reads a run's status.
async fn run_status(client: Client, run_id: String) -> Result<WorkflowRunStatus, Error> {
    client.get_run::<()>(run_id).read_status().await
}

/// Returns a handle to the run `run_id`, as the Workflow SDK's `getRun`
/// does: in workflow code a run of the World the workflow runs in, and
/// elsewhere one of the World [`start`](crate::start()) picks, failing when
/// none is set.
pub fn get_run<T>(run_id: impl Into<String>) -> Result<Run<T>, Error> {
    if let Some(world) = executor::with_replay(|replay| replay.world.clone()) {
        return Ok(Client::from_arc(world).get_run(run_id));
    }
    Ok(default_client()?.get_run(run_id))
}

/// Sends a payload to the hook that holds `token`, which resumes its
/// workflow, as the Workflow SDK's `resumeHook` does: the payload is
/// sealed to the hook's run, its `hook_received` is written durably,
/// once on a World that deduplicates resumes, and the run's wake is
/// published after it. A token another run takes over while the resume
/// is in flight is followed to its new owner. A hook that is gone fails
/// as `HookNotFoundError`.
///
/// A [`ReadableStream`](crate::ReadableStream) of another run's stream
/// in the payload names a copy of the stream in the hook's run, and one
/// made with [`ReadableStream::from_stream`](crate::ReadableStream::from_stream)
/// a stream of the hook's run its source is piped into: the resume
/// waits until each is copied or piped, so until a copied stream is
/// closed, before it sends the payload. A handle of the hook's run keeps
/// naming its stream.
///
/// Resuming a hook is not deterministic, so workflow code can't call
/// it: call it in a step.
///
/// It uses the running step's World, and elsewhere the one of
/// [`with_world`] or [`set_world`], failing when none is set.
pub async fn resume_hook<T: Serialize + ?Sized>(token: &str, payload: &T) -> Result<(), Error> {
    if executor::in_workflow() {
        return Err(Error::wrong_context(
            "workflow::resume_hook",
            CallContext::NotWorkflow,
        ));
    }
    default_client()?.resume_hook(token, payload).await
}

/// Resumes the webhook that holds `token` with an HTTP request, as the
/// Workflow SDK's `resumeWebhook` does, and returns the response the
/// webhook answers with: 202 Accepted, its static response, or the one
/// a step sends with
/// [`WebhookRequest::respond_with`](crate::WebhookRequest::respond_with),
/// which it waits for. The request's URL is made absolute from its
/// `Host` and `X-Forwarded-Proto` headers when it is a path.
///
/// A token no active webhook holds, a hook that is not a webhook
/// included, fails as `HookNotFoundError`; a token another run took
/// over as `HookForceClaimedError`. A body over
/// [`MAX_WEBHOOK_BODY`](crate::handlers::MAX_WEBHOOK_BODY) is refused.
/// Workflow code can't call it: call it in a step.
///
/// It uses the running step's World, and elsewhere the one of
/// [`with_world`] or [`set_world`], failing when none is set.
#[cfg(feature = "handlers")]
pub async fn resume_webhook(
    token: &str,
    request: http::Request<bytes::Bytes>,
) -> Result<http::Response<bytes::Bytes>, Error> {
    if executor::in_workflow() {
        return Err(Error::wrong_context(
            "workflow::resume_webhook",
            CallContext::NotWorkflow,
        ));
    }
    default_client()?.resume_webhook(token, request).await
}

/// Gives the `headers` of a request to the app to the World [`set_world`]
/// set, as [`World::use_request`] does. A route calls it before it uses the
/// free functions. It does nothing when no World is set.
#[cfg(feature = "handlers")]
pub fn use_request(headers: &http::HeaderMap) {
    if let Ok(client) = default_client() {
        client.world.use_request(headers);
    }
}

/// Sets the World the free functions, such as [`start`](crate::start()),
/// [`resume_hook`] and [`get_run`], use outside workflow and step code, as
/// an app does once in `main`, replacing the one set before. No World is
/// set until it is called: creating a World does not set it.
///
/// Code with several Worlds, and tests, which each have their own, name the
/// World with [`with_world`] or [`start_on`](crate::start_on) instead.
pub fn set_world(world: impl World) {
    *WORLD
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::new(world));
}

/// Runs `future` with `world` as the World the free functions use, in place
/// of the one [`set_world`] set:
///
/// ```ignore
/// let run = workflow::with_world(world, async {
///     workflow::start(place_order, (order_id, 4_200)).await
/// })
/// .await?;
/// ```
///
/// Workflow and step code still use their run's World. A task spawned in
/// `future` doesn't inherit the World: spawn it with a `with_world` of its
/// own.
pub async fn with_world<F: Future>(world: impl World, future: F) -> F::Output {
    SCOPED.scope(Arc::new(world), future).await
}

/// The World [`set_world`] set.
static WORLD: RwLock<Option<Arc<dyn World>>> = RwLock::new(None);

tokio::task_local! {
    /// The World of the innermost [`with_world`].
    static SCOPED: Arc<dyn World>;
}

/// A client of the World the free functions use: the running step's, the
/// one of [`with_world`], or the one [`set_world`] set.
pub(crate) fn default_client() -> Result<Client, Error> {
    let scoped = || SCOPED.try_with(Arc::clone).ok();
    let set = || {
        WORLD
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    };
    crate::step::world()
        .or_else(scoped)
        .or_else(set)
        .map(Client::from_arc)
        .ok_or_else(|| Error::new("no World is set"))
}

/// The error of a finished run whose data is gone, as the Workflow SDK's
/// `RunExpiredError` describes it.
fn expired(run: &entities::Run) -> Error {
    let status = match run.status {
        Status::Completed => "completed",
        Status::Pending => "pending",
        Status::Running => "running",
        Status::Failed => "failed",
        Status::Cancelled => "cancelled",
    };
    let described = if run.status == Status::Completed {
        "completed".to_owned()
    } else {
        format!("is {status}")
    };
    let expired_at = run
        .expired_at
        .and_then(|at| crate::devalue::Date::from_millis(at.0).to_iso_string())
        .unwrap_or_default();
    Error::run_expired(
        crate::RunExpiredError {
            run_id: Some(run.run_id.0.clone()),
            run_status: Some(status.to_owned()),
            expired_at: run.expired_at.map(|at| crate::api::system_time(at.0)),
        },
        format!(
            "Run \"{}\" {described}, but its data expired at {expired_at} and is no longer readable.",
            run.run_id
        ),
    )
}

fn status(run: &entities::Run) -> WorkflowRunStatus {
    match run.status {
        Status::Pending => WorkflowRunStatus::Pending,
        Status::Running => WorkflowRunStatus::Running,
        Status::Completed => WorkflowRunStatus::Completed,
        Status::Failed => WorkflowRunStatus::Failed,
        Status::Cancelled => WorkflowRunStatus::Cancelled,
    }
}

/// Wraps devalue text in the payload envelope with an encryption.
pub(crate) fn wrap_with(text: &str, encryption: Encryption<'_>) -> Payload {
    wrap_compressed(text, Compression::Zstd, encryption)
}

/// Wraps devalue text in the payload envelope with a compression and an
/// encryption.
pub(crate) fn wrap_compressed(
    text: &str,
    compression: Compression,
    encryption: Encryption<'_>,
) -> Payload {
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).expect("the system has no randomness");
    Payload::from(envelope::wrap(
        text.as_bytes(),
        compression,
        encryption,
        &mut Entropy::new(seed),
    ))
}

/// The error of a failed World call, as the Workflow SDK's client reports
/// it: the error the World named, or the one its sentinel names, with the
/// fields the World gave, and otherwise a plain error of its message.
pub(crate) fn world_failure(error: WorldError) -> Error {
    let name = error
        .name
        .clone()
        .or_else(|| sentinel_name(&error.sentinel).map(str::to_owned));
    let mut failure = match name {
        Some(name) => Error::named(name, error.message),
        None => Error::new(error.message),
    };
    if error.sentinel == crate::worlds::STREAM_UNWRITABLE {
        failure = failure.into_fatal();
    }
    let run = error.conflicting_run_id.map(|run| run.0);
    match failure.kind_mut() {
        Some(crate::ErrorKind::HookConflict(conflict)) => {
            conflict.token = error.token.unwrap_or_default().into();
            conflict.conflicting_run_id = run;
        }
        Some(crate::ErrorKind::HookForceClaimed(claimed)) => {
            claimed.token = error.token.unwrap_or_default().into();
            claimed.claimed_by_run_id = run.unwrap_or_default();
            claimed.claimed_by_hook_id = error.claimed_by_hook_id.map(|hook| hook.0);
        }
        _ => {}
    }
    failure
}

/// The Workflow SDK's error a World's sentinel names, for a World that
/// names none itself.
pub(crate) fn sentinel_name(sentinel: &str) -> Option<&'static str> {
    Some(match sentinel {
        "run_not_found" => "WorkflowRunNotFoundError",
        "hook_not_found" => "HookNotFoundError",
        "hook_conflict" => "HookConflictError",
        "hook_force_claimed" => "HookForceClaimedError",
        "run_expired" => "RunExpiredError",
        "attribute_invalid" => "AttributeValidationError",
        "entity_conflict" | "run_already_exists" => "EntityConflictError",
        "run_not_supported" => "RunNotSupportedError",
        "too_early" => "TooEarlyError",
        "stream-expired" | "stream_expired" => "StreamExpiredError",
        "in_band_superseded" => "InBandSupersededError",
        "throttled" => "ThrottleError",
        _ => return None,
    })
}

/// Returns a new ULID: 48 bits of the time in milliseconds and 80 random
/// bits, in Crockford's base32.
pub(crate) fn ulid() -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let time = crate::runtime::now().0.max(0) as u128;
    let mut random = [0u8; 10];
    getrandom::fill(&mut random).expect("the system has no randomness");
    let mut value = time << 80;
    for (index, byte) in random.iter().enumerate() {
        value |= (*byte as u128) << (8 * (9 - index));
    }
    (0..26)
        .rev()
        .map(|digit| ALPHABET[((value >> (5 * digit)) & 31) as usize] as char)
        .collect()
}

/// The prefix of the queues runs are sent to: under the namespace
/// `WORKFLOW_QUEUE_NAMESPACE` names, as the Workflow SDK's are.
pub(crate) fn queue_prefix() -> String {
    queue_prefix_for(None)
}

/// The queue namespace of a run: `namespace` when it names one, and
/// otherwise the one `WORKFLOW_QUEUE_NAMESPACE` names, as the Workflow
/// SDK's `resolveQueueNamespace` resolves it. Empty for none.
pub(crate) fn queue_namespace(namespace: Option<&str>) -> String {
    match namespace {
        Some(namespace) if !namespace.is_empty() => namespace.to_owned(),
        _ => std::env::var("WORKFLOW_QUEUE_NAMESPACE").unwrap_or_default(),
    }
}

/// The prefix of the queues of the namespace [`queue_namespace`] resolves
/// `namespace` to.
pub(crate) fn queue_prefix_for(namespace: Option<&str>) -> String {
    workflow_sdk_rs_core::protocol::queue::workflow_queue_prefix(&queue_namespace(namespace))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ulids_hold_their_time() {
        let id = ulid();
        assert_eq!(id.len(), 26);
        let created = workflow_sdk_rs_core::seed::ulid_time(&id).unwrap();
        assert!((created - crate::runtime::now().0).abs() < 1000);
    }
}
