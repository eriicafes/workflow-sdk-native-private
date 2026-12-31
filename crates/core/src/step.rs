//! Step deliveries.
//!
//! A step delivery runs one attempt of one step by its registered name,
//! without replaying the workflow, as the Workflow SDK's step handler does.
//! It reads the run, unless its message carries the run's identity, and on
//! any delivery but a plain first one the log, from which it decides what
//! the delivery may do. It writes `step_started`, has the SDK run the step,
//! writes the outcome, and queues an orchestrator to consume it. Every write is
//! out-of-band.

use std::collections::BTreeMap;

use crate::affinity::{self, Guard};
use crate::delivery::Start;
use crate::delivery::StepCompletion;
use crate::delivery::{
    Action, Appended, ROOT_RUN_ID_ATTRIBUTE, delivery_prefix, delivery_workflow, devalue_text,
    iso_8601, redeliver_after, retry, retry_call, run_info, run_queue_input, wake_message,
    wrap_payload,
};
use crate::devalue::Spliceable;
use crate::envelope::{self, Entropy, RunKeys};
use crate::error::{ErrorRecord, PLAIN_ERROR};
use crate::orchestrator::world_error;
use crate::protocol::client::{PaginationOptions, ResolveData, SortOrder};
use crate::protocol::entities::Run;
use crate::protocol::event::{
    CreateEventRequest, Event, EventKind, RunFailedData, StepResultData, StepStartedData,
};
use crate::protocol::ids::StepId;
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::pure::Codec;
use crate::protocol::queue::{QueueInput, QueueOptions, RunDispatchContext, WorkflowInvokePayload};
use crate::protocol::status::Status;
use crate::protocol::time::Timestamp;
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::{
    DeliveryOutcome, LogLevel, LogRecord, RunInfo, StepInvocation, StepOutcome,
};
use crate::protocol::world::{
    EventsCreateInput, EventsCreateOptions, EventsListInput, WorldCall, WorldError, WorldResult,
};
use crate::protocol::world::{EventsGetInput, RunsGetEncryptionKeyInput, RunsGetInput};
use crate::rules::errors::status_name;
use crate::state::{StateContext, StepState, state_source_id};

/// Retries after a step's first attempt when its registration names none.
pub const DEFAULT_MAX_RETRIES: u32 = 3;
/// The most deliveries of a message.
pub const MAX_DELIVERIES: u32 = 48;
/// How long a step message delivered past the most deliveries may show no
/// activity in the log before its step is failed.
pub const STALL_WINDOW: i64 = 60 * 60 * 1000;

/// Logged when the World refused the start of a body that ran ahead of it,
/// as the Workflow SDK's `START_REFUSED_WARNING`.
const START_REFUSED_WARNING: &str = "Step body ran ahead of its step_started, which then did not commit; the attempt is not in the event log";

/// Logged when the start of a body that ran ahead of it failed without an
/// answer from the World, as the Workflow SDK's `START_UNANSWERED_WARNING`.
const START_UNANSWERED_WARNING: &str = "Step body ran ahead of its step_started, whose write failed without an answer from the World; the attempt may or may not be in the event log";
/// How long after a failed attempt its retry is due, when the error named no
/// time.
pub const DEFAULT_RETRY_DELAY: i64 = 1000;
const DAY: i64 = 24 * 60 * 60 * 1000;
/// How long a queue keeps the message of a step with retries, and of one
/// without.
const RETENTION_WITH_RETRIES: i64 = 7 * DAY;
const RETENTION_WITHOUT_RETRIES: i64 = DAY;
/// How long before its message expires a retry may still be due.
const RETRY_EXPIRY_SLACK: i64 = 30 * 60 * 1000;
/// The most pages of the log a step reads to rebuild its input's state.
const MAX_RECOVERY_PAGES: u32 = 1000;

/// The machine of one step delivery.
pub(crate) struct StepDelivery {
    start: Start,
    /// The delivered message.
    message: WorkflowInvokePayload,
    step_id: StepId,
    step_name: String,
    max_retries: u32,
    registered: bool,
    entropy: Entropy,
    /// The codec the host compresses payloads with.
    codec: Codec,
    run: Option<Run>,
    keys: Option<RunKeys>,
    /// The run's key was asked for.
    key_requested: bool,
    /// The last result of the effects in flight is the run's key.
    key_in_flight: bool,
    /// The log was read into `events`.
    log_read: bool,
    events: Vec<Event>,
    state: State,
    /// The context the step's input was read with, and what its output is
    /// written with.
    step_state: Option<(StateContext, StepState)>,
    /// The attempt's `step_started`, when its body starts while it is
    /// written, as with the Workflow SDK's
    /// `WORKFLOW_OPTIMISTIC_BACKGROUND_START`.
    optimistic_start: Option<WorldCall>,
    /// The hook resume whose time to resume the attempt reports, from the
    /// message's `hookResumeTiming`.
    resume: Option<crate::resume::Tracking>,
    /// When the write of the attempt's start was sent, and answered.
    claim: (Option<Timestamp>, Option<Timestamp>),
    /// The attempt the host runs.
    attempt: u32,
    /// The attributes of the delivery's span.
    attributes: BTreeMap<String, JsonValue>,
    /// What the delivery logged.
    logs: Vec<LogRecord>,
    /// The `now` of the feed the machine acts on.
    now: Timestamp,
}

enum State {
    /// Waiting for `runs.get`.
    ReadRun,
    /// Waiting for a page of the log; then go on with `then`.
    ReadLog { then: AfterLog },
    /// Waiting for `events.get` of the step's creation.
    ReadInput {
        attempt: u32,
        first_started_at: Option<Timestamp>,
    },
    /// Waiting for `step_started`.
    Start {
        attempt: u32,
        first_started_at: Option<Timestamp>,
        input: Payload,
        run: RunInfo,
    },
    /// Waiting for the run's key alone; then go on with `then`.
    Key { then: AfterKey },
    /// Rebuilding the run's state from its log for the step's input:
    /// waiting for `runs.get`, then for each page of the log.
    Recover {
        attempt: u32,
        started_at: Timestamp,
        input: EncodedValue,
        run: RunInfo,
        context: Box<StateContext>,
        /// The pages read so far.
        pages: u32,
    },
    /// Waiting for the SDK to run the step.
    Running { attempt: u32 },
    /// Waiting for the `step_started` of an attempt whose body runs while it
    /// is written; then go on with `then`.
    OptimisticStart { attempt: u32, then: AfterStart },
    /// Waiting for a body whose start the World refused; its outcome is
    /// dropped and the delivery ends with `then`.
    Discard {
        attempt: u32,
        /// What the start's write failed with.
        failed: Option<Box<WorldError>>,
        then: DeliveryOutcome,
    },
    /// Waiting for the outcome's event; then wake the orchestrator and end with
    /// `then`.
    Outcome {
        then: DeliveryOutcome,
        unwritten: Option<Unwritten>,
    },
    /// Waiting for the orchestrator message; then end with `then`.
    Wake { then: DeliveryOutcome },
    /// Waiting for the message re-routed to the run's deployment.
    Reroute,
    /// Waiting for the run's `DEPLOYMENT_MISMATCH` failure.
    Mismatch,
}

/// What a delivery does once it read the log.
enum AfterLog {
    /// Decide from the log.
    Decide,
    /// Find the step's creation in the log, to read its input.
    Input {
        attempt: u32,
        first_started_at: Option<Timestamp>,
    },
}

/// What a delivery does once it has the run's key.
enum AfterKey {
    /// Have the SDK run the attempt that started.
    Run {
        attempt: u32,
        started_at: Timestamp,
        input: Payload,
        run: RunInfo,
    },
    /// Fail the attempt of a step this deployment does not register.
    Unregistered { attempt: u32 },
}

/// What a delivery does once an attempt's optimistic start is written.
enum AfterStart {
    /// Wait for the body, which runs.
    Body,
    /// Fail the attempt, whose input could not be decrypted or the run's
    /// state cannot read, with the error it threw.
    Unreadable(StepOutcome),
    /// Fail the attempt, whose arguments failed to serialize.
    Unserializable,
}

/// What the log says a delivery may do.
enum Decision {
    Ack,
    Wake,
    Redeliver(i64),
    Fail {
        attempt: u32,
        error: ErrorRecord,
        /// The SDK's name for why the step fails.
        reason: &'static str,
        /// What the SDK logs of the failure.
        record: Box<LogRecord>,
    },
    Run {
        attempt: u32,
        first_started_at: Option<Timestamp>,
    },
}

impl StepDelivery {
    pub(crate) fn workflow_name(&self) -> &str {
        match &self.run {
            Some(run) => &run.workflow_name,
            None => crate::delivery::delivery_workflow(&self.start),
        }
    }

    /// Returns the run, once the delivery has read or been told it.
    pub(crate) fn run_read(&self) -> Option<&Run> {
        self.run.as_ref()
    }

    /// Starts the machine for `start`'s message, `message`, which has a step
    /// ID.
    pub(crate) fn start(
        start: Start,
        message: WorkflowInvokePayload,
    ) -> Result<(Self, Action), String> {
        let step_id = message
            .step_id
            .clone()
            .expect("a step delivery's message has a step ID");
        let seed: [u8; 32] = start.entropy.as_bytes().try_into().map_err(|_| {
            format!(
                "the host's entropy is {} bytes, not 32",
                start.entropy.0.len()
            )
        })?;
        let step_name = message.step_name.clone();
        let registration = start
            .host
            .registry
            .steps
            .iter()
            .find(|step| step.name == step_name);
        let mut machine = StepDelivery {
            step_id,
            max_retries: registration
                .and_then(|step| step.max_retries)
                .unwrap_or(DEFAULT_MAX_RETRIES),
            registered: registration.is_some(),
            step_name,
            entropy: Entropy::new(seed),
            codec: start.codec,
            run: None,
            keys: None,
            key_requested: false,
            key_in_flight: false,
            log_read: false,
            events: Vec::new(),
            state: State::ReadRun,
            step_state: None,
            optimistic_start: None,
            resume: crate::resume::Tracking::from_message(
                message.hook_resume_timing.as_ref(),
                crate::resume::StepExecution::Dispatched,
                None,
            ),
            claim: (None, None),
            attempt: 0,
            attributes: BTreeMap::new(),
            logs: Vec::new(),
            now: start.now,
            start,
            message,
        };
        // As the SDK does, a message that carries the run's identity starts
        // the step without reading the run.
        if let Some(context) = &machine.message.run_context {
            machine.run = Some(context_run(&machine.start, &machine.message, context));
            let now = machine.start.now;
            let action = machine.run_known(now);
            return Ok((machine, action));
        }
        let call = WorldCall::RunsGet(RunsGetInput {
            run_id: machine.message.run_id.clone(),
            resolve_data: ResolveData::None,
        });
        Ok((machine, Action::Effects(vec![call])))
    }

    /// Takes the results of the effects the machine asked for, in order.
    pub(crate) fn on_effects(
        &mut self,
        now: Timestamp,
        results: Vec<Result<WorldResult, WorldError>>,
    ) -> Action {
        self.now = self.now.max(now);
        let mut results = results;
        if std::mem::take(&mut self.key_in_flight)
            && let Err(action) = self.take_key(results.pop())
        {
            return action;
        }
        let mut results = results.into_iter();
        match std::mem::replace(&mut self.state, State::ReadRun) {
            State::ReadRun => match results.next() {
                Some(Ok(WorldResult::Run(run))) => {
                    if run.status != Status::Running {
                        let record = LogRecord::new(
                            LogLevel::Debug,
                            "Run already finished, skipping background step",
                        )
                        .with("workflowRunId", self.message.run_id.0.clone())
                        .with("status", status_name(run.status));
                        self.logs.push(record);
                        return Action::Done(DeliveryOutcome::Ack);
                    }
                    self.run = Some(*run);
                    self.run_known(now)
                }
                Some(Err(error)) => retry_call("runs.get", &error),
                _ => retry("runs.get returned no run"),
            },
            State::ReadLog { then } => {
                let page = match results.next() {
                    Some(Ok(WorldResult::Events(page))) => page,
                    Some(Err(error)) => return retry_call("events.list", &error),
                    _ => return retry("events.list returned no events"),
                };
                self.events.extend(page.data);
                if page.has_more
                    && let Some(cursor) = page.cursor
                {
                    self.state = State::ReadLog { then };
                    return Action::Effects(vec![self.list_events(Some(cursor))]);
                }
                self.log_read = true;
                match then {
                    AfterLog::Decide => self.decide(now),
                    AfterLog::Input {
                        attempt,
                        first_started_at,
                    } => self.read_input(attempt, first_started_at),
                }
            }
            State::ReadInput {
                attempt,
                first_started_at,
            } => match results.next() {
                Some(Ok(WorldResult::Event(result))) => {
                    let event = result.into_appended();
                    let input = match &event.kind {
                        EventKind::StepCreated(data) => Some(data.input.clone()),
                        EventKind::StepStarted(data) if data.creates_step() => data.input.clone(),
                        _ => None,
                    };
                    let Some(input) = input else {
                        return retry(format!(
                            "event {} of run {} is not the creation of step {}",
                            event.event_id.0, self.message.run_id.0, self.step_id.0
                        ));
                    };
                    self.start_attempt(now, attempt, first_started_at, input)
                }
                Some(Err(error)) => retry_call("events.get", &error),
                _ => retry("events.get returned no event"),
            },
            State::Start {
                attempt,
                first_started_at,
                input,
                run,
            } => match results.next() {
                Some(Ok(WorldResult::Event(result))) => {
                    self.claim.1 = Some(now);
                    let started_at = first_started_at.unwrap_or(result.appended().created_at);
                    let then = AfterKey::Run {
                        attempt,
                        started_at,
                        input,
                        run,
                    };
                    if self.key_requested {
                        return self.after_key(then);
                    }
                    self.read_key(then)
                }
                Some(Err(error)) => self.start_refused(&error),
                _ => retry("events.create returned no event"),
            },
            State::Key { then } => self.after_key(then),
            State::Recover {
                attempt,
                started_at,
                input,
                run,
                mut context,
                pages,
            } => {
                if pages == 0 {
                    match results.next() {
                        Some(Ok(WorldResult::Run(read))) => {
                            if let Some(payload) = &read.input
                                && let Err(message) =
                                    self.ingest(&mut context, payload, Some("run"))
                            {
                                return retry(message);
                            }
                        }
                        Some(Err(error)) => return retry_call("runs.get", &error),
                        _ => return retry("runs.get returned no run"),
                    }
                    self.state = State::Recover {
                        attempt,
                        started_at,
                        input,
                        run,
                        context,
                        pages: 1,
                    };
                    return Action::Effects(vec![self.recovery_page(None)]);
                }
                let page = match results.next() {
                    Some(Ok(WorldResult::Events(page))) => page,
                    Some(Err(error)) => return retry_call("events.list", &error),
                    _ => return retry("events.list returned no events"),
                };
                // Versions build on earlier ones, so the log is read in order.
                for event in &page.data {
                    let ingested = match &event.kind {
                        EventKind::HookReceived(data) => data.payload.as_ref().map(|payload| {
                            let source = state_source_id(Some(&event.event_id.0));
                            self.ingest(&mut context, payload, Some(&source))
                        }),
                        EventKind::StepCompleted(data) => data
                            .result
                            .as_ref()
                            .map(|payload| self.ingest(&mut context, payload, None)),
                        _ => None,
                    };
                    if let Some(Err(message)) = ingested {
                        return retry(message);
                    }
                }
                if page.has_more
                    && let Some(cursor) = page.cursor
                {
                    if pages >= MAX_RECOVERY_PAGES {
                        let error = ErrorRecord::typed(
                            "FatalError",
                            "Cannot rebuild the frozen state in this step's input: the run log has more than 1000 pages",
                        );
                        let error = self.wrap(error.to_devalue().as_bytes());
                        return self.write_failure(attempt, error, false);
                    }
                    self.state = State::Recover {
                        attempt,
                        started_at,
                        input,
                        run,
                        context,
                        pages: pages + 1,
                    };
                    return Action::Effects(vec![self.recovery_page(Some(cursor))]);
                }
                self.run_attempt(attempt, started_at, input, run, Some(*context))
            }
            State::Running { .. } | State::Discard { .. } => {
                unreachable!("a running step waits for the SDK")
            }
            State::OptimisticStart { attempt, then } => match results.next() {
                Some(Ok(WorldResult::Event(_))) => match then {
                    AfterStart::Body => {
                        self.state = State::Running { attempt };
                        Action::AwaitSteps {
                            start: Vec::new(),
                            until: None,
                        }
                    }
                    AfterStart::Unreadable(outcome) => {
                        self.state = State::Running { attempt };
                        let completion = StepCompletion {
                            step_id: self.step_id.clone(),
                            outcome,
                            wrote_to_run: false,
                        };
                        self.on_steps(now, vec![completion])
                    }
                    AfterStart::Unserializable => {
                        let error = self.wrap(unserializable_arguments().to_devalue().as_bytes());
                        self.write_failure(attempt, error, false)
                    }
                },
                result => {
                    let mut failed = None;
                    let refused = match result {
                        Some(Err(error)) => {
                            let action = refusal_outcome(&error);
                            failed = Some(Box::new(error));
                            action
                        }
                        _ => retry("events.create returned no event"),
                    };
                    let Action::Done(outcome) = refused else {
                        unreachable!("a refused start ends the delivery");
                    };
                    match then {
                        // The body ran without its start: its outcome is
                        // dropped once it returns, as the SDK discards it.
                        AfterStart::Body => {
                            self.state = State::Discard {
                                attempt,
                                failed,
                                then: outcome,
                            };
                            Action::AwaitSteps {
                                start: Vec::new(),
                                until: None,
                            }
                        }
                        _ => Action::Done(outcome),
                    }
                }
            },
            State::Outcome { then, unwritten } => match results.next() {
                Some(Ok(_)) => self.wake(then),
                Some(Err(error)) if error.sentinel == "run_expired" => {
                    if let Some(Unwritten::Completed) = unwritten {
                        self.logs
                            .push(run_gone(&self.message.run_id.0, &self.step_id.0, &error));
                    }
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(error)) => {
                    if let Some(Unwritten::PastDeliveries(mut record)) = unwritten {
                        record.message = "Failed to write step_failed for a step message past max deliveries; the queue redelivers it".into();
                        let record = record
                            .with("errorName", world_error(&error).error_name().to_owned())
                            .with("errorMessage", error.message.clone());
                        self.logs.push(record);
                    }
                    retry_call("events.create", &error)
                }
                None => retry("events.create returned no event"),
            },
            State::Reroute => match results.next() {
                Some(Ok(_)) => {
                    let run = self.run.as_ref().expect("the run was read");
                    self.logs.push(affinity::rerouted(&self.start, run));
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(error)) => {
                    let run = self.run.as_ref().expect("the run was read");
                    match affinity::reroute_failed(&self.start, run, &error) {
                        Some((failure, record)) => {
                            self.logs.push(record);
                            self.fail_mismatch(failure)
                        }
                        None => retry_call("queue.queue", &error),
                    }
                }
                None => retry("queue.queue returned no result"),
            },
            State::Mismatch => match results.next() {
                Some(Ok(_)) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error))
                    if matches!(error.sentinel.as_str(), "run_expired" | "entity_conflict") =>
                {
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(error)) => retry_call("events.create", &error),
                None => retry("events.create returned no event"),
            },
            State::Wake { then } => match results.next() {
                Some(Ok(_)) => Action::Done(then),
                Some(Err(error)) => retry_call("queue.queue", &error),
                None => retry("queue.queue returned no result"),
            },
        }
    }

    /// Takes the outcome of the attempt the SDK ran.
    pub(crate) fn on_steps(&mut self, now: Timestamp, completed: Vec<StepCompletion>) -> Action {
        if let State::Discard {
            attempt,
            failed,
            then,
        } = &self.state
        {
            // This record is the only one that the body ran.
            if let Some(error) = failed {
                let record = start_not_confirmed(
                    crate::resend::refuses(error),
                    &self.message.run_id.0,
                    &self.step_id.0,
                    &self.step_name,
                    *attempt,
                    Some(&error.message),
                );
                self.logs.push(record);
                let (run_id, step_id) = (&self.message.run_id.0, &self.step_id.0);
                self.logs
                    .extend(start_refusal_record(run_id, step_id, error));
            }
            return Action::Done(then.clone());
        }
        let State::Running { attempt } = self.state else {
            unreachable!("only a running step completes");
        };
        let outcome = completed
            .into_iter()
            .next()
            .expect("the delivery takes at least one completion")
            .outcome;
        let message_created_at = self.start.meta.created_at;
        match attempt_result(
            &self.step_name,
            attempt,
            self.max_retries,
            now,
            message_created_at,
            outcome,
        ) {
            AttemptResult::NotRun(after) => redeliver_after(after.0 as i64),
            AttemptResult::Completed(output) => {
                let output = self.write_output(output);
                let result = self.wrap(devalue_text(&output));
                let run = self.run.as_ref().expect("the run was read");
                let data = StepResultData {
                    step_name: self.step_name.clone(),
                    workflow_name: run.workflow_name.clone(),
                    result: Some(result),
                    ..Default::default()
                };
                self.write_outcome(
                    EventKind::StepCompleted(data),
                    false,
                    DeliveryOutcome::Ack,
                    Some(Unwritten::Completed),
                )
            }
            AttemptResult::Failed { error, outlived } => {
                if let Some(retry_at) = outlived {
                    let run_id = &self.message.run_id.0;
                    self.logs
                        .push(retry_outlives(run_id, &self.step_name, attempt, retry_at));
                }
                let error = self.wrap(devalue_text(&error));
                self.write_failure(attempt, error, true)
            }
            AttemptResult::Retrying { error, retry_at } => {
                let error = self.wrap(devalue_text(&error));
                let data = StepResultData {
                    step_name: self.step_name.clone(),
                    attempt,
                    error: Some(error),
                    retry_after: Some(retry_at),
                    ..Default::default()
                };
                let redeliver = match redeliver_after(retry_at.0 - now.0) {
                    Action::Done(outcome) => outcome,
                    _ => unreachable!("redeliver_after ends the delivery"),
                };
                self.write_outcome(EventKind::StepRetrying(data), false, redeliver, None)
            }
        }
    }

    /// Decides from the log what the delivery does, as the Workflow SDK's
    /// step handler does.
    fn decide(&mut self, now: Timestamp) -> Action {
        match self.decision(now) {
            Decision::Ack => {
                self.decided("ack", Some("run-terminal"));
                Action::Done(DeliveryOutcome::Ack)
            }
            Decision::Wake => {
                self.decided("ack", Some("step-terminal"));
                self.wake(DeliveryOutcome::Ack)
            }
            Decision::Redeliver(after) => {
                self.decided("redeliver", Some("retry-after"));
                let action = redeliver_after(after);
                if let Action::Done(DeliveryOutcome::Redeliver { after }) = &action {
                    self.attribute("step.delivery.timeout_seconds", after.0 / 1000);
                }
                action
            }
            Decision::Fail {
                attempt,
                error,
                reason,
                record,
            } => {
                self.decided("fail", Some(reason));
                self.logs.push((*record).clone());
                let error = self.wrap(error.to_devalue().as_bytes());
                let action = self.write_failure(attempt, error, false);
                if reason == "max-deliveries"
                    && let State::Outcome { unwritten, .. } = &mut self.state
                {
                    *unwritten = Some(Unwritten::PastDeliveries(record));
                }
                action
            }
            Decision::Run {
                attempt,
                first_started_at,
            } => {
                self.decided("run", None);
                self.begin(now, attempt, first_started_at)
            }
        }
    }

    /// Reports what the delivery decided to do with its step on its span and
    /// in a debug record, as the SDK's step handler does.
    fn decided(&mut self, action: &'static str, reason: Option<&'static str>) {
        let read = if self.log_read { "full_log" } else { "none" };
        self.attribute("step.id", self.step_id.0.clone());
        self.attribute("step.name", self.step_name.clone());
        self.attribute("step.delivery.decision", action);
        // A step failed for its deliveries alone is no decision of the log's.
        if reason == Some("max-deliveries") {
            self.attribute("step.delivery.reason", "max-deliveries");
            return;
        }
        self.attribute("step.delivery.log_read", read);
        let mut record = LogRecord::new(LogLevel::Debug, "Step delivery decision")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("stepId", self.step_id.0.clone())
            .with("deliveryCount", self.start.meta.delivery_count)
            .with("decision", action);
        if let Some(reason) = reason {
            self.attribute("step.delivery.reason", reason);
            record = record.with("reason", reason);
        }
        self.logs.push(record);
    }

    /// Sets an attribute of the delivery's span.
    fn attribute(&mut self, name: &str, value: impl Into<JsonValue>) {
        self.attributes.insert(name.into(), value.into());
    }

    /// Takes the attributes of the delivery's span and what it logged.
    pub(crate) fn take_report(&mut self) -> (BTreeMap<String, JsonValue>, Vec<LogRecord>) {
        (
            std::mem::take(&mut self.attributes),
            std::mem::take(&mut self.logs),
        )
    }

    fn decision(&self, now: Timestamp) -> Decision {
        let mut starts = 0u32;
        let mut first_started_at = None;
        let mut last_started_at = None;
        let mut pending_retry = None;
        for event in &self.events {
            if matches!(
                event.kind,
                EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_)
            ) {
                return Decision::Ack;
            }
            if event.correlation_id != self.step_id.0 {
                continue;
            }
            match &event.kind {
                EventKind::StepCompleted(_) | EventKind::StepFailed(_) => return Decision::Wake,
                EventKind::StepStarted(_) => {
                    starts += 1;
                    first_started_at.get_or_insert(event.created_at);
                    last_started_at = Some(event.created_at);
                    pending_retry = None;
                }
                EventKind::StepRetrying(data) => pending_retry = Some(data.retry_after),
                _ => {}
            }
        }
        if let Some(Some(retry_at)) = pending_retry
            && retry_at > now
        {
            return Decision::Redeliver(retry_at.0 - now.0);
        }
        let attempt = starts + 1;
        if let Some(lost) =
            crate::orchestrator::locks::lost_lock_at_retry(self.events.iter(), &self.step_id.0, now)
        {
            return Decision::Fail {
                attempt,
                error: lost.error(),
                reason: "lock-lost",
                record: Box::new(lost.record(
                    &self.message.run_id.0,
                    &self.step_id.0,
                    &self.step_name,
                    attempt,
                )),
            };
        }
        let retries = self.max_retries;
        if attempt > retries + 1 {
            return Decision::Fail {
                attempt,
                error: exceeded_retries(&self.step_name, retries, attempt, last_started_at),
                reason: "max-retries",
                record: Box::new(exceeded_retries_record(
                    &self.message.run_id.0,
                    &self.step_id.0,
                    &self.step_name,
                    attempt,
                    retries,
                    last_started_at,
                )),
            };
        }
        let deliveries = self.start.meta.attempt;
        let max_deliveries = self.max_deliveries();
        if deliveries > max_deliveries && self.stalled(now) {
            let message = format!(
                "Step \"{}\" failed with MAX_DELIVERIES_EXCEEDED: its queue message was delivered {deliveries} times (more than {max_deliveries}) without the step starting",
                self.step_name
            );
            return Decision::Fail {
                attempt,
                error: ErrorRecord::typed("FatalError", message),
                reason: "max-deliveries",
                record: Box::new(
                    LogRecord::new(
                        LogLevel::Error,
                        "Step message exceeded max deliveries without starting",
                    )
                    .step()
                    .with("workflowRunId", self.message.run_id.0.clone())
                    .with("stepName", self.step_name.clone())
                    .with("stepId", self.step_id.0.clone())
                    .with("deliveries", deliveries)
                    .with("maxDeliveries", max_deliveries)
                    .with("errorCode", "MAX_DELIVERIES_EXCEEDED"),
                ),
            };
        }
        Decision::Run {
            attempt,
            first_started_at,
        }
    }

    /// Reports that none of the step's events, and no pending retry, falls
    /// within the stall window before `now`.
    fn stalled(&self, now: Timestamp) -> bool {
        let mut last = None;
        for event in self.step_events() {
            let time = match &event.kind {
                EventKind::StepCreated(_) | EventKind::StepStarted(_) => event.created_at,
                EventKind::StepRetrying(data) => data
                    .retry_after
                    .map_or(event.created_at, |at| at.max(event.created_at)),
                _ => continue,
            };
            last = last.max(Some(time));
        }
        last.is_none_or(|last| last.0 < now.0 - STALL_WINDOW)
    }

    /// Goes on once the run is known: checks its deployment, then reads the
    /// log, or on a plain first delivery runs the message's attempt without
    /// it, as the SDK's step handler does.
    fn run_known(&mut self, now: Timestamp) -> Action {
        let prologue = if self.message.run_context.is_some() {
            "run_context"
        } else {
            "runs_get"
        };
        self.attribute("workflow.step.dispatch_prologue", prologue);
        let run = self.run.as_ref().expect("the run is known");
        match affinity::guard(&self.start, run, self.reroute_message()) {
            Guard::Continue => {}
            Guard::Reroute(message) => {
                self.state = State::Reroute;
                return Action::Effects(vec![WorldCall::Queue(message)]);
            }
            Guard::Fail(failure) => {
                let (error, record) = *failure;
                self.logs.push(record);
                return self.fail_mismatch(error);
            }
        }
        self.warn_past_cap();
        if self.needs_log() {
            return self.read_log(AfterLog::Decide);
        }
        let attempt = self.message.step_attempt.unwrap_or(1);
        self.decided("run", None);
        self.begin(now, attempt, None)
    }

    /// Reports whether the delivery reads the log before it decides: any
    /// delivery but the first of a message that marks neither a retry nor a
    /// resend, and any delivery past the most deliveries.
    fn needs_log(&self) -> bool {
        let message = &self.message;
        let meta = &self.start.meta;
        meta.attempt > self.max_deliveries()
            || meta.delivery_count != 1
            || message.step_attempt.unwrap_or(1) > 1
            || message.step_resent
    }

    /// Warns that the message is delivered past the most deliveries, at the
    /// first delivery past them and then at every power of two past them, as
    /// the SDK's `warnPastDeliveryCap`.
    fn warn_past_cap(&mut self) {
        let deliveries = self.start.meta.attempt;
        let max_deliveries = self.max_deliveries();
        let past = deliveries.saturating_sub(max_deliveries);
        if !past.is_power_of_two() {
            return;
        }
        let record = LogRecord::new(LogLevel::Warn, "Step message delivered past max deliveries")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("stepId", self.step_id.0.clone())
            .with("stepName", self.step_name.clone())
            .with("attempt", deliveries)
            .with("maxDeliveries", max_deliveries);
        self.logs.push(record);
    }

    /// Reads the log, then goes on with `then`.
    fn read_log(&mut self, then: AfterLog) -> Action {
        self.state = State::ReadLog { then };
        let call = self.list_events(None);
        self.effects_with_key(vec![call])
    }

    /// Runs an attempt the delivery may run, with the step's input: the one
    /// the message carries, else the one its creation event holds.
    fn begin(
        &mut self,
        now: Timestamp,
        attempt: u32,
        first_started_at: Option<Timestamp>,
    ) -> Action {
        match self.message.step_input.clone() {
            Some(carried) => self.start_attempt(now, attempt, first_started_at, carried.input),
            None => self.read_input(attempt, first_started_at),
        }
    }

    /// Reads the step's input from the event that created it: the one the
    /// message names, else the one the log shows, reading the log for it
    /// when the delivery has not.
    fn read_input(&mut self, attempt: u32, first_started_at: Option<Timestamp>) -> Action {
        let named = self.message.step_created_event_id.clone();
        let found = named.or_else(|| {
            self.step_events()
                .find(|event| match &event.kind {
                    EventKind::StepCreated(_) => true,
                    EventKind::StepStarted(data) => data.creates_step(),
                    _ => false,
                })
                .map(|event| event.event_id.clone())
        });
        match found {
            Some(event_id) => {
                self.state = State::ReadInput {
                    attempt,
                    first_started_at,
                };
                let call = WorldCall::EventsGet(EventsGetInput {
                    run_id: self.message.run_id.clone(),
                    event_id,
                });
                self.effects_with_key(vec![call])
            }
            None if !self.log_read => self.read_log(AfterLog::Input {
                attempt,
                first_started_at,
            }),
            None => retry(format!(
                "step {} of run {} has no creation event",
                self.step_id.0, self.message.run_id.0
            )),
        }
    }

    /// Writes `step_started` for the attempt, or fails a step this
    /// deployment does not register.
    fn start_attempt(
        &mut self,
        now: Timestamp,
        attempt: u32,
        first_started_at: Option<Timestamp>,
        input: Payload,
    ) -> Action {
        if !self.registered {
            let run_id = &self.message.run_id.0;
            self.logs.push(not_registered_record(
                run_id,
                &self.step_id.0,
                &self.step_name,
            ));
            let then = AfterKey::Unregistered { attempt };
            if self.key_requested {
                return self.after_key(then);
            }
            return self.read_key(then);
        }
        // The step's creation time, as the message carries it or the log
        // read anyway shows it, on its first attempt.
        let step_created_at = if attempt == 1 {
            self.message.step_created_at.or_else(|| {
                self.step_events().find_map(|event| match event.kind {
                    EventKind::StepCreated(_) => Some(event.created_at),
                    _ => None,
                })
            })
        } else {
            None
        };
        let event = self.new_event(EventKind::StepStarted(StepStartedData {
            step_name: self.step_name.clone(),
            attempt,
            ..Default::default()
        }));
        let call = self.create_event(
            event,
            EventsCreateOptions {
                step_created_at,
                ..Default::default()
            },
        );
        self.claim = (Some(now), None);
        // As the SDK's opt-in optimistic background start, a first delivery
        // that read no log starts the body of a step that allows retries
        // while its start is written; the outcome waits for the start.
        if self.start.optimizations.optimistic_background_start()
            && !self.log_read
            && self.max_retries > 0
        {
            self.optimistic_start = Some(call);
            let then = AfterKey::Run {
                attempt,
                started_at: first_started_at.unwrap_or(now),
                input,
                run: self.run_info(now),
            };
            if self.key_requested {
                return self.after_key(then);
            }
            return self.read_key(then);
        }
        self.state = State::Start {
            attempt,
            first_started_at,
            input,
            run: self.run_info(now),
        };
        Action::Effects(vec![call])
    }

    /// Reads the run's key alone, then goes on with `then`.
    fn read_key(&mut self, then: AfterKey) -> Action {
        self.state = State::Key { then };
        self.effects_with_key(Vec::new())
    }

    /// Goes on once the run's key is known.
    fn after_key(&mut self, then: AfterKey) -> Action {
        match then {
            AfterKey::Run {
                attempt,
                started_at,
                input,
                mut run,
            } => {
                run.encryption = self.keys.is_some();
                let input = match envelope::open_value(&input.0, self.keys.as_ref()) {
                    Ok(text) => EncodedValue::from(text),
                    // As the SDK's step handler hydrates the input in the
                    // attempt, an input that fails to decrypt fails the
                    // attempt with its `RuntimeDecryptionError`.
                    Err(error) if error.is_decryption() => {
                        let outcome = thrown(error.decryption_error());
                        return self.attempt_threw(attempt, started_at, outcome);
                    }
                    Err(error) => {
                        return retry(format!("step {}'s input: {error}", self.step_id.0));
                    }
                };
                if is_unserializable_step_input(&input) {
                    if let Some(call) = self.optimistic_start.take() {
                        self.state = State::OptimisticStart {
                            attempt,
                            then: AfterStart::Unserializable,
                        };
                        return Action::Effects(vec![call]);
                    }
                    let error = self.wrap(unserializable_arguments().to_devalue().as_bytes());
                    return self.write_failure(attempt, error, false);
                }
                // A host that keeps the run's state rebuilds it itself.
                if self.start.host_keeps_state() {
                    return self.run_attempt(attempt, started_at, input, run, None);
                }
                // As the Workflow SDK's step handler does, the run's state is
                // rebuilt from its log only when the input refers to versions
                // a fresh context lacks.
                let mut context = StateContext::new();
                context.set_marks_identity(self.start.frozen_identity);
                if input
                    .devalue()
                    .is_some_and(|text| context.needs_recovery(text))
                {
                    context.set_writes_source_refs(false);
                    self.state = State::Recover {
                        attempt,
                        started_at,
                        input,
                        run,
                        context: Box::new(context),
                        pages: 0,
                    };
                    return Action::Effects(vec![WorldCall::RunsGet(RunsGetInput {
                        run_id: self.message.run_id.clone(),
                        resolve_data: ResolveData::All,
                    })]);
                }
                self.run_attempt(attempt, started_at, input, run, Some(context))
            }
            AfterKey::Unregistered { attempt } => {
                let error = self.wrap(not_registered(&self.step_name).to_devalue().as_bytes());
                self.write_failure(attempt, error, false)
            }
        }
    }

    /// Ends an attempt that threw `outcome` before its body ran, once its
    /// optimistic start, if any, is written.
    fn attempt_threw(
        &mut self,
        attempt: u32,
        started_at: Timestamp,
        outcome: StepOutcome,
    ) -> Action {
        if let Some(call) = self.optimistic_start.take() {
            self.state = State::OptimisticStart {
                attempt,
                then: AfterStart::Unreadable(outcome),
            };
            return Action::Effects(vec![call]);
        }
        self.state = State::Running { attempt };
        let completion = StepCompletion {
            step_id: self.step_id.clone(),
            outcome,
            wrote_to_run: false,
        };
        self.on_steps(started_at, vec![completion])
    }

    /// Has the SDK run the attempt, with its input read with `context`, or as
    /// the log holds it for a host that keeps the run's state.
    fn run_attempt(
        &mut self,
        attempt: u32,
        started_at: Timestamp,
        input: EncodedValue,
        run: RunInfo,
        context: Option<StateContext>,
    ) -> Action {
        let mut input = input;
        if let Some(mut context) = context
            && let Some(text) = input.devalue()
        {
            match context.read_step_input(text) {
                Ok((plain, step_state)) => {
                    if let Some(plain) = plain {
                        input = EncodedValue::from_devalue(plain.as_bytes());
                    }
                    self.step_state = Some((context, step_state));
                }
                Err(error) => {
                    return self.attempt_threw(attempt, started_at, unreadable_state(&error));
                }
            }
        }
        let invocation = StepInvocation {
            awaits_run_start: false,
            state_records: self.start.host_keeps_state(),
            run,
            step_id: self.step_id.clone(),
            step_name: self.step_name.clone(),
            input,
            attempt,
            max_attempts: self.max_retries + 1,
            started_at,
            inline: false,
            latency: None,
        };
        self.attempt = attempt;
        if let Some(call) = self.optimistic_start.take() {
            self.state = State::OptimisticStart {
                attempt,
                then: AfterStart::Body,
            };
            return Action::EffectsAndSteps {
                calls: vec![call],
                start: vec![invocation],
            };
        }
        self.state = State::Running { attempt };
        Action::AwaitSteps {
            start: vec![invocation],
            until: None,
        }
    }

    /// The `workflow.resume.*` attributes the attempt reports, once: from
    /// its start's write and when its code started, which the host reports
    /// with its outcome. A start answered after the code started is left
    /// out, as on the SDK's optimistic start.
    pub(crate) fn resume_attributes(
        &mut self,
        code_started: Timestamp,
    ) -> BTreeMap<String, JsonValue> {
        let Some(tracking) = self.resume.take() else {
            return BTreeMap::new();
        };
        let (started, completed) = self.claim;
        tracking
            .attributes(&crate::resume::Claim {
                attempt: self.attempt,
                started,
                completed: completed.filter(|at| *at <= code_started),
                code_started,
            })
            .unwrap_or_default()
    }

    /// The span attribute of an attempt that ran ahead of a start that
    /// failed, as the SDK's `reconcileOptimisticStart` sets it.
    pub(crate) fn failed_start_attribute(&self) -> Option<(String, JsonValue)> {
        let State::Discard {
            failed: Some(error),
            ..
        } = &self.state
        else {
            return None;
        };
        Some(if crate::resend::refuses(error) {
            ("workflow.step.start_committed".into(), false.into())
        } else {
            ("workflow.step.start_outcome_unknown".into(), true.into())
        })
    }

    /// Writes the step's output with the context its input was read with.
    /// An output whose input was read without a context writes no records,
    /// and loses the SDK's frozen marks all the same. A host that keeps the
    /// run's state wrote the output's records itself.
    fn write_output(&mut self, output: EncodedValue) -> EncodedValue {
        if self.start.host_keeps_state() {
            return output;
        }
        let Some(text) = output.devalue() else {
            return output;
        };
        let entropy = &mut self.entropy;
        let mut fresh = (StateContext::new(), StepState::default());
        let (context, step_state) = self.step_state.as_mut().unwrap_or(&mut fresh);
        let written = context.write_step_output(step_state, text, &mut || entropy.uuid());
        match written {
            Ok(Some(text)) => EncodedValue::from_devalue(text.as_bytes()),
            _ => output,
        }
    }

    /// Reads a payload of the run's log into a context being rebuilt.
    fn ingest(
        &self,
        context: &mut StateContext,
        payload: &Payload,
        source: Option<&str>,
    ) -> Result<(), String> {
        let opened = envelope::open_value(&payload.0, self.keys.as_ref()).map_err(|error| {
            format!("a payload of run {}'s log: {error}", self.message.run_id.0)
        })?;
        let Some(text) = opened.strip_prefix(b"devl") else {
            return Ok(());
        };
        if source.is_none() && !text.windows(10).any(|w| w == b"StateRefV1") {
            return Ok(());
        }
        // A payload recovery cannot read is left out, as the Workflow SDK
        // leaves out what it cannot revive; a step input that needs it fails.
        let _ = context.ingest(text, source);
        Ok(())
    }

    /// Reads a page of the run's log, oldest first, for rebuilding its
    /// state.
    fn recovery_page(&self, cursor: Option<String>) -> WorldCall {
        WorldCall::EventsList(EventsListInput {
            run_id: self.message.run_id.clone(),
            pagination: PaginationOptions {
                cursor,
                limit: Some(1000),
                sort_order: Some(SortOrder::Asc),
            },
            ..EventsListInput::default()
        })
    }

    /// Returns `calls`, with the run's key asked for after them the first
    /// time.
    fn effects_with_key(&mut self, mut calls: Vec<WorldCall>) -> Action {
        if !self.key_requested {
            let run = self.run.as_ref().expect("the run is known");
            calls.push(WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                run_id: run.run_id.clone(),
                deployment_id: run.deployment_id.clone(),
            }));
            self.key_requested = true;
            self.key_in_flight = true;
        }
        Action::Effects(calls)
    }

    /// Takes the result of `runs.getEncryptionKey`.
    fn take_key(&mut self, result: Option<Result<WorldResult, WorldError>>) -> Result<(), Action> {
        match result {
            Some(Ok(WorldResult::EncryptionKey(None))) => Ok(()),
            Some(Ok(WorldResult::EncryptionKey(Some(Payload(key))))) => {
                match <[u8; 32]>::try_from(&key[..]) {
                    Ok(key) => {
                        self.keys = Some(RunKeys::new(&key));
                        Ok(())
                    }
                    Err(_) => Err(retry(format!(
                        "the run's key is {} bytes, not 32",
                        key.len()
                    ))),
                }
            }
            Some(Err(error)) => Err(retry_call("runs.getEncryptionKey", &error)),
            _ => Err(retry("runs.getEncryptionKey returned no key")),
        }
    }

    fn max_deliveries(&self) -> u32 {
        max_deliveries(&self.start.limits)
    }

    /// Returns the run as step code sees it, as the Workflow SDK's step
    /// handler builds it: its start is the run's `startedAt`, else `now`.
    fn run_info(&self, now: Timestamp) -> RunInfo {
        let run = self.run.as_ref().expect("the run was read");
        run_info(&self.start, run, now, self.keys.is_some())
    }

    fn write_failure(&mut self, attempt: u32, error: Payload, after_step_body: bool) -> Action {
        let run = self.run.as_ref().expect("the run was read");
        let data = StepResultData {
            step_name: self.step_name.clone(),
            workflow_name: run.workflow_name.clone(),
            attempt,
            error: Some(error),
            ..Default::default()
        };
        self.write_outcome(
            EventKind::StepFailed(data),
            after_step_body,
            DeliveryOutcome::Ack,
            None,
        )
    }

    fn write_outcome(
        &mut self,
        kind: EventKind,
        after_step_body: bool,
        then: DeliveryOutcome,
        unwritten: Option<Unwritten>,
    ) -> Action {
        let event = self.new_event(kind);
        self.state = State::Outcome { then, unwritten };
        Action::Effects(vec![self.create_event(
            event,
            EventsCreateOptions {
                after_step_body,
                ..Default::default()
            },
        )])
    }

    /// Ends a delivery whose attempt's `step_started` the World refused, as
    /// the Workflow SDK's step executor maps the refusal: a throttled or too
    /// early start is delivered again, a run that ended is acknowledged, and
    /// anything else is retried.
    fn start_refused(&mut self, error: &WorldError) -> Action {
        let run_id = &self.message.run_id.0;
        self.logs
            .extend(start_refusal_record(run_id, &self.step_id.0, error));
        refusal_outcome(error)
    }

    /// Queues an orchestrator to consume what the delivery recorded, then ends
    /// with `then`.
    fn wake(&mut self, then: DeliveryOutcome) -> Action {
        let run = self.run.as_ref().expect("the run was read");
        let call = WorldCall::Queue(Box::new(wake_message(delivery_prefix(&self.start), run)));
        self.state = State::Wake { then };
        Action::Effects(vec![call])
    }

    /// The step's message, to queue again on the run's deployment. It keeps
    /// the step's retention but not its key, which the queue holds for the
    /// message this delivery acknowledges.
    fn reroute_message(&self) -> QueueInput {
        let message = &self.message;
        run_queue_input(
            delivery_prefix(&self.start),
            delivery_workflow(&self.start),
            WorkflowInvokePayload {
                run_id: message.run_id.clone(),
                step_id: Some(self.step_id.clone()),
                step_name: self.step_name.clone(),
                step_attempt: message.step_attempt,
                step_resent: message.step_resent,
                step_created_at: message.step_created_at,
                step_created_event_id: message.step_created_event_id.clone(),
                step_input: message.step_input.clone(),
                run_context: message.run_context.clone(),
                hook_resume_timing: message.hook_resume_timing.clone(),
                ..Default::default()
            },
            QueueOptions {
                retention_seconds: Some(step_retention(self.max_retries)),
                ..Default::default()
            },
        )
    }

    /// Fails the run of a delivery that reached the wrong deployment,
    /// out-of-band and unencrypted: the run's key may be gone with its
    /// deployment.
    fn fail_mismatch(&mut self, error: ErrorRecord) -> Action {
        let run = self.run.as_ref().expect("the run was read");
        let error = wrap_payload(
            run,
            None,
            self.codec,
            &mut self.entropy,
            error.to_devalue().as_bytes(),
        );
        let event = CreateEventRequest {
            kind: EventKind::RunFailed(RunFailedData {
                error: Some(error),
                error_code: affinity::DEPLOYMENT_MISMATCH.into(),
            }),
            correlation_id: String::new(),
            occurred_at: None,
            consumed_through: None,
            spec_version: affinity::run_write_spec_version(run),
        };
        self.state = State::Mismatch;
        Action::Effects(vec![
            self.create_event(event, EventsCreateOptions::default()),
        ])
    }

    /// Wraps devalue text in the run's envelope.
    fn wrap(&mut self, text: &[u8]) -> Payload {
        let run = self.run.as_ref().expect("the run was read");
        wrap_payload(run, self.keys.as_ref(), self.codec, &mut self.entropy, text)
    }

    fn step_events(&self) -> impl Iterator<Item = &Event> {
        self.events
            .iter()
            .filter(|event| event.correlation_id == self.step_id.0)
    }

    fn list_events(&self, cursor: Option<String>) -> WorldCall {
        WorldCall::EventsList(EventsListInput {
            run_id: self.message.run_id.clone(),
            pagination: PaginationOptions {
                cursor,
                ..PaginationOptions::default()
            },
            ..EventsListInput::default()
        })
    }

    fn new_event(&self, kind: EventKind) -> CreateEventRequest {
        CreateEventRequest {
            kind,
            correlation_id: self.step_id.0.clone(),
            occurred_at: None,
            consumed_through: None,
            spec_version: crate::protocol::SPEC_VERSION,
        }
    }

    fn create_event(&self, event: CreateEventRequest, options: EventsCreateOptions) -> WorldCall {
        WorldCall::EventsCreate(Box::new(EventsCreateInput {
            run_id: self.message.run_id.clone(),
            event,
            options,
        }))
    }
}

/// Returns the run a step message's run context names, as far as the
/// delivery needs it: a running run of the message's workflow.
fn context_run(
    start: &Start,
    message: &WorkflowInvokePayload,
    context: &RunDispatchContext,
) -> Run {
    Run {
        run_id: message.run_id.clone(),
        workflow_name: delivery_workflow(start).to_owned(),
        status: Status::Running,
        input: None,
        output: None,
        error: None,
        error_code: String::new(),
        attributes: if context.root_run_id.is_empty() {
            Default::default()
        } else {
            [(
                ROOT_RUN_ID_ATTRIBUTE.to_owned(),
                context.root_run_id.clone(),
            )]
            .into()
        },
        deployment_id: context.deployment_id.clone(),
        encryption_public_key: String::new(),
        spec_version: context.spec_version,
        created_at: Timestamp(0),
        updated_at: Timestamp(0),
        started_at: context.started_at,
        completed_at: None,
        execution_context: Default::default(),
        expired_at: None,
        start_hook: None,
    }
}

/// What an attempt's outcome records.
pub(crate) enum AttemptResult {
    /// No step code ran: the message comes back after the delay.
    NotRun(crate::protocol::time::Millis),
    /// `step_completed` with the step's output.
    Completed(EncodedValue),
    /// `step_failed` with the error: the step's own when it is fatal, and
    /// otherwise the core's, with the step's error as its cause.
    Failed {
        error: EncodedValue,
        /// When its retry was due, for a step failed because its message
        /// would expire first.
        outlived: Option<Timestamp>,
    },
    /// `step_retrying` with the step's error, due again at `retry_at`.
    Retrying {
        error: EncodedValue,
        retry_at: Timestamp,
    },
}

impl AttemptResult {
    fn failed(error: EncodedValue) -> Self {
        AttemptResult::Failed {
            error,
            outlived: None,
        }
    }
}

/// What the SDK logs when the World refuses a write of the step's outcome.
enum Unwritten {
    /// The step's completion, of a run that is gone.
    Completed,
    /// The failure of a step whose message was delivered past the most
    /// deliveries, logged as the record says.
    PastDeliveries(Box<LogRecord>),
}

/// Warns that a step's body ran ahead of its start, whose write then failed:
/// `refused` when the World answered that it committed nothing for it. As the
/// SDK's `warnStartNotConfirmed`.
pub(crate) fn start_not_confirmed(
    refused: bool,
    run_id: &str,
    step_id: &str,
    step_name: &str,
    attempt: u32,
    message: Option<&str>,
) -> LogRecord {
    let warning = if refused {
        START_REFUSED_WARNING
    } else {
        START_UNANSWERED_WARNING
    };
    let record = LogRecord::new(LogLevel::Warn, warning)
        .with("workflowRunId", run_id.to_owned())
        .with("stepId", step_id.to_owned())
        .with("stepName", step_name.to_owned())
        .with("attempt", attempt);
    match message {
        Some(message) => record.with("message", message.to_owned()),
        None => record,
    }
}

/// How a delivery ends whose attempt's start the World refused with `error`.
fn refusal_outcome(error: &WorldError) -> Action {
    match error.sentinel.as_str() {
        "throttled" | "too_early" => {
            redeliver_after(error.retry_after.map_or(1000, |after| after.0 as i64))
        }
        "run_expired" => Action::Done(DeliveryOutcome::Ack),
        _ => retry_call("events.create", error),
    }
}

/// What the SDK logs of an attempt whose start the World refused with
/// `error`, when the refusal defers it or ends the delivery.
pub(crate) fn start_refusal_record(
    run_id: &str,
    step_id: &str,
    error: &WorldError,
) -> Option<LogRecord> {
    match error.sentinel.as_str() {
        "throttled" => {
            let after = error.retry_after.map_or(1000, |after| after.0.max(1000));
            let record = LogRecord::new(LogLevel::Info, "Throttled on step_started, deferring");
            Some(record.with("retryAfterSeconds", after.div_ceil(1000)))
        }
        "run_expired" => Some(LogRecord::new(
            LogLevel::Info,
            format!(
                "Workflow run \"{run_id}\" has already completed, skipping step \"{step_id}\": {}",
                error.message
            ),
        )),
        _ => None,
    }
}

/// A record of the SDK's step logger about the step `step_name`.
fn step_record(
    level: LogLevel,
    message: &str,
    run_id: &str,
    step_id: &str,
    step_name: &str,
) -> LogRecord {
    LogRecord::new(level, message)
        .step()
        .with("workflowRunId", run_id)
        .with("stepName", step_name)
        .with("stepId", step_id)
}

/// What the SDK logs of a step it fails for having started more times than
/// its retries allow, as `failStepForExhaustedRetries` does.
pub(crate) fn exceeded_retries_record(
    run_id: &str,
    step_id: &str,
    step_name: &str,
    attempt: u32,
    max_retries: u32,
    last_started_at: Option<Timestamp>,
) -> LogRecord {
    let message = "Step exceeded max retries";
    let record = step_record(LogLevel::Error, message, run_id, step_id, step_name)
        .with("attempt", attempt)
        .with("maxRetries", max_retries);
    match last_started_at {
        Some(at) => record.with("lastStartedAt", iso_8601(at)),
        None => record,
    }
}

/// What the SDK logs of a step it fails because the lease of a lock slot
/// the run holds passed, as `failStepForLostLock` does.
pub(crate) fn lost_lock_record(
    run_id: &str,
    step_id: &str,
    step_name: &str,
    attempt: u32,
    fencing_token: u64,
    lease_expires_at: Timestamp,
) -> LogRecord {
    let message = "Step retry not run: the lease of a lock slot the run holds has passed";
    step_record(LogLevel::Warn, message, run_id, step_id, step_name)
        .with("attempt", attempt)
        .with("fencingToken", fencing_token)
        .with("leaseExpiresAt", iso_8601(lease_expires_at))
}

/// What the SDK logs of a step the deployment does not have.
pub(crate) fn not_registered_record(run_id: &str, step_id: &str, step_name: &str) -> LogRecord {
    LogRecord::new(
        LogLevel::Error,
        "Step function not registered, failing step",
    )
    .with("workflowRunId", run_id)
    .with("stepName", step_name)
    .with("stepId", step_id)
}

/// What the SDK logs of a failed attempt whose retry, due at `retry_at`,
/// would come after its queue message expired.
pub(crate) fn retry_outlives(
    run_id: &str,
    step_name: &str,
    attempt: u32,
    retry_at: Timestamp,
) -> LogRecord {
    LogRecord::new(
        LogLevel::Error,
        "Step retry would outlive its queue message, failing the step",
    )
    .step()
    .with("workflowRunId", run_id)
    .with("stepName", step_name)
    .with("attempt", attempt)
    .with("retryAt", iso_8601(retry_at))
}

/// What the SDK logs of a completed step whose outcome the World refused
/// with `error` because the run is gone.
pub(crate) fn run_gone(run_id: &str, step_id: &str, error: &WorldError) -> LogRecord {
    LogRecord::new(LogLevel::Warn, "Workflow run gone, skipping step")
        .step()
        .with("workflowRunId", run_id)
        .with("stepId", step_id)
        .with("during", "outcome")
        .with("message", error.message.clone())
        .with("status", u32::from(crate::rules::errors::status(error)))
}

/// Decides what an attempt's outcome records, as the Workflow SDK's step
/// executor does: a failure retries while the step has retries left and its
/// retry is due before the message carrying it, sent at
/// `message_created_at`, expires.
pub(crate) fn attempt_result(
    step_name: &str,
    attempt: u32,
    max_retries: u32,
    now: Timestamp,
    message_created_at: Option<Timestamp>,
    outcome: StepOutcome,
) -> AttemptResult {
    let (error, message, retry_after) = match outcome {
        StepOutcome::Completed { output } => return AttemptResult::Completed(output),
        StepOutcome::NotRun { after } => return AttemptResult::NotRun(after),
        StepOutcome::Failed {
            error,
            message,
            aborted: true,
            ..
        } => return AttemptResult::failed(aborted(&message, &error)),
        StepOutcome::Failed { error, fatal, .. } if fatal => {
            return AttemptResult::failed(error);
        }
        StepOutcome::Failed {
            error,
            message,
            retry_after_ms,
            ..
        } => (
            error,
            message,
            retry_after_ms.map(|after| Timestamp(now.0 + after.0 as i64)),
        ),
    };
    if attempt > max_retries {
        let message = format!(
            "Step \"{step_name}\" failed after {max_retries} {}: {message}",
            retries_word(max_retries)
        );
        return AttemptResult::failed(wrapped(message, &error));
    }
    let retry_at = retry_after.unwrap_or(Timestamp(now.0 + DEFAULT_RETRY_DELAY));
    let retention = if max_retries > 0 {
        RETENTION_WITH_RETRIES
    } else {
        RETENTION_WITHOUT_RETRIES
    };
    if message_created_at
        .is_some_and(|created_at| retry_at.0 > created_at.0 + retention - RETRY_EXPIRY_SLACK)
    {
        let message = format!(
            "Step \"{step_name}\" could not be retried: its next attempt at {} is past the retention of its queue message: {message}",
            iso_8601(retry_at)
        );
        return AttemptResult::Failed {
            error: wrapped(message, &error),
            outlived: Some(retry_at),
        };
    }
    AttemptResult::Retrying { error, retry_at }
}

/// The error of a step started more times than its retries allow; the last
/// start, when there is one, never recorded a result.
pub(crate) fn exceeded_retries(
    step_name: &str,
    max_retries: u32,
    attempt: u32,
    last_started_at: Option<Timestamp>,
) -> ErrorRecord {
    let mut message = format!(
        "Step \"{step_name}\" exceeded max retries ({max_retries} {})",
        retries_word(max_retries)
    );
    if let Some(started_at) = last_started_at {
        message.push_str(&format!(
            ": attempt {} started at {} and never recorded a result. The invocation running it likely crashed, ran out of memory, hit its timeout, or was stopped before it could record the result. Check that invocation's logs for the cause.",
            attempt - 1,
            iso_8601(started_at)
        ));
    }
    ErrorRecord::typed("FatalError", message)
}

/// Returns the `SerializationError` of a step whose arguments failed to
/// serialize, as the SDK's step executor completes a placeholder input.
pub(crate) fn unserializable_arguments() -> ErrorRecord {
    ErrorRecord {
        cause: Some(Box::new(crate::error::Cause::Undefined)),
        workflow_error: true,
        ..ErrorRecord::named(
            "SerializationError",
            "Failed to serialize step arguments\n╰▶ hint: Ensure you're passing workflow serializable types. Check the serialization docs to see what's serializable: https://workflow-sdk.dev/docs/foundations/serialization",
        )
    }
}

/// The devalue text of the SDK's `unserializableStepInputPlaceholder`, the
/// input it records for a step whose arguments failed to serialize: an
/// argument list holding a marker, and a flag no real input has.
pub(crate) const UNSERIALIZABLE_STEP_INPUT: &str = r#"[{"args":1,"closureVars":3,"thisVal":-1,"__workflowUnserializableStepInput":4},[2],"[input unavailable: step argument serialization failed]",[],true]"#;

/// Reports whether a step's opened input is the SDK's placeholder for
/// arguments that failed to serialize. A delivery that left the step's
/// creation without its failure leaves it as the step's input, and the step
/// then fails with a `SerializationError` rather than running.
pub(crate) fn is_unserializable_step_input(input: &EncodedValue) -> bool {
    Spliceable::parse(devalue_text(input))
        .is_ok_and(|value| value.has_true_key("__workflowUnserializableStepInput"))
}

/// The outcome of an attempt that threw `error`, which allows a retry.
pub(crate) fn thrown(error: ErrorRecord) -> StepOutcome {
    StepOutcome::Failed {
        error: EncodedValue::from_devalue(error.to_devalue().as_bytes()),
        message: error.message.clone(),
        fatal: false,
        retry_after_ms: None,
        aborted: false,
    }
}

/// The outcome of an attempt whose input's state could not be read, as the
/// Workflow SDK's step handler ends it. Input that refers to state the
/// run's log does not hold fails the step with a `FatalError` caused by the
/// SDK's `WorkflowStateMissingError`: every retry would fail the same way.
/// Any other unreadable state is the attempt's error, which retries.
pub(crate) fn unreadable_state(error: &crate::state::StateError) -> StepOutcome {
    let (error, fatal) = match error {
        crate::state::StateError::Missing(message) => {
            // The error sets its name after its constructor read the stack.
            let cause = ErrorRecord {
                stack: Some(format!("Error: {message}")),
                ..ErrorRecord::named("WorkflowStateMissingError", message.as_str())
            };
            let error = ErrorRecord::typed(
                "FatalError",
                format!("Cannot read the frozen state in this step's input: {message}"),
            )
            .with_cause(cause);
            (error, true)
        }
        crate::state::StateError::Invalid(message) => {
            (ErrorRecord::named(PLAIN_ERROR, message.as_str()), false)
        }
    };
    StepOutcome::Failed {
        error: EncodedValue::from_devalue(error.to_devalue().as_bytes()),
        message: error.message.clone(),
        fatal,
        retry_after_ms: None,
        aborted: false,
    }
}

/// The error of a step the deployment does not have.
pub(crate) fn not_registered(step_name: &str) -> ErrorRecord {
    ErrorRecord::typed(
        "FatalError",
        format!(
            "Step \"{step_name}\" is not registered in the current deployment. This usually indicates a build or bundling issue that caused the step to not be included in the deployment."
        ),
    )
}

/// Returns a `FatalError` with `message` and the step's error as its
/// cause.
fn wrapped(message: String, error: &EncodedValue) -> EncodedValue {
    let mut record = ErrorRecord::typed("FatalError", message);
    if let Ok(cause) = Spliceable::parse(devalue_text(error)) {
        if let Some(stack) = cause.error_stack() {
            record = record.with_stack(stack);
        }
        record = record.with_encoded_cause(cause);
    }
    EncodedValue::from_devalue(record.to_devalue().as_bytes())
}

/// The error a step aborted by its signal records, as the Workflow SDK's
/// `promoteAbortErrorToFatal` makes it: a `FatalError` whose message is
/// `Aborted: ` and the abort's, with the abort's stack.
fn aborted(message: &str, error: &EncodedValue) -> EncodedValue {
    let mut record = ErrorRecord::typed("FatalError", format!("Aborted: {message}"));
    if let Some(stack) = Spliceable::parse(devalue_text(error))
        .ok()
        .and_then(|error| error.error_stack())
    {
        record = record.with_stack(stack);
    }
    EncodedValue::from_devalue(record.to_devalue().as_bytes())
}

fn retries_word(retries: u32) -> &'static str {
    if retries == 1 { "retry" } else { "retries" }
}

/// How long a queue keeps a step's message.
pub(crate) fn step_retention(max_retries: u32) -> f64 {
    let retention = if max_retries > 0 {
        RETENTION_WITH_RETRIES
    } else {
        RETENTION_WITHOUT_RETRIES
    };
    retention as f64 / 1000.0
}

/// The most deliveries of a message the limits allow: `max_deliveries`,
/// clamped to 1 through [`MAX_DELIVERIES`], as the Workflow SDK reads
/// `WORKFLOW_MAX_QUEUE_DELIVERIES`.
pub(crate) fn max_deliveries(limits: &crate::protocol::worker::Limits) -> u32 {
    limits
        .max_deliveries
        .map_or(MAX_DELIVERIES, |limit| limit.clamp(1, MAX_DELIVERIES))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::StateError;

    /// A missing state record fails the step for good with a `FatalError`
    /// caused by `WorkflowStateMissingError`, as the SDK's step handler
    /// fails it; any other unreadable state is an error the step retries.
    #[test]
    fn unreadable_state_fails_as_the_sdk_does() {
        let StepOutcome::Failed {
            error,
            message,
            fatal,
            ..
        } = unreadable_state(&StateError::Missing("no version v1".into()))
        else {
            panic!("a failure");
        };
        assert!(fatal);
        assert_eq!(
            message,
            "Cannot read the frozen state in this step's input: no version v1"
        );
        let text = String::from_utf8_lossy(error.devalue().expect("devalue")).into_owned();
        for part in [
            "FatalError",
            "WorkflowStateMissingError",
            "Error: no version v1",
        ] {
            assert!(text.contains(part), "{text}");
        }

        let StepOutcome::Failed {
            error,
            message,
            fatal,
            ..
        } = unreadable_state(&StateError::Invalid("not a record".into()))
        else {
            panic!("a failure");
        };
        assert!(!fatal);
        assert_eq!(message, "not a record");
        let text = String::from_utf8_lossy(error.devalue().expect("devalue")).into_owned();
        assert!(!text.contains("FatalError"), "{text}");
    }
}
