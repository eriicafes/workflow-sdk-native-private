//! Inline steps: steps an orchestrator runs itself instead of queueing them.
//!
//! An orchestrator runs up to `Limits.maxInlineSteps` new steps inline until
//! `inlineStepDeadlineMargin` before the end of its `maxInlineStepsDuration`
//! window. An inline step's first `step_started`, with its input, creates it
//! in the declarations' batch. The
//! host runs the orchestrator's inline attempts concurrently; as soon as one
//! returns, the orchestrator writes its outcome in-band and replays, with the
//! others still running, so the workflow takes each result in the same
//! delivery and parallel branches don't advance in lockstep. An
//! attempt that fails with a retry hands the step to step deliveries for good,
//! and an orchestrator that finds an inline attempt whose delivery stopped
//! before its result runs the next attempt.

use std::collections::BTreeMap;

use super::{
    OrchestratorDelivery, RUN_EXPIRED, State, Then, carried_input, latency, step_message_key,
};
use crate::delivery::StepCompletion;
use crate::delivery::run_context;
use crate::delivery::{Action, Appended, delay_seconds, devalue_text, retry};
use crate::envelope;
use crate::error::ErrorRecord;
use crate::protocol::event::{Event, EventKind, StepResultData, StepStartedData, StepTelemetry};
use crate::protocol::ids::{EventId, StepId};
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::queue::{QueueInput, QueueOptions, WorkflowInvokePayload};
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::{InlinePolicy, LogLevel, LogRecord, StepInvocation, StepOutcome};
use crate::protocol::world::{EventsGetInput, WorldCall, WorldError, WorldResult};
use crate::state::StepState;
use crate::step::{
    AttemptResult, DEFAULT_MAX_RETRIES, attempt_result, exceeded_retries, exceeded_retries_record,
    is_unserializable_step_input, not_registered, not_registered_record, retry_outlives, run_gone,
    start_not_confirmed, step_retention, thrown, unreadable_state, unserializable_arguments,
};

/// How many new steps an orchestrator runs inline at once when the host sets no
/// limit, and the most it may set.
pub const DEFAULT_MAX_INLINE_STEPS: u32 = 3;
const MAX_INLINE_STEPS_LIMIT: u32 = 16;
/// How long after its start an orchestrator starts new steps inline when the
/// host sets no duration.
pub const DEFAULT_MAX_INLINE_STEPS_DURATION: Millis = Millis(2 * 60 * 1000);
/// How long before the end of its inline window an orchestrator stops
/// starting steps inline when the host sets no margin, as the Workflow SDK's
/// `WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS` default.
pub const DEFAULT_INLINE_STEP_DEADLINE_MARGIN: Millis = Millis(60 * 1000);

/// An attempt of an inline step the orchestrator runs.
pub(super) struct InlineRun {
    pub(super) id: StepId,
    pub(super) name: String,
    pub(super) attempt: u32,
    /// The attempt's `step_started` is written: an inline step's first,
    /// which the declarations' batch holds.
    pub(super) started: bool,
    /// The step's input: as the log holds it until the attempt is about to
    /// run, then as the SDK reads it, without state records.
    pub(super) input: EncodedValue,
    /// What the step's output is written with, once its input was read.
    pub(super) step_state: Option<StepState>,
    /// The attempt's start was written with the step's creation.
    pub(super) preclaimed: bool,
    /// The attempt's code started while the batch writing its start was
    /// unanswered, as on the SDK's turbo path.
    pub(super) optimistic: bool,
    /// When the delivery sent the write of the attempt's start.
    pub(super) start_sent: Option<Timestamp>,
    /// When the write of the attempt's start was answered.
    pub(super) start_answered: Option<Timestamp>,
    /// When the delivery had the host start the attempt.
    pub(super) code_started: Option<Timestamp>,
    /// What the attempt measures, when it is the first its batch runs.
    pub(super) tracking: Option<Box<latency::Tracking>>,
    /// The error the attempt throws when it reads its input: the input the
    /// log holds did not decrypt.
    pub(super) unopened: Option<ErrorRecord>,
    /// The step's creation, when its input must be read from it first: the
    /// World left it out of the log's page.
    pub(super) unread: Option<EventId>,
    /// What the boundary the delivery started the attempt at observed, when
    /// its outcome may be written ahead.
    pub(super) ahead: Option<Box<super::ahead::Observation>>,
    /// The attempt wrote to its own run.
    pub(super) wrote_to_run: bool,
    /// The attempt's outcome waited for the run-ahead's depth.
    pub(super) capped: bool,
    /// When the attempt returned while a call of the delivery held its
    /// outcome's write, and the `consumedThrough` mark the outcome then
    /// had. The SDK decides an outcome as its body returns, whatever the
    /// writer waits for.
    pub(super) decided: Option<(Timestamp, Option<u64>)>,
}

impl InlineRun {
    /// Whether the attempt returned at a mark its outcome is to carry.
    pub(super) fn marked(&self) -> bool {
        matches!(self.decided, Some((_, Some(_))))
    }
}

/// A step as the log records it.
pub(super) struct LogStep<'a> {
    pub(super) id: &'a str,
    pub(super) name: &'a str,
    pub(super) inline: bool,
    /// The step's creation, when a `step_created` recorded it.
    pub(super) created_at: Option<Timestamp>,
    /// The event that created it: its `step_created`, or an inline step's
    /// first `step_started`.
    pub(super) created_event_id: &'a EventId,
    /// Its input, as its creation event holds it.
    pub(super) input: Option<&'a Payload>,
    /// The time of its creation event.
    pub(super) creation_time: Timestamp,
    pub(super) starts: u32,
    pub(super) last_started_at: Option<Timestamp>,
    pub(super) retried: bool,
    /// The last of its events is a `step_retrying`, and the message of the
    /// orchestrator that wrote it, when an orchestrator did.
    pub(super) retrying: Option<(Timestamp, &'a str)>,
}

impl OrchestratorDelivery {
    /// The most steps the delivery runs inline at once.
    pub(super) fn max_inline_steps(&self) -> usize {
        self.start
            .limits
            .max_inline_steps
            .unwrap_or(DEFAULT_MAX_INLINE_STEPS)
            .min(MAX_INLINE_STEPS_LIMIT) as usize
    }

    /// Decides which of the pass's new steps run inline, in order: those the
    /// workflow asks to, and the rest while the orchestrator has inline slots
    /// left.
    pub(super) fn plan_inline(&self, now: Timestamp, policies: &[InlinePolicy]) -> Vec<bool> {
        let in_window = now.0 < self.inline_cutoff();
        let open = self
            .log
            .events
            .open_steps()
            .filter(|step| runnable(step) && !self.ran_inline.contains(step.id))
            .count();
        let mut slots = if in_window {
            self.max_inline_steps().saturating_sub(
                open + self.inline_queue.len()
                    + self.starting.len()
                    + self.running.len()
                    + self.outcomes.len(),
            )
        } else {
            0
        };
        policies
            .iter()
            .map(|policy| match policy {
                InlinePolicy::Always => true,
                InlinePolicy::Never => false,
                InlinePolicy::Auto if slots > 0 => {
                    slots -= 1;
                    true
                }
                InlinePolicy::Auto => false,
            })
            .collect()
    }

    /// Queues the next attempt of each inline step the log leaves open that
    /// this delivery has not run: a stopped delivery started it.
    pub(super) fn queue_open_inline(&mut self) -> Result<(), Action> {
        let mut open = Vec::new();
        for step in self.log.events.open_steps() {
            if !runnable(&step) || self.ran_inline.contains(step.id) {
                continue;
            }
            // As the SDK's step executor hydrates an inline step's input in
            // the attempt, an input that fails to decrypt fails the attempt
            // with its `RuntimeDecryptionError`, not the run.
            let mut unread = None;
            let (input, unopened) = match self.creation_input(step.id) {
                Ok(Some(input)) => opened(input),
                Ok(None) => {
                    unread = self
                        .creation_event(step.id)
                        .map(|event| event.event_id.clone());
                    opened(Ok(EncodedValue::default()))
                }
                Err(message) => return Err(retry(message)),
            };
            open.push(InlineRun {
                id: StepId(step.id.to_owned()),
                name: step.name.to_owned(),
                attempt: step.starts + 1,
                started: false,
                input,
                step_state: None,
                preclaimed: false,
                optimistic: false,
                start_sent: None,
                start_answered: None,
                code_started: None,
                tracking: None,
                unopened,
                unread,
                ahead: None,
                wrote_to_run: false,
                capped: false,
                decided: None,
            });
        }
        let node = !self.sandboxed();
        for run in open {
            if node && run.attempt > 1 {
                let meta = &self.start.meta;
                let mut record = LogRecord::new(LogLevel::Debug, "Re-running an open inline step")
                    .with("workflowRunId", self.message.run_id.0.clone())
                    .with("correlationId", run.id.0.clone())
                    .with("starts", run.attempt - 1)
                    .with("messageId", meta.message_id.clone())
                    .with("deliveryCount", meta.delivery_count)
                    .with("attempt", meta.attempt);
                if let Some(id) = &meta.request_id {
                    record = record.with("requestId", id.clone());
                }
                self.log(record.with("loopIteration", self.passes));
            }
            self.ran_inline.insert(run.id.0.clone());
            self.inline_queue.push_back(run);
        }
        Ok(())
    }

    /// Writes the start of each queued inline attempt and has the host run
    /// them, or ends the pass when no inline step runs.
    pub(super) fn next_inline(&mut self, now: Timestamp) -> Action {
        loop {
            let Some(run) = self.inline_queue.pop_front() else {
                if self.starting.is_empty() && self.running.is_empty() && self.outcomes.is_empty() {
                    if let Some(action) = self.deferred() {
                        return action;
                    }
                    return self.after_pass(now);
                }
                return self.await_inline(now);
            };
            if let Some(event_id) = run.unread.clone() {
                let call = WorldCall::EventsGet(EventsGetInput {
                    run_id: self.message.run_id.clone(),
                    event_id,
                });
                self.state = State::ReadInlineInput(Box::new(run));
                return Action::Effects(vec![call]);
            }
            let max_retries = self.max_retries(&run.name);
            if !self.registers_step(&run.name) {
                let error = not_registered(&run.name);
                let run_id = &self.message.run_id.0;
                self.log(not_registered_record(run_id, &run.id.0, &run.name));
                return self.write_inline_failure(&run, error.to_devalue().into_bytes(), false);
            }
            if is_unserializable_step_input(&run.input) {
                let error = unserializable_arguments();
                return self.write_inline_failure(&run, error.to_devalue().into_bytes(), false);
            }
            if run.attempt > 1 {
                if self.lacks_retry_locks() {
                    self.inline_queue.push_front(run);
                    return self.read_retry_locks(None, self.log.restored as usize);
                }
                let events = self.retry_locks.iter().flatten().chain(&self.log.events);
                let lost = super::locks::lost_lock_at_retry(events, &run.id.0, now);
                if let Some(lost) = lost {
                    let error = lost.error().to_devalue().into_bytes();
                    let run_id = &self.message.run_id.0;
                    self.log(lost.record(run_id, &run.id.0, &run.name, run.attempt));
                    return self.write_inline_failure(&run, error, false);
                }
            }
            if run.attempt > max_retries + 1 {
                let last_started_at = self
                    .step_events(&run.id.0)
                    .filter(|event| matches!(event.kind, EventKind::StepStarted(_)))
                    .map(|event| event.created_at)
                    .last();
                let error = exceeded_retries(&run.name, max_retries, run.attempt, last_started_at);
                self.log(exceeded_retries_record(
                    &self.message.run_id.0,
                    &run.id.0,
                    &run.name,
                    run.attempt,
                    max_retries,
                    last_started_at,
                ));
                return self.write_inline_failure(&run, error.to_devalue().into_bytes(), false);
            }
            if run.started {
                let mut run = run;
                if let Err(outcome) = self.read_inline_input(&mut run) {
                    return self.write_outcome(now, run, outcome);
                }
                if self.start_committed(&run.id.0) {
                    run.start_answered.get_or_insert(now);
                }
                self.starting.push(run);
                continue;
            }
            let kind = EventKind::StepStarted(StepStartedData {
                step_name: run.name.clone(),
                attempt: run.attempt,
                ..Default::default()
            });
            let event = self.new_event(kind, run.id.0.clone());
            let call = self.create_event(event);
            let mut run = run;
            run.start_sent = Some(now);
            self.state = State::StartInline(Box::new(run));
            return Action::Effects(vec![call]);
        }
    }

    /// Takes the creation of the step `run` attempts, read for the input the
    /// World left out of the log's page.
    pub(super) fn inline_input_read(
        &mut self,
        now: Timestamp,
        mut run: InlineRun,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let event = match result {
            Some(Ok(WorldResult::Event(result))) => result.into_appended(),
            Some(Err(error)) => return crate::delivery::retry_call("events.get", &error),
            _ => return retry("events.get returned no event"),
        };
        let input = match &event.kind {
            EventKind::StepCreated(data) => Some(&data.input),
            EventKind::StepStarted(data) => data.input.as_ref(),
            _ => None,
        };
        let Some(input) = input.filter(|input| !input.is_empty()) else {
            return retry(format!(
                "event {} is not a step's creation",
                event.event_id.0
            ));
        };
        match self.open_input(&run.id.0, input) {
            Ok(input) => (run.input, run.unopened) = opened(input),
            Err(message) => return retry(message),
        }
        run.unread = None;
        self.inline_queue.push_front(run);
        self.next_inline(now)
    }

    /// Takes the result of an inline attempt's `step_started`.
    pub(super) fn inline_started(
        &mut self,
        now: Timestamp,
        run: InlineRun,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        if let Some(Err(error)) = &result
            && self.start_deferred(&run.id.0, error)
        {
            return self.next_inline(now);
        }
        match self.written(result) {
            Ok(()) => {
                let mut run = run;
                if let Err(outcome) = self.read_inline_input(&mut run) {
                    return self.write_outcome(now, run, outcome);
                }
                run.start_answered = Some(now);
                self.starting.push(run);
                self.next_inline(now)
            }
            Err(action) => action,
        }
    }

    /// Arms the timers the delivery owns, as it would were it ending, then
    /// waits on its inline attempts: the timers cover the run's waits should
    /// the delivery stop while the attempts run.
    pub(super) fn await_inline(&mut self, now: Timestamp) -> Action {
        let timers = self.arm_timers(now);
        if timers.is_empty() {
            return self.wait_inline(now);
        }
        self.state = State::ArmBeforeAwait;
        Action::Effects(timers)
    }

    /// Has the host start the attempts whose start is written and wait for
    /// one of its running attempts to return, the next wait of the run to
    /// fall due, or another writer's event, as the SDK's
    /// `awaitInlineProgress` waits. Their time is not replay work. When a
    /// write reported another writer's event the workflow hasn't seen, or
    /// the log lacks a write, the wait ends now, so the attempts start and
    /// the delivery reads or replays the log without waiting for them.
    pub(super) fn wait_inline(&mut self, now: Timestamp) -> Action {
        self.pause_budget(now);
        if !self.outcomes.is_empty() && !self.channel_busy() {
            self.resume_budget(now);
            return self.write_next_outcome(now);
        }
        if self.read_is_out() {
            self.resume_budget(now);
            return self.read_on();
        }
        let mut starting = std::mem::take(&mut self.starting);
        for run in &mut starting {
            run.code_started = Some(now);
            run.ahead = self.boundary.clone();
            self.entered.insert(run.id.0.clone());
        }
        let start: Vec<StepInvocation> = starting.iter().map(|run| self.invocation(run)).collect();
        self.hold_resume(starting.iter().map(|run| run.id.clone()).collect());
        self.inline_started += starting.len() as u32;
        self.running.extend(starting);
        let until = if self.unseen_events || self.reload_log {
            Some(now)
        } else {
            self.next_due(now)
        };
        self.state = State::AwaitingInline { until };
        Action::AwaitSteps { start, until }
    }

    /// Goes on after the host woke the orchestrator while inline attempts
    /// run: reads the log again when it grew or lacks a write the World
    /// held, replays once a wait is due or a write reported an event the
    /// workflow hasn't seen, and otherwise waits on.
    pub(super) fn woke_inline(
        &mut self,
        now: Timestamp,
        until: Option<Timestamp>,
        log_grew: bool,
    ) -> Action {
        if self.draining.is_some() {
            return self.drain_wait();
        }
        self.resume_budget(now);
        self.reload_log |= log_grew;
        if (self.unseen_events || self.reload_log || until.is_some_and(|until| now.0 >= until.0))
            && let Some(action) = self.settle_fan_out()
        {
            return action;
        }
        if self.reload_log {
            return self.read_after();
        }
        if self.unseen_events || until.is_some_and(|until| now.0 >= until.0) {
            return self.begin_pass(now);
        }
        self.wait_inline(now)
    }

    /// Waits for the delivery's running inline attempts to return before it
    /// ends, or starts over in place, writing each outcome without replaying, as the
    /// SDK's `drainInline` lets every running body write its own.
    pub(crate) fn drain_inline(&mut self, then: Then) -> Action {
        debug_assert!(!self.running.is_empty());
        self.read_beside = None;
        self.draining = Some(then);
        self.drain_wait()
    }

    fn drain_wait(&mut self) -> Action {
        self.state = State::AwaitingInline { until: None };
        Action::AwaitSteps {
            start: Vec::new(),
            until: None,
        }
    }

    /// Notes that the inline attempt of `step_id` returned. The workflow
    /// takes no outcome while the host runs it, so one that returns then is
    /// decided once the workflow yields. One that returns while a write the
    /// delivery awaits is on the wire is decided behind it, as in the SDK:
    /// the workflow takes that write's event first, and a mark made now
    /// could not name it.
    pub(crate) fn attempt_returned(&mut self, now: Timestamp, step_id: &StepId) {
        if matches!(self.state, State::Replaying | State::AwaitingInline { .. })
            || self.awaits_event_write()
        {
            return;
        }
        let Some(index) = self.running.iter().position(|run| run.id == *step_id) else {
            return;
        };
        let mark = self.consumed_through_of(&step_id.0);
        self.running[index].decided = Some((now, mark));
    }

    /// Reports whether the delivery waits for a write of events to be
    /// answered.
    fn awaits_event_write(&self) -> bool {
        matches!(
            self.state,
            State::SendConfirmed
                | State::StartRun
                | State::ResilientStart
                | State::FirstStart
                | State::Hop
                | State::CompleteWaits { .. }
                | State::RearmClaim { .. }
                | State::ClaimRates(_)
                | State::RetryClaims(_)
                | State::WriteCalls(_)
                | State::ReleaseRefused { .. }
                | State::RateRetry { .. }
                | State::WriteHooks(_)
                | State::WriteAborts(_)
                | State::Declare { .. }
                | State::StartInline(_)
                | State::InlineOutcome { .. }
                | State::RecordUnawaited { .. }
        )
    }

    /// Forgets when the attempts that returned were decided: the workflow
    /// takes events their marks leave out before it takes them.
    pub(super) fn undecide(&mut self) {
        let returned = self.outcomes.iter_mut().map(|(run, _)| run);
        for run in self.running.iter_mut().chain(returned) {
            run.decided = None;
        }
    }

    /// Takes the inline attempts that returned and writes their outcomes.
    pub(crate) fn on_steps(&mut self, now: Timestamp, completed: Vec<StepCompletion>) -> Action {
        debug_assert!(matches!(self.state, State::AwaitingInline { .. }));
        self.state = State::ReadRun;
        if self.draining.is_none() {
            self.resume_budget(now);
        }
        for completion in completed {
            let index = self
                .running
                .iter()
                .position(|run| run.id == completion.step_id)
                .expect("the delivery takes completions of running steps only");
            let mut run = self.running.remove(index);
            run.wrote_to_run = completion.wrote_to_run;
            if self.writes_stopped {
                continue;
            }
            // A body whose start the World did not commit ran outside the
            // log: its outcome is dropped, as the SDK discards the outcome of
            // a body whose optimistic start did not commit, and the next
            // delivery decides from the log.
            if self.unconfirmed.contains(&run.id.0) {
                // As the SDK's `BatchStartReports`, a start the World's
                // answer holds goes unreported.
                let answered = self
                    .step_events(&run.id.0)
                    .any(|event| matches!(event.kind, EventKind::StepStarted(_)));
                if !answered {
                    let error = self.start_refusals.get(&run.id.0);
                    let record = start_not_confirmed(
                        error.is_none_or(|error| self.refused_start(error)),
                        &self.message.run_id.0,
                        &run.id.0,
                        &run.name,
                        run.attempt,
                        error.map(|error| &*error.message),
                    );
                    self.log(record);
                }
                // A delivery that continues in place from a fresh load runs
                // the step again, as the SDK's restarted pass, which starts
                // over the steps it ran.
                if self.reload_log {
                    self.unconfirmed.remove(&run.id.0);
                    self.ran_inline.remove(&run.id.0);
                }
                continue;
            }
            if let StepOutcome::NotRun { after } = completion.outcome {
                self.throttled = self.throttled.max(Some(after));
                continue;
            }
            self.outcomes.push_back((run, completion.outcome));
        }
        self.write_next_outcome(now)
    }

    /// Takes the starts of the attempts running ahead of them that the
    /// batch just written committed.
    pub(super) fn confirm_starts(&mut self) {
        if self.unconfirmed.is_empty() {
            return;
        }
        let started: Vec<String> = self
            .unconfirmed
            .iter()
            .filter(|id| {
                self.step_events(id)
                    .any(|event| matches!(event.kind, EventKind::StepStarted(_)))
            })
            .cloned()
            .collect();
        for id in started {
            self.unconfirmed.remove(&id);
        }
    }

    /// Writes the next outcome of an attempt that returned, or replays once
    /// every outcome is written or, written ahead, in the log. A drain
    /// instead waits for the next attempt, and ends once none runs.
    pub(super) fn write_next_outcome(&mut self, now: Timestamp) -> Action {
        if self.creations_lost() {
            self.outcomes.clear();
            if self.draining.is_none() {
                return match self.settle_fan_out() {
                    Some(action) => action,
                    None => self.next_inline(now),
                };
            }
        }
        if self.draining.is_none() {
            let mut took = false;
            while let Some((run, outcome)) = self.outcomes.pop_front() {
                if !self.runs_ahead(now, &run, &outcome) {
                    self.outcomes.push_front((run, outcome));
                    break;
                }
                if !self.within_run_ahead_depth([run.id.0.as_str()]) {
                    if self.channel_busy() {
                        let mut run = run;
                        if !std::mem::replace(&mut run.capped, true) {
                            self.count_depth_cap();
                        }
                        self.outcomes.push_front((run, outcome));
                        // The workflow takes what it has, or the delivery
                        // waits for a write to be answered.
                        return if took {
                            self.begin_pass(now)
                        } else {
                            self.wait_inline(now)
                        };
                    }
                    self.outcomes.push_front((run, outcome));
                    break;
                }
                self.write_outcome_ahead(now, run, outcome);
                took = true;
            }
            if took && self.outcomes.is_empty() && self.returned_waiting == 0 {
                return if self.reload_log {
                    self.after_drain(now)
                } else {
                    self.begin_pass(now)
                };
            }
        }
        while let Some((run, outcome)) = self.outcomes.pop_front() {
            if !self.start_committed(&run.id.0) {
                if self.channel_busy() {
                    self.outcomes.push_front((run, outcome));
                    return self.drain_channel(State::DrainOutcomes);
                }
                // A body whose creation was dropped ran outside the log.
                continue;
            }
            let decided = run.decided.map_or(now, |(at, _)| at);
            return self.write_outcome(decided, run, outcome);
        }
        // As the SDK writes each attempt's outcome as it returns, behind the
        // writes before it, the outcomes of attempts that returned during
        // this write go next, before the replay.
        if self.draining.is_none() && self.returned_waiting > 0 {
            return self.wait_inline(now);
        }
        if self.draining.is_some() {
            if self.running.is_empty() {
                return match self.draining.take().expect("a drain ends somehow") {
                    Then::End(outcome) => Action::Done(outcome),
                    Then::Restart => self.restart_in_place(now),
                };
            }
            return self.drain_wait();
        }
        if let Some(action) = self.settle_fan_out() {
            return action;
        }
        if self.throttled.is_some() || self.run_gone {
            if self.running.is_empty() {
                if let Some(action) = self.deferred() {
                    return action;
                }
            } else if !self.unseen_events && !self.reload_log {
                return self.wait_inline(now);
            }
        }
        // An answer that didn't name every event before its own has the log
        // read again.
        if self.reload_log {
            return self.read_after();
        }
        self.begin_pass(now)
    }

    /// Writes the outcome of an inline attempt the SDK ran.
    fn write_outcome(&mut self, now: Timestamp, run: InlineRun, outcome: StepOutcome) -> Action {
        let max_retries = self.max_retries(&run.name);
        let returned = outcome.clone();
        // A retry is carried by a message sent now.
        match attempt_result(&run.name, run.attempt, max_retries, now, Some(now), outcome) {
            AttemptResult::NotRun(_) => unreachable!("an attempt that ran nothing has no outcome"),
            AttemptResult::Completed(output) => {
                let output = self.write_inline_output(&run, output);
                let result = self.wrap(devalue_text(&output));
                let kind = EventKind::StepCompleted(StepResultData {
                    step_name: run.name.clone(),
                    workflow_name: self.run().workflow_name.clone(),
                    result: Some(result),
                    telemetry: step_telemetry(&run),
                    ..Default::default()
                });
                self.write_inline_outcome(&run, kind, false, None)
            }
            AttemptResult::Failed { error, outlived } => {
                self.log_outlived(&run, outlived);
                self.write_inline_failure(&run, devalue_text(&error).to_vec(), true)
            }
            AttemptResult::Retrying { .. } if self.channel_busy() => {
                // The step's next message names its creation, so the
                // creation commits first.
                self.outcomes.push_front((run, returned));
                self.drain_channel(State::DrainOutcomes)
            }
            AttemptResult::Retrying { error, retry_at } => {
                let error = self.wrap(devalue_text(&error));
                let kind = EventKind::StepRetrying(StepResultData {
                    step_name: run.name.clone(),
                    attempt: run.attempt,
                    error: Some(error),
                    retry_after: Some(retry_at),
                    creator_message_id: self.message_id(),
                    ..Default::default()
                });
                let run_info = self.run();
                let created = self.log.events.step(&run.id.0);
                let handoff = self.queue_input(
                    &run_info.workflow_name,
                    WorkflowInvokePayload {
                        run_id: run_info.run_id.clone(),
                        run_spec_version: crate::protocol::SPEC_VERSION,
                        step_id: Some(run.id.clone()),
                        step_name: run.name.clone(),
                        step_attempt: Some(run.attempt + 1),
                        step_created_event_id: created
                            .as_ref()
                            .map(|step| step.created_event_id.clone()),
                        step_input: created.and_then(|step| carried_input(run_info, step.input)),
                        run_context: Some(run_context(run_info)),
                        ..Default::default()
                    },
                    QueueOptions {
                        deployment_id: run_info.deployment_id.clone(),
                        idempotency_key: step_message_key(&run.id.0, &run.name),
                        delay_seconds: delay_seconds(now, retry_at),
                        retention_seconds: Some(step_retention(max_retries)),
                        spec_version: Some(crate::protocol::SPEC_VERSION),
                    },
                );
                self.write_inline_outcome(&run, kind, false, Some(handoff))
            }
        }
    }

    /// Takes the result of an inline attempt's outcome, queues the step's
    /// retry when it failed with one, and replays.
    pub(super) fn inline_written(
        &mut self,
        now: Timestamp,
        completed: Option<StepId>,
        handoff: Option<QueueInput>,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        if let (Some(step), Some(Err(error))) = (&completed, &result)
            && error.sentinel == RUN_EXPIRED
        {
            self.log(run_gone(&self.message.run_id.0, &step.0, error));
        }
        if self.draining.is_some() {
            // The run has ended: nothing runs the step's retry, and the
            // delivery's end stands whatever the World answered.
            if let Some(Ok(WorldResult::Event(result))) = result {
                self.merge(*result);
            }
            return self.write_next_outcome(now);
        }
        if let Err(action) = self.written(result) {
            return action;
        }
        match handoff {
            Some(message) => {
                self.state = State::HandOff;
                Action::Effects(vec![crate::protocol::world::WorldCall::Queue(Box::new(
                    message,
                ))])
            }
            None => self.write_next_outcome(now),
        }
    }

    /// Reads an inline attempt's input with the state context, as the
    /// Workflow SDK reads an inline step's input with the replay's: the SDK
    /// gets it without records, and the step's output is written against
    /// what the context then knew. Returns the error the attempt fails with
    /// when the context lacks what the input refers to. A host that keeps
    /// the state reads the input itself.
    pub(super) fn read_inline_input(&mut self, run: &mut InlineRun) -> Result<(), StepOutcome> {
        if let Some(error) = run.unopened.take() {
            return Err(thrown(error));
        }
        if self.host_keeps_state() {
            return Ok(());
        }
        let Some(text) = run.input.devalue() else {
            return Ok(());
        };
        match self.state().borrow_mut().read_step_input(text) {
            Ok((plain, step_state)) => {
                if let Some(plain) = plain {
                    run.input = EncodedValue::from_devalue(plain.as_bytes());
                }
                run.step_state = Some(step_state);
                Ok(())
            }
            Err(error) => Err(unreadable_state(&error)),
        }
    }

    /// Writes an inline attempt's output with the state context, in the
    /// step's own layer.
    pub(super) fn write_inline_output(
        &mut self,
        run: &InlineRun,
        output: EncodedValue,
    ) -> EncodedValue {
        if self.host_keeps_state() {
            return output;
        }
        let Some(text) = output.devalue() else {
            return output;
        };
        // An attempt whose input was read without a context writes no
        // records, and loses the SDK's frozen marks all the same.
        let fresh = StepState::default();
        let step_state = run.step_state.as_ref().unwrap_or(&fresh);
        let state = self
            .pass
            .as_ref()
            .map_or(&self.loose_state, |pass| &pass.state);
        let entropy = &mut self.entropy;
        let written = state
            .borrow_mut()
            .write_step_output(step_state, text, &mut || entropy.uuid());
        match written {
            Ok(Some(text)) => EncodedValue::from_devalue(text.as_bytes()),
            _ => output,
        }
    }

    /// Hands the time to resume of the hook resume this delivery is to the
    /// batch of attempts of `ids`, as the SDK's step executor shares one
    /// tracking with every step of an inline batch: the batch takes the
    /// resume, so it reports once, or not at all when none of its attempts
    /// can.
    pub(super) fn hold_resume(&mut self, ids: Vec<StepId>) {
        if ids.is_empty() {
            return;
        }
        let Some(tracking) = self.take_resume() else {
            return;
        };
        self.batch_resume = Some((tracking, ids));
    }

    /// The `workflow.resume.*` attributes of the running inline attempt of
    /// `step_id`, whose code started at `code_started`: the first attempt
    /// of the batch holding the resume to report it takes it, as the SDK's
    /// `reported` latch picks the batch's one reporter.
    pub(crate) fn inline_resume_attributes(
        &mut self,
        step_id: &StepId,
        code_started: Timestamp,
    ) -> BTreeMap<String, JsonValue> {
        let Some((tracking, ids)) = &mut self.batch_resume else {
            return BTreeMap::new();
        };
        let Some(index) = ids.iter().position(|id| id == step_id) else {
            return BTreeMap::new();
        };
        ids.remove(index);
        let attributes = self
            .running
            .iter()
            .find(|run| &run.id == step_id)
            .and_then(|run| {
                tracking.attributes(&crate::resume::Claim {
                    attempt: run.attempt,
                    started: run.start_sent,
                    completed: run.start_answered.filter(|at| *at <= code_started),
                    code_started,
                })
            });
        if attributes.is_some() || ids.is_empty() {
            self.batch_resume = None;
        }
        attributes.unwrap_or_default()
    }

    /// Takes the hook resume this delivery is, with how the delivery has
    /// the run in hand: `run_started` when it wrote the run's start, else
    /// `event_load`.
    pub(super) fn take_resume(&mut self) -> Option<crate::resume::Tracking> {
        let mut tracking = self.resume.take()?;
        tracking.set_setup_source(if self.run_started_at.is_some() {
            "run_started"
        } else {
            "event_load"
        });
        Some(tracking)
    }

    /// Returns the invocation of an inline attempt for the SDK.
    pub(super) fn invocation(&self, run: &InlineRun) -> StepInvocation {
        let started_at = self
            .step_events(&run.id.0)
            .find(|event| matches!(event.kind, EventKind::StepStarted(_)))
            .map_or(self.start.now, |event| event.created_at);
        StepInvocation {
            run: self.run_info(),
            step_id: run.id.clone(),
            step_name: run.name.clone(),
            input: run.input.clone(),
            attempt: run.attempt,
            max_attempts: self.max_retries(&run.name) + 1,
            started_at,
            inline: true,
            latency: Some(Box::new(step_telemetry(run)))
                .filter(|telemetry| **telemetry != StepTelemetry::default()),
            awaits_run_start: self.channel.starts_run(),
            state_records: self.host_keeps_state(),
        }
    }

    fn write_inline_failure(
        &mut self,
        run: &InlineRun,
        error: Vec<u8>,
        after_step_body: bool,
    ) -> Action {
        let error = self.wrap(&error);
        let kind = EventKind::StepFailed(StepResultData {
            step_name: run.name.clone(),
            workflow_name: self.run().workflow_name.clone(),
            attempt: run.attempt,
            error: Some(error),
            telemetry: step_telemetry(run),
            ..Default::default()
        });
        self.write_inline_outcome(run, kind, after_step_body, None)
    }

    /// Logs that an attempt failed its step because its retry, due at
    /// `outlived`, would come after its message expired.
    pub(super) fn log_outlived(&mut self, run: &InlineRun, outlived: Option<Timestamp>) {
        if let Some(retry_at) = outlived {
            let run_id = &self.message.run_id.0;
            self.log(retry_outlives(run_id, &run.name, run.attempt, retry_at));
        }
    }

    fn write_inline_outcome(
        &mut self,
        run: &InlineRun,
        kind: EventKind,
        after_step_body: bool,
        handoff: Option<QueueInput>,
    ) -> Action {
        let completed = matches!(kind, EventKind::StepCompleted(_)).then(|| run.id.clone());
        let event = self.new_event(kind, run.id.0.clone());
        let mut call = self.event_call(event);
        if let WorldCall::EventsCreate(input) = &mut call {
            input.options.after_step_body = after_step_body;
        }
        self.state = State::InlineOutcome {
            completed,
            handoff: handoff.map(Box::new),
        };
        Action::Effects(vec![call])
    }

    /// The event that created the step `id`: its `step_created`, or the
    /// first `step_started` of a step created inline.
    fn creation_event<'a>(&'a self, id: &'a str) -> Option<&'a Event> {
        self.step_events(id).find(|event| match &event.kind {
            EventKind::StepCreated(_) => true,
            EventKind::StepStarted(data) => data.creates_step(),
            _ => false,
        })
    }

    /// Returns the input a step's creation records, opened, or the
    /// `RuntimeDecryptionError` of an input that failed to decrypt. `None`
    /// when the World left it out of the log's page.
    fn creation_input(
        &self,
        id: &str,
    ) -> Result<Option<Result<EncodedValue, ErrorRecord>>, String> {
        let Some(event) = self.creation_event(id) else {
            return Err(format!("step {id} has no creation event"));
        };
        let input = match &event.kind {
            EventKind::StepCreated(data) => Some(&data.input),
            EventKind::StepStarted(data) => data.input.as_ref(),
            _ => None,
        };
        match input.filter(|input| !input.is_empty()) {
            Some(input) => self.open_input(id, input).map(Some),
            None => Ok(None),
        }
    }

    /// Opens the input of the step `id`.
    fn open_input(
        &self,
        id: &str,
        input: &Payload,
    ) -> Result<Result<EncodedValue, ErrorRecord>, String> {
        match envelope::open_value(&input.0, self.keys.as_ref()) {
            Ok(text) => Ok(Ok(EncodedValue::from(text))),
            Err(error) if error.is_decryption() => Ok(Err(error.decryption_error())),
            Err(error) => Err(format!("step {id}'s input: {error}")),
        }
    }

    /// Whether the deployment registers a step named `name`.
    pub(super) fn registers_step(&self, name: &str) -> bool {
        let steps = &self.start.host.registry.steps;
        steps.iter().any(|step| step.name == name)
    }

    pub(super) fn max_retries(&self, name: &str) -> u32 {
        self.start
            .host
            .registry
            .steps
            .iter()
            .find(|step| step.name == name)
            .and_then(|step| step.max_retries)
            .unwrap_or(DEFAULT_MAX_RETRIES)
    }

    fn step_events<'a>(&'a self, id: &'a str) -> impl Iterator<Item = &'a Event> + 'a {
        self.log.events.about(id).map(|(_, event)| event)
    }
}

/// Returns the latency telemetry the outcome of an attempt records: what the
/// first step of its batch measures, once its code started.
pub(super) fn step_telemetry(run: &InlineRun) -> StepTelemetry {
    let (Some(tracking), Some(code_started)) = (&run.tracking, run.code_started) else {
        return StepTelemetry::default();
    };
    let attempt = latency::Attempt {
        attempt: run.attempt,
        code_started,
        start_sent: run.start_sent,
        preclaimed: run.preclaimed,
        optimistic: run.optimistic,
    };
    latency::telemetry(tracking, &attempt).unwrap_or_default()
}

impl<'a> LogStep<'a> {
    /// Reads a step from the events of its correlation ID, as the Workflow
    /// SDK's log analysis does.
    pub(super) fn read(events: impl Iterator<Item = &'a Event>) -> Option<Self> {
        let mut step: Option<Self> = None;
        for event in events {
            let step = match &mut step {
                Some(step) => step,
                None => {
                    let (name, inline, created_at, input) = match &event.kind {
                        EventKind::StepCreated(data) => (
                            data.step_name.as_str(),
                            data.inline,
                            Some(event.created_at),
                            Some(&data.input),
                        ),
                        EventKind::StepStarted(data) if data.creates_step() => {
                            (data.step_name.as_str(), true, None, data.input.as_ref())
                        }
                        _ => continue,
                    };
                    step.insert(LogStep {
                        id: &event.correlation_id,
                        name,
                        inline,
                        created_at,
                        created_event_id: &event.event_id,
                        input,
                        creation_time: event.created_at,
                        starts: 0,
                        last_started_at: None,
                        retried: false,
                        retrying: None,
                    })
                }
            };
            match &event.kind {
                EventKind::StepStarted(_) => {
                    step.starts += 1;
                    step.last_started_at = Some(event.created_at);
                    step.retrying = None;
                }
                EventKind::StepRetrying(data) => {
                    step.retried = true;
                    step.retrying = Some((event.created_at, data.creator_message_id.as_str()));
                }
                EventKind::StepCompleted(_) | EventKind::StepFailed(_) => break,
                _ => {}
            }
        }
        step
    }
}

/// Reports whether an orchestrator runs a step's next attempt inline: an inline
/// step, with no result, whose attempts never retried.
pub(super) fn runnable(step: &LogStep<'_>) -> bool {
    step.inline && !step.retried
}

/// An attempt's input, or a stand-in for one that failed to decrypt with the
/// error the attempt throws.
fn opened(input: Result<EncodedValue, ErrorRecord>) -> (EncodedValue, Option<ErrorRecord>) {
    match input {
        Ok(input) => (input, None),
        Err(error) => (EncodedValue::from_devalue(b"[-1]"), Some(error)),
    }
}
