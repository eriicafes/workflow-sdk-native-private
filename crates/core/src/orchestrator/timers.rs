//! Waits: completing the ones that are due and arming their timers.
//!
//! A wait's timer is an orchestrator message due when the wait is. A wait
//! further away than the World's `maxQueueDelay` is reached in hops anchored on
//! its deadline: the last hop is due when the wait is, and each earlier one a
//! maximum delay before the next. Every sender of one hop computes the same
//! deadline, and so the same key, `wait:<id>:<resumeAtMs>:<hopAtMs>`, so the
//! timers they send are one message. A re-arm after a timer that came before
//! its wait was due appends `:a<attempt>`.
//!
//! The waits an orchestrator message's deliveries create form its chain, and
//! only the chain's owners arm its timers, and only its earliest open wait's:
//! the message's own deliveries, an orchestrator that completes one of the
//! chain's waits, which first arms the chain's next, and a redelivery of the
//! chain's timer.

use crate::hash::HashSet;

use super::events::Events;
use super::{
    ENTITY_CONFLICT, OrchestratorDelivery, Pass, QUEUE_DELAY_UNSUPPORTED, State, USER_ERROR,
    fatal_validation, locks, retry_queue,
};
use crate::delivery::{Action, delay_seconds, retry, retry_call};
use crate::protocol::client::ResolveData;
use crate::protocol::event::{EventKind, EventType, WaitCompletedData};
use crate::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WaitContinuation, WorkflowInvokePayload,
};
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::worker::{DeliveryOutcome, LogLevel, LogRecord};
use crate::protocol::world::{
    RunsGetInput, WAIT_CONTINUATION_MAX_DELAY_MS, WorldCall, WorldError, WorldResult,
};

/// The outcome of a delivery that hands its run to the next delivery of
/// its message at once.
pub(super) const HANDOFF: DeliveryOutcome = DeliveryOutcome::Redeliver { after: Millis(0) };

/// How close to due an open wait is, at least, when a delivery that may hold
/// a coalesced timer arms it, whatever chain it is in, as the SDK's
/// `NEAR_DUE_WAIT_WINDOW_SECONDS`.
const NEAR_DUE_WINDOW: i64 = 5_000;
/// The SDK's `NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS`, which widens the near-due
/// window when it is set above it.
const NEAR_ELAPSED_WAIT_THRESHOLD: Millis = Millis(2_000);
/// How far ahead a rate limit slot may be, by default, to wait for it in the
/// delivery, as the SDK's `WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS`.
pub const DEFAULT_RATE_WAIT: Millis = Millis(5_000);
/// How long past a rate limit call's slot an in-delivery wait ends, so a
/// World whose clock is a few milliseconds behind doesn't refuse the claim.
const RATE_SLOT_MARGIN: i64 = 15;
/// The waits before each new claim of a rate limit slot the World refused as
/// too early, after which the call's timer takes over.
const RATE_TOO_EARLY_RETRY: [i64; 4] = [10, 20, 40, 80];

/// What an open wait waits for.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WaitKind {
    /// A sleep, completed with `wait_completed`.
    Wait,
    /// A rate limit call whose slot is later, claimed with `rate_acquired`.
    Rate,
    /// A lock call that waits for a slot, claimed with `lock_acquired`.
    Lock,
}

/// The `resumeAt` of a waiting lock call the World gave no retry time:
/// never due by the clock, and never timed.
pub(super) const UNTIMED: Timestamp = Timestamp(i64::MAX);

/// A wait the log records, or a restored workflow holds, that has not
/// completed.
#[derive(Clone)]
pub(super) struct OpenWait {
    pub(super) id: String,
    pub(super) resume_at: Timestamp,
    /// What waits: a sleep, or a rate limit or lock call.
    pub(super) kind: WaitKind,
    /// The slot of the event that opened it, which a claim names.
    pub(super) slot: Option<u64>,
    /// The message whose delivery created it: its chain.
    pub(super) creator: String,
}

impl OrchestratorDelivery {
    /// Starts a pass over the log: fails a run of an unregistered workflow,
    /// completes the waits that are due, and replays.
    pub(super) fn begin_pass(&mut self, now: Timestamp) -> Action {
        if self.read_is_out() {
            return self.read_on();
        }
        self.passes += 1;
        self.wrote_attributes = false;
        self.read_before_park = false;
        self.retry_missed_creations();
        // The engine is chosen before the workflow is looked up, as the
        // SDK dispatches on it before its engine finds the workflow.
        if let Err(message) = self.engine() {
            return self.fail_setup(message);
        }
        if !self.registered {
            return self.fail_unregistered();
        }
        // The SDK's QuickJS orchestrator checks them once the workflow blocks
        // again.
        if !self.sandboxed()
            && let Some(action) = self.stops_loop(now)
        {
            return action;
        }
        if !self.channel_busy() {
            self.drains_writes(now);
        }
        let due = self.due_waits(now);
        if due.is_empty() {
            return self.replay(now);
        }
        // Each completing wait's chain gets its next timer before the
        // completion lands, so the chain stays armed if the delivery stops.
        let completing: HashSet<&str> = due.iter().map(|wait| wait.id.as_str()).collect();
        let open = self.open_waits();
        let mut timers = Vec::new();
        for wait in &due {
            if wait.creator.is_empty() || !self.completed_chains.insert(wait.creator.clone()) {
                continue;
            }
            let next = earliest(open.iter().filter(|other| {
                other.creator == wait.creator && !completing.contains(other.id.as_str())
            }));
            if let Some(next) = next.cloned() {
                timers.extend(self.arm(&next, 0, false, now));
            }
        }
        if timers.is_empty() {
            return self.complete_waits(now, due);
        }
        self.state = State::ArmChains { due };
        Action::Effects(timers)
    }

    /// Ends the delivery's loop when its replay budget is spent, or past the
    /// end of the inline window with no inline step in flight, where the next
    /// delivery continues from the log, as the SDK hands off. On `node` this
    /// is checked before each replay, and for a workflow on QuickJS each time
    /// it blocks, before what it asks for is written, and once that is.
    pub(super) fn stops_loop(&mut self, now: Timestamp) -> Option<Action> {
        let late = now.0 >= self.inline_deadline() && self.running.is_empty();
        if !late && !self.out_of_budget(now) {
            return None;
        }
        self.log_sandbox_suspended();
        if let Some(action) = self.replay_timed_out(now) {
            return Some(action);
        }
        let elapsed = now.0.saturating_sub(self.invocation_started_at().0);
        let run = ("workflowRunId", self.message.run_id.0.clone().into());
        // The SDK's QuickJS orchestrator continues the run in the next
        // delivery (`continueInNextDelivery`) and logs what it ran.
        let (fields, exit) = if self.sandboxed() {
            let started = ("inlineStepsExecuted", self.inline_started.into());
            (vec![run, started], "quickjs-continue")
        } else {
            let passes = ("loopIteration", self.passes.into());
            (vec![run, passes, ("elapsedMs", elapsed.into())], "deadline")
        };
        self.info(
            "Invocation deadline reached, handing the run to the next delivery",
            fields,
        );
        self.exit = Some(exit.into());
        Some(self.hand_off(now))
    }

    /// Appends the `wait_completed` of each of `due` in turn, or claims the
    /// slot of a waiting call, then replays.
    pub(super) fn complete_waits(&mut self, now: Timestamp, mut due: Vec<OpenWait>) -> Action {
        if due.is_empty() {
            return self.replay(now);
        }
        let beside = due
            .iter()
            .take_while(|wait| wait.kind == WaitKind::Rate && wait.slot.is_some())
            .take(super::MAX_BATCH_EVENTS)
            .count();
        if (beside > 1 || beside == 1 && self.joins_outcome()) && self.batches_rates() {
            let rest = due.split_off(beside);
            return self.claim_rates(due, rest);
        }
        let wait = due.remove(0);
        self.wake_up.remove(&wait.id);
        self.rate_retries = 0;
        let call = match (wait.kind, wait.slot) {
            (WaitKind::Wait, _) => {
                let kind = EventKind::WaitCompleted(Some(WaitCompletedData {
                    resume_at: Some(wait.resume_at),
                }));
                let event = self.new_event(kind, wait.id.clone());
                self.create_event(event)
            }
            (WaitKind::Rate, Some(slot)) => self.claim_rate(&wait.id, slot),
            (WaitKind::Lock, Some(slot)) => self.claim_lock(&wait.id, slot),
            // A call whose event has no slot ID cannot be claimed.
            (_, None) => return self.complete_waits(now, due),
        };
        self.state = State::CompleteWaits {
            current: Box::new(wait),
            rest: due,
        };
        Action::Effects(vec![call])
    }

    /// Takes the result of a wait's completion or a call's claim, then goes
    /// on with `rest`. A claim the World finds too early arms the call's
    /// timer for when it asks again; one another delivery made reads the log
    /// again.
    pub(super) fn wait_completed(
        &mut self,
        now: Timestamp,
        wait: OpenWait,
        rest: Vec<OpenWait>,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let error = match result {
            Some(Err(error)) if wait.kind != WaitKind::Wait => error,
            result => {
                return match self.written(result) {
                    // The answer left out an event that landed before the
                    // write: the workflow takes the write once the whole log
                    // is read again, as the SDK's `consumeOwnResolvingWrite`.
                    Ok(()) if self.reload_log => {
                        self.reload_log = false;
                        self.read_log()
                    }
                    Ok(()) => self.complete_waits(now, rest),
                    Err(action) => action,
                };
            }
        };
        if error.sentinel == ENTITY_CONFLICT {
            return self.read_run();
        }
        if !locks::too_early(&error) {
            if wait.kind == WaitKind::Lock && locks::lock_refusal(&error) {
                let message = format!(
                    "experimental_lock() claim was refused by the World: {}",
                    error.message
                );
                return self.fail_run(locks::fatal(message, &error), USER_ERROR);
            }
            return self.refused("events.create", &error);
        }
        // A World whose clock is a little behind this one: the claim is
        // made again in a moment rather than a whole-second timer later.
        if wait.kind == WaitKind::Rate
            && let Some(backoff) = self.claims_again(self.rate_retries, now)
        {
            self.rate_retries += 1;
            self.state = State::RateRetry {
                wait: Box::new(wait),
                rest,
            };
            return Action::Wait(Timestamp(now.0 + backoff));
        }
        let timer_at = match wait.kind {
            WaitKind::Lock => {
                let anchor = (wait.resume_at != UNTIMED).then_some(wait.resume_at);
                self.lock_claim_refused(&wait.id, anchor, &error, now)
            }
            _ => {
                let timer = self.early_claim_timer(&wait, &error, now);
                self.state = State::RearmClaim { rest };
                return Action::Effects(vec![timer]);
            }
        };
        let Some(timer_at) = timer_at else {
            return self.complete_waits(now, rest);
        };
        self.claim_timer(&wait);
        let timer = self.wait_timer(&wait.id, timer_at, 0, None, now);
        self.state = State::RearmClaim { rest };
        Action::Effects(vec![WorldCall::Queue(Box::new(timer))])
    }

    /// Ends a pass whose workflow blocked: reads the log again when the
    /// World held a write the log lacks, replays again when it wrote
    /// attributes, a write reported another writer's event, or a wait is
    /// due by now, such as one the pass created already due, waits in the
    /// delivery for a rate limit slot due in a moment, and otherwise arms
    /// the timers the delivery owns and acknowledges. A rate limit call due by now is
    /// left to its timer, as the SDK's suspend leaves it: its claim was refused as too early.
    pub(super) fn after_pass(&mut self, now: Timestamp) -> Action {
        if self.settles() {
            return self.drain_channel(State::DrainAfterPass);
        }
        if let Some(action) = self.fan_out_failed() {
            return action;
        }
        if self.reload_log || std::mem::take(&mut self.displaced) {
            return self.after_drain(now);
        }
        let due = self
            .due_waits(now)
            .iter()
            .any(|wait| wait.kind != WaitKind::Rate);
        if self.wrote_attributes || self.unseen_events || due {
            return self.begin_pass(now);
        }
        // The SDK's QuickJS orchestrator hands its VM what the pass wrote and
        // starts its loop over, which checks the budget and the deadline.
        if self.sandboxed()
            && self.holds_unfed()
            && let Some(action) = self.stops_loop(now)
        {
            return action;
        }
        // An event that landed after the workflow decided, a hook's payload or
        // a step's outcome, is replayed now rather than by its own wake.
        if std::mem::take(&mut self.read_before_park) && !self.sandboxed() {
            self.parking = true;
            return self.read_after();
        }
        // A rate limit slot due in a moment is waited for here rather than a
        // whole-second queue delay later. Its timer goes out first, so the
        // run is woken all the same if the delivery stops while it waits.
        if let Some((slot, until)) = self.rate_wait_until(now) {
            let timers = self.arm_timers(now);
            if timers.is_empty() {
                return self.wait_for_slot(now, slot, until);
            }
            self.state = State::ArmBeforeWait { slot, until };
            return Action::Effects(timers);
        }
        // The delivery stays for what the run waits on instead of leaving
        // it to a queued wake.
        if let Some(action) = self.linger(now) {
            return action;
        }
        self.end_pass(now)
    }

    /// Ends the delivery after a pass with nothing left to do: arms the
    /// timers it owns and acknowledges, or hands off a workflow on QuickJS
    /// whose replay budget ran out, as the SDK checks once its loop ended.
    pub(super) fn end_pass(&mut self, now: Timestamp) -> Action {
        self.log_sandbox_suspended();
        if self.sandboxed()
            && let Some(action) = self.replay_timed_out(now)
        {
            return action;
        }
        let timers = self.arm_timers(now);
        if timers.is_empty() {
            self.suspended_cleanly();
            return Action::Done(DeliveryOutcome::Ack);
        }
        self.state = State::ArmTimers;
        Action::Effects(timers)
    }

    /// Hands the run to the next delivery of the same message: arms the
    /// timers of the waits this delivery created that its chain needs, as
    /// the SDK's `armCreatedWaitTimers`, then ends with a handoff, which
    /// doesn't count as an attempt.
    pub(super) fn hand_off(&mut self, now: Timestamp) -> Action {
        self.handoff = true;
        let created: HashSet<String> = self
            .log
            .events
            .iter()
            .filter(|event| self.own.contains(&event.event_id))
            .map(|event| event.correlation_id.clone())
            .collect();
        let own = self.message_id();
        let open: Vec<OpenWait> = self
            .open_waits()
            .into_iter()
            .filter(|wait| wait.creator == own)
            .collect();
        let mut arm: Vec<OpenWait> = Vec::new();
        if let Some(wait) = earliest(open.iter().filter(|wait| wait.kind == WaitKind::Wait)) {
            arm.push(wait.clone());
        }
        arm.extend(
            open.iter()
                .filter(|wait| wait.kind != WaitKind::Wait)
                .cloned(),
        );
        let timers: Vec<WorldCall> = arm
            .iter()
            .filter(|wait| created.contains(&wait.id))
            .filter_map(|wait| self.arm(wait, 0, false, now))
            .collect();
        if timers.is_empty() {
            return Action::Done(HANDOFF);
        }
        self.state = State::HandOffTimers;
        Action::Effects(timers)
    }

    /// Waits in the delivery until `until` for the rate limit slot that is
    /// free by `slot`.
    pub(super) fn wait_for_slot(
        &mut self,
        now: Timestamp,
        slot: Timestamp,
        until: Timestamp,
    ) -> Action {
        self.slot_wait = Some((now, slot));
        let wait = slot.0 - now.0;
        let record = if self.sandboxed() {
            LogRecord::new(LogLevel::Debug, "QUICKJS_VM_DIAG")
                .with("checkpoint", "rate_slot_wait")
                .with("runId", self.message.run_id.0.clone())
        } else {
            LogRecord::new(LogLevel::Debug, "Waiting in process for a rate limit slot")
                .with("workflowRunId", self.message.run_id.0.clone())
        };
        self.log(record.with("waitMs", wait));
        self.live_logs = true;
        self.wait_until(now, until)
    }

    /// Notes that an in-delivery wait for a rate limit slot ended, which the
    /// SDK's node orchestrator logs when it ends before the slot is free.
    fn slot_wait_ended(&mut self, now: Timestamp) {
        let Some((began, slot)) = self.slot_wait.take() else {
            return;
        };
        if now.0 >= slot.0 || self.sandboxed() {
            return;
        }
        let record = LogRecord::new(LogLevel::Debug, "In-process rate limit wait ended early")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("waitedMs", now.0 - began.0);
        self.log(record);
        self.live_logs = true;
    }

    /// Waits in the delivery until `until`. Waiting is not replay work.
    pub(super) fn wait_until(&mut self, now: Timestamp, until: Timestamp) -> Action {
        self.pause_budget(now);
        self.state = State::Waiting { until };
        Action::Wait(until)
    }

    /// Goes on after a wait: claims again a rate limit slot the World found
    /// too early, or, after waiting for a slot, reads the log again when the
    /// host saw it grow, waits on when woken before `until`, and replays.
    pub(crate) fn on_woke(&mut self, now: Timestamp, log_grew: bool) -> Action {
        match std::mem::replace(&mut self.state, State::ReadRun) {
            State::Waiting { until } => {
                self.resume_budget(now);
                if log_grew {
                    self.slot_wait_ended(now);
                    return self.read_after();
                }
                if now.0 < until.0 {
                    return self.wait_until(now, until);
                }
                self.slot_wait_ended(now);
                self.begin_pass(now)
            }
            State::RateRetry { wait, rest } => {
                let slot = wait.slot.expect("a claimed rate limit call has a slot");
                let call = self.claim_rate(&wait.id, slot);
                self.state = State::CompleteWaits {
                    current: wait,
                    rest,
                };
                Action::Effects(vec![call])
            }
            State::RetryClaims(claims) => self.send_claims(*claims),
            State::AwaitingInline { until } => self.woke_inline(now, until, log_grew),
            State::Lingering(linger) => self.lingered(now, linger, log_grew),
            _ => unreachable!("only a waiting orchestrator is woken"),
        }
    }

    /// When an in-delivery wait for a rate limit slot ends: just past the
    /// nearest slot due within [`Limits::rate_wait`] and before the inline
    /// deadline, or sooner when another wait falls due first, which the run
    /// sees before the call goes ahead, as the SDK's `waitForNearRateSlot`
    /// waits. Returned after the time the slot is free. `None` when no slot
    /// is near.
    ///
    /// [`Limits::rate_wait`]: crate::protocol::worker::Limits::rate_wait
    fn rate_wait_until(&self, now: Timestamp) -> Option<(Timestamp, Timestamp)> {
        let window = self.rate_wait_window();
        if window <= 0 {
            return None;
        }
        let latest = (now.0 + window).min(self.inline_cutoff());
        let open = self.open_waits();
        let slot = open
            .iter()
            .filter(|wait| {
                wait.kind == WaitKind::Rate
                    && wait.resume_at.0 > now.0
                    && wait.resume_at.0 + RATE_SLOT_MARGIN <= latest
            })
            .map(|wait| wait.resume_at.0)
            .min()?;
        let slot = slot + RATE_SLOT_MARGIN;
        let mut until = slot;
        for wait in &open {
            let due = match wait.kind {
                WaitKind::Rate => continue,
                WaitKind::Wait => wait.resume_at.0,
                WaitKind::Lock => match self.lock_not_before.get(&wait.id) {
                    Some(Some(at)) => at.0,
                    _ => continue,
                },
            };
            until = until.min(due.max(now.0));
        }
        Some((Timestamp(slot), Timestamp(until)))
    }

    /// When the next of the run's waits falls due, for a delivery that
    /// waits on its inline attempts: `now` when one is due already, as a pass
    /// would complete it. A rate limit call due by now is left to its timer,
    /// as `after_pass` leaves it.
    pub(super) fn next_due(&self, now: Timestamp) -> Option<Timestamp> {
        if self
            .due_waits(now)
            .iter()
            .any(|wait| wait.kind != WaitKind::Rate)
        {
            return Some(now);
        }
        self.open_waits()
            .iter()
            .filter_map(|wait| match wait.kind {
                WaitKind::Wait | WaitKind::Rate => Some(wait.resume_at),
                WaitKind::Lock => self.lock_not_before.get(&wait.id).copied().flatten(),
            })
            .filter(|at| at.0 > now.0)
            .min_by_key(|at| at.0)
    }

    /// How long after now a claim the World found too early `early` times
    /// before is made again in the delivery, if it is.
    pub(super) fn claims_again(&self, early: usize, now: Timestamp) -> Option<i64> {
        let backoff = *RATE_TOO_EARLY_RETRY.get(early)?;
        (self.rate_wait_window() > 0 && now.0 + backoff <= self.inline_cutoff()).then_some(backoff)
    }

    /// The timer that claims the slot of `wait` once the World, which found
    /// it too early, has it due.
    pub(super) fn early_claim_timer(
        &mut self,
        wait: &OpenWait,
        error: &WorldError,
        now: Timestamp,
    ) -> WorldCall {
        let after = error
            .retry_after
            .map_or(1000, |after| after.0 as i64)
            .max(1000);
        let at = Timestamp(wait.resume_at.0.max(now.0 + after));
        self.claim_timer(wait);
        WorldCall::Queue(Box::new(self.wait_timer(&wait.id, at, 0, None, now)))
    }

    /// How far ahead a rate limit slot may be to wait for it in the
    /// delivery; `0` when the orchestrator never does.
    pub(super) fn rate_wait_window(&self) -> i64 {
        self.start.limits.rate_wait.unwrap_or(DEFAULT_RATE_WAIT).0 as i64
    }

    /// The longest hop of a wait's timer: the host's
    /// `waitContinuationMaxDelay`, or the Workflow SDK's 23 hours, capped by
    /// the World's queue limit when it declares one.
    fn max_hop(&self) -> Option<u64> {
        let hop = self
            .start
            .limits
            .wait_continuation_max_delay
            .map_or(WAIT_CONTINUATION_MAX_DELAY_MS, |delay| delay.0);
        match self.start.host.max_queue_delay_ms.map(|delay| delay.0) {
            Some(world) if world > 0 => Some(hop.min(world)),
            _ => Some(hop),
        }
        .filter(|delay| *delay > 0)
    }

    /// How close to due an open wait is when a delivery that may hold a
    /// coalesced timer arms it, whatever its chain: the larger of
    /// [`NEAR_DUE_WINDOW`] and the near-elapsed threshold, as the SDK's
    /// `getNearDueWaitWindowSeconds`.
    fn near_due_window(&self) -> i64 {
        let threshold = self
            .start
            .limits
            .near_elapsed_wait_threshold
            .unwrap_or(NEAR_ELAPSED_WAIT_THRESHOLD);
        NEAR_DUE_WINDOW.max(threshold.0.min(i64::MAX as u64) as i64)
    }

    /// When the delivery stops waiting in process: the end of its inline
    /// window.
    pub(super) fn inline_deadline(&self) -> i64 {
        let window = self
            .start
            .limits
            .max_inline_steps_duration
            .unwrap_or(super::inline::DEFAULT_MAX_INLINE_STEPS_DURATION);
        self.invocation_started_at().0 + window.0 as i64
    }

    /// When the function invocation that runs the delivery began: every
    /// coalesced re-run of a delivery shares it, so a late re-run hands off
    /// on time.
    fn invocation_started_at(&self) -> Timestamp {
        self.start
            .meta
            .invocation_started_at
            .unwrap_or(self.start.now)
    }

    /// When the delivery stops starting steps inline and waiting in process:
    /// `inlineStepDeadlineMargin` before the end of its inline window.
    pub(super) fn inline_cutoff(&self) -> i64 {
        let margin = self
            .start
            .limits
            .inline_step_deadline_margin
            .unwrap_or(super::inline::DEFAULT_INLINE_STEP_DEADLINE_MARGIN);
        self.inline_deadline() - margin.0 as i64
    }

    /// Returns the timer to queue before the delivery records `created`, the
    /// waits it is about to create: its own chain's earliest open wait's,
    /// when that is one of them. A wait already due gets none: the delivery
    /// completes it.
    pub(super) fn arm_before_creation(
        &mut self,
        created: &[(String, Timestamp)],
        now: Timestamp,
    ) -> Vec<WorldCall> {
        let own = self.message_id();
        let mut open: Vec<OpenWait> = self
            .open_waits()
            .into_iter()
            .filter(|wait| wait.creator == own && wait.kind == WaitKind::Wait)
            .collect();
        let creating: HashSet<&str> = created
            .iter()
            .filter(|(_, resume_at)| resume_at.0 > now.0)
            .map(|(id, _)| id.as_str())
            .collect();
        open.extend(
            created
                .iter()
                .filter(|(id, _)| creating.contains(id.as_str()))
                .map(|(id, resume_at)| OpenWait {
                    id: id.clone(),
                    resume_at: *resume_at,
                    kind: WaitKind::Wait,
                    slot: None,
                    creator: own.clone(),
                }),
        );
        match earliest(open.iter()) {
            Some(wait) if creating.contains(wait.id.as_str()) => {
                let wait = wait.clone();
                self.arm(&wait, 0, false, now).into_iter().collect()
            }
            _ => Vec::new(),
        }
    }

    /// Returns the timers the delivery owns as it ends: the earliest open
    /// wait of each chain it owns, and the re-arm of its own timer's wait
    /// when that came before the wait was due. A delivery that may hold a
    /// coalesced timer first arms every open wait due within
    /// [`OrchestratorDelivery::near_due_window`], whatever its chain.
    pub(super) fn arm_timers(&mut self, now: Timestamp) -> Vec<WorldCall> {
        let message = &self.message;
        let recovery = message.recovery;
        let may_hold = self.may_hold_coalesced_timer();
        let near_due_window = self.near_due_window();
        let continuation = message.wait_continuation.clone();
        let mut owned: HashSet<String> = self.completed_chains.clone();
        owned.insert(self.message_id());
        let open = self.open_waits();
        let mut timers = Vec::new();
        let mut timer_for = None;
        if let Some(continuation) = continuation {
            if let Some(wait) = open
                .iter()
                .find(|wait| wait.id == continuation.correlation_id)
            {
                if may_hold {
                    owned.insert(wait.creator.clone());
                }
                // The timer came before its wait was due: the delivery left
                // it open, so it arms it again.
                let wait = wait.clone();
                timers.extend(self.arm(&wait, continuation.attempt + 1, false, now));
            }
            timer_for = Some(continuation.correlation_id);
        }
        if may_hold {
            for wait in open
                .iter()
                .filter(|wait| wait.resume_at.0 <= now.0 + near_due_window)
            {
                let wait = wait.clone();
                timers.extend(self.arm(&wait, 0, true, now));
            }
        }
        // The earliest open wait of each owned chain, in the order the
        // chains' first waits were created. A recovery delivery owns every
        // chain: the queue that held their timers is gone.
        let mut chains: Vec<&str> = Vec::new();
        for wait in open.iter().filter(|wait| wait.kind == WaitKind::Wait) {
            let mine = recovery || owned.contains(&wait.creator);
            if mine
                && timer_for.as_deref() != Some(wait.id.as_str())
                && !chains.contains(&wait.creator.as_str())
            {
                chains.push(&wait.creator);
            }
        }
        let earliest: Vec<OpenWait> = chains
            .iter()
            .filter_map(|chain| {
                earliest(open.iter().filter(|wait| {
                    wait.kind == WaitKind::Wait
                        && wait.creator == *chain
                        && timer_for.as_deref() != Some(wait.id.as_str())
                }))
            })
            .cloned()
            .collect();
        for wait in earliest {
            timers.extend(self.arm(&wait, 0, false, now));
        }
        // A rate limit or lock call is its own chain, which every delivery
        // that sees it open arms: its slot is known only once its request
        // commits, so its timer cannot go out before the creation.
        let calls: Vec<OpenWait> = open
            .iter()
            .filter(|wait| {
                wait.kind != WaitKind::Wait && timer_for.as_deref() != Some(wait.id.as_str())
            })
            .cloned()
            .collect();
        for wait in &calls {
            timers.extend(self.arm(wait, 0, false, now));
        }
        timers
    }

    /// Returns the timer of the open wait `id` due at `resume_at`, once per
    /// delivery. A queue can coalesce a wait's last hop that came due before
    /// the wait into a delivery, which then finds the wait not due while the
    /// queue still holds the hop's key, so a delivery that may hold one keys
    /// a last hop it arms afresh by its own second instead,
    /// `wait:<id>:<resumeAtMs>:s<second>`, as it does a near-due re-arm. A
    /// re-arm of a timer delivery's own wait carries the next attempt and
    /// keeps its hop's key.
    fn arm(
        &mut self,
        wait: &OpenWait,
        attempt: u32,
        near_due: bool,
        now: Timestamp,
    ) -> Option<WorldCall> {
        let (id, resume_at) = (wait.id.clone(), wait.resume_at);
        if !self.claim_timer(wait) {
            return None;
        }
        // A waiting lock call without a retry time has no timer, and a timed
        // one is keyed by its grid point alone.
        if wait.kind == WaitKind::Lock {
            if resume_at == UNTIMED {
                return None;
            }
            let timer = self.wait_timer(&id, resume_at, 0, None, now);
            return Some(WorldCall::Queue(Box::new(timer)));
        }
        let mut timer = self.wait_timer(&id, resume_at, attempt, None, now);
        let intermediate = timer
            .message
            .invoke()
            .and_then(|message| message.wait_continuation.as_ref())
            .is_some_and(|continuation| continuation.resume_at_ms.is_some());
        if near_due || self.may_hold_coalesced_timer() && !intermediate && attempt == 0 {
            timer.opts.idempotency_key =
                format!("wait:{id}:{}:s{}", resume_at.0, now.0.div_euclid(1000));
        }
        Some(WorldCall::Queue(Box::new(timer)))
    }

    /// Returns the timer message of the wait `id` due at `resume_at`, sent at
    /// `now`, or after the intermediate hop due at `after`.
    pub(super) fn wait_timer(
        &self,
        id: &str,
        resume_at: Timestamp,
        attempt: u32,
        after: Option<Timestamp>,
        now: Timestamp,
    ) -> QueueInput {
        let max_delay = self.max_hop();
        let hop_at = hop_deadline(resume_at, now, after, max_delay);
        let mut key = format!("wait:{id}:{}:{}", resume_at.0, hop_at.0);
        if attempt > 0 {
            key.push_str(&format!(":a{attempt}"));
        }
        let intermediate = hop_at.0 < resume_at.0;
        // A rate limit call's timer wakes the run one window before its
        // slot, and the delivery it starts waits the rest in process.
        let window = self.rate_wait_window();
        let not_before = if !intermediate
            && id.starts_with("rate_")
            && window > 0
            && resume_at.0 - now.0 > window
        {
            Timestamp(resume_at.0 - window)
        } else {
            hop_at
        };
        let (workflow_name, deployment_id) = match &self.run {
            Some(run) => (run.workflow_name.as_str(), run.deployment_id.clone()),
            None => (
                crate::delivery::delivery_workflow(&self.start),
                String::new(),
            ),
        };
        self.queue_input(
            workflow_name,
            WorkflowInvokePayload {
                run_id: self.message.run_id.clone(),
                run_spec_version: crate::protocol::SPEC_VERSION,
                wait_continuation: Some(WaitContinuation {
                    correlation_id: id.to_owned(),
                    attempt,
                    resume_at_ms: intermediate.then_some(resume_at),
                    hop_at_ms: intermediate.then_some(hop_at),
                }),
                ..Default::default()
            },
            QueueOptions {
                deployment_id,
                idempotency_key: key,
                // In whole seconds, as the SDK's `waitTimerMessage` rounds a
                // wait timer's delay: up, an intermediate hop's to at least
                // a second.
                delay_seconds: delay_seconds(now, not_before).map(|seconds| {
                    let whole = seconds.ceil();
                    if intermediate { whole.max(1.0) } else { whole }
                }),
                spec_version: Some(crate::protocol::SPEC_VERSION),
                ..Default::default()
            },
        )
    }

    /// Returns the waits that are due by `now`, or that the message asks to
    /// complete early, in the order they were created. A waiting lock call
    /// is due as [`OrchestratorDelivery::lock_due`] says.
    pub(super) fn due_waits(&self, now: Timestamp) -> Vec<OpenWait> {
        self.open_waits()
            .into_iter()
            .filter(|wait| match wait.kind {
                WaitKind::Wait => wait.resume_at.0 <= now.0 || self.wake_up.contains(&wait.id),
                // A rate limit call is never woken early: the World refuses
                // a claim before its slot.
                WaitKind::Rate => wait.resume_at.0 <= now.0,
                WaitKind::Lock => self.lock_due(&wait.id, now),
            })
            .collect()
    }

    /// Reports whether the delivery reads the log once more before it parks
    /// on `pass`, as the SDK's `wroteSomething` does: the pass created steps
    /// or waits, or the workflow holds a hook, a rate limit call or a lock
    /// call open, whether the pass made it or an earlier one.
    pub(super) fn pass_writes(&self, pass: &Pass) -> bool {
        !pass.steps.is_empty()
            || !pass.waits.is_empty()
            || !pass.hooks.is_empty()
            || Self::has_call_writes(pass)
            || !self.open_hooks(pass).is_empty()
            || self
                .open_waits()
                .iter()
                .any(|wait| wait.kind != WaitKind::Wait)
    }

    /// Returns the waits the log records that have not completed, in the
    /// order they were created: sleeps, rate limit calls whose slot is
    /// later, and lock calls that wait for a slot.
    pub(super) fn open_waits(&self) -> Vec<OpenWait> {
        open_waits(&self.log.events, &self.checkpoint.restored_waits)
    }

    /// How long before its wait is due a timer the queue coalesced into the
    /// delivery can have come due: a rate limit call's comes a window early,
    /// and any timer a little early by clock skew, which the near-due window
    /// allows for. Zero for a delivery that holds none.
    pub(super) fn coalesced_timer_horizon(&self) -> i64 {
        if !self.may_hold_coalesced_timer() {
            return 0;
        }
        self.rate_wait_window()
            .saturating_add(self.near_due_window())
    }

    /// Claims the timer of `wait` for the delivery, and reports whether it
    /// had not. A rate limit call the World reserved again waits for a slot
    /// of its own, which a timer sent for the slot before doesn't cover.
    fn claim_timer(&mut self, wait: &OpenWait) -> bool {
        let slot = wait.slot.filter(|_| wait.kind == WaitKind::Rate);
        self.armed.insert((wait.id.clone(), slot))
    }

    /// Reports whether the queue may have coalesced a timer into the
    /// delivery: any delivery but its message's first.
    fn may_hold_coalesced_timer(&self) -> bool {
        self.start.meta.delivery_count != 1
    }
}

/// Starts a delivery of an intermediate hop of a wait's timer, which reads
/// nothing but the run's status and queues the next hop unless the run ended.
pub(super) fn continue_hop(machine: &mut OrchestratorDelivery) -> Option<Action> {
    let continuation = machine.message.wait_continuation.as_ref()?;
    continuation.resume_at_ms?;
    continuation.hop_at_ms?;
    machine.state = State::ReadHopRun;
    Some(Action::Effects(vec![WorldCall::RunsGet(RunsGetInput {
        run_id: machine.message.run_id.clone(),
        resolve_data: ResolveData::None,
    })]))
}

impl OrchestratorDelivery {
    /// Queues the next hop of the delivered one's timer once its run is read:
    /// none when the run ended or is gone.
    pub(super) fn hop_run_read(
        &mut self,
        now: Timestamp,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        match result {
            Some(Ok(WorldResult::Run(run))) if !run.status.is_terminal() => {}
            Some(Ok(_)) => return Action::Done(DeliveryOutcome::Ack),
            Some(Err(error)) if error.sentinel == "run_not_found" => {
                return Action::Done(DeliveryOutcome::Ack);
            }
            Some(Err(error)) => return retry_call("runs.get", &error),
            None => return retry("runs.get returned no run"),
        }
        let continuation = self
            .message
            .wait_continuation
            .clone()
            .expect("a hop carries its wait");
        let next = self.wait_timer(
            &continuation.correlation_id,
            continuation.resume_at_ms.expect("a hop names its deadline"),
            continuation.attempt,
            continuation.hop_at_ms,
            now,
        );
        let intermediate = matches!(
            &next.message,
            QueuePayload::Invoke(message)
                if message.wait_continuation.as_ref().is_some_and(|wait| wait.hop_at_ms.is_some())
        );
        let record = LogRecord::new(LogLevel::Debug, "Wait timer hop; sending the next hop")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("correlationId", continuation.correlation_id)
            .with("delaySeconds", next.opts.delay_seconds.unwrap_or(0.0))
            .with("intermediate", intermediate);
        self.log(record);
        self.mark_noop("hop");
        self.state = State::Hop;
        Action::Effects(vec![WorldCall::Queue(Box::new(next))])
    }

    /// Takes the answers of queue calls. A refused message is retried, as
    /// the SDK retries a failed queue send, unless the World refused it as
    /// due further ahead than its queue reaches
    /// (`queue_delay_unsupported`): no retry changes that, so the run fails.
    pub(super) fn queued(
        &mut self,
        results: impl Iterator<Item = Result<WorldResult, WorldError>>,
    ) -> Result<(), Action> {
        let mut refusal = None;
        for result in results {
            match result {
                Ok(WorldResult::Queued(_)) => {}
                Ok(WorldResult::QueuedBatch(items)) => {
                    if let Some(error) = items.into_iter().find_map(Result::err) {
                        refusal = Some(("queue.queueBatch", error));
                        break;
                    }
                }
                Ok(_) => {
                    return Err(crate::delivery::retry(
                        "queue.queueBatch returned no results",
                    ));
                }
                Err(error) => {
                    refusal = Some(("queue.queue", error));
                    break;
                }
            }
        }
        let Some((call, error)) = refusal else {
            return Ok(());
        };
        if error.sentinel == QUEUE_DELAY_UNSUPPORTED {
            return Err(self.fail_run(fatal_validation(call, &error), USER_ERROR));
        }
        self.log_transient(&error);
        Err(retry_queue(call, &error))
    }
}

/// Returns the earliest of `waits`, the first of those due together.
fn earliest<'a>(waits: impl Iterator<Item = &'a OpenWait>) -> Option<&'a OpenWait> {
    waits.fold(None, |best: Option<&OpenWait>, wait| match best {
        Some(best) if best.resume_at.0 <= wait.resume_at.0 => Some(best),
        _ => Some(wait),
    })
}

/// Returns the deadline of the hop a sender at `now` sends for a wait due
/// at `resume_at`: the earliest hop still ahead of it, and after the
/// intermediate hop due at `after`. Without a maximum delay it is the wait's
/// own deadline.
fn hop_deadline(
    resume_at: Timestamp,
    now: Timestamp,
    after: Option<Timestamp>,
    max_delay: Option<u64>,
) -> Timestamp {
    let Some(max) = max_delay.filter(|delay| *delay > 0) else {
        return resume_at;
    };
    let max = max as i64;
    let mut hop_at = resume_at.0;
    let remaining = resume_at.0 - now.0;
    if remaining > max {
        let hops = (remaining + max - 1) / max;
        hop_at = resume_at.0 - (hops - 1) * max;
    }
    if let Some(after) = after {
        hop_at = hop_at.max(after.0 + max).min(resume_at.0);
    }
    Timestamp(hop_at)
}

/// Returns the waits of [`OrchestratorDelivery::open_waits`]: those `events`
/// hold open, then those of `restored` they don't hold.
fn open_waits(events: &Events, restored: &[OpenWait]) -> Vec<OpenWait> {
    let completed: HashSet<&str> = events
        .of(&[
            EventType::WaitCompleted,
            EventType::RateAcquired,
            EventType::RateFailed,
            EventType::LockAcquired,
            EventType::LockFailed,
        ])
        .map(|(_, event)| event.correlation_id.as_str())
        .collect();
    let mut open: Vec<OpenWait> = Vec::new();
    // The IDs of the waits in `open`.
    let mut seen: HashSet<&str> = HashSet::default();
    let created = events.of(&[
        EventType::WaitCreated,
        EventType::RateCreated,
        EventType::LockCreated,
    ]);
    for (_, event) in created {
        let id = event.correlation_id.as_str();
        if id.is_empty() || completed.contains(id) {
            continue;
        }
        let (kind, resume_at, creator) = match &event.kind {
            EventKind::WaitCreated(data) => {
                (WaitKind::Wait, data.resume_at, &data.creator_message_id)
            }
            EventKind::RateCreated(data) => match data.acquire_at {
                Some(at) => (WaitKind::Rate, at, &data.creator_message_id),
                None => continue,
            },
            EventKind::LockCreated(data) => (
                WaitKind::Lock,
                data.retry_at.unwrap_or(UNTIMED),
                &data.creator_message_id,
            ),
            _ => continue,
        };
        let wait = OpenWait {
            id: id.to_owned(),
            resume_at,
            kind,
            slot: event.event_id.slot(),
            creator: creator.clone(),
        };
        if seen.insert(id) {
            open.push(wait);
        } else if kind == WaitKind::Rate
            && let Some(known) = open.iter_mut().find(|known| known.id == id)
        {
            // A rate limit call the World reserved again after a late wake
            // waits for its newest slot; a repeated creation of anything
            // else keeps the first.
            *known = wait;
        }
    }
    for wait in restored {
        let id = wait.id.as_str();
        if !completed.contains(id) && seen.insert(id) {
            open.push(wait.clone());
        }
    }
    open
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::event::Event;
    use serde_json::json;

    #[test]
    fn hops_are_anchored_on_the_deadline() {
        let max = Some(100);
        assert_eq!(
            hop_deadline(Timestamp(1000), Timestamp(0), None, None),
            Timestamp(1000)
        );
        assert_eq!(
            hop_deadline(Timestamp(1000), Timestamp(950), None, max),
            Timestamp(1000)
        );
        // 1000 ms away: ten hops, the first at 100.
        assert_eq!(
            hop_deadline(Timestamp(1000), Timestamp(0), None, max),
            Timestamp(100)
        );
        assert_eq!(
            hop_deadline(Timestamp(1000), Timestamp(1), None, max),
            Timestamp(100)
        );
        // A hop delivered early still moves on from its own deadline.
        assert_eq!(
            hop_deadline(Timestamp(1000), Timestamp(90), Some(Timestamp(100)), max),
            Timestamp(200)
        );
        assert_eq!(
            hop_deadline(Timestamp(1000), Timestamp(950), Some(Timestamp(950)), max),
            Timestamp(1000)
        );
    }

    /// A rate limit call reserved again takes its newest slot in its first
    /// place; a sleep or lock call created again keeps its first creation.
    #[test]
    fn only_a_rate_call_takes_its_newest_creation() {
        let open = open_in(
            vec![
                event(1, "rate_created", "rate", Some(10)),
                event(2, "wait_created", "wait", Some(20)),
                event(3, "lock_created", "lock", None),
                event(4, "rate_created", "rate", Some(40)),
                event(5, "wait_created", "wait", Some(50)),
                event(6, "lock_created", "lock", Some(60)),
                event(7, "rate_created", "rate", None),
                event(8, "wait_created", "", Some(80)),
            ],
            &[
                restored("late", 1),
                restored("wait", 2),
                restored("late", 3),
            ],
        );
        let open: Vec<_> = open
            .iter()
            .map(|(id, at, _, slot, _)| (id.as_str(), at.0, *slot))
            .collect();
        assert_eq!(
            open,
            [
                ("rate", 40, Some(4)),
                ("wait", 20, Some(2)),
                ("lock", UNTIMED.0, Some(3)),
                ("late", 1, None),
            ]
        );
    }

    /// Whatever the log and a restored workflow hold, the open waits and
    /// their order are those of looking each up among the ones before it.
    #[test]
    fn open_waits_are_those_found_one_by_one() {
        const KINDS: [&str; 8] = [
            "wait_created",
            "rate_created",
            "lock_created",
            "wait_completed",
            "rate_acquired",
            "rate_failed",
            "lock_acquired",
            "lock_failed",
        ];
        let mut seed = 7u64;
        let mut random = |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % below as u64) as usize
        };
        let mut found = 0;
        for _ in 0..2000 {
            let ids = 1 + random(30);
            // An ID names calls of any kind, so kinds also collide.
            let id = |random: &mut dyn FnMut(usize) -> usize| match random(12) {
                0 => String::new(),
                _ => format!("call_{}", random(ids)),
            };
            let events = (1..=random(50))
                .map(|slot| {
                    let kind = match random(5) {
                        0 => KINDS[3 + random(5)],
                        _ => KINDS[random(3)],
                    };
                    let at = (random(4) > 0).then(|| random(1000));
                    event(slot, kind, &id(&mut random), at)
                })
                .collect();
            let restored: Vec<OpenWait> = (0..random(12))
                .map(|at| restored(&id(&mut random), at as i64))
                .collect();
            found += open_in(events, &restored).len();
        }
        assert!(found > 5000);
    }

    /// The open waits, found by looking each one up among those before it.
    fn open_waits_one_by_one(events: &[Event], restored: &[OpenWait]) -> Vec<OpenWait> {
        let completed = |id: &str| {
            events.iter().any(|event| {
                event.correlation_id == id
                    && matches!(
                        event.kind.event_type(),
                        EventType::WaitCompleted
                            | EventType::RateAcquired
                            | EventType::RateFailed
                            | EventType::LockAcquired
                            | EventType::LockFailed
                    )
            })
        };
        let mut open: Vec<OpenWait> = Vec::new();
        for event in events {
            if event.correlation_id.is_empty() || completed(&event.correlation_id) {
                continue;
            }
            let (kind, resume_at, creator) = match &event.kind {
                EventKind::WaitCreated(data) => {
                    (WaitKind::Wait, data.resume_at, &data.creator_message_id)
                }
                EventKind::RateCreated(data) => match data.acquire_at {
                    Some(at) => (WaitKind::Rate, at, &data.creator_message_id),
                    None => continue,
                },
                EventKind::LockCreated(data) => (
                    WaitKind::Lock,
                    data.retry_at.unwrap_or(UNTIMED),
                    &data.creator_message_id,
                ),
                _ => continue,
            };
            let wait = OpenWait {
                id: event.correlation_id.clone(),
                resume_at,
                kind,
                slot: event.event_id.slot(),
                creator: creator.clone(),
            };
            match open.iter().position(|known| known.id == wait.id) {
                Some(at) if kind == WaitKind::Rate => open[at] = wait,
                Some(_) => {}
                None => open.push(wait),
            }
        }
        for wait in restored {
            if !completed(&wait.id) && !open.iter().any(|known| known.id == wait.id) {
                open.push(wait.clone());
            }
        }
        open
    }

    fn event(slot: usize, kind: &str, id: &str, at: Option<usize>) -> Event {
        let creator = format!("msg_{slot}");
        let data = match kind {
            "wait_created" => json!({ "resumeAt": at.unwrap_or(0), "creatorMessageId": creator }),
            "rate_created" => json!({
                "key": "key", "limit": 1, "periodMs": 1000, "expiresAt": 1000,
                "acquireAt": at, "creatorMessageId": creator,
            }),
            "lock_created" => json!({
                "key": "key", "concurrency": 1, "leaseTtlMs": 1000,
                "retryAt": at, "creatorMessageId": creator,
            }),
            "lock_failed" => json!({ "reason": "released" }),
            _ => json!({}),
        };
        let event = json!({
            "runId": "wrun_01J",
            "eventId": format!("evnt_{slot:026}"),
            "eventType": kind,
            "correlationId": id,
            "createdAt": slot,
            "specVersion": 9,
            "eventData": data,
        });
        serde_json::from_value(event).unwrap()
    }

    type Fields = (String, Timestamp, u8, Option<u64>, String);

    fn fields(waits: Vec<OpenWait>) -> Vec<Fields> {
        waits
            .into_iter()
            .map(|wait| {
                (
                    wait.id,
                    wait.resume_at,
                    wait.kind as u8,
                    wait.slot,
                    wait.creator,
                )
            })
            .collect()
    }

    fn open_in(events: Vec<Event>, restored: &[OpenWait]) -> Vec<Fields> {
        let mut log = Events::default();
        for event in events {
            log.push(event);
        }
        let open = fields(open_waits(&log, restored));
        assert_eq!(open, fields(open_waits_one_by_one(&log, restored)));
        open
    }

    fn restored(id: &str, at: i64) -> OpenWait {
        OpenWait {
            id: id.to_owned(),
            resume_at: Timestamp(at),
            kind: WaitKind::Wait,
            slot: None,
            creator: String::new(),
        }
    }
}
