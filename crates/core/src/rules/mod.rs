//! The World rules: what a World decides when it answers `events.create`,
//! `events.createBatch` and `locks.tick`, when it continues the release of
//! an ended run (`runs.reclaim`), and when it deletes a run's data
//! (`runs.deleteData`) or enforces its retention (`runs.expire`).
//!
//! A [`Rules`] machine decides one call. It asks the World for the records
//! it checks the call against ([`RulesNext::Read`]), and once it has them
//! returns the events to append, the record writes and the call's answer
//! ([`RulesNext::Done`]). It does no I/O and keeps no state between calls:
//! the World reads and commits, atomically, and its clock comes in
//! [`RulesStart`]. `spec/world-rules.md` describes the loop and the records.
//!
//! The rules are those of the Workflow SDK's Local World,
//! `@workflow/world-local`: the in-band fence, `run_created` with its start
//! hook, terminal-run guards, step ordering, hook tokens and forced claims,
//! hook resume deduplication, waits, attributes, rate limits, locks, the
//! zero retention that purges a run's data when it ends, and the deletion
//! of a run's data on demand. A World's own data and metadata retention
//! are the native SDKs' own.

pub mod attributes;
mod create;
pub mod errors;
mod locks;
mod rates;
mod retention;
mod tick;
mod tx;
mod ulid;

use std::fmt;

use std::collections::BTreeMap;

use crate::ordered::Map;
use crate::protocol::entities::{HookResumeContext, Run};
use crate::protocol::event::{CreateEventRequest, EventKind, EventType, JsonValue};
use crate::protocol::ids::{HookId, RunId, StepId};
use crate::protocol::rules::{
    RulesAnswer, RulesCall, RulesDecision, RulesLimits, RulesNext, RulesRead, RulesRecord,
    RulesStart, RunsDeleteDataParams, RunsExpireParams, RunsReclaimParams,
};
use crate::protocol::time::Timestamp;
use crate::protocol::world::{
    EventBatchResult, EventsCreateBatchInput, EventsCreateInput, LocksTickInput, WorldError,
    WorldResult,
};

use self::create::{Params, create};
pub(crate) use self::create::{preload_cursor, preload_read};
pub use self::locks::{has_waiters, next_tick_at};
use self::tx::{Fail, Overlay, Tx};
pub use self::ulid::refused_from;

/// The earliest spec version the rules store runs of.
pub const SPEC_VERSION_MIN_SUPPORTED: u32 = crate::protocol::SPEC_VERSION_SINGLE_ORCHESTRATOR;

/// The newest spec version the rules store runs of.
pub const SPEC_VERSION_MAX_SUPPORTED: u32 = crate::protocol::SPEC_VERSION_LOCKS;

/// A run's in-band count once its `run_created` is written.
pub const IN_BAND_SEQ_AT_RUN_CREATION: u64 = 1;

/// A message the machine cannot take in its state, such as an answer with
/// the wrong number of records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RulesError(pub String);

impl fmt::Display for RulesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RulesError {}

/// One World call's decision, as a state machine over the World's records.
pub struct Rules {
    start: RulesStart,
    /// Every record read so far, by its read.
    cache: Map<RulesRead, RulesRecord>,
    /// Whether the machine has asked for its first round of reads.
    asked: bool,
    /// A batch's progress: the outcomes of the events decided so far and
    /// the writes they made.
    batch: Batch,
    next: RulesNext,
}

/// A batch's events decided so far.
#[derive(Default)]
struct Batch {
    results: Vec<Result<crate::protocol::world::EventResult, WorldError>>,
    overlay: Overlay,
    /// The in-band count the next event is fenced with.
    expected: Option<u64>,
    /// The slots the batch allocated.
    allocated: u64,
    /// Whether the batch's fence was checked.
    fenced: bool,
    /// The correlation IDs of the events refused so far.
    refused: Vec<String>,
    /// Whether an in-band outcome was refused, which refuses every later
    /// event.
    barrier: bool,
    /// Whether an event ended the run with records left to release.
    reclaim_pending: bool,
    /// When `runs.expire` first has something to do for the run, once an
    /// event ended it.
    expire_at: Option<Timestamp>,
}

impl Rules {
    /// Starts deciding a call.
    pub fn start(start: RulesStart) -> Self {
        Rules::seeded(start, Map::default())
    }

    /// Starts deciding a call from records already known, which the
    /// machine reads as though the World had answered them.
    pub(crate) fn seeded(start: RulesStart, records: Map<RulesRead, RulesRecord>) -> Self {
        let mut rules = Rules {
            start,
            cache: records,
            asked: false,
            batch: Batch::default(),
            next: RulesNext::Read { reads: Vec::new() },
        };
        rules.advance();
        rules
    }

    /// The call the machine decides.
    pub fn call(&self) -> &RulesCall {
        &self.start.call
    }

    /// Every record the machine has read, by its read.
    pub(crate) fn records(&self) -> &Map<RulesRead, RulesRecord> {
        &self.cache
    }

    /// The machine's decision, once it has decided.
    pub fn decision(&self) -> Option<&RulesDecision> {
        match &self.next {
            RulesNext::Done { decision } => Some(decision),
            RulesNext::Read { .. } => None,
        }
    }

    /// What the machine needs next.
    pub fn next(&self) -> &RulesNext {
        &self.next
    }

    /// The machine's decision, once it has decided.
    pub fn into_decision(self) -> Option<RulesDecision> {
        match self.next {
            RulesNext::Done { decision } => Some(*decision),
            RulesNext::Read { .. } => None,
        }
    }

    /// Answers the machine's last [`RulesNext::Read`], one record per read
    /// in order.
    pub fn send(&mut self, answer: RulesAnswer) -> Result<(), RulesError> {
        let RulesNext::Read { reads } = &mut self.next else {
            return Err(RulesError("the rules have decided; nothing is read".into()));
        };
        if answer.answers.len() != reads.len() {
            return Err(RulesError(format!(
                "{} reads were answered with {} records",
                reads.len(),
                answer.answers.len()
            )));
        }
        for (read, record) in reads.iter().zip(&answer.answers) {
            if !answers(read, record) {
                return Err(RulesError(
                    "a read was answered with a record of another type".into(),
                ));
            }
        }
        for (read, record) in std::mem::take(reads).into_iter().zip(answer.answers) {
            self.cache.insert(read, record);
        }
        self.advance();
        Ok(())
    }

    /// Decides as far as the records read allow. The first read also asks
    /// for the records the call's events name, which every decision of them
    /// reads, so a World answers them in one round.
    fn advance(&mut self) {
        let first = !self.asked;
        let seen = Seen {
            cache: &self.cache,
            start: &self.start,
        };
        self.next = match &self.start.call {
            RulesCall::EventsCreate(input) => seen.decide_create(input),
            RulesCall::EventsCreateBatch(input) => seen.decide_batch(&mut self.batch, input),
            RulesCall::LocksTick(input) => seen.decide_tick(input),
            RulesCall::RunsReclaim(input) => seen.decide_reclaim(input),
            RulesCall::RunsDeleteData(input) => seen.decide_delete_data(input),
            RulesCall::RunsExpire(input) => seen.decide_expire(input),
        };
        if let RulesNext::Read { reads } = &mut self.next {
            self.asked = true;
            if first {
                for read in prefetch(&self.start.call, &self.start.limits) {
                    if !reads.contains(&read) && !self.cache.contains_key(&read) {
                        reads.push(read);
                    }
                }
            }
        }
    }
}

/// What a decision sees: the records the World answered so far and the
/// call's start.
#[derive(Clone, Copy)]
struct Seen<'a> {
    cache: &'a Map<RulesRead, RulesRecord>,
    start: &'a RulesStart,
}

impl<'a> Seen<'a> {
    fn tx(self, overlay: Overlay) -> Tx<'a> {
        Tx::new(
            self.cache,
            overlay,
            self.start.now,
            &self.start.limits,
            self.start.tag.as_deref().unwrap_or(""),
        )
    }

    fn decide_create(self, input: &EventsCreateInput) -> RulesNext {
        let params = Params {
            in_band: input.options.in_band,
            expected_seq_in_band: input.options.expected_seq_in_band,
            occurred_at: input.event.occurred_at,
            event_count: input.options.event_count,
            resume_id: input.options.resume_id.clone(),
            resume_payload_digest: input.options.resume_payload_digest.clone(),
            preload: !input.options.skip_preload,
        };
        let mut tx = self.tx(Overlay::default());
        match create(&mut tx, &input.run_id.0, input.event.clone(), &params) {
            Ok(created) => {
                let overlay = tx.into_overlay();
                let pending = created.reclaim_pending.then(|| input.run_id.clone());
                let expire_at = created.expire_at;
                let mut next = match created.into_result(&input.run_id.0) {
                    Ok(result) => done(overlay, Some(WorldResult::Event(Box::new(result))), None),
                    Err(error) => done(overlay, None, Some(error)),
                };
                if let RulesNext::Done { decision } = &mut next {
                    decision.reclaim_pending = pending;
                    decision.expire_at = expire_at;
                }
                next
            }
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides a batch's events in order, each against the writes of those
    /// before it. An in-band batch is fenced once, and each event takes the
    /// in-band slots after those of the events before it. `batch` keeps the
    /// events decided so far across rounds of reads.
    fn decide_batch(self, batch: &mut Batch, input: &EventsCreateBatchInput) -> RulesNext {
        let run_id = input.run_id.0.as_str();
        if input.in_band && !batch.fenced {
            let mut tx = self.tx(Overlay::default());
            match create::check_fence(&mut tx, run_id, input.expected_seq_in_band) {
                Ok(()) => {}
                Err(Fail::Need(reads)) => return RulesNext::Read { reads },
                Err(Fail::Refuse(error) | Fail::Recorded(error)) => {
                    return done(Overlay::default(), None, Some(error));
                }
            }
            batch.fenced = true;
            batch.expected = input.expected_seq_in_band;
        }
        while let Some(event) = input.events.get(batch.results.len()) {
            let is_outcome = input.in_band && is_batch_outcome(event.kind.event_type());
            if batch.barrier {
                batch.results.push(Err(errors::world_error(
                    409,
                    "batch-earlier-position-failed",
                    "An earlier outcome in this batch was refused".into(),
                )));
                continue;
            }
            if !event.correlation_id.is_empty() && batch.refused.contains(&event.correlation_id) {
                batch.results.push(Err(errors::world_error(
                    409,
                    "batch-earlier-item-failed",
                    format!(
                        "An earlier event for '{}' in this batch was refused",
                        event.correlation_id
                    ),
                )));
                batch.barrier = is_outcome;
                continue;
            }
            let params = Params {
                in_band: input.in_band,
                expected_seq_in_band: batch.expected,
                occurred_at: event.occurred_at,
                ..Params::default()
            };
            // The event decides on the batch's writes, and gives back what
            // it wrote when it is refused or needs records.
            let mut tx = self.tx(std::mem::take(&mut batch.overlay));
            let mark = tx.mark();
            let outcome = create(&mut tx, run_id, event.clone(), &params);
            if matches!(outcome, Err(Fail::Need(_) | Fail::Refuse(_))) {
                tx.rollback(mark);
            }
            batch.overlay = tx.into_overlay();
            let result = match outcome {
                Ok(created) => {
                    batch.reclaim_pending |= created.reclaim_pending;
                    batch.expire_at = batch.expire_at.or(created.expire_at);
                    created.into_result(run_id)
                }
                Err(Fail::Need(reads)) => return RulesNext::Read { reads },
                Err(Fail::Refuse(error) | Fail::Recorded(error)) => Err(error),
            };
            if result.is_err() {
                if !event.correlation_id.is_empty() {
                    batch.refused.push(event.correlation_id.clone());
                }
                batch.barrier = is_outcome;
            }
            if let Ok(result) = &result {
                let allocated = result.allocated.unwrap_or(0);
                batch.allocated += allocated;
                if let Some(expected) = &mut batch.expected {
                    *expected += allocated;
                }
            }
            batch.results.push(result);
        }
        let first = batch
            .results
            .iter()
            .flatten()
            .filter(|result| result.allocated != Some(0))
            .filter_map(|result| result.event.as_ref()?.event_id.slot())
            .min();
        let tx = self.tx(std::mem::take(&mut batch.overlay));
        let skipped = match (input.event_count, first) {
            (Some(asked_for), Some(first)) if asked_for >= 1 && first > asked_for + 1 => {
                match tx.events_between(run_id, asked_for, first) {
                    Ok(events) => events,
                    Err(Fail::Need(reads)) => {
                        batch.overlay = tx.into_overlay();
                        return RulesNext::Read { reads };
                    }
                    Err(Fail::Refuse(error) | Fail::Recorded(error)) => {
                        return done(Overlay::default(), None, Some(error));
                    }
                }
            }
            _ => Vec::new(),
        };
        let result = EventBatchResult {
            results: std::mem::take(&mut batch.results),
            events: skipped,
            has_more: false,
            allocated: input.in_band.then_some(batch.allocated),
        };
        let mut next = done(
            tx.into_overlay(),
            Some(WorldResult::EventBatch(result)),
            None,
        );
        if let RulesNext::Done { decision } = &mut next {
            if batch.reclaim_pending {
                decision.reclaim_pending = Some(input.run_id.clone());
            }
            decision.expire_at = batch.expire_at;
        }
        next
    }

    /// Decides a lock tick: the housekeeping of the tick's key.
    fn decide_tick(self, input: &LocksTickInput) -> RulesNext {
        if !locks::valid_tick_id(&input.id) {
            return done(
                Overlay::default(),
                None,
                Some(errors::world_error(
                    400,
                    "",
                    format!("Lock tick ID {:?} is malformed", input.id),
                )),
            );
        }
        let mut tx = self.tx(Overlay::default());
        match tick::decide(&mut tx, input) {
            Ok(result) => done(tx.into_overlay(), Some(WorldResult::LockTick(result)), None),
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides the next part of an ended run's release.
    fn decide_reclaim(self, input: &RunsReclaimParams) -> RulesNext {
        let mut tx = self.tx(Overlay::default());
        match create::reclaim(&mut tx, &input.run_id.0) {
            Ok((handoffs, pending)) => {
                let mut next = done(tx.into_overlay(), Some(WorldResult::Done), None);
                if let RulesNext::Done { decision } = &mut next {
                    decision.lock_handoffs = handoffs;
                    decision.reclaim_pending = pending.then(|| input.run_id.clone());
                }
                next
            }
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides the deletion of one finished run's data.
    fn decide_delete_data(self, input: &RunsDeleteDataParams) -> RulesNext {
        let mut tx = self.tx(Overlay::default());
        match retention::delete_data(&mut tx, &input.run_id.0) {
            Ok(result) => done(
                tx.into_overlay(),
                Some(WorldResult::RunDataDeleted(result)),
                None,
            ),
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides what retention has made due for one run.
    fn decide_expire(self, input: &RunsExpireParams) -> RulesNext {
        let mut tx = self.tx(Overlay::default());
        match retention::expire(&mut tx, &input.run_id.0) {
            Ok(expired) => {
                let mut next = done(
                    tx.into_overlay(),
                    Some(WorldResult::RunExpired(expired.result)),
                    None,
                );
                if let RulesNext::Done { decision } = &mut next {
                    decision.lock_handoffs = expired.handoffs;
                    decision.reclaim_pending =
                        expired.reclaim_pending.then(|| input.run_id.clone());
                }
                next
            }
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }
}

/// The machine's decision: the overlay's events and writes, and the
/// answer.
fn done(overlay: Overlay, result: Option<WorldResult>, error: Option<WorldError>) -> RulesNext {
    let (events, writes) = overlay.into_commit();
    RulesNext::Done {
        decision: Box::new(RulesDecision {
            events,
            writes,
            result: if error.is_some() { None } else { result },
            error,
            ..RulesDecision::default()
        }),
    }
}

/// Whether an in-band batch's event is an outcome: a step's result or
/// retry, a sleep's end or a rate limit call's acquisition, which a later
/// event of the batch may have been decided from. Refusing one refuses
/// every later event of the batch.
fn is_batch_outcome(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::StepCompleted
            | EventType::StepFailed
            | EventType::StepRetrying
            | EventType::WaitCompleted
            | EventType::RateAcquired
    )
}

/// The records a call's decision reads first, so a World answers them in
/// one round. For each event: its run, and the records its decision checks
/// unless it is refused first: a step event's step, a wait event's wait, a
/// `hook_received`'s or `hook_disposed`'s hook and disposal (and a resume's
/// record), a `hook_created`'s token, disposal and earlier `hook_created`,
/// and the lock calls and hooks the end of a run releases. For a lock tick:
/// the tick. For a reclaim: the run, its lock calls and its hooks. For a
/// data deletion: the run. For an expiry: the run and its hooks.
fn prefetch(call: &RulesCall, limits: &RulesLimits) -> Vec<RulesRead> {
    let (run_id, events): (&RunId, Vec<(&CreateEventRequest, Option<&str>)>) = match call {
        RulesCall::LocksTick(input) => {
            return vec![RulesRead::LockTick {
                id: input.id.clone(),
            }];
        }
        RulesCall::RunsReclaim(input) => {
            let run_id = input.run_id.clone();
            return vec![
                RulesRead::Run {
                    run_id: run_id.clone(),
                },
                RulesRead::RunLockCalls {
                    run_id: run_id.clone(),
                },
                RulesRead::RunHooks { run_id },
            ];
        }
        RulesCall::RunsDeleteData(input) => {
            return vec![RulesRead::Run {
                run_id: input.run_id.clone(),
            }];
        }
        RulesCall::RunsExpire(input) => {
            let run_id = input.run_id.clone();
            return vec![
                RulesRead::Run {
                    run_id: run_id.clone(),
                },
                RulesRead::RunHooks { run_id },
            ];
        }
        RulesCall::EventsCreate(input) => (
            &input.run_id,
            vec![(&input.event, input.options.resume_id.as_deref())],
        ),
        RulesCall::EventsCreateBatch(input) => (
            &input.run_id,
            input.events.iter().map(|event| (event, None)).collect(),
        ),
    };
    let mut reads = Vec::new();
    for (event, resume_id) in events {
        let correlation_id = &event.correlation_id;
        match &event.kind {
            EventKind::RunCreated(_) => continue,
            EventKind::StepCreated(_)
            | EventKind::StepStarted(_)
            | EventKind::StepCompleted(_)
            | EventKind::StepFailed(_)
            | EventKind::StepRetrying(_)
                if !correlation_id.is_empty() =>
            {
                reads.push(RulesRead::Step {
                    run_id: run_id.clone(),
                    step_id: StepId(correlation_id.clone()),
                });
            }
            EventKind::WaitCreated(_) | EventKind::WaitCompleted(_)
                if !correlation_id.is_empty() =>
            {
                reads.push(RulesRead::Wait {
                    run_id: run_id.clone(),
                    correlation_id: correlation_id.clone(),
                });
            }
            EventKind::HookReceived(_) | EventKind::HookDisposed(_)
                if !correlation_id.is_empty() =>
            {
                if let (EventKind::HookReceived(_), Some(resume_id)) = (&event.kind, resume_id) {
                    reads.push(RulesRead::Resume {
                        run_id: run_id.clone(),
                        resume_id: resume_id.to_owned(),
                    });
                }
                let hook_id = HookId(correlation_id.clone());
                reads.push(RulesRead::Disposal {
                    hook_id: hook_id.clone(),
                });
                reads.push(RulesRead::Hook { hook_id });
            }
            EventKind::HookCreated(data) if !correlation_id.is_empty() => {
                if !data.token.is_empty() {
                    reads.push(RulesRead::Token {
                        token: data.token.clone(),
                    });
                }
                reads.push(RulesRead::Disposal {
                    hook_id: HookId(correlation_id.clone()),
                });
                reads.push(RulesRead::FindEvent {
                    run_id: run_id.clone(),
                    correlation_id: correlation_id.clone(),
                    event_type: EventType::HookCreated,
                });
            }
            EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_) => {
                reads.push(RulesRead::RunLockCalls {
                    run_id: run_id.clone(),
                });
                reads.push(RulesRead::RunHooks {
                    run_id: run_id.clone(),
                });
            }
            _ => {}
        }
        let run = RulesRead::Run {
            run_id: run_id.clone(),
        };
        if !reads.contains(&run) {
            reads.insert(0, run);
        }
    }
    // A run_started's preload: the page of the run's log it answers with.
    if let RulesCall::EventsCreate(input) = call
        && input.event.kind.event_type() == EventType::RunStarted
        && !input.options.skip_preload
        && !run_id.0.is_empty()
    {
        reads.push(create::preload_read(run_id, limits));
    }
    reads.dedup();
    reads
}

/// Whether a record answers a read: of the read's kind, or none.
fn answers(read: &RulesRead, record: &RulesRecord) -> bool {
    matches!(
        (read, record),
        (_, RulesRecord::None)
            | (
                RulesRead::Run { .. } | RulesRead::RunAnyTag { .. },
                RulesRecord::Run { .. }
            )
            | (
                RulesRead::LastSlot { .. } | RulesRead::CorrelationAfter { .. },
                RulesRecord::Slot { .. }
            )
            | (RulesRead::Step { .. }, RulesRecord::Step { .. })
            | (RulesRead::Wait { .. }, RulesRecord::Wait { .. })
            | (RulesRead::Hook { .. }, RulesRecord::Hook { .. })
            | (RulesRead::RunHooks { .. }, RulesRecord::Hooks { .. })
            | (RulesRead::Token { .. }, RulesRecord::Token { .. })
            | (RulesRead::Disposal { .. }, RulesRecord::Disposal { .. })
            | (RulesRead::Resume { .. }, RulesRecord::Resume { .. })
            | (
                RulesRead::StartHookRejection { .. },
                RulesRecord::StartHookRejection { .. }
            )
            | (
                RulesRead::EventAt { .. } | RulesRead::FindEvent { .. },
                RulesRecord::Event { .. }
            )
            | (RulesRead::Events { .. }, RulesRecord::Events { .. })
            | (RulesRead::LockKey { .. }, RulesRecord::LockKey { .. })
            | (RulesRead::LockCall { .. }, RulesRecord::LockCall { .. })
            | (
                RulesRead::RunLockCalls { .. },
                RulesRecord::LockCalls { .. }
            )
            | (RulesRead::RateKey { .. }, RulesRecord::RateKey { .. })
            | (RulesRead::LockTick { .. }, RulesRecord::LockTick { .. })
    )
}

/// `getMaxEventsForRun`: the most events a run records, `max_events`
/// unless it is a QuickJS run that snapshots, which is unbounded.
pub fn max_events_for(run: &Run, max_events: u32) -> u32 {
    let quickjs = matches!(run.execution_context.get("workflowVm"), Some(JsonValue::String(vm)) if vm == "quickjs");
    let snapshots = match run.execution_context.get("snapshotThreshold") {
        Some(JsonValue::Integer(threshold)) => *threshold > 0,
        _ => false,
    };
    if quickjs && snapshots {
        u32::MAX
    } else {
        max_events
    }
}

/// The resume context a hook copies off its run.
pub fn resume_context(run: &Run) -> HookResumeContext {
    let recorded = |key: &str| match run.execution_context.get(key) {
        Some(JsonValue::String(version)) => version.clone(),
        _ => String::new(),
    };
    HookResumeContext {
        deployment_id: run.deployment_id.clone(),
        workflow_name: run.workflow_name.clone(),
        encryption_public_key: run.encryption_public_key.clone(),
        run_spec_version: run.spec_version,
        workflow_core_version: recorded("workflowCoreVersion"),
        node_version: recorded("nodeVersion"),
        trace_carrier: match run.execution_context.get("traceCarrier") {
            Some(JsonValue::Object(carrier)) => {
                let mut texts = BTreeMap::new();
                for (key, value) in carrier {
                    if let JsonValue::String(value) = value {
                        texts.insert(key.clone(), value.clone());
                    }
                }
                Some(texts)
            }
            _ => None,
        },
    }
}

/// `ranPurge`: whether a run's data was deleted: it ended with zero
/// retention, or its retention ran out.
pub fn ran_purge(run: &Run, now: Timestamp) -> bool {
    if !run.status.is_terminal() {
        return false;
    }
    attributes::purges_on_finish(&run.attributes) || run.expired_at.is_some_and(|at| at <= now)
}

/// `withRunPayloadsPurged`: a terminal run without its own payloads,
/// expired at `purged_at`.
pub fn run_without_payloads(mut run: Run, purged_at: Timestamp) -> Run {
    run.input = None;
    run.output = None;
    run.error = None;
    if let Some(start_hook) = &mut run.start_hook {
        start_hook.metadata = None;
    }
    run.expired_at = Some(purged_at);
    run
}
