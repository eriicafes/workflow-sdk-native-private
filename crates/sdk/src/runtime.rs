//! The host: executors and the runtime that runs deliveries through the
//! core.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use futures_util::{FutureExt, future::BoxFuture as LocalCall};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use workflow_sdk_rs_core::protocol::entities::Run;
use workflow_sdk_rs_core::protocol::ids::{RunId, StepId};
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::queue::{
    QueueHandlerResult, QueueMeta, QueuePayload, QueueResult,
};
use workflow_sdk_rs_core::protocol::rules::{RulesRecord, RulesWrite};
use workflow_sdk_rs_core::protocol::store::{StoreAnswer, StoreCommit, StoreRequest};
use workflow_sdk_rs_core::protocol::time::{Millis, Timestamp};
use workflow_sdk_rs_core::protocol::worker::{
    Action, Answer, DeliveryOutcome, DeliveryStart, Feed, Host, Job, LogLevel, LogRecord,
    PushedEvent, ReplayResult, RunEnded, RunMemory, StepInvocation, StepOutcome,
};
use workflow_sdk_rs_core::protocol::world::{
    EventBatchResult, EventResult, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_sdk_rs_core::session::Session as Machine;

use crate::error::timestamp;
use crate::registry::Registry;
use crate::run_log::RunLog;
use crate::worlds::{BoxFuture, EventsSubscribeInput, StoreTransaction, World};
use crate::{Error, executor, lifecycle, step, telemetry};

/// The spans of a delivery's steps that returned, with their outcomes, open
/// until the turn that answers their `StepDone`.
type OpenSteps = Arc<Mutex<HashMap<StepId, (telemetry::StepSpan, StepOutcome)>>>;

/// Executes each message a World's queue delivers, as a queue handler.
/// [`Registry`] executes it with the workflows and steps it lists on a
/// [`Runtime`], and [`RemoteExecutor`](crate::worlds::remote::RemoteExecutor) sends
/// it to an app's flow route instead.
///
/// An empty result acknowledges the message, `timeout_seconds` has it
/// delivered again after that many seconds, and an error has the World
/// retry it as its queue retries failures.
pub trait Executor: Send + Sync + 'static {
    /// Executes a message on `runtime`.
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>>;

    /// Fails for an executor that would fail every run, such as a
    /// [`Registry`] that holds no workflows or steps. Opening a World with
    /// one returns the error, and a World's `flow` panics with it.
    fn check(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Panics with the error of `executor`'s [`Executor::check`].
#[cfg(any(
    feature = "local",
    feature = "postgres",
    feature = "remote",
    feature = "vercel"
))]
#[track_caller]
pub(crate) fn assert_checked(executor: &impl Executor) {
    if let Err(error) = executor.check() {
        panic!("{error}");
    }
}

impl std::fmt::Debug for dyn Executor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Executor")
    }
}

impl Executor for Registry {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        Box::pin(runtime.execute(self, message, meta))
    }

    fn check(&self) -> Result<(), Error> {
        if self.is_empty() {
            return Err(Error::new("no workflows or steps are registered"));
        }
        Ok(())
    }
}

impl<E: Executor + ?Sized> Executor for Arc<E> {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        (**self).execute(runtime, message, meta)
    }

    fn check(&self) -> Result<(), Error> {
        (**self).check()
    }
}

/// Executes a World's deliveries through the core: starts the core's
/// session for each and carries out each turn's actions as they come: makes
/// the World calls, replays workflow code, runs step functions on tokio,
/// arms timers and follows the World's push of the run's events, feeding
/// back each answer once it has one. A World builds one and hands it to its
/// [`Executor`].
pub struct Runtime {
    pub(crate) world: Arc<dyn World>,
    /// The keys of the World calls this process made at most once.
    sent_once: Mutex<SentKeys>,
    /// The World answered a write that carried `consumedThrough` without
    /// it, as the SDK's `disableRunAheadLiveOrderFor` records: the
    /// deliveries this process starts after declare no `consumedThrough`.
    live_order_disabled: AtomicBool,
    /// The World recorded an outcome written ahead at a time other than
    /// the `occurredAt` it was sent, as the SDK's `disableRunAheadFor`
    /// records: the deliveries this process starts after run no run-ahead.
    run_ahead_disabled: AtomicBool,
    /// What the process remembers of the World's runs between their
    /// deliveries.
    memories: Mutex<Memories>,
}

impl Runtime {
    /// Returns a runtime of `world`.
    pub fn new(world: impl World) -> Self {
        Self::from_arc(Arc::new(world))
    }

    pub(crate) fn from_arc(world: Arc<dyn World>) -> Self {
        Runtime {
            world,
            sent_once: Mutex::default(),
            live_order_disabled: AtomicBool::new(false),
            run_ahead_disabled: AtomicBool::new(false),
            memories: Mutex::default(),
        }
    }

    /// Executes a message with the workflows and steps `registry` lists,
    /// or answers a health check.
    pub async fn execute(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, Error> {
        handler_result(self.deliver(registry, message, meta).await)
    }

    /// The limits a delivery runs under: no run-ahead once the World
    /// recorded an outcome written ahead at another time.
    fn limits(&self, registry: &Registry) -> workflow_sdk_rs_core::protocol::worker::Limits {
        let mut limits = crate::limits::with_env(&registry.limits);
        if self.run_ahead_disabled.load(Ordering::Relaxed) {
            limits.run_ahead_depth = Some(0);
        }
        limits
    }

    /// The World's capabilities as a delivery declares them: without
    /// `consumedThrough` once the World answered a marked write without
    /// its mark.
    fn capabilities(&self) -> workflow_sdk_rs_core::protocol::world::DeclaredCapabilities {
        let mut capabilities = self.world.capabilities();
        if self.live_order_disabled.load(Ordering::Relaxed) {
            capabilities.consumed_through = false;
        }
        capabilities.into()
    }
}

/// An [`Executor`] with the [`Runtime`] it executes on, as a World holds
/// them. Clones share both.
#[derive(Clone)]
pub struct BoundExecutor {
    executor: Arc<dyn Executor>,
    runtime: Arc<Runtime>,
}

impl BoundExecutor {
    /// Binds `executor` to `runtime`.
    pub fn new(executor: impl Executor, runtime: Runtime) -> Self {
        BoundExecutor {
            executor: Arc::new(executor),
            runtime: Arc::new(runtime),
        }
    }

    /// Executes a message.
    pub async fn execute(
        &self,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, Error> {
        self.executor.execute(&self.runtime, message, meta).await
    }
}

/// What a delivery records as it runs: its spans, the run's log it read
/// and the run ends it wrote.
struct Watch {
    trace: telemetry::DeliveryTrace,
    /// The `workflow.run` span of the workflow the delivery holds.
    run_span: Mutex<Option<telemetry::RunSpan>>,
    log: Mutex<RunLog>,
    /// The run ends the delivery wrote.
    ends: Mutex<Vec<RunEnded>>,
}

impl Watch {
    /// Records what a World call returned.
    fn observe(&self, result: &WorldResult) {
        self.trace.observe(result);
        lock(&self.log).observe(result);
    }

    /// Ends the span of the workflow the delivery holds, with its result
    /// when it returned or failed.
    fn end_workflow(&self, result: Option<&ReplayResult>) {
        if let Some(span) = lock(&self.run_span).take() {
            span.end(result, lock(&self.log).count());
        }
    }
}

/// A delivery's writes as a Store transaction: the reads and commits its
/// session asks of the Store, and the events it committed, which the host
/// observes as it would a World's answer.
struct DeliveryWrite<'a> {
    delivery: &'a Arc<Mutex<Machine>>,
    /// The Store's reads and commits the session asked for, in order.
    asked: VecDeque<Action>,
    /// The turns' other actions, which the delivery carries out after.
    rest: Vec<Action>,
    /// The commit asked for last.
    commit: Option<StoreCommit>,
    observed: Vec<WorldResult>,
    /// The session's refusal of an answer.
    failed: Option<String>,
}

impl StoreTransaction for DeliveryWrite<'_> {
    fn request(&mut self) -> Option<StoreRequest> {
        if self.failed.is_some() {
            return None;
        }
        match self.asked.pop_front()? {
            Action::Read { reads } => Some(StoreRequest::Read { reads }),
            Action::Commit { commit } => {
                self.commit = Some(commit.clone());
                Some(StoreRequest::Commit { commit })
            }
            _ => None,
        }
    }

    fn answer(&mut self, answer: StoreAnswer) {
        match &answer {
            StoreAnswer::Committed => {
                if let Some(commit) = self.commit.take() {
                    self.observed.extend(committed(commit));
                }
            }
            StoreAnswer::Records { records } => {
                for record in records {
                    if let RulesRecord::Events { events } = record
                        && !events.is_empty()
                    {
                        self.observed
                            .push(WorldResult::EventBatch(EventBatchResult {
                                results: Vec::new(),
                                events: events.clone(),
                                has_more: false,
                                allocated: None,
                            }));
                    }
                }
            }
            _ => {}
        }
        let turn = lock(self.delivery).feed(Feed {
            now: now(),
            answers: vec![Answer::Store { answer }],
        });
        match turn {
            Ok(turn) => {
                for action in turn.actions {
                    if matches!(action, Action::Read { .. } | Action::Commit { .. }) {
                        self.asked.push_back(action);
                    } else {
                        self.rest.push(action);
                    }
                }
            }
            Err(error) => self.failed = Some(error.to_string()),
        }
    }
}

/// A commit's events as the answer the host observes: each appended event
/// with the run the commit wrote, by run.
fn committed(commit: StoreCommit) -> Vec<WorldResult> {
    let runs: std::collections::HashMap<RunId, Run> = commit
        .writes
        .iter()
        .filter_map(|write| match write {
            RulesWrite::PutRun { record } => Some((record.run.run_id.clone(), record.run.clone())),
            _ => None,
        })
        .collect();
    commit
        .events
        .into_iter()
        .map(|event| {
            let result = EventResult {
                run: runs.get(&event.run_id).cloned(),
                event: Some(event),
                events: Vec::new(),
                has_more: false,
                cursor: None,
                step: None,
                hook: None,
                wait: None,
                step_created: false,
                allocated: None,
                max_events: None,
                lock_handoffs: Vec::new(),
                lock_tick: None,
            };
            WorldResult::Event(Box::new(result))
        })
        .collect()
}

impl Runtime {
    /// Runs a delivery, then ends its spans, logs the warnings its run's log
    /// calls for and hands the run ends it wrote to the lifecycle hooks.
    async fn deliver(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> DeliveryOutcome {
        let watch = Watch {
            trace: telemetry::DeliveryTrace::start(&message, &meta),
            run_span: Mutex::new(None),
            log: Mutex::default(),
            ends: Mutex::default(),
        };
        let outcome = watch
            .trace
            .instrument(self.drive(registry, message, meta, &watch))
            .await;
        watch.end_workflow(None);
        let ends = std::mem::take(&mut *lock(&watch.ends));
        lifecycle::dispatch(&self.world, ends);
        watch.trace.end(&outcome);
        outcome
    }

    async fn drive(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
        watch: &Watch,
    ) -> DeliveryOutcome {
        let run_id = message
            .invoke()
            .map(|message| message.run_id.clone())
            .unwrap_or_default();
        let orchestrator = message
            .invoke()
            .is_some_and(|message| message.step_id.is_none());
        let ended_early = EndedEarly {
            delivery_count: meta.delivery_count,
            attempt: meta.attempt,
            message_id: meta.message_id.clone(),
            request_id: meta.request_id.clone(),
        };
        let mut entropy = vec![0u8; 32];
        getrandom::fill(&mut entropy).expect("the system has no randomness");
        let features = self.world.features();
        let host = Host {
            environment: self.world.get_environment(),
            capabilities: Some(self.capabilities()),
            spec_version: Some(self.world.spec_version()),
            min_spec_version: Some(crate::worlds::SPEC_VERSION_MIN_SUPPORTED),
            methods: features.methods(),
            max_queue_delay_ms: features.max_queue_delay_ms.map(Millis),
            store: self.world.store().map(|store| store.store_config()),
            registry: registry.protocol(),
        };
        let start = DeliveryStart {
            protocol_version: workflow_sdk_rs_core::PROTOCOL_VERSION,
            message,
            meta,
            now: now(),
            entropy: Payload::from(entropy),
            deployment_id: self.world.get_deployment_id(),
            base_url: self.world.public_url(),
            codec: crate::limits::codec(),
            node_version: String::new(),
            dynamic_workflows: false,
            workflow_vms: vec![workflow_sdk_rs_core::protocol::sandbox::WorkflowVm::Node],
            workflow_vm: None,
            quickjs: None,
            frozen_identity: true,
            state_records: false,
            awaits_runs: false,
            // The SDK's Worlds run in processes with no end of their own.
            runtime_deadline: None,
            limits: self.limits(registry),
            optimizations: crate::limits::optimizations(),
            memory: if orchestrator {
                lock(&self.memories).get(&run_id)
            } else {
                RunMemory::default()
            },
        };
        let (machine, first) = Machine::start(Arc::new(host), start);
        let delivery = Arc::new(Mutex::new(machine));
        let mut actions: VecDeque<Action> = first.actions.into();
        // The World calls and the replay in flight.
        let mut calls: FuturesUnordered<LocalCall<'_, Option<Answer>>> = FuturesUnordered::new();
        // The steps, timers and push send their answers here; dropping the
        // tasks stops the timers and the push.
        let (answer_tx, mut answer_rx) = mpsc::unbounded_channel();
        let mut tasks = JoinSet::new();
        let mut answers = Vec::new();
        // The spans of the steps that returned, open until the turn that
        // answers their `StepDone` sets the attributes the core reports.
        let open_steps: OpenSteps = Arc::default();
        let mut ending: Vec<StepId> = Vec::new();
        // The delivery's workflow, held between its replays and discarded
        // with the delivery.
        let mut workflow: Option<Arc<executor::Workflow>> = None;
        let mut awaiting_run: Vec<StepInvocation> = Vec::new();
        // The reads of the run's log, which the core may cancel.
        let mut reads = HashMap::new();
        let start_step = |invocation| {
            self.spawn_step(
                registry,
                invocation,
                &delivery,
                &watch.trace,
                &open_steps,
                answer_tx.clone(),
            );
        };
        loop {
            while let Some(action) = actions.pop_front() {
                match action {
                    Action::WorldCall { id, call, once } => {
                        let read = matches!(call, WorldCall::EventsList(_));
                        let made = async move {
                            let result = self.call(watch, call, once).await;
                            Some(Answer::WorldResult { id, result })
                        };
                        if read {
                            let (made, cancel) = futures_util::future::abortable(made);
                            reads.insert(id, cancel);
                            calls.push(Box::pin(async move { made.await.ok().flatten() }));
                        } else {
                            calls.push(Box::pin(made));
                        }
                    }
                    Action::CancelCall { id } => {
                        if let Some(cancel) = reads.remove(&id) {
                            cancel.abort();
                        }
                    }
                    action @ (Action::Read { .. } | Action::Commit { .. }) => {
                        let Some(store) = self.world.store() else {
                            return DeliveryOutcome::Retry {
                                message: "the core asked a World without a Store to read"
                                    .to_owned(),
                                error: None,
                            };
                        };
                        let mut tx = DeliveryWrite {
                            delivery: &delivery,
                            asked: VecDeque::from([action]),
                            rest: Vec::new(),
                            commit: None,
                            observed: Vec::new(),
                            failed: None,
                        };
                        store.serve(&mut tx).await;
                        if let Some(error) = tx.failed {
                            return DeliveryOutcome::Retry {
                                message: error,
                                error: None,
                            };
                        }
                        for result in &tx.observed {
                            watch.observe(result);
                        }
                        actions.extend(tx.rest);
                    }
                    Action::Replay { jobs } => {
                        if let Some(Job::StartWorkflow { run, .. }) = jobs.first() {
                            // A fresh replay discards the workflow held before.
                            watch.end_workflow(None);
                            *lock(&watch.run_span) = Some(watch.trace.workflow_run(run));
                        }
                        if let Some(span) = lock(&watch.run_span).as_mut() {
                            span.replayed(jobs.len());
                        }
                        let workflow = workflow
                            .get_or_insert_with(|| {
                                Arc::new(executor::Workflow::new(&self.world, &delivery))
                            })
                            .clone();
                        // The World calls in flight go on while it replays.
                        calls.push(Box::pin(async move {
                            let result = workflow.replay(registry, jobs).await?;
                            if !matches!(result, ReplayResult::Suspended { .. }) {
                                watch.end_workflow(Some(&result));
                            }
                            Some(Answer::Replayed { result })
                        }));
                    }
                    // The SDK declares only the node engine, which the core
                    // replays with jobs.
                    Action::SandboxReplay { engine, .. }
                    | Action::LoadCheckpoint { engine, .. } => {
                        return DeliveryOutcome::Retry {
                            message: format!("the SDK runs no {} engine", engine.name()),
                            error: None,
                        };
                    }
                    // What step code writes to its run needs the run's
                    // `run_started`, so its attempts wait for it.
                    Action::StartStep(invocation) if invocation.awaits_run_start => {
                        awaiting_run.push(invocation);
                    }
                    Action::StartStep(invocation) => start_step(invocation),
                    Action::RunStarted => awaiting_run.drain(..).for_each(&start_step),
                    Action::StepAttributes {
                        step_id,
                        attributes,
                    } => {
                        if let Some((span, _)) = lock(&open_steps).get(&step_id) {
                            span.set_attributes(&attributes);
                        }
                    }
                    Action::Timer { id, at } => {
                        let fired = answer_tx.clone();
                        tasks.spawn(async move {
                            tokio::time::sleep(until_duration(at)).await;
                            let _ = fired.send(Answer::Fired { id });
                        });
                    }
                    Action::Watch { run_id, after_slot } => {
                        tasks.spawn(push(
                            self.world.clone(),
                            EventsSubscribeInput { run_id, after_slot },
                            answer_tx.clone(),
                        ));
                    }
                    Action::Log { records } => {
                        for record in records {
                            log(record);
                        }
                    }
                    Action::Done {
                        outcome,
                        run_ended,
                        lingered,
                        logs,
                        exit_reason,
                        handoff,
                        turbo,
                        turbo_skipped_message_age_ms,
                        disable_run_ahead_live_order,
                        disable_run_ahead,
                        // Only a host that runs a sandboxed engine holds
                        // checkpoints.
                        checkpoint: _,
                        memory,
                        attributes,
                    } => {
                        if let Some(memory) = memory.filter(|_| orchestrator) {
                            lock(&self.memories).set(&run_id, *memory);
                        }
                        for (_, (span, outcome)) in lock(&open_steps).drain() {
                            span.end(&outcome);
                        }
                        if disable_run_ahead_live_order {
                            self.live_order_disabled.store(true, Ordering::Relaxed);
                        }
                        if disable_run_ahead {
                            self.run_ahead_disabled.store(true, Ordering::Relaxed);
                        }
                        for record in logs {
                            log(record);
                        }
                        watch.trace.exit(exit_reason.as_deref(), handoff);
                        if exit_reason.is_some() || handoff {
                            ended_early.log(&run_id, exit_reason.as_deref(), handoff);
                        }
                        if let Some(lingered) = lingered {
                            watch.trace.lingered(&lingered);
                        }
                        watch.trace.attributes(&attributes);
                        if orchestrator {
                            watch.trace.turbo(turbo, turbo_skipped_message_age_ms);
                        }
                        lock(&watch.ends).extend(run_ended);
                        return outcome;
                    }
                }
            }
            for step_id in ending.drain(..) {
                if let Some((span, outcome)) = lock(&open_steps).remove(&step_id) {
                    span.end(&outcome);
                }
            }
            if answers.is_empty() {
                tokio::select! {
                    Some(answer) = calls.next(), if !calls.is_empty() => match answer {
                        Some(answer) => answers.push(answer),
                        None => return thread_ended(),
                    },
                    Some(answer) = answer_rx.recv() => answers.push(answer),
                }
            }
            // Everything else already answered goes in the same feed.
            while let Some(Some(answer)) = calls.next().now_or_never() {
                match answer {
                    Some(answer) => answers.push(answer),
                    None => return thread_ended(),
                }
            }
            while let Ok(answer) = answer_rx.try_recv() {
                answers.push(answer);
            }
            ending.extend(answers.iter().filter_map(|answer| match answer {
                Answer::StepDone { step_id, .. } => Some(step_id.clone()),
                _ => None,
            }));
            let fed = lock(&delivery).feed(Feed {
                now: now(),
                answers: std::mem::take(&mut answers),
            });
            match fed {
                Ok(turn) => actions.extend(turn.actions),
                Err(error) => {
                    return DeliveryOutcome::Retry {
                        message: error.to_string(),
                        error: None,
                    };
                }
            }
        }
    }

    fn spawn_step(
        &self,
        registry: &Registry,
        invocation: StepInvocation,
        delivery: &Arc<Mutex<Machine>>,
        trace: &telemetry::DeliveryTrace,
        open_steps: &OpenSteps,
        answers: mpsc::UnboundedSender<Answer>,
    ) {
        let step_id = invocation.step_id.clone();
        let Some(entry) = registry.step_entry(&invocation.step_name) else {
            // The core checks the registry first, so this only happens when
            // it changed under the delivery. The step fails as the Workflow
            // SDK fails it: with a `FatalError` of its
            // `StepNotRegisteredError`'s text.
            let error = crate::FatalError::msg(format!(
                "Step \"{}\" is not registered in the current deployment. This usually indicates a build or bundling issue that caused the step to not be included in the deployment.",
                invocation.step_name
            ));
            let error = crate::Error::from(error);
            let _ = answers.send(Answer::StepDone {
                step_id,
                outcome: StepOutcome::Failed {
                    error: executor::encoded(error.to_devalue()),
                    message: error.to_string(),
                    fatal: true,
                    retry_after_ms: None,
                    aborted: false,
                },
                code_started_at: None,
                wrote_to_run: false,
            });
            return;
        };
        self.world.record_step_execution(&step_id.0);
        let world = self.world.clone();
        let delivery = delivery.clone();
        let span = trace.step(&invocation);
        let open_steps = open_steps.clone();
        tokio::spawn(async move {
            let attempt = span
                .instrument(step::run(entry, invocation, world, delivery))
                .await;
            lock(&open_steps).insert(step_id.clone(), (span, attempt.outcome.clone()));
            let _ = answers.send(Answer::StepDone {
                step_id,
                outcome: attempt.outcome,
                code_started_at: Some(attempt.code_started),
                wrote_to_run: attempt.wrote_to_run,
            });
        });
    }

    /// Makes a World call of a delivery in its span: the run messages it
    /// queues carry the delivery's trace context, and the delivery records
    /// what it returned.
    async fn call(
        &self,
        watch: &Watch,
        mut call: WorldCall,
        once: Option<String>,
    ) -> Result<WorldResult, WorldError> {
        watch.trace.prepare(&mut call);
        let span = watch.trace.call(&call);
        let result = span.instrument(self.call_world(call, once)).await;
        span.end(&result);
        if let Ok(result) = &result {
            watch.observe(result);
        }
        result
    }

    /// Makes a World call, at most once per process for a call the core
    /// keys: the World answers a repeat as queued, as the Workflow SDK's
    /// `sendNearDueTimerOnce` skips a timer it sent.
    async fn call_world(
        &self,
        call: WorldCall,
        once: Option<String>,
    ) -> Result<WorldResult, WorldError> {
        if let Some(key) = &once
            && !lock(&self.sent_once).add(key)
        {
            return Ok(WorldResult::Queued(QueueResult::default()));
        }
        let result = crate::worlds::call(&*self.world, call)
            .await
            .map_err(contract_error);
        if let (Some(key), Err(_)) = (&once, &result) {
            lock(&self.sent_once).remove(key);
        }
        result
    }
}

/// Names an answer the World's client couldn't read as the core knows it:
/// the World answered, so the call isn't retried.
fn contract_error(error: WorldError) -> WorldError {
    match error.sentinel.as_str() {
        "PARSE_ERROR" | "SCHEMA_VALIDATION" => WorldError {
            code: WorldErrorCode::InvalidArgument,
            sentinel: "world_contract".to_owned(),
            ..error
        },
        _ => error,
    }
}

/// The outcome of a delivery whose workflow's thread ended without a
/// replay's result.
fn thread_ended() -> DeliveryOutcome {
    DeliveryOutcome::Retry {
        message: "the workflow's thread ended".to_owned(),
        error: None,
    }
}

/// Follows the World's push of a run's events, `events.subscribe`, and
/// sends the core what it pushes and whether it is up.
async fn push(
    world: Arc<dyn World>,
    input: EventsSubscribeInput,
    answers: mpsc::UnboundedSender<Answer>,
) {
    let run_id = input.run_id.clone();
    let mut feed = match world.events().subscribe(input).await {
        Ok(Some(feed)) => feed,
        Ok(None) => {
            let _ = answers.send(Answer::Watched { live: false });
            return;
        }
        Err(error) => {
            tracing::debug!(run_id = %run_id, error = %error.message, "live event feed unavailable, polling only");
            let _ = answers.send(Answer::Watched { live: false });
            return;
        }
    };
    let _ = answers.send(Answer::Watched { live: true });
    let error = loop {
        match feed.next().await {
            Some(Ok(event)) => {
                let _ = answers.send(Answer::Events {
                    events: vec![PushedEvent {
                        event_id: event.event_id,
                        event_type: event.kind.event_type().as_str().to_owned(),
                        correlation_id: event.correlation_id,
                    }],
                });
            }
            Some(Err(error)) => break Some(error),
            None => break None,
        }
    };
    match error {
        Some(error) => {
            tracing::debug!(run_id = %run_id, error = %error.message, "live event feed stopped, polling only")
        }
        None => tracing::debug!(run_id = %run_id, "live event feed stopped, polling only"),
    }
    let _ = answers.send(Answer::Watched { live: false });
}

/// What the process remembers of a World's runs between their deliveries,
/// as the core hands it back, forgetting the least recently used run past
/// [`Memories::LIMIT`].
#[derive(Default)]
struct Memories {
    runs: HashMap<RunId, (u64, RunMemory)>,
    /// The runs by when each was last used, on the clock `used`.
    order: BTreeMap<u64, RunId>,
    used: u64,
}

impl Memories {
    /// The most runs remembered, the `MAX_ENTRIES` of the Workflow SDK's
    /// consumed positions.
    const LIMIT: usize = 10_000;

    /// What the process remembers of `run_id`, marking it the most
    /// recently used.
    fn get(&mut self, run_id: &RunId) -> RunMemory {
        let Some((at, memory)) = self.runs.get_mut(run_id) else {
            return RunMemory::default();
        };
        self.used += 1;
        if let Some(run) = self.order.remove(at) {
            self.order.insert(self.used, run);
        }
        *at = self.used;
        memory.clone()
    }

    /// Keeps `memory` as what the process remembers of `run_id`; an empty
    /// one forgets the run.
    fn set(&mut self, run_id: &RunId, memory: RunMemory) {
        if let Some((at, _)) = self.runs.remove(run_id) {
            self.order.remove(&at);
        }
        if memory.is_empty() {
            return;
        }
        self.used += 1;
        self.runs.insert(run_id.clone(), (self.used, memory));
        self.order.insert(self.used, run_id.clone());
        if self.runs.len() > Self::LIMIT
            && let Some((_, oldest)) = self.order.pop_first()
        {
            self.runs.remove(&oldest);
        }
    }
}

/// A set of the newest keys, bounded as the core asks for its keyed calls.
#[derive(Default)]
struct SentKeys {
    keys: HashSet<String>,
    order: VecDeque<String>,
}

impl SentKeys {
    const LIMIT: usize = 10_000;

    fn add(&mut self, key: &str) -> bool {
        if !self.keys.insert(key.to_owned()) {
            return false;
        }
        self.order.push_back(key.to_owned());
        while self.keys.len() > Self::LIMIT {
            if let Some(oldest) = self.order.pop_front() {
                self.keys.remove(&oldest);
            }
        }
        true
    }

    fn remove(&mut self, key: &str) {
        self.keys.remove(key);
    }
}

/// The system time, which follows a paused Tokio clock with the `testing`
/// feature.
pub(crate) fn now() -> Timestamp {
    timestamp(crate::clock::system_now())
}

fn until_duration(until: Timestamp) -> Duration {
    Duration::from_millis(until.0.saturating_sub(now().0).max(0) as u64)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Logs a record a delivery reports, as the Workflow SDK's runtime logger
/// does: a record with a key only once per process, and its attributes as
/// one JSON field.
fn log(record: LogRecord) {
    if let Some(key) = record.once
        && !warned(key)
    {
        return;
    }
    let attributes = serde_json::to_string(&record.attributes).unwrap_or_default();
    match record.level {
        LogLevel::Debug => tracing::debug!(attributes = %attributes, "{}", record.message),
        LogLevel::Info => tracing::info!(attributes = %attributes, "{}", record.message),
        LogLevel::Warn => tracing::warn!(attributes = %attributes, "{}", record.message),
        LogLevel::Error => tracing::error!(attributes = %attributes, "{}", record.message),
    }
}

/// The most warnings remembered as logged before the memory is cleared, as
/// the Workflow SDK's `MAX_WARNED_KEYS`.
const MAX_WARNED_KEYS: usize = 10_000;

/// Records the warning of `key` as logged, and reports whether this process
/// had not logged it before.
fn warned(key: String) -> bool {
    static WARNED: Mutex<Option<std::collections::HashSet<String>>> = Mutex::new(None);
    let mut warned = lock(&WARNED);
    let warned = warned.get_or_insert_with(Default::default);
    if warned.contains(&key) {
        return false;
    }
    if warned.len() >= MAX_WARNED_KEYS {
        warned.clear();
    }
    warned.insert(key)
}

/// What the debug record of a delivery that ended early carries about its
/// message, as the SDK's `runSpec9Delivery` logs it.
struct EndedEarly {
    delivery_count: u32,
    attempt: u32,
    message_id: String,
    request_id: Option<String>,
}

impl EndedEarly {
    /// Logs why the delivery ended early and whether it handed its run on.
    fn log(&self, run_id: &RunId, exit: Option<&str>, handoff: bool) {
        tracing::debug!(
            workflow_run_id = %run_id,
            exit,
            handoff,
            delivery_count = self.delivery_count,
            attempt = self.attempt,
            message_id = %self.message_id,
            request_id = self.request_id.as_deref(),
            "Spec 9 delivery ended early"
        );
    }
}

/// What a queue handler returns for a delivery's outcome. A delivery
/// retried for a failed World call returns the World's error, as the SDK
/// rethrows the error its World threw: a World's error is the protocol's,
/// which the core hands back as the World returned it.
fn handler_result(outcome: DeliveryOutcome) -> Result<QueueHandlerResult, Error> {
    match outcome {
        DeliveryOutcome::Ack => Ok(QueueHandlerResult::default()),
        DeliveryOutcome::Redeliver { after } => Ok(QueueHandlerResult {
            timeout_seconds: Some(after.0 as f64 / 1000.0),
        }),
        DeliveryOutcome::Retry {
            error: Some(error), ..
        } => Err(crate::client::world_failure(*error)),
        DeliveryOutcome::Retry { message, .. } => Err(Error::new(message)),
    }
}

#[cfg(test)]
mod tests {
    use workflow_sdk_rs_core::protocol::ids::RunId;
    use workflow_sdk_rs_core::protocol::world::WorldErrorCode;

    use super::*;

    #[test]
    fn a_delivery_retried_for_a_world_call_returns_the_worlds_error() {
        let error = WorldError {
            code: WorldErrorCode::Conflict,
            message: "the token is taken".to_owned(),
            sentinel: "hook_conflict".to_owned(),
            conflicting_run_id: Some(RunId::from("wrun_other")),
            token: Some("tok".into()),
            claimed_by_hook_id: None,
            retry_after: None,
            step_id: None,
            name: None,
            retry_at: None,
            lock_tick: None,
            lock_handoffs: Vec::new(),
            seq: None,
            seq_in_band: None,
            status: None,
        };
        let failed = handler_result(DeliveryOutcome::Retry {
            message: "hooks.create failed: the token is taken".to_owned(),
            error: Some(Box::new(error)),
        })
        .unwrap_err();
        assert_eq!(failed.message(), "the token is taken");
        let conflict = failed.downcast_ref::<crate::HookConflictError>().unwrap();
        assert_eq!(conflict.token, "tok");
        assert_eq!(conflict.conflicting_run_id.as_deref(), Some("wrun_other"));

        let failed = handler_result(DeliveryOutcome::Retry {
            message: "the workflow's thread ended".to_owned(),
            error: None,
        })
        .unwrap_err();
        assert_eq!(failed.message(), "the workflow's thread ended");
    }
}
