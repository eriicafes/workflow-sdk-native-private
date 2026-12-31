//! The machine that executes one delivery.
//!
//! A `Delivery` runs one of the delivery machines (an orchestrator, a step
//! or a lock tick delivery) one `Action` at a time. It does no I/O and
//! keeps no clock: the [`Session`](crate::session::Session) that holds it
//! turns its actions into the protocol's turns, answers them from the
//! host's feeds, and tells it when its waits are over.

use crate::hash::HashSet;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use crate::aside::ParentNotice;
use crate::envelope::{self, Encryption, Entropy, RunKeys};
use crate::lock_tick::LockTickDelivery;
use crate::orchestrator::OrchestratorDelivery;
use crate::protocol::entities::Run;
use crate::protocol::event::{Event, EventKind, EventType};
use crate::protocol::ids::{RunId, StepId};
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::pure::Codec;
use crate::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, RunDispatchContext, WORKFLOW_QUEUE_PREFIX,
    WorkflowInvokePayload, queue_prefix, queue_workflow_name, workflow_queue_name,
};
use crate::protocol::sandbox::{
    CheckpointDone, CheckpointLoad, CheckpointSource, SandboxResult, WorkflowVm,
};
use crate::protocol::status::Status;
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::{
    ActionId, Command, CommandReply, DeliveryOutcome, DeliveryStart, Host, Job, LingerTimes,
    LogLevel, LogRecord, ReplayResult, RunEnded, RunInfo, RunMemory, StepCommand, StepInvocation,
    StepOutcome,
};
use crate::protocol::world::{EventResult, WorldCall, WorldError, WorldResult};
use crate::resend::{self, Attempt, Resend};
use crate::step::StepDelivery;

/// A World call of the delivery, and its result once answered.
type CallState = (ActionId, WorldCall, Option<Result<WorldResult, WorldError>>);

/// One delivery's machine.
pub(crate) struct Delivery {
    now: Timestamp,
    machine: Machine,
    action: Action,
    /// The notice for the workflow that started the delivery's run, once
    /// the delivery wrote the run's end.
    parent_notice: Option<ParentNotice>,
    /// The runs whose end the delivery wrote.
    run_ended: Vec<RunEnded>,
    /// How long the orchestrator lingered.
    lingered: Option<LingerTimes>,
    /// Whether the orchestrator took the turbo path, and the age of a first
    /// message too old for it.
    turbo: (bool, Option<u64>),
    /// The records the orchestrator reports for the host to log.
    logs: Vec<LogRecord>,
    /// Why the orchestrator ended early or restarted in place, and whether
    /// it handed its run to the next delivery.
    exit: (Option<String>, bool),
    /// Whether the World answered a marked write without its mark.
    disable_live_order: bool,
    /// Whether the World recorded an outcome written ahead at another time.
    disable_run_ahead: bool,
    /// What the host does with the run's checkpoints as the delivery ends.
    checkpoint: Option<CheckpointDone>,
    /// What the process remembers of the orchestrator's run from now on.
    memory: Option<RunMemory>,
    /// The attributes of the delivery's span the orchestrator adds.
    attributes: BTreeMap<String, JsonValue>,
    /// The ID the next World call or timer of the delivery takes.
    next_id: u32,
    /// The timer of the deadline of the orchestrator's read in flight.
    deadline: Option<ActionId>,
    /// The World calls of a read whose deadline passed, whose answers are
    /// dropped.
    abandoned: HashSet<ActionId>,
    /// The World calls of the current [`Action::Effects`], and their
    /// results once answered.
    effects: Vec<CallState>,
    /// The step messages on their way beside the running steps, each call
    /// with the step of each of its messages.
    beside: Vec<(ActionId, Vec<Option<StepId>>)>,
    /// The run-ahead write on the wire, which the machine doesn't wait on.
    background: Option<(ActionId, WorldCall)>,
    /// The in-band writes that wait to be sent again.
    resends: Vec<Resend>,
    /// The writes sent again that the World has not answered.
    resent: Vec<(ActionId, Attempt)>,
    /// What the machine asked for that waits until the run-ahead writes are
    /// answered.
    held: Option<Held>,
    /// The read of the log's tail that goes on beside the writes of the
    /// outcomes that returned since.
    reading: Option<Reading>,
    /// The steps the host runs for the machine.
    running: Vec<StepInvocation>,
    /// What the delivery asks of the host since the session last took it.
    asked: Vec<Asked>,
}

/// A World call set aside while the machine does something else.
struct Reading {
    id: ActionId,
    call: WorldCall,
    /// The World's answer, once it came.
    result: Option<Result<WorldResult, WorldError>>,
    /// Its deadline passed.
    late: bool,
}

/// What waits behind the run-ahead writes.
enum Held {
    /// World calls that write in-band or read the log.
    Calls(Vec<WorldCall>),
    /// The delivery's end.
    Done(DeliveryOutcome),
}

/// Something new the delivery asks of the host.
pub(crate) enum Asked {
    /// A World call.
    Call(ActionId, WorldCall),
    /// A replay of the workflow.
    Replay(Vec<Job>),
    /// A replay of the workflow on a sandboxed engine.
    SandboxReplay(Box<SandboxAsk>),
    /// The load of a run's stored checkpoint.
    LoadCheckpoint(WorkflowVm, Box<Run>),
    /// A step to start.
    Step(StepInvocation),
    /// The World answered the run's `run_started`.
    RunStarted,
    /// A World call to cancel.
    Cancel(ActionId),
    /// Records to log.
    Log(Vec<LogRecord>),
    /// A timer: the deadline of a read the orchestrator makes.
    Timer(ActionId, Timestamp),
}

/// A message the session cannot accept in the delivery's state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtocolError(pub String);

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "worker protocol: {}", self.0)
    }
}

impl std::error::Error for ProtocolError {}

/// What a delivery's machine waits on next.
pub(crate) enum Action {
    /// World calls, made at once; the machine takes their results together.
    Effects(Vec<WorldCall>),
    /// A replay of the workflow with these jobs.
    Replay(Vec<Job>),
    /// A replay of the workflow on a sandboxed engine.
    SandboxReplay(Box<SandboxAsk>),
    /// The load of the run's stored checkpoint on its sandboxed engine.
    LoadCheckpoint(WorkflowVm),
    /// The steps it started, and those running, until one returns or, when
    /// set, until the time passes or another writer appends to the run's
    /// log.
    AwaitSteps {
        start: Vec<StepInvocation>,
        until: Option<Timestamp>,
    },
    /// The time, or another writer's event.
    Wait(Timestamp),
    /// A linger with nothing left to run: the time, another writer's event,
    /// or the World's push of the run's events going down.
    Linger(Timestamp),
    Done(DeliveryOutcome),
    /// The answers to the orchestrator's run-ahead writes.
    Settle,
    /// Go on with the read of the log's tail that is out.
    ReadOn,
    /// World calls, as [`Action::Effects`], with steps the host starts
    /// beside them. The machine takes the calls' results first, and the
    /// steps' completions once it next awaits steps.
    EffectsAndSteps {
        calls: Vec<WorldCall>,
        start: Vec<StepInvocation>,
    },
}

/// A replay on a sandboxed engine, as
/// [`crate::protocol::worker::Action::SandboxReplay`] asks for it.
#[derive(Clone)]
pub(crate) struct SandboxAsk {
    pub(crate) engine: WorkflowVm,
    pub(crate) run: Option<Box<Run>>,
    pub(crate) restore: Option<CheckpointSource>,
    pub(crate) tail_load: bool,
    pub(crate) events: Vec<Event>,
}

/// A step attempt that returned.
pub(crate) struct StepCompletion {
    pub(crate) step_id: StepId,
    pub(crate) outcome: StepOutcome,
    /// The attempt wrote to its own run.
    pub(crate) wrote_to_run: bool,
}

enum Machine {
    Step(Box<StepDelivery>),
    Orchestrator(Box<OrchestratorDelivery>),
    LockTick(Box<LockTickDelivery>),
    Done,
}

/// What a delivery starts from: its message, and the host it runs on.
pub(crate) struct Start {
    pub(crate) host: Arc<Host>,
    pub(crate) delivery: DeliveryStart,
}

impl Start {
    /// Whether the host keeps the run's state on every engine
    /// ([`DeliveryStart::state_records`]): only one that waits for child runs
    /// itself, as the core reads the outputs of the steps it waits with.
    pub(crate) fn host_keeps_state(&self) -> bool {
        self.state_records && self.awaits_runs
    }
}

impl std::ops::Deref for Start {
    type Target = DeliveryStart;

    fn deref(&self) -> &DeliveryStart {
        &self.delivery
    }
}

impl std::ops::DerefMut for Start {
    fn deref_mut(&mut self) -> &mut DeliveryStart {
        &mut self.delivery
    }
}

impl Delivery {
    /// Starts the machine for a delivery.
    pub(crate) fn start(start: Start) -> Self {
        let now = start.now;
        let refusal = cross_environment(&start);
        let (machine, action) = if start.protocol_version != crate::PROTOCOL_VERSION {
            let message = format!(
                "the host speaks worker protocol {}, the core {}",
                start.protocol_version,
                crate::PROTOCOL_VERSION
            );
            (Machine::Done, retry(message))
        } else if refusal.is_some() {
            (Machine::Done, Action::Done(DeliveryOutcome::Ack))
        } else {
            match start.message.clone() {
                QueuePayload::LockTick(tick) => {
                    let (machine, action) = LockTickDelivery::start(start, tick);
                    (Machine::LockTick(Box::new(machine)), action)
                }
                // The session's aside answers a health check.
                QueuePayload::HealthCheck(_) => (Machine::Done, Action::Done(DeliveryOutcome::Ack)),
                QueuePayload::Invoke(message) if message.step_id.is_none() => {
                    match OrchestratorDelivery::start(start, *message) {
                        Ok((machine, action)) => (Machine::Orchestrator(Box::new(machine)), action),
                        Err(message) => (Machine::Done, retry(message)),
                    }
                }
                QueuePayload::Invoke(message) => match StepDelivery::start(start, *message) {
                    Ok((machine, action)) => (Machine::Step(Box::new(machine)), action),
                    Err(message) => (Machine::Done, retry(message)),
                },
            }
        };
        let mut delivery = Delivery {
            now,
            machine,
            action: Action::Done(DeliveryOutcome::Ack),
            parent_notice: None,
            run_ended: Vec::new(),
            lingered: None,
            turbo: (false, None),
            logs: refusal.into_iter().collect(),
            exit: (None, false),
            disable_live_order: false,
            disable_run_ahead: false,
            checkpoint: None,
            memory: None,
            attributes: BTreeMap::new(),
            next_id: 1,
            deadline: None,
            abandoned: HashSet::default(),
            effects: Vec::new(),
            background: None,
            beside: Vec::new(),
            resends: Vec::new(),
            resent: Vec::new(),
            held: None,
            reading: None,
            running: Vec::new(),
            asked: Vec::new(),
        };
        delivery.enter(action);
        delivery
    }

    /// What the machine waits on.
    pub(crate) fn action(&self) -> &Action {
        &self.action
    }

    /// Takes what the delivery asked of the host since the last take.
    pub(crate) fn take_asked(&mut self) -> Vec<Asked> {
        if let Machine::Orchestrator(orchestrator) = &mut self.machine
            && orchestrator.take_run_started()
        {
            // The steps asked for with it start after it, and await nothing:
            // the host has already let go of the ones that did.
            for invocation in &mut self.running {
                invocation.awaits_run_start = false;
            }
            for asked in &mut self.asked {
                if let Asked::Step(invocation) = asked {
                    invocation.awaits_run_start = false;
                }
            }
            self.asked.insert(0, Asked::RunStarted);
        }
        self.send_beside();
        self.send_background();
        if let Machine::Orchestrator(orchestrator) = &mut self.machine
            && let records = orchestrator.take_live_logs()
            && !records.is_empty()
        {
            self.asked.push(Asked::Log(records));
        }
        std::mem::take(&mut self.asked)
    }

    /// The delivery's outcome, once it ended.
    pub(crate) fn done(&self) -> Option<&DeliveryOutcome> {
        match &self.action {
            Action::Done(outcome) => Some(outcome),
            _ => None,
        }
    }

    /// Takes the notice for the workflow that started the delivery's run.
    pub(crate) fn take_parent_notice(&mut self) -> Option<ParentNotice> {
        self.parent_notice.take()
    }

    /// Takes what the delivery's end reports to the host.
    pub(crate) fn take_report(&mut self) -> Report {
        Report {
            run_ended: std::mem::take(&mut self.run_ended),
            lingered: self.lingered.take(),
            turbo: self.turbo.0,
            turbo_skipped_message_age_ms: self.turbo.1,
            logs: std::mem::take(&mut self.logs),
            exit_reason: self.exit.0.take(),
            handoff: self.exit.1,
            disable_run_ahead_live_order: self.disable_live_order,
            disable_run_ahead: self.disable_run_ahead,
            checkpoint: self.checkpoint.take(),
            memory: self.memory.take(),
            attributes: std::mem::take(&mut self.attributes),
        }
    }

    /// The run whose log an orchestrator delivery watches.
    pub(crate) fn watched_run(&self) -> Option<&RunId> {
        match &self.machine {
            Machine::Orchestrator(orchestrator) => Some(orchestrator.run_id()),
            _ => None,
        }
    }

    /// Takes a new ID for a World call or a timer.
    pub(crate) fn new_id(&mut self) -> ActionId {
        let id = ActionId(self.next_id);
        self.next_id += 1;
        id
    }

    /// Adds a record an orchestrator delivery reports for the host to log.
    pub(crate) fn log(&mut self, record: LogRecord) {
        if let Machine::Orchestrator(orchestrator) = &mut self.machine {
            orchestrator.log(record);
        }
    }

    /// Reports whether `id` is a World call of a read whose deadline
    /// passed, whose answer is dropped.
    pub(crate) fn abandoned(&self, id: ActionId) -> bool {
        self.abandoned.contains(&id)
    }

    /// Reports whether `id` is the timer of the deadline of the
    /// orchestrator's read.
    pub(crate) fn owns_deadline(&self, id: ActionId) -> bool {
        self.deadline == Some(id)
    }

    /// Takes the passing of the deadline of the orchestrator's read: when
    /// the read is still in flight, its calls are abandoned and the
    /// orchestrator reads again or gives up.
    pub(crate) fn deadline_passed(&mut self, now: Timestamp) {
        self.now = self.now.max(now);
        self.deadline = None;
        if let Some(reading) = &mut self.reading {
            reading.late = true;
            return;
        }
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            return;
        };
        if self.effects.is_empty() {
            return;
        }
        let Some(action) = orchestrator.read_timed_out() else {
            return;
        };
        for (id, _, _) in self.effects.drain(..) {
            self.abandoned.insert(id);
            self.asked.push(Asked::Cancel(id));
        }
        self.enter(action);
    }

    /// Reports whether `id` is a World call the delivery waits on.
    pub(crate) fn awaits_call(&self, id: ActionId) -> bool {
        self.background
            .as_ref()
            .is_some_and(|(call, _)| *call == id)
            || self.beside.iter().any(|(call, _)| *call == id)
            || self
                .reading
                .as_ref()
                .is_some_and(|reading| reading.id == id && reading.result.is_none())
            || self
                .effects
                .iter()
                .any(|(effect, _, result)| *effect == id && result.is_none())
    }

    /// Reports whether the host runs `step_id` for the machine.
    pub(crate) fn runs_step(&self, step_id: &StepId) -> bool {
        self.running
            .iter()
            .any(|invocation| &invocation.step_id == step_id)
    }

    /// Tells an orchestrator of the events the World pushed.
    pub(crate) fn pushed(&mut self, events: &[crate::protocol::worker::PushedEvent]) {
        if let Machine::Orchestrator(orchestrator) = &mut self.machine {
            for event in events {
                orchestrator.observe_event(
                    &event.event_id,
                    &event.event_type,
                    &event.correlation_id,
                );
            }
        }
    }

    /// Tells an orchestrator how many of its inline attempts returned
    /// that it has not taken yet.
    pub(crate) fn steps_returned(&mut self, count: usize) {
        if let Machine::Orchestrator(orchestrator) = &mut self.machine {
            orchestrator.returned_waiting = count;
        }
    }

    /// Tells an orchestrator that its inline attempt of `step_id` returned
    /// at `now`.
    pub(crate) fn step_returned(&mut self, now: Timestamp, step_id: &StepId) {
        if let Machine::Orchestrator(orchestrator) = &mut self.machine {
            orchestrator.attempt_returned(now, step_id);
        }
    }

    /// Answers one of the delivery's World calls. Once every call of the
    /// current effects is answered, the machine takes their results.
    pub(crate) fn world_result(
        &mut self,
        now: Timestamp,
        id: ActionId,
        result: Result<WorldResult, WorldError>,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let Some(result) = self.send_again(id, result) else {
            return Ok(());
        };
        self.take_result(id, result)
    }

    /// Takes the final result of a World call.
    fn take_result(
        &mut self,
        id: ActionId,
        result: Result<WorldResult, WorldError>,
    ) -> Result<(), ProtocolError> {
        if let Some((_, call)) = self.background.take_if(|(call, _)| *call == id) {
            self.background_result(&call, result);
            return Ok(());
        }
        if let Some(at) = self.beside.iter().position(|(call, _)| *call == id) {
            let (_, steps) = self.beside.swap_remove(at);
            if let Machine::Orchestrator(orchestrator) = &mut self.machine {
                orchestrator.sent_beside(steps, result);
            }
            self.settled();
            return Ok(());
        }
        if let Some(reading) = self.reading.as_mut().filter(|reading| reading.id == id) {
            reading.result = Some(answered(self.now, &reading.call, result));
            return Ok(());
        }
        let Some(slot) = self
            .effects
            .iter_mut()
            .find(|(effect, _, result)| *effect == id && result.is_none())
        else {
            return Err(ProtocolError(format!(
                "no World call {} is outstanding",
                id.0
            )));
        };
        let result = answered(self.now, &slot.1, result);
        if let Ok(result) = &result {
            self.run_ended.extend(run_ends(
                &slot.1,
                result,
                delivery_workflow_name(&self.machine),
            ));
        }
        slot.2 = Some(result);
        self.effects_answered();
        Ok(())
    }

    /// Hands the machine the results of the current effects once every one
    /// is answered.
    fn effects_answered(&mut self) {
        if self.effects.iter().any(|(_, _, result)| result.is_none()) {
            return;
        }
        let results = self
            .effects
            .drain(..)
            .map(|(_, _, result)| result.expect("every effect is answered"))
            .collect();
        let now = self.now;
        // A run-ahead that stopped meanwhile takes the delivery over.
        if let Machine::Orchestrator(orchestrator) = &mut self.machine
            && let Some(action) = orchestrator.run_ahead_failed(now)
        {
            return self.enter(action);
        }
        let action = match &mut self.machine {
            Machine::Step(step) => step.on_effects(now, results),
            Machine::Orchestrator(orchestrator) => orchestrator.on_effects(now, results),
            Machine::LockTick(tick) => tick.on_effects(now, results),
            Machine::Done => unreachable!("a done machine asks for no effects"),
        };
        self.enter(action);
    }

    /// Has an in-band write of an orchestrator the World failed without an
    /// answer sent again after a delay. Returns the result otherwise.
    fn send_again(
        &mut self,
        id: ActionId,
        result: Result<WorldResult, WorldError>,
    ) -> Option<Result<WorldResult, WorldError>> {
        let before = self
            .resent
            .iter()
            .position(|(resent, _)| *resent == id)
            .map(|at| self.resent.swap_remove(at).1);
        let now = self.now;
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            return Some(result);
        };
        let error = match result {
            Ok(result) => {
                if let Some(before) = before {
                    orchestrator.write_recovered(now, before);
                }
                return Some(Ok(result));
            }
            Err(error) => error,
        };
        let ahead = self.background.as_ref().filter(|(call, _)| *call == id);
        let background = ahead.is_some();
        let call = ahead
            .map(|(_, call)| call)
            .or_else(|| {
                let mut effects = self.effects.iter();
                effects
                    .find(|(effect, _, _)| *effect == id)
                    .map(|(_, call, _)| call)
            })
            .filter(|call| resend::in_band(call))
            .cloned();
        let Some(call) = call else {
            return Some(Err(error));
        };
        let attempt = Attempt {
            failed: before.map_or(0, |before| before.failed) + 1,
            first_failure: before.map_or(now, |before| before.first_failure),
        };
        let Some(delay) = orchestrator.write_failed_unanswered(now, &error, attempt) else {
            return Some(Err(error));
        };
        let timer = self.new_id();
        self.readdress(id, timer);
        self.asked
            .push(Asked::Timer(timer, Timestamp(now.0 + delay)));
        self.resends.push(Resend {
            timer,
            call,
            background,
            attempt,
            error,
        });
        None
    }

    /// Gives the write `from` waits for the ID `to`.
    fn readdress(&mut self, from: ActionId, to: ActionId) {
        let background = self.background.iter_mut().map(|(id, _)| id);
        let effects = self.effects.iter_mut().map(|(id, _, _)| id);
        for id in background.chain(effects) {
            if *id == from {
                *id = to;
            }
        }
    }

    /// Reports whether `id` is the timer of a write to send again.
    pub(crate) fn owns_resend(&self, id: ActionId) -> bool {
        self.resends.iter().any(|resend| resend.timer == id)
    }

    /// Sends the write whose timer `timer` fired again, unless it is too
    /// late for it.
    pub(crate) fn resend(&mut self, now: Timestamp, timer: ActionId) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let at = self
            .resends
            .iter()
            .position(|resend| resend.timer == timer)
            .expect("a write waits on its timer");
        let resend = self.resends.swap_remove(at);
        let deadline = match &self.machine {
            Machine::Orchestrator(orchestrator) => orchestrator.resend_deadline(),
            _ => None,
        };
        if !resend::may_send(self.now.0, resend.attempt, deadline) {
            return self.take_result(timer, Err(resend.error));
        }
        let id = self.new_id();
        self.readdress(timer, id);
        self.resent.push((id, resend.attempt));
        let ask = Asked::Call(id, resend.call);
        if resend.background {
            self.asked.insert(0, ask);
        } else {
            self.asked.push(ask);
        }
        Ok(())
    }

    /// Reports whether the delivery decides nothing more until the writes
    /// behind one the World failed are answered.
    pub(crate) fn drains_writes(&mut self) -> bool {
        let now = self.now;
        match &mut self.machine {
            Machine::Orchestrator(orchestrator) => orchestrator.drains_writes(now),
            _ => false,
        }
    }

    /// Reports whether `event` is one of the delivery's own writes, which
    /// the World pushed before it answered it.
    pub(crate) fn awaits_own(&self, event: &crate::protocol::worker::PushedEvent) -> bool {
        match &self.machine {
            Machine::Orchestrator(orchestrator) => orchestrator.awaits_own(event),
            _ => false,
        }
    }

    /// Reports whether the World call `id` is a run-ahead write, which the
    /// delivery doesn't wait on.
    pub(crate) fn runs_beside(&self, id: ActionId) -> bool {
        self.background
            .as_ref()
            .is_some_and(|(call, _)| *call == id)
    }

    /// Puts the orchestrator's next run-ahead write on the wire, before what
    /// it asked for since: one is at a time.
    fn send_background(&mut self) {
        if self.background.is_some() {
            return;
        }
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            return;
        };
        if let Some(call) = orchestrator.next_background() {
            let id = self.new_id();
            self.asked.insert(0, Asked::Call(id, call.clone()));
            self.background = Some((id, call));
        }
    }

    /// Sends the messages the orchestrator has go out beside its steps.
    fn send_beside(&mut self) {
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            return;
        };
        for (at, call) in orchestrator.take_sends().into_iter().enumerate() {
            let id = self.new_id();
            self.beside.push((id, queued_steps(&call)));
            self.asked.insert(at, Asked::Call(id, call));
        }
    }

    /// Takes the answer to the run-ahead write on the wire: at once, unless
    /// the workflow runs, which takes it once it yields.
    fn background_result(&mut self, call: &WorldCall, result: Result<WorldResult, WorldError>) {
        let result = answered(self.now, call, result);
        if let Ok(result) = &result {
            self.run_ended.extend(run_ends(
                call,
                result,
                delivery_workflow_name(&self.machine),
            ));
        }
        let now = self.now;
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            unreachable!("only an orchestrator runs ahead")
        };
        orchestrator.background_answered(result);
        if matches!(
            self.action,
            Action::Replay(_) | Action::SandboxReplay(_) | Action::LoadCheckpoint(_)
        ) {
            return;
        }
        orchestrator.take_background(now);
        self.settled();
    }

    /// Goes on, once no World call is in flight that the delivery waits on,
    /// after something it sent beside its work was answered.
    fn settled(&mut self) {
        let now = self.now;
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            return;
        };
        // World calls in flight are answered before the delivery goes on.
        if !self.effects.is_empty() {
            return;
        }
        if let Some(action) = orchestrator.run_ahead_failed(now) {
            self.held = None;
            return self.enter(action);
        }
        if self.held.is_some() {
            let waits = match &self.held {
                Some(Held::Done(_)) => orchestrator.settles(),
                _ => orchestrator.channel_busy(),
            };
            if waits {
                return;
            }
            match self.held.take() {
                Some(Held::Calls(mut calls)) => {
                    if let Some(answer) = orchestrator.take_joined() {
                        let action = orchestrator.on_effects(now, vec![Ok(answer)]);
                        return self.enter(action);
                    }
                    if let Some(action) = orchestrator.drop_held_outcome(now) {
                        return self.enter(action);
                    }
                    orchestrator.refresh_calls(&mut calls);
                    self.enter(Action::Effects(calls));
                }
                Some(Held::Done(outcome)) => self.enter(Action::Done(outcome)),
                None => {}
            }
            return;
        }
        let action = match &self.action {
            Action::Settle if !orchestrator.settles() => Some(orchestrator.channel_empty(now)),
            Action::AwaitSteps { .. } => orchestrator.background_settled(now),
            _ => None,
        };
        if let Some(action) = action {
            self.enter(action);
        }
    }

    /// Answers a replay with where the workflow stopped.
    pub(crate) fn replayed(
        &mut self,
        now: Timestamp,
        result: ReplayResult,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let (Action::Replay(_), Machine::Orchestrator(orchestrator)) =
            (&self.action, &mut self.machine)
        else {
            return Err(ProtocolError(
                "replayed answer without a pending replay".into(),
            ));
        };
        let action = orchestrator
            .on_replayed(self.now, result)
            .map_err(ProtocolError)?;
        self.enter(action);
        Ok(())
    }

    /// Answers a replay on a sandboxed engine with where the workflow
    /// stopped.
    pub(crate) fn sandbox_replayed(
        &mut self,
        now: Timestamp,
        result: SandboxResult,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let (Action::SandboxReplay(_), Machine::Orchestrator(orchestrator)) =
            (&self.action, &mut self.machine)
        else {
            return Err(ProtocolError("no sandbox replay is outstanding".into()));
        };
        let action = orchestrator
            .on_sandbox_replayed(self.now, result)
            .map_err(ProtocolError)?;
        self.enter(action);
        Ok(())
    }

    /// Answers the load of a run's stored checkpoint.
    pub(crate) fn checkpoint_loaded(
        &mut self,
        now: Timestamp,
        result: CheckpointLoad,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let (Action::LoadCheckpoint(_), Machine::Orchestrator(orchestrator)) =
            (&self.action, &mut self.machine)
        else {
            return Err(ProtocolError("no checkpoint load is outstanding".into()));
        };
        let action = orchestrator.on_checkpoint_loaded(self.now, result);
        self.enter(action);
        Ok(())
    }

    /// The span attributes of the attempt of `step_id` whose code started
    /// at `code_started`, as the host reported with its outcome: the time
    /// to resume of the hook resume it reports, if it does, and that its
    /// start had failed when it returned.
    pub(crate) fn step_attributes(
        &mut self,
        step_id: &StepId,
        code_started: Option<Timestamp>,
    ) -> BTreeMap<String, JsonValue> {
        match (&mut self.machine, code_started) {
            (Machine::Step(step), code_started) => {
                let mut attributes = code_started
                    .map(|at| step.resume_attributes(at))
                    .unwrap_or_default();
                attributes.extend(step.failed_start_attribute());
                attributes
            }
            (Machine::Orchestrator(orchestrator), Some(at)) => {
                orchestrator.inline_resume_attributes(step_id, at)
            }
            _ => BTreeMap::new(),
        }
    }

    /// Reports whether the delivery waits for a read of its log beside
    /// which it writes the outcomes that return.
    pub(crate) fn writes_beside_read(&self) -> bool {
        self.effects.len() == 1
            && self.held.is_none()
            && matches!(&self.machine, Machine::Orchestrator(orchestrator) if orchestrator.writes_beside_read())
    }

    /// Hands the machine the steps that returned while it awaits steps, or
    /// reads its log.
    pub(crate) fn steps_done(&mut self, now: Timestamp, completed: Vec<StepCompletion>) {
        self.now = self.now.max(now);
        let beside = self.writes_beside_read();
        debug_assert!(beside || matches!(self.action, Action::AwaitSteps { .. }));
        if beside {
            self.reading = self.effects.pop().map(|(id, call, result)| Reading {
                id,
                call,
                result,
                late: false,
            });
        }
        self.running.retain(|invocation| {
            !completed
                .iter()
                .any(|completion| completion.step_id == invocation.step_id)
        });
        let now = self.now;
        let action = match &mut self.machine {
            Machine::Step(step) => step.on_steps(now, completed),
            Machine::Orchestrator(orchestrator) if beside => {
                orchestrator.on_steps_beside_read(now, completed)
            }
            Machine::Orchestrator(orchestrator) => orchestrator.on_steps(now, completed),
            Machine::LockTick(_) | Machine::Done => {
                unreachable!("only a step or orchestrator runs steps")
            }
        };
        self.enter(action);
    }

    /// Wakes the orchestrator from its wait: its time passed, or another
    /// writer appended to the run's log.
    pub(crate) fn woke(&mut self, now: Timestamp, log_grew: bool) {
        self.now = self.now.max(now);
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            unreachable!("only an orchestrator waits")
        };
        let action = orchestrator.on_woke(self.now, log_grew);
        self.enter(action);
    }

    /// Ends the orchestrator's linger: the World's push of its run's events
    /// is down.
    pub(crate) fn feed_down(&mut self, now: Timestamp) {
        self.now = self.now.max(now);
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            unreachable!("only an orchestrator lingers")
        };
        let action = orchestrator.feed_down(self.now);
        self.enter(action);
    }

    /// Answers a command the workflow sends while it replays.
    pub(crate) fn command(&mut self, command: Command) -> Result<CommandReply, ProtocolError> {
        match (&mut self.machine, &self.action) {
            (Machine::Orchestrator(orchestrator), Action::Replay(_)) => {
                orchestrator.on_command(command).map_err(ProtocolError)
            }
            _ => Err(ProtocolError(
                "a command comes only while the workflow replays".into(),
            )),
        }
    }

    /// Answers a command step code sends while its step runs. It may come at
    /// any point of the loop: the step runs alongside the machine.
    pub(crate) fn step_command(
        &mut self,
        command: StepCommand,
    ) -> Result<CommandReply, ProtocolError> {
        let invocation = self
            .running
            .iter()
            .find(|invocation| invocation.step_id == command.step_id)
            .ok_or_else(|| ProtocolError(format!("step {} is not running", command.step_id.0)))?;
        let run = match &self.machine {
            Machine::Orchestrator(orchestrator) => orchestrator.run_read(),
            Machine::Step(step) => step.run_read(),
            Machine::LockTick(_) | Machine::Done => None,
        };
        match (command.command, run) {
            (
                Command::SetAttributes {
                    changes,
                    allow_reserved_attributes,
                },
                Some(run),
            ) => Ok(crate::orchestrator::attributes::step_write(
                run,
                invocation,
                changes,
                allow_reserved_attributes,
            )),
            (Command::Abort { token, reason }, _) => Ok(crate::orchestrator::aborts::step_abort(
                invocation, token, reason,
            )),
            (command, _) => Err(ProtocolError(format!(
                "step code cannot send {}",
                command_name(&command)
            ))),
        }
    }

    /// Lets go of a read the machine no longer goes back to.
    fn drop_reading(&mut self, action: &Action) {
        let kept = !matches!(action, Action::Done(_))
            && match &self.machine {
                Machine::Orchestrator(orchestrator) => orchestrator.read_is_out(),
                _ => false,
            };
        if kept || matches!(action, Action::ReadOn) {
            return;
        }
        if let Some(reading) = self.reading.take()
            && reading.result.is_none()
        {
            self.abandoned.insert(reading.id);
            self.asked.push(Asked::Cancel(reading.id));
        }
    }

    fn enter(&mut self, action: Action) {
        self.drop_reading(&action);
        match &action {
            Action::Effects(calls) => {
                debug_assert!(!calls.is_empty(), "an effects action holds calls");
                if let Machine::Orchestrator(orchestrator) = &mut self.machine
                    && orchestrator.channel_busy()
                    && !orchestrator.reads_tail()
                    && calls.iter().any(waits_for_writes)
                {
                    orchestrator.join_rates(calls);
                    self.held = Some(Held::Calls(calls.clone()));
                    self.action = action;
                    return;
                }
                for call in calls {
                    let id = self.new_id();
                    self.effects.push((id, call.clone(), None));
                    self.asked.push(Asked::Call(id, call.clone()));
                }
                if let Machine::Orchestrator(orchestrator) = &mut self.machine
                    && let Some(within) = orchestrator.take_read_deadline()
                {
                    let id = self.new_id();
                    self.deadline = Some(id);
                    self.asked
                        .push(Asked::Timer(id, Timestamp(self.now.0 + within.0 as i64)));
                }
            }
            Action::ReadOn => {
                let returned = matches!(&self.machine, Machine::Orchestrator(orchestrator) if orchestrator.returned_waiting > 0);
                let Reading {
                    id,
                    call,
                    result,
                    late,
                } = self.reading.take().expect("a read is out");
                self.action = Action::Effects(vec![call.clone()]);
                self.effects.push((id, call, result));
                if late && self.effects[0].2.is_none() {
                    self.deadline_passed(self.now);
                } else if !returned || !self.writes_beside_read() {
                    // Outcomes that returned meanwhile are written first.
                    self.effects_answered();
                }
                return;
            }
            Action::Replay(jobs) => self.asked.push(Asked::Replay(jobs.clone())),
            Action::SandboxReplay(ask) => self.asked.push(Asked::SandboxReplay(ask.clone())),
            Action::LoadCheckpoint(engine) => {
                let Machine::Orchestrator(orchestrator) = &self.machine else {
                    unreachable!("only an orchestrator loads checkpoints")
                };
                let run = Box::new(orchestrator.checkpoint_run().clone());
                self.asked.push(Asked::LoadCheckpoint(*engine, run));
            }
            Action::AwaitSteps { start, .. } => {
                self.running.extend(start.iter().cloned());
                self.asked.extend(start.iter().cloned().map(Asked::Step));
            }
            Action::Settle => {
                let Machine::Orchestrator(orchestrator) = &mut self.machine else {
                    unreachable!("only an orchestrator runs ahead")
                };
                if !orchestrator.settles() {
                    let action = orchestrator.channel_empty(self.now);
                    return self.enter(action);
                }
            }
            Action::Wait(_) | Action::Linger(_) => {}
            Action::EffectsAndSteps { calls, start } => {
                self.running.extend(start.iter().cloned());
                self.asked.extend(start.iter().cloned().map(Asked::Step));
                return self.enter(Action::Effects(calls.clone()));
            }
            Action::Done(outcome) => {
                if let Machine::Orchestrator(orchestrator) = &mut self.machine
                    && let Some(action) = orchestrator.run_ahead_failed(self.now)
                {
                    return self.enter(action);
                }
                if !self.running.is_empty() {
                    // Every step the host runs returns before the delivery
                    // ends, and its outcome is written, as the SDK settles
                    // its inline steps before it acknowledges.
                    let Machine::Orchestrator(orchestrator) = &mut self.machine else {
                        unreachable!("only an orchestrator ends with steps running")
                    };
                    let action =
                        orchestrator.drain_inline(crate::orchestrator::Then::End(outcome.clone()));
                    return self.enter(action);
                }
                if let Machine::Orchestrator(orchestrator) = &self.machine
                    && orchestrator.settles()
                {
                    self.held = Some(Held::Done(outcome.clone()));
                    self.action = Action::Settle;
                    return;
                }
                if let Machine::Orchestrator(orchestrator) = &mut self.machine
                    && let Some(failed) = orchestrator.fan_out_failed()
                    && *outcome == DeliveryOutcome::Ack
                {
                    return self.enter(failed);
                }
                if let Machine::Orchestrator(orchestrator) = &mut self.machine {
                    if let Some(read) = orchestrator.confirm_at_exit(outcome) {
                        return self.enter(read);
                    }
                    // However the orchestrator ends, it first sends what it
                    // owes.
                    if let Some(owed) = orchestrator.owed_sends(self.now, outcome) {
                        return self.enter(owed);
                    }
                    if let Some(feed) = orchestrator.feed_before_capture(self.now, outcome) {
                        return self.enter(feed);
                    }
                    self.parent_notice = orchestrator.take_parent_notice();
                    self.lingered = orchestrator.linger_times();
                    self.turbo = orchestrator.turbo_report();
                    self.logs.extend(orchestrator.take_logs());
                    self.exit = orchestrator.exit();
                    self.disable_live_order = orchestrator.live_order_disabled();
                    self.disable_run_ahead = orchestrator.run_ahead_disabled();
                    self.checkpoint = orchestrator.take_checkpoint();
                    self.memory = orchestrator.take_memory(outcome);
                    orchestrator.record_run_ahead();
                    self.attributes = orchestrator.take_attributes();
                }
                if let Machine::LockTick(tick) = &mut self.machine {
                    self.logs.extend(tick.take_logs());
                }
                if let Machine::Step(step) = &mut self.machine {
                    let (attributes, logs) = step.take_report();
                    self.attributes = attributes;
                    self.logs.extend(logs);
                }
                self.machine = Machine::Done;
            }
        }
        self.action = action;
    }
}

/// Reports whether a World call waits until the delivery's run-ahead writes
/// are answered: an in-band write, which carries the fence they move, and a
/// read of the run or its log.
fn waits_for_writes(call: &WorldCall) -> bool {
    match call {
        WorldCall::EventsCreate(input) => input.options.in_band,
        WorldCall::EventsCreateBatch(input) => input.in_band,
        WorldCall::EventsList(_) | WorldCall::RunsGet(_) => true,
        _ => false,
    }
}

/// The event a write's answer appended. Every answer the machines read holds
/// one: [`Delivery::send`] reads an answer without one as a refusal.
pub(crate) trait Appended {
    /// The appended event.
    fn appended(&self) -> &Event;
    /// Takes the appended event.
    fn into_appended(self) -> Event;
}

impl Appended for EventResult {
    fn appended(&self) -> &Event {
        self.event
            .as_ref()
            .expect("the delivery refuses eventless answers")
    }

    fn into_appended(self) -> Event {
        self.event.expect("the delivery refuses eventless answers")
    }
}

/// The step each message of a queue call is for.
fn queued_steps(call: &WorldCall) -> Vec<Option<StepId>> {
    let step = |message: &QueuePayload| message.invoke()?.step_id.clone();
    match call {
        WorldCall::QueueBatch(batch) => {
            batch.items.iter().map(|item| step(&item.message)).collect()
        }
        WorldCall::Queue(send) => vec![step(&send.message)],
        _ => Vec::new(),
    }
}

/// The run ends a World call that succeeded with `result` wrote: its
/// `run_completed` and `run_failed` events the World took.
fn run_ends(call: &WorldCall, result: &WorldResult, workflow_name: &str) -> Vec<RunEnded> {
    let end = |run_id: &RunId, kind: &EventKind| {
        let (status, error, error_code) = match kind {
            EventKind::RunCompleted(_) => (Status::Completed, None, String::new()),
            EventKind::RunFailed(data) => {
                (Status::Failed, data.error.clone(), data.error_code.clone())
            }
            _ => return None,
        };
        Some(RunEnded {
            run_id: run_id.clone(),
            workflow_name: workflow_name.to_owned(),
            status,
            error,
            error_code,
        })
    };
    match (call, result) {
        (WorldCall::EventsCreate(input), WorldResult::Event(_)) => {
            end(&input.run_id, &input.event.kind).into_iter().collect()
        }
        (WorldCall::EventsCreateBatch(input), WorldResult::EventBatch(batch)) => input
            .events
            .iter()
            .zip(&batch.results)
            .filter(|(_, result)| result.is_ok())
            .filter_map(|(event, _)| end(&input.run_id, &event.kind))
            .collect(),
        _ => Vec::new(),
    }
}

/// The workflow of the run a delivery's machine runs.
fn delivery_workflow_name(machine: &Machine) -> &str {
    match machine {
        Machine::Orchestrator(orchestrator) => orchestrator.workflow_name(),
        Machine::Step(step) => step.workflow_name(),
        _ => "",
    }
}

/// The key a host sends a World call under at most once per process: a
/// wait's timer keyed by the second it was sent (`wait:<id>:<resumeAt>:s<second>`),
/// which the queue would drop as a repeat anyway, as the Workflow SDK's
/// `sendNearDueTimerOnce` skips it.
pub(crate) fn once_key(call: &WorldCall) -> Option<String> {
    let WorldCall::Queue(input) = call else {
        return None;
    };
    let key = &input.opts.idempotency_key;
    let rest = key.strip_prefix("wait:")?;
    let digits = &rest[rest.rfind(":s")? + 2..];
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then(|| key.clone())
}

/// Ends a delivery with a failure the World retries as its queue retries
/// failures.
pub(crate) fn retry(message: impl Into<String>) -> Action {
    Action::Done(DeliveryOutcome::Retry {
        message: message.into(),
        error: None,
    })
}

/// Ends a delivery the World retries after its `call` failed with `error`.
pub(crate) fn retry_call(call: &str, error: &WorldError) -> Action {
    Action::Done(DeliveryOutcome::Retry {
        message: call_failed(call, error),
        error: Some(Box::new(error.clone())),
    })
}

/// Ends a delivery by delivering its message again after `after`, in whole
/// seconds of at least one, as the Workflow SDK asks its queue.
pub(crate) fn redeliver_after(after: i64) -> Action {
    let seconds = (after.max(0) as u64).div_ceil(1000).max(1);
    Action::Done(DeliveryOutcome::Redeliver {
        after: Millis(seconds * 1000),
    })
}

/// Wraps devalue text in the run's payload envelope: compressed with the
/// host's codec from spec version 5, and encrypted when the run has a key.
pub(crate) fn wrap_payload(
    run: &Run,
    keys: Option<&RunKeys>,
    codec: Codec,
    entropy: &mut Entropy,
    text: &[u8],
) -> Payload {
    let compression = crate::pure::compression(run.spec_version, codec);
    let encryption = keys.map_or(Encryption::None, Encryption::Run);
    Payload::from(envelope::wrap(text, compression, encryption, entropy))
}

/// The devalue text of a value from the SDK, after its `devl` prefix, which
/// the session checks every value it takes for.
pub(crate) fn devalue_text(value: &EncodedValue) -> &[u8] {
    value
        .devalue()
        .expect("the session takes only values with the devl prefix")
}

/// Describes a failed World call.
pub(crate) fn call_failed(call: &str, error: &WorldError) -> String {
    let sentinel = if error.sentinel.is_empty() {
        String::new()
    } else {
        format!(" ({})", error.sentinel)
    };
    format!("{call} failed{sentinel}: {}", error.message)
}

/// The queue prefix of the delivery's queue, which the core's messages go
/// under.
pub(crate) fn delivery_prefix(start: &Start) -> &str {
    queue_prefix(&start.meta.queue_name).unwrap_or(WORKFLOW_QUEUE_PREFIX)
}

/// The workflow the delivery's queue belongs to.
pub(crate) fn delivery_workflow(start: &Start) -> &str {
    queue_workflow_name(&start.meta.queue_name).unwrap_or_default()
}

/// A run message on the queue of `workflow_name`.
pub(crate) fn run_queue_input(
    prefix: &str,
    workflow_name: &str,
    message: WorkflowInvokePayload,
    opts: QueueOptions,
) -> QueueInput {
    QueueInput {
        queue_name: workflow_queue_name(prefix, workflow_name),
        message: QueuePayload::Invoke(Box::new(message)),
        opts,
    }
}

/// The delay of a message due at `at`, or `None` when it is due by `now`.
pub(crate) fn delay_seconds(now: Timestamp, at: Timestamp) -> Option<f64> {
    (at.0 > now.0).then(|| (at.0 - now.0) as f64 / 1000.0)
}

/// The orchestrator message that consumes what a step delivery recorded.
pub(crate) fn wake_message(prefix: &str, run: &crate::protocol::entities::Run) -> QueueInput {
    run_queue_input(
        prefix,
        &run.workflow_name,
        WorkflowInvokePayload {
            run_id: run.run_id.clone(),
            run_spec_version: run.spec_version,
            ..Default::default()
        },
        QueueOptions {
            deployment_id: run.deployment_id.clone(),
            spec_version: Some(run.spec_version).filter(|v| *v > 0),
            ..Default::default()
        },
    )
}

/// Formats a time as the Workflow SDK writes one.
pub(crate) fn iso_8601(time: Timestamp) -> String {
    time.to_iso_string()
}

/// Reads a World call's answer as the machines take it, the same from every
/// World: a write answered without an event is a failure, but for a
/// `run_started` answered with the run alone ([`unreported`]). One answered
/// with neither is refused as `run_already_started`.
fn answered(
    now: Timestamp,
    call: &WorldCall,
    result: Result<WorldResult, WorldError>,
) -> Result<WorldResult, WorldError> {
    let eventless = |event_type: Option<EventType>| {
        if event_type == Some(EventType::RunStarted) {
            let run_id = match call {
                WorldCall::EventsCreate(input) => input.run_id.0.as_str(),
                _ => "",
            };
            crate::rules::errors::run_already_started(run_id)
        } else {
            crate::rules::errors::internal(format!("{} answered without an event", call.method()))
        }
    };
    match (call, result) {
        (WorldCall::EventsCreate(input), Ok(WorldResult::Event(mut result))) => {
            match &mut result.event {
                Some(event) => with_written_payloads(event, &input.event.kind),
                None if result.run.is_some()
                    && input.event.kind.event_type() == EventType::RunStarted =>
                {
                    result.event = Some(unreported(now, input));
                }
                None => return Err(eventless(Some(input.event.kind.event_type()))),
            }
            Ok(WorldResult::Event(result))
        }
        (WorldCall::EventsCreateBatch(input), Ok(WorldResult::EventBatch(mut batch))) => {
            for (item, sent) in batch.results.iter_mut().zip(&input.events) {
                match item {
                    Ok(EventResult {
                        event: Some(event), ..
                    }) => with_written_payloads(event, &sent.kind),
                    Ok(_) => *item = Err(eventless(Some(sent.kind.event_type()))),
                    Err(_) => {}
                }
            }
            Ok(WorldResult::EventBatch(batch))
        }
        (_, Ok(WorldResult::Event(result))) if result.event.is_none() => Err(eventless(None)),
        (_, result) => result,
    }
}

/// The event of a `run_started` the World answered with the run alone. It
/// has no ID, and no log takes it: the delivery goes on as the SDK's does,
/// which folds an event only when the answer names one.
fn unreported(now: Timestamp, input: &crate::protocol::world::EventsCreateInput) -> Event {
    Event {
        run_id: input.run_id.clone(),
        event_id: crate::protocol::ids::EventId(String::new()),
        kind: input.event.kind.clone(),
        correlation_id: input.event.correlation_id.clone(),
        created_at: now,
        occurred_at: input.event.occurred_at,
        resume_id: None,
        spec_version: input.event.spec_version,
        consumed_through: None,
    }
}

/// Fills the payloads a World left out of the event it answered a write
/// with from what the write sent, as the SDK's in-band writer answers a
/// write with the data it sent (`withWrittenEventData`): a World may answer
/// with references to the payloads rather than their bytes, which the host
/// leaves out. A payload the World answered with is kept.
fn with_written_payloads(event: &mut Event, sent: &EventKind) {
    fn fill(payload: &mut Option<Payload>, sent: &Option<Payload>) {
        if payload.is_none() {
            payload.clone_from(sent);
        }
    }
    fn fill_bytes(payload: &mut Payload, sent: &Payload) {
        if payload.is_empty() {
            payload.clone_from(sent);
        }
    }
    match (&mut event.kind, sent) {
        (EventKind::RunCreated(data), EventKind::RunCreated(sent))
        | (EventKind::RunStarted(Some(data)), EventKind::RunStarted(Some(sent))) => {
            fill_bytes(&mut data.input, &sent.input)
        }
        (EventKind::RunCompleted(data), EventKind::RunCompleted(sent)) => {
            fill(&mut data.output, &sent.output)
        }
        (EventKind::RunFailed(data), EventKind::RunFailed(sent)) => {
            fill(&mut data.error, &sent.error)
        }
        (EventKind::StepCreated(data), EventKind::StepCreated(sent)) => {
            fill_bytes(&mut data.input, &sent.input)
        }
        (EventKind::StepStarted(data), EventKind::StepStarted(sent)) => {
            fill(&mut data.input, &sent.input)
        }
        (EventKind::StepCompleted(data), EventKind::StepCompleted(sent))
        | (EventKind::StepFailed(data), EventKind::StepFailed(sent))
        | (EventKind::StepRetrying(data), EventKind::StepRetrying(sent)) => {
            fill(&mut data.result, &sent.result);
            fill(&mut data.error, &sent.error);
        }
        (EventKind::HookCreated(data), EventKind::HookCreated(sent)) => {
            fill(&mut data.metadata, &sent.metadata)
        }
        (EventKind::HookReceived(data), EventKind::HookReceived(sent)) => {
            fill(&mut data.payload, &sent.payload)
        }
        _ => {}
    }
}

fn command_name(command: &Command) -> &'static str {
    match command {
        Command::Step { .. } => "step",
        Command::Sleep { .. } => "sleep",
        Command::CreateHook { .. } => "createHook",
        Command::DisposeHook { .. } => "disposeHook",
        Command::AwaitHookCreation { .. } => "awaitHookCreation",
        Command::SetAttributes { .. } => "setAttributes",
        Command::Random { .. } => "random",
        Command::Ulid => "ulid",
        Command::RandomBytes { .. } => "randomBytes",
        Command::Uuid => "uuid",
        Command::RateLimit { .. } => "rateLimit",
        Command::Lock { .. } => "lock",
        Command::ReleaseLock { .. } => "releaseLock",
        Command::AwaitChildRun { .. } => "awaitChildRun",
        Command::CreateAbortController => "createAbortController",
        Command::Abort { .. } => "abort",
    }
}

/// Returns what workflow and step code read about a run.
pub(crate) fn run_info(
    start: &Start,
    run: &Run,
    started_at: Timestamp,
    encryption: bool,
) -> RunInfo {
    let context = run_context(run);
    RunInfo {
        run_id: run.run_id.clone(),
        workflow_name: run.workflow_name.clone(),
        deployment_id: run.deployment_id.clone(),
        started_at: context.started_at.unwrap_or(started_at),
        root_run_id: RunId(context.root_run_id),
        url: workflow_url(&start.base_url),
        encryption,
        stream_prefix: crate::pure::stream_prefix(&run.run_id.0),
        spec_version: run.spec_version,
    }
}

/// The app's URL as the Workflow SDK's `createWorkflowBaseUrl` makes it
/// from its origin and base path: without the query, the fragment and
/// trailing slashes.
fn workflow_url(base_url: &str) -> String {
    let end = base_url.find(['?', '#']).unwrap_or(base_url.len());
    base_url[..end].trim_end_matches('/').to_owned()
}

/// The attribute naming the first run of a run's lineage.
pub(crate) const ROOT_RUN_ID_ATTRIBUTE: &str = "$rootRunId";

/// Returns the identity a step message carries of its run, as the Workflow
/// SDK's `runDispatchContext` builds it.
pub(crate) fn run_context(run: &Run) -> RunDispatchContext {
    RunDispatchContext {
        deployment_id: run.deployment_id.clone(),
        spec_version: if run.spec_version == 0 {
            crate::protocol::SPEC_VERSION_LEGACY
        } else {
            run.spec_version
        },
        started_at: run.started_at,
        root_run_id: run
            .attributes
            .get(ROOT_RUN_ID_ATTRIBUTE)
            .cloned()
            .unwrap_or_else(|| run.run_id.0.clone()),
    }
}

/// Why a run's first message must not run in this delivery: its client
/// created the run in another environment than the host's World writes in,
/// so a resilient `run_started` here would create a second copy of the run.
/// As the SDK's `refuseCrossEnvironmentDelivery` does, the check is skipped
/// when either environment is unknown, and the message is acknowledged
/// without a write.
fn cross_environment(start: &Start) -> Option<LogRecord> {
    let message = start.invoke()?;
    if message.step_id.is_some() {
        return None;
    }
    let input = message.run_input.as_ref()?;
    let creator = &input.environment;
    let current = &start.host.environment;
    if creator.is_empty() || current.is_empty() || creator == current {
        return None;
    }
    let text = format!(
        "Refusing to run this workflow: it was created in the \"{creator}\" environment but this \
         deployment runs in \"{current}\". Executing it here would create a second copy of the \
         same run id in both environments \u{2014} one pending forever, one running \u{2014} so \
         the queue message is being discarded without executing and without retrying. The \
         client that called start() wrote the run to its own environment but addressed the \
         queue message to a deployment in another one. Check that the environment that client \
         authenticates as (WORKFLOW_VERCEL_ENV for CLI and CI clients, or the OIDC token's \
         environment inside a deployment) matches the environment of the deployment it \
         targets. The run it created is still pending in \"{creator}\" and will not run."
    );
    let record = LogRecord::new(LogLevel::Error, text)
        .with("workflowRunId", message.run_id.0.clone())
        .with("workflowName", input.workflow_name.clone())
        .with("creatorEnvironment", creator.clone())
        .with("currentEnvironment", current.clone())
        .with("pinnedDeploymentId", input.deployment_id.clone());
    Some(record)
}

/// What a delivery's end reports to the host.
pub(crate) struct Report {
    /// The runs whose end the delivery wrote.
    pub(crate) run_ended: Vec<RunEnded>,
    /// How long the orchestrator lingered.
    pub(crate) lingered: Option<LingerTimes>,
    /// What the host logs.
    pub(crate) logs: Vec<LogRecord>,
    /// Why the orchestrator ended early or restarted in place.
    pub(crate) exit_reason: Option<String>,
    /// Whether the orchestrator handed its run to the next delivery.
    pub(crate) handoff: bool,
    /// Whether the World answered a marked write without its mark.
    pub(crate) disable_run_ahead_live_order: bool,
    /// Whether the World recorded an outcome written ahead at another time.
    pub(crate) disable_run_ahead: bool,
    /// Whether the orchestrator took the turbo path.
    pub(crate) turbo: bool,
    /// The age of a first message too old for the turbo path.
    pub(crate) turbo_skipped_message_age_ms: Option<u64>,
    /// What the host does with the run's checkpoints.
    pub(crate) checkpoint: Option<CheckpointDone>,
    /// What the process remembers of the run from now on.
    pub(crate) memory: Option<RunMemory>,
    /// The attributes of the delivery's span the orchestrator adds.
    pub(crate) attributes: BTreeMap<String, JsonValue>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redelivers_in_whole_seconds() {
        let after = |ms| match redeliver_after(ms) {
            Action::Done(DeliveryOutcome::Redeliver { after }) => after.0,
            _ => unreachable!(),
        };
        assert_eq!(after(-5), 1000);
        assert_eq!(after(1), 1000);
        assert_eq!(after(1000), 1000);
        assert_eq!(after(1001), 2000);
    }

    #[test]
    fn workflow_urls_drop_their_query_and_trailing_slashes() {
        assert_eq!(workflow_url("https://app.example/"), "https://app.example");
        assert_eq!(
            workflow_url("https://app.example/base//?x=1#y"),
            "https://app.example/base"
        );
        assert_eq!(workflow_url(""), "");
    }
}
