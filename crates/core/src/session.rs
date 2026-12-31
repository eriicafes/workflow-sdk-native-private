//! Sessions: what a host drives.
//!
//! A [`Session`] runs one delivery as the worker protocol's loop of turns:
//! the host starts it with a [`DeliveryStart`], carries out each [`Turn`]'s
//! actions and feeds their answers back with [`Session::feed`]. The session
//! holds the delivery's machine and decides everything the turns leave to
//! no one else: it keeps the steps that returned until the machine takes
//! them, ends the machine's waits when their time passes or the run's live
//! feed brings another writer's event, and runs that feed itself.
//!
//! On a Store World ([`Host::store`]) the session decides the
//! delivery's writes (`events.create`, `events.createBatch`, `locks.tick`)
//! itself, one at a time before the delivery's other World calls, asking
//! the host to read and commit them on the Store ([`Action::Read`],
//! [`Action::Commit`]). Between writes it keeps the run's records its writes
//! left, and, on a Store that checks conditions, decides the next write from
//! them without reading them again.
//!
//! A [`CallSession`] decides one client write on a Store: a run's
//! creation, a cancel, a hook resume, or a run's reclaim, data deletion or
//! expiry.

use std::collections::VecDeque;
use std::sync::Arc;

use crate::aside::{self, Aside};
use crate::delivery::Start;
use crate::delivery::{self, Asked, Delivery, ProtocolError, SandboxAsk, StepCompletion, once_key};
use crate::envelope::Entropy;
use crate::feed::LogWatch;
use crate::protocol::payload::EncodedValue;
use crate::protocol::queue::{QueuePayload, WORKFLOW_QUEUE_PREFIX, queue_prefix};
use crate::protocol::rules::RulesCall;
use crate::protocol::sandbox::SandboxResult;
use crate::protocol::store::{CallNext, CallStart, StoreAnswer, StoreConfig, StoreRequest};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    Action, ActionId, Answer, Command, CommandReply, DeliveryStart, Feed, Host, ReplayResult,
    StepCommand, StepOutcome, Turn,
};
use crate::protocol::world::{WorldCall, WorldResult};
use crate::store::{Caller, Committed, StoreCall};

pub use crate::store::{LOCK_TICK_PREFIX, lock_tick_id};

/// The World method of a live feed of a run's events.
const EVENTS_SUBSCRIBE: &str = "events.subscribe";

/// One delivery's session.
pub struct Session {
    delivery: Delivery,
    store: Option<StoreConfig>,
    now: Timestamp,
    /// The write being decided on the Store, and its World call.
    current: Option<Write>,
    /// The current write's request is out, waiting on the Store's answer.
    store_asked: bool,
    /// The writes waiting to be decided.
    queue: VecDeque<(ActionId, RulesCall, Caller)>,
    /// The records the delivery's last write left.
    held: Option<Committed>,
    /// The delivery's World calls that go out once its Store writes are
    /// answered.
    deferred: Vec<Action>,
    /// The steps that returned, until the machine takes them.
    returned: Vec<StepCompletion>,
    /// The timer of the machine's wait.
    wake: Option<(ActionId, Timestamp)>,
    /// What an orchestrator delivery knows of its run's log.
    watch: Option<LogWatch>,
    /// The World pushes a run's events.
    push: bool,
    /// The work beside the delivery's machine, and whether it started.
    aside: Option<(Aside, bool)>,
    /// What an aside needs of the delivery's start, until one starts.
    aside_context: Option<aside::Context>,
    /// The delivery's end went out.
    ended: bool,
}

/// A Store write being decided.
struct Write {
    id: ActionId,
    call: StoreCall,
    caller: Caller,
}

impl Session {
    /// Starts the session of a delivery and returns its first turn.
    pub fn start(host: Arc<Host>, start: DeliveryStart) -> (Self, Turn) {
        let start = Start {
            host,
            delivery: start,
        };
        let now = start.now;
        let store = start.host.store.clone();
        let push = start
            .host
            .methods
            .iter()
            .any(|method| method == EVENTS_SUBSCRIBE);
        let limits = start.limits.clone();
        let mut aside_context = Some(aside_context(&start));
        let aside = match &start.message {
            QueuePayload::HealthCheck(check) => aside_context
                .take()
                .map(|context| (Aside::health(context, check.clone()), false)),
            _ => None,
        };
        let delivery = Delivery::start(start);
        let watch = delivery
            .watched_run()
            .map(|run_id| LogWatch::new(run_id.clone(), &limits));
        let mut session = Session {
            delivery,
            store,
            now,
            current: None,
            store_asked: false,
            queue: VecDeque::new(),
            held: None,
            deferred: Vec::new(),
            returned: Vec::new(),
            wake: None,
            watch,
            push,
            aside,
            aside_context,
            ended: false,
        };
        let actions = session.advance();
        (session, Turn { actions })
    }

    /// Takes the answers the host feeds and returns the next turn.
    pub fn feed(&mut self, feed: Feed) -> Result<Turn, ProtocolError> {
        if self.ended {
            return Err(ProtocolError("the delivery is over".into()));
        }
        if feed.answers.is_empty() {
            return Err(ProtocolError("empty feed".into()));
        }
        self.now = self.now.max(feed.now);
        let mut actions = Vec::new();
        for answer in feed.answers {
            self.answer(answer, &mut actions)?;
            // What the feed logs, the delivery reports in its order.
            if let Some(watch) = &mut self.watch {
                for record in watch.take_logs() {
                    self.delivery.log(record);
                }
            }
        }
        actions.extend(self.advance());
        Ok(Turn { actions })
    }

    /// Answers a command the workflow sends while it replays.
    pub fn command(&mut self, command: Command) -> Result<CommandReply, ProtocolError> {
        match &command {
            Command::Step {
                input,
                input_error,
                replay_only,
                ..
            } => {
                // Arguments that failed to serialize leave the input empty,
                // as does a step that is only replayed.
                match input_error {
                    Some(error) => check_value(error)?,
                    None if *replay_only => {}
                    None => check_value(input)?,
                }
            }
            Command::CreateHook {
                metadata: Some(metadata),
                ..
            } => check_value(metadata)?,
            Command::Abort {
                reason: Some(reason),
                ..
            } => check_value(reason)?,
            _ => {}
        }
        self.delivery.command(command)
    }

    /// Answers a command step code sends while its step runs.
    pub fn step_command(&mut self, command: StepCommand) -> Result<CommandReply, ProtocolError> {
        if let Command::Abort {
            reason: Some(reason),
            ..
        } = &command.command
        {
            check_value(reason)?;
        }
        self.delivery.step_command(command)
    }

    /// Takes one answer, adding what the feed asks next to `actions`.
    fn answer(&mut self, answer: Answer, actions: &mut Vec<Action>) -> Result<(), ProtocolError> {
        let now = self.now;
        if let Answer::Fired { id } = &answer
            && self.delivery.owns_deadline(*id)
        {
            self.delivery.deadline_passed(now);
            return Ok(());
        }
        if let Answer::Fired { id } = &answer
            && self.delivery.owns_resend(*id)
        {
            return self.delivery.resend(now, *id);
        }
        if let Answer::Events { events } = &answer {
            self.delivery.pushed(events);
        }
        let delivery = &mut self.delivery;
        let mut new_id = || delivery.new_id();
        match answer {
            Answer::WorldResult { id, result } => {
                if let Some((aside, _)) = self.aside.as_mut().filter(|(aside, _)| aside.owns(id)) {
                    let asked = aside.result(now, result, &mut new_id);
                    self.route_aside(asked, actions);
                    return Ok(());
                }
                if let Some(watch) = self.watch.as_mut().filter(|watch| watch.owns(id)) {
                    actions.extend(watch.polled(now, id, result, &mut new_id));
                    return Ok(());
                }
                // The answer to a read whose deadline passed is dropped.
                if self.delivery.abandoned(id) {
                    return Ok(());
                }
                if !self.delivery.awaits_call(id)
                    || self.current.as_ref().is_some_and(|write| write.id == id)
                    || self.queue.iter().any(|(write, ..)| *write == id)
                {
                    return Err(ProtocolError(format!(
                        "no World call {} is outstanding",
                        id.0
                    )));
                }
                if let (Some(watch), Ok(result)) = (self.watch.as_mut(), &result) {
                    let delivery = &mut self.delivery;
                    actions.extend(watch.know_result(now, result, &mut || delivery.new_id()));
                }
                self.delivery.world_result(now, id, result)
            }
            Answer::Store { answer } => {
                let Some(Write { call, caller, .. }) =
                    self.current.as_mut().filter(|_| self.store_asked)
                else {
                    return Err(ProtocolError(
                        "store answer without a pending Store request".into(),
                    ));
                };
                if let Some(watch) = self.watch.as_mut().filter(|_| *caller == Caller::Delivery) {
                    match (&answer, call.request()) {
                        (StoreAnswer::Records { records }, _) => watch.know_records(records),
                        (StoreAnswer::Committed, Some(StoreRequest::Commit { commit })) => {
                            actions.extend(watch.know_commit(now, &commit, &mut new_id));
                        }
                        _ => {}
                    }
                }
                self.store_asked = false;
                call.send(answer).map_err(ProtocolError)
            }
            Answer::Replayed { result } => {
                match &result {
                    ReplayResult::Completed { output } => check_value(output)?,
                    ReplayResult::Failed { error, .. } => check_value(error)?,
                    ReplayResult::Suspended { .. } | ReplayResult::Stopped => {}
                }
                self.delivery.replayed(now, result)
            }
            Answer::SandboxReplayed { result } => {
                match &result {
                    SandboxResult::Completed { output, .. } => check_value(output)?,
                    SandboxResult::Failed { error, .. } => check_value(error)?,
                    SandboxResult::Suspended { .. }
                    | SandboxResult::Diverged { .. }
                    | SandboxResult::Unrestored { .. } => {}
                }
                self.delivery.sandbox_replayed(now, result)
            }
            Answer::CheckpointLoaded { result } => self.delivery.checkpoint_loaded(now, result),
            Answer::StepDone {
                step_id,
                outcome,
                code_started_at,
                wrote_to_run,
            } => {
                match &outcome {
                    StepOutcome::Completed { output } => check_value(output)?,
                    StepOutcome::Failed { error, .. } => check_value(error)?,
                    StepOutcome::NotRun { .. } => {}
                }
                if !self.delivery.runs_step(&step_id)
                    || self
                        .returned
                        .iter()
                        .any(|completion| completion.step_id == step_id)
                {
                    return Err(ProtocolError(format!("step {} is not running", step_id.0)));
                }
                let attributes = self.delivery.step_attributes(&step_id, code_started_at);
                if !attributes.is_empty() {
                    actions.push(Action::StepAttributes {
                        step_id: step_id.clone(),
                        attributes,
                    });
                }
                self.delivery.step_returned(now, &step_id);
                self.returned.push(StepCompletion {
                    step_id,
                    outcome,
                    wrote_to_run,
                });
                self.delivery.steps_returned(self.returned.len());
                Ok(())
            }
            Answer::Fired { id } => {
                if let Some((aside, _)) = self.aside.as_mut().filter(|(aside, _)| aside.owns(id)) {
                    let asked = aside.fired(now, &mut new_id);
                    self.route_aside(asked, actions);
                    return Ok(());
                }
                match (&self.wake, &mut self.watch) {
                    (Some((wake, at)), _) if *wake == id => {
                        // The wait is over, however the host's clock reads.
                        self.now = self.now.max(*at);
                        self.wake = None;
                    }
                    (_, Some(watch)) => actions.extend(watch.fired(now, id, &mut new_id)),
                    _ => {}
                }
                Ok(())
            }
            Answer::Events { events } => {
                if let Some(watch) = &mut self.watch {
                    actions.extend(watch.pushed(now, events, &mut new_id));
                }
                Ok(())
            }
            Answer::Watched { live } => {
                if let Some(watch) = &mut self.watch {
                    actions.extend(watch.watched(now, live, &mut new_id));
                }
                Ok(())
            }
        }
    }

    /// Moves the delivery on as far as it goes without the host, and
    /// returns the actions it asks for.
    fn advance(&mut self) -> Vec<Action> {
        let mut actions = Vec::new();
        loop {
            self.take_asked(&mut actions);
            if self.write(&mut actions) {
                continue;
            }
            if self.wait(&mut actions) {
                continue;
            }
            if !self.start_aside(&mut actions) {
                break;
            }
        }
        self.end(&mut actions);
        actions
    }

    /// Starts the delivery's aside once its machine is done: a health
    /// check's answer, or the notice for the workflow that started the run
    /// the delivery ended. Returns true when it started one.
    fn start_aside(&mut self, actions: &mut Vec<Action>) -> bool {
        if self.delivery.done().is_none() || self.current.is_some() || !self.queue.is_empty() {
            return false;
        }
        if self.aside.is_none()
            && let Some(notice) = self.delivery.take_parent_notice()
            && let Some(context) = self.aside_context.take()
        {
            self.aside = Some((Aside::notify(context, notice, self.now), false));
        }
        let Some((aside, started)) = self.aside.as_mut().filter(|(_, started)| !started) else {
            return false;
        };
        *started = true;
        let delivery = &mut self.delivery;
        let asked = aside.start(self.now, &mut || delivery.new_id());
        self.route_aside(asked, actions);
        true
    }

    /// Ends the delivery once its machine, its Store writes and its aside
    /// are done.
    fn end(&mut self, actions: &mut Vec<Action>) {
        if self.ended || self.current.is_some() || !self.queue.is_empty() {
            return;
        }
        let Some(mut outcome) = self.delivery.done().cloned() else {
            return;
        };
        let mut aside_logs = Vec::new();
        match &self.aside {
            Some((aside, true)) => match aside.done() {
                Some((given, logs)) => {
                    outcome = given.unwrap_or(outcome);
                    aside_logs = logs;
                }
                None => return,
            },
            Some((_, false)) => return,
            None => {}
        }
        let mut report = self.delivery.take_report();
        report.logs.append(&mut aside_logs);
        self.ended = true;
        actions.push(Action::Done {
            outcome,
            run_ended: report.run_ended,
            lingered: report.lingered,
            logs: report.logs,
            exit_reason: report.exit_reason,
            handoff: report.handoff,
            turbo: report.turbo,
            turbo_skipped_message_age_ms: report.turbo_skipped_message_age_ms,
            disable_run_ahead_live_order: report.disable_run_ahead_live_order,
            disable_run_ahead: report.disable_run_ahead,
            checkpoint: report.checkpoint,
            memory: report.memory.map(Box::new),
            attributes: report.attributes,
        });
    }

    /// Carries out what the aside asks: its writes on a Store are decided
    /// as a client's, its other World calls and its timers go to the host.
    fn route_aside(&mut self, asked: Vec<aside::Asked>, actions: &mut Vec<Action>) {
        for asked in asked {
            match asked {
                aside::Asked::Call(id, WorldCall::EventsCreate(input)) if self.store.is_some() => {
                    self.queue
                        .push_back((id, RulesCall::EventsCreate(input), Caller::Client));
                }
                aside::Asked::Call(id, call) => actions.push(Action::WorldCall {
                    id,
                    once: None,
                    call,
                }),
                aside::Asked::Timer(id, at) => actions.push(Action::Timer { id, at }),
            }
        }
    }

    /// Takes what the delivery asked for: Store writes to decide, World
    /// calls, replays and steps.
    fn take_asked(&mut self, actions: &mut Vec<Action>) {
        for asked in self.delivery.take_asked() {
            match asked {
                Asked::Call(id, call) => match (&self.store, call) {
                    (Some(_), WorldCall::EventsCreate(input)) => {
                        self.queue.push_back((
                            id,
                            RulesCall::EventsCreate(input),
                            Caller::Delivery,
                        ));
                    }
                    (Some(_), WorldCall::EventsCreateBatch(input)) => {
                        self.queue.push_back((
                            id,
                            RulesCall::EventsCreateBatch(input),
                            Caller::Delivery,
                        ));
                    }
                    (Some(_), WorldCall::LocksTick(input)) => {
                        self.queue
                            .push_back((id, RulesCall::LocksTick(input), Caller::Delivery));
                    }
                    (_, call) => {
                        let ahead = self.delivery.runs_beside(id);
                        let call = Action::WorldCall {
                            id,
                            once: once_key(&call),
                            call,
                        };
                        // A write the workflow runs ahead of goes out before
                        // the workflow does.
                        if ahead {
                            actions.push(call);
                        } else {
                            self.deferred.push(call);
                        }
                    }
                },
                Asked::Replay(jobs) => actions.push(Action::Replay { jobs }),
                Asked::SandboxReplay(ask) => {
                    let SandboxAsk {
                        engine,
                        run,
                        restore,
                        tail_load,
                        events,
                    } = *ask;
                    actions.push(Action::SandboxReplay {
                        engine,
                        run,
                        restore,
                        tail_load,
                        events,
                    });
                }
                Asked::LoadCheckpoint(engine, run) => {
                    actions.push(Action::LoadCheckpoint { engine, run })
                }
                Asked::RunStarted => actions.push(Action::RunStarted),
                Asked::Cancel(id) => actions.push(Action::CancelCall { id }),
                Asked::Log(records) => actions.push(Action::Log { records }),
                Asked::Step(invocation) => actions.push(Action::StartStep(invocation)),
                // A read's deadline follows the read.
                Asked::Timer(id, at) => self.deferred.push(Action::Timer { id, at }),
            }
        }
    }

    /// Decides the delivery's Store writes one at a time, then lets its
    /// other World calls out. Returns true when a write was answered, which
    /// moved the delivery on.
    fn write(&mut self, actions: &mut Vec<Action>) -> bool {
        if self.current.is_none()
            && let Some((id, call, caller)) = self.queue.pop_front()
        {
            let config = self.store.clone().expect("a Store World");
            let seed = (caller == Caller::Delivery
                && matches!(
                    call,
                    RulesCall::EventsCreate(_) | RulesCall::EventsCreateBatch(_)
                ))
            .then_some(self.held.as_ref())
            .flatten();
            let decided = StoreCall::start(caller, config, self.now, call, seed);
            self.current = Some(Write {
                id,
                call: decided,
                caller,
            });
        }
        let Some(Write { id, call, caller }) = &self.current else {
            actions.append(&mut self.deferred);
            return false;
        };
        let Some(answered) = call.answered() else {
            if self.queue.is_empty() && self.delivery.runs_beside(*id) {
                actions.append(&mut self.deferred);
            }
            if !self.store_asked {
                self.store_asked = true;
                actions.push(
                    match call
                        .request()
                        .expect("an unanswered write asks for something")
                    {
                        StoreRequest::Read { reads } => Action::Read { reads },
                        StoreRequest::Commit { commit } => Action::Commit { commit },
                    },
                );
            }
            return false;
        };
        let (id, caller) = (*id, *caller);
        let result = answered.result.clone();
        if caller == Caller::Client {
            self.current = None;
            if let Some((aside, _)) = self.aside.as_mut() {
                let delivery = &mut self.delivery;
                let asked = aside.result(self.now, result, &mut || delivery.new_id());
                self.route_aside(asked, actions);
            }
            return true;
        }
        match call.committed() {
            Some(committed) => self.held = Some(committed.clone()),
            // A refusal may come from records the session no longer knows.
            None if result.is_err() => self.held = None,
            None => {}
        }
        if !matches!(
            result,
            Ok(WorldResult::Event(_) | WorldResult::EventBatch(_))
        ) && result.is_err()
        {
            self.held = None;
        }
        self.current = None;
        self.delivery
            .world_result(self.now, id, result)
            .expect("the delivery waits on its write");
        true
    }

    /// Ends the machine's wait when it is over. Returns true when it ended
    /// one, which moved the delivery on.
    fn wait(&mut self, actions: &mut Vec<Action>) -> bool {
        if !self.returned.is_empty() && self.delivery.writes_beside_read() {
            let returned = std::mem::take(&mut self.returned);
            self.delivery.steps_returned(0);
            self.delivery.steps_done(self.now, returned);
            return true;
        }
        let (until, steps, linger) = match self.delivery.action() {
            delivery::Action::AwaitSteps { until, .. } => (*until, true, false),
            delivery::Action::Wait(until) => (Some(*until), false, false),
            delivery::Action::Linger(until) => (Some(*until), false, true),
            _ => return false,
        };
        if steps && self.delivery.drains_writes() {
            return false;
        }
        if steps && !self.returned.is_empty() {
            let returned = std::mem::take(&mut self.returned);
            self.delivery.steps_returned(0);
            self.delivery.steps_done(self.now, returned);
            return true;
        }
        if let Some(watch) = &mut self.watch {
            // An orchestrator watches its log while it runs steps inline, and
            // while it waits in the delivery on a World that pushes.
            if steps || self.push {
                let delivery = &mut self.delivery;
                actions.extend(watch.start(self.now, self.push, &mut || delivery.new_id()));
            }
            if watch.take_grew(|event| self.delivery.awaits_own(event)) {
                // The wait's timer stays armed for the next wait until the
                // same time.
                self.delivery.woke(self.now, true);
                return true;
            }
            // A linger lasts only while the World's push is up.
            if linger && !watch.live() {
                self.delivery.feed_down(self.now);
                return true;
            }
        }
        let Some(until) = until else {
            return false;
        };
        if until <= self.now {
            self.wake = None;
            self.delivery.woke(self.now, false);
            return true;
        }
        if self.wake.is_none_or(|(_, at)| at != until) {
            let id = self.delivery.new_id();
            self.wake = Some((id, until));
            actions.push(Action::Timer { id, at: until });
        }
        false
    }
}

/// Refuses a value from the SDK without the `devl` prefix.
fn check_value(value: &EncodedValue) -> Result<(), ProtocolError> {
    match value.devalue() {
        Some(_) => Ok(()),
        None => Err(ProtocolError(
            "a value from the SDK lacks its devl prefix".into(),
        )),
    }
}

/// One client write decided on a Store.
pub struct CallSession {
    call: Result<StoreCall, CallNext>,
}

impl CallSession {
    /// Starts deciding a call.
    pub fn start(start: CallStart) -> Self {
        if start.protocol_version != crate::PROTOCOL_VERSION {
            let message = format!(
                "the host speaks worker protocol {}, the core {}",
                start.protocol_version,
                crate::PROTOCOL_VERSION
            );
            return CallSession {
                call: Err(CallNext::Done {
                    result: Err(crate::rules::errors::internal(message)),
                    lock_handoffs: Vec::new(),
                }),
            };
        }
        CallSession {
            call: Ok(StoreCall::start(
                Caller::Client,
                start.store,
                start.now,
                start.call,
                None,
            )),
        }
    }

    /// What the session needs next.
    pub fn next(&self) -> CallNext {
        match &self.call {
            Err(next) => next.clone(),
            Ok(call) => match call.request() {
                Some(request) => request.into(),
                None => {
                    let answered = call.answered().expect("an answered call");
                    CallNext::Done {
                        result: answered.result.clone(),
                        lock_handoffs: answered.lock_handoffs.clone(),
                    }
                }
            },
        }
    }

    /// Answers what [`CallSession::next`] asked for.
    pub fn send(
        &mut self,
        answer: crate::protocol::store::StoreAnswer,
    ) -> Result<(), ProtocolError> {
        match &mut self.call {
            Ok(call) if call.request().is_some() => call.send(answer).map_err(ProtocolError),
            _ => Err(ProtocolError("answer after the call is done".into())),
        }
    }
}

/// What the delivery's aside needs of its start, with entropy of its own,
/// apart from what the delivery's machine draws.
fn aside_context(start: &Start) -> aside::Context {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(start.entropy.as_bytes());
    hasher.update(b"aside");
    let seed: [u8; 32] = hasher.finalize().into();
    aside::Context {
        host: start.host.clone(),
        codec: start.codec,
        node_version: start.node_version.clone(),
        dynamic_workflows: start.dynamic_workflows,
        deployment_id: start.deployment_id.clone(),
        queue_prefix: queue_prefix(&start.meta.queue_name)
            .unwrap_or(WORKFLOW_QUEUE_PREFIX)
            .to_owned(),
        entropy: Entropy::new(seed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ids::{RunId, StepId};
    use crate::protocol::payload::Payload;
    use crate::protocol::queue::{QueueMeta, QueuePayload, WorkflowInvokePayload};
    use crate::protocol::worker::DeliveryOutcome;

    fn step_start() -> DeliveryStart {
        DeliveryStart {
            protocol_version: crate::PROTOCOL_VERSION,
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: RunId("wrun_1".into()),
                step_id: Some(StepId("step_1".into())),
                step_name: "s".into(),
                ..Default::default()
            })),
            meta: QueueMeta {
                queue_name: "__wkf_workflow_w".into(),
                ..Default::default()
            },
            now: Timestamp(0),
            entropy: Payload::from(vec![0; 32]),
            deployment_id: String::new(),
            base_url: String::new(),
            codec: Default::default(),
            node_version: String::new(),
            dynamic_workflows: false,
            workflow_vms: vec![crate::protocol::sandbox::WorkflowVm::Node],
            workflow_vm: None,
            quickjs: None,
            frozen_identity: false,
            state_records: false,
            awaits_runs: false,
            runtime_deadline: None,
            limits: Default::default(),
            optimizations: Default::default(),
            memory: Default::default(),
        }
    }

    fn feed(answers: Vec<Answer>) -> Feed {
        Feed {
            now: Timestamp(0),
            answers,
        }
    }

    fn result(id: u32) -> Answer {
        Answer::WorldResult {
            id: ActionId(id),
            result: Ok(WorldResult::Done),
        }
    }

    #[test]
    fn refuses_answers_to_what_it_did_not_ask() {
        let (mut session, turn) = Session::start(Arc::default(), step_start());
        assert!(matches!(
            turn.actions.as_slice(),
            [Action::WorldCall {
                id: ActionId(1),
                ..
            }]
        ));
        let step = Answer::StepDone {
            step_id: StepId("step_1".into()),
            outcome: StepOutcome::Completed {
                output: EncodedValue::from_devalue(b"[1]"),
            },
            code_started_at: None,
            wrote_to_run: false,
        };
        assert!(session.feed(feed(vec![step])).is_err());
        assert!(session.feed(feed(vec![result(9)])).is_err());
        assert!(session.feed(feed(Vec::new())).is_err());
        assert!(session.feed(feed(vec![result(1)])).is_ok());
        assert!(session.feed(feed(vec![result(1)])).is_err());
    }

    #[test]
    fn ends_deliveries_it_cannot_run() {
        let mut other_protocol = step_start();
        other_protocol.protocol_version += 1;
        let mut short_entropy = step_start();
        short_entropy.entropy = short_entropy.entropy.0[..31].into();
        for start in [other_protocol, short_entropy] {
            let (mut session, turn) = Session::start(Arc::default(), start);
            assert!(matches!(
                turn.actions.as_slice(),
                [Action::Done {
                    outcome: DeliveryOutcome::Retry { .. },
                    ..
                }]
            ));
            assert!(session.feed(feed(vec![result(1)])).is_err());
        }
    }

    #[test]
    fn refuses_values_without_their_prefix() {
        assert!(check_value(&EncodedValue::from_devalue(b"[1]")).is_ok());
        assert!(check_value(&EncodedValue::from(&b"[1]"[..])).is_err());
    }
}
