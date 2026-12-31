//! The workflow executor: runs workflow code for a delivery's replays.
//!
//! A delivery holds one workflow, on a thread of its own, from the replay
//! that starts it until the delivery ends. A replay that starts with
//! [`Job::StartWorkflow`] discards the workflow the thread holds and makes
//! a fresh future of the workflow function, which replays the run from its
//! start; any other replay carries on with the future the thread holds.
//! The executor applies the replay's jobs one
//! at a time, and after each one polls the workflow until it makes no more
//! progress, so concurrent awaits resolve in the order the log recorded.
//! Workflow code reaches the replay through a thread-local set only while
//! the executor runs it: each durable operation sends its command to the
//! core at the moment workflow code calls it, and awaits the job that
//! settles it.
//!
//! The workflow's thread does not enter Tokio's runtime: workflow code
//! awaits only the SDK's operations, which the replay settles, so a Tokio
//! timer, socket or task it uses panics at once, and the run fails with an
//! error that says so rather than waiting on something no replay records.
//! A wake from outside the replay fails the run at the next poll, and
//! workflow code that waits while it waits on no workflow operation fails
//! it at once, since its wake would come after the delivery ends.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};

use tokio::sync::oneshot;
use workflow_sdk_rs_core::error::ErrorRecord;
use workflow_sdk_rs_core::protocol::entities::HookForceClaim;
use workflow_sdk_rs_core::protocol::ids::{HookId, RunId, StepId, WaitId};
use workflow_sdk_rs_core::protocol::payload::EncodedValue;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply, Job, ReplayResult, RunInfo};
use workflow_sdk_rs_core::session::Session as Delivery;

use crate::Error;
use crate::registry::{Registry, WorkflowEntry, WorkflowFuture};
use crate::replay_check::Script;
use crate::worlds::World;

/// The workflow a delivery holds, run on a thread of its own: workflow code
/// is not `Send`, and stays on the thread between replays. Dropping it
/// discards the workflow.
pub(crate) struct Workflow {
    requests: Option<mpsc::Sender<Request>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// A replay's jobs for the workflow thread, and where to send its result.
struct Request {
    jobs: Vec<Job>,
    /// The workflow function a replay that starts the workflow calls,
    /// or `None` when the deployment does not register it.
    entry: Option<&'static WorkflowEntry>,
    reply: oneshot::Sender<ReplayResult>,
}

impl Workflow {
    /// Returns the workflow of a delivery, holding nothing until its first
    /// replay.
    pub(crate) fn new(world: &Arc<dyn World>, delivery: &Arc<Mutex<Delivery>>) -> Self {
        let (requests, receiver) = mpsc::channel::<Request>();
        let world = world.clone();
        let delivery = delivery.clone();
        let check = crate::replay_check::enabled();
        let thread = std::thread::Builder::new()
            .name("workflow".to_owned())
            .spawn(move || {
                let mut live = None;
                for request in receiver {
                    let result = replay(&mut live, &world, &delivery, request, check);
                    if let Some((reply, result)) = result {
                        let _ = reply.send(result);
                    }
                }
            })
            .expect("the system cannot start a thread");
        Workflow {
            requests: Some(requests),
            thread: Some(thread),
        }
    }

    /// Runs workflow code for a replay's jobs and returns where it
    /// stopped, or `None` when the workflow's thread ended without
    /// answering.
    pub(crate) async fn replay(&self, registry: &Registry, jobs: Vec<Job>) -> Option<ReplayResult> {
        let entry = match jobs.first() {
            Some(Job::StartWorkflow { run, .. }) => registry.workflow_entry(&run.workflow_name),
            _ => None,
        };
        let (reply, answer) = oneshot::channel();
        let request = Request { jobs, entry, reply };
        self.requests.as_ref()?.send(request).ok()?;
        // A paused Tokio clock advances once every task waits, and would
        // while the workflow's thread runs: waiting on a blocking task
        // holds it back, as Tokio holds it while one runs.
        #[cfg(feature = "testing")]
        if tokio::runtime::Handle::try_current().is_ok() {
            return tokio::task::spawn_blocking(move || answer.blocking_recv().ok())
                .await
                .ok()
                .flatten();
        }
        answer.await.ok()
    }
}

impl Drop for Workflow {
    fn drop(&mut self) {
        // The thread drops the workflow it holds once it has no more
        // replays to take.
        self.requests.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Runs a replay's jobs on the workflow thread and returns where the
/// workflow stopped, with where to send it. The workflow stays in `live`
/// while it is blocked.
fn replay(
    live: &mut Option<Live>,
    world: &Arc<dyn World>,
    delivery: &Arc<Mutex<Delivery>>,
    request: Request,
    check: bool,
) -> Option<(oneshot::Sender<ReplayResult>, ReplayResult)> {
    let Request { jobs, entry, reply } = request;
    let mut jobs = jobs.into_iter().peekable();
    if let Some(Job::StartWorkflow { .. }) = jobs.peek() {
        let Some(Job::StartWorkflow { at, input, run, .. }) = jobs.next() else {
            unreachable!("the first job starts the workflow");
        };
        *live = None;
        let Some(entry) = entry else {
            let error = Error::workflow_not_registered(&run.workflow_name);
            return Some((
                reply,
                ReplayResult::Failed {
                    error: encoded(error.to_devalue()),
                    error_code: String::new(),
                    report: None,
                },
            ));
        };
        let script = Script::new(check);
        let replay = Rc::new(Replay::new(world.clone(), delivery.clone(), run, script));
        replay.now.set(at);
        let input = text(&input);
        replay.script.started(at, &input);
        *live = Some(Live::start(replay, entry, input));
    }
    // A replay that resumes a workflow the thread does not hold has
    // no answer: the delivery ends as the thread's did.
    let workflow = live.as_mut()?;
    let mut result = workflow.run(jobs);
    // Workflow code that waits on no workflow operation awaits a future
    // that only something outside the replay can wake, which would wake it
    // after the delivery ends, where no replay takes the wake.
    if matches!(result, ReplayResult::Suspended { .. }) && !workflow.replay.waits_on_operations() {
        result = ReplayResult::Failed {
            error: encoded(foreign_wake_error().to_devalue()),
            error_code: String::new(),
            report: None,
        };
    }
    let entry = workflow.entry;
    if let Some(error) =
        crate::replay_check::check(&workflow.replay, entry, world, delivery, &result)
    {
        result = ReplayResult::Failed {
            error: encoded(error.to_devalue()),
            error_code: String::new(),
            report: None,
        };
    }
    if !matches!(result, ReplayResult::Suspended { .. }) {
        *live = None;
    }
    Some((reply, result))
}

/// A workflow the thread holds: its replay, and the future of the
/// workflow function, parked where it waits.
pub(crate) struct Live {
    replay: Rc<Replay>,
    entry: &'static WorkflowEntry,
    root: Option<WorkflowFuture>,
    woken: Arc<Flag>,
    waker: Waker,
}

impl Live {
    /// Starts the workflow function `entry` on `input` in `replay`.
    pub(crate) fn start(replay: Rc<Replay>, entry: &'static WorkflowEntry, input: String) -> Self {
        let root = {
            let _current = Current::enter(replay.clone());
            (entry.run)(input)
        };
        Live::new(replay, entry, root)
    }

    fn new(replay: Rc<Replay>, entry: &'static WorkflowEntry, root: WorkflowFuture) -> Self {
        let woken = Arc::new(Flag {
            woken: AtomicBool::new(true),
            inside: AtomicBool::new(false),
            foreign: AtomicBool::new(false),
            thread: std::thread::current().id(),
        });
        let waker = Waker::from(woken.clone());
        Live {
            replay,
            entry,
            root: Some(root),
            woken,
            waker,
        }
    }

    /// Applies jobs one at a time, running workflow code after each until
    /// it makes no more progress, and returns where it stopped.
    pub(crate) fn run(&mut self, jobs: impl Iterator<Item = Job>) -> ReplayResult {
        let replay = self.replay.clone();
        let _current = Current::enter(replay.clone());
        let _inside = Inside::enter(self.woken.clone());
        if let Some(result) = self.poll() {
            return result;
        }
        for job in jobs {
            replay.script.applied(&job);
            replay.apply(job);
            if let Some(result) = self.poll() {
                return result;
            }
        }
        ReplayResult::Suspended {
            observed_hooks: Some(replay.observed_hooks()),
        }
    }

    /// Polls the workflow while it is woken; returns where it ended, or
    /// `None` while it waits.
    fn poll(&mut self) -> Option<ReplayResult> {
        let replay = &self.replay;
        let future = self.root.as_mut().expect("a live workflow has its future");
        loop {
            if self.woken.foreign.load(Ordering::SeqCst) {
                return Some(ReplayResult::Failed {
                    error: encoded(foreign_wake_error().to_devalue()),
                    error_code: String::new(),
                    report: None,
                });
            }
            if !self.woken.woken.swap(false, Ordering::SeqCst) {
                return None;
            }
            let mut cx = Context::from_waker(&self.waker);
            let polled =
                std::panic::catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut cx)));
            if replay.stopped.get() {
                return Some(ReplayResult::Stopped);
            }
            if let Some(error) = replay.failure.borrow_mut().take() {
                return Some(ReplayResult::Failed {
                    error,
                    error_code: String::new(),
                    report: None,
                });
            }
            let ended = match polled {
                Ok(Poll::Ready(Ok(output))) => ReplayResult::Completed {
                    output: encoded(output),
                },
                Ok(Poll::Ready(Err(error))) => ReplayResult::Failed {
                    error: encoded(error),
                    error_code: String::new(),
                    report: None,
                },
                Ok(Poll::Pending) => continue,
                Err(panic) => {
                    let error = workflow_panic(panic.as_ref());
                    return Some(ReplayResult::Failed {
                        error: encoded(error.to_devalue()),
                        error_code: String::new(),
                        report: None,
                    });
                }
            };
            return Some(ended);
        }
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        // Workflow code dropped with its workflow knows not to act.
        let _current = Current::enter(self.replay.clone());
        self.replay.closing.set(true);
        let root = self.root.take();
        let _ = std::panic::catch_unwind(AssertUnwindSafe(move || drop(root)));
    }
}

/// The replay workflow code runs in.
pub(crate) struct Replay {
    /// The World the run belongs to, which the runs it starts are created
    /// in.
    pub(crate) world: Arc<dyn World>,
    delivery: Arc<Mutex<Delivery>>,
    pub(crate) run: RunInfo,
    /// The replay clock: the `at` of the last job applied.
    pub(crate) now: Cell<Timestamp>,
    /// Set when a divergence stopped the replay.
    stopped: Cell<bool>,
    /// Set once the workflow is discarded, while it drops its future.
    pub(crate) closing: Cell<bool>,
    /// The error that fails the run, set where workflow code cannot return
    /// one.
    failure: RefCell<Option<EncodedValue>>,
    pub(crate) steps: RefCell<HashMap<StepId, Result<EncodedValue, EncodedValue>>>,
    pub(crate) waits: RefCell<HashMap<WaitId, ()>>,
    pub(crate) hooks: RefCell<HashMap<HookId, HookState>>,
    /// The values of the runs workflow code awaits, by await.
    runs: RefCell<HashMap<String, Result<EncodedValue, EncodedValue>>>,
    attributes: RefCell<HashMap<String, ()>>,
    rates: RefCell<HashMap<String, RateOutcome>>,
    locks: RefCell<HashMap<String, LockState>>,
    /// The slots workflow code holds, in the order it got them: from a lock
    /// call's resolution until its release.
    held: RefCell<Vec<HeldSlot>>,
    /// The run's durable abort signals.
    pub(crate) aborts: RefCell<crate::cancel::Aborts>,
    /// What the replay does with workflow code's commands.
    pub(crate) script: Script,
    /// The wakers of the futures that wait on each key: several futures
    /// may wait on one, such as two awaits of one hook.
    wakers: RefCell<HashMap<Key, Vec<Waker>>>,
}

/// How a rate limit call settled: it went ahead, or its slot was past its
/// longest wait.
pub(crate) type RateOutcome = Result<(), Option<Timestamp>>;

/// How a lock call settled: the held slot's fencing token and lease, or
/// the reason and the World's most concurrency it failed with.
pub(crate) type LockOutcome = Result<(u64, Timestamp), (String, Option<u64>)>;

/// What a lock call has received.
#[derive(Default)]
pub(crate) struct LockState {
    pub(crate) outcome: Option<LockOutcome>,
    /// Whether the slot was still held, and whether its lease had run out.
    pub(crate) released: Option<(bool, bool)>,
}

/// A slot workflow code holds.
pub(crate) struct HeldSlot {
    pub(crate) lock_id: String,
    pub(crate) key: String,
    pub(crate) fencing_token: u64,
    pub(crate) lease_expires_at: Timestamp,
}

/// What a hook has received.
#[derive(Default)]
pub(crate) struct HookState {
    pub(crate) created: bool,
    pub(crate) conflict: Option<RunId>,
    /// The message a forced hook's conflict fails with when the World
    /// does not support forcing.
    pub(crate) force_unsupported: Option<String>,
    /// The hook that took the token with a forced claim.
    pub(crate) claimed: Option<HookForceClaim>,
    pub(crate) payloads: VecDeque<EncodedValue>,
}

/// What a future of workflow code waits on.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Step(StepId),
    Wait(WaitId),
    Hook(HookId),
    Attributes(String),
    Rate(String),
    Lock(String),
    /// An await of a run's value.
    Run(String),
}

impl Replay {
    pub(crate) fn new(
        world: Arc<dyn World>,
        delivery: Arc<Mutex<Delivery>>,
        run: RunInfo,
        script: Script,
    ) -> Self {
        Replay {
            world,
            delivery,
            now: Cell::new(run.started_at),
            run,
            stopped: Cell::new(false),
            closing: Cell::new(false),
            failure: RefCell::new(None),
            steps: RefCell::default(),
            waits: RefCell::default(),
            hooks: RefCell::default(),
            runs: RefCell::default(),
            attributes: RefCell::default(),
            rates: RefCell::default(),
            locks: RefCell::default(),
            held: RefCell::default(),
            aborts: RefCell::default(),
            script,
            wakers: RefCell::default(),
        }
    }

    /// Sends a command. A divergence stops the replay, and a rejection fails
    /// the run with `FatalError(message)`, as the SDK throws it where the
    /// workflow made the call; both answer `None`.
    pub(crate) fn command(&self, command: Command) -> Option<CommandReply> {
        match self.try_command(command)? {
            Ok(reply) => Some(reply),
            Err(error) => {
                self.fail(error.into_fatal().to_devalue());
                None
            }
        }
    }

    /// Sends a command and returns a rejection as the error it throws, for
    /// calls that return their errors to workflow code. A divergence stops
    /// the replay and answers `None`.
    pub(crate) fn try_command(&self, command: Command) -> Option<Result<CommandReply, Error>> {
        if self.stopped.get() || self.failure.borrow().is_some() {
            return None;
        }
        let reply = self.script.command(command, |command| {
            self.delivery
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .command(command)
        });
        match reply {
            Ok(CommandReply::Diverged { .. }) => {
                self.stopped.set(true);
                None
            }
            Ok(CommandReply::Rejected {
                message,
                name,
                code,
                fields,
            }) => Some(Err(crate::rejection::error(message, name, &code, &fields))),
            Ok(reply) => Some(Ok(reply)),
            Err(error) => {
                self.fail(Error::new(error.to_string()).to_devalue());
                None
            }
        }
    }

    /// Fails the run with an error, as devalue text.
    pub(crate) fn fail(&self, error: String) {
        self.failure.borrow_mut().get_or_insert(encoded(error));
    }

    /// Returns a step's result once its job arrived, registering the waker
    /// otherwise.
    pub(crate) fn step_result(
        &self,
        step: &StepId,
        cx: &Context<'_>,
    ) -> Option<Result<EncodedValue, EncodedValue>> {
        let result = self.steps.borrow_mut().remove(step);
        if result.is_none() {
            self.register(Key::Step(step.clone()), cx);
        }
        result
    }

    /// Returns an awaited run's value once its job arrived, registering the
    /// waker otherwise.
    pub(crate) fn run_awaited(
        &self,
        await_id: &str,
        cx: &Context<'_>,
    ) -> Option<Result<EncodedValue, EncodedValue>> {
        let result = self.runs.borrow_mut().remove(await_id);
        if result.is_none() {
            self.register(Key::Run(await_id.to_owned()), cx);
        }
        result
    }

    /// Reports whether a wait fired, registering the waker otherwise.
    pub(crate) fn wait_fired(&self, wait: &WaitId, cx: &Context<'_>) -> bool {
        let fired = self.waits.borrow().contains_key(wait);
        if !fired {
            self.register(Key::Wait(wait.clone()), cx);
        }
        fired
    }

    /// Reports whether an attribute write is recorded, registering the waker
    /// otherwise.
    pub(crate) fn attributes_set(&self, id: &str, cx: &Context<'_>) -> bool {
        let set = self.attributes.borrow().contains_key(id);
        if !set {
            self.register(Key::Attributes(id.to_owned()), cx);
        }
        set
    }

    /// Returns a rate limit call's outcome once it settled, registering
    /// the waker otherwise.
    pub(crate) fn rate_settled(&self, rate: &str, cx: &Context<'_>) -> Option<RateOutcome> {
        let outcome = self.rates.borrow().get(rate).cloned();
        if outcome.is_none() {
            self.register(Key::Rate(rate.to_owned()), cx);
        }
        outcome
    }

    /// Reads a lock call's state; `poll` returns `None` to wait for the
    /// call's next job.
    pub(crate) fn poll_lock<T>(
        &self,
        lock: &str,
        cx: &Context<'_>,
        poll: impl FnOnce(&LockState) -> Option<T>,
    ) -> Option<T> {
        let result = poll(self.locks.borrow_mut().entry(lock.to_owned()).or_default());
        if result.is_none() {
            self.register(Key::Lock(lock.to_owned()), cx);
        }
        result
    }

    /// Records a slot workflow code holds from now on.
    pub(crate) fn hold(&self, slot: HeldSlot) {
        self.held.borrow_mut().push(slot);
    }

    /// Forgets a slot workflow code gave back.
    pub(crate) fn let_go(&self, lock_id: &str) {
        self.held
            .borrow_mut()
            .retain(|slot| slot.lock_id != lock_id);
    }

    /// The SDK's `LockLostError` for the first slot workflow code holds
    /// whose lease has passed by the replay clock, as the SDK's
    /// `lockLeaseLost` finds it: nothing more may run under it.
    pub(crate) fn lease_lost(&self) -> Option<Error> {
        let now = self.now.get();
        let held = self.held.borrow();
        let slot = held.iter().find(|slot| now >= slot.lease_expires_at)?;
        let record = ErrorRecord::lock_lost(&slot.key, slot.fencing_token, slot.lease_expires_at);
        Some(Error::from_devalue(&record.to_devalue()))
    }

    /// Reads a hook's state; `poll` returns `None` to wait for the hook's
    /// next job.
    pub(crate) fn poll_hook<T>(
        &self,
        hook: &HookId,
        cx: &Context<'_>,
        poll: impl FnOnce(&mut HookState) -> Option<T>,
    ) -> Option<T> {
        let mut hooks = self.hooks.borrow_mut();
        let result = poll(hooks.entry(hook.clone()).or_default());
        if result.is_none() {
            self.register(Key::Hook(hook.clone()), cx);
        }
        result
    }

    /// Reports whether workflow code waits on a workflow operation: a
    /// step, sleep, hook, attribute write, rate limit or lock call, or run
    /// it awaits, or a recorded abort signal or timeout. A future of one
    /// that workflow code dropped still counts.
    fn waits_on_operations(&self) -> bool {
        self.wakers
            .borrow()
            .values()
            .any(|waiting| !waiting.is_empty())
            || crate::cancel::pending(&self.aborts.borrow())
    }

    /// The hooks workflow code waits on, in order. A future of one that
    /// workflow code dropped still counts.
    fn observed_hooks(&self) -> Vec<HookId> {
        let mut hooks: Vec<HookId> = self
            .wakers
            .borrow()
            .iter()
            .filter(|(_, waiting)| !waiting.is_empty())
            .filter_map(|(key, _)| match key {
                Key::Hook(hook) => Some(hook.clone()),
                _ => None,
            })
            .collect();
        hooks.sort();
        hooks
    }

    /// Registers the waker of a future that waits on `key`, beside the
    /// others that wait on it; a waker already registered is kept once.
    pub(crate) fn register(&self, key: Key, cx: &Context<'_>) {
        let mut wakers = self.wakers.borrow_mut();
        let waiting = wakers.entry(key).or_default();
        if !waiting.iter().any(|waker| waker.will_wake(cx.waker())) {
            waiting.push(cx.waker().clone());
        }
    }

    /// Records a step's result; returns the key of what it wakes.
    fn step_resolved(
        &self,
        at: Timestamp,
        step_id: StepId,
        result: Result<EncodedValue, EncodedValue>,
    ) -> Key {
        self.now.set(at);
        self.steps.borrow_mut().insert(step_id.clone(), result);
        Key::Step(step_id)
    }

    /// Records an awaited run's value; returns the key of what it wakes.
    fn run_resolved(
        &self,
        at: Timestamp,
        await_id: String,
        result: Result<EncodedValue, EncodedValue>,
    ) -> Key {
        self.now.set(at);
        self.runs.borrow_mut().insert(await_id.clone(), result);
        Key::Run(await_id)
    }

    fn apply(&self, job: Job) {
        let key = match job {
            Job::StartWorkflow { .. } => return,
            Job::StepCompleted {
                at,
                correlation_id: step_id,
                output,
            } => self.step_resolved(at, step_id, Ok(output)),
            Job::StepFailed {
                at,
                correlation_id: step_id,
                error,
            } => self.step_resolved(at, step_id, Err(error)),
            Job::ChildRunCompleted {
                at,
                await_id,
                output,
            } => self.run_resolved(at, await_id, Ok(output)),
            Job::ChildRunFailed {
                at,
                await_id,
                error,
            } => self.run_resolved(at, await_id, Err(error)),
            Job::Aborted {
                at,
                hook_id,
                reason,
            } => {
                self.now.set(at);
                crate::cancel::aborted(self, &hook_id, reason.as_ref());
                return;
            }
            Job::WaitCompleted {
                at,
                correlation_id: wait_id,
            } => {
                self.now.set(at);
                self.waits.borrow_mut().insert(wait_id.clone(), ());
                crate::cancel::wait_fired(self, &wait_id);
                Key::Wait(wait_id)
            }
            Job::HookCreated { at, hook_id } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| hook.created = true);
                Key::Hook(hook_id)
            }
            Job::HookReceived {
                at,
                hook_id,
                payload,
                ..
            } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| hook.payloads.push_back(payload));
                Key::Hook(hook_id)
            }
            Job::HookConflict {
                at,
                hook_id,
                conflicting_run_id,
                force_unsupported,
            } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| {
                    hook.conflict = Some(conflicting_run_id);
                    hook.force_unsupported = force_unsupported;
                });
                Key::Hook(hook_id)
            }
            Job::HookClaimed {
                at,
                hook_id,
                claimed_by,
            } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| hook.claimed = Some(claimed_by));
                Key::Hook(hook_id)
            }
            Job::AttributesSet { attributes_id } => {
                self.attributes
                    .borrow_mut()
                    .insert(attributes_id.clone(), ());
                Key::Attributes(attributes_id)
            }
            Job::RateAcquired { at, rate_id } => {
                self.now.set(at);
                self.rates.borrow_mut().insert(rate_id.clone(), Ok(()));
                Key::Rate(rate_id)
            }
            Job::RateFailed {
                at,
                rate_id,
                acquire_at,
            } => {
                self.now.set(at);
                self.rates
                    .borrow_mut()
                    .insert(rate_id.clone(), Err(acquire_at));
                Key::Rate(rate_id)
            }
            Job::LockAcquired {
                at,
                lock_id,
                fencing_token,
                lease_expires_at,
            } => {
                self.now.set(at);
                self.lock(&lock_id, |lock| {
                    lock.outcome = Some(Ok((fencing_token, lease_expires_at)));
                });
                Key::Lock(lock_id)
            }
            Job::LockFailed {
                at,
                lock_id,
                reason,
                max_concurrency,
            } => {
                self.now.set(at);
                self.lock(&lock_id, |lock| {
                    lock.outcome = Some(Err((reason, max_concurrency)));
                });
                Key::Lock(lock_id)
            }
            Job::LockReleased {
                at,
                lock_id,
                released,
                lease_expired,
            } => {
                self.now.set(at);
                self.lock(&lock_id, |lock| {
                    lock.released = Some((released, lease_expired));
                });
                Key::Lock(lock_id)
            }
        };
        let waiting = self.wakers.borrow_mut().remove(&key);
        for waker in waiting.into_iter().flatten() {
            waker.wake();
        }
    }

    fn lock(&self, lock: &str, change: impl FnOnce(&mut LockState)) {
        change(self.locks.borrow_mut().entry(lock.to_owned()).or_default());
    }

    fn hook(&self, hook: &HookId, change: impl FnOnce(&mut HookState)) {
        change(self.hooks.borrow_mut().entry(hook.clone()).or_default());
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Rc<Replay>>> = const { RefCell::new(None) };
}

/// Calls `f` with the replay the current thread runs workflow code in, or
/// returns `None` outside workflow code.
pub(crate) fn with_replay<R>(f: impl FnOnce(&Replay) -> R) -> Option<R> {
    let replay = CURRENT.with(|current| current.borrow().clone())?;
    Some(f(&replay))
}

/// Reports whether the current thread runs workflow code.
pub(crate) fn in_workflow() -> bool {
    CURRENT.with(|current| current.borrow().is_some())
}

/// Sets the current replay until dropped.
struct Current(Option<Rc<Replay>>);

impl Current {
    fn enter(replay: Rc<Replay>) -> Self {
        Current(CURRENT.with(|current| current.borrow_mut().replace(replay)))
    }
}

impl Drop for Current {
    fn drop(&mut self) {
        let previous = self.0.take();
        CURRENT.with(|current| *current.borrow_mut() = previous);
    }
}

/// A future that never resolves: workflow code that waits on it stops
/// where the replay stopped or failed.
pub(crate) struct Halted;

impl Future for Halted {
    type Output = std::convert::Infallible;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Pending
    }
}

/// The root waker: it marks the workflow for another poll. Only the
/// executor wakes it, on the workflow's thread while it applies a replay's
/// jobs and polls: any other wake comes from a future that is not a
/// workflow operation, such as one another thread or runtime completes,
/// which no replay would repeat, and fails the run.
struct Flag {
    woken: AtomicBool,
    /// Set while the executor applies jobs and polls.
    inside: AtomicBool,
    /// Set by a wake from outside the executor.
    foreign: AtomicBool,
    /// The workflow's thread.
    thread: std::thread::ThreadId,
}

impl Flag {
    fn woken(&self) {
        if !self.inside.load(Ordering::SeqCst) || std::thread::current().id() != self.thread {
            self.foreign.store(true, Ordering::SeqCst);
        }
        self.woken.store(true, Ordering::SeqCst);
    }
}

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.woken();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken();
    }
}

/// Marks the executor as applying jobs and polling until dropped.
struct Inside(Arc<Flag>);

impl Inside {
    fn enter(flag: Arc<Flag>) -> Self {
        flag.inside.store(true, Ordering::SeqCst);
        Inside(flag)
    }
}

impl Drop for Inside {
    fn drop(&mut self) {
        self.0.inside.store(false, Ordering::SeqCst);
    }
}

/// The error a run fails with when workflow code awaited a future that
/// something outside the replay woke.
fn foreign_wake_error() -> Error {
    Error::new("workflow code awaited a future that is not a workflow operation")
}

/// Returns devalue text as the value the core takes: `devl`, then the text.
pub(crate) fn encoded(text: String) -> EncodedValue {
    EncodedValue::from_devalue(text.as_bytes())
}

/// Returns the devalue text of a value from the core.
pub(crate) fn text(value: &EncodedValue) -> String {
    String::from_utf8_lossy(value.devalue().unwrap_or(&value.0)).into_owned()
}

/// The error a panic of workflow code fails its run with. Workflow code
/// runs on a thread of its own, outside Tokio's runtime, so a Tokio timer,
/// I/O or task it uses panics at once; the error names Tokio, with the
/// panic as its cause.
fn workflow_panic(panic: &(dyn std::any::Any + Send)) -> Error {
    let message = panic_message(panic);
    if message.contains("Tokio 1.x") {
        return Error::new("workflow code used Tokio").with_cause(Error::new(message));
    }
    Error::new(message)
}

pub(crate) fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        format!("panicked: {message}")
    } else if let Some(message) = panic.downcast_ref::<String>() {
        format!("panicked: {message}")
    } else {
        "panicked".to_owned()
    }
}
