//! Activating the workflow: the replay of the run from its log, and the jobs
//! that come after it within the delivery.
//!
//! The SDK holds one workflow per delivery, parked between activations. The
//! delivery's first activation starts it with [`Job::StartWorkflow`] and
//! every job the log holds, which replays the run from its start. After
//! that, each activation holds only the jobs the log gained since the last
//! one, and the workflow takes them where it stopped, as the Workflow SDK's
//! retained VM session does.
//!
//! The workflow the SDK holds is a function of the jobs it took, in the
//! order it took them, and of the replies to its commands. Before an
//! activation carries on with it, the core checks that a replay from the
//! start would have given it the same: that the jobs it took are the start
//! of the log's jobs, and that no event the log gained since would have
//! answered one of its commands otherwise. When either fails, or the log was
//! read again after an incomplete report, the activation starts the workflow
//! over with [`Job::StartWorkflow`].
//!
//! Some of the log's jobs are the core's own: those of the waits for runs
//! the workflow awaits ([`super::children`]), which the core applies where
//! the log holds them, and those of abort controllers, which reach the
//! workflow as [`Job::Aborted`]. An activation hands the workflow the jobs
//! before the first of the core's own, applies that one once the workflow
//! took them, and goes on. While the log holds the workflow's child-run
//! completion hook, the core only knows which of the log's waits and steps
//! are its own once the workflow took the jobs before them, so it hands the
//! workflow one job at a time.

use super::consumed::RUN_ENDS;
use crate::hash::{HashMap, HashSet};
use std::collections::VecDeque;
use std::collections::hash_map::Entry;

use super::children::{ChildJob, Children, OwnJob};
use super::inline::InlineRun;
use super::{OrchestratorDelivery, Pass, State, attributes, event_correlation_ulid, locks};
use crate::delivery::{Action, retry};
use crate::devalue;
use crate::envelope;
use crate::protocol::client::ResolveData;
use crate::protocol::event::{Event, EventKind, EventType, LockAcquiredData, WaitCompletedData};
use crate::protocol::ids::{HookId, StepId, WaitId};
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::sandbox::WorkflowVm;
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    ABORT_TOKEN_PREFIX, DeliveryOutcome, Job, LogLevel, LogRecord, READ_FINISHED_RUNS_STEP,
    READ_RETURN_VALUE_STEP, ReplayResult,
};
use crate::protocol::world::{RunsGetInput, WorldCall};
use crate::seed::{RunSeed, run_created_at};
use crate::state::state_source_id;

impl OrchestratorDelivery {
    /// Ends the delivery when the log holds a terminal event of the run, such
    /// as a `run_cancelled` a write's report brought in, before it writes
    /// anything more, as the SDK's node orchestrator checks before each pass.
    /// Its QuickJS orchestrator goes on to the write the World refuses.
    pub(super) fn run_end_found(&mut self) -> Option<Action> {
        if !matches!(self.engine(), Ok(WorkflowVm::Node)) {
            return None;
        }
        let (_, event) = self
            .log
            .events
            .of(&RUN_ENDS)
            .find(|(_, event)| event.run_id == self.message.run_id)?;
        let record = LogRecord::new(LogLevel::Debug, "Run reached terminal event, exiting")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("eventType", event.kind.event_type().as_str())
            .with("eventId", event.event_id.0.clone());
        self.log(record);
        self.found_ended();
        self.record_ended();
        Some(Action::Done(DeliveryOutcome::Ack))
    }

    /// Activates the workflow with what the log holds for it: the jobs it
    /// has not taken, when the workflow the SDK holds is in step with the
    /// log, and otherwise a replay from the start.
    pub(super) fn replay(&mut self, now: Timestamp) -> Action {
        if let Some(action) = self.run_end_found() {
            return action;
        }
        // The outcomes that returned before the workflow takes the events
        // the log gained go before them, where their marks put them.
        if self.returned_waiting > 0 && self.running.iter().any(InlineRun::marked) {
            self.passes -= 1;
            // The log is whole again, so they may go ahead in it.
            let retains = !self.restart && self.start.optimizations.retains_workflow();
            let jobs = self.log.events.activations();
            let retained = self
                .pass
                .as_ref()
                .is_some_and(|pass| retains && self.in_step(pass, &jobs).is_some());
            self.repaired(now, retained);
            return self.wait_inline(now);
        }
        self.undecide();
        let node = matches!(self.engine(), Ok(WorkflowVm::Node));
        if self
            .event_limit()
            .is_some_and(|limit| self.workflow_events() >= limit as usize)
        {
            return self.fail_max_events();
        }
        // As the SDK's orchestrator replays a log without its creation (a
        // legacy run, or a World whose log starts later): the input is the
        // run's, read with all its data. A sandboxed engine reads it from
        // the events it is given.
        if node
            && self.log.restored == 0
            && self.log.creation().is_none()
            && self.run_input.is_none()
        {
            self.state = State::ReadInput;
            return Action::Effects(vec![WorldCall::RunsGet(RunsGetInput {
                run_id: self.message.run_id.clone(),
                resolve_data: ResolveData::All,
            })]);
        }
        self.warn();
        self.rename_taken();
        match self.engine() {
            Ok(WorkflowVm::Node) => {}
            Ok(engine) => return self.sandbox_replay(now, engine),
            Err(message) => return self.fail_setup(message),
        }
        let jobs = self.log.events.activations();
        let restart = std::mem::take(&mut self.restart);
        self.replay_began = now;
        if let Some(resume) = &mut self.resume {
            resume.replay_started(now);
        }
        let retains = !restart && self.start.optimizations.retains_workflow();
        let pass = self.pass.take().filter(|_| retains).and_then(|pass| {
            let late = self.in_step(&pass, &jobs)?;
            Some((pass, late))
        });
        self.repaired(now, pass.is_some());
        // The SDK's turbo log takes the `run_started` in once it is answered.
        let events = self.log.events.len() - usize::from(self.channel.starts_run());
        let record = LogRecord::new(LogLevel::Debug, "Starting workflow execution")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("loopIteration", self.passes)
            .with("eventCount", events as u64)
            .with(
                "executionMode",
                if pass.is_some() { "retained" } else { "replay" },
            );
        self.log(record);
        match pass {
            Some((pass, late)) => {
                self.replay_retained = true;
                self.resume(now, pass, &jobs, &late)
            }
            None => {
                self.replay_retained = false;
                self.start_over(&jobs)
            }
        }
    }

    /// Replays the workflow from its start against the log: a fresh pass,
    /// and an activation that starts with [`Job::StartWorkflow`] and holds
    /// every job of the log.
    fn start_over(&mut self, indexes: &[usize]) -> Action {
        let run = self.run();
        let seed = match RunSeed::new(&run.run_id.0, &run.workflow_name, &run.deployment_id) {
            Ok(seed) => seed,
            Err(error) => return retry(format!("run {}: {error}", run.run_id.0)),
        };
        // The replay clock starts at the time in the run's ID, as the
        // Workflow SDK's does, so every replay reads the same times.
        let started = run_created_at(&run.run_id.0)
            .map(|time| Timestamp(time as i64))
            .unwrap_or(run.created_at);
        let Some(created) = self
            .log
            .creation()
            .map(|created| &created.input)
            .or(self.run_input.as_ref())
        else {
            unreachable!("the run's input was read");
        };
        let input = match envelope::open_value(&created.0, self.keys.as_ref()) {
            Ok(input) => EncodedValue::from(input),
            Err(error) => {
                let message = format!("run {}'s input: {error}", run.run_id.0);
                self.note_unopened(&error);
                return self.retry_or_fail(message);
            }
        };
        let start = Job::StartWorkflow {
            at: started,
            input: input.clone(),
            run: self.run_info(),
            state_records: self.host_keeps_state(),
        };
        let serial = self.holds_completion_hook();
        self.pass = Some(Pass {
            seed,
            reached: HashSet::default(),
            attributes: Vec::new(),
            rates: Vec::new(),
            locks: Vec::new(),
            releases: Vec::new(),
            steps: Vec::new(),
            waits: Vec::new(),
            hooks: Vec::new(),
            start_hook_bound: false,
            divergence: None,
            observed: None,
            holds_hook: false,
            late: 0,
            taken: indexes
                .iter()
                .map(|&index| self.log.events[index].event_id.clone())
                .collect(),
            seen: self
                .log
                .events
                .iter()
                .map(|event| event.event_id.clone())
                .collect(),
            queued: indexes.iter().copied().collect(),
            clock: started,
            serial,
            children: Children::default(),
            aborted: HashSet::default(),
            state: std::cell::RefCell::new(self.state_context()),
        });
        self.log.events.mark();
        self.add_source(&state_source_id(None), &input);
        self.unseen_events = false;
        self.state = State::Replaying;
        // The workflow starts before it takes a job, so its first
        // activation holds none when the first is the core's own.
        let mut jobs = vec![start];
        match self.segment(true) {
            Ok(segment) => jobs.extend(segment),
            Err(message) => return self.retry_or_fail(message),
        }
        Action::Replay(jobs)
    }

    /// Activates the workflow the SDK holds with the jobs it has not taken.
    /// With none, the workflow stays blocked where it is, so the delivery
    /// goes on as if it yielded, without activating it.
    fn resume(
        &mut self,
        now: Timestamp,
        mut pass: Pass,
        indexes: &[usize],
        late: &[usize],
    ) -> Action {
        pass.late = late.len();
        pass.children.jobs_joined(late.len());
        pass.queued.extend(late);
        pass.queued
            .extend(&indexes[pass.taken.len() + late.len()..]);
        // What the log held as the pass last took it needs no other look.
        let (seen, taken) = self.log.events.unchanged();
        let taken = taken.min(pass.taken.len());
        pass.taken.truncate(taken);
        pass.taken.extend(
            indexes[taken..]
                .iter()
                .map(|&index| self.log.events[index].event_id.clone()),
        );
        for event in &self.log.events[seen..] {
            if !pass.seen.contains(&event.event_id) {
                pass.seen.insert(event.event_id.clone());
            }
        }
        self.log.events.mark();
        pass.serial = pass.serial || self.holds_completion_hook();
        let observed_hooks = pass
            .observed
            .as_ref()
            .map(|hooks| hooks.iter().cloned().map(HookId).collect());
        self.pass = Some(pass);
        self.unseen_events = false;
        self.state = State::Replaying;
        self.on_replayed(now, ReplayResult::Suspended { observed_hooks })
            .unwrap_or_else(|message| self.retry_or_fail(message))
    }

    /// Returns the workflow's next activation within the replay: the jobs
    /// it has yet to take up to the next of the core's own, applying the
    /// core's own jobs before them. None once the workflow took every job,
    /// or the core's own replay diverged, which the caller finds on the
    /// pass.
    pub(super) fn next_activation(&mut self) -> Result<Option<Vec<Job>>, String> {
        loop {
            self.children_before_wait()?;
            let pass = self
                .pass
                .as_ref()
                .expect("a replaying orchestrator has a pass");
            if pass.divergence.is_some() || pass.queued.is_empty() {
                return Ok(None);
            }
            let jobs = self.segment(false)?;
            if !jobs.is_empty() {
                return Ok(Some(jobs));
            }
        }
    }

    /// Takes the queued jobs up to the next of the core's own, or applies
    /// that one when it is first. While the log holds the completion hook,
    /// a job the waits for runs may own ends the activation before it, so
    /// the workflow first sends the commands that tell whose it is. `first`
    /// is the activation that starts the workflow, which takes its jobs
    /// after the workflow ran to its first wait.
    fn segment(&mut self, first: bool) -> Result<Vec<Job>, String> {
        let mut jobs = Vec::new();
        loop {
            let pass = self
                .pass
                .as_mut()
                .expect("a replaying orchestrator has a pass");
            if pass.divergence.is_some() {
                return Ok(jobs);
            }
            let Some(&index) = pass.queued.front() else {
                return Ok(jobs);
            };
            let held = first || !jobs.is_empty();
            if held && pass.serial && self.may_be_own(index) {
                return Ok(jobs);
            }
            let job = self.classify(index)?;
            if matches!(job, Classified::Own(_)) && held {
                return Ok(jobs);
            }
            let pass = self
                .pass
                .as_mut()
                .expect("a replaying orchestrator has a pass");
            pass.queued.pop_front();
            // A job that lands below those the workflow took leaves its clock.
            let late = pass.late > 0;
            if late {
                pass.late -= 1;
            } else {
                pass.clock = self.log.events[index].created_at;
            }
            let clock = pass.clock;
            match job {
                Classified::Job(mut job) => {
                    if let (true, Some(at)) = (late, job_time(&mut job)) {
                        *at = clock;
                    }
                    jobs.push(job);
                }
                Classified::Own(job) => {
                    self.children_job(job)?;
                    return Ok(jobs);
                }
                Classified::Silent => {}
            }
        }
    }

    /// What the job of the event at `index` is: the workflow's, the core's
    /// own, or nothing to anyone.
    fn classify(&mut self, index: usize) -> Result<Classified, String> {
        let event = &self.log.events[index];
        let at = event.created_at;
        let id = event.correlation_id.clone();
        let open = |payload: Option<&Payload>| match payload {
            Some(payload) => envelope::open_value(&payload.0, self.keys.as_ref())
                .map(|value| value.to_vec())
                .map_err(|error| {
                    self.note_unopened(&error);
                    format!("{id}'s payload: {error}")
                }),
            None => Ok(b"devl[-1]".to_vec()),
        };
        let pass = self
            .pass
            .as_ref()
            .expect("a replaying orchestrator has a pass");
        match &event.kind {
            EventKind::StepCompleted(_) | EventKind::StepFailed(_) => {
                let read = match self.declared_step(&id) {
                    _ if self.start.awaits_runs => ChildJob::None,
                    Some(READ_FINISHED_RUNS_STEP) => ChildJob::Own,
                    Some(READ_RETURN_VALUE_STEP) => match pass.children.job(&id) {
                        ChildJob::Value(await_id) => ChildJob::Value(await_id),
                        _ => ChildJob::Value(id.clone()),
                    },
                    _ => ChildJob::None,
                };
                let (output, failed) = match &event.kind {
                    EventKind::StepCompleted(data) => (data.result.as_ref(), false),
                    EventKind::StepFailed(data) => (data.error.as_ref(), true),
                    _ => unreachable!("matched above"),
                };
                Ok(match read {
                    ChildJob::None => Classified::Job(self.job(index).map_err(job_error)?),
                    ChildJob::Own if failed => Classified::Own(OwnJob::StepFailed),
                    ChildJob::Own => {
                        let value = self.read_output(EncodedValue::from(open(output)?))?;
                        Classified::Own(OwnJob::StepCompleted(strip_devl(value.0.to_vec())))
                    }
                    ChildJob::Value(await_id) => {
                        let value = EncodedValue::from(open(output)?);
                        let value = if failed {
                            value
                        } else {
                            self.read_output(value)?
                        };
                        Classified::Job(if failed {
                            Job::ChildRunFailed {
                                at,
                                await_id,
                                error: value,
                            }
                        } else {
                            Job::ChildRunCompleted {
                                at,
                                await_id,
                                output: value,
                            }
                        })
                    }
                })
            }
            EventKind::WaitCompleted(_) if matches!(pass.children.job(&id), ChildJob::Own) => {
                Ok(Classified::Own(OwnJob::WaitCompleted))
            }
            EventKind::HookCreated(_)
            | EventKind::HookConflict(_)
            | EventKind::HookReceived(_)
            | EventKind::HookDisposed(_) => {
                let token = self.hook_token(&id).unwrap_or_default();
                if token == self.completion_token() && !self.start.awaits_runs {
                    return Ok(Classified::Own(match &event.kind {
                        EventKind::HookCreated(_) => OwnJob::HookCreated,
                        EventKind::HookConflict(_) => OwnJob::HookConflict,
                        EventKind::HookReceived(data) => {
                            OwnJob::HookReceived(strip_devl(open(data.payload.as_ref())?))
                        }
                        _ => OwnJob::HookClaimed,
                    }));
                }
                if !token.starts_with(ABORT_TOKEN_PREFIX) {
                    return Ok(Classified::Job(self.job(index).map_err(job_error)?));
                }
                let EventKind::HookReceived(data) = &event.kind else {
                    return Ok(Classified::Silent);
                };
                if pass.aborted.contains(&id) {
                    return Ok(Classified::Silent);
                }
                let payload = strip_devl(open(data.payload.as_ref())?);
                let reason = devalue::key_value(&payload, "reason")
                    .map(|reason| EncodedValue::from_devalue(reason.as_bytes()));
                self.pass
                    .as_mut()
                    .expect("a replaying orchestrator has a pass")
                    .aborted
                    .insert(id.clone());
                Ok(Classified::Job(Job::Aborted {
                    at,
                    hook_id: HookId(id),
                    reason,
                }))
            }
            _ => Ok(Classified::Job(self.job(index).map_err(job_error)?)),
        }
    }

    /// The name the log creates a step with: its step_created, or an
    /// inline step's first step_started.
    fn declared_step(&self, id: &str) -> Option<&str> {
        let mut events = self.log.events.about(id);
        events.find_map(|(_, event)| match &event.kind {
            EventKind::StepCreated(data) => Some(data.step_name.as_str()),
            EventKind::StepStarted(data) if data.inline => Some(data.step_name.as_str()),
            _ => None,
        })
    }

    /// Reports whether the job of the event at `index` may be the waits for
    /// runs' own, which only the commands the workflow sent before it tell:
    /// a wait's, which may be the safety wait, the outcome of a built-in
    /// read, and an event of the completion hook.
    fn may_be_own(&self, index: usize) -> bool {
        let event = &self.log.events[index];
        match &event.kind {
            EventKind::WaitCompleted(_) => true,
            EventKind::StepCompleted(_) | EventKind::StepFailed(_) => matches!(
                self.declared_step(&event.correlation_id),
                Some(READ_FINISHED_RUNS_STEP | READ_RETURN_VALUE_STEP)
            ),
            EventKind::HookCreated(_)
            | EventKind::HookConflict(_)
            | EventKind::HookReceived(_)
            | EventKind::HookDisposed(_) => self
                .hook_token(&event.correlation_id)
                .is_some_and(|token| token == self.completion_token()),
            _ => false,
        }
    }

    /// The token the log creates a hook with.
    fn hook_token(&self, id: &str) -> Option<String> {
        let mut events = self.log.events.about(id);
        events.find_map(|(_, event)| match &event.kind {
            EventKind::HookCreated(data) => Some(data.token.clone()),
            EventKind::HookConflict(data) => Some(data.token.clone()),
            _ => None,
        })
    }

    /// Reports whether the log holds the child-run completion hook the core
    /// waits for runs with.
    fn holds_completion_hook(&self) -> bool {
        if self.start.awaits_runs {
            return false;
        }
        let own = self.completion_token();
        let mut hooks = (self.log.events).of(&[EventType::HookCreated, EventType::HookConflict]);
        hooks.any(|(_, event)| match &event.kind {
            EventKind::HookCreated(data) => data.token == own,
            EventKind::HookConflict(data) => data.token == own,
            _ => false,
        })
    }

    /// Reports whether the workflow the pass holds is the one a replay from
    /// the start would hold: the jobs it took, by event, are the first of
    /// `indexes`, and every event the log gained since it last took jobs
    /// would have left its commands' replies as they were. Returns the jobs
    /// among them it has yet to take: another writer's events that landed
    /// below those the workflow took ahead, where they change nothing it did,
    /// as the SDK's `admitBelowSpeculation` admits them.
    fn in_step(&self, pass: &Pass, indexes: &[usize]) -> Option<Vec<usize>> {
        if pass.divergence.is_some() || indexes.len() < pass.taken.len() {
            return None;
        }
        // The workflow took the log's unchanged start as it stands.
        let (seen, same) = self.log.events.unchanged();
        let same = same.min(pass.taken.len());
        let mut late = Vec::new();
        let mut taken = pass.taken[same..].iter().peekable();
        for &index in &indexes[same..] {
            let Some(id) = taken.peek() else { break };
            let event = &self.log.events[index];
            if event.event_id == **id {
                taken.next();
            } else if pass.admits_below(event, pass.taken.len() - taken.len()) {
                late.push(index);
            } else {
                return None;
            }
        }
        if taken.peek().is_some() {
            return None;
        }
        let tokens: HashMap<&str, &str> = pass
            .hooks
            .iter()
            .map(|hook| (hook.id.0.as_str(), hook.token.as_str()))
            .collect();
        let mut disposed: HashSet<&str> = (self.log.events)
            .of(&[EventType::HookDisposed])
            .filter(|(index, _)| *index < seen)
            .map(|(_, event)| event.correlation_id.as_str())
            .collect();
        for (index, event) in self.log.events.iter().enumerate().skip(seen) {
            if !pass.seen.contains(&event.event_id)
                && !self.leaves_replies(pass, &tokens, &disposed, index, event)
            {
                return None;
            }
            if matches!(event.kind, EventKind::HookDisposed(_)) {
                disposed.insert(event.correlation_id.as_str());
            }
        }
        Some(late)
    }

    /// Reports whether an event the workflow has not been checked against
    /// leaves the replies to the commands it sent as they were: the checks
    /// a replay from the start makes of the log as the workflow reaches
    /// each declaration, made of the event alone.
    fn leaves_replies(
        &self,
        pass: &Pass,
        tokens: &HashMap<&str, &str>,
        disposed: &HashSet<&str>,
        index: usize,
        event: &Event,
    ) -> bool {
        let Some(ulid) = event_correlation_ulid(event) else {
            return true;
        };
        if !pass.reached.contains(ulid) {
            // The workflow has not reached the call: its command will be
            // matched against the log as it stands then.
            return true;
        }
        let declared = self.log.events.declaration(ulid);
        // A declaration the workflow was answered without, other than one
        // of the delivery's own writes of it.
        if declared == Some(index) && !self.own.contains(&event.event_id) {
            return false;
        }
        let id = event.correlation_id.as_str();
        if let Some(&token) = tokens.get(id) {
            if disposed.contains(id) || declared.is_none_or(|declared| index < declared) {
                return true;
            }
            let recorded = match &event.kind {
                EventKind::HookCreated(data) => Some(&data.token),
                EventKind::HookConflict(data) => Some(&data.token),
                EventKind::HookReceived(data) => Some(&data.token),
                EventKind::HookDisposed(data) => data.as_ref().map(|data| &data.token),
                _ => return false,
            };
            return recorded.is_none_or(|recorded| recorded.is_empty() || recorded == token);
        }
        match &event.kind {
            EventKind::WaitCompleted(Some(WaitCompletedData {
                resume_at: Some(at),
            })) => declared.is_none_or(|declared| {
                !matches!(&self.log.events[declared].kind, EventKind::WaitCreated(created) if created.resume_at != *at)
            }),
            EventKind::LockAcquired(data) => {
                data.fencing_token.is_some() && data.lease_expires_at.is_some()
            }
            EventKind::LockReleased(data) => {
                locks::held_slot(&self.log.events, id)
                    .is_some_and(|(_, held)| held == data.fencing_token)
            }
            _ => true,
        }
    }

    /// Returns the job of an event [`Activations`] picked, opening its
    /// payload.
    fn job(&self, index: usize) -> Result<Job, Action> {
        let event = &self.log.events[index];
        let id = event.correlation_id.as_str();
        // A payload the log left out reads as undefined.
        let open = |payload: Option<&Payload>, what: fn(&str) -> String| match payload {
            Some(payload) => envelope::open_value(&payload.0, self.keys.as_ref())
                .map(EncodedValue::from)
                .map_err(|error| {
                    self.note_unopened(&error);
                    retry(format!("{}: {error}", what(id)))
                }),
            None => Ok(EncodedValue::from(&b"devl[-1]"[..])),
        };
        Ok(match &event.kind {
            EventKind::StepCompleted(data) => Job::StepCompleted {
                at: event.created_at,
                correlation_id: StepId(event.correlation_id.clone()),
                output: self
                    .read_output(open(data.result.as_ref(), |id| {
                        format!("step {id}'s result")
                    })?)
                    .map_err(|error| retry(format!("step {id}'s result: {error}")))?,
            },
            EventKind::StepFailed(data) => Job::StepFailed {
                at: event.created_at,
                correlation_id: StepId(event.correlation_id.clone()),
                error: open(data.error.as_ref(), |id| format!("step {id}'s error"))?,
            },
            EventKind::AttrSet(_) => attributes::attributes_job(event),
            EventKind::WaitCompleted(_) => Job::WaitCompleted {
                at: event.created_at,
                correlation_id: WaitId(event.correlation_id.clone()),
            },
            EventKind::RateAcquired(_) => Job::RateAcquired {
                at: event.created_at,
                rate_id: event.correlation_id.clone(),
            },
            EventKind::RateFailed(data) => Job::RateFailed {
                at: event.created_at,
                rate_id: event.correlation_id.clone(),
                acquire_at: data.acquire_at,
            },
            EventKind::LockAcquired(LockAcquiredData {
                fencing_token: Some(fencing_token),
                lease_expires_at: Some(lease_expires_at),
                ..
            }) => Job::LockAcquired {
                at: event.created_at,
                lock_id: event.correlation_id.clone(),
                fencing_token: *fencing_token,
                lease_expires_at: *lease_expires_at,
            },
            EventKind::LockFailed(data) => Job::LockFailed {
                at: event.created_at,
                lock_id: event.correlation_id.clone(),
                reason: data.reason.clone(),
                max_concurrency: data.max_concurrency,
            },
            EventKind::LockReleased(data) => Job::LockReleased {
                at: event.created_at,
                lock_id: event.correlation_id.clone(),
                released: data.released.unwrap_or(true),
                lease_expired: data.lease_expired.unwrap_or(false),
            },
            EventKind::HookReceived(data) => {
                let payload = open(data.payload.as_ref(), |id| format!("hook {id}'s payload"))?;
                self.add_source(&state_source_id(Some(&event.event_id.0)), &payload);
                Job::HookReceived {
                    at: event.created_at,
                    hook_id: HookId(event.correlation_id.clone()),
                    payload,
                    event_id: self.host_keeps_state().then(|| event.event_id.clone()),
                }
            }
            EventKind::HookCreated(_) => Job::HookCreated {
                at: event.created_at,
                hook_id: HookId(event.correlation_id.clone()),
            },
            EventKind::HookConflict(data) => Job::HookConflict {
                at: event.created_at,
                hook_id: HookId(event.correlation_id.clone()),
                conflicting_run_id: data.conflicting_run_id.clone(),
                force_unsupported: data.force_refused_reason.is_none().then(|| {
                    let holder = &data.conflicting_run_id.0;
                    let held = if holder.is_empty() {
                        String::new()
                    } else {
                        format!(" (run \"{holder}\" holds it)")
                    };
                    format!(
                        "createHook({{ experimental_force: true }}) for token \"{}\" was answered with a hook_conflict: the configured World does not support force-claiming hook tokens{held}.",
                        data.token
                    )
                }),
            },
            EventKind::HookDisposed(Some(data)) if data.force_claimed_by.is_some() => {
                Job::HookClaimed {
                    at: event.created_at,
                    hook_id: HookId(event.correlation_id.clone()),
                    claimed_by: data
                        .force_claimed_by
                        .clone()
                        .expect("the disposal names its claimant"),
                }
            }
            _ => unreachable!("only events that activate the workflow have jobs"),
        })
    }
}

/// What the job of one of the log's events is.
enum Classified {
    /// The workflow's.
    Job(Job),
    /// The core's own.
    Own(OwnJob),
    /// Nothing to anyone: an abort controller's hook creation, or a
    /// receipt after its first.
    Silent,
}

/// The devalue text of an opened value, after its `devl` prefix.
fn strip_devl(value: Vec<u8>) -> Vec<u8> {
    match value.strip_prefix(b"devl") {
        Some(text) => text.to_vec(),
        None => value,
    }
}

/// The message of a failed job, which retries the delivery.
fn job_error(action: Action) -> String {
    match action {
        Action::Done(crate::protocol::worker::DeliveryOutcome::Retry { message, .. }) => message,
        _ => "a job of the log could not be read".to_owned(),
    }
}

/// Tells which events activate the workflow, on a walk through the log in the
/// order the workflow takes it.
#[derive(Default, Debug, PartialEq)]
pub(super) struct Activations {
    /// The hooks whose disposal and the steps whose outcome the walk passed,
    /// which take nothing after it, with the event's position.
    over: HashMap<String, usize>,
    /// The resumes it passed, each taken once, with the event's position.
    resumes: HashMap<(String, String), usize>,
}

impl Activations {
    /// Passes the event at `at`, and reports whether it activates the
    /// workflow.
    pub(super) fn take(&mut self, at: usize, event: &Event) -> bool {
        let id = &event.correlation_id;
        match &event.kind {
            // A step's first outcome is the one the workflow takes.
            EventKind::StepCompleted(_) | EventKind::StepFailed(_) => self.end(at, id),
            EventKind::WaitCompleted(_)
            | EventKind::RateAcquired(_)
            | EventKind::RateFailed(_)
            | EventKind::LockFailed(_)
            | EventKind::LockReleased(_) => true,
            EventKind::AttrSet(_) => attributes::workflow_write(event),
            EventKind::LockAcquired(data) => {
                data.fencing_token.is_some() && data.lease_expires_at.is_some()
            }
            EventKind::HookCreated(_) | EventKind::HookConflict(_) => !self.over.contains_key(id),
            EventKind::HookReceived(_) => {
                !self.over.contains_key(id)
                    && event.resume_id.as_ref().is_none_or(|resume| {
                        let resume = (id.clone(), resume.clone());
                        first(&mut self.resumes, resume, at)
                    })
            }
            EventKind::HookDisposed(data) => {
                self.end(at, id)
                    && data
                        .as_ref()
                        .is_some_and(|data| data.force_claimed_by.is_some())
            }
            _ => false,
        }
    }

    /// Goes back before the event at `at`, the last the walk passed.
    pub(super) fn give_back(&mut self, at: usize, event: &Event) {
        let id = &event.correlation_id;
        if self.over.get(id) == Some(&at) {
            self.over.remove(id);
        }
        if let Some(resume) = &event.resume_id {
            let resume = (id.clone(), resume.clone());
            if self.resumes.get(&resume) == Some(&at) {
                self.resumes.remove(&resume);
            }
        }
    }

    fn end(&mut self, at: usize, id: &str) -> bool {
        first(&mut self.over, id.to_owned(), at)
    }
}

/// Adds `key` at the event at `at`, unless `passed` holds it, and reports
/// whether it did.
fn first<K: Eq + std::hash::Hash>(passed: &mut HashMap<K, usize>, key: K, at: usize) -> bool {
    match passed.entry(key) {
        Entry::Occupied(_) => false,
        Entry::Vacant(entry) => {
            entry.insert(at);
            true
        }
    }
}

/// Returns the indexes of the log's events in the order the workflow
/// consumes them, as the Workflow SDK's `consumptionOrder` does: slot
/// order, except that an event without `consumedThrough` whose slot is
/// above the mark of the nearest marked event after it is consumed after
/// that event. The SDK's orchestrator marks the writes it made running
/// ahead, and another writer can commit an event below such a write after
/// the workflow consumed it.
pub(super) fn consumption_order(events: &[Event]) -> Vec<usize> {
    let Some(last_marked) = events
        .iter()
        .rposition(|event| event.consumed_through.is_some())
    else {
        return (0..events.len()).collect();
    };
    let mut slots = Vec::with_capacity(last_marked + 1);
    for event in &events[..=last_marked] {
        match event.event_id.slot() {
            Some(slot) => slots.push(slot),
            // Marks only exist on slot-numbered logs.
            None => return (0..events.len()).collect(),
        }
    }
    let mut deferred = vec![false; last_marked + 1];
    let mut next_mark = None;
    for index in (0..=last_marked).rev() {
        match events[index].consumed_through {
            Some(mark) => next_mark = Some(mark),
            None => deferred[index] = next_mark.is_some_and(|mark| mark < slots[index]),
        }
    }
    let mut ordered = Vec::with_capacity(events.len());
    let mut pending: VecDeque<usize> = VecDeque::new();
    for index in 0..=last_marked {
        match events[index].consumed_through {
            Some(mark) => {
                while let Some(&held) = pending.front() {
                    if slots[held] > mark {
                        break;
                    }
                    ordered.push(held);
                    pending.pop_front();
                }
                ordered.push(index);
            }
            None if deferred[index] => pending.push_back(index),
            None => {
                ordered.extend(pending.drain(..));
                ordered.push(index);
            }
        }
    }
    ordered.extend(pending);
    ordered.extend(last_marked + 1..events.len());
    ordered
}

/// The time a job sets the workflow's clock to.
fn job_time(job: &mut Job) -> Option<&mut Timestamp> {
    match job {
        Job::HookReceived { at, .. } | Job::HookConflict { at, .. } => Some(at),
        _ => None,
    }
}
