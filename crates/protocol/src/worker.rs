//! The worker protocol: how one delivery is executed.
//!
//! Three parties take part:
//!
//! - The **core**, a sans-IO state machine. It owns every rule of execution:
//!   reading the event log, deriving IDs from the run's seed, matching the
//!   workflow's commands against the log, detecting divergence, deciding
//!   retries, timers, hooks and inline steps, when to replay and whether an
//!   event is another writer's, fencing writes, and wrapping values in
//!   payload envelopes. It does no I/O and calls no user code.
//! - The **host**, the language binding's driver loop. It carries out the
//!   actions the core asks for: World calls, Store reads and commits,
//!   timers and the run's live event feed. It passes replays and step
//!   functions to the SDK.
//! - The **SDK**, the language-facing library. It runs workflow code and step
//!   functions, serializes its language's values to devalue text, and keeps
//!   workflow code deterministic in its language's own way.
//!
//! A delivery runs as a loop of turns. The host starts a session with a
//! [`DeliveryStart`] and gets the first [`Turn`]; it carries out the turn's
//! [`Action`]s and feeds what came of them back as [`Answer`]s in a
//! [`Feed`], which returns the next turn:
//!
//! ```text
//! turn = start(Host, DeliveryStart)
//! loop {
//!     for action in turn.actions {
//!         WorldCall(id, call)  => make the call;     later WorldResult(id, result)
//!         Read(reads)          => (Store Worlds) read in the write's
//!                                 transaction, opening it; Store(records)
//!         Commit(commit)       => (Store Worlds) commit, closing it; Store(answer)
//!         Replay(jobs)         => SDK applies the jobs to the workflow it holds,
//!                                 or to a new one when the first job is
//!                                 StartWorkflow, and runs workflow code until
//!                                 it can make no progress, sending Commands as
//!                                 it goes, each answered at once by a
//!                                 CommandReply;                 Replayed(result)
//!         StartStep(step)      => SDK starts the step function;  later StepDone
//!         StepAttributes(step, attributes)
//!                              => set them on the step's open span, then end it
//!         Timer(id, at)        => arm a timer;                   later Fired(id)
//!         Watch(run, slot)     => subscribe to the World's push of the run's
//!                                 events;          later Events, Watched(live)
//!         Done(outcome)        => log its errors, report its run ends, then
//!                                 acknowledge or redeliver the message; stop
//!     }
//!     turn = feed(Feed { now, answers })   // what is ready, waiting for one
//!                                          // answer when nothing is
//! }
//! ```
//!
//! A turn holds any number of actions, which are independent: the host may
//! carry them out concurrently and in any order, and feeds their answers as
//! they come, any number at a time and in any order. While a Store
//! transaction is open, the turns that answer its reads hold only its next
//! read or its commit. The core decides everything else: it keeps the steps
//! that returned until it takes them, compares the events the feed brings
//! with those it knows, polls the run's log itself, and replays when it
//! decides.
//!
//! [`Command`]s are synchronous because workflow code needs their answers at
//! once: a step's correlation ID, a hook's token, random bytes. Everything
//! that waits on the outside world arrives later as a [`Job`] of a replay.
//!
//! Across the C ABI and WebAssembly every message is CBOR.

use std::collections::BTreeMap;

use crate::cbor::Decode;
use crate::tagged::tagged;
use serde::{Deserialize, Serialize};

use crate::entities::Run;
use crate::entities::{AttributeChange, HookForceClaim};
use crate::event::Event;
use crate::event::{JsonValue, StepTelemetry};
use crate::ids::{EventId, HookId, RunId, StepId, WaitId};
use crate::payload::{EncodedValue, Payload};
use crate::pure::Codec;
use crate::queue::{QueueMeta, QueuePayload, WorkflowInvokePayload};
use crate::rules::RulesRead;
use crate::sandbox::{SandboxResult, WorkflowVm};
use crate::store::{StoreAnswer, StoreCommit, StoreConfig};
use crate::time::{Millis, Timestamp};
use crate::world::{Capabilities, DeclaredCapabilities, WorldCall, WorldError, WorldResult};

#[cfg(doc)]
use crate::world::Features;

/// What a host's deliveries have in common: its World, and what it has
/// registered. The host describes it once and starts its deliveries on it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Host {
    /// The environment the host's World writes in, such as Vercel's
    /// `production` or `preview`; empty when the World has no environments.
    /// A run's first message from a client in another environment is
    /// acknowledged without running it, so the run isn't created twice.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub environment: String,
    /// What the World supports: the Workflow SDK World's `capabilities`
    /// object as the World declares it, unset when it declares none. The
    /// core reads it as the SDK does, tolerantly: an unknown key is ignored
    /// and a malformed one reads as unsupported. A health check answers with
    /// it as declared, and leaves it out when it is unset, as the SDK does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Option<Capabilities>"))]
    pub capabilities: Option<DeclaredCapabilities>,
    /// The spec version the World declares, its Workflow SDK `specVersion`:
    /// the version it creates runs with, which a health check answers with.
    /// Unset when the World declares none, when a health check answers with
    /// [`SPEC_VERSION_CURRENT`](crate::SPEC_VERSION_CURRENT), as the SDK
    /// does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_version: Option<u32>,
    /// The earliest spec version whose runs the host runs. The core fails a
    /// run of an earlier one. Unset, it hands a run from before spec version
    /// 9 on to the host's orchestrator of that version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_spec_version: Option<u32>,
    /// The World's methods, by their dotted names in the Workflow SDK's
    /// World (`events.createBatch`, `runs.getMany`), from which the core
    /// takes the optional members it uses ([`Features::from_methods`]).
    #[serde(default)]
    pub methods: Vec<String>,
    /// The furthest ahead the World's queue takes a message, when it has a
    /// limit, which caps the hops a wait's timer takes. Unset, the World's
    /// queue takes a message due any time ahead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_delay_ms: Option<Millis>,
    /// When the World is a Store World: how it is configured. The core then
    /// decides the delivery's writes (`events.create`, `events.createBatch`,
    /// `locks.tick`) itself, asking the host to read and commit them on the
    /// Store with [`Action::Read`] and [`Action::Commit`], instead of making
    /// them as World calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store: Option<StoreConfig>,
    /// What the SDK has registered, so the core fails a run or step that
    /// names something unknown without activating the SDK.
    pub registry: Registry,
}

impl Host {
    /// The World's capabilities as the core reads them, none when it
    /// declares none.
    pub fn capabilities(&self) -> &Capabilities {
        DeclaredCapabilities::or_none(self.capabilities.as_ref())
    }
}

/// The start of one delivery's session, on a [`Host`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct DeliveryStart {
    /// The worker protocol version the host speaks; the core refuses
    /// another.
    pub protocol_version: u32,
    /// The delivered message: a run's, a lock tick or a health check.
    pub message: QueuePayload,
    /// The delivery, as the queue describes it. Its `queueName` names the
    /// message's workflow and the queues the core sends to.
    pub meta: QueueMeta,
    /// The host's current time.
    pub now: Timestamp,
    /// 32 random bytes from the host, which seed the core's nonces and
    /// ephemeral keys when it encrypts payloads. Workflow code never sees
    /// them: its randomness comes from the run's seed.
    pub entropy: Payload,
    /// The deployment whose code the host runs; empty when the World has no
    /// deployments.
    #[serde(default)]
    pub deployment_id: String,
    /// The app's absolute public URL, its origin and any base path, which
    /// the run's [`RunInfo::url`] is made from; empty when the host has
    /// none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub base_url: String,
    /// The codec the host compresses payloads with, as its environment
    /// chooses it: the core compresses the run's payloads and those it
    /// writes into other runs with it, as the Workflow SDK's writers do.
    #[serde(default, skip_serializing_if = "is_zstd")]
    pub codec: Codec,
    /// The Node.js version the host runs on, as the Workflow SDK's
    /// `getCurrentNodeVersion` reads it, which a health check answers with;
    /// empty on any other runtime.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node_version: String,
    /// Reports that the host executes dynamic workflows, which a health
    /// check answers with its `dynamicWorkflowVersion`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dynamic_workflows: bool,
    /// The engines the host runs workflow code on, the Workflow SDK's
    /// `WORKFLOW_VMS` it implements: `node` alone unless it also runs
    /// the SDK's QuickJS VM. The core fails a run on an engine the host
    /// doesn't run (see "QuickJS runs" in `spec/worker-protocol.md`).
    #[serde(default = "node_only", skip_serializing_if = "is_node_only")]
    pub workflow_vms: Vec<WorkflowVm>,
    /// The host's `WORKFLOW_VM`, as its environment sets it: the engine of
    /// a run that records none. Unset or empty, such a run runs on `node`;
    /// any value other than an engine's name fails it, as the Workflow
    /// SDK's `getWorkflowVmFromEnv` does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_vm: Option<String>,
    /// The QuickJS VM's snapshot settings, and what the process learned of
    /// the run's snapshots, from a host that runs QuickJS
    /// ([`WorkflowVm::QuickJs`](crate::sandbox::WorkflowVm::Quickjs)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quickjs: Option<crate::sandbox::QuickJsSettings>,
    /// Reports that the host keeps the identity of the frozen values it is
    /// handed. The core then hands it each object of a value it rebuilds
    /// from the run's state records wrapped as `["Frozen", index, token]`
    /// ([`FROZEN_TAG`]), and the host wraps the object with the same token
    /// when it passes it on, so the core knows it for the same object.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub frozen_identity: bool,
    /// Reports that the host can keep the run's state itself, with the
    /// Workflow SDK's own `StateContext`: the core then leaves the state
    /// records of step inputs, step outputs and hook payloads to it, in both
    /// directions, and says so with [`Job::StartWorkflow`]'s and
    /// [`StepInvocation`]'s `state_records`. It takes
    /// [`awaits_runs`](DeliveryStart::awaits_runs) too: a core that waits for
    /// child runs reads the outputs of its own steps, so without it this is
    /// ignored.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub state_records: bool,
    /// Reports that the host's workflow code waits for the runs it started
    /// itself, with the Workflow SDK's own `child-run-completion.ts`, and
    /// never sends [`Command::AwaitChildRun`]. The core then hands it the
    /// events of the completion hook, and of the steps and waits it reads
    /// the runs with, like any other.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub awaits_runs: bool,
    /// When the host's invocation ends, as the World's `getRuntimeDeadline`
    /// answers it. An in-band write whose outcome the World left unknown is
    /// sent again only until `inlineStepDeadlineMargin` before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_deadline: Option<Timestamp>,
    /// Execution limits; defaults apply to unset fields.
    #[serde(default)]
    pub limits: Limits,
    /// The runtime optimizations the host's environment turns on or off, as
    /// the Workflow SDK's environment variables do; unset fields take the
    /// SDK's defaults.
    #[serde(default, skip_serializing_if = "Optimizations::is_default")]
    pub optimizations: Optimizations,
    /// What the host's process remembers of the delivered run from its
    /// earlier deliveries, as the host kept it from their
    /// [`Action::Done`]'s `memory`; empty when it remembers nothing.
    #[serde(default, skip_serializing_if = "RunMemory::is_empty")]
    pub memory: RunMemory,
}

/// What a process remembers of a run between its deliveries, as the
/// Workflow SDK keeps it in module state. The host keeps it by run, for
/// each World, for at most 10,000 runs (the `MAX_ENTRIES` of the SDK's
/// consumed positions), forgetting the least recently used.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunMemory {
    /// The run's step counts for the repeated-step warning, as the SDK's
    /// `RunTracker`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeated_steps: Option<RepeatedSteps>,
    /// The position the run's orchestrator last consumed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed: Option<ConsumedPosition>,
    /// The waits an orchestrator of this process completed or claimed, the
    /// newest last, so a wait's own timer that comes after can be
    /// acknowledged without a replay.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub completed_waits: Vec<String>,
    /// The step messages the function invocation that delivers the run's
    /// message already sent again, which its coalesced re-runs share.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation: Option<InvocationResends>,
    /// How many of the run's deliveries in a row the World's in-band fence
    /// refused, as the Workflow SDK's `noteFenceRefusal` counts them.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub fence_refusals: u32,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

/// The position in a run's log its orchestrator had consumed when it last
/// suspended with nothing left to do, as the Workflow SDK's
/// `ConsumedPosition`: a wake that finds the log's tail there, with no
/// recorded timer due, is acknowledged without a replay.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ConsumedPosition {
    /// The highest slot the orchestrator had consumed; 0 for an ended run.
    pub slot: u64,
    /// The earliest time one of the run's open waits is due.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_timer_at: Option<Timestamp>,
    /// Whether the run waits for a lock slot, which no event of its log
    /// brings: no delivery of such a run is a no-op.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waits_on_lock: bool,
    /// Whether the run ended: no later delivery has anything to do.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub terminal: bool,
}

/// The step messages one function invocation sent again for a message, as
/// the Workflow SDK's `InvocationResends`: the re-runs a World coalesces
/// into the invocation share it and send none of them again.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct InvocationResends {
    /// The delivered message.
    pub message_id: String,
    /// When the invocation began (`QueueMeta.invocationStartedAt`).
    pub started_at: Timestamp,
    /// The steps whose messages it sent again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sent: Vec<StepId>,
    /// The steps it left alone because their last send is past the age
    /// bound of a resend.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub too_old: Vec<StepId>,
}

impl RunMemory {
    /// Whether it remembers nothing.
    pub fn is_empty(&self) -> bool {
        *self == RunMemory::default()
    }
}

/// What a process knows about the steps in one run's log, so its next
/// delivery only counts the events added since, as the Workflow SDK's
/// `RunTracker`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RepeatedSteps {
    /// The length of the log counted so far.
    pub processed: u64,
    /// The last event counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_id: Option<EventId>,
    /// Each step name's count, in the order the names were first created.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub by_name: Vec<StepNameCount>,
    /// The step name of each open step, by its correlation ID.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub open_names: BTreeMap<String, String>,
    /// The steps closed last, oldest first, so a slice that overlaps the
    /// events counted doesn't count a step twice.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recently_closed: Vec<String>,
}

/// How many times one step name was created in a run, and which of its
/// steps are open, as the Workflow SDK's `StepNameState`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepNameCount {
    /// The step name.
    pub step_name: String,
    /// The times it was created while no other step of the name was open.
    pub count: u32,
    /// Its open steps' correlation IDs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open: Vec<String>,
}

fn node_only() -> Vec<WorkflowVm> {
    vec![WorkflowVm::Node]
}

fn is_node_only(vms: &Vec<WorkflowVm>) -> bool {
    *vms == node_only()
}

impl DeliveryStart {
    /// The delivered run message, when it is one.
    pub fn invoke(&self) -> Option<&WorkflowInvokePayload> {
        self.message.invoke()
    }
}

/// The workflows and steps an SDK has registered.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Registry {
    /// Workflow names.
    pub workflows: Vec<String>,
    /// Steps. A step delivery runs a step by its name alone, without
    /// replaying its workflow, as the Workflow SDK does.
    pub steps: Vec<RegisteredStep>,
}

/// A step an SDK has registered.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RegisteredStep {
    /// The step's name.
    pub name: String,
    /// Retries after the first attempt; 3 when unset, as in the Workflow
    /// SDK. A step's retries come from its registration, never from the
    /// call that scheduled it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,
}

/// The runtime optimizations a host's environment sets, as the Workflow
/// SDK's environment variables set them.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Optimizations {
    /// Turbo mode, as `WORKFLOW_TURBO` sets it: on unless set to false. The
    /// first delivery of a run's first message, queued at most 15 seconds
    /// before (the SDK's `TURBO_FIRST_DELIVERY_MAX_AGE_MS`), then starts
    /// the run without reading it, and starts its new inline steps' bodies
    /// while their creation is written. Off, a start hook candidate's
    /// first delivery also reads the run before starting it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turbo: Option<bool>,
    /// Optimistic inline start, as `WORKFLOW_OPTIMISTIC_INLINE_START` sets
    /// it. Only `false` changes anything: turbo then writes each inline
    /// step's start before its body runs, and a background step's first
    /// delivery does too whatever `optimistic_background_start` says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub optimistic_inline_start: Option<bool>,
    /// Optimistic background start, as `WORKFLOW_OPTIMISTIC_BACKGROUND_START`
    /// sets it: off unless set to true. A step's first delivery that reads
    /// no log then starts the body of a step that allows retries while its
    /// `step_started` is written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub optimistic_background_start: Option<bool>,
    /// Retained workflows, as `WORKFLOW_RETAINED_VM` sets it: on unless set
    /// to false. Off, every replay of an orchestrator delivery starts the
    /// workflow over with [`Job::StartWorkflow`] instead of handing the
    /// workflow the SDK holds the jobs it has not taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_workflow: Option<bool>,
}

impl Optimizations {
    /// Whether turbo mode is on.
    pub fn turbo(&self) -> bool {
        self.turbo != Some(false)
    }

    /// Whether optimistic inline start is turned off.
    pub fn optimistic_inline_start_disabled(&self) -> bool {
        self.optimistic_inline_start == Some(false)
    }

    /// Whether a background step's first delivery starts its body while its
    /// start is written.
    pub fn optimistic_background_start(&self) -> bool {
        self.optimistic_background_start == Some(true) && !self.optimistic_inline_start_disabled()
    }

    /// Whether a replay may hand the workflow the SDK holds only the jobs it
    /// has not taken.
    pub fn retains_workflow(&self) -> bool {
        self.retained_workflow != Some(false)
    }

    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Execution limits.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Limits {
    /// The most steps an orchestrator runs inline before handing the rest to
    /// step deliveries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_inline_steps: Option<u32>,
    /// How long an orchestrator keeps running steps inline, and runs before
    /// it hands its run to the next delivery of its message: a positive
    /// window, 2 minutes unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_inline_steps_duration: Option<Millis>,
    /// How long before the end of `max_inline_steps_duration` an
    /// orchestrator stops starting steps inline, so the steps it started can
    /// finish within it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_step_deadline_margin: Option<Millis>,
    /// How long one replay may run before the delivery gives up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_timeout: Option<Millis>,
    /// The most events a run may record. It only lowers the World's own
    /// ceiling, the `maxEvents` of a log page or a `run_started` write, and
    /// applies alone when the World reports none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_events: Option<u32>,
    /// The most deliveries of a message before the core gives up on it: 48,
    /// and a lower value only lowers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_deliveries: Option<u32>,
    /// How many times a delivery that reached a deployment other than its
    /// run's queues its message again before the run fails: 3 by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_mismatch_max_retries: Option<u32>,
    /// How far ahead a rate limit call's slot may be for an orchestrator to
    /// wait for it in the delivery with an [`Action::Timer`] instead of ending and
    /// leaving it to the call's timer: 5 seconds by default, as the Workflow
    /// SDK's `WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS`. `0` turns it off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_wait: Option<Millis>,
    /// How long an orchestrator with nothing left to run stays in its
    /// delivery while its run waits on a background step, as the Workflow
    /// SDK's `WORKFLOW_ORCHESTRATOR_LINGER_MS`: 5 seconds by default. `0`
    /// turns every linger off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestrator_linger: Option<Millis>,
    /// How long it lingers while its run waits on open hooks alone, as
    /// `WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS`: 5 seconds by default, and
    /// never longer than `orchestrator_linger`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestrator_hook_linger: Option<Millis>,
    /// How far ahead its run's next wait may be due for it to linger until
    /// the wait is, as `WORKFLOW_ORCHESTRATOR_WAIT_LINGER_MS`:
    /// `orchestrator_linger` by default, and never more than it. `0` turns
    /// it off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestrator_wait_linger: Option<Millis>,
    /// How long after now an open wait counts as about to fall due, so the
    /// delivery stops running ahead of its own writes, as the Workflow SDK's
    /// `WORKFLOW_OPEN_WAIT_CLOCK_SKEW_MS`: 30 seconds by default, and never
    /// less than 1 second.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_wait_clock_skew: Option<Millis>,
    /// How many times a step must run one after another in a run before
    /// an orchestrator warns of it, as the Workflow SDK's
    /// `WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD` sets it: 100 when unset,
    /// warning again at 5 and 10 times that; `0` turns the warning off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repeated_step_warning_threshold: Option<u32>,
    /// How many times a step must run out of retries in a run before an
    /// orchestrator warns of it, as the Workflow SDK's
    /// `WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD` sets it: 10 when
    /// unset; `0` turns the warning off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_exhaustion_warning_threshold: Option<u32>,
    /// The longest hop of a wait's timer, as the Workflow SDK's
    /// `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` sets it: 23 hours
    /// unset ([`WAIT_CONTINUATION_MAX_DELAY_MS`]). A World's
    /// [`Host::max_queue_delay_ms`] caps it.
    ///
    /// [`WAIT_CONTINUATION_MAX_DELAY_MS`]: crate::world::WAIT_CONTINUATION_MAX_DELAY_MS
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_continuation_max_delay: Option<Millis>,
    /// How close to due an open wait is, at most, for a delivery that may
    /// hold a coalesced timer to arm it whatever its chain, below the 5
    /// seconds it always is, as the Workflow SDK's
    /// `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS` sets it: 2 seconds
    /// when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub near_elapsed_wait_threshold: Option<Millis>,
    /// How often an orchestrator that waits in its delivery polls its run's
    /// log for other writers' events while no live push covers the run, as
    /// the Workflow SDK's `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS` sets it:
    /// 2 seconds when unset. `0` turns the poll off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestrator_poll_interval: Option<Millis>,
    /// How often it polls while the World's live push covers the run, as
    /// `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS` sets it: 10 seconds
    /// when unset, and never less than `orchestrator_poll_interval`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestrator_feed_poll_interval: Option<Millis>,
    /// How many inline step outcomes an orchestrator hands its workflow
    /// before they are written, as the Workflow SDK's
    /// `WORKFLOW_RUN_AHEAD_DEPTH` sets it: 10 when unset, at most 16, and
    /// `0` turns running ahead off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_ahead_depth: Option<u32>,
    /// Whether runs may make speculative decisions, as the Workflow SDK's
    /// `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS` sets it on the process that
    /// runs them: `false` forbids them for every run, and `true` allows
    /// them for a run whose start stamped no setting of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_speculative_decisions: Option<bool>,
    /// How long an orchestrator's read of its run's log may take before it
    /// is abandoned, as the Workflow SDK's
    /// `WORKFLOW_ORCHESTRATOR_READ_TIMEOUT_MS` sets it: 5 seconds when
    /// unset, and `0` reads without a deadline. A poll of the log has one
    /// attempt; a read after other writers' events has 3, each twice as
    /// long as the last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchestrator_read_timeout: Option<Millis>,
    /// How many replays an orchestrator delivery makes after its replay
    /// diverged before it fails the run with a corrupted event log, as the
    /// Workflow SDK's `WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES` sets it: 3
    /// when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_divergence_max_retries: Option<u32>,
    /// How many deliveries of a message may run out of replay budget before
    /// the run fails with `REPLAY_TIMEOUT`, as the Workflow SDK's
    /// `WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES` sets it: 3 when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_timeout_max_retries: Option<u32>,
}

/// What the host does next: the actions of a session's start or of a
/// [`Feed`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Turn {
    /// The actions, independent of each other. A turn holds at least one
    /// unless the session waits on answers to actions of earlier turns.
    pub actions: Vec<Action>,
}

/// An event the World's push brought, without its data.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct PushedEvent {
    /// Its ID, which holds its slot.
    pub event_id: EventId,
    /// Its type, such as `step_completed`.
    pub event_type: String,
    /// The entity it is about.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub correlation_id: String,
}

/// One thing the core asks the host to do.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Action {
    /// A World call to make, answered with [`Answer::WorldResult`].
    WorldCall {
        /// Identifies the call in its answer.
        id: ActionId,
        /// The call.
        call: WorldCall,
        /// Makes the call at most once per process while the key is among
        /// the newest the host keeps (10,000, as the Workflow SDK keeps
        /// its sent near-due timers): the host answers a repeat with
        /// `queued` and no message ID without making it, and forgets a key
        /// whose call fails. The host keeps the keys without reading them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        once: Option<String>,
    },
    /// Records to read on the Store, in the transaction of the write the
    /// core decides, which the first read of it opens. The host answers
    /// with [`Answer::Store`].
    Read {
        /// The reads.
        reads: Vec<RulesRead>,
    },
    /// A write to commit on the Store, closing its transaction. The host
    /// answers with [`Answer::Store`].
    Commit {
        /// The commit.
        commit: StoreCommit,
    },
    /// Workflow code to run: jobs to apply, in order, before running the
    /// workflow until it can make no more progress. The host answers with
    /// [`Answer::Replayed`], and keeps the workflow for the delivery's next
    /// replay.
    ///
    /// The SDK holds one workflow per delivery between replays, parked
    /// where it last suspended. A replay whose first job is
    /// [`Job::StartWorkflow`] replays the run from its start: the SDK
    /// discards the workflow it holds and calls the workflow function
    /// again. Every other replay holds only the jobs that came since the
    /// last one, which the SDK applies to the workflow it holds.
    Replay {
        /// The jobs, in event-log order. The SDK applies each in turn and
        /// lets the workflow code it unblocks run before applying the
        /// next, so concurrent awaits resolve in the order the log recorded
        /// them.
        jobs: Vec<Job>,
    },
    /// Workflow code to run on a sandboxed engine, such as the Workflow
    /// SDK's QuickJS VM: events to hand it, in order, before running the
    /// workflow until it can make no more progress. The host answers with
    /// [`Answer::SandboxReplayed`], and keeps the workflow for the
    /// delivery's next replay.
    ///
    /// A replay with `run` boots the engine for the run and replays it
    /// from its start, discarding the workflow the host holds; any other
    /// hands the workflow it holds the events since the last one.
    SandboxReplay {
        /// The engine.
        engine: WorkflowVm,
        /// The run, when the replay starts the workflow over.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run: Option<Box<Run>>,
        /// With `run`, the checkpoint the workflow starts from instead of
        /// the run's start: `events` are those after it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        restore: Option<crate::sandbox::CheckpointSource>,
        /// With `restore`, the delivery read only the log after the
        /// checkpoint's cursor, rather than finding the checkpoint once it
        /// read the whole log (the SDK's `tailLoaded`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        tail_load: bool,
        /// The events, their payloads opened, in the order the workflow
        /// consumes them.
        events: Vec<Event>,
    },
    /// Load the snapshot the World stores for a run on a sandboxed engine
    /// (`experimental_snapshots.load`), check it, open it with the run's
    /// key and hold it for the delivery's restore. The host answers with
    /// [`Answer::CheckpointLoaded`].
    LoadCheckpoint {
        /// The engine.
        engine: WorkflowVm,
        /// The run, as the delivery read it: its workflow, whose baseline
        /// heap a snapshot may be compressed against, and the snapshot
        /// threshold it records.
        run: Box<crate::entities::Run>,
    },
    /// A step function to start, alongside the steps already running. The
    /// host answers [`Answer::StepDone`] once it returns; its code sends its
    /// commands with [`StepCommand`] while it runs.
    StartStep(StepInvocation),
    /// The span attributes of a step attempt whose [`Answer::StepDone`] the
    /// feed brought: the `workflow.resume.*` attributes of the hook resume
    /// the attempt reports, as the Workflow SDK's
    /// `computeResumeTtrAttributes` computes them from when the attempt's
    /// code started, and `workflow.step.start_committed` or
    /// `workflow.step.start_outcome_unknown` of a background attempt that
    /// ran ahead of a start that failed before it returned. The host keeps the attempt's span open until the turn
    /// that answers its `StepDone`, sets these on it, and ends it.
    StepAttributes {
        /// The step.
        step_id: StepId,
        /// The attributes, by name.
        attributes: BTreeMap<String, JsonValue>,
    },
    /// A timer to arm, answered with [`Answer::Fired`] at `at`. A timer the
    /// core no longer needs may still fire; the core ignores it.
    Timer {
        /// Identifies the timer in its answer.
        id: ActionId,
        /// When it fires.
        at: Timestamp,
    },
    /// Subscribe to the World's live push of the run's events after
    /// `after_slot` (`events.subscribe`), for the rest of the delivery. The
    /// host feeds the events it pushes, as they come, with
    /// [`Answer::Events`], and the push's state with [`Answer::Watched`].
    /// A host without a push ignores it: the core polls the run's log
    /// itself.
    Watch {
        /// The run.
        run_id: RunId,
        /// The slot after which the push starts.
        after_slot: u64,
    },
    /// The World answered the run's `run_started`: the attempts that await
    /// it ([`StepInvocation::awaits_run_start`]) write to the run from now
    /// on. It is not answered.
    RunStarted,
    /// A World call whose answer the core no longer takes: a read of the
    /// run's log that outlived its deadline. The host may cancel it, and
    /// need not answer it.
    CancelCall {
        /// The call.
        id: ActionId,
    },
    /// What the delivery logs before it goes on for long: as it starts over
    /// in place, or waits to send a write again. [`Action::Done`] carries
    /// the rest. It is not answered.
    Log {
        /// The records, in order.
        records: Vec<LogRecord>,
    },
    /// The delivery is over.
    Done {
        /// What to do with the message.
        outcome: DeliveryOutcome,
        /// The runs whose end the delivery wrote, for the host's lifecycle
        /// hooks.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        run_ended: Vec<RunEnded>,
        /// How long an orchestrator delivery lingered, by what for, which
        /// the host sets on the delivery's span as the Workflow SDK's
        /// `workflow.linger.*_ms` attributes. Absent when it never lingered.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lingered: Option<LingerTimes>,
        /// What the host logs, in order, as the Workflow SDK's runtime and
        /// step loggers log it during a delivery.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        logs: Vec<LogRecord>,
        /// Why an orchestrator delivery ended early or restarted in place,
        /// as the Workflow SDK's exit reasons: `deadline`, `superseded`,
        /// `start-conflict-restart`, `run-ahead-restart` or
        /// `run-ahead-stop-handoff`. The host sets it on the delivery's
        /// span as `workflow.delivery.exit_reason`, with
        /// `workflow.delivery.handoff`, whenever it or `handoff` is set.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_reason: Option<String>,
        /// Whether the delivery handed its run to the next delivery of its
        /// message, which its `Redeliver{after: 0}` outcome asks for: the
        /// host sets it on the span as `workflow.delivery.handoff`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        handoff: bool,
        /// Whether an orchestrator delivery took the Workflow SDK's turbo
        /// path, starting the run without reading it, which the host sets
        /// on the delivery's span as `workflow.turbo`. A later restart in
        /// place leaves it set.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        turbo: bool,
        /// The age of a first delivery's message too old for the turbo
        /// path, which may replay a first delivery that already ran: the
        /// host sets it on the span as
        /// `workflow.turbo_skipped_message_age_ms`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turbo_skipped_message_age_ms: Option<u64>,
        /// Whether the World answered a write that carried
        /// `consumedThrough` without it, as the Workflow SDK's
        /// `disableRunAheadLiveOrderFor` records: the host declares no
        /// `consumedThrough` capability for the World in the deliveries it
        /// starts after, for the rest of the process.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        disable_run_ahead_live_order: bool,
        /// Whether the World recorded an outcome written ahead at a time
        /// other than the `occurredAt` it was sent, as the Workflow SDK's
        /// `disableRunAheadFor` records: the host sets
        /// `Limits.runAheadDepth` to 0 for the World in the deliveries it
        /// starts after, for the rest of the process.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        disable_run_ahead: bool,
        /// What the host does with the checkpoints of a run on a sandboxed
        /// engine as the delivery ends: capture the suspended workflow it
        /// holds, drop its parked heap, delete its stored snapshot, and
        /// what the process remembers of its snapshot threshold.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        checkpoint: Option<crate::sandbox::CheckpointDone>,
        /// What the process remembers of the delivered run from now on,
        /// which the host keeps in place of what it remembered and hands
        /// the run's next delivery as [`DeliveryStart::memory`]. Unset
        /// leaves what it remembers; empty forgets it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memory: Option<Box<RunMemory>>,
        /// More attributes of the delivery's span, by the names the Workflow
        /// SDK gives them: what a delivery with nothing to do was, and how
        /// many step messages it sent again.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        attributes: BTreeMap<String, JsonValue>,
    },
}

/// The class of the error the Workflow SDK throws for a rejected command.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub enum ErrorClass {
    /// A plain `Error`.
    Error,
    /// A `FatalError`, which fails a run without retries.
    FatalError,
    /// A `RangeError`, for an argument out of range.
    RangeError,
}

/// A log record a delivery reports for the host to log, as the Workflow
/// SDK's runtime logger logs it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LogRecord {
    /// The level it is logged at.
    pub level: LogLevel,
    /// The SDK logger that logs it.
    #[serde(default, skip_serializing_if = "LogNamespace::is_runtime")]
    pub namespace: LogNamespace,
    /// When set, the host logs the record only if this process has not
    /// logged one with the same key, remembering at most 10,000 keys
    /// before it forgets them all, as the SDK's `MAX_WARNED_KEYS`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub once: Option<String>,
    /// The record's text.
    pub message: String,
    /// Its structured attributes, as the SDK logs them with the text, such
    /// as `workflowRunId`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, JsonValue>,
}

impl LogRecord {
    /// A record of the runtime logger at `level`, without attributes.
    pub fn new(level: LogLevel, message: impl Into<String>) -> Self {
        Self {
            level,
            namespace: LogNamespace::Runtime,
            once: None,
            message: message.into(),
            attributes: BTreeMap::new(),
        }
    }

    /// The record with the attribute `key` set to `value`.
    pub fn with(mut self, key: &str, value: impl Into<JsonValue>) -> Self {
        self.attributes.insert(key.to_owned(), value.into());
        self
    }

    /// The record with the attributes `attributes` added.
    pub fn with_all<'a>(
        mut self,
        attributes: impl IntoIterator<Item = (&'a str, JsonValue)>,
    ) -> Self {
        self.attributes.extend(
            attributes
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value)),
        );
        self
    }

    /// The record logged by the step logger.
    pub fn step(mut self) -> Self {
        self.namespace = LogNamespace::Step;
        self
    }
}

/// The SDK logger a [`LogRecord`] is logged by, which names the namespace
/// its debug logging is enabled by (`workflow:runtime:*`, `workflow:step:*`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum LogNamespace {
    /// The runtime logger.
    #[default]
    Runtime,
    /// The step logger.
    Step,
}

impl LogNamespace {
    /// Whether it is the runtime logger.
    pub fn is_runtime(&self) -> bool {
        *self == LogNamespace::Runtime
    }
}

/// The level of a [`LogRecord`]. The SDK prints warnings and errors always,
/// and debug and info records only when debug logging names its logger.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum LogLevel {
    /// A debug record.
    Debug,
    /// An info record.
    Info,
    /// A warning.
    Warn,
    /// An error, such as the failure of a run the SDK logs as
    /// `Error while running workflow`.
    Error,
}

/// The time an orchestrator delivery lingered with nothing left to run, in
/// milliseconds, by what it lingered for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LingerTimes {
    /// For a wait due soon: `workflow.linger.wait_ms`.
    pub wait: u64,
    /// For a background step: `workflow.linger.step_ms`.
    pub step: u64,
    /// For open hooks: `workflow.linger.hook_ms`.
    pub hook: u64,
}

/// A run whose `run_completed` or `run_failed` a delivery wrote: a write the
/// World took, not one that converged on an end the log already held.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunEnded {
    /// The run.
    pub run_id: RunId,
    /// The run's workflow.
    pub workflow_name: String,
    /// `completed` or `failed`.
    pub status: crate::status::Status,
    /// The `run_failed`'s error, as the World stored it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Payload>,
    /// The `run_failed`'s error code, such as `USER_ERROR`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_code: String,
}

/// The identifier of a World call or a timer within one delivery.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, Decode,
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct ActionId(pub u32);

/// What the host feeds the session: the answers to its actions that are
/// ready.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Feed {
    /// The host's current time.
    pub now: Timestamp,
    /// The answers, in any order; at least one.
    pub answers: Vec<Answer>,
}

tagged! {
"Answer":
/// The host's answer to an [`Action`], or something that came of one.
#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    /// The result of an [`Action::WorldCall`].
    WorldResult {
        /// The call.
        id: ActionId,
        /// Its result.
        #[serde(with = "crate::result")]
        #[cfg_attr(
            feature = "schema",
            schemars(with = "crate::result::Wire<WorldResult, WorldError>")
        )]
        result: Result<WorldResult, WorldError>,
    },
    /// The Store's answer to [`Action::Read`] or [`Action::Commit`].
    Store {
        /// The answer.
        answer: StoreAnswer,
    },
    /// Where the workflow stopped after an [`Action::Replay`].
    Replayed {
        /// Where it stopped.
        result: ReplayResult,
    },
    /// Where the workflow stopped after an [`Action::SandboxReplay`].
    SandboxReplayed {
        /// Where it stopped.
        result: SandboxResult,
    },
    /// What the host found of a run's stored snapshot after an
    /// [`Action::LoadCheckpoint`].
    CheckpointLoaded {
        /// What it found.
        result: crate::sandbox::CheckpointLoad,
    },
    /// A step started with [`Action::StartStep`] returned.
    StepDone {
        /// The step.
        step_id: StepId,
        /// How the attempt ended.
        outcome: StepOutcome,
        /// When the attempt's code started, just before the host called the
        /// step function: the end of a hook resume's time to resume, which
        /// the core reports with [`Action::StepAttributes`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code_started_at: Option<Timestamp>,
        /// The attempt wrote to its own run (an abort or a hook's resume), so
        /// the core writes its outcome before the workflow
        /// takes it, as the Workflow SDK's `onOwnRunWrite` has it.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        wrote_to_run: bool,
    },
    /// The timer of an [`Action::Timer`] fired.
    Fired {
        /// The timer.
        id: ActionId,
    },
    /// The events the World's push brought after an [`Action::Watch`], as
    /// it brought them: the core reads those it doesn't know.
    Events {
        /// What the core tells its own writes by from other writers'.
        events: Vec<PushedEvent>,
    },
    /// The state of the World's push after an [`Action::Watch`]: `true`
    /// once it is subscribed, `false` when it fails or ends.
    Watched {
        /// Whether the push is up.
        live: bool,
    },
}
}

/// What workflow code may read about its run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunInfo {
    /// The run's ID.
    pub run_id: RunId,
    /// The run's workflow.
    pub workflow_name: String,
    /// The run's deployment.
    #[serde(default)]
    pub deployment_id: String,
    /// When the run started, which workflow and step code read as
    /// `workflowStartedAt`.
    pub started_at: Timestamp,
    /// The first run of the run's lineage, which step code reads.
    pub root_run_id: RunId,
    /// The app's URL, as workflow and step code read it in the Workflow
    /// SDK's `workflowMetadata.url`: the host's
    /// [`DeliveryStart::base_url`] without its query, fragment and
    /// trailing slashes.
    #[serde(default)]
    pub url: String,
    /// Whether the run's payloads are encrypted: it has a key. Workflow
    /// and step code read it as `workflowMetadata.features.encryption`.
    #[serde(default)]
    pub encryption: bool,
    /// The prefix of the names of the run's user streams,
    /// `strm_<ULID>_user`: a stream with a namespace is named the prefix,
    /// `_`, then the namespace in base64url without padding.
    #[serde(default)]
    pub stream_prefix: String,
    /// The spec version the run was created with, which decides what its
    /// workflow may do, such as call rate limits and locks.
    #[serde(default)]
    pub spec_version: u32,
}

/// One thing that happened to the workflow. Each job carries `at`, the replay
/// clock: workflow code that reads the time after the job sees `at`, so every
/// replay reads the same times.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Job {
    /// Discard the workflow the SDK holds for this delivery, if any, and
    /// call the workflow function from its start: the replay of the run
    /// from its log. The first replay of a delivery starts with it, and
    /// so does a replay after the core found the workflow it holds out of
    /// step with the log; no other job is ever first.
    StartWorkflow {
        /// The replay clock: the run's creation time.
        at: Timestamp,
        /// The workflow's argument list.
        input: EncodedValue,
        /// The run.
        run: RunInfo,
        /// Reports that the host keeps the run's state for this workflow
        /// ([`DeliveryStart::state_records`]): the values it is handed are
        /// as the run's log holds them, state records included, and it
        /// writes the inputs of [`Command::Step`] as the log is to hold
        /// them, without [`FROZEN_TAG`]. Unset, the core reads and writes
        /// the records.
        #[serde(default, skip_serializing_if = "is_false")]
        state_records: bool,
    },
    /// A step returned: its `step_completed`.
    StepCompleted {
        /// The replay clock.
        at: Timestamp,
        /// The step.
        correlation_id: StepId,
        /// Its return value.
        output: EncodedValue,
    },
    /// A step failed for good: its `step_failed`.
    StepFailed {
        /// The replay clock.
        at: Timestamp,
        /// The step.
        correlation_id: StepId,
        /// Its error.
        error: EncodedValue,
    },
    /// A wait is due: its `wait_completed`.
    WaitCompleted {
        /// The replay clock.
        at: Timestamp,
        /// The wait.
        correlation_id: WaitId,
    },
    /// A hook's creation is recorded: it holds its token. Settles what
    /// waits on the creation, such as the SDK's `hook.getConflict()`.
    HookCreated {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
    },
    /// A hook received a payload. A hook may receive many.
    HookReceived {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
        /// The payload; a webhook's is its request.
        payload: EncodedValue,
        /// The `hook_received` event, by which later state may refer to the
        /// payload's strings, for a host that keeps the run's state.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<EventId>,
    },
    /// A hook could not claim its token because another run holds it.
    HookConflict {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
        /// The run that holds the token.
        conflicting_run_id: RunId,
        /// The message of the `FatalError` a hook that asked for a forced
        /// claim throws instead of a `HookConflictError`, without a
        /// conflicting run, as the Workflow SDK's: present when the World
        /// gave no reason for the refusal, as a World that does not support
        /// forcing does. A hook that did not ask to force ignores it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        force_unsupported: Option<String>,
    },
    /// A hook lost its token to another hook's forced claim; it receives no
    /// more payloads.
    HookClaimed {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
        /// The hook that took the token.
        claimed_by: HookForceClaim,
    },
    /// An attribute write the workflow made is recorded. It does not move
    /// the replay clock.
    AttributesSet {
        /// The write.
        attributes_id: String,
    },
    /// A rate limit call goes ahead.
    RateAcquired {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        rate_id: String,
    },
    /// A rate limit call's slot is past its longest wait; the SDK rejects
    /// the call with its `RateLimitMaxWaitError`.
    RateFailed {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        rate_id: String,
        /// The slot that was too late, when the World said.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        acquire_at: Option<Timestamp>,
    },
    /// A lock call holds a slot. The SDK resolves the call with the slot,
    /// held from then until workflow code releases it.
    LockAcquired {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        lock_id: String,
        /// The slot's fencing token.
        fencing_token: u64,
        /// When the slot's lease runs out.
        lease_expires_at: Timestamp,
    },
    /// A lock call ended without holding a slot; the SDK rejects the call
    /// with the error its reason names.
    LockFailed {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        lock_id: String,
        /// Why, as the World recorded it.
        reason: String,
        /// The most concurrency the World accepts, with
        /// `concurrency_too_high`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_concurrency: Option<u64>,
    },
    /// A held slot was given back; the SDK resolves the release.
    LockReleased {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        lock_id: String,
        /// Whether the slot was still held.
        released: bool,
        /// Whether its lease had run out.
        lease_expired: bool,
    },
    /// An awaited run returned: the output of its
    /// [`READ_RETURN_VALUE_STEP`].
    ChildRunCompleted {
        /// The replay clock.
        at: Timestamp,
        /// The await, as [`CommandReply::ChildRunAwaited`] named it.
        await_id: String,
        /// The run's return value.
        output: EncodedValue,
    },
    /// An awaited run failed or was cancelled, or its value could not be
    /// read: the error of its [`READ_RETURN_VALUE_STEP`].
    ChildRunFailed {
        /// The replay clock.
        at: Timestamp,
        /// The await.
        await_id: String,
        /// The error.
        error: EncodedValue,
    },
    /// An abort controller's abort is recorded: the first `hook_received`
    /// of its hook. The SDK aborts the controller's signal here, unless it
    /// already did, and fires its listeners.
    Aborted {
        /// The replay clock.
        at: Timestamp,
        /// The controller's hook.
        hook_id: HookId,
        /// The abort's reason; none reads as an `AbortError`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<EncodedValue>,
    },
}

tagged! {
"Command":
/// A durable operation workflow code declares. The machine answers each at
/// once with a [`CommandReply`]. Commands must be sent in the order the
/// workflow code reaches them; that order is what replay matches against the
/// log.
#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    /// Declare a step call, as the Workflow SDK's `useStep` does.
    Step {
        /// The step's registered name.
        step_name: String,
        /// The step's argument list. Values the workflow froze are wrapped
        /// in [`FROZEN_TAG`].
        input: EncodedValue,
        /// Whether the orchestrator may run the step itself.
        #[serde(default)]
        inline: InlinePolicy,
        /// The `SerializationError` the step's arguments failed to
        /// serialize with. The core then records the step as failed with
        /// it, as the SDK does, and doesn't read `input`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_error: Option<EncodedValue>,
        /// Replay the step from the log, never schedule it. `input` is left
        /// empty, as a replay doesn't read it, which saves serializing the
        /// arguments of recorded steps. When the log doesn't hold the step,
        /// nothing is declared, the answer is
        /// [`CommandReply::StepUnrecorded`], and the SDK sends the step
        /// again with its arguments.
        #[serde(default, skip_serializing_if = "is_false")]
        replay_only: bool,
    },
    /// Declare a timer.
    Sleep {
        /// When it is due. The SDK turns a duration into a time with the
        /// replay clock.
        until: Timestamp,
    },
    /// Declare a hook.
    CreateHook {
        /// The token to claim; the machine draws one from the run's seed
        /// when unset.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        /// The hook's metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<EncodedValue>,
        /// HTTP requests to the hook's URL resume it.
        #[serde(default)]
        webhook: bool,
        /// Take the token from the run that holds it.
        #[serde(default)]
        force: bool,
        /// The SDK made the hook for itself, such as an abort signal's or a
        /// parent's child-run completion hook: written as `isSystem`.
        #[serde(default)]
        system: bool,
        /// Reserve the token until this time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_retention_until: Option<Timestamp>,
        /// The name of the option that set `token_retention_until`, which a
        /// rejection names; `minRetention` when unset.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retention_option: Option<String>,
    },
    /// Release a hook's token.
    DisposeHook {
        /// The hook.
        hook_id: HookId,
    },
    /// The workflow waits on a hook's creation, such as with the SDK's
    /// `hook.getConflict()`: the orchestrator that records the creation replays
    /// again so the workflow sees it.
    AwaitHookCreation {
        /// The hook.
        hook_id: HookId,
    },
    /// Change the run's attributes. An SDK sends no command for an empty
    /// change. Step code sends it while its step runs too: the reply is
    /// then a [`CommandReply::Call`] with the out-of-band write to make.
    SetAttributes {
        /// The changes, applied in order.
        changes: Vec<AttributeChange>,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_attributes: bool,
    },
    /// Make a rate limit call: go ahead once the key lets the call through.
    /// The SDK turns its duration options into milliseconds and times.
    RateLimit {
        /// The rate limit's key.
        key: String,
        /// The calls the key lets through per period.
        limit: u64,
        /// The period, in milliseconds.
        period_ms: u64,
        /// The latest the call waits: the replay clock plus its longest
        /// wait, at most 30 days.
        expires_at: Timestamp,
        /// The calls the key may save up.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        burst: Option<u64>,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_key: bool,
    },
    /// Make a lock call: hold one of the key's slots.
    Lock {
        /// The lock's key.
        key: String,
        /// How many calls may hold the key at once.
        #[serde(default = "default_lock_concurrency")]
        concurrency: u64,
        /// How long a held slot lasts, in milliseconds.
        #[serde(default = "default_lock_lease")]
        lease_ttl_ms: u64,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_key: bool,
    },
    /// Give back the slot a lock call holds.
    ReleaseLock {
        /// The call.
        lock_id: String,
    },
    /// Draw values in [0, 1) from the run's seed, as `Math.random` does in
    /// the Workflow SDK. Workflow code's randomness, IDs and tokens all come
    /// from one generator, so draws must go through the machine in order. A
    /// random byte is the floor of a value times 256.
    Random {
        /// How many values.
        count: u32,
    },
    /// Draw the next ULID from the run's seed, as the SDK's
    /// `generateUlid` does for the IDs its abort signals name. It advances
    /// the stream the run's correlation IDs come from.
    Ulid,
    /// Draw random bytes from the run's seed, as the Workflow SDK's
    /// `crypto.getRandomValues` does: each byte is the floor of a
    /// [`Command::Random`] value times 256.
    RandomBytes {
        /// How many bytes.
        count: u32,
    },
    /// Draw a version 4 UUID from the run's seed, as the Workflow SDK's
    /// `crypto.randomUUID` does from 31 [`Command::Random`] values.
    Uuid,
    /// Await a run's return value, as the Workflow SDK's `run.returnValue`
    /// does in workflow code. Answered with
    /// [`CommandReply::ChildRunAwaited`]; the value comes as
    /// [`Job::ChildRunCompleted`] or [`Job::ChildRunFailed`] naming the
    /// await.
    ///
    /// A run the workflow started (`child`) is awaited on the run's
    /// child-run completion hook, as the SDK does: the core creates the
    /// hook, the system hook [`CHILD_RUN_COMPLETION_TOKEN_PREFIX`] and the
    /// run's ID, on the first await, reads the awaited runs that finished
    /// with the built-in step [`READ_FINISHED_RUNS_STEP`], waits for the
    /// payloads finished children resume the hook with, and keeps a wait
    /// that reads every awaited run again in case a resume was lost: 5
    /// minutes after the wait starts, then doubling up to 6 hours. Once a
    /// child finished, and for any other run at once, the core reads its
    /// return value with the built-in step [`READ_RETURN_VALUE_STEP`]. A
    /// child awaited again is the same await.
    AwaitChildRun {
        /// The run.
        run_id: RunId,
        /// The workflow started the run, so it resumes the workflow's
        /// completion hook when it ends.
        #[serde(default)]
        child: bool,
    },
    /// Create an abort controller, as the Workflow SDK's `new
    /// AbortController()` does in workflow code: the core draws a ULID and
    /// creates the system hook `abrt_` and the ULID. Answered with
    /// [`CommandReply::AbortControllerCreated`]; an abort recorded on the
    /// hook comes as [`Job::Aborted`].
    CreateAbortController,
    /// Abort a controller, as the Workflow SDK's `controller.abort(reason)`
    /// does. Workflow code sends it for a controller it created: the core
    /// records the abort as the SDK does once the workflow suspends, a
    /// `hook_received` of `{ aborted: true, reason }` on its hook, then that
    /// payload as one frame of its stream, which it closes, and answers
    /// [`CommandReply::Ok`]. An abort the log holds, or one already sent,
    /// changes nothing. Step code sends it for a controller it was handed,
    /// and is answered with [`CommandReply::AbortRecord`].
    Abort {
        /// The controller's hook token.
        token: String,
        /// The abort's reason; none reads as an `AbortError`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<EncodedValue>,
    },
}
}

/// The prefix of a workflow's child-run completion hook token, before its
/// run's ID.
pub const CHILD_RUN_COMPLETION_TOKEN_PREFIX: &str = "wkf_child_run_completion:";

/// The prefix of an abort controller's hook token, before its ULID.
pub const ABORT_TOKEN_PREFIX: &str = "abrt_";

/// The module the Workflow SDK's `Run` class is compiled in, as its
/// builders name `@workflow/core`'s `runtime/run` export: the export's path
/// and the release, [`WORKFLOW_CORE_VERSION`](crate::WORKFLOW_CORE_VERSION).
pub const RUN_MODULE: &str = concat!(
    "@workflow/core/runtime/run@",
    crate::workflow_core_version!()
);

/// The serialization class ID of the Workflow SDK's `Run` class, which the
/// built-in steps' inputs name as their `thisVal`.
pub const RUN_CLASS_ID: &str = concat!(
    "class//@workflow/core/runtime/run@",
    crate::workflow_core_version!(),
    "//Run"
);

/// The built-in step that reports which of a list of runs finished: the
/// Workflow SDK's static step `Run.readFinishedRunIds`, under the ID its
/// builders give it. Its input is `{ args: [runIds], closureVars, thisVal }`
/// with the `Run` class as `thisVal`; it returns the IDs of the runs that
/// are completed, failed or cancelled, in their order, counting a run that
/// cannot be found as finished. Every SDK registers it.
pub const READ_FINISHED_RUNS_STEP: &str = concat!(
    "step//@workflow/core/runtime/run@",
    crate::workflow_core_version!(),
    "//Run.readFinishedRunIds"
);

/// The built-in step that reads a run's return value: the Workflow SDK's
/// step `Run#readReturnValue`, under the ID its builders give it. Its input
/// is `{ args: [], closureVars, thisVal }` with the run's `Run` instance as
/// `thisVal`, whose data is `{ runId, resilientStart, parentRunId? }`; it
/// waits for the run to end and returns its output, and fails for good with
/// the run's failure or cancellation, as `run.returnValue` rejects. Every
/// SDK registers it.
pub const READ_RETURN_VALUE_STEP: &str = concat!(
    "step//@workflow/core/runtime/run@",
    crate::workflow_core_version!(),
    "//Run#readReturnValue"
);

/// The devalue type an SDK wraps a value in to mark it frozen:
/// `["Frozen", index]`, in a step's input and a step's output. The core
/// writes a frozen value, and everything it holds, as a state reference to
/// the versions the run's log holds, as the Workflow SDK writes frozen
/// values, and writes the payload without the type. Unmarked values are
/// written as they are. `["Frozen", index, token]` marks an object the core
/// handed the host with that token ([`DeliveryStart::frozen_identity`]): the
/// core takes it for that object when it holds the same data.
pub const FROZEN_TAG: &str = "Frozen";

/// The name of an abort controller's stream: `strm_`, the ULID of its hook
/// token, `_system_abort`.
pub fn abort_stream_name(token: &str) -> String {
    let ulid = token.strip_prefix(ABORT_TOKEN_PREFIX).unwrap_or(token);
    format!("strm_{ulid}_system_abort")
}

/// Whether an orchestrator may run a step's attempts itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum InlinePolicy {
    /// Inline within the orchestrator's limits.
    #[default]
    Auto,
    /// Inline regardless of the limits.
    Always,
    /// Always a step delivery.
    Never,
}

/// The machine's answer to a [`Command`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandReply {
    /// The step's correlation ID, which its [`Job::StepCompleted`] or
    /// [`Job::StepFailed`] names.
    StepScheduled {
        /// The step.
        correlation_id: StepId,
    },
    /// The log doesn't hold the step a [`Command::Step`] with `replay_only`
    /// named.
    StepUnrecorded,
    /// The wait's correlation ID, which its [`Job::WaitCompleted`] names.
    WaitScheduled {
        /// The wait.
        correlation_id: WaitId,
    },
    /// The hook's ID and the token it claims.
    HookCreated {
        /// The hook.
        hook_id: HookId,
        /// Its token.
        token: String,
    },
    /// The rate limit call's ID, which its jobs name.
    RateScheduled {
        /// The call.
        rate_id: String,
    },
    /// The lock call's ID, which its jobs and its release name.
    LockScheduled {
        /// The call.
        lock_id: String,
    },
    /// The drawn values.
    Random {
        /// The values, in draw order.
        values: Vec<f64>,
    },
    /// The drawn ULID.
    Ulid {
        /// The ULID.
        ulid: String,
    },
    /// The drawn bytes.
    Bytes {
        /// The bytes.
        bytes: Payload,
    },
    /// The drawn UUID.
    Uuid {
        /// The UUID, in lowercase hex with hyphens.
        uuid: String,
    },
    /// The await of a [`Command::AwaitChildRun`], which its
    /// [`Job::ChildRunCompleted`] or [`Job::ChildRunFailed`] names: the
    /// run's ID for a child, and the ID of the step that reads the value
    /// for another run.
    ChildRunAwaited {
        /// The await.
        await_id: String,
    },
    /// The abort controller workflow code created.
    AbortControllerCreated {
        /// Its hook.
        hook_id: HookId,
        /// Its hook token, `abrt_` and a ULID.
        token: String,
        /// The stream steps that hold its signal follow.
        stream_name: String,
    },
    /// The abort step code made, for the host to record as the Workflow
    /// SDK's `resumeHook` does: resume the hook `token` with `payload`,
    /// writing the run's wake message unless `wake` is false, then write
    /// `payload` as one frame of `stream_name` and close it. A retry finds
    /// the stream closed.
    AbortRecord {
        /// The controller's hook token.
        token: String,
        /// The payload, `{ aborted: true, reason }`.
        payload: EncodedValue,
        /// The controller's stream.
        stream_name: String,
        /// The resume queues the run's orchestrator. An inline step runs in
        /// the orchestrator, which reads the abort as it writes the step's
        /// outcome.
        wake: bool,
    },
    /// The attribute write's ID, which its [`Job::AttributesSet`] names.
    AttributesScheduled {
        /// The write.
        attributes_id: String,
    },
    /// The command is invalid: the SDK throws an error of the class `name`
    /// with the message where the workflow made the call.
    Rejected {
        /// Why, as the Workflow SDK words it, with its own API names.
        message: String,
        /// The class of the error the SDK throws.
        name: ErrorClass,
        /// The check that refused the command, for a host that words the
        /// error with its own API names, such as `hook_token_empty`.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        code: String,
        /// The values the message names, by name.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        fields: BTreeMap<String, JsonValue>,
    },
    /// The World call that carries out a command step code sent: the host
    /// makes it, and its result is the answer step code awaits.
    Call {
        /// The call.
        call: Box<WorldCall>,
    },
    /// The command was accepted.
    Ok,
    /// The command does not match what the run's log recorded at this point,
    /// so workflow code is not deterministic or changed under a running run.
    /// The SDK stops running workflow code and answers
    /// [`ReplayResult::Stopped`]; the core replays again from a fresh read
    /// of the log.
    Diverged {
        /// What the log recorded and what the replay reached.
        reason: String,
    },
}

tagged! {
"ReplayResult":
/// Where the workflow stopped after a replay.
#[derive(Clone, Debug, PartialEq)]
pub enum ReplayResult {
    /// It suspended, waiting on jobs it has not received. The SDK keeps it,
    /// parked, for the delivery's next replay.
    Suspended {
        /// The open hooks whose next payload the workflow waits on, as the
        /// Workflow SDK's `WorkflowSuspension.observedHookIds`. Unset, the
        /// SDK can't tell: the core takes every open hook as one the
        /// workflow may wait on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        observed_hooks: Option<Vec<HookId>>,
    },
    /// It returned.
    Completed {
        /// The return value.
        output: EncodedValue,
    },
    /// It threw or returned an error, which fails the run.
    Failed {
        /// The error.
        error: EncodedValue,
        /// The error's code, as the Workflow SDK's `classifyRunError`
        /// classifies it; `USER_ERROR` when unset.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        error_code: String,
        /// What the core logs of the error, as the SDK logs a run's
        /// failure. Without it, the failure is not logged.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        report: Option<ThrownError>,
    },
    /// The SDK stopped after a [`CommandReply::Diverged`].
    Stopped,
}
}

/// What a host reports of an error its workflow threw, for the core to log
/// as the Workflow SDK logs a run's failure.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ThrownError {
    /// The error's name, such as `TypeError`.
    pub name: String,
    /// Its message.
    pub message: String,
    /// Its stack, mapped to the workflow's source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    /// Its chain of causes, as the SDK's `formatErrorCauseChain` formats it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
}

/// A step attempt for the SDK to run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepInvocation {
    /// The run.
    pub run: RunInfo,
    /// The step.
    pub step_id: StepId,
    /// The step's registered name.
    pub step_name: String,
    /// The step's argument list, as recorded: an inline attempt runs with the
    /// recorded input too, never the workflow's own value.
    pub input: EncodedValue,
    /// This attempt, from 1.
    pub attempt: u32,
    /// The most attempts the step gets.
    pub max_attempts: u32,
    /// When the step's first attempt started.
    pub started_at: Timestamp,
    /// Reports that the orchestrator runs the attempt inline.
    pub inline: bool,
    /// The step latency telemetry the attempt's outcome records, when the
    /// attempt measures it. The host sets it on the attempt's span, as the
    /// Workflow SDK sets `step.ttfs_ms`, `step.stso_ms`, `step.rsfs_ms`,
    /// `step.final_scheduling_replay_ms` and `step.latency_optimizations`
    /// before the step's code runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency: Option<Box<StepTelemetry>>,
    /// The attempt runs while the run's `run_started` is written: the World
    /// takes nothing else for the run before it, so the host holds what the
    /// step's code writes to the run (attributes, stream chunks, hook
    /// resumes) until [`Action::RunStarted`].
    #[serde(default, skip_serializing_if = "is_false")]
    pub awaits_run_start: bool,
    /// The input is as the run's log holds it, state records included, as
    /// the host keeps the run's state: a sandboxed engine's guest does, and
    /// so does a host that sets [`DeliveryStart::state_records`]. The host
    /// reads the records, and writes the output's own.
    #[serde(default, skip_serializing_if = "is_false")]
    pub state_records: bool,
}

/// A command step code sends while its step runs, naming the step.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepCommand {
    /// The running step.
    pub step_id: StepId,
    /// The command.
    pub command: Command,
}

tagged! {
"StepOutcome":
/// How a step attempt ended.
#[derive(Clone, Debug, PartialEq)]
pub enum StepOutcome {
    /// The step returned.
    Completed {
        /// The return value. Values the step froze are wrapped in
        /// [`FROZEN_TAG`].
        output: EncodedValue,
    },
    /// The step threw or returned an error.
    Failed {
        /// The error.
        error: EncodedValue,
        /// The error's message, which the core quotes when it fails the step
        /// for using its attempts.
        #[serde(default)]
        message: String,
        /// The error is fatal: no retry.
        #[serde(default)]
        fatal: bool,
        /// How long after it returned to retry the step, when the error
        /// asked for a delay, such as a `RetryableError`'s `retryAfter`.
        /// The core adds it to the `now` of the feed that brings the
        /// outcome.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after_ms: Option<Millis>,
        /// The step ended because its abort signal fired: the error is the
        /// abort itself, such as an `AbortError`. The core records it as
        /// the Workflow SDK does, as a `FatalError` whose message is
        /// `Aborted: ` and the error's, with the error's stack.
        #[serde(default)]
        aborted: bool,
    },
    /// The host ran no step code, since another delivery in its process was
    /// running this step, or a write the attempt starts behind failed. The
    /// core records nothing, and the message is delivered again.
    NotRun {
        /// How long until the delivery comes back.
        after: Millis,
    },
}
}

/// How a delivery ended, which tells the host what to do with its message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum DeliveryOutcome {
    /// Acknowledge the message.
    Ack,
    /// Deliver the same message again after `after`; zero is a handoff.
    Redeliver {
        /// The delay.
        after: Millis,
    },
    /// The delivery failed; the World retries it as its queue retries
    /// failures.
    Retry {
        /// Why.
        message: String,
        /// The World's error the delivery failed on, when a World call
        /// failed: a host rethrows the error its World threw, as the SDK
        /// does.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<Box<WorldError>>,
    },
}

/// A lock call's concurrency when it names none.
pub const DEFAULT_LOCK_CONCURRENCY: u64 = 1;

/// A lock call's lease when it names none: an hour.
pub const DEFAULT_LOCK_LEASE_MS: u64 = 60 * 60 * 1000;

fn default_lock_concurrency() -> u64 {
    DEFAULT_LOCK_CONCURRENCY
}

fn default_lock_lease() -> u64 {
    DEFAULT_LOCK_LEASE_MS
}

/// Reports whether a codec is zstd, the default.
fn is_zstd(codec: &Codec) -> bool {
    *codec == Codec::Zstd
}
