//! The backend runs are recorded in.
//!
//! A [`World`] holds runs, their steps, event logs, hooks and streams, and a
//! queue, each a namespace as in `@workflow/world`: `world.runs().get(..)`,
//! `world.events().list(..)`. Its queue hands each delivery to an
//! [`Executor`], bound to a [`Runtime`] of the World. As `@workflow/world`'s
//! `World` extends its `Storage`, `Queue` and `Streamer`, [`World`] extends
//! [`Storage`] (runs, steps, event logs and hooks), [`Queue`] and
//! [`Streamer`].
//!
//! The members `@workflow/world` marks optional have defaults a World
//! overrides when it does better: [`Runs::get_many`] reads each run,
//! [`Runs::wait_for_terminal_status`] reads the run until it ends,
//! [`Runs::cancel_many`] is unsupported, so callers cancel one run at a
//! time, [`Events::subscribe`] offers no feed, [`World::start`] and
//! [`World::close`] do nothing, and [`World::public_url`] is
//! [`default_public_url`]'s. A World that overrides `get_many`,
//! `cancel_many` or `subscribe` lists it in [`World::features`]
//! (`get_many`, `cancel_many`, `events_feed`), which callers choose by:
//! the defaults are not batch operations or feeds.
//!
//! The SDK's Worlds are its submodules, each behind its feature:
//! [`local`] (the Workflow SDK's Local World), [`postgres`] (the Workflow
//! SDK's Postgres World), [`vercel`] (Vercel's World) and [`remote`] (a
//! World a World Remote server serves). `testing`, behind the `testing`
//! feature, tests workflows on a temporary Local World and holds the World
//! conformance suite.

#[cfg(feature = "local")]
pub mod local;
#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(any(feature = "remote", feature = "server"))]
pub mod remote;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(feature = "vercel")]
pub mod vercel;

mod analytics;
mod dispatch;
#[cfg(any(feature = "local", feature = "postgres", feature = "vercel"))]
mod env;
mod errors;
mod events_feed;
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) mod flow_route;
mod locks;
mod queue;
mod run_batches;
mod storage;
pub mod store;
mod streamer;
mod urls;
#[cfg(feature = "handlers")]
pub(crate) mod usage;
mod world;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// The earliest spec version whose runs the SDK runs.
pub const SPEC_VERSION_MIN_SUPPORTED: u32 =
    workflow_sdk_rs_core::protocol::SPEC_VERSION_SINGLE_ORCHESTRATOR;

/// The newest spec version whose runs the SDK runs.
pub const SPEC_VERSION_MAX_SUPPORTED: u32 = workflow_sdk_rs_core::protocol::SPEC_VERSION_LOCKS;

pub use workflow_sdk_rs_core::protocol::client::{
    AnalyticsAttributeKey, AnalyticsAttributesListInput, AnalyticsEvent, AnalyticsEventsGetInput,
    AnalyticsEventsGetManyInput, AnalyticsEventsListByCorrelationIdInput, AnalyticsEventsListInput,
    AnalyticsHook, AnalyticsHooksGetInput, AnalyticsHooksListInput, AnalyticsRun,
    AnalyticsRunsGetInput, AnalyticsRunsListInput, AnalyticsStep, AnalyticsStepsGetInput,
    AnalyticsStepsListInput, AnalyticsWait, AnalyticsWaitsGetInput, AnalyticsWaitsListInput,
    ClientCall, ClientResult, DeleteDataOutcome, DeleteDataSummary, DeleteRunDataResult,
    DeleteRunsDataResult, EventsListByCorrelationIdInput, HooksGetByTokenInput, HooksGetInput,
    HooksListInput, PaginatedResponse, PaginationOptions, ResolveData, RunsDeleteDataManyInput,
    RunsListInput, RunsSetAttributesInput, SortOrder, StepsGetInput, StepsListInput,
    StreamChunksResponse, StreamInfoResponse, StreamsCloseInput, StreamsGetChunksInput,
    StreamsGetInfoInput, StreamsListInput,
};
pub use workflow_sdk_rs_core::protocol::entities::{Hook, Run, Step};
pub use workflow_sdk_rs_core::protocol::event::Event;
pub use workflow_sdk_rs_core::protocol::payload::Payload;
pub use workflow_sdk_rs_core::protocol::queue::{
    HealthCheckPayload, LockTickPayload, QueueBatchInput, QueueBatchItem, QueueHandlerResult,
    QueueInput, QueueMeta, QueueOptions, QueuePayload, QueueResult, WorkflowInvokePayload,
};
pub use workflow_sdk_rs_core::protocol::world::{
    Capabilities as WorldCapabilities, EventBatchResult, EventListResponse, EventResult,
    EventsCreateBatchInput, EventsCreateInput, EventsGetInput, EventsListInput, Features,
    LockTickResult, LocksTickInput, RunsGetEncryptionKeyInput, RunsGetInput,
    StreamsWriteMultiInput, WAIT_CONTINUATION_MAX_DELAY_MS, WorldCall, WorldError, WorldErrorCode,
    WorldResult,
};

pub use self::analytics::{
    Analytics, AnalyticsAttributes, AnalyticsEvents, AnalyticsHooks, AnalyticsRuns, AnalyticsSteps,
    AnalyticsWaits,
};
#[cfg(feature = "handlers")]
pub(crate) use self::dispatch::client_call;
pub(crate) use self::dispatch::{call, queue_each};
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use self::dispatch::{namespace_accessors, queue_calls, serve_namespaces, served_flag};
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) use self::errors::unexpected;
pub use self::errors::{unsupported, world_error};
pub use self::events_feed::{EventFeed, EventsSubscribeInput};
pub use self::locks::WorldLocks;
pub use self::queue::Queue;
pub use self::run_batches::{
    BULK_CANCEL_MAX_RUN_IDS, BulkCancelWorkflowRunResult, BulkCancelWorkflowRunsResult,
    CancelOutcome, CancelSummary, RunsCancelManyInput, RunsGetManyInput,
};
pub use self::storage::{
    Events, Hooks, Runs, RunsWaitForTerminalStatusInput, Steps, Storage, get_runs_each,
};
pub use self::store::{Store, StoreTransaction};
#[doc(hidden)]
pub use self::streamer::OpenRead;
pub(crate) use self::streamer::STREAM_UNWRITABLE;
#[cfg(test)]
pub(crate) use self::streamer::SocketStatus;
#[cfg(any(feature = "vercel", feature = "remote"))]
pub(crate) use self::streamer::direct_write_session;
pub use self::streamer::{
    StreamWriteDeduper, StreamWriteSession, Streamer, Streams, StreamsCreateWriteSessionInput,
    create_stream_write_session,
};
pub use self::urls::{default_public_url, normalize_base_url};
pub use self::world::World;
pub use crate::clock::Clock;
pub use crate::runtime::{BoundExecutor, Executor, Runtime};

/// A boxed future a [`World`] returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The result of one message of a queued batch.
pub type QueueBatchResult = Result<QueueResult, WorldError>;
