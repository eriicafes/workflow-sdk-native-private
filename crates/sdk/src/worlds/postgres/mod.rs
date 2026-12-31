//! The Postgres World: runs stored in the tables of the Workflow SDK's
//! `@workflow/world-postgres`, and delivered by Graphile Worker jobs in its
//! shape. A database belongs to one SDK, whose workflows its runs run.
//!
//! [`PostgresWorld`] is a Store ([`crate::worlds::Store`]): the core's
//! sessions decide every write, each in one Postgres transaction. Each
//! round of their reads is one round trip that takes the records' advisory
//! locks and reads them, and the commit is one more. Processes may share
//! the database.
//!
//! Its queue is Graphile Worker's: each message is a job of the task
//! `<jobPrefix>flows`, or `<jobPrefix><deploymentId>_flows` with a
//! [`Config::deployment_id`], as world-postgres names them, which the World's
//! worker executes in this process with [`Config::executor`], or posts to the
//! app's flow route under [`Config::base_url`], which [`flow()`] serves.
//! Graphile Worker for Rust names a worker's
//! tasks at compile time, so the worker claims and completes jobs with the
//! crate's queries instead, under the names the configuration makes. With
//! a deployment, each deployment's workers take only its runs' jobs, a
//! message for another deployment's run goes to that deployment's task,
//! and the World declares deployment affinity.
//!
//! Opening the World migrates its tables and Graphile Worker's and starts
//! it: starts the worker, unless [`PostgresWorld::open`] says otherwise, and queues again
//! the runs of its job prefix that have not ended, keyed by run, as
//! world-postgres's `start` does, except those parked on a hook or a wait
//! with nothing due and no delivery running. A spec 9 run's orchestrator
//! deliveries are serialized across processes by its delivery lease, and a
//! running delivery's job lock is renewed, so a crashed process's jobs are
//! delivered again after [`Config::job_lock_stale_seconds`]. Stream chunks,
//! committed event writes and runs' ends are announced with `NOTIFY`,
//! which `streams.get`, `events.subscribe` and
//! `runs.waitForTerminalStatus` listen to.
//!
//! With [`Config::data_retention`] or [`Config::metadata_retention`] set,
//! a Graphile Worker job runs a sweep every 5 minutes that deletes the
//! data, then the records, of runs that ended longer ago than that. A run
//! the sweep deleted refuses its late writes as an ended run does.
//!
//! With [`Config::encryption_keys`] (or `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`)
//! or [`Config::get_encryption_key_for_run`], runs are encrypted with keys
//! resolved as world-postgres resolves them: see [`EncryptionKeyEntry`].
//!
//! The World has the `analytics` feature: run, step, event, hook and wait
//! metadata read from its tables.
//!
//! ```ignore
//! let world = postgres::PostgresWorld::open(postgres::Config {
//!     executor: Some(Arc::new(workflow::Registry::registered())),
//!     ..postgres::Config::default()
//! })
//! .await?;
//! workflow::set_world(world.clone());
//! // ...
//! world.close().await;
//! ```
//!
//! What world-postgres does that this World does not: its invoke mode and
//! executor lane, which need the `invoke` capability and invocation
//! mailbox the World protocol and the runtime don't have; and the
//! migration of jobs older versions of world-postgres left in per-run
//! Graphile queues.

mod analytics;
mod codec;
mod config;
mod encryption_keys;
mod events_feed;
mod graphile_migrate;
mod handler;
mod leases;
mod loopback;
mod notify;
mod queries;
mod queue;
mod retention;
mod runner;
mod schema;
#[cfg(test)]
mod sdk_schema_tests;
mod sql;
mod storage;
mod store;
mod streamer;
#[cfg(test)]
mod testing;
mod world;
#[cfg(test)]
mod world_vectors_tests;

pub use self::config::{
    Config, DEFAULT_CONNECTION_STRING, DEFAULT_GRAPHILE_SCHEMA, DEFAULT_HOOK_RETENTION_LIMIT,
    DEFAULT_JOB_LOCK_STALE_SECONDS, DEFAULT_JOB_PREFIX, DEFAULT_MAX_EVENTS,
    DEFAULT_QUEUE_CONCURRENCY, DEFAULT_SCHEMA, MAX_JOB_PREFIX_LENGTH, UNPINNED_DEPLOYMENT_ID,
    job_prefix_of,
};
pub use self::encryption_keys::{
    ENCRYPTION_KEYS_ENV, EncryptionKeyEntry, EncryptionKeyFn, KeyFrom, KeyList, RootKey,
    derive_run_key, parse_encryption_keys_env,
};
#[cfg(feature = "server")]
pub use self::handler::handler;
pub use self::handler::{flow, webhook};
pub use self::queue::{
    COMPLETED_IDEMPOTENCY_CACHE_LIMIT, FLOWS_TASK, MAX_COALESCED_RERUNS, MAX_JOB_ATTEMPTS,
    RETENTION_SWEEP_TASK,
};
pub use self::world::PostgresWorld;
pub use crate::worlds::flow_route::FlowHandler;
