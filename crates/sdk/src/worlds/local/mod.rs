//! The Local World: runs stored on disk, in the database the Workflow SDK's
//! `@workflow/world-local` keeps, so its CLI and web UI read them.
//!
//! [`LocalWorld`] stores every run in `world.db` in its data directory and
//! decides each write in a SQLite transaction, as world-local does, so
//! processes may share a data directory. Opening a data directory recovers
//! what an earlier process left, as world-local does after a restart: it
//! releases the steps left running and queues the tag's unfinished runs
//! again, on the queue namespace each run's start recorded. Only one
//! process should run workflows on a data directory and tag at a time.
//!
//! Its queue is in memory. It delivers as world-local's queue does: at most
//! [`Config::queue_concurrency`] at once, a run's orchestrator deliveries
//! one at a time (so it declares `maxConcurrency`), failed deliveries
//! retried and a message dropped after 256 deliveries. Each is executed in
//! this process with [`Config::executor`], or without one posted to the
//! app's flow route under [`Config::base_url`], which [`flow()`] serves; one
//! that gets no response is posted again after 5 seconds and is not counted.
//! [`World::close`](crate::worlds::World::close) stops the queue and waits for the deliveries running.
//!
//! The SDK's CLI and web UI can't open `world.db`, whose schema has its own
//! versions: they go through the World Remote RPC this World serves
//! ([`rpc::Server`](crate::rpc::Server)), which reaches the running app.
//!
//! Its client calls read the database as world-local's do, analytics
//! included unless [`Config::analytics`] turns them off. Every write the
//! World commits signals the waiters in this process:
//! `runs.waitForTerminalStatus`, a read of a stream's chunks that asks to
//! wait and the live feed of `events.subscribe` wake on it, and on another
//! process's write, which they notice from the database's data version
//! every 100 ms.
//!
//! ```ignore
//! let world = local::LocalWorld::open(local::Config {
//!     executor: Some(Arc::new(workflow::Registry::registered())),
//!     ..local::Config::default()
//! })?;
//! workflow::set_world(world.clone());
//! ```

mod analytics;
mod codec;
mod db;
mod handler;
mod queue_auth;
mod records;
mod recovery;
mod retention;
mod schema;
#[cfg(test)]
mod sdk_schema_tests;
mod signals;
mod storage;
mod store;
mod streamer;
#[cfg(test)]
mod testing;
mod world;
#[cfg(test)]
mod world_vectors_tests;

pub use self::db::Config;
#[cfg(feature = "server")]
pub use self::handler::handler;
pub use self::handler::{flow, webhook};
pub(crate) use self::queue_auth::QueueKey;
pub use self::world::LocalWorld;
pub use crate::worlds::flow_route::FlowHandler;
