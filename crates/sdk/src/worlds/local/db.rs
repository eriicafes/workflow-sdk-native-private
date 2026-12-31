//! The Workflow SDK's Local World, `@workflow/world-local`: runs stored in
//! SQLite, in world-local's tables, and in a database of its own: world-local
//! can't open it.
//!
//! [`Storage`] answers the protocol's World calls the way world-local's
//! storage does. It is a Store ([`crate::worlds::Store`]): the core's
//! sessions decide each write, and each is one SQLite transaction that
//! answers their reads from its rows, appends the events they commit and
//! updates the run, step, wait, hook, rate limit and lock rows they write.
//! SQLite's write lock serializes writers, so several processes may share a
//! data directory. It holds no
//! queue: the host delivers its messages, and after a restart re-enqueues
//! the messages [`Storage::recovery`] lists.
//!
//! [`Storage::client_call`] answers the calls tools make as world-local
//! does: listings, attribute writes, data deletion, stream reads and
//! analytics.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use workflow_sdk_rs_protocol::world::{EventsGetInput, RunsGetInput, StreamsWriteMultiInput};

use rusqlite::{Connection, TransactionBehavior};
use workflow_sdk_rs_protocol::entities::Hook;
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::rules::{RulesCall, RulesLimits};
use workflow_sdk_rs_protocol::store::{StoreAnswer, StoreConfig};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{Active, EventResult, WorldCall, WorldError, WorldResult};

use workflow_sdk_rs_core::rules::errors;

use super::records::{Store, StoreError, StoreResult};
use super::schema::{MIGRATIONS, SCHEMA_VERSION};
use super::signals::Subject;
use super::store;
use super::store::{Fail, Limits};
use crate::clock::Clock;
use crate::worlds::{Executor, StoreTransaction, WorldCapabilities, env};

/// The data directory world-local uses when none is set.
pub const DEFAULT_DATA_DIR: &str = ".workflow-data";

/// The database's file in the data directory.
pub const DATABASE_FILE_NAME: &str = "world.db";

/// The most events a run records unless `WORKFLOW_MAX_EVENTS` says
/// otherwise.
pub const DEFAULT_MAX_EVENTS: u32 = 25_000;

/// The longest a hook's token is kept past its run, unless
/// `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS` says otherwise.
pub const DEFAULT_HOOK_RETENTION_LIMIT: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// How long a write waits for another connection's lock, in milliseconds.
pub(super) const BUSY_TIMEOUT_MS: u32 = 30_000;

/// The deliveries the queue runs at once unless
/// `WORKFLOW_LOCAL_QUEUE_CONCURRENCY` says otherwise.
pub const DEFAULT_QUEUE_CONCURRENCY: usize = 1000;

/// How the Local World is set up. A field left `None` reads the variable its
/// documentation names, and otherwise has the default.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The data directory, or `WORKFLOW_LOCAL_DATA_DIR`'s, or
    /// `.workflow-data`.
    pub data_dir: Option<PathBuf>,
    /// Executes the World's deliveries in this process, such as a
    /// [`Registry`](crate::Registry). `None` posts each to the app's flow
    /// route, under [`base_url`](Self::base_url).
    pub executor: Option<Arc<dyn Executor>>,
    /// The base URL whose flow route, `/.well-known/workflow/v1/flow` under
    /// it, deliveries are posted to without an
    /// [`executor`](Self::executor), or `WORKFLOW_LOCAL_BASE_URL`'s, or
    /// `http://localhost:$PORT`, port 3000 when unset.
    pub base_url: Option<String>,
    /// The app's absolute public URL, its origin and any base path, which
    /// webhook URLs are made under. `None` is
    /// [`default_public_url`](crate::worlds::default_public_url)'s.
    pub public_url: Option<String>,
    /// The tag the World's runs carry. A tagged World sees untagged runs and
    /// its own; an untagged World sees untagged runs only.
    pub tag: Option<String>,
    /// The longest a hook's token is kept past its run, or
    /// `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS`'s, or 30 days.
    pub hook_retention_limit: Option<Duration>,
    /// Declares that the World's executor delivers each message to the
    /// deployment it is addressed to, such as a remote executor that posts
    /// to each deployment's flow route. Runs then replay only on the
    /// deployment they are pinned to.
    pub deployment_affinity: bool,
    /// Whether opening the World queues the runs of its tag that have not
    /// ended, which an earlier process's in-memory queue lost, or
    /// `WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS`'s, or `true`. Tests that start
    /// from a clean data directory may turn it off.
    pub recover_active_runs: Option<bool>,
    /// Whether the World serves the `analytics.*` calls, or
    /// `WORKFLOW_LOCAL_ANALYTICS`'s, or `true`. Off, tools list runs, steps,
    /// events and hooks from storage; run usage is still served.
    pub analytics: Option<bool>,
    /// The most deliveries the World's queue runs at once, or
    /// `WORKFLOW_LOCAL_QUEUE_CONCURRENCY`'s, or 1000.
    pub queue_concurrency: Option<usize>,
    /// The time the World decides its calls by, such as the time it records
    /// an event at or a lock's lease runs out by. Deliveries, the queue's timers and waiting reads keep
    /// to the system time, which a paused Tokio clock moves with the
    /// `testing` feature.
    pub clock: Clock,
}

/// Reads a boolean setting as world-local does: `0` or `false` is off, `1`
/// or `true` on, in any case, and anything else is on.
pub(super) fn flag(name: &str) -> bool {
    !env::var(name).is_some_and(|value| value == "0" || value.eq_ignore_ascii_case("false"))
}

/// What the storage is set up with.
pub(super) struct Settings {
    pub(super) data_dir: PathBuf,
    pub(super) tag: Option<String>,
    max_events: u32,
    hook_retention_limit: Duration,
    deployment_affinity: bool,
}

impl From<&Config> for Settings {
    fn from(config: &Config) -> Self {
        Settings {
            data_dir: config
                .data_dir
                .clone()
                .or_else(|| env::var("WORKFLOW_LOCAL_DATA_DIR").map(PathBuf::from))
                .unwrap_or_else(|| DEFAULT_DATA_DIR.into()),
            tag: config.tag.clone(),
            max_events: env::positive("WORKFLOW_MAX_EVENTS").unwrap_or(DEFAULT_MAX_EVENTS),
            hook_retention_limit: config
                .hook_retention_limit
                .or_else(|| env::days("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS"))
                .unwrap_or(DEFAULT_HOOK_RETENTION_LIMIT),
            deployment_affinity: config.deployment_affinity,
        }
    }
}

/// A database that cannot be opened, read or written.
#[derive(Debug)]
pub struct Error(pub(super) String);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "world-local: {}", self.0)
    }
}

impl std::error::Error for Error {}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Error(error.to_string())
    }
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Error(error.to_string())
    }
}

/// The Local World: one connection to a data directory's database.
pub struct Storage {
    pub(super) db: Connection,
    pub(super) config: Settings,
    pub(super) limits: Limits,
    /// What the writes made since the World last took it changed, whose
    /// waiters it wakes. Every transaction that writes adds to it before it
    /// commits.
    pub(super) changed: BTreeSet<Subject>,
}

impl Storage {
    /// Opens a data directory, creating it and its database when missing,
    /// and brings the database's schema up to date.
    pub fn open(config: &Config) -> Result<Self, Error> {
        let config = Settings::from(config);
        std::fs::create_dir_all(&config.data_dir).map_err(|error| {
            Error(format!(
                "cannot create the data directory {}: {error}",
                config.data_dir.display()
            ))
        })?;
        let db = Connection::open(config.data_dir.join(DATABASE_FILE_NAME))?;
        db.execute_batch(&format!(
            "PRAGMA busy_timeout = {BUSY_TIMEOUT_MS};
             PRAGMA auto_vacuum = INCREMENTAL;
             PRAGMA journal_size_limit = 67108864;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA secure_delete = ON;
             PRAGMA foreign_keys = ON;"
        ))?;
        migrate(&db)?;
        let limits = Limits {
            max_events: config.max_events,
            hook_retention_days: config.hook_retention_limit.as_secs_f64() / 86_400.0,
        };
        Ok(Storage {
            db,
            config,
            limits,
            changed: BTreeSet::new(),
        })
    }

    /// The capabilities world-local declares for its storage. The queue's,
    /// such as `maxConcurrency`, are its host's.
    pub fn capabilities(&self) -> WorldCapabilities {
        WorldCapabilities {
            hook_retention: Some(Active { active: true }),
            atomic_start_hook: Some(Active { active: true }),
            in_band_fence: true,
            consumed_through: true,
            rate_limits: true,
            locks: true,
            hook_resume_dedup: true,
            hook_force_claim: true,
            deployment_affinity: self.config.deployment_affinity,
            ..WorldCapabilities::default()
        }
    }

    /// Answers a World call made when the World's clock reads `now`. Queue
    /// calls and `runs.getEncryptionKey` are the host's: the Local World holds
    /// no queue and encrypts nothing.
    pub fn call(&mut self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::RunsGet(RunsGetInput {
                run_id,
                resolve_data,
            }) => {
                let mut row = self
                    .store()
                    .get_run(&run_id.0)
                    .map_err(store_error)?
                    .ok_or_else(|| errors::run_not_found(&run_id.0))?;
                if resolve_data.is_none() {
                    row.run.strip_data();
                }
                Ok(WorldResult::Run(Box::new(row.run)))
            }
            WorldCall::EventsList(input) => self.list_events(input).map(WorldResult::Events),
            WorldCall::EventsGet(EventsGetInput { run_id, event_id }) => {
                let store = self.store();
                let event = match event_id.slot() {
                    Some(seq) => store.get_event_at(&run_id.0, seq).map_err(store_error)?,
                    None => None,
                };
                let event = event.ok_or_else(|| {
                    errors::world_error(
                        404,
                        "",
                        format!("Event {event_id} in run {run_id} not found"),
                    )
                })?;
                Ok(WorldResult::Event(Box::new(event_result(event))))
            }
            WorldCall::EventsCreate(input) => self.decide(now, RulesCall::EventsCreate(input)),
            WorldCall::EventsCreateBatch(input) => {
                self.decide(now, RulesCall::EventsCreateBatch(input))
            }
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id,
                name,
                chunks,
            }) => {
                if !chunks.is_empty() {
                    self.append_stream(now, &run_id.0, &name, &chunks, false, None)
                        .map_err(store_error)?;
                }
                Ok(WorldResult::Done)
            }
            other => Err(errors::unimplemented(other.method())),
        }
    }

    /// Up to `limit` of a run's events after the slot `after`, in log order
    /// and with their data: what a live feed of the run reads next.
    pub fn events_after(&self, run_id: &str, after: u64, limit: u64) -> Result<Vec<Event>, Error> {
        let events = self
            .store()
            .events_page(run_id, None, Some(after), false, limit)?;
        Ok(events.into_iter().map(|(_, _, event)| event).collect())
    }

    /// The database's data version, which changes when another connection
    /// commits a write: how a waiter learns of another process's writes
    /// without reading what they changed.
    pub fn data_version(&self) -> Result<i64, Error> {
        Ok(self
            .db
            .query_row("PRAGMA data_version", [], |row| row.get(0))?)
    }

    /// The live hook that holds `token`, with its run's resume context.
    pub fn hook_by_token(&self, token: &str) -> Result<Option<Hook>, Error> {
        let store = self.store();
        let Some(hook) = store.hook_by_token(token)? else {
            return Ok(None);
        };
        Ok(Some(store::with_context(&store, hook)?))
    }

    /// Decides a write in a call session on the World's database, a
    /// transaction per write it commits: a write refused after recording
    /// its refusal commits the record.
    pub(super) fn decide(
        &mut self,
        now: Timestamp,
        call: RulesCall,
    ) -> Result<WorldResult, WorldError> {
        crate::worlds::store::call_now(&StorageStore(std::sync::Mutex::new(self)), now, call).0
    }

    /// How the World serves as a Store: untagged or of its tag, with its
    /// limits, and without conditions, since every write reads in an
    /// immediate transaction that no other write runs beside.
    pub fn store_config(&self) -> StoreConfig {
        StoreConfig {
            tag: self.config.tag.clone(),
            limits: RulesLimits {
                max_events: self.limits.max_events,
                hook_retention_days: self.limits.hook_retention_days,
                max_lock_waiters: None,
                max_lock_concurrency: None,
                max_run_end_records: None,
                data_retention_ms: None,
                metadata_retention_ms: None,
            },
            conditions: false,
        }
    }

    /// Runs one write's Store transaction: an immediate SQLite transaction
    /// that answers the session's reads and commits what it asks to
    /// commit. A failure answers the session with it, rolled back.
    pub fn serve(&mut self, tx: &mut (dyn StoreTransaction + Send)) {
        let result = (|| -> StoreResult<bool> {
            let sqlite = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let store = Store {
                db: &sqlite,
                tag: self.config.tag.as_deref(),
            };
            let commit = store::serve(&store, tx, &mut self.changed)?;
            if commit {
                sqlite.commit()?;
            }
            Ok(commit)
        })();
        match result {
            Ok(true) => tx.answer(StoreAnswer::Committed),
            Ok(false) => {}
            Err(error) => tx.answer(StoreAnswer::Failed {
                error: Box::new(store_error(error)),
            }),
        }
    }

    pub(super) fn store(&self) -> Store<'_> {
        Store {
            db: &self.db,
            tag: self.config.tag.as_deref(),
        }
    }
}

/// Brings the database's schema up to [`SCHEMA_VERSION`] in one transaction,
/// refusing a database a newer release migrated.
fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("BEGIN IMMEDIATE")?;
    let migrated = (|| {
        let version: i64 = db.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        let version = version.max(0) as usize;
        if version > SCHEMA_VERSION {
            return Err(Error(format!(
                "the workflow database has schema {version}, newer than this Local World's schema {SCHEMA_VERSION}"
            )));
        }
        for migration in &MIGRATIONS[version..] {
            db.execute_batch(migration)?;
        }
        db.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
        Ok(())
    })();
    match migrated {
        Ok(()) => db.execute_batch("COMMIT").map_err(Error::from),
        Err(error) => {
            let _ = db.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

fn event_result(event: Event) -> EventResult {
    EventResult {
        event: Some(event),
        events: Vec::new(),
        has_more: false,
        cursor: None,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: None,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}

pub(super) fn store_error(error: StoreError) -> WorldError {
    errors::internal(format!("world-local: {error}"))
}

pub(super) fn fail_error(fail: Fail) -> WorldError {
    match fail {
        Fail::Refuse(error) => error,
        Fail::Store(error) => store_error(error),
    }
}

/// The Local World's storage as a [`crate::worlds::Store`], for a call
/// session run while the storage is held.
struct StorageStore<'a>(std::sync::Mutex<&'a mut Storage>);

impl crate::worlds::Store for StorageStore<'_> {
    fn store_config(&self) -> StoreConfig {
        lock(&self.0).store_config()
    }

    fn serve<'b>(
        &'b self,
        tx: &'b mut (dyn StoreTransaction + Send),
    ) -> crate::worlds::BoxFuture<'b, ()> {
        lock(&self.0).serve(tx);
        Box::pin(std::future::ready(()))
    }
}

fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
#[path = "db_tests.rs"]
mod tests;
