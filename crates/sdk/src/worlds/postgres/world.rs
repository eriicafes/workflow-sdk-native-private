//! The Postgres World: its storage, its worker and its lifecycle.

use std::sync::Arc;
use std::time::Duration;

use graphile_worker::WorkerUtils;
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use workflow_sdk_rs_core::protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_core::protocol::entities::{Hook, Run};
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_core::protocol::rules::{RulesCall, RulesLimits};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::Active;
use workflow_sdk_rs_core::protocol::world::{
    EventsGetInput, Features, RunsGetEncryptionKeyInput, RunsGetInput, StreamsWriteMultiInput,
    WorldCall, WorldError, WorldResult,
};
use workflow_sdk_rs_core::rules::errors;

use super::config::Settings;
use super::encryption_keys::Keys;
use super::leases::{JobLocks, LockPolicy, RunLeases};
use super::queries::Queries;
use super::queue::{Dedup, Delivery, Jobs, Target};
use super::retention::Retention;
use super::runner::{Runner, RunnerOptions};
use super::store::Db;
use super::streamer::PageSize;
use super::{
    Config, analytics, events_feed, loopback, notify, queue, retention, schema, sql, store,
    streamer,
};
use crate::Error;
use crate::handlers::FLOW_PATH;
use crate::worlds::streamer::{WriterPosition, deduping_write_session};
use crate::worlds::urls::delivery_base_url;
use crate::worlds::{
    BoundExecutor, BoxFuture, EventFeed, EventsSubscribeInput, RunsGetManyInput,
    RunsWaitForTerminalStatusInput, Runtime, StreamChunksResponse, StreamWriteSession,
    StreamsCreateWriteSessionInput, StreamsGetChunksInput, World, WorldCapabilities, flow_route,
};

/// The World's storage: its database, and the listening connection its
/// waiting reads use.
#[derive(Clone)]
pub(crate) struct Storage {
    pub(super) db: Db,
    /// The pool of the connection that listens, unless it is one of `db`'s.
    direct: Option<PgPool>,
    notifications: notify::Notifications,
    retention: Retention,
    keys: Keys,
}

/// The World's connections, before anything listens on them.
struct Connections {
    pool: PgPool,
    /// The pool of the World's one direct connection, when it is configured,
    /// which migrates and then listens.
    direct: Option<PgPool>,
}

impl Connections {
    /// Connects to the database `config` names and migrates the World's
    /// tables.
    async fn open(config: &Settings) -> Result<Self, Error> {
        let options = |url: &str| -> Result<PgConnectOptions, Error> {
            let options: PgConnectOptions = url
                .parse()
                .map_err(|error| Error::new(format!("invalid Postgres URL: {error}")))?;
            Ok(if config.prepared_statements {
                options
            } else {
                options.statement_cache_capacity(0)
            })
        };
        let pool = match &config.pool {
            Some(pool) => pool.clone(),
            None => PgPoolOptions::new()
                .max_connections(config.max_pool_size)
                .connect_with(options(&config.connection_string)?)
                .await
                .map_err(|error| Error::new(format!("connect to Postgres: {error}")))?,
        };
        let direct = match &config.direct_connection_string {
            Some(url) => Some(
                PgPoolOptions::new()
                    .max_connections(1)
                    .connect_with(options(url)?)
                    .await
                    .map_err(|error| {
                        Error::new(format!("connect to Postgres directly: {error}"))
                    })?,
            ),
            None => None,
        };
        let connections = Connections { pool, direct };
        schema::migrate(connections.direct(), &config.schema)
            .await
            .map_err(|error| Error::new(format!("migrate the Postgres World's tables: {error}")))?;
        Ok(connections)
    }

    /// The pool to migrate and listen on.
    fn direct(&self) -> &PgPool {
        self.direct.as_ref().unwrap_or(&self.pool)
    }
}

impl Storage {
    /// Connects to the database `config` names and migrates the World's
    /// tables, without Graphile Worker's.
    #[cfg(test)]
    pub(super) async fn connect(config: &Settings) -> Result<Self, Error> {
        let keys = Keys::configure(
            config.encryption_keys.as_deref(),
            config.get_encryption_key_for_run.as_ref(),
        )?;
        Self::new(config, keys, Connections::open(config).await?)
    }

    /// The storage on `connections`, whose direct connection it listens on
    /// from now on.
    fn new(config: &Settings, keys: Keys, connections: Connections) -> Result<Self, Error> {
        let job_prefix = config.effective_job_prefix()?;
        let retention = Retention {
            data_ms: config.data_retention.map(|d| d.as_millis() as u64),
            metadata_ms: config.metadata_retention.map(|d| d.as_millis() as u64),
        };
        Ok(Storage {
            notifications: notify::Notifications::start(connections.direct()),
            direct: connections.direct,
            db: Db {
                queries: Queries::new(connections.pool.clone(), config.prepared_statements),
                pool: connections.pool,
                schema: config.schema.clone(),
                scope: config.job_prefix.clone(),
                job_prefix,
                limits: RulesLimits {
                    max_events: config.max_events,
                    hook_retention_days: config.hook_retention_limit.as_secs_f64() / 86_400.0,
                    max_lock_waiters: config.max_lock_waiters,
                    max_lock_concurrency: config.max_lock_concurrency,
                    max_run_end_records: None,
                    // The sweep deletes the data of runs that ended
                    // `dataRetention` ago and stamps their `expired_at`
                    // then, as world-postgres's does, so a run's end
                    // leaves its `expired_at` unset.
                    data_retention_ms: None,
                    metadata_retention_ms: retention.metadata_ms,
                },
                places: Default::default(),
            },
            retention,
            keys,
        })
    }

    /// Answers a World call made when the World's clock reads `now`, other
    /// than the queue's.
    pub(super) async fn call(
        &self,
        now: Timestamp,
        call: WorldCall,
    ) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::RunsGet(RunsGetInput {
                run_id,
                resolve_data,
            }) => self.db.get_run(&run_id.0).await.map(|mut run| {
                if resolve_data.is_none() {
                    run.strip_data();
                }
                WorldResult::Run(Box::new(run))
            }),
            WorldCall::EventsList(input) => {
                self.db.list_events(input).await.map(WorldResult::Events)
            }
            WorldCall::EventsGet(input) => self
                .db
                .get_event(EventsGetInput { ..input })
                .await
                .map(|result| WorldResult::Event(Box::new(result))),
            WorldCall::EventsCreate(input) => {
                self.db.answer(now, RulesCall::EventsCreate(input)).await
            }
            WorldCall::EventsCreateBatch(input) => {
                self.db
                    .answer(now, RulesCall::EventsCreateBatch(input))
                    .await
            }
            WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                run_id,
                deployment_id,
            }) => match self.keys.run_key(&run_id.0, &deployment_id).await {
                Ok(key) => Ok(WorldResult::EncryptionKey(
                    key.map(|key| Payload::from(key.to_vec())),
                )),
                Err(error) => Err(errors::internal(format!(
                    "resolve the encryption key of run \"{run_id}\": {error}"
                ))),
            },
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id,
                name,
                chunks,
            }) => {
                streamer::append(&self.db, &run_id.0, &name, &chunks, false, None)
                    .await
                    .map_err(store::Fail::into_world)?;
                Ok(WorldResult::Done)
            }
            other => Err(errors::unimplemented(other.method())),
        }
    }

    /// Answers a client call made when the World's clock reads `now`.
    pub(super) async fn client_call(
        &self,
        now: Timestamp,
        call: ClientCall,
    ) -> Result<ClientResult, WorldError> {
        if let Some(result) = analytics::call(&self.db, &call).await {
            return result;
        }
        self.db.client_call(now, &self.notifications, call).await
    }

    /// One pass of the retention sweep at `now`. The runs whose lock slots
    /// the sweep handed on are woken with `jobs`.
    pub(super) async fn sweep(&self, now: Timestamp, jobs: Option<&Jobs>) -> Result<(), String> {
        let handoffs = retention::sweep(&self.db, self.retention, now).await?;
        if let Some(jobs) = jobs {
            for handoff in handoffs {
                let Some(workflow_name) = &handoff.workflow_name else {
                    continue;
                };
                let message = WorkflowInvokePayload {
                    run_id: handoff.run_id.clone(),
                    ..WorkflowInvokePayload::default()
                };
                let input = QueueInput {
                    queue_name: workflow_queue_name(&jobs.own_prefix, workflow_name),
                    message: QueuePayload::Invoke(Box::new(message)),
                    opts: QueueOptions::default(),
                };
                if let Err(error) = jobs.queue(input, None).await {
                    tracing::warn!(run_id = %handoff.run_id, error = %error.message, "[world-postgres] failed to wake a run handed a lock slot");
                }
            }
        }
        Ok(())
    }

    /// The runs whose orchestrator message a worker is delivering now, of
    /// the World's own queue prefix, or `None` when the jobs can't be read.
    async fn locked_orchestrator_run_ids(&self, jobs: &Jobs) -> Option<Vec<String>> {
        use sqlx::Row;
        let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "SELECT payload FROM {}._private_jobs WHERE locked_at IS NOT NULL",
            schema::ident(&jobs.graphile_schema)
        )))
        .fetch_all(&self.db.pool)
        .await;
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    "[world-postgres] Could not read locked jobs; startup recovery re-enqueues every active run: {error}"
                );
                return None;
            }
        };
        let mut run_ids = std::collections::BTreeSet::new();
        for row in rows {
            let Ok(payload) = row.try_get::<serde_json::Value, _>(0) else {
                continue;
            };
            if let Some(run_id) = queue::orchestrator_run_of_job(payload, &jobs.own_prefix) {
                run_ids.insert(run_id);
            }
        }
        Some(run_ids.into_iter().collect())
    }

    /// world-postgres's startup recovery: a message for every run of the
    /// World's job prefix (or none) that has not ended, on its own queue
    /// namespace, keyed `startup-recovery:<runId>` so a later start replaces
    /// it, except for runs parked on a hook or a wait with nothing due, no
    /// wake pending and no orchestrator delivery running.
    async fn recover(&self, jobs: &Jobs, namespace: Option<&str>) -> Result<(), Error> {
        let locked = self.locked_orchestrator_run_ids(jobs).await;
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.status IN ('pending', 'running') AND (r.job_prefix = ",
            sql::run_object(false)
        ))
        .text(&self.db.job_prefix)
        .push(" OR r.job_prefix IS NULL)");
        if let Some(locked) = &locked {
            let locked: Vec<&str> = locked.iter().map(String::as_str).collect();
            sql.push(" AND (r.spec_version IS NULL OR NOT (r.status = 'running' AND NOT (r.id = ANY(")
                .text_array(&locked)
                .push(")) AND r.wake_pending = false AND r.spec_version::int4 > 1 AND (EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id) OR EXISTS (SELECT 1 FROM workflow.workflow_waits w WHERE w.run_id = r.id AND w.status = 'waiting')) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_steps s WHERE s.run_id = r.id AND s.status IN ('pending', 'running')) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_waits w WHERE w.run_id = r.id AND w.status = 'waiting' AND w.resume_at <= now())))");
        }
        sql.push(" ORDER BY r.created_at, r.id");
        let runs = self
            .db
            .objects(sql)
            .await
            .map_err(|error| {
                Error::new(format!(
                    "list the runs to recover: {}",
                    error.into_world().message
                ))
            })?
            .into_iter()
            .filter_map(|value| {
                let text = |name: &str| value[name].as_str().unwrap_or_default().to_owned();
                let (run_id, status) = (text("runId"), text("status"));
                sql::run(value)
                    .inspect_err(|error| {
                        tracing::error!(
                            run_id,
                            "[world-postgres] Skipping run {run_id} in startup recovery: its row (status {status:?}) is invalid: {error}"
                        );
                    })
                    .ok()
            });
        for run in runs {
            let recorded = match run.execution_context.get(crate::runs::QUEUE_NAMESPACE) {
                Some(workflow_sdk_rs_core::protocol::value::Value::String(namespace))
                    if !namespace.is_empty() =>
                {
                    Some(namespace.as_str())
                }
                _ => None,
            };
            let prefix = crate::client::queue_prefix_for(recorded.or(namespace));
            let message = WorkflowInvokePayload {
                run_id: run.run_id.clone(),
                run_spec_version: run.spec_version,
                ..WorkflowInvokePayload::default()
            };
            let input = QueueInput {
                queue_name: workflow_queue_name(&prefix, &run.workflow_name),
                message: QueuePayload::Invoke(Box::new(message)),
                opts: QueueOptions::default(),
            };
            let run_id = run.run_id.0;
            if let Err(error) = jobs
                .queue(input, Some(format!("startup-recovery:{run_id}")))
                .await
            {
                tracing::warn!(
                    run_id,
                    "[world-postgres] Failed to re-enqueue run {run_id}: {}",
                    error.message
                );
            }
        }
        Ok(())
    }
}

/// A World stored in Postgres. Clones share it.
#[derive(Clone)]
pub struct PostgresWorld {
    inner: Arc<Inner>,
}

struct Inner {
    config: Arc<Settings>,
    storage: Storage,
    jobs: Jobs,
    capabilities: WorldCapabilities,
    spec_version: u32,
    /// The app's queue key, which deliveries to its flow route carry.
    queue_key: String,
    /// The start of the workers that waits for the app, and what stops the
    /// wait when dropped.
    starting: tokio::sync::Mutex<Option<(oneshot::Sender<()>, JoinHandle<()>)>>,
    /// The running worker.
    worker: tokio::sync::Mutex<Option<Running>>,
    /// The live event feeds.
    feeds: events_feed::Feeds,
    /// Whether the World closed its pool.
    closed: std::sync::atomic::AtomicBool,
}

/// A started worker.
struct Running {
    runner: Runner,
    /// Adds the retention sweep's jobs.
    cron: Option<JoinHandle<()>>,
    orphans: JoinHandle<()>,
}

/// How often a process with workers recovers the run delivery leases whose
/// owner can no longer run, as world-postgres's orphan recovery does.
const ORPHAN_RECOVERY_INTERVAL: Duration = Duration::from_secs(60);

/// The retention sweep's next tick after `now`: every 5 minutes on the clock,
/// as world-postgres's crontab `*/5 * * * *`. A tick missed is not made up.
pub(super) fn next_sweep(now: time::OffsetDateTime) -> time::OffsetDateTime {
    const INTERVAL: i64 = 5 * 60;
    let past = now.unix_timestamp().rem_euclid(INTERVAL);
    now.replace_nanosecond(0).unwrap_or(now) + time::Duration::seconds(INTERVAL - past)
}

impl PostgresWorld {
    /// Opens a World on the database `config` names: migrates its tables
    /// and Graphile Worker's, then starts its workers, which queue again the
    /// runs that have not ended. The first of these that applies says where
    /// they deliver:
    ///
    /// 1. [`Config::skip_workers`]: no worker runs in this process.
    /// 2. [`Config::executor`]: they execute in this process.
    /// 3. [`Config::base_url`]: they post to the app's flow route under it,
    ///    which [`flow`](super::flow()) serves. For an app on this machine
    ///    they start once its port accepts connections, after the World has
    ///    opened.
    /// 4. Neither: no worker runs in this process.
    ///
    /// An executor whose [`Executor::check`](crate::worlds::Executor::check)
    /// fails is refused.
    pub async fn open(mut config: Config) -> Result<Self, Error> {
        let executor = config.executor.take();
        if let Some(executor) = &executor {
            executor.check()?;
        }
        let world = Self::connect(Settings::new(config)?).await?;
        let config = &world.inner.config;
        if config.skip_workers {
            tracing::info!(
                "[world-postgres] skip_workers: this process runs no workers. Its runs execute on processes with workers on the same database, job prefix {:?} and deployment {:?}.",
                config.job_prefix,
                config.reported_deployment_id()
            );
        } else if let Some(executor) = executor {
            let executor = BoundExecutor::new(executor, Runtime::new(world.clone()));
            world.start_workers(Target::Executor(executor)).await?;
        } else if let Some(base_url) = delivery_base_url(config.base_url.as_deref())? {
            let target = Target::FlowRoute {
                client: flow_route::client(),
                url: format!("{base_url}{FLOW_PATH}"),
                key: world.inner.queue_key.clone(),
            };
            match loopback::Target::of(&base_url) {
                Some(app) => world.start_workers_after(app, target).await,
                None => world.start_workers(target).await?,
            }
        } else {
            tracing::info!(
                "[world-postgres] The World has no executor and no base_url: this process runs no workers. Its runs execute on processes with workers on the same database, job prefix {:?} and deployment {:?}.",
                config.job_prefix,
                config.reported_deployment_id()
            );
        }
        Ok(world)
    }

    /// Connects and migrates, without starting.
    pub(super) async fn connect(config: Settings) -> Result<Self, Error> {
        let flows_task = config.flows_task()?;
        // Before anything connects, so a bad key list fails fast.
        let keys = Keys::configure(
            config.encryption_keys.as_deref(),
            config.get_encryption_key_for_run.as_ref(),
        )?;
        let connections = Connections::open(&config).await?;
        WorkerUtils::new(
            connections.direct().clone(),
            config.graphile_schema.as_str(),
        )
        .migrate()
        .await
        .map_err(|error| Error::new(format!("migrate Graphile Worker's tables: {error}")))?;
        let storage = Storage::new(&config, keys, connections)?;
        let queue_key = queue_key(&storage.db.queries, &config.schema)
            .await
            .map_err(|error| Error::new(format!("load the queue key: {error}")))?;
        let config = Arc::new(config);
        let jobs = Jobs {
            queries: storage.db.queries.clone(),
            graphile_schema: config.graphile_schema.clone(),
            config: config.clone(),
            flows_task,
            own_prefix: crate::client::queue_prefix_for(config.namespace.as_deref()),
        };
        Ok(PostgresWorld {
            inner: Arc::new(Inner {
                capabilities: WorldCapabilities {
                    hook_retention: Some(Active { active: true }),
                    atomic_start_hook: Some(Active { active: true }),
                    in_band_fence: true,
                    consumed_through: true,
                    batch_outcome_barrier: true,
                    rate_limits: true,
                    locks: true,
                    hook_resume_dedup: true,
                    hook_force_claim: true,
                    max_concurrency: true,
                    deployment_affinity: config.deployment_affinity
                        || config.deployment_id.is_some(),
                    ..WorldCapabilities::default()
                },
                spec_version: config.spec_version,
                feeds: events_feed::Feeds::new(config.queue_concurrency),
                config,
                storage,
                jobs,
                queue_key,
                starting: Default::default(),
                worker: Default::default(),
                closed: Default::default(),
            }),
        })
    }

    /// Starts the workers in the background, once `app` accepts connections
    /// and unless the World is stopped first.
    async fn start_workers_after(&self, app: loopback::Target, target: Target) {
        let (stop, stopped) = oneshot::channel();
        let world = self.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                _ = stopped => return,
                () = app.wait() => {}
            }
            if let Err(error) = world.start_workers(target).await {
                tracing::error!(%error, "[world-postgres] failed to start workers");
            }
        });
        *self.inner.starting.lock().await = Some((stop, task));
    }

    /// Starts the workers, which deliver to `target`, then queues again the
    /// runs that have not ended, as world-postgres's `start` does.
    async fn start_workers(&self, target: Target) -> Result<(), Error> {
        let config = &self.inner.config;
        let mut worker = self.inner.worker.lock().await;
        let queries = &self.inner.storage.db.queries;
        let retained = config.data_retention.is_some() || config.metadata_retention.is_some();
        let sweep_task = config.retention_sweep_task();
        let leases = RunLeases::new(queries.clone(), &config.graphile_schema, &config.schema);
        let delivery = Delivery {
            target,
            jobs: self.inner.jobs.clone(),
            sweep: retained.then(|| self.inner.storage.clone()),
            sweep_task: sweep_task.clone(),
            leases: leases.clone(),
            dedup: Arc::new(Dedup::default()),
        };
        let mut tasks = vec![self.inner.jobs.flows_task.clone()];
        if retained {
            tasks.push(sweep_task.clone());
        }
        let policy = LockPolicy::of(config.job_lock_stale_seconds);
        let runner = Runner::start(
            RunnerOptions {
                queries: queries.clone(),
                graphile_schema: config.graphile_schema.clone(),
                tasks,
                concurrency: config.queue_concurrency.max(1),
                poll_interval: config.poll_interval,
                shutdown_grace: config.shutdown_grace,
                lock_policy: policy,
                locks: JobLocks::new(queries.clone(), &config.graphile_schema),
                notifications: self.inner.storage.notifications.clone(),
            },
            Arc::new(move |claimed| {
                let delivery = delivery.clone();
                Box::pin(async move { delivery.run(claimed).await })
            }),
        )
        .await
        .map_err(|error| Error::new(format!("start the Graphile worker: {error}")))?;
        let cron = retained.then(|| {
            let jobs = self.inner.jobs.clone();
            tokio::spawn(async move {
                loop {
                    let now = time::OffsetDateTime::now_utc();
                    let tick = next_sweep(now);
                    tokio::time::sleep((tick - now).unsigned_abs()).await;
                    if let Err(error) = jobs.add_cron(&sweep_task, tick).await {
                        tracing::warn!(%error, "[world-postgres] failed to schedule the retention sweep");
                    }
                }
            })
        });
        let orphans = tokio::spawn(async move {
            loop {
                let jitter = Duration::from_millis(u64::from(rand_byte()) * 40);
                tokio::time::sleep(ORPHAN_RECOVERY_INTERVAL + jitter).await;
                match leases.recover_orphans().await {
                    Ok((0, _)) => {}
                    Ok((leases, jobs)) => tracing::info!(
                        "[world-postgres] Recovered {leases} orphaned run lease(s), re-adding {jobs} job(s)"
                    ),
                    Err(error) => {
                        tracing::debug!(%error, "[world-postgres] failed to recover orphaned run leases")
                    }
                }
            }
        });
        *worker = Some(Running {
            runner,
            cron,
            orphans,
        });
        drop(worker);
        self.inner
            .storage
            .recover(&self.inner.jobs, config.namespace.as_deref())
            .await
    }

    /// The pool the World's tables are read and written through.
    pub fn pool(&self) -> &PgPool {
        &self.inner.storage.db.pool
    }

    /// The Graphile worker IDs of the worker's slots, while it runs.
    pub async fn worker_ids(&self) -> Vec<String> {
        match &*self.inner.worker.lock().await {
            Some(running) => running.runner.worker_ids().to_vec(),
            None => Vec::new(),
        }
    }

    /// The app's queue key.
    pub(super) fn queue_key(&self) -> &str {
        &self.inner.queue_key
    }

    /// The prefix of the World's workflow queues.
    pub(super) fn queue_prefix(&self) -> &str {
        &self.inner.jobs.own_prefix
    }

    /// Stops the worker, waiting up to [`Config::shutdown_grace`] for the
    /// deliveries it is running and failing the rest for a retry.
    pub async fn stop(&self) {
        if let Some((stop, task)) = self.inner.starting.lock().await.take() {
            drop(stop);
            let _ = task.await;
        }
        let running = self.inner.worker.lock().await.take();
        if let Some(running) = running {
            running.orphans.abort();
            if let Some(cron) = running.cron {
                cron.abort();
            }
            running.runner.stop().await;
        }
    }

    /// Stops the worker as [`stop`](Self::stop) does, then closes the pools
    /// the World opened, as world-postgres's `close` does; a pool passed in
    /// [`Config::pool`] is left open. The World is not used after.
    pub async fn close(&self) {
        self.stop().await;
        let closed = &self.inner.closed;
        if closed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        if let Some(direct) = &self.inner.storage.direct {
            direct.close().await;
        }
        if self.inner.config.pool.is_none() {
            self.inner.storage.db.pool.close().await;
        }
    }

    /// Runs one pass of the retention sweep now, as its cron job does.
    pub async fn sweep(&self) -> Result<(), Error> {
        self.inner
            .storage
            .sweep(self.inner.config.clock.timestamp(), Some(&self.inner.jobs))
            .await
            .map_err(Error::new)
    }

    /// The queue's jobs.
    #[cfg(test)]
    pub(super) fn jobs(&self) -> &Jobs {
        &self.inner.jobs
    }

    /// The queries of the World's pool.
    #[cfg(test)]
    pub(super) fn queries(&self) -> Queries {
        self.inner.storage.db.queries.clone()
    }

    /// The settings the World was opened with.
    #[cfg(test)]
    pub(super) fn config(&self) -> &Settings {
        &self.inner.config
    }
}

/// The queue key the database keeps, made by the first World opened on it.
async fn queue_key(queries: &Queries, schema: &str) -> Result<String, sqlx::Error> {
    use sqlx::Row;
    queries
        .fetch_all(
            sqlx::query(sqlx::AssertSqlSafe(schema::qualify(
                "INSERT INTO workflow.workflow_settings (name, value) VALUES ('queue_auth_key', $1) ON CONFLICT (name) DO NOTHING",
                schema,
            )))
            .bind(flow_route::new_key()),
        )
        .await?;
    queries
        .fetch_one(sqlx::query(sqlx::AssertSqlSafe(schema::qualify(
            "SELECT value FROM workflow.workflow_settings WHERE name = 'queue_auth_key'",
            schema,
        ))))
        .await?
        .try_get(0)
}

fn rand_byte() -> u8 {
    let mut byte = [0u8; 1];
    let _ = getrandom::fill(&mut byte);
    byte[0]
}

impl World for PostgresWorld {
    fn capabilities(&self) -> WorldCapabilities {
        self.inner.capabilities.clone()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version
    }

    fn public_url(&self) -> String {
        self.inner.config.public_url.clone()
    }

    fn close(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            PostgresWorld::close(self).await;
            Ok(())
        })
    }

    fn store(&self) -> Option<&dyn crate::worlds::Store> {
        Some(&self.inner.storage.db)
    }

    crate::worlds::namespace_accessors!();
}

impl crate::worlds::Queue for PostgresWorld {
    fn get_deployment_id(&self) -> String {
        self.inner.config.reported_deployment_id().to_owned()
    }

    crate::worlds::queue_calls!();
}

impl PostgresWorld {
    /// The World's features apart from its batch reads and event feed.
    fn base_features(&self) -> Features {
        Features {
            set_attributes: true,
            delete_data: true,
            analytics: true,
            create_batch: true,
            ..Features::default()
        }
    }

    pub(crate) fn dispatch(
        &self,
        call: WorldCall,
    ) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        Box::pin(async move {
            match call {
                WorldCall::Queue(message) => self
                    .inner
                    .jobs
                    .queue(*message, None)
                    .await
                    .map(WorldResult::Queued),
                WorldCall::QueueBatch(batch) => {
                    let mut results = Vec::with_capacity(batch.items.len());
                    for item in batch.items {
                        let input = QueueInput {
                            queue_name: batch.queue_name.clone(),
                            message: item.message,
                            opts: item.opts,
                        };
                        results.push(self.inner.jobs.queue(input, None).await);
                    }
                    Ok(WorldResult::QueuedBatch(results))
                }
                call => {
                    let now = self.inner.config.clock.timestamp();
                    self.inner.storage.call(now, call).await
                }
            }
        })
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        Box::pin(
            self.inner
                .storage
                .client_call(self.inner.config.clock.timestamp(), call),
        )
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::worlds::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(async move {
            let token = input.token;
            match self.inner.storage.db.hook_by_token(&token).await {
                Ok(Some(hook)) => Ok(hook),
                Ok(None) => Err(crate::worlds::errors::hook_token_not_found(&token)),
                Err(error) => Err(error.into_world()),
            }
        })
    }

    /// `streams.createWriteSession`: a writer whose writes sent again store
    /// nothing twice.
    fn write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> Option<Box<dyn StreamWriteSession>> {
        let (world, stream) = (self.clone(), input.clone());
        let write = move |chunk_seq, chunks: Vec<Payload>| -> BoxFuture<'static, _> {
            let (world, stream) = (world.clone(), stream.clone());
            Box::pin(async move {
                let writer = WriterPosition {
                    writer_id: &stream.writer_id,
                    chunk_seq,
                };
                streamer::append(
                    &world.inner.storage.db,
                    &stream.run_id.0,
                    &stream.name,
                    &chunks,
                    false,
                    Some(writer),
                )
                .await
                .map_err(store::Fail::into_world)
            })
        };
        Some(deduping_write_session(
            Arc::new(self.clone()),
            input,
            Box::new(write),
        ))
    }

    /// A page of a stream's chunks that goes on from the reader's last one,
    /// of up to [`PageSize::FOLLOWING`].
    fn read_following_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>> {
        Box::pin(async move {
            let storage = &self.inner.storage;
            let size = PageSize::FOLLOWING;
            streamer::read_waiting(&storage.db, &storage.notifications, &input, size)
                .await
                .map_err(store::Fail::into_world)
        })
    }

    /// `runs.getMany`: the runs in one query, in the order asked, `None`
    /// for each that doesn't exist.
    fn get_many_runs(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        Box::pin(self.inner.storage.db.get_many_runs(input))
    }

    /// `runs.waitForTerminalStatus`, woken by the `NOTIFY` of the run's end.
    fn wait_for_run(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(events_feed::wait_for_terminal_status(
            &self.inner.storage.db,
            &self.inner.storage.notifications,
            input,
        ))
    }

    /// `events.subscribe`: a live feed of the run's events.
    fn subscribe_events(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        let feed = self.inner.feeds.subscribe(
            &self.inner.storage.db,
            &self.inner.storage.notifications,
            input,
        );
        Box::pin(std::future::ready(Ok(feed)))
    }
}

crate::worlds::serve_namespaces!(
    PostgresWorld,
    write_session = write_session,
    get_many = get_many_runs,
    wait_for_terminal_status = wait_for_run,
    subscribe = subscribe_events,
    following_chunks = read_following_chunks
);
