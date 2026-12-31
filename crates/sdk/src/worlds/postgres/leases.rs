//! Run delivery leases and job lock renewal, as world-postgres's
//! `run-lease.ts` and `job-lease.ts` keep them.
//!
//! A run delivery lease serializes a spec 9 run's orchestrator deliveries
//! across every worker and process sharing the database: a run has a row
//! in `workflow_run_delivery_leases` only while a delivery drives it, and
//! the row names the Graphile job that owns it. The lease is live while
//! that job exists and can still run (locked, or with attempts left), so a
//! crashed holder's redelivery, the same job, takes it back. A delivery
//! that finds the lease live leaves its message on the row and completes:
//! as the row's one wake when a later delivery covers it (its producer
//! committed what it is for before sending it), which the owner re-runs
//! for in place; otherwise on the row's deferred list, which the owner
//! re-adds as jobs when it releases the lease. A full list keeps the
//! message a job of its own, retried later.
//!
//! Job lock renewal keeps a running delivery's Graphile lock fresh, and a
//! sweep releases the locks other processes stopped renewing, so a crashed
//! process's jobs are delivered again well before Graphile Worker's own
//! four-hour reset. Completion is fenced on the lock: a delivery whose job
//! was released and taken again doesn't delete its successor's job.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sqlx::Row;

use super::queries::Queries;
use super::schema::ident;

/// The most attempts at claiming a lease that keeps changing hands, after
/// which the delivery runs unserialized, the in-band fence keeping an
/// overlap safe.
const MAX_CLAIM_TRIES: usize = 5;

/// The most deferred messages one lease keeps.
pub(super) const MAX_DEFERRED: i32 = 100;

/// The most leases one pass of orphan recovery recovers.
const RECOVER_ORPHANS_LIMIT: i64 = 1000;

/// A job left on a lease for its owner to re-add, in world-postgres's
/// `LeftJob` shape.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LeftJob {
    /// The Graphile task.
    pub(super) task: String,
    /// The job's payload: a `MessageData`.
    pub(super) payload: Json,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) job_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) max_attempts: Option<i16>,
}

/// Whether a later delivery of the run covers a message left on its lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LeftKind {
    /// A later delivery covers it: the owner re-runs for it.
    Wake,
    /// It carries data of its own: the owner re-adds it.
    Deferred,
}

impl LeftKind {
    fn as_str(self) -> &'static str {
        match self {
            LeftKind::Wake => "wake",
            LeftKind::Deferred => "deferred",
        }
    }
}

/// What claiming a run's lease found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Claim {
    /// The job owns the lease.
    Owner,
    /// Another job owns it; the message was left for that owner.
    Left,
    /// Another job owns it, and its deferred list is full: the message was
    /// not left, and stays a job of its own.
    Busy,
    /// The lease changed hands on every try: the delivery runs
    /// unserialized.
    Unserialized,
}

/// A handoff's continuation: the job added and handed the lease.
pub(super) struct Continuation {
    pub(super) task: String,
    pub(super) payload: Json,
    pub(super) job_key: Option<String>,
    pub(super) job_key_mode: &'static str,
    pub(super) max_attempts: i16,
    pub(super) priority: Option<i16>,
    pub(super) run_at: Option<time::OffsetDateTime>,
}

/// The run delivery leases of one database.
#[derive(Clone)]
pub(super) struct RunLeases {
    queries: Queries,
    /// Graphile Worker's schema, quoted.
    graphile: String,
    /// The leases table, qualified.
    table: String,
}

/// The condition that a lease's owner can still run, for the lease row
/// `leases`.
fn live_owner(graphile: &str, leases: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM {graphile}._private_jobs AS owner_job WHERE owner_job.id = {leases}.owner_job_id AND (owner_job.locked_at IS NOT NULL OR owner_job.attempts < owner_job.max_attempts))"
    )
}

/// The condition that a lease's owner job is locked by the worker in
/// `param`, when it names one.
fn held_by_worker(graphile: &str, leases: &str, param: &str) -> String {
    format!(
        "({param}::text IS NULL OR EXISTS (SELECT 1 FROM {graphile}._private_jobs AS owner_job WHERE owner_job.id = {leases}.owner_job_id AND owner_job.locked_by = {param}::text))"
    )
}

const LEASES: &str = "workflow.workflow_run_delivery_leases";

impl RunLeases {
    pub(super) fn new(queries: Queries, graphile_schema: &str, schema: &str) -> Self {
        RunLeases {
            queries,
            graphile: ident(graphile_schema),
            table: super::schema::qualify(LEASES, schema),
        }
    }

    /// Takes the run's lease for `job_id`, or leaves `left` for its live
    /// owner. `resume` says whether the message carries a hook resume's
    /// timing, which replaces a wake without.
    pub(super) async fn claim(
        &self,
        run_id: &str,
        job_id: i64,
        left: &LeftJob,
        kind: LeftKind,
        resume: bool,
    ) -> Result<Claim, sqlx::Error> {
        let g = &self.graphile;
        let t = &self.table;
        let claim = format!(
            "INSERT INTO {t} AS leases (run_id, owner_job_id) VALUES ($1, $2::bigint) ON CONFLICT (run_id) DO UPDATE SET owner_job_id = excluded.owner_job_id, claimed_at = now() WHERE leases.owner_job_id = excluded.owner_job_id OR NOT {} RETURNING 1",
            live_owner(g, "leases")
        );
        let replaces = "(leases.wake IS NULL OR ($6::boolean AND NOT coalesce((leases.wake->>'executor')::boolean, false)) OR ($6::boolean = coalesce((leases.wake->>'executor')::boolean, false) AND NOT leases.wake_resume AND $5::boolean))";
        let leave = format!(
            "UPDATE {t} AS leases SET wake = CASE WHEN $3::text = 'wake' AND {replaces} THEN $4::jsonb ELSE leases.wake END, wake_resume = CASE WHEN $3::text = 'wake' AND {replaces} THEN $5::boolean ELSE leases.wake_resume END, deferred = CASE WHEN $3::text = 'deferred' THEN leases.deferred || jsonb_build_array($4::jsonb) ELSE leases.deferred END WHERE leases.run_id = $1 AND leases.owner_job_id <> $2::bigint AND ($3::text <> 'deferred' OR jsonb_array_length(leases.deferred) < $7::int) AND {} RETURNING 1",
            live_owner(g, "leases")
        );
        let full = format!(
            "SELECT 1 FROM {t} AS leases WHERE leases.run_id = $1 AND leases.owner_job_id <> $2::bigint AND jsonb_array_length(leases.deferred) >= $3::int AND {}",
            live_owner(g, "leases")
        );
        let left = serde_json::to_value(left).unwrap_or_default();
        for _ in 0..MAX_CLAIM_TRIES {
            let claimed = self
                .queries
                .fetch_optional(
                    sqlx::query(sqlx::AssertSqlSafe(claim.clone()))
                        .bind(run_id)
                        .bind(job_id),
                )
                .await?;
            if claimed.is_some() {
                return Ok(Claim::Owner);
            }
            let leaving = self
                .queries
                .fetch_optional(
                    sqlx::query(sqlx::AssertSqlSafe(leave.clone()))
                        .bind(run_id)
                        .bind(job_id)
                        .bind(kind.as_str())
                        .bind(&left)
                        .bind(resume)
                        .bind(false)
                        .bind(MAX_DEFERRED),
                )
                .await?;
            if leaving.is_some() {
                return Ok(Claim::Left);
            }
            if kind == LeftKind::Deferred {
                let is_full = self
                    .queries
                    .fetch_optional(
                        sqlx::query(sqlx::AssertSqlSafe(full.clone()))
                            .bind(run_id)
                            .bind(job_id)
                            .bind(MAX_DEFERRED),
                    )
                    .await?;
                if is_full.is_some() {
                    return Ok(Claim::Busy);
                }
            }
        }
        Ok(Claim::Unserialized)
    }

    /// The wake left on the lease `job_id` owns, cleared from the row, or
    /// `None` when there is none, or the job no longer owns the lease or is
    /// no longer locked by `worker_id`.
    pub(super) async fn take_wake(
        &self,
        run_id: &str,
        job_id: i64,
        worker_id: &str,
    ) -> Result<Option<LeftJob>, sqlx::Error> {
        let t = &self.table;
        let sql = format!(
            "WITH old AS (SELECT leases.run_id, leases.wake FROM {t} AS leases WHERE leases.run_id = $1 AND leases.owner_job_id = $2::bigint AND leases.wake IS NOT NULL AND NOT coalesce((leases.wake->>'executor')::boolean, false) AND {} FOR UPDATE OF leases) UPDATE {t} AS leases SET wake = NULL, wake_resume = false FROM old WHERE leases.run_id = old.run_id RETURNING old.wake",
            held_by_worker(&self.graphile, "leases", "$3")
        );
        let row = self
            .queries
            .fetch_optional(
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(run_id)
                    .bind(job_id)
                    .bind(worker_id),
            )
            .await?;
        Ok(row
            .and_then(|row| row.try_get::<Json, _>(0).ok())
            .and_then(|wake| serde_json::from_value(wake).ok()))
    }

    /// Adds a handoff's continuation and hands it the lease `job_id` owns,
    /// in one transaction, so no worker takes the continuation before it
    /// owns the lease. Returns whether the lease was handed over; the
    /// continuation is added either way.
    pub(super) async fn handoff(
        &self,
        run_id: &str,
        job_id: i64,
        worker_id: &str,
        continuation: &Continuation,
    ) -> Result<bool, sqlx::Error> {
        let t = &self.table;
        let mut tx = self.queries.begin().await?;
        let added: i64 = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT ({}.add_job(identifier => $1, payload => $2::json, run_at => $3::timestamptz, max_attempts => $4::int, job_key => $5, priority => $6::int, job_key_mode => $7)).id",
            self.graphile
        )))
        .bind(&continuation.task)
        .bind(&continuation.payload)
        .bind(continuation.run_at)
        .bind(i32::from(continuation.max_attempts))
        .bind(continuation.job_key.as_deref())
        .bind(continuation.priority.map(i32::from))
        .bind(continuation.job_key_mode)
        .fetch_one(&mut *tx)
        .await?
        .try_get(0)?;
        let moved = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {t} AS leases SET owner_job_id = $3::bigint, claimed_at = now() WHERE leases.run_id = $1 AND leases.owner_job_id = $2::bigint AND {} RETURNING 1",
            held_by_worker(&self.graphile, "leases", "$4")
        )))
        .bind(run_id)
        .bind(job_id)
        .bind(added)
        .bind(worker_id)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(moved.is_some())
    }

    /// Releases the lease `job_id` owns while `worker_id` holds the job,
    /// re-adding as jobs what was left on it, in one transaction.
    pub(super) async fn release(
        &self,
        run_id: &str,
        job_id: i64,
        worker_id: &str,
    ) -> Result<(), sqlx::Error> {
        let t = &self.table;
        let held = held_by_worker(&self.graphile, "leases", "$3");
        let empty = self.queries.fetch_optional(sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {t} AS leases WHERE leases.run_id = $1 AND leases.owner_job_id = $2::bigint AND leases.wake IS NULL AND leases.deferred = '[]'::jsonb AND {held} RETURNING 1"
        )))
        .bind(run_id)
        .bind(job_id)
        .bind(worker_id))
        .await?;
        if empty.is_some() {
            return Ok(());
        }
        let mut tx = self.queries.begin().await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {t} AS leases WHERE leases.run_id = $1 AND leases.owner_job_id = $2::bigint AND {held} RETURNING wake, deferred"
        )))
        .bind(run_id)
        .bind(job_id)
        .bind(worker_id)
        .fetch_optional(&mut *tx)
        .await?;
        let mut left = Vec::new();
        if let Some(row) = row {
            if let Ok(Json::Array(deferred)) = row.try_get::<Json, _>(1) {
                left.extend(deferred);
            }
            if let Ok(Some(wake)) = row.try_get::<Option<Json>, _>(0) {
                left.push(wake);
            }
        }
        for job in left {
            let Ok(job) = serde_json::from_value::<LeftJob>(job) else {
                continue;
            };
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {}.add_job(identifier => $1, payload => $2::json, job_key => $3, job_key_mode => 'preserve_run_at', max_attempts => $4)",
                self.graphile
            )))
            .bind(&job.task)
            .bind(&job.payload)
            .bind(job.job_key.as_deref())
            .bind(job.max_attempts.map(i32::from))
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await
    }

    /// Recovers the leases whose owner can no longer run, of every
    /// deployment sharing the database: deletes each and re-adds what was
    /// left on it as jobs, in one transaction. Returns how many leases and
    /// jobs.
    pub(super) async fn recover_orphans(&self) -> Result<(i32, i32), sqlx::Error> {
        let t = &self.table;
        let g = &self.graphile;
        let mut tx = self.queries.begin().await?;
        let locked: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT run_id FROM {t} AS leases WHERE NOT {} LIMIT $1 FOR UPDATE",
            live_owner(g, "leases")
        )))
        .bind(RECOVER_ORPHANS_LIMIT)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .filter_map(|row| row.try_get(0).ok())
        .collect();
        if locked.is_empty() {
            tx.commit().await?;
            return Ok((0, 0));
        }
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH removed AS (DELETE FROM {t} AS leases WHERE leases.run_id = ANY($1::varchar[]) AND NOT {} RETURNING leases.wake, leases.deferred), left_jobs AS (SELECT job FROM removed, jsonb_array_elements(removed.deferred || CASE WHEN removed.wake IS NULL THEN '[]'::jsonb ELSE jsonb_build_array(removed.wake) END) AS job), added AS (SELECT {g}.add_job(identifier => left_jobs.job->>'task', payload => (left_jobs.job->'payload')::json, job_key => left_jobs.job->>'jobKey', job_key_mode => 'preserve_run_at', max_attempts => (left_jobs.job->>'maxAttempts')::int) FROM left_jobs) SELECT (SELECT count(*)::int FROM removed), (SELECT count(*)::int FROM added)",
            live_owner(g, "leases")
        )))
        .bind(&locked)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((row.try_get(0)?, row.try_get(1)?))
    }
}

/// How a World's workers renew their jobs' locks and release stale ones.
/// world-postgres leaves a crashed step's job to Graphile Worker's four-hour
/// reset unless `jobLockStaleSeconds` is set, for the sake of workers that
/// predate the renewal. Every worker of this World renews, so every stale
/// lock is released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LockPolicy {
    /// Locks are neither renewed nor released early.
    Off,
    /// Locks are renewed, and a sweep releases those unrenewed for this long.
    Release(Duration),
}

impl LockPolicy {
    /// The policy of `jobLockStaleSeconds`.
    pub(super) fn of(stale_seconds: Option<u64>) -> Self {
        match stale_seconds.unwrap_or(super::config::DEFAULT_JOB_LOCK_STALE_SECONDS) {
            0 => LockPolicy::Off,
            seconds => LockPolicy::Release(Duration::from_secs(seconds)),
        }
    }

    /// The stale window, unless locks are left alone.
    pub(super) fn stale(self) -> Option<Duration> {
        match self {
            LockPolicy::Off => None,
            LockPolicy::Release(stale) => Some(stale),
        }
    }

    /// How often a delivery renews its lock.
    pub(super) fn renew_interval(self) -> Option<Duration> {
        self.stale().map(|stale| {
            (stale / 4)
                .max(Duration::from_millis(250))
                .min(Duration::from_secs(10))
        })
    }

    /// How often the sweep runs.
    pub(super) fn sweep_interval(self) -> Option<Duration> {
        self.stale()
            .map(|stale| (stale / 2).max(Duration::from_millis(500)))
    }
}

/// Job lock renewal, fenced completion and the stale-lock sweep, over
/// Graphile Worker's tables.
#[derive(Clone)]
pub(super) struct JobLocks {
    queries: Queries,
    graphile: String,
}

impl JobLocks {
    pub(super) fn new(queries: Queries, graphile_schema: &str) -> Self {
        JobLocks {
            queries,
            graphile: ident(graphile_schema),
        }
    }

    /// Refreshes the lock of a job `worker_id` still holds, and of its
    /// named queue. `false` once it no longer holds it.
    pub(super) async fn renew(&self, job_id: i64, worker_id: &str) -> Result<bool, sqlx::Error> {
        let g = &self.graphile;
        let row = self.queries.fetch_one(sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH renewed AS (UPDATE {g}._private_jobs AS jobs SET locked_at = now() WHERE jobs.id = $1 AND jobs.locked_by = $2 RETURNING jobs.id, jobs.job_queue_id, jobs.locked_by), renewed_queues AS (UPDATE {g}._private_job_queues AS job_queues SET locked_at = now() FROM renewed WHERE job_queues.id = renewed.job_queue_id AND job_queues.locked_by = renewed.locked_by) SELECT count(*) FROM renewed"
        )))
        .bind(job_id)
        .bind(worker_id))
        .await?;
        Ok(row.try_get::<i64, _>(0)? > 0)
    }

    /// Completes a job: deletes it only while `worker_id` still holds its
    /// lock, and unlocks its named queue. `false` when the lock was lost,
    /// and the job was released for redelivery.
    pub(super) async fn acknowledge(
        &self,
        job_id: i64,
        worker_id: &str,
    ) -> Result<bool, sqlx::Error> {
        let g = &self.graphile;
        let acknowledge = format!(
            "WITH acknowledged AS (DELETE FROM {g}._private_jobs AS jobs WHERE jobs.id = $1 AND jobs.locked_by = $2 RETURNING jobs.id, jobs.job_queue_id), unlocked_queues AS (UPDATE {g}._private_job_queues AS job_queues SET locked_at = NULL, locked_by = NULL FROM acknowledged WHERE job_queues.id = acknowledged.job_queue_id AND job_queues.locked_by = $2) SELECT count(*) FROM acknowledged"
        );
        let mut delays = [100u64, 500, 2000].into_iter();
        let mut retried = false;
        loop {
            let result = self
                .queries
                .fetch_one(
                    sqlx::query(sqlx::AssertSqlSafe(acknowledge.clone()))
                        .bind(job_id)
                        .bind(worker_id),
                )
                .await;
            match result {
                Ok(row) if row.try_get::<i64, _>(0)? > 0 => return Ok(true),
                Ok(_) if retried => {
                    // An earlier attempt may have committed: the job is gone
                    // unless another worker holds it now.
                    let holder = self
                        .queries
                        .fetch_optional(
                            sqlx::query(sqlx::AssertSqlSafe(format!(
                                "SELECT locked_by FROM {g}._private_jobs WHERE id = $1"
                            )))
                            .bind(job_id),
                        )
                        .await?;
                    return Ok(holder.is_none());
                }
                Ok(_) => return Ok(false),
                Err(error) => match delays.next() {
                    Some(delay) => {
                        retried = true;
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    None => return Err(error),
                },
            }
        }
    }

    /// Releases every job and named queue `worker_ids` hold.
    pub(super) async fn unlock(&self, worker_ids: &[String]) -> Result<(), sqlx::Error> {
        let sql = format!("SELECT {}.force_unlock_workers($1::text[])", self.graphile);
        self.queries
            .fetch_all(sqlx::query(sqlx::AssertSqlSafe(sql)).bind(worker_ids))
            .await?;
        Ok(())
    }

    /// Releases the locks of `tasks`' jobs unrenewed for longer than the
    /// policy's stale window. Returns how many.
    pub(super) async fn sweep(
        &self,
        policy: LockPolicy,
        tasks: &[String],
    ) -> Result<u64, sqlx::Error> {
        let Some(stale) = policy.stale() else {
            return Ok(0);
        };
        let g = &self.graphile;
        let rows = self.queries.fetch_all(sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH stale AS (SELECT jobs.id, jobs.job_queue_id, jobs.locked_by FROM {g}._private_jobs AS jobs JOIN {g}._private_tasks AS tasks ON tasks.id = jobs.task_id WHERE jobs.locked_at < now() - make_interval(secs => $1::double precision) AND tasks.identifier = ANY($2::text[]) FOR UPDATE OF jobs SKIP LOCKED), released AS (UPDATE {g}._private_jobs AS jobs SET locked_at = NULL, locked_by = NULL, run_at = greatest(jobs.run_at, now()) FROM stale WHERE jobs.id = stale.id RETURNING jobs.id), released_queues AS (UPDATE {g}._private_job_queues AS job_queues SET locked_at = NULL, locked_by = NULL FROM stale WHERE job_queues.id = stale.job_queue_id AND job_queues.locked_by = stale.locked_by) SELECT id FROM released"
        )))
        .bind(stale.as_secs_f64())
        .bind(tasks))
        .await?;
        Ok(rows.len() as u64)
    }
}

#[cfg(test)]
#[path = "leases_tests.rs"]
mod tests;
