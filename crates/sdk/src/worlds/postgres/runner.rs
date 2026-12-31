//! The World's worker: takes the jobs of its Graphile tasks, whose names
//! its job prefix and deployment make, and runs them.
//!
//! Graphile Worker for Rust names a worker's tasks at compile time, so the
//! World runs its jobs with the crate's queries instead: each slot claims
//! the next due job of the World's tasks with `get_job` (Graphile Worker's
//! own claim, which takes the job's lock and counts its attempt), runs it,
//! and completes or fails it as Graphile Worker does. An idle slot waits
//! for Graphile Worker's `jobs:insert` notification or the poll interval.
//! Each slot is a Graphile worker of its own, with an ID of its own, so a
//! job's lock names the slot that runs it.
//!
//! A slot whose connection is lost while it claims, completes or fails a job
//! may leave that job locked without running it. The World unlocks what such
//! slots hold before any slot claims again, as world-postgres does.
//!
//! With a lock policy, a running job's lock is renewed, its completion is
//! fenced on the lock, and a sweep releases stale locks of the World's
//! tasks (see [`LockPolicy`]).

use std::collections::{BTreeSet, HashMap};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use graphile_worker::{DbError, Job};
use graphile_worker_queries::errors::GraphileWorkerError;
use graphile_worker_queries::task_identifiers::{TaskDetails, get_tasks_details};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinSet;

use super::leases::{JobLocks, LockPolicy};
use super::notify::{Note, Notifications};
use super::queries::Queries;
use crate::worlds::BoxFuture;

/// A job a slot claimed.
#[derive(Clone)]
pub(super) struct Claimed {
    pub(super) job: Job,
    /// The slot's worker ID, which the job's lock names.
    pub(super) worker_id: String,
}

/// Runs a claimed job: `Ok` completes it, `Err` fails it with the message
/// for a retry.
pub(super) type Handler =
    Arc<dyn Fn(Claimed) -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// How a worker runs.
pub(super) struct RunnerOptions {
    pub(super) queries: Queries,
    pub(super) graphile_schema: String,
    /// The tasks whose jobs it takes.
    pub(super) tasks: Vec<String>,
    pub(super) concurrency: usize,
    pub(super) poll_interval: Duration,
    pub(super) shutdown_grace: Duration,
    pub(super) lock_policy: LockPolicy,
    pub(super) locks: JobLocks,
    pub(super) notifications: Notifications,
}

/// A running worker.
pub(super) struct Runner {
    stop: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
    worker_ids: Vec<String>,
}

impl Runner {
    /// Registers the tasks and starts the worker's slots.
    pub(super) async fn start(options: RunnerOptions, handler: Handler) -> Result<Self, String> {
        let details = task_details(&options)
            .await
            .map_err(|error| format!("registering the tasks {:?}: {error}", options.tasks))?;
        let worker_ids: Vec<String> = (0..options.concurrency.max(1))
            .map(|_| worker_id())
            .collect();
        let (stop, stopped) = watch::channel(false);
        let ids = worker_ids.clone();
        let handle = tokio::spawn(run(options, details, handler, stopped, ids));
        Ok(Runner {
            stop,
            handle,
            worker_ids,
        })
    }

    /// The worker IDs of the slots.
    pub(super) fn worker_ids(&self) -> &[String] {
        &self.worker_ids
    }

    /// Stops taking jobs, waits for the running ones until the shutdown
    /// grace passes, then aborts the rest and fails their jobs.
    pub(super) async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.handle.await;
    }
}

/// A new Graphile worker ID: `worker-` and 18 hex digits, as Graphile
/// Worker names its workers.
fn worker_id() -> String {
    let mut bytes = [0u8; 9];
    let _ = getrandom::fill(&mut bytes);
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("worker-{hex}")
}

/// Registers the worker's tasks.
async fn task_details(options: &RunnerOptions) -> Result<TaskDetails, String> {
    let error = |error: DbError| error.to_string();
    let queries = options.queries.graphile().await.map_err(error)?;
    let schema = options.graphile_schema.as_str();
    let details = get_tasks_details(&queries, schema, options.tasks.clone())
        .await
        .map_err(|error| error.to_string())?;
    queries.commit().await.map_err(error)?;
    Ok(details)
}

/// Takes the next due job.
async fn claim(
    queries: &Queries,
    details: &TaskDetails,
    schema: &str,
    worker_id: &str,
) -> Result<Option<Job>, GraphileWorkerError> {
    let queries = queries.graphile().await?;
    let job =
        graphile_worker_queries::get_job::get_job(&queries, details, schema, worker_id, &[], None)
            .await?;
    queries.commit().await?;
    Ok(job)
}

/// Fails a job with `message`, for a retry.
async fn fail(
    queries: &Queries,
    claimed: &Claimed,
    schema: &str,
    message: &str,
) -> Result<(), GraphileWorkerError> {
    let queries = queries.graphile().await?;
    graphile_worker_queries::fail_job::single::fail_job(
        &queries,
        &claimed.job,
        schema,
        &claimed.worker_id,
        message,
        None,
    )
    .await?;
    Ok(queries.commit().await?)
}

/// The worker's loop: hands free slots the next due jobs until stopped.
async fn run(
    options: RunnerOptions,
    details: TaskDetails,
    handler: Handler,
    mut stopped: watch::Receiver<bool>,
    worker_ids: Vec<String>,
) {
    let schema = options.graphile_schema.clone();
    let (free, mut slots) = mpsc::channel::<String>(worker_ids.len().max(1));
    for id in &worker_ids {
        let _ = free.try_send(id.clone());
    }
    let running: Arc<Mutex<HashMap<i64, Claimed>>> = Arc::default();
    let unsettled: Unsettled = Arc::default();
    let mut tasks = JoinSet::new();
    let mut background = JoinSet::new();
    background.spawn(maintain(
        options.locks.clone(),
        options.lock_policy,
        options.tasks.clone(),
    ));
    let mut notes = options.notifications.subscribe();
    'slots: loop {
        let worker_id = tokio::select! {
            _ = stopped.changed() => break,
            id = slots.recv() => match id {
                Some(id) => id,
                None => break,
            },
        };
        loop {
            if *stopped.borrow() {
                break 'slots;
            }
            while tasks.try_join_next().is_some() {}
            // The slots left here run nothing, and only this loop claims for
            // them, so what they still hold is a job no one runs.
            let left: Vec<String> = lock(&unsettled).iter().cloned().collect();
            if !left.is_empty() {
                if let Err(error) = options.locks.unlock(&left).await {
                    tracing::warn!(%error, "[world-postgres] failed to unlock the jobs of a lost connection");
                    if !idle(&mut stopped, &mut notes, options.poll_interval).await {
                        break 'slots;
                    }
                    continue;
                }
                lock(&unsettled).retain(|id| !left.contains(id));
            }
            match claim(&options.queries, &details, &schema, &worker_id).await {
                Ok(Some(job)) => {
                    let claimed = Claimed {
                        job,
                        worker_id: worker_id.clone(),
                    };
                    lock(&running).insert(*claimed.job.id(), claimed.clone());
                    tasks.spawn(deliver(
                        claimed,
                        handler.clone(),
                        options.queries.clone(),
                        schema.clone(),
                        options.lock_policy,
                        options.locks.clone(),
                        running.clone(),
                        unsettled.clone(),
                        free.clone(),
                    ));
                    continue 'slots;
                }
                Ok(None) => {
                    if !idle(&mut stopped, &mut notes, options.poll_interval).await {
                        break 'slots;
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "[world-postgres] failed to take a job");
                    // The claim may have committed, unless it was never sent.
                    if !matches!(&error, GraphileWorkerError::SqlError(error) if error.is_connection_failure())
                    {
                        lock(&unsettled).insert(worker_id.clone());
                    }
                    if !idle(&mut stopped, &mut notes, options.poll_interval).await {
                        break 'slots;
                    }
                }
            }
        }
    }
    background.abort_all();
    let drained = tokio::time::timeout(options.shutdown_grace, async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        let left: Vec<Claimed> = lock(&running).drain().map(|(_, claimed)| claimed).collect();
        for claimed in left {
            if let Err(error) = fail(
                &options.queries,
                &claimed,
                &schema,
                "worker shut down before the job finished",
            )
            .await
            {
                tracing::warn!(
                    job_id = *claimed.job.id(),
                    %error,
                    "[world-postgres] failed to fail an aborted job"
                );
            }
        }
    }
}

/// Waits for a new job, the poll interval or the stop. `false` once
/// stopped.
async fn idle(
    stopped: &mut watch::Receiver<bool>,
    notes: &mut broadcast::Receiver<Note>,
    poll_interval: Duration,
) -> bool {
    let sleep = tokio::time::sleep(poll_interval);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            _ = stopped.changed() => return false,
            () = &mut sleep => return true,
            note = notes.recv() => match note {
                Ok(Note::Jobs) | Ok(Note::Listening)
                | Err(broadcast::error::RecvError::Lagged(_)) => return true,
                Ok(_) => {}
                Err(broadcast::error::RecvError::Closed) => {
                    (&mut sleep).await;
                    return true;
                }
            },
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The slots that may still hold the lock of a job they no longer run.
type Unsettled = Arc<Mutex<BTreeSet<String>>>;

/// Runs one job, renewing its lock while it runs, then completes or fails
/// it and frees its slot.
#[allow(clippy::too_many_arguments)]
async fn deliver(
    claimed: Claimed,
    handler: Handler,
    queries: Queries,
    schema: String,
    policy: LockPolicy,
    locks: JobLocks,
    running: Arc<Mutex<HashMap<i64, Claimed>>>,
    unsettled: Unsettled,
    free: mpsc::Sender<String>,
) {
    let job_id = *claimed.job.id();
    let worker_id = claimed.worker_id.clone();
    let renewal = policy.renew_interval().map(|interval| {
        let locks = locks.clone();
        let worker_id = worker_id.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                match locks.renew(job_id, &worker_id).await {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(error) => {
                        tracing::debug!(job_id, %error, "[world-postgres] failed to renew a job's lock");
                    }
                }
            }
        })
    });
    let result = AssertUnwindSafe(handler(claimed.clone()))
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err("the delivery panicked".to_owned()));
    if let Some(renewal) = renewal {
        renewal.abort();
    }
    match result {
        Ok(()) => match locks.acknowledge(job_id, &worker_id).await {
            Ok(true) => {}
            Ok(false) => tracing::warn!(
                job_id,
                "[world-postgres] Graphile job {job_id} is no longer locked by {worker_id}, so this delivery is not acknowledged; the job was released for redelivery"
            ),
            Err(error) => {
                tracing::warn!(job_id, %error, "[world-postgres] failed to complete a job");
                if passes(&error.into()) {
                    lock(&unsettled).insert(worker_id.clone());
                }
            }
        },
        Err(message) => {
            if let Err(error) = fail(&queries, &claimed, &schema, &message).await {
                tracing::warn!(job_id, %error, "[world-postgres] failed to fail a job");
                if matches!(&error, GraphileWorkerError::SqlError(error) if passes(error)) {
                    lock(&unsettled).insert(worker_id.clone());
                }
            }
        }
    }
    lock(&running).remove(&job_id);
    let _ = free.send(worker_id).await;
}

/// The worker's stale-lock sweep.
async fn maintain(locks: JobLocks, policy: LockPolicy, tasks: Vec<String>) {
    let Some(interval) = policy.sweep_interval() else {
        return;
    };
    loop {
        // Jittered, so processes started together don't sweep together.
        let jitter =
            Duration::from_millis(u64::from(rand_u8()) * interval.as_millis() as u64 / 1024);
        tokio::time::sleep(interval + jitter).await;
        match locks.sweep(policy, &tasks).await {
            Ok(0) => {}
            Ok(released) => tracing::info!(
                released,
                "[world-postgres] released stale job locks for redelivery"
            ),
            Err(error) => {
                tracing::debug!(%error, "[world-postgres] failed to sweep stale job locks")
            }
        }
    }
}

/// Whether a query failed for a reason that passes, such as a lost
/// connection: one that failed for another would fail again after the job's
/// next delivery.
fn passes(error: &DbError) -> bool {
    error.code().is_none_or(|code| {
        error.is_connection_failure()
            || code.starts_with("08")
            || matches!(code, "57P01" | "57P02" | "57P03" | "40001" | "40P01")
    })
}

fn rand_u8() -> u8 {
    let mut byte = [0u8; 1];
    let _ = getrandom::fill(&mut byte);
    byte[0]
}

#[cfg(test)]
#[path = "runner_tests.rs"]
mod tests;
