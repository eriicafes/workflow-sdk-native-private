//! Retention, as world-postgres's retention sweep does it: the data of runs
//! that ended `dataRetention` ago is deleted, and runs that ended
//! `metadataRetention` ago are deleted, leaving a tombstone in
//! `workflow_swept_runs` that refuses their late writes.
//!
//! The World rules decide both, a run at a time: `runs.deleteData` deletes
//! a run's data, which stamps its `expired_at`, and `runs.expire` deletes a
//! run once its metadata retention has passed and no hook of it still
//! retains its token, and deletes its hooks whose token retention has
//! ended. Graphile Worker runs the sweep as a cron job.

use std::time::{Duration, Instant};

use ciborium::value::Value;
use sqlx::Row;
use sqlx::postgres::PgRow;
use workflow_sdk_rs_core::rules::refused_from;
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_protocol::rules::{RulesCall, RunsDeleteDataParams, RunsExpireParams};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::LockHandoff;

use super::codec::{self, Sql};
use super::config::UNPINNED_DEPLOYMENT_ID;
use super::queue::Jobs;
use super::store::Db;
use crate::wire::cbor_x;

/// The runs whose data the sweep deletes in one batch.
const DATA_BATCH: usize = 100;

/// The runs the sweep expires in one batch.
const RUN_BATCH: usize = 1_000;

/// How long one sweep keeps starting batches: a backlog is worked off over
/// several sweeps.
const SWEEP_BUDGET: Duration = Duration::from_secs(60);

/// The channel stream chunks are announced on, as world-postgres's
/// streamer names it.
pub(super) const STREAM_TOPIC: &str = "workflow_event_chunk";

/// The payload fields of an event's data, by its type.
fn payload_fields(event_type: &str) -> &'static [&'static str] {
    match event_type {
        "run_created" | "run_started" | "step_created" | "step_started" => &["input"],
        "run_completed" => &["output"],
        "run_failed" | "step_failed" | "step_retrying" => &["error"],
        "step_completed" => &["result"],
        "hook_created" => &["metadata"],
        "hook_received" => &["payload"],
        _ => &[],
    }
}

/// An event's data without its payloads, or `None` when it holds none: its
/// payload fields removed, and a run's dynamic workflow code and start
/// hook metadata. The inner `None` is data left empty.
pub(super) fn scrub_event_data(event_type: &str, data: &[u8]) -> Option<Option<Vec<u8>>> {
    let mut value = cbor_x::decode(data).ok()?;
    let Value::Map(entries) = &mut value else {
        return None;
    };
    let before = entries.len();
    let fields = payload_fields(event_type);
    entries.retain(|(key, _)| {
        !key.as_text().is_some_and(|key| {
            fields.contains(&key) || key == "dynamicWorkflowCode" || key == "dynamicWorkflowCodeRef"
        })
    });
    let mut changed = entries.len() != before;
    if matches!(event_type, "run_created" | "run_started")
        && let Some((_, Value::Map(hook))) = entries
            .iter_mut()
            .find(|(key, _)| key.as_text() == Some("startHook"))
    {
        let had = hook.len();
        hook.retain(|(key, _)| key.as_text() != Some("metadata"));
        changed |= hook.len() != had;
    }
    if !changed {
        return None;
    }
    Some((!entries.is_empty()).then(|| codec::encode(&value)))
}

/// Appends the statements of a `purgeRun`: the run's payloads, its steps'
/// and hooks', and its streams' chunks, each stream left empty and closed.
/// Its events are scrubbed by the decision's commit.
pub(super) fn purge_run_sql(sql: &mut Sql, run_id: &str) {
    sql.push("DELETE FROM workflow.workflow_stream_writers WHERE run_id = ")
        .text(run_id)
        .push(";\n");
    sql.push("UPDATE workflow.workflow_runs SET input_cbor = NULL, output_cbor = NULL, error_cbor = NULL WHERE id = ")
        .text(run_id)
        .push(";\nUPDATE workflow.workflow_steps SET input_cbor = NULL, output_cbor = NULL, error_cbor = NULL WHERE run_id = ")
        .text(run_id)
        .push(";\nUPDATE workflow.workflow_hooks SET metadata_cbor = NULL WHERE run_id = ")
        .text(run_id)
        .push(";\nWITH streams AS (SELECT DISTINCT stream_id FROM workflow.workflow_stream_chunks WHERE run_id = ")
        .text(run_id)
        .push("), deleted AS (DELETE FROM workflow.workflow_stream_chunks WHERE run_id = ")
        .text(run_id)
        .push("), notified AS (SELECT pg_notify(")
        .text(STREAM_TOPIC)
        .push(", json_build_object('streamId', stream_id)::text) FROM streams) INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) SELECT ")
        .text(&format!("chnk_{}", crate::client::ulid()))
        .push(", stream_id, ")
        .text(run_id)
        .push(", ''::bytea, true FROM streams WHERE (SELECT count(*) FROM notified) >= 0;\n");
}

/// Appends the statements of a `deleteRun`: every row of the run, and its
/// tombstone.
pub(super) fn delete_run_sql(sql: &mut Sql, run_id: &str) {
    for (table, column) in [
        ("workflow_events", "run_id"),
        ("workflow_steps", "run_id"),
        ("workflow_waits", "run_id"),
        ("workflow_hooks", "run_id"),
        ("workflow_start_hook_admissions", "run_id"),
        ("workflow_lock_calls", "run_id"),
        ("workflow_stream_chunks", "run_id"),
        ("workflow_stream_writers", "run_id"),
        ("workflow_event_slots", "run_id"),
        ("workflow_runs", "id"),
    ] {
        sql.push(&format!("DELETE FROM workflow.{table} WHERE {column} = "))
            .text(run_id)
            .push(";\n");
    }
    sql.push("INSERT INTO workflow.workflow_swept_runs (run_id) VALUES (")
        .text(run_id)
        .push(") ON CONFLICT (run_id) DO NOTHING;\n");
}

/// How long runs are kept, in milliseconds, after they end.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Retention {
    /// How long a run's data is kept.
    pub(super) data_ms: Option<u64>,
    /// How long a run is kept.
    pub(super) metadata_ms: Option<u64>,
}

/// One pass of the retention sweep that starts at `now`: the data deletions,
/// then the expiries that are due. It wakes the runs handed lock slots with
/// `jobs`.
pub(super) async fn sweep(
    db: &Db,
    retention: Retention,
    now: Timestamp,
    jobs: Option<&Jobs>,
) -> Result<(), String> {
    sweep_within(db, retention, now, jobs, SWEEP_BUDGET).await
}

/// A pass of the sweep that starts no further batch once `budget` has
/// passed. The two halves share it, and each gets at least one batch, so a
/// backlog of data deletions doesn't hold back the runs' own.
async fn sweep_within(
    db: &Db,
    retention: Retention,
    now: Timestamp,
    jobs: Option<&Jobs>,
    budget: Duration,
) -> Result<(), String> {
    let started = Instant::now();
    // What is due is due at `now`, and each deletion happens at its own time.
    let clock = || {
        let elapsed = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
        Timestamp(now.0.saturating_add(elapsed))
    };
    if let Some(data_ms) = retention.data_ms {
        let mut filter = db.sql();
        filter.push(" AND r.expired_at IS NULL");
        let mut due = DueRuns::new(now, data_ms, filter, DATA_BATCH);
        loop {
            let batch = due.next(db).await?;
            for run_id in &batch {
                let call = RulesCall::RunsDeleteData(RunsDeleteDataParams {
                    run_id: RunId(run_id.clone()),
                });
                if let Err(error) = db.answer(clock(), call).await {
                    tracing::warn!(
                        run_id,
                        error = %error.message,
                        "[world-postgres] failed to delete a run's data"
                    );
                }
            }
            if batch.len() < DATA_BATCH || started.elapsed() >= budget {
                break;
            }
        }
    }
    let mut sql = db.sql();
    sql.push("SELECT DISTINCT h.run_id FROM workflow.workflow_hooks h JOIN workflow.workflow_runs r ON r.id = h.run_id WHERE r.completed_at IS NOT NULL AND h.token_retention_until <= ")
        .time(now.0);
    push_in_scope(&mut sql, &db.scope);
    sql.push(" LIMIT ").int(RUN_BATCH as i64);
    for row in rows(db, sql).await? {
        let run_id = row.try_get(0).map_err(|error| error.to_string())?;
        expire(db, clock(), run_id, jobs).await;
    }
    if let Some(metadata_ms) = retention.metadata_ms {
        // A run is kept while a hook of it retains its token.
        let mut filter = db.sql();
        filter
            .push(" AND NOT EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id AND h.token_retention_until > ")
            .time(now.0)
            .push(")");
        let mut due = DueRuns::new(now, metadata_ms, filter, RUN_BATCH);
        loop {
            let batch = due.next(db).await?;
            let full = batch.len() == RUN_BATCH;
            for run_id in batch {
                // `runs.expire` also keeps it while its ID could create it
                // again.
                if refused_from(&run_id).is_none_or(|at| at <= now) {
                    expire(db, clock(), run_id, jobs).await;
                }
            }
            if !full || started.elapsed() >= budget {
                break;
            }
        }
    }
    Ok(())
}

/// Expires a run, and wakes the runs it hands lock slots to.
async fn expire(db: &Db, now: Timestamp, run_id: String, jobs: Option<&Jobs>) {
    let call = RulesCall::RunsExpire(RunsExpireParams {
        run_id: RunId(run_id.clone()),
    });
    let (result, handoffs) = db.call(now, call).await;
    if let Err(error) = result {
        tracing::warn!(run_id, error = %error.message, "[world-postgres] failed to expire a run");
    }
    if let Some(jobs) = jobs {
        wake(jobs, handoffs).await;
    }
}

/// Queues the runs handed lock slots.
async fn wake(jobs: &Jobs, handoffs: Vec<LockHandoff>) {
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

/// The app's runs that ended before a time, oldest first, a batch at a time.
/// Each batch goes on after the last, so a run the sweep can't handle is
/// tried once a pass and holds back no other.
struct DueRuns {
    /// The latest end that is due, in Unix milliseconds.
    before: i64,
    /// A further condition on the run `r`, as ` AND` and SQL text.
    filter: String,
    limit: usize,
    /// The end, in Unix microseconds, and ID of the last run read.
    last: Option<(i64, String)>,
}

impl DueRuns {
    /// The runs that ended `retention_ms` before `now` and meet `filter`.
    fn new(now: Timestamp, retention_ms: u64, filter: Sql, limit: usize) -> Self {
        let retention_ms = i64::try_from(retention_ms).unwrap_or(i64::MAX);
        DueRuns {
            before: now.0.saturating_sub(retention_ms),
            filter: filter.into_string(),
            limit,
            last: None,
        }
    }

    /// The next batch. One shorter than the limit is the last.
    async fn next(&mut self, db: &Db) -> Result<Vec<String>, String> {
        let mut sql = db.sql();
        sql.push("SELECT r.id, (extract(epoch FROM r.completed_at) * 1000000)::int8 FROM workflow.workflow_runs r WHERE r.completed_at IS NOT NULL AND r.completed_at <= ")
            .time(self.before)
            .push(" AND r.status IN ('completed', 'failed', 'cancelled')");
        push_in_scope(&mut sql, &db.scope);
        sql.push_raw(&self.filter);
        if let Some((at, id)) = &self.last {
            sql.push(" AND (r.completed_at, r.id) > (TIMESTAMPTZ 'epoch' + (")
                .int(*at)
                .push(")::int8 * INTERVAL '1 microsecond', ")
                .text(id)
                .push(")");
        }
        sql.push(" ORDER BY r.completed_at, r.id LIMIT ")
            .int(self.limit as i64);
        let runs = rows(db, sql)
            .await?
            .iter()
            .map(|row| Ok((row.try_get(1)?, row.try_get(0)?)))
            .collect::<Result<Vec<(i64, String)>, sqlx::Error>>()
            .map_err(|error| error.to_string())?;
        if let Some(last) = runs.last() {
            self.last = Some(last.clone());
        }
        Ok(runs.into_iter().map(|(_, id)| id).collect())
    }
}

/// Appends the condition that the run `r` is the app's whose base job prefix
/// is `scope`, as world-postgres's `inScope` decides it: stamped with it as
/// its `app_prefix`, or, without that stamp, created under it as its
/// `job_prefix`, alone or with the run's deployment ID, or without either.
fn push_in_scope(sql: &mut Sql, scope: &str) {
    sql.push(" AND (r.app_prefix = ")
        .text(scope)
        .push(" OR (r.app_prefix IS NULL AND (r.job_prefix IS NULL OR r.job_prefix = ")
        .text(scope)
        .push(" OR (r.deployment_id <> ")
        .text(UNPINNED_DEPLOYMENT_ID)
        .push(" AND r.job_prefix = ")
        .text(scope)
        .push(" || r.deployment_id || '_'))))");
}

/// The rows a query reads.
async fn rows(db: &Db, sql: Sql) -> Result<Vec<PgRow>, String> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_all(&db.pool)
        .await
        .map_err(|error| error.to_string())
}

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;
