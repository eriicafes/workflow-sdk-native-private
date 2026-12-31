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

use ciborium::value::Value;
use sqlx::Row;
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::rules::{RulesCall, RunsDeleteDataParams, RunsExpireParams};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::LockHandoff;

use super::codec::{self, Sql};
use super::config::UNPINNED_DEPLOYMENT_ID;
use super::store::Db;
use crate::wire::cbor_x;

/// The runs one pass of the sweep handles at a time.
const SWEEP_BATCH: i64 = 100;

/// How long one sweep keeps starting batches of data deletions: a backlog
/// is worked off over several sweeps.
const SWEEP_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);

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

/// One pass of the retention sweep: the data deletions, then the expiries
/// that are due at `now`. Returns the lock slots the expiries handed on,
/// for their runs to be woken.
pub(super) async fn sweep(
    db: &Db,
    retention: Retention,
    now: Timestamp,
) -> Result<Vec<LockHandoff>, String> {
    let mut handoffs = Vec::new();
    let started = std::time::Instant::now();
    if let Some(data_ms) = retention.data_ms {
        let before = now.0.saturating_sub(data_ms as i64);
        loop {
            let mut sql = db.sql();
            sql.push("SELECT r.id FROM workflow.workflow_runs r WHERE r.completed_at IS NOT NULL AND r.expired_at IS NULL AND r.completed_at <= ")
                .time(before);
            push_in_scope(&mut sql, &db.scope);
            sql.push(" ORDER BY r.completed_at LIMIT ").int(SWEEP_BATCH);
            let ids = ids(db, sql).await?;
            for run_id in &ids {
                let call = RulesCall::RunsDeleteData(RunsDeleteDataParams {
                    run_id: RunId(run_id.clone()),
                });
                if let Err(error) = db.answer(now, call).await {
                    tracing::warn!(
                        run_id,
                        error = %error.message,
                        "[world-postgres] failed to delete a run's data"
                    );
                }
            }
            if (ids.len() as i64) < SWEEP_BATCH || started.elapsed() > SWEEP_BUDGET {
                break;
            }
        }
    }
    let mut sql = db.sql();
    sql.push("SELECT DISTINCT h.run_id FROM workflow.workflow_hooks h JOIN workflow.workflow_runs r ON r.id = h.run_id WHERE r.completed_at IS NOT NULL AND h.token_retention_until <= ")
        .time(now.0);
    push_in_scope(&mut sql, &db.scope);
    sql.push(" LIMIT ").int(SWEEP_BATCH * 10);
    let mut due = ids(db, sql).await?;
    if let Some(metadata_ms) = retention.metadata_ms {
        let mut sql = db.sql();
        sql.push("SELECT r.id FROM workflow.workflow_runs r WHERE r.completed_at IS NOT NULL AND r.completed_at <= ")
            .time(now.0.saturating_sub(metadata_ms as i64));
        push_in_scope(&mut sql, &db.scope);
        sql.push(" ORDER BY r.completed_at LIMIT ")
            .int(SWEEP_BATCH * 10);
        due.extend(ids(db, sql).await?);
    }
    due.sort();
    due.dedup();
    for run_id in due {
        let call = RulesCall::RunsExpire(RunsExpireParams {
            run_id: RunId(run_id.clone()),
        });
        match db.call(now, call).await {
            (Ok(_), released) => handoffs.extend(released),
            (Err(error), _) => {
                tracing::warn!(run_id, error = %error.message, "[world-postgres] failed to expire a run")
            }
        }
    }
    Ok(handoffs)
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

/// The IDs a query reads.
async fn ids(db: &Db, sql: Sql) -> Result<Vec<String>, String> {
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_all(&db.pool)
        .await
        .map_err(|error| error.to_string())?;
    rows.iter()
        .map(|row| {
            row.try_get::<String, _>(0)
                .map_err(|error| error.to_string())
        })
        .collect()
}

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;
