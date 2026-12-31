//! Zero retention: a port of world-local's `storage/run-retention.ts`. A
//! run that ends with `$retention: "0"` has its payloads deleted in the
//! transaction that ends it, and a step still running then has what it
//! writes later deleted too.
//!
//! Before it deletes anything, the purge saves the sizes of what the run
//! wrote: deleting the data saves on Data Retained, not on Data Written, and
//! world-local's usage reads the saved sizes of a purged run.

use super::records::{StoreResult, decode_entity, decode_hook, encode_entity, encode_hook};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

/// The fields of an event's data that hold its payloads, by event type.
pub(crate) fn payload_fields(event_type: &str) -> &'static [&'static str] {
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

/// `purgeRunData`: saves the sizes of what the run wrote, then deletes the
/// payloads of its steps, events and hooks, ends its streams empty, and
/// drops its snapshot. A run whose data was deleted before, given
/// `purged_before`, saves no sizes unless it has saved some: its rows are
/// scrubbed already. Returns the names of the run's streams.
pub(crate) fn purge_run(
    db: &Connection,
    run_id: &str,
    purged_before: bool,
) -> StoreResult<Vec<String>> {
    let steps: Vec<(String, String)> = db
        .prepare("SELECT step_id, doc FROM steps WHERE run_id = ?")?
        .query_map(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (step_id, doc) in steps {
        let mut step: workflow_sdk_rs_protocol::entities::Step = decode_entity(&doc)?;
        step.input = None;
        step.output = None;
        step.error = None;
        db.execute(
            "UPDATE steps SET doc = ? WHERE run_id = ? AND step_id = ?",
            params![encode_entity(&step)?, run_id, step_id],
        )?;
    }
    let saved = read_purged_usage(db, run_id)?;
    let events: Vec<(i64, String, String, i64)> = db
        .prepare(&format!(
            "SELECT seq, event_type, doc, {} AS bytes FROM events WHERE run_id = ?",
            payload_bytes_sql()
        ))?
        .query_map(params![run_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<Result<_, _>>()?;
    let mut written = EntityBytes::default();
    let mut last_seq = 0;
    for (seq, event_type, _, bytes) in &events {
        last_seq = last_seq.max(*seq);
        // Rows up to the last save are in its sizes, and already scrubbed.
        if saved.as_ref().is_some_and(|saved| *seq <= saved.seq) {
            continue;
        }
        written.add(event_type, *bytes);
    }
    // An earlier purge deleted the chunks it measured: these came after it.
    written.stream = db.query_row(
        "SELECT COALESCE(SUM(length(data)), 0) FROM stream_chunks WHERE run_id = ?",
        params![run_id],
        |row| row.get(0),
    )?;
    match saved {
        Some(saved) => save_purged_usage(db, run_id, last_seq, &saved.bytes.plus(&written))?,
        None if !purged_before => save_purged_usage(db, run_id, last_seq, &written)?,
        None => {}
    }
    for (seq, _, doc, _) in events {
        scrub_event(db, run_id, seq, &doc)?;
    }
    let hooks: Vec<(String, String)> = db
        .prepare("SELECT hook_id, doc FROM hooks WHERE run_id = ?")?
        .query_map(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (hook_id, doc) in hooks {
        let mut hook = decode_hook(&doc)?;
        hook.metadata = None;
        db.execute(
            "UPDATE hooks SET doc = ? WHERE hook_id = ?",
            params![encode_hook(&hook)?, hook_id],
        )?;
    }
    let streams: Vec<(String, Option<String>)> = db
        .prepare("SELECT DISTINCT name, tag FROM stream_chunks WHERE run_id = ?")?
        .query_map(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    db.execute(
        "DELETE FROM stream_chunks WHERE run_id = ?",
        params![run_id],
    )?;
    db.execute(
        "DELETE FROM stream_writers WHERE run_id = ?",
        params![run_id],
    )?;
    for (name, tag) in &streams {
        db.execute(
            "INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, 0, ?, ?, NULL, 1)",
            params![name, run_id, tag],
        )?;
    }
    db.execute("DELETE FROM snapshots WHERE run_id = ?", params![run_id])?;
    Ok(streams.into_iter().map(|(name, _)| name).collect())
}

/// Deletes a run and every row of it: its run row, events, steps, waits,
/// hooks, the tokens and disposals of its hooks, its resumes, start hook
/// rejection and lock calls, its stream chunks, its snapshot and its saved
/// usage sizes. world-local has no metadata retention: this applies the
/// World rules' `deleteRun`.
pub(crate) fn delete_run(db: &Connection, run_id: &str) -> StoreResult<()> {
    for table in [
        "events",
        "steps",
        "waits",
        "hooks",
        "hook_tokens",
        "hook_disposals",
        "hook_resumes",
        "start_hook_rejections",
        "lock_calls",
        "stream_chunks",
        "stream_writers",
        "snapshots",
        "run_usage_purged",
        "runs",
    ] {
        db.execute(
            &format!("DELETE FROM {table} WHERE run_id = ?"),
            params![run_id],
        )?;
    }
    Ok(())
}

/// How many chunks a writer of a stream has stored.
pub(crate) fn stored_by(db: &Connection, name: &str, writer_id: &str) -> StoreResult<i64> {
    let stored = db
        .prepare_cached("SELECT stored FROM stream_writers WHERE name = ? AND writer_id = ?")?
        .query_row(params![name, writer_id], |row| row.get(0))
        .optional()?;
    Ok(stored.unwrap_or(0))
}

/// Saves how many chunks a writer of a run's stream has stored, in the
/// transaction that stores them.
pub(crate) fn save_stored(
    db: &Connection,
    run_id: &str,
    name: &str,
    writer_id: &str,
    tag: Option<&str>,
    stored: i64,
) -> StoreResult<()> {
    db.prepare_cached(
        "INSERT INTO stream_writers (name, writer_id, run_id, tag, stored) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (name, writer_id) DO UPDATE SET stored = excluded.stored",
    )?
    .execute(params![name, writer_id, run_id, tag, stored])?;
    Ok(())
}

/// `purgeLateStepWrite`: deletes what a step still running when its run's
/// data was deleted wrote since: its step's output and error, and its
/// event's payload, after adding its size to the run's saved sizes.
pub(crate) fn purge_late_step_write(
    db: &Connection,
    run_id: &str,
    step_id: &str,
    seq: u64,
) -> StoreResult<()> {
    let doc: Option<String> = db
        .query_row(
            "SELECT doc FROM steps WHERE run_id = ? AND step_id = ?",
            params![run_id, step_id],
            |row| row.get(0),
        )
        .ok();
    if let Some(doc) = doc {
        let mut step: workflow_sdk_rs_protocol::entities::Step = decode_entity(&doc)?;
        step.output = None;
        step.error = None;
        db.execute(
            "UPDATE steps SET doc = ? WHERE run_id = ? AND step_id = ?",
            params![encode_entity(&step)?, run_id, step_id],
        )?;
    }
    let doc: Option<String> = db
        .query_row(
            "SELECT doc FROM events WHERE run_id = ? AND seq = ?",
            params![run_id, seq as i64],
            |row| row.get(0),
        )
        .ok();
    let Some(doc) = doc else {
        return Ok(());
    };
    // The rows since the saved sizes are added to them, so the late payload
    // counts in Data Written.
    let seq = seq as i64;
    if let Some(saved) = read_purged_usage(db, run_id)?
        && seq > saved.seq
    {
        let mut written = EntityBytes::default();
        let rows: Vec<(String, i64)> = db
            .prepare(&format!(
                "SELECT event_type, {} AS bytes FROM events WHERE run_id = ? AND seq > ? AND seq <= ?",
                payload_bytes_sql()
            ))?
            .query_map(params![run_id, saved.seq, seq], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<Result<_, _>>()?;
        for (event_type, bytes) in rows {
            written.add(&event_type, bytes);
        }
        save_purged_usage(db, run_id, seq, &saved.bytes.plus(&written))?;
    }
    scrub_event(db, run_id, seq, &doc)
}

/// Deletes the payload fields of an event's data, in its document.
fn scrub_event(db: &Connection, run_id: &str, seq: i64, doc: &str) -> StoreResult<()> {
    let Ok(mut value) = serde_json::from_str::<Value>(doc) else {
        return Ok(());
    };
    let event_type = value
        .get("eventType")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let Some(Value::Object(data)) = value.get_mut("eventData") else {
        return Ok(());
    };
    for field in payload_fields(&event_type) {
        data.remove(*field);
    }
    if event_type == "run_created" || event_type == "run_started" {
        data.remove("dynamicWorkflowCode");
        data.remove("dynamicWorkflowCodeRef");
        // A start hook's metadata is user data; its token and retention
        // are not.
        if let Some(Value::Object(start_hook)) = data.get_mut("startHook") {
            start_hook.remove("metadata");
        }
    }
    db.execute(
        "UPDATE events SET doc = ? WHERE run_id = ? AND seq = ?",
        params![value.to_string(), run_id, seq],
    )?;
    Ok(())
}

/// Where each event type carries the payloads Data Written counts.
const PAYLOAD_PATHS: &[(&str, &[&str])] = &[
    (
        "run_created",
        &["$.eventData.input", "$.eventData.startHook.metadata"],
    ),
    (
        "run_started",
        &["$.eventData.input", "$.eventData.startHook.metadata"],
    ),
    ("run_completed", &["$.eventData.output"]),
    ("run_failed", &["$.eventData.error"]),
    ("step_created", &["$.eventData.input"]),
    ("step_started", &["$.eventData.input"]),
    ("step_completed", &["$.eventData.result"]),
    ("step_failed", &["$.eventData.error"]),
    ("step_retrying", &["$.eventData.error"]),
    ("hook_created", &["$.eventData.metadata"]),
    ("hook_received", &["$.eventData.payload"]),
];

/// Sizes by the entity Data Written reports them under.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct EntityBytes {
    run: i64,
    step: i64,
    hook: i64,
    stream: i64,
}

impl EntityBytes {
    /// Adds an event row's payload bytes.
    fn add(&mut self, event_type: &str, bytes: i64) {
        if event_type == "noop" {
            return;
        }
        let entity = if event_type.starts_with("step_") {
            &mut self.step
        } else if event_type.starts_with("hook_") {
            &mut self.hook
        } else {
            &mut self.run
        };
        *entity += bytes;
    }

    fn plus(&self, other: &EntityBytes) -> EntityBytes {
        EntityBytes {
            run: self.run + other.run,
            step: self.step + other.step,
            hook: self.hook + other.hook,
            stream: self.stream + other.stream,
        }
    }
}

/// A purged run's saved sizes and the last log position they cover.
struct PurgedUsage {
    seq: i64,
    bytes: EntityBytes,
}

/// `PAYLOAD_BYTES_SQL`: an event row's payload bytes, computed from its
/// document. A `Uint8Array` counts the bytes its base64 decodes to; any
/// other value its JSON text.
fn payload_bytes_sql() -> String {
    let arms: Vec<String> = PAYLOAD_PATHS
        .iter()
        .map(|(event_type, paths)| {
            let sum: Vec<String> = paths
                .iter()
                .map(|path| format!("({})", value_bytes_sql(path)))
                .collect();
            format!("WHEN '{event_type}' THEN {}", sum.join(" + "))
        })
        .collect();
    format!("(CASE event_type {} ELSE 0 END)", arms.join(" "))
}

fn value_bytes_sql(path: &str) -> String {
    let data = format!("CAST(json_extract(doc, '{path}.data') AS BLOB)");
    format!(
        "CASE WHEN json_extract(doc, '{path}.__type') = 'Uint8Array'
    THEN length({data}) / 4 * 3 - (CASE WHEN substr({data}, -2) = X'3D3D' THEN 2 WHEN substr({data}, -1) = X'3D' THEN 1 ELSE 0 END)
    ELSE coalesce(length(CAST(doc -> '{path}' AS BLOB)), 0) END"
    )
}

/// `savePurgedUsage`: saves what a run wrote up to `seq`, replacing an
/// earlier save.
fn save_purged_usage(
    db: &Connection,
    run_id: &str,
    seq: i64,
    bytes: &EntityBytes,
) -> StoreResult<()> {
    db.execute(
        "INSERT INTO run_usage_purged (run_id, seq, run_bytes, step_bytes, hook_bytes, stream_bytes)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (run_id) DO UPDATE SET seq = excluded.seq, run_bytes = excluded.run_bytes,
               step_bytes = excluded.step_bytes, hook_bytes = excluded.hook_bytes,
               stream_bytes = excluded.stream_bytes",
        params![run_id, seq, bytes.run, bytes.step, bytes.hook, bytes.stream],
    )?;
    Ok(())
}

/// `readPurgedUsage`: a purged run's saved sizes, if any.
fn read_purged_usage(db: &Connection, run_id: &str) -> StoreResult<Option<PurgedUsage>> {
    Ok(db
        .query_row(
            "SELECT seq, run_bytes, step_bytes, hook_bytes, stream_bytes FROM run_usage_purged WHERE run_id = ?",
            params![run_id],
            |row| {
                Ok(PurgedUsage {
                    seq: row.get(0)?,
                    bytes: EntityBytes {
                        run: row.get(1)?,
                        step: row.get(2)?,
                        hook: row.get(3)?,
                        stream: row.get(4)?,
                    },
                })
            },
        )
        .optional()?)
}
