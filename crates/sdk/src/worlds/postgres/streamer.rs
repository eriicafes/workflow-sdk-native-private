//! Streams, as world-postgres's streamer keeps them: chunks in
//! `workflow_stream_chunks` with increasing `chnk_` IDs, a stream ending
//! at its first EOF row, and each chunk announced with `NOTIFY` on
//! [`STREAM_TOPIC`], which readers that wait listen to.
//!
//! A write takes the stream's advisory lock, so writers in every process
//! append in order, and reads its run's row `FOR SHARE`, so it waits for a
//! purge of the run's data or a deletion of the run. A deletion leaves no row
//! to read but a tombstone, which a statement of its own looks for: the one
//! that waited doesn't see it. Writes to a run whose data was deleted, or that
//! the retention sweep deleted, are dropped, as world-postgres drops them.
//! Nothing is appended after a stream's end. What each writer has stored is
//! kept in `workflow_stream_writers`, so a write sent again stores nothing
//! twice.

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sqlx::Row;
use tokio::sync::broadcast;
use workflow_sdk_rs_protocol::client::{
    StreamChunk, StreamChunksResponse, StreamInfoResponse, StreamsGetChunksInput,
};
use workflow_sdk_rs_protocol::payload::Payload;

use super::notify::{Note, Notifications};
use super::retention::STREAM_TOPIC;
use super::store::{Db, Fail, Session};
use crate::worlds::streamer::WriterPosition;

/// The page size of `streams.getChunks` when the call names none.
const CHUNKS_PAGE_LIMIT: u32 = 100;

/// The longest a read of a stream's chunks waits for one.
pub(super) const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// How often a waiting read reads again without a notification, in case
/// the listening connection missed one.
const STREAM_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Appends chunks to a stream, and its end when `eof`. Of a writer's
/// chunks, only those it has not stored are appended. Reports whether it had
/// stored them all.
pub(super) async fn append(
    db: &Db,
    run_id: &str,
    name: &str,
    chunks: &[Payload],
    eof: bool,
    writer: Option<WriterPosition<'_>>,
) -> Result<bool, Fail> {
    if chunks.is_empty() && !eof {
        return Ok(false);
    }
    let mut session = Session::new(&db.pool).await?;
    let result = append_in(db, &mut session, run_id, name, chunks, eof, writer).await;
    match result {
        Ok(Append::Commit(sql)) => {
            session.commit(&sql).await?;
            Ok(false)
        }
        Ok(append) => {
            session.abort().await;
            Ok(matches!(append, Append::Duplicate))
        }
        Err(fail) => {
            session.abort().await;
            Err(fail)
        }
    }
}

/// What an append does once the stream is locked and read.
enum Append {
    /// Commits with these statements.
    Commit(String),
    /// Writes nothing: the stream takes no more chunks.
    Dropped,
    /// Writes nothing: the writer has stored every chunk.
    Duplicate,
}

async fn append_in(
    db: &Db,
    session: &mut Session,
    run_id: &str,
    name: &str,
    mut chunks: &[Payload],
    eof: bool,
    writer: Option<WriterPosition<'_>>,
) -> Result<Append, Fail> {
    let mut sql = db.sql();
    sql.push("SELECT pg_advisory_xact_lock(hashtextextended(")
        .text(&format!("{}:s:{name}", db.schema))
        .push(", 0))::text AS locked;\nSELECT (SELECT max(id) FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push(") AS head, EXISTS (SELECT 1 FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push(" AND eof) AS ended, COALESCE((SELECT expired_at IS NOT NULL FROM workflow.workflow_runs WHERE id = ")
        .text(run_id)
        .push(" FOR SHARE), false) AS purged, COALESCE((SELECT stored FROM workflow.workflow_stream_writers WHERE stream_id = ")
        .text(name)
        .push(" AND writer_id = ")
        .text(writer.map_or("", |writer| writer.writer_id))
        .push("), 0) AS stored;\nSELECT EXISTS (SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = ")
        .text(run_id)
        .push(") AS swept");
    let rows = session.run(sql.as_str()).await?;
    let [.., row, swept] = rows.as_slice() else {
        return Err(Fail::Store("the stream's head was not read".into()));
    };
    let head: Option<String> = row.try_get("head")?;
    let ended: bool = row.try_get("ended")?;
    let purged: bool = row.try_get("purged")?;
    let swept: bool = swept.try_get("swept")?;
    if ended || purged || swept {
        if purged || swept {
            tracing::debug!(
                run_id,
                "[world-postgres] dropped stream chunks written after the run's data was deleted"
            );
        }
        return Ok(Append::Dropped);
    }
    let mut sql = db.sql();
    if let Some(writer) = writer {
        let duplicates = writer.duplicates(row.try_get("stored")?, chunks.len());
        if duplicates == chunks.len() {
            return Ok(Append::Duplicate);
        }
        sql.push("INSERT INTO workflow.workflow_stream_writers (stream_id, writer_id, run_id, stored) VALUES (")
            .text(name)
            .push(", ")
            .text(writer.writer_id)
            .push(", ")
            .text(run_id)
            .push(&format!(
                ", {}) ON CONFLICT (stream_id, writer_id) DO UPDATE SET stored = excluded.stored;\n",
                writer.chunk_seq + chunks.len()
            ));
        chunks = &chunks[duplicates..];
    }
    let count = chunks.len() + usize::from(eof);
    let ids = chunk_ids(head.as_deref(), count);
    sql.push(
        "INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ",
    );
    for (index, id) in ids.iter().enumerate() {
        if index > 0 {
            sql.push(", ");
        }
        let (data, end) = match chunks.get(index) {
            Some(chunk) => (chunk.as_bytes(), false),
            None => (&[][..], true),
        };
        sql.push("(")
            .text(id)
            .push(", ")
            .text(name)
            .push(", ")
            .text(run_id)
            .push(", ")
            .bytes(data)
            .push(", ")
            .bool(end)
            .push(")");
    }
    sql.push(";\nSELECT pg_notify(")
        .text(STREAM_TOPIC)
        .push(", ")
        .text(
            &serde_json::json!({
                "streamId": name,
                "chunkId": ids.last().cloned().unwrap_or_default(),
                "firstChunkId": ids.first().cloned().unwrap_or_default(),
            })
            .to_string(),
        )
        .push(")");
    Ok(Append::Commit(sql.into_string()))
}

/// `count` increasing chunk IDs above `head`: fresh ones when the clock is
/// past it, otherwise `head`'s time with its random part incremented, as a
/// monotonic ULID generator does within one millisecond.
fn chunk_ids(head: Option<&str>, count: usize) -> Vec<String> {
    let mut last = head.map(str::to_owned);
    let mut ids = Vec::with_capacity(count);
    for _ in 0..count {
        let fresh = format!("chnk_{}", crate::client::ulid());
        let id = match &last {
            Some(last) if fresh.as_str() <= last.as_str() => increment(last),
            _ => fresh,
        };
        last = Some(id.clone());
        ids.push(id);
    }
    ids
}

/// The ID after `id` in Crockford's base32.
fn increment(id: &str) -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut bytes = id.as_bytes().to_vec();
    for index in (5..bytes.len()).rev() {
        let digit = ALPHABET
            .iter()
            .position(|c| *c == bytes[index])
            .unwrap_or(0);
        if digit + 1 < ALPHABET.len() {
            bytes[index] = ALPHABET[digit + 1];
            return String::from_utf8(bytes).unwrap_or_default();
        }
        bytes[index] = ALPHABET[0];
    }
    format!("{id}0")
}

/// A stream's first EOF row's ID, its end.
fn first_eof(name: &str, db: &Db) -> String {
    let mut sql = db.sql();
    sql.push("(SELECT min(id) FROM workflow.workflow_stream_chunks WHERE eof AND stream_id = ")
        .text(name)
        .push(")");
    sql.into_string()
}

/// `streams.getInfo`: the index of the stream's last chunk and whether it
/// ended.
pub(super) async fn info(db: &Db, name: &str) -> Result<StreamInfoResponse, Fail> {
    let end = first_eof(name, db);
    let mut sql = db.sql();
    sql.push("SELECT (SELECT count(*) FROM workflow.workflow_stream_chunks WHERE NOT eof AND stream_id = ")
        .text(name)
        .push(&format!(" AND ({end} IS NULL OR id < {end})) AS count, {end} IS NOT NULL AS done"));
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_one(&db.pool)
        .await?;
    let count: i64 = row.try_get("count")?;
    Ok(StreamInfoResponse {
        tail_index: count - 1,
        done: row.try_get("done")?,
    })
}

/// `streams.getChunks`: the chunks after the cursor, or from `startIndex`
/// without one, a negative index counting from the stream's end.
pub(super) async fn read(
    db: &Db,
    input: &StreamsGetChunksInput,
) -> Result<StreamChunksResponse, Fail> {
    let limit = i64::from(input.limit.unwrap_or(CHUNKS_PAGE_LIMIT).max(1));
    let cursor = input
        .cursor
        .as_deref()
        .filter(|cursor| !cursor.is_empty())
        .and_then(|cursor| STANDARD.decode(cursor).ok())
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let after = cursor
        .as_ref()
        .and_then(|cursor| cursor.get("c")?.as_str().map(str::to_owned));
    let mut base = cursor
        .as_ref()
        .and_then(|cursor| cursor.get("i")?.as_i64())
        .unwrap_or(0);
    let mut skip = 0;
    if cursor.is_none() {
        base = match input.start_index.unwrap_or(0) {
            start if start < 0 => (info(db, &input.name).await?.tail_index + 1 + start).max(0),
            start => start,
        };
        skip = base;
    }
    let end = first_eof(&input.name, db);
    let mut sql = db.sql();
    // One statement reads the chunks and whether the stream ended, so an end
    // is never seen without the chunks written before it.
    sql.push(&format!(
        "SELECT ended.done, chunks.id, chunks.data FROM (SELECT {end} IS NOT NULL AS done) ended"
    ))
    .push(" LEFT JOIN (SELECT id, data FROM workflow.workflow_stream_chunks WHERE NOT eof AND stream_id = ")
        .text(&input.name)
        .push(&format!(" AND ({end} IS NULL OR id < {end})"));
    if let Some(after) = &after {
        sql.push(" AND id > ").text(after);
    }
    sql.push(" ORDER BY id OFFSET ")
        .int(skip)
        .push(" LIMIT ")
        .int(limit + 1)
        .push(") chunks ON true ORDER BY chunks.id");
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_all(&db.pool)
        .await?;
    let done: bool = match rows.first() {
        Some(row) => row.try_get("done")?,
        None => false,
    };
    let has_more = rows.len() as i64 > limit;
    let mut data = Vec::new();
    let mut last_id = None;
    for row in rows.iter().take(limit as usize) {
        // A stream with no chunks to read has one row, without any.
        let Some(id) = row.try_get::<Option<String>, _>("id")? else {
            break;
        };
        let bytes: Vec<u8> = row.try_get("data")?;
        data.push(StreamChunk {
            index: (base + data.len() as i64) as u64,
            data: Payload::from(bytes),
        });
        last_id = Some(id);
    }
    let done = done && !has_more;
    let cursor = match (has_more, last_id) {
        (true, Some(id)) => Some(
            STANDARD
                .encode(serde_json::json!({"c": id, "i": base + data.len() as i64}).to_string()),
        ),
        _ => None,
    };
    Ok(StreamChunksResponse {
        data,
        cursor,
        has_more,
        done,
    })
}

/// `streams.getChunks` that waits up to the call's `wait` while the stream
/// has no chunk past the cursor and hasn't ended, woken by its chunks'
/// notifications.
pub(super) async fn read_waiting(
    db: &Db,
    notifications: &Notifications,
    input: &StreamsGetChunksInput,
) -> Result<StreamChunksResponse, Fail> {
    let wait = input
        .wait
        .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
        .min(MAX_STREAM_WAIT);
    let deadline = tokio::time::Instant::now() + wait;
    let mut receiver = notifications.subscribe();
    loop {
        let page = read(db, input).await?;
        let now = tokio::time::Instant::now();
        if !page.data.is_empty() || page.done || now >= deadline {
            return Ok(page);
        }
        let until = (now + STREAM_POLL_INTERVAL).min(deadline);
        loop {
            match tokio::time::timeout_at(until, receiver.recv()).await {
                Ok(Ok(Note::Chunk(stream))) if stream == input.name => break,
                Ok(Ok(Note::Lost)) => break,
                Ok(Ok(_)) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    tokio::time::sleep_until(until).await;
                    break;
                }
                _ => break,
            }
        }
    }
}

/// `streams.list`: the names of a run's streams.
pub(super) async fn list(db: &Db, run_id: &str) -> Result<Vec<String>, Fail> {
    let mut sql = db.sql();
    sql.push("SELECT DISTINCT stream_id FROM workflow.workflow_stream_chunks WHERE run_id = ")
        .text(run_id)
        .push(" ORDER BY stream_id");
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_all(&db.pool)
        .await?;
    rows.iter()
        .map(|row| row.try_get::<String, _>(0).map_err(Fail::from))
        .collect()
}

#[cfg(test)]
#[path = "streamer_tests.rs"]
mod tests;
