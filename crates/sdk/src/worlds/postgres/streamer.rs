//! Streams, as world-postgres's streamer keeps them: chunks in
//! `workflow_stream_chunks` with increasing `chnk_` IDs, a stream ending
//! at its first EOF row, and each chunk announced with `NOTIFY` on
//! [`STREAM_TOPIC`], which readers that wait listen to.
//!
//! A write takes the stream's advisory lock, so writers in every process
//! append in order, and reads its run's row `FOR SHARE`, so it waits for a
//! purge of the run's data. Writes to a run whose data was deleted, or that
//! the retention sweep deleted, are dropped, as world-postgres drops them.
//! Nothing is appended after a stream's end. What each writer has stored is
//! kept in `workflow_stream_writers`, so a write sent again stores nothing
//! twice.
//!
//! No index finds a stream's end or its nth chunk, so both take a walk of
//! the stream's rows. The World remembers for a moment where its walks came
//! to ([`Places`]), so a read or a write that goes on from there reads only
//! the rows after it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sqlx::Row;
use tokio::sync::broadcast;
use workflow_sdk_rs_protocol::client::{
    StreamChunk, StreamChunksResponse, StreamInfoResponse, StreamsGetChunksInput,
};
use workflow_sdk_rs_protocol::payload::Payload;

use super::codec::Sql;
use super::notify::{Note, Notifications};
use super::retention::STREAM_TOPIC;
use super::store::{Db, Fail, Session};
use crate::worlds::streamer::WriterPosition;

/// The page size of `streams.getChunks` when the call names none.
const CHUNKS_PAGE_LIMIT: u32 = 100;

/// The most chunks of a page that a reader goes on with: the most that the
/// Workflow SDK's `streams.getChunks` answers.
const FOLLOWING_PAGE_LIMIT: u32 = 1000;

/// The most bytes of a page of more than [`CHUNKS_PAGE_LIMIT`] chunks. It is
/// what a stream's writer sends at once, so the page a slow reader holds
/// stays small.
const FOLLOWING_PAGE_BYTES: i64 = 1 << 20;

/// The longest a read of a stream's chunks waits for one.
pub(super) const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// How often a waiting read reads again without a notification, in case
/// the listening connection missed one.
const STREAM_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How long a [`Place`] is used after the walk that found it. A writer that
/// doesn't take the stream's lock can store a row before the place, and
/// reads take that row into account once the place is too old.
const PLACE_AGE: Duration = STREAM_POLL_INTERVAL;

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
    let started = Instant::now();
    let checked = db.places.get(name, &PlaceKey::Head);
    let mut sql = db.sql();
    sql.push("SELECT pg_advisory_xact_lock(hashtextextended(")
        .text(&format!("{}:s:{name}", db.schema))
        .push(", 0))::text AS locked;\nSELECT (SELECT max(id) FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push(") AS head, EXISTS (SELECT 1 FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push(" AND eof AND id > ")
        .text(checked.as_ref().map_or("", |place| &place.id))
        .push(") AS ended, COALESCE((SELECT expired_at IS NOT NULL FROM workflow.workflow_runs WHERE id = ")
        .text(run_id)
        .push(" FOR SHARE), false) AS purged, EXISTS (SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = ")
        .text(run_id)
        .push(") AS swept, COALESCE((SELECT stored FROM workflow.workflow_stream_writers WHERE stream_id = ")
        .text(name)
        .push(" AND writer_id = ")
        .text(writer.map_or("", |writer| writer.writer_id))
        .push("), 0) AS stored");
    let rows = session.run(sql.as_str()).await?;
    let Some(row) = rows.iter().find(|row| row.len() == 5) else {
        return Err(Fail::Store("the stream's head was not read".into()));
    };
    let head: Option<String> = row.try_get("head")?;
    let ended: bool = row.try_get("ended")?;
    let purged: bool = row.try_get("purged")?;
    let swept: bool = row.try_get("swept")?;
    if ended || purged || swept {
        if purged || swept {
            tracing::debug!(
                run_id,
                "[world-postgres] dropped stream chunks written after the run's data was deleted"
            );
        }
        return Ok(Append::Dropped);
    }
    if let Some(head) = &head {
        let place = Place {
            id: head.clone(),
            index: None,
            found: checked.map_or(started, |place| place.found),
        };
        db.places.set(name, PlaceKey::Head, place);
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

/// How many chunks a page holds.
#[derive(Clone, Copy, Debug)]
pub(super) struct PageSize {
    /// The most chunks.
    limit: i64,
    /// How many of them the page holds whatever their size. The ones past
    /// those must keep it within [`FOLLOWING_PAGE_BYTES`].
    of_any_size: i64,
}

impl PageSize {
    /// The page of a reader that goes on from a full one. It holds the
    /// default page's chunks at least, and no more than those once they pass
    /// [`FOLLOWING_PAGE_BYTES`].
    pub(super) const FOLLOWING: PageSize = PageSize {
        limit: FOLLOWING_PAGE_LIMIT as i64,
        of_any_size: CHUNKS_PAGE_LIMIT as i64,
    };

    /// The page a call asks for: its limit, whatever the chunks' size.
    pub(super) fn asked(input: &StreamsGetChunksInput) -> PageSize {
        let limit = i64::from(input.limit.unwrap_or(CHUNKS_PAGE_LIMIT).max(1));
        PageSize {
            limit,
            of_any_size: limit,
        }
    }
}

/// `streams.getChunks`: the chunks after the cursor, or from `startIndex`
/// without one, a negative index counting from the stream's end.
pub(super) async fn read(
    db: &Db,
    input: &StreamsGetChunksInput,
    size: PageSize,
) -> Result<StreamChunksResponse, Fail> {
    let cursor = input
        .cursor
        .as_deref()
        .filter(|cursor| !cursor.is_empty())
        .and_then(|cursor| STANDARD.decode(cursor).ok())
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
    let after = cursor.as_ref().and_then(|cursor| cursor.get("c")?.as_str());
    let base = match &cursor {
        Some(cursor) => cursor
            .get("i")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0),
        None => match input.start_index.unwrap_or(0) {
            start if start < 0 => (info(db, &input.name).await?.tail_index + 1 + start).max(0),
            start => start,
        },
    };
    let started = Instant::now();
    let mut place = match after {
        Some(after) => db.places.get(&input.name, &PlaceKey::After(after.into())),
        None if cursor.is_none() && base > 0 => db.places.get(&input.name, &PlaceKey::Index(base)),
        None => Some(Place {
            id: String::new(),
            index: Some(0),
            found: started,
        }),
    };
    // One statement reads the chunks and whether the stream ended, so an end
    // is never seen without the chunks written before it.
    let mut sql = db.sql();
    match &place {
        // The stream's end, if it has one, is past the place.
        Some(place) => {
            let start = "''::text AS place, false AS ended, ";
            push_page(&mut sql, start, &input.name, size, |sql| {
                sql.text(&place.id);
            });
        }
        None => {
            sql.push(
                "SELECT place.id::text AS place, place.ended, page.id, page.data, page.eof FROM (",
            );
            push_place(&mut sql, &input.name, after, base);
            sql.push(") place LEFT JOIN LATERAL (");
            push_page(&mut sql, "", &input.name, size, |sql| {
                sql.push("place.id AND NOT place.ended");
            });
            sql.push(") page ON true ORDER BY page.id");
        }
    }
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_all(&db.pool)
        .await?;
    let mut done = false;
    if place.is_none()
        && let Some(row) = rows.first()
    {
        done = row.try_get("ended")?;
        place = row
            .try_get::<Option<String>, _>("place")?
            .filter(|_| !done)
            .map(|id| Place {
                id,
                index: after.is_none().then_some(base),
                found: started,
            });
    }
    let mut data = Vec::new();
    let mut last_id = None;
    let mut has_more = false;
    let mut bytes_read = 0;
    for row in &rows {
        // A place with no rows after it has one row, without any.
        let Some(id) = row.try_get::<Option<String>, _>("id")? else {
            break;
        };
        if row.try_get("eof")? {
            done = true;
            break;
        }
        let count = data.len() as i64;
        if count == size.limit {
            has_more = true;
            break;
        }
        let bytes: Vec<u8> = row.try_get("data")?;
        bytes_read += bytes.len() as i64;
        if count >= size.of_any_size && bytes_read > FOLLOWING_PAGE_BYTES {
            has_more = true;
            break;
        }
        data.push(StreamChunk {
            index: (base + data.len() as i64) as u64,
            data: Payload::from(bytes),
        });
        last_id = Some(id);
    }
    if let Some(place) = place.filter(|_| !done) {
        let next = base + data.len() as i64;
        let place = Place {
            id: last_id.clone().unwrap_or(place.id),
            // The caller's cursor can name any index for its chunk.
            index: place.index.filter(|index| *index == base).map(|_| next),
            found: place.found,
        };
        // The next page is asked for by the cursor, or without one by index.
        if has_more {
            db.places
                .set(&input.name, PlaceKey::After(place.id.clone()), place);
        } else if place.index.is_some() && next > 0 {
            db.places.set(&input.name, PlaceKey::Index(next), place);
        }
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

/// Appends the read of a page's rows in order, after the ID that `after`
/// writes: those the page holds and the one it stops at, which tells that
/// there are more. `columns` come before the rows' own.
fn push_page(
    sql: &mut Sql,
    columns: &str,
    name: &str,
    size: PageSize,
    after: impl FnOnce(&mut Sql),
) {
    let bounded = size.of_any_size < size.limit;
    sql.push("SELECT ").push(columns);
    if bounded {
        // Sizes are read from the rows' headers, so only the page's chunks
        // are fetched and sent.
        sql.push("id, data, eof FROM (SELECT id, data, eof, row_number() OVER chunks AS nth, sum(octet_length(data)) OVER chunks - octet_length(data) AS bytes_before FROM workflow.workflow_stream_chunks WHERE stream_id = ");
    } else {
        sql.push("id, data, eof FROM workflow.workflow_stream_chunks WHERE stream_id = ");
    }
    sql.text(name).push(" AND id > ");
    after(sql);
    if bounded {
        sql.push(" WINDOW chunks AS (ORDER BY id ROWS UNBOUNDED PRECEDING)");
    }
    sql.push(" ORDER BY id LIMIT ").int(size.limit + 1);
    if bounded {
        sql.push(") sized WHERE nth <= ")
            .int(size.of_any_size + 1)
            .push(" OR bytes_before <= ")
            .int(FOLLOWING_PAGE_BYTES)
            .push(" ORDER BY id");
    }
}

/// Appends the walk that finds where a page of a stream starts: the ID of
/// the chunk the page goes on after, which is `after` or the last of the
/// first `skip`, and whether the stream ended before it. The ID is `NULL`
/// when the stream has fewer rows.
fn push_place(sql: &mut Sql, name: &str, after: Option<&str>, skip: i64) {
    sql.push(
        "SELECT start.id, EXISTS (SELECT 1 FROM workflow.workflow_stream_chunks WHERE stream_id = ",
    )
    .text(name)
    .push(" AND eof AND (start.id IS NULL OR id <= start.id)) AS ended FROM ");
    match after {
        Some(after) => {
            sql.push("(SELECT ")
                .text(after)
                .push("::varchar AS id) start");
        }
        None => {
            sql.push("(SELECT 1) one LEFT JOIN (SELECT id FROM workflow.workflow_stream_chunks WHERE stream_id = ")
                .text(name)
                .push(" ORDER BY id OFFSET ")
                .int(skip - 1)
                .push(" LIMIT 1) start ON true");
        }
    }
    // Keeps the walk from being planned into the page's read.
    sql.push(" OFFSET 0");
}

/// `streams.getChunks` that waits up to the call's `wait` while the stream
/// has no chunk past the cursor and hasn't ended, woken by its chunks'
/// notifications.
pub(super) async fn read_waiting(
    db: &Db,
    notifications: &Notifications,
    input: &StreamsGetChunksInput,
    size: PageSize,
) -> Result<StreamChunksResponse, Fail> {
    let wait = input
        .wait
        .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
        .min(MAX_STREAM_WAIT);
    let deadline = tokio::time::Instant::now() + wait;
    let mut receiver = notifications.subscribe();
    loop {
        let page = read(db, input, size).await?;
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

/// A place in a stream: after the row `id`, where no row up to it ends the
/// stream.
#[derive(Clone, Debug)]
struct Place {
    id: String,
    /// How many chunks the stream has up to it, when they were counted.
    index: Option<i64>,
    /// When the walk that found it began.
    found: Instant,
}

/// What a [`Place`] is looked up by.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum PlaceKey {
    /// The index of the next chunk, which a read without a cursor names.
    Index(i64),
    /// The ID of the last chunk, which a cursor names.
    After(String),
    /// The stream's last row, which a write goes on after.
    Head,
}

/// The places in streams found in the last [`PLACE_AGE`].
#[derive(Clone, Default)]
pub(super) struct Places(Arc<Mutex<PlacesFound>>);

#[derive(Default)]
struct PlacesFound {
    places: HashMap<(String, PlaceKey), Place>,
    /// When the old ones were last removed.
    pruned: Option<Instant>,
}

impl Places {
    fn get(&self, name: &str, key: &PlaceKey) -> Option<Place> {
        let found = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        found
            .places
            .get(&(name.to_owned(), key.clone()))
            .filter(|place| place.found.elapsed() < PLACE_AGE)
            .cloned()
    }

    /// Keeps a place, unless a later walk found the one kept.
    fn set(&self, name: &str, key: PlaceKey, place: Place) {
        let mut found = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if found.pruned.is_none_or(|at| at.elapsed() >= PLACE_AGE) {
            found
                .places
                .retain(|_, place| place.found.elapsed() < PLACE_AGE);
            found.pruned = Some(Instant::now());
        }
        let key = (name.to_owned(), key);
        if found
            .places
            .get(&key)
            .is_none_or(|kept| kept.found <= place.found)
        {
            found.places.insert(key, place);
        }
    }
}

#[cfg(test)]
#[path = "streamer_tests.rs"]
mod tests;
