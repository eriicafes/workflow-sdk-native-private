//! Streams, as world-local's streamer keeps them: a row for each chunk and
//! an end marker.

use super::db::{Storage, store_error};
use super::records::{Store, StoreResult};
use super::retention;
use super::signals::Subject;
use crate::worlds::StreamsCreateWriteSessionInput;
use crate::worlds::streamer::WriterPosition;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use workflow_sdk_rs_core::rules;
use workflow_sdk_rs_protocol::client::{StreamChunk, StreamChunksResponse, StreamsGetChunksInput};
use workflow_sdk_rs_protocol::payload::Payload;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::WorldError;

/// The page size of `streams.getChunks` when the call names none.
const CHUNKS_PAGE_LIMIT: u32 = 100;

impl Storage {
    /// Appends chunks to a stream, and its end when `eof`, as the streamer's
    /// `append` does: indexes continue from the stream's last row, from 1,
    /// nothing is appended after its end, and the first write to a stream of
    /// a run whose data was deleted ends it instead. Of a writer's chunks,
    /// only those it has not stored are appended. Reports whether it had
    /// stored them all.
    pub(crate) fn append_stream(
        &mut self,
        now: Timestamp,
        run_id: &str,
        name: &str,
        mut chunks: &[Payload],
        eof: bool,
        writer: Option<WriterPosition<'_>>,
    ) -> StoreResult<bool> {
        let tag = self.config.tag.as_deref();
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let last = last_row(&tx, name)?;
        if last.is_some_and(|(_, eof)| eof) {
            return Ok(false);
        }
        let mut insert = tx.prepare_cached(
            "INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, ?, ?, ?, ?, ?)",
        )?;
        let purged = last.is_none()
            && Store { db: &tx, tag }
                .get_run_any_tag(run_id)?
                .is_some_and(|row| rules::ran_purge(&row.run, now));
        if purged {
            insert.execute(params![name, 0, run_id, tag, None::<Vec<u8>>, true])?;
        } else {
            if let Some(writer) = writer {
                let stored = retention::stored_by(&tx, name, writer.writer_id)?;
                let duplicates = writer.duplicates(stored, chunks.len());
                if duplicates == chunks.len() {
                    return Ok(true);
                }
                let stored = writer.chunk_seq + chunks.len();
                retention::save_stored(&tx, run_id, name, writer.writer_id, tag, stored as i64)?;
                chunks = &chunks[duplicates..];
            }
            let mut idx = last.map_or(0, |(idx, _)| idx);
            for chunk in chunks {
                idx += 1;
                insert.execute(params![name, idx, run_id, tag, chunk.0, false])?;
            }
            if eof {
                idx += 1;
                insert.execute(params![name, idx, run_id, tag, None::<Vec<u8>>, true])?;
            }
        }
        drop(insert);
        self.changed.insert(Subject::Stream(name.to_owned()));
        tx.commit()?;
        Ok(false)
    }

    /// Appends the chunks of a writer that it has not stored, and reports
    /// whether it had stored them all.
    pub(crate) fn write_dedupe(
        &mut self,
        now: Timestamp,
        input: &StreamsCreateWriteSessionInput,
        chunk_seq: usize,
        chunks: &[Payload],
    ) -> Result<bool, WorldError> {
        if chunks.is_empty() {
            return Ok(false);
        }
        let writer = WriterPosition {
            writer_id: &input.writer_id,
            chunk_seq,
        };
        self.append_stream(
            now,
            &input.run_id.0,
            &input.name,
            chunks,
            false,
            Some(writer),
        )
        .map_err(store_error)
    }

    /// `streams.close`: ends a stream that is not ended.
    pub(super) fn close_stream(
        &mut self,
        now: Timestamp,
        run_id: &str,
        name: &str,
    ) -> StoreResult<()> {
        if stream_info(&self.db, name)?.1 {
            return Ok(());
        }
        self.append_stream(now, run_id, name, &[], true, None)?;
        Ok(())
    }

    /// `streams.getChunks`: the chunks after the cursor, or from
    /// `startIndex` without one, as the streamer's `get` reads from it.
    pub(super) fn read_chunks(
        &self,
        input: &StreamsGetChunksInput,
    ) -> StoreResult<StreamChunksResponse> {
        let limit = u64::from(input.limit.unwrap_or(CHUNKS_PAGE_LIMIT));
        let start = match input.cursor.as_deref().filter(|cursor| !cursor.is_empty()) {
            Some(cursor) => chunk_cursor(cursor),
            None => match input.start_index.unwrap_or(0) {
                start if start < 0 => (stream_info(&self.db, &input.name)?.0 + start).max(0),
                start => start,
            },
        };
        let rows: Vec<(i64, Option<Vec<u8>>, bool)> = self
            .db
            .prepare_cached(
                "SELECT idx, data, eof FROM stream_chunks WHERE name = ? AND idx > ? ORDER BY idx LIMIT ?",
            )?
            .query_map(params![input.name, start, (limit + 1) as i64], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<Result<_, _>>()?;
        let mut data = Vec::new();
        let mut done = false;
        let mut has_more = false;
        for (idx, bytes, eof) in rows {
            if eof {
                done = true;
                break;
            }
            if data.len() as u64 == limit {
                has_more = true;
                break;
            }
            data.push(StreamChunk {
                index: (idx - 1) as u64,
                data: Payload::from(bytes.unwrap_or_default()),
            });
        }
        if !done && !has_more {
            done = stream_info(&self.db, &input.name)?.1;
        }
        let cursor = has_more.then(|| {
            let next = start + data.len() as i64;
            STANDARD.encode(format!("{{\"i\":{next}}}"))
        });
        Ok(StreamChunksResponse {
            data,
            cursor,
            has_more,
            done,
        })
    }
}

/// The stream's last row: its index and whether it ends the stream.
fn last_row(db: &Connection, name: &str) -> StoreResult<Option<(i64, bool)>> {
    Ok(db
        .prepare_cached(
            "SELECT idx, eof FROM stream_chunks WHERE name = ? ORDER BY idx DESC LIMIT 1",
        )?
        .query_row([name], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?)
}

/// The streamer's `info`: the stream's chunk count and whether it ended.
pub(super) fn stream_info(db: &Connection, name: &str) -> StoreResult<(i64, bool)> {
    Ok(match last_row(db, name)? {
        None => (0, false),
        Some((idx, eof)) => ((if eof { idx - 1 } else { idx }).max(0), eof),
    })
}

/// The names of a run's streams, in order.
pub(super) fn stream_names(db: &Connection, run_id: &str) -> StoreResult<Vec<String>> {
    Ok(db
        .prepare_cached("SELECT DISTINCT name FROM stream_chunks WHERE run_id = ? ORDER BY name")?
        .query_map([run_id], |row| row.get(0))?
        .collect::<Result<_, _>>()?)
}

/// The position a chunk cursor names: base64 of `{"i":N}`, or 0 for a
/// cursor that does not read.
fn chunk_cursor(cursor: &str) -> i64 {
    STANDARD
        .decode(cursor)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|value| value.get("i").and_then(serde_json::Value::as_i64))
        .unwrap_or(0)
}
