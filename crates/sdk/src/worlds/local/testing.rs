//! What the World's tests share: what a data directory holds, and what a write
//! changed of it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::worlds::local::db::DATABASE_FILE_NAME;
use crate::worlds::local::signals::Subject;

/// What a waiter reads of each subject of a data directory: a run's row and
/// its events, or a stream's chunks.
pub(super) type Contents = BTreeMap<Subject, Vec<String>>;

/// Reads a data directory's contents, on a connection of its own.
pub(super) fn contents(dir: &Path) -> Contents {
    let db = rusqlite::Connection::open(dir.join(DATABASE_FILE_NAME)).unwrap();
    let mut contents = Contents::new();
    let mut read = |sql: &str, subject: fn(String) -> Subject| {
        let mut select = db.prepare(sql).unwrap();
        let mut rows = select.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            contents
                .entry(subject(row.get(0).unwrap()))
                .or_default()
                .push(row.get(1).unwrap());
        }
    };
    read("SELECT run_id, status || doc FROM runs", Subject::Run);
    read(
        "SELECT run_id, seq || doc FROM events ORDER BY seq",
        Subject::Run,
    );
    read(
        "SELECT name, idx || ':' || eof || ':' || coalesce(hex(data), '') FROM stream_chunks ORDER BY idx",
        Subject::Stream,
    );
    contents
}

/// The subjects whose contents differ.
pub(super) fn differing(before: &Contents, after: &Contents) -> BTreeSet<Subject> {
    before
        .keys()
        .chain(after.keys())
        .filter(|subject| before.get(subject) != after.get(subject))
        .cloned()
        .collect()
}
