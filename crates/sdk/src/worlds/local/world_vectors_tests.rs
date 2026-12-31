//! The World vectors in `spec/vectors/world`, whose reference is world-sim,
//! and in `spec/vectors/world-local`, whose reference is world-local itself,
//! through the Local World's database. Every call opens the data directory again,
//! so the vectors check what it stores as well as how it answers.

use std::fs;
use std::path::PathBuf;
use workflow_sdk_rs_protocol::world::StreamsWriteMultiInput;

use crate::worlds::local::db::{Config, DATABASE_FILE_NAME, Storage};
use crate::worlds::local::signals::tests::{contents, differing};
use serde::Deserialize;
use serde_json::Value;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::WorldCall;

#[derive(Deserialize)]
struct Vector {
    name: String,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    now: Timestamp,
    call: WorldCall,
    result: Value,
}

#[test]
fn world_vectors() {
    play(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/world"),
        Reference::WorldSim,
    );
}

#[test]
fn world_local_vectors() {
    play(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../spec/vectors/world-local"
        ),
        Reference::WorldLocal,
    );
}

#[test]
fn stream_chunks_number_from_one() {
    use workflow_sdk_rs_protocol::client::{
        ClientCall, ClientResult, StreamInfoResponse, StreamsCloseInput, StreamsGetChunksInput,
        StreamsGetInfoInput, StreamsListInput,
    };
    use workflow_sdk_rs_protocol::ids::RunId;

    let data_dir = data_dir("streams");
    let mut world = open(&data_dir);
    let run_id = RunId("wrun_1".into());
    let name = "wrun_1-out".to_owned();
    for chunks in [vec![b"a".to_vec(), b"b".to_vec()], vec![b"c".to_vec()]] {
        let call = WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.clone(),
            chunks: chunks.into_iter().map(Into::into).collect(),
        });
        world.call(Timestamp(0), call).unwrap();
    }
    let stream = StreamsCloseInput {
        run_id: run_id.clone(),
        name: name.clone(),
    };
    world
        .client_call(Timestamp(0), ClientCall::StreamsClose(stream))
        .unwrap();
    let db = rusqlite::Connection::open(data_dir.join(DATABASE_FILE_NAME)).unwrap();
    let rows: Vec<(i64, Option<Vec<u8>>, bool)> = db
        .prepare("SELECT idx, data, eof FROM stream_chunks WHERE name = 'wrun_1-out' ORDER BY idx")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, Some(b"a".to_vec()), false),
            (2, Some(b"b".to_vec()), false),
            (3, Some(b"c".to_vec()), false),
            (4, None, true),
        ]
    );

    // Readers number chunks from 0, and page with `{"i":N}` cursors.
    let read = |world: &mut Storage, input| match world
        .client_call(Timestamp(0), ClientCall::StreamsGetChunks(input))
        .unwrap()
    {
        ClientResult::StreamChunks(page) => page,
        other => panic!("{other:?}"),
    };
    let first = read(
        &mut world,
        StreamsGetChunksInput {
            run_id: run_id.clone(),
            name: name.clone(),
            limit: Some(2),
            ..Default::default()
        },
    );
    let indexes: Vec<u64> = first.data.iter().map(|chunk| chunk.index).collect();
    assert_eq!(indexes, [0, 1]);
    assert!(first.has_more && !first.done);
    let second = read(
        &mut world,
        StreamsGetChunksInput {
            run_id: run_id.clone(),
            name: name.clone(),
            cursor: first.cursor,
            limit: Some(2),
            ..Default::default()
        },
    );
    assert_eq!(second.data.len(), 1);
    assert_eq!(second.data[0].index, 2);
    assert!(!second.has_more && second.done && second.cursor.is_none());
    let tail = read(
        &mut world,
        StreamsGetChunksInput {
            run_id: run_id.clone(),
            name: name.clone(),
            start_index: Some(-1),
            ..Default::default()
        },
    );
    assert_eq!(tail.data[0].data.as_bytes(), b"c");
    assert_eq!(
        world
            .client_call(
                Timestamp(0),
                ClientCall::StreamsGetInfo(StreamsGetInfoInput {
                    run_id: run_id.clone(),
                    name: name.clone()
                })
            )
            .unwrap(),
        ClientResult::StreamInfo(StreamInfoResponse {
            tail_index: 2,
            done: true,
        })
    );
    assert_eq!(
        world
            .client_call(
                Timestamp(0),
                ClientCall::StreamsList(StreamsListInput { run_id })
            )
            .unwrap(),
        ClientResult::StreamNames(vec![name])
    );
}

/// The World a directory's vectors were generated from.
#[derive(Clone, Copy, PartialEq)]
enum Reference {
    /// world-sim, which world-local answers otherwise in places
    /// (`diverges`, `normalize`).
    WorldSim,
    /// world-local itself, answered exactly.
    WorldLocal,
}

// Plays every vector of a directory against a new data directory each.
fn play(dir: &str, reference: Reference) {
    let mut failures = Vec::new();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let data_dir = data_dir(&vector.name);
        for (i, entry) in vector.script.into_iter().enumerate() {
            let mut world = open(&data_dir);
            let before = contents(&data_dir);
            let mut answer = match world.call(entry.now, entry.call) {
                Ok(result) => serde_json::json!({ "ok": result }),
                Err(error) => serde_json::json!({ "err": error }),
            };
            // Each write reports all it changed, or its waiters sleep on.
            let missed: Vec<_> = differing(&before, &contents(&data_dir))
                .difference(&world.changed)
                .cloned()
                .collect();
            assert!(missed.is_empty(), "{} [{i}]: {missed:?}", vector.name);
            // From a call world-local answers otherwise on, the run's state
            // may differ from world-sim's.
            if reference == Reference::WorldSim && diverges(&vector.name, i).is_some() {
                break;
            }
            let mut want = entry.result;
            if reference == Reference::WorldSim {
                normalize(&mut want);
                normalize(&mut answer);
            }
            if let Err(path) = covers(&want, &answer, String::new()) {
                failures.push(format!(
                    "{} [{i}]: {path} differs\nwant: {}\ngot:  {}",
                    vector.name, want, answer
                ));
                break;
            }
        }
        count += 1;
    }
    assert!(count > 0);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// The calls where world-local answers otherwise than world-sim, which the
/// vectors pin, and why.
fn diverges(vector: &str, call: usize) -> Option<&'static str> {
    let reason = match (vector, call) {
        ("an in-band write is stamped with its occurredAt", 1) => {
            "world-local sets the run's lifecycle times from the write's occurredAt"
        }
        ("calls on a run that does not exist", 1) => {
            "world-local refuses a run_started of a run that does not exist"
        }
        ("a step running when its run ended may still finish", 7) => {
            "world-local refuses a step_started on an ended run as a start"
        }
        ("a hook is created, receives and is disposed", 4) => {
            "world-local answers a hook_received without its hook"
        }
        ("run_started on a running run appends nothing", 2) => {
            "world-local answers a run_started of a running run with its log"
        }
        ("a log is read a page at a time", 5) => "world-local's events cursor is `key:<eventId>`",
        ("a hook whose token another run holds records hook_conflict", 5) => {
            "world-local answers a hook_conflict without the run"
        }
        ("a World without keys answers runs.getEncryptionKey with no key", 0) => {
            "the storage serves no encryption keys: the Local World answers runs.getEncryptionKey"
        }
        _ => return None,
    };
    Some(reason)
}

/// Removes what the two report differently, `maxEvents`, which world-local
/// reports on more answers, a page's cursor, which each store writes its own
/// way, and a resume's `resumeId` on its event, and
/// writes world-local's wait IDs, `{runId}-{correlationId}`, as world-sim's
/// `{runId}:{correlationId}`.
fn normalize(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.remove("maxEvents");
            fields.remove("resumeId");
            fields.remove("cursor");
            // world-sim's vectors leave out an InBandSupersededError's
            // counts, which the SDK's error carries.
            if fields.contains_key("sentinel") {
                fields.remove("seq");
                fields.remove("seqInBand");
            }
            if let (Some(Value::String(wait_id)), Some(Value::String(run_id))) =
                (fields.get("waitId"), fields.get("runId"))
                && let Some(rest) = wait_id.strip_prefix(&format!("{run_id}-"))
            {
                let wait_id = format!("{run_id}:{rest}");
                fields.insert("waitId".into(), Value::String(wait_id));
            }
            fields.values_mut().for_each(normalize);
        }
        Value::Array(items) => items.iter_mut().for_each(normalize),
        _ => {}
    }
}

fn data_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("world-local-vectors-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn open(data_dir: &std::path::Path) -> Storage {
    let config = Config {
        data_dir: Some(data_dir.to_owned()),
        ..Config::default()
    };
    Storage::open(&config).unwrap()
}

// Reports where `got` differs from `want`, other than in fields one of them
// leaves out and the other holds at its default.
fn covers(want: &Value, got: &Value, path: String) -> Result<(), String> {
    match (want, got) {
        (Value::Object(want), Value::Object(got)) => {
            for (key, item) in want {
                let at = format!("{path}.{key}");
                match got.get(key) {
                    Some(other) => covers(item, other, at)?,
                    None if is_default(item) => {}
                    None => return Err(at),
                }
            }
            let extra = got
                .iter()
                .find(|(key, item)| !want.contains_key(*key) && !is_default(item));
            match extra.map(|(key, _)| key) {
                Some(key) => Err(format!("{path}.{key}")),
                None => Ok(()),
            }
        }
        (Value::Array(want), Value::Array(got)) if want.len() == got.len() => want
            .iter()
            .zip(got)
            .enumerate()
            .try_for_each(|(i, (item, other))| covers(item, other, format!("{path}[{i}]"))),
        _ if want == got => Ok(()),
        _ => Err(path),
    }
}

fn is_default(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(false) => true,
        Value::Object(map) => map.is_empty(),
        Value::Array(list) => list.is_empty(),
        Value::String(text) => text.is_empty(),
        _ => false,
    }
}
