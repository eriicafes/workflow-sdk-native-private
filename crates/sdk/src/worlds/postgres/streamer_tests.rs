//! The storage's streams.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use sqlx::Row;
use workflow_sdk_rs_protocol::client::{
    ClientCall, ClientResult, StreamChunk, StreamChunksResponse, StreamInfoResponse,
    StreamsCloseInput, StreamsGetChunksInput, StreamsGetInfoInput, StreamsListInput,
};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{StreamsWriteMultiInput, WorldCall};

use super::{
    CHUNKS_PAGE_LIMIT, FOLLOWING_PAGE_BYTES, FOLLOWING_PAGE_LIMIT, PLACE_AGE, PageSize, append,
    read,
};
use crate::worlds::postgres::Config;
use crate::worlds::postgres::store::Db;
use crate::worlds::postgres::testing::{database_url, drop_storage, open};

#[tokio::test(flavor = "multi_thread")]
async fn streams_read_from_index_zero_and_end_at_their_close() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "streams", Config::default()).await;
    let run_id = RunId("wrun_1".into());
    let name = "wrun_1-out".to_owned();
    for chunks in [vec![b"a".to_vec(), b"b".to_vec()], vec![b"c".to_vec()]] {
        let call = WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.clone(),
            chunks: chunks.into_iter().map(Into::into).collect(),
        });
        world.call(Timestamp(0), call).await.unwrap();
    }
    let stream = StreamsCloseInput {
        run_id: run_id.clone(),
        name: name.clone(),
    };
    world
        .client_call(Timestamp(0), ClientCall::StreamsClose(stream))
        .await
        .unwrap();
    // Chunks written after the stream's end are dropped.
    world
        .call(
            Timestamp(0),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id: run_id.clone(),
                name: name.clone(),
                chunks: vec![b"late".to_vec().into()],
            }),
        )
        .await
        .unwrap();

    let read = async |input| match world
        .client_call(Timestamp(0), ClientCall::StreamsGetChunks(input))
        .await
        .unwrap()
    {
        ClientResult::StreamChunks(page) => page,
        other => panic!("{other:?}"),
    };
    let first = read(StreamsGetChunksInput {
        run_id: run_id.clone(),
        name: name.clone(),
        limit: Some(2),
        ..Default::default()
    })
    .await;
    let indexes: Vec<u64> = first.data.iter().map(|chunk| chunk.index).collect();
    assert_eq!(indexes, [0, 1]);
    assert!(first.has_more && !first.done);
    let second = read(StreamsGetChunksInput {
        run_id: run_id.clone(),
        name: name.clone(),
        cursor: first.cursor,
        limit: Some(2),
        ..Default::default()
    })
    .await;
    assert_eq!(second.data.len(), 1);
    assert_eq!(second.data[0].index, 2);
    assert_eq!(second.data[0].data.as_bytes(), b"c");
    assert!(!second.has_more && second.done && second.cursor.is_none());
    let tail = read(StreamsGetChunksInput {
        run_id: run_id.clone(),
        name: name.clone(),
        start_index: Some(-1),
        ..Default::default()
    })
    .await;
    assert_eq!(tail.data[0].data.as_bytes(), b"c");
    assert_eq!(tail.data[0].index, 2);
    assert_eq!(
        world
            .client_call(
                Timestamp(0),
                ClientCall::StreamsGetInfo(StreamsGetInfoInput {
                    run_id: run_id.clone(),
                    name: name.clone()
                })
            )
            .await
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
            .await
            .unwrap(),
        ClientResult::StreamNames(vec![name])
    );
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_waits_is_woken_by_a_chunk() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "wait", Config::default()).await;
    let read = StreamsGetChunksInput {
        run_id: RunId("wrun_1".into()),
        name: "out".into(),
        wait: Some(workflow_sdk_rs_protocol::time::Millis(30_000)),
        ..Default::default()
    };
    let waiting = tokio::spawn({
        let world = world.clone();
        async move {
            let started = std::time::Instant::now();
            let page = world
                .client_call(Timestamp(0), ClientCall::StreamsGetChunks(read))
                .await
                .unwrap();
            (page, started.elapsed())
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    world
        .call(
            Timestamp(0),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id: RunId("wrun_1".into()),
                name: "out".into(),
                chunks: vec![b"hi".to_vec().into()],
            }),
        )
        .await
        .unwrap();
    let (page, waited) = waiting.await.unwrap();
    let ClientResult::StreamChunks(page) = page else {
        panic!("{page:?}");
    };
    assert_eq!(page.data.len(), 1);
    assert!(waited < std::time::Duration::from_secs(20), "{waited:?}");
    drop_storage(world).await;
}

/// Every read answers what [`read_by_scanning`] answers, on streams of
/// world-postgres's rows and this World's: from any index, back from the
/// end, after any cursor, going on from the page before, with rows after
/// the stream's end, and once the run's data or the run is deleted.
#[tokio::test(flavor = "multi_thread")]
async fn reads_answer_what_a_scan_of_the_whole_stream_does() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "pages", Config::default()).await;
    let db = &world.db;
    let mut random = Random(0x5eed);
    for case in 0..60 {
        let name = format!("stream-{case}");
        let mut writer = JsWriter::new(&mut random);
        let mut reads = vec![StreamsGetChunksInput {
            name: name.clone(),
            ..Default::default()
        }];
        for step in 0..40 {
            match random.below(12) {
                // Rows of world-postgres, which can follow the stream's end.
                0..=2 => {
                    let rows: Vec<_> = (0..random.below(9))
                        .map(|_| (writer.id(&mut random), random.below(12) == 0))
                        .collect();
                    insert(db, &name, &rows).await;
                }
                3 => {
                    let before = rows(db, &name).await;
                    let chunks = vec![b"rust".to_vec().into(); 1 + random.below(3) as usize];
                    let close = random.below(12) == 0;
                    let written = append(db, "wrun_1", &name, &chunks, close, None).await;
                    assert!(written.is_ok());
                    let ended = before.iter().any(|(_, eof)| *eof);
                    let added = if ended {
                        0
                    } else {
                        chunks.len() + usize::from(close)
                    };
                    let after = rows(db, &name).await;
                    assert_eq!(after.len(), before.len() + added, "case {case} step {step}");
                    assert!(after.starts_with(&before));
                    writer.after(after.last());
                }
                4 if step > 30 => {
                    // The run's data is deleted, or the run is.
                    execute(
                        db,
                        &format!(
                            "DELETE FROM workflow.workflow_stream_chunks WHERE stream_id = '{name}'"
                        ),
                    )
                    .await;
                    if random.below(2) == 0 {
                        insert(db, &name, &[(writer.id(&mut random), true)]).await;
                    }
                    for input in &reads {
                        compare(db, input, &format!("case {case}, deleted")).await;
                    }
                    break;
                }
                _ => {}
            }
            let limit = [None, Some(1), Some(2), Some(5)][random.below(4) as usize];
            let mut input = StreamsGetChunksInput {
                name: name.clone(),
                limit,
                ..Default::default()
            };
            match random.below(4) {
                0 => input.start_index = Some(random.below(40) as i64),
                1 => input.start_index = Some(-(random.below(20) as i64)),
                2 => {
                    // A cursor after any row, whose index can be wrong.
                    let ids = rows(db, &name).await;
                    let id = match ids.len() {
                        0 => writer.id(&mut random),
                        len => ids[random.below(len as u64) as usize].0.clone(),
                    };
                    input.cursor =
                        Some(STANDARD.encode(
                            serde_json::json!({"c": id, "i": random.below(30)}).to_string(),
                        ));
                }
                // Goes on from a page read before, as a reader does.
                _ => input = reads[random.below(reads.len() as u64) as usize].clone(),
            }
            let page = compare(db, &input, &format!("case {case} step {step}")).await;
            if !page.done {
                input.start_index = match (&page.cursor, page.data.last()) {
                    (Some(_), _) => None,
                    (None, Some(last)) => Some(last.index as i64 + 1),
                    (None, None) => input.start_index,
                };
                if page.cursor.is_some() || !page.data.is_empty() {
                    input.cursor = page.cursor;
                }
            }
            reads.push(input);
        }
    }
    drop_storage(world).await;
}

/// The page a reader goes on with holds as many chunks as fit its limits, at
/// least a default page's, and the pages of a stream hold its chunks once.
#[tokio::test(flavor = "multi_thread")]
async fn following_pages_hold_the_chunks_that_fit() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "following", Config::default()).await;
    let db = &world.db;
    let bytes = FOLLOWING_PAGE_BYTES as usize;
    let default = CHUNKS_PAGE_LIMIT as usize;
    let most = FOLLOWING_PAGE_LIMIT as usize;
    // The first 100 chunks take `fill` bytes, which the 101st completes.
    let fill = default * 1000;
    let sizes: [Vec<usize>; 12] = [
        vec![],
        vec![1; default],
        vec![1; most - 1],
        vec![1; most],
        vec![1; most + 1],
        vec![1; 2500],
        vec![bytes / most; 2 * most],
        vec![bytes / most + 1; 2 * most],
        vec![20_000; 350],
        // Large chunks after small ones.
        [vec![1; default + 50], vec![700_000; 5], vec![1; 20]].concat(),
        // A page of exactly the most bytes, and one byte more.
        [vec![1000; default], vec![bytes - fill, 0, 1, 1]].concat(),
        [vec![1000; default], vec![bytes - fill + 1, 1]].concat(),
    ];
    for (case, sizes) in sizes.iter().enumerate() {
        for close in [false, true] {
            let name = format!("following-{case}-{close}");
            let stored: Vec<Vec<u8>> = sizes
                .iter()
                .enumerate()
                .map(|(index, size)| vec![index as u8; *size])
                .collect();
            for chunks in stored.chunks(500) {
                let chunks: Vec<_> = chunks.iter().cloned().map(Into::into).collect();
                let written = append(db, "wrun_1", &name, &chunks, false, None).await;
                assert!(written.is_ok());
            }
            if close {
                let closed = append(db, "wrun_1", &name, &[], true, None).await;
                assert!(closed.is_ok());
            }
            for forget in [false, true] {
                let mut input = StreamsGetChunksInput {
                    name: name.clone(),
                    ..Default::default()
                };
                let mut next = 0;
                loop {
                    if forget {
                        // The page then finds its place by a walk.
                        db.places.0.lock().unwrap().places.clear();
                    }
                    let Ok(page) = read(db, &input, PageSize::FOLLOWING).await else {
                        panic!("{name}: {input:?} failed");
                    };
                    let mut end = next;
                    let mut taken = 0;
                    while end < sizes.len()
                        && end - next < most
                        && (end - next < default || taken + sizes[end] <= bytes)
                    {
                        taken += sizes[end];
                        end += 1;
                    }
                    assert_eq!(page.data.len(), end - next, "{name} from {next}");
                    for (chunk, index) in page.data.iter().zip(next..) {
                        assert_eq!(chunk.index, index as u64);
                        assert!(chunk.data.as_bytes() == stored[index], "{name}: {index}");
                    }
                    assert_eq!(page.has_more, end < sizes.len(), "{name} from {next}");
                    assert_eq!(page.cursor.is_some(), page.has_more);
                    assert_eq!(page.done, close && !page.has_more);
                    next = end;
                    if !page.has_more {
                        break;
                    }
                    input.cursor = page.cursor;
                }
                assert_eq!(next, sizes.len());
            }
        }
    }
    drop_storage(world).await;
}

/// A row stored before a place that reads and writes go on from, which a
/// writer that doesn't take the stream's lock can store, is taken into
/// account once the place is too old.
#[tokio::test(flavor = "multi_thread")]
async fn rows_stored_out_of_order_are_found_after_a_moment() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "late", Config::default()).await;
    let db = &world.db;
    let id = |n: u32| format!("chnk_01JQ8Z5K3M4N5P6Q7R8S9T{n:04}");
    for (name, eof) in [("late-chunk", false), ("late-end", true)] {
        insert(
            db,
            name,
            &[(id(10), false), (id(20), false), (id(30), false)],
        )
        .await;
        let from = |start_index| StreamsGetChunksInput {
            name: name.into(),
            start_index: Some(start_index),
            limit: Some(1),
            ..Default::default()
        };
        let first = compare(db, &from(0), name).await;
        let after = StreamsGetChunksInput {
            cursor: first.cursor,
            ..from(0)
        };
        compare(db, &from(2), name).await;
        compare(db, &from(3), name).await;
        assert!(
            append(db, "wrun_1", name, &[b"x".to_vec().into()], false, None)
                .await
                .is_ok()
        );
        insert(db, name, &[(id(5), eof)]).await;
        tokio::time::sleep(PLACE_AGE).await;
        for input in [
            after,
            from(0),
            from(1),
            from(2),
            from(3),
            from(4),
            from(5),
            from(-2),
        ] {
            compare(db, &input, name).await;
        }
        let before = rows(db, name).await.len();
        assert!(
            append(db, "wrun_1", name, &[b"y".to_vec().into()], false, None)
                .await
                .is_ok()
        );
        assert_eq!(rows(db, name).await.len(), before + usize::from(!eof));
    }
    drop_storage(world).await;
}

/// Readers that go on page by page while several writers append and one
/// closes the stream read each chunk once, in order, and see the end only
/// with every chunk before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_see_the_end_after_every_chunk_of_concurrent_writers() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "races", Config::default()).await;
    for round in 0..8 {
        let name = format!("stream-{round}");
        let readers: Vec<_> = (0..4)
            .map(|reader| {
                let (world, name) = (world.clone(), name.clone());
                tokio::spawn(async move {
                    let mut chunks = Vec::new();
                    let mut input = StreamsGetChunksInput {
                        name,
                        start_index: Some(0),
                        limit: Some(1 + reader * 3),
                        wait: Some(workflow_sdk_rs_protocol::time::Millis(5_000)),
                        ..Default::default()
                    };
                    loop {
                        let page = match world
                            .client_call(Timestamp(0), ClientCall::StreamsGetChunks(input.clone()))
                            .await
                        {
                            Ok(ClientResult::StreamChunks(page)) => page,
                            other => panic!("{other:?}"),
                        };
                        for chunk in page.data {
                            assert_eq!(chunk.index, chunks.len() as u64);
                            chunks.push(chunk.data);
                        }
                        if page.done {
                            return chunks;
                        }
                        input.start_index = Some(chunks.len() as i64);
                        input.cursor = page.cursor;
                    }
                })
            })
            .collect();
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let (world, name) = (world.clone(), name.clone());
                tokio::spawn(async move {
                    for chunk in 0..15 {
                        let data = format!("{writer}-{chunk}").into_bytes();
                        let close = writer == 0 && chunk == 14;
                        let written =
                            append(&world.db, "wrun_1", &name, &[data.into()], close, None).await;
                        assert!(written.is_ok());
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.await.unwrap();
        }
        let input = StreamsGetChunksInput {
            name: name.clone(),
            limit: Some(1000),
            ..Default::default()
        };
        let stored = read_by_scanning(&world.db, &input).await;
        assert!(stored.done && stored.data.len() >= 15);
        let stored: Vec<_> = stored.data.into_iter().map(|chunk| chunk.data).collect();
        for reader in readers {
            assert!(reader.await.unwrap() == stored);
        }
    }
    drop_storage(world).await;
}

/// Reads a page and asserts it is the one a scan answers.
async fn compare(db: &Db, input: &StreamsGetChunksInput, context: &str) -> StreamChunksResponse {
    let expected = read_by_scanning(db, input).await;
    let Ok(page) = read(db, input, PageSize::asked(input)).await else {
        panic!("{context}: {input:?} failed");
    };
    assert_eq!(page, expected, "{context}: {input:?}");
    page
}

/// `streams.getChunks` by its definition: the chunks before the stream's
/// first end, of which the read skips those before its start.
async fn read_by_scanning(db: &Db, input: &StreamsGetChunksInput) -> StreamChunksResponse {
    let limit = input.limit.unwrap_or(CHUNKS_PAGE_LIMIT) as usize;
    let cursor: Option<serde_json::Value> = input
        .cursor
        .as_ref()
        .map(|cursor| serde_json::from_slice(&STANDARD.decode(cursor).unwrap()).unwrap());
    let mut sql = db.sql();
    sql.push("SELECT id, data, eof FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(&input.name)
        .push(" ORDER BY id");
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_all(&db.pool)
        .await
        .unwrap();
    let end = rows.iter().position(|row| row.get::<bool, _>("eof"));
    let chunks: Vec<(String, Vec<u8>)> = rows[..end.unwrap_or(rows.len())]
        .iter()
        .map(|row| (row.get("id"), row.get("data")))
        .collect();
    let (skip, base) = match (&cursor, input.start_index.unwrap_or(0)) {
        (Some(cursor), _) => {
            let after = cursor["c"].as_str().unwrap();
            let skip = chunks.iter().take_while(|(id, _)| id.as_str() <= after);
            (skip.count(), cursor["i"].as_u64().unwrap() as usize)
        }
        (None, start) if start < 0 => {
            let start = chunks.len().saturating_sub(start.unsigned_abs() as usize);
            (start, start)
        }
        (None, start) => (start as usize, start as usize),
    };
    let left = chunks.get(skip..).unwrap_or_default();
    let page = &left[..left.len().min(limit)];
    let has_more = left.len() > limit;
    StreamChunksResponse {
        data: page
            .iter()
            .enumerate()
            .map(|(index, (_, data))| StreamChunk {
                index: (base + index) as u64,
                data: data.clone().into(),
            })
            .collect(),
        cursor: has_more.then(|| {
            let next = serde_json::json!({"c": page[limit - 1].0, "i": base + limit});
            STANDARD.encode(next.to_string())
        }),
        has_more,
        done: end.is_some() && !has_more,
    }
}

/// A stream's rows: their IDs, and whether each is an end.
async fn rows(db: &Db, name: &str) -> Vec<(String, bool)> {
    let mut sql = db.sql();
    sql.push("SELECT id, eof FROM workflow.workflow_stream_chunks WHERE stream_id = ")
        .text(name)
        .push(" ORDER BY id");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .fetch_all(&db.pool)
        .await
        .unwrap()
        .iter()
        .map(|row| (row.get("id"), row.get("eof")))
        .collect()
}

/// Stores rows as world-postgres does, whatever the stream holds. A chunk's
/// data is its ID.
async fn insert(db: &Db, name: &str, rows: &[(String, bool)]) {
    for (id, eof) in rows {
        let data = if *eof { "" } else { id };
        execute(db, &format!("INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ('{id}', '{name}', 'wrun_1', '{data}'::bytea, {eof})")).await;
    }
}

async fn execute(db: &Db, statement: &str) {
    let mut sql = db.sql();
    sql.push(statement);
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
        .execute(&db.pool)
        .await
        .unwrap();
}

/// Crockford's base32, which ULIDs are written in.
const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// The chunk IDs of a world-postgres writer: ULIDs whose random part goes
/// up by one within a millisecond.
struct JsWriter {
    millis: u64,
    random: u128,
}

impl JsWriter {
    fn new(random: &mut Random) -> Self {
        JsWriter {
            millis: 1_742_984_105_076,
            random: u128::from(random.next()),
        }
    }

    fn id(&mut self, random: &mut Random) -> String {
        if random.below(3) == 0 {
            self.millis += 1 + random.below(50);
            self.random = u128::from(random.next()) << 15 | u128::from(random.below(1 << 15));
        } else {
            self.random += 1;
        }
        let digits: String = (0..26)
            .rev()
            .map(|digit| {
                let value = u128::from(self.millis) << 80 | self.random;
                ALPHABET[(value >> (digit * 5) & 31) as usize] as char
            })
            .collect();
        format!("chnk_{digits}")
    }

    /// Goes on after `last`, as a world-postgres writer does when the
    /// stream's last row is ahead of its clock.
    fn after(&mut self, last: Option<&(String, bool)>) {
        let Some((id, _)) = last else { return };
        let value = id[5..].bytes().fold(0u128, |value, digit| {
            let position = ALPHABET.iter().position(|c| *c == digit);
            value << 5 | position.unwrap() as u128
        });
        self.millis = (value >> 80) as u64;
        self.random = value & ((1 << 80) - 1);
    }
}

/// A xorshift generator, so a failure repeats.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}
