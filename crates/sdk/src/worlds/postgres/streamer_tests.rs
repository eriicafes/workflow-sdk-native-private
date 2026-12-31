//! The storage's streams.

use std::time::Duration;

use sqlx::Row;
use workflow_sdk_rs_protocol::client::{
    ClientCall, ClientResult, StreamInfoResponse, StreamsCloseInput, StreamsGetChunksInput,
    StreamsGetInfoInput, StreamsListInput,
};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{StreamsWriteMultiInput, WorldCall};

use crate::worlds::postgres::Config;
use crate::worlds::postgres::retention::{delete_run_sql, purge_run_sql};
use crate::worlds::postgres::schema::ident;
use crate::worlds::postgres::store::Session;
use crate::worlds::postgres::streamer::{Append, append, append_in};
use crate::worlds::postgres::testing::{database_url, drop_storage, open};
use crate::worlds::postgres::world::Storage;
use crate::worlds::streamer::WriterPosition;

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

/// What a deletion deletes.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Deletion {
    /// The run's data.
    Data,
    /// The run, with its rows.
    Run,
}

impl Deletion {
    fn sql(self, world: &Storage, run_id: &str) -> String {
        let mut sql = world.db.sql();
        match self {
            Deletion::Data => {
                purge_run_sql(&mut sql, run_id);
                sql.push("UPDATE workflow.workflow_runs SET expired_at = now() WHERE id = ")
                    .text(run_id)
                    .push(";\n");
            }
            Deletion::Run => delete_run_sql(&mut sql, run_id),
        }
        sql.push("SELECT 1");
        sql.into_string()
    }
}

/// A deletion that a stream write holds up deletes what that write stores.
#[tokio::test(flavor = "multi_thread")]
async fn a_deletion_that_waits_for_a_stream_write_deletes_its_chunks() {
    for deletion in [Deletion::Data, Deletion::Run] {
        let Some((world, run_id, name)) = world_with_run().await else {
            return;
        };
        let mut writer = Session::new(&world.db.pool).await.ok().unwrap();
        let chunks = [b"late".to_vec().into()];
        let append = append_in(
            &world.db,
            &mut writer,
            &run_id,
            &name,
            &chunks,
            false,
            Some(POSITION),
        );
        let Ok(Append::Commit(sql)) = append.await else {
            panic!("{deletion:?}: the write was refused");
        };

        let deleting = Session::new(&world.db.pool).await.ok().unwrap();
        let deletion_sql = deletion.sql(&world, &run_id);
        let deleting = tokio::spawn(async move { deleting.commit(&deletion_sql).await });
        waiting(&world).await;
        writer.commit(&sql).await.unwrap();
        deleting.await.unwrap().unwrap();

        assert_eq!(left(&world, &run_id).await, (0, 0), "{deletion:?}");
        drop_storage(world).await;
    }
}

/// A stream write that waits for a deletion stores nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_write_that_waits_for_a_deletion_is_dropped() {
    for deletion in [Deletion::Data, Deletion::Run] {
        for eof in [false, true] {
            let Some((world, run_id, name)) = world_with_run().await else {
                return;
            };
            let mut deleting = Session::new(&world.db.pool).await.ok().unwrap();
            deleting.run(&deletion.sql(&world, &run_id)).await.unwrap();
            let writing = tokio::spawn({
                let (world, run_id) = (world.clone(), run_id.clone());
                async move {
                    let chunks = [b"late".to_vec().into()];
                    append(&world.db, &run_id, &name, &chunks, eof, Some(POSITION))
                        .await
                        .ok()
                }
            });
            waiting(&world).await;
            deleting.commit("SELECT 1").await.unwrap();
            assert_eq!(writing.await.unwrap(), Some(false));

            assert_eq!(left(&world, &run_id).await, (0, 0), "{deletion:?} {eof}");
            drop_storage(world).await;
        }
    }
}

const POSITION: WriterPosition<'static> = WriterPosition {
    writer_id: "wrtr_1",
    chunk_seq: 0,
};

/// Storage with a run, and the name of a stream of it.
async fn world_with_run() -> Option<(Storage, String, String)> {
    let world = open(&database_url()?, "purge", Config::default()).await;
    let run_id = format!("wrun_{}", crate::client::ulid());
    let call: WorldCall = serde_json::from_value(serde_json::json!({
        "method": "events.create",
        "input": {
            "runId": run_id,
            "event": {
                "eventType": "run_created",
                "specVersion": 9,
                "data": {"deploymentId": "d", "workflowName": "w", "input": "AQID"},
            },
            "options": {},
        },
    }))
    .unwrap();
    let now = time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
    world.call(Timestamp(now as i64), call).await.unwrap();
    let name = format!("{run_id}-out");
    Some((world, run_id, name))
}

/// Waits until a statement on the storage's schema waits for a lock.
async fn waiting(world: &Storage) {
    let sql = format!(
        "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%{}%'",
        world.db.schema
    );
    for _ in 0..500 {
        if count(world, &sql).await > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing waited");
}

/// How many of a run's chunks with data, and of its stream writers, are
/// stored.
async fn left(world: &Storage, run_id: &str) -> (i64, i64) {
    let schema = ident(&world.db.schema);
    let chunks = format!(
        "SELECT count(*) FROM {schema}.workflow_stream_chunks WHERE run_id = '{run_id}' AND data <> ''"
    );
    let writers =
        format!("SELECT count(*) FROM {schema}.workflow_stream_writers WHERE run_id = '{run_id}'");
    (count(world, &chunks).await, count(world, &writers).await)
}

async fn count(world: &Storage, sql: &str) -> i64 {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_one(&world.db.pool)
        .await
        .unwrap()
        .get(0)
}
