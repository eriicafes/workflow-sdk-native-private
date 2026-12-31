//! A stream's reader reads every chunk once and in order however many pages
//! it takes, on the Local World and on the Postgres World of the database
//! `DATABASE_URL` names, which is skipped when it names none.

#![cfg(all(feature = "local", not(feature = "client")))]

use std::sync::Arc;
use std::time::Duration;

use workflow::stream::{ReadOptions, StreamReader};
use workflow::worlds::local::LocalWorld;
use workflow::worlds::{
    BoxFuture, Executor, QueueHandlerResult, QueueMeta, QueuePayload, Runtime, StreamsCloseInput,
    StreamsGetChunksInput, World,
};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::world::StreamsWriteMultiInput;

const RUN: &str = "wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV";

/// Lengths around the edges of a default page of 100 chunks, of one of
/// 1,000 and of the two after each other.
const LENGTHS: [usize; 10] = [0, 1, 99, 100, 101, 1000, 1001, 1100, 1101, 2500];

#[tokio::test(flavor = "multi_thread")]
async fn local_streams_read_as_their_default_pages_do() {
    let world: Arc<dyn World> = Arc::new(LocalWorld::open_temp(Idle));
    reads_as_default_pages(&world).await;
    follows_a_live_stream(&world).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn postgres_streams_read_as_their_default_pages_do() {
    use workflow::worlds::postgres::{Config, PostgresWorld};

    let url = std::env::var("DATABASE_URL").ok();
    let Some(url) = url.filter(|url| !url.trim().is_empty()) else {
        eprintln!("DATABASE_URL is not set: skipping the Postgres World's streams");
        return;
    };
    let id = std::process::id();
    let (schema, jobs) = (
        format!("wt_{id}_stream_pages"),
        format!("gw_{id}_stream_pages"),
    );
    let config = Config {
        connection_string: Some(url),
        schema: Some(schema.clone()),
        graphile_schema: Some(jobs.clone()),
        skip_workers: true,
        executor: Some(Arc::new(Idle)),
        ..Config::default()
    };
    let world = PostgresWorld::open(config).await.unwrap();
    let pool = world.pool().clone();
    let world: Arc<dyn World> = Arc::new(world);
    reads_as_default_pages(&world).await;
    follows_a_live_stream(&world).await;
    let drop =
        format!("DROP SCHEMA \"{schema}\" CASCADE; DROP SCHEMA IF EXISTS \"{jobs}\" CASCADE");
    sqlx::raw_sql(sqlx::AssertSqlSafe(drop))
        .execute(&pool)
        .await
        .unwrap();
}

/// Reads closed streams from positive, zero and negative indexes, and
/// compares each with its pages of the default size.
async fn reads_as_default_pages(world: &Arc<dyn World>) {
    for length in LENGTHS {
        let namespace = format!("closed-{length}");
        let name = reader(world, &namespace, 0).await.name().to_owned();
        // Every 300th chunk is large, so pages also end by their size.
        write(world, &name, 0..length, |index| {
            if index % 300 == 299 { 600_000 } else { 8 }
        })
        .await;
        close(world, &name).await;
        let edges = [0, 1, 99, 100, 101, 1000, 2400, 2499, 2500, 3000];
        for start in edges.into_iter().flat_map(|edge: i64| [edge, -edge]) {
            let expected = default_pages(world, &name, start).await;
            let first = match usize::try_from(start) {
                Ok(start) => start.min(length),
                Err(_) => length.saturating_sub(start.unsigned_abs() as usize),
            };
            assert_eq!(expected.len(), length - first, "{length} from {start}");
            let mut reader = reader(world, &namespace, start).await;
            for (offset, chunk) in expected.iter().enumerate() {
                let read = reader.next_chunk().await.unwrap().unwrap();
                assert_eq!(read.index, (first + offset) as u64);
                assert!(
                    (read.index, frame(&read.value)) == *chunk,
                    "{length} from {start}: chunk {}",
                    read.index
                );
            }
            assert_eq!(reader.next_chunk().await.unwrap(), None);
        }
    }
}

/// Reads a stream of several pages while chunks are written and until it is
/// closed.
async fn follows_a_live_stream(world: &Arc<dyn World>) {
    let mut reader = reader(world, "live", 0).await;
    let name = reader.name().to_owned();
    write(world, &name, 0..2500, |_| 8).await;
    let reading = tokio::spawn(async move {
        let mut read = Vec::new();
        while let Some(chunk) = reader.next_chunk().await.unwrap() {
            read.push((chunk.index, chunk.value));
        }
        read
    });
    let mut next = 2500;
    for count in [1, 1, 1, 150, 1, 1200, 1, 1] {
        tokio::time::sleep(Duration::from_millis(20)).await;
        write(world, &name, next..next + count, |_| 8).await;
        next += count;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!reading.is_finished());
    close(world, &name).await;
    let read = tokio::time::timeout(Duration::from_secs(30), reading)
        .await
        .expect("the reader ends with the stream")
        .unwrap();
    let expected: Vec<_> = (0..next)
        .map(|index| (index as u64, value(index, 8)))
        .collect();
    assert!(read == expected);
}

/// Executes nothing: the tests write the streams themselves.
struct Idle;

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        Box::pin(std::future::pending())
    }
}

async fn reader(world: &Arc<dyn World>, namespace: &str, start: i64) -> StreamReader<String> {
    let options = ReadOptions::new().namespace(namespace).start_index(start);
    workflow::with_world(world.clone(), async {
        let run = workflow::get_run::<String>(RUN).unwrap();
        run.get_readable(options).unwrap()
    })
    .await
}

/// The chunks of a closed stream, in pages of the World's default size.
async fn default_pages(world: &Arc<dyn World>, name: &str, start: i64) -> Vec<(u64, Vec<u8>)> {
    let mut chunks = Vec::new();
    let mut input = StreamsGetChunksInput {
        run_id: RunId(RUN.to_owned()),
        name: name.to_owned(),
        start_index: Some(start),
        ..Default::default()
    };
    loop {
        let page = world.streams().get_chunks(input.clone()).await.unwrap();
        assert!(page.data.len() <= 100);
        chunks.extend(
            page.data
                .into_iter()
                .map(|chunk| (chunk.index, chunk.data.as_bytes().to_vec())),
        );
        if !page.has_more {
            assert!(page.done);
            return chunks;
        }
        input.start_index = None;
        input.cursor = page.cursor;
    }
}

async fn write(
    world: &Arc<dyn World>,
    name: &str,
    indexes: std::ops::Range<usize>,
    size: impl Fn(usize) -> usize,
) {
    if indexes.is_empty() {
        return;
    }
    let input = StreamsWriteMultiInput {
        run_id: RunId(RUN.to_owned()),
        name: name.to_owned(),
        chunks: indexes
            .map(|index| Payload::from(frame(&value(index, size(index)))))
            .collect(),
    };
    world.streams().write_multi(input).await.unwrap();
}

async fn close(world: &Arc<dyn World>, name: &str) {
    let input = StreamsCloseInput {
        run_id: RunId(RUN.to_owned()),
        name: name.to_owned(),
    };
    world.streams().close(input).await.unwrap();
}

/// The chunk at `index`: its index behind `size` zeros.
fn value(index: usize, size: usize) -> String {
    "0".repeat(size) + &index.to_string()
}

/// A chunk of one string, as a stream's writer frames it.
fn frame(value: &str) -> Vec<u8> {
    let payload = format!("devl[\"{value}\"]");
    let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(payload.as_bytes());
    frame
}
