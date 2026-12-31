//! The storage's streams.

use workflow_sdk_rs_protocol::client::{
    ClientCall, ClientResult, StreamInfoResponse, StreamsCloseInput, StreamsGetChunksInput,
    StreamsGetInfoInput, StreamsListInput,
};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{StreamsWriteMultiInput, WorldCall};

use crate::worlds::postgres::Config;
use crate::worlds::postgres::testing::{database_url, drop_storage, open};

/// A stream's name is kept as it is, though it holds the text that names the
/// World's schema.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_named_as_the_schema_ends() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "named", Config::default()).await;
    let run_id = RunId("wrun_1".into());
    let name = "workflow.log".to_owned();
    let close = StreamsCloseInput {
        run_id: run_id.clone(),
        name: name.clone(),
    };
    let info = StreamsGetInfoInput {
        run_id: run_id.clone(),
        name: name.clone(),
    };
    let chunks = StreamsGetChunksInput {
        run_id,
        name,
        ..Default::default()
    };
    let mut ended = Vec::new();
    for call in [
        ClientCall::StreamsClose(close),
        ClientCall::StreamsGetInfo(info),
        ClientCall::StreamsGetChunks(chunks),
    ] {
        match world.client_call(Timestamp(0), call).await.unwrap() {
            ClientResult::StreamInfo(info) => ended.push(info.done),
            ClientResult::StreamChunks(page) => ended.push(page.done),
            _ => {}
        }
    }
    assert_eq!(ended, [true, true]);
    drop_storage(world).await;
}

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
