//! Stream readers whose reads fail part way.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{
    BoxFuture, Events, Hooks, Queue, QueueInput, QueueResult, Runs, Steps, Storage,
    StreamChunksResponse, StreamInfoResponse, Streamer, Streams, StreamsCloseInput,
    StreamsGetChunksInput, StreamsGetInfoInput, StreamsListInput, StreamsWriteMultiInput, World,
    WorldCapabilities, WorldError, WorldErrorCode, world_error,
};
use workflow::{Error, ReadOptions, Registry, step, workflow};

/// More chunks than two pages hold.
const COUNT: u32 = 250;

#[step]
async fn write() -> Result<(), Error> {
    let numbers = workflow::stream::writer("").await?;
    for n in 0..COUNT {
        numbers.write_value(&n).await?;
        // Each value is a chunk.
        numbers.flush().await?;
    }
    numbers.close().await
}

#[workflow]
async fn writes() -> Result<(), Error> {
    write().await
}

/// A read that fails goes on after the last chunk it delivered.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_goes_on_after_failed_reads() {
    let (world, id) = world().await;
    // The read after the first page fails until its last try.
    let cut = world.cut(|read| (1..=50).contains(&read), lost);
    let read = numbers(&cut, &id, 0).await.unwrap();
    assert_eq!(read, (0..COUNT).collect::<Vec<_>>());
    // A page of chunks starts the count again.
    let cut = world.cut(|read| read < 40 || (41..90).contains(&read), lost);
    let read = numbers(&cut, &id, 3).await.unwrap();
    assert_eq!(read, (3..COUNT).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_gives_up_after_50_failed_reads() {
    let (world, id) = world().await;
    let cut = world.cut(|read| read > 0, lost);
    let error = numbers(&cut, &id, 0).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("exceeded maximum reconnection attempts (50)"),
        "{error}"
    );
    assert_eq!(cut.reads.load(Ordering::SeqCst), 52);
}

/// Reads that trying again can't help, or whose place isn't known, fail at
/// once.
#[tokio::test(flavor = "multi_thread")]
async fn other_failed_reads_fail_the_reader() {
    let (world, id) = world().await;
    // An expired stream, by its error's name or its World's sentinel.
    let named = || WorldError {
        name: Some("StreamExpiredError".into()),
        ..world_error(WorldErrorCode::NotFound, "expired")
    };
    let unnamed = || WorldError {
        sentinel: "stream_expired".into(),
        ..world_error(WorldErrorCode::NotFound, "expired")
    };
    for expired in [named, unnamed] {
        let cut = world.cut(|read| read > 0, expired);
        assert!(numbers(&cut, &id, 0).await.is_err());
        assert_eq!(cut.reads.load(Ordering::SeqCst), 2);
    }

    // The World answered the read that opens the stream.
    let refused = || WorldError {
        status: Some(500),
        ..lost()
    };
    let cut = world.cut(|_| true, refused);
    assert!(numbers(&cut, &id, 0).await.is_err());
    assert_eq!(cut.reads.load(Ordering::SeqCst), 1);

    let cut = world.cut(|read| read > 0, lost);
    assert!(numbers(&cut, &id, -200).await.is_err());
    assert_eq!(cut.reads.load(Ordering::SeqCst), 2);
}

fn lost() -> WorldError {
    world_error(WorldErrorCode::Internal, "connection lost")
}

/// The numbers of the run's stream from a start index.
async fn numbers(world: &Cut, id: &str, start_index: i64) -> Result<Vec<u32>, Error> {
    let options = ReadOptions::new().start_index(start_index);
    let reader = workflow::with_world(world.clone(), async {
        workflow::get_run::<()>(id)?.get_readable::<u32>(options)
    })
    .await?;
    let read = reader.read_all();
    tokio::time::timeout(std::time::Duration::from_secs(20), read)
        .await
        .expect("done in time")
}

/// A World with a run that wrote [`COUNT`] numbers, and the run's ID.
async fn world() -> (Written, String) {
    let world = AppendOnlyWorld::new(Registry::registered());
    let run = workflow::start_on(&world, writes, ()).await.unwrap();
    run.return_value().await.unwrap();
    (Written(Arc::new(world)), run.run_id().to_owned())
}

struct Written(Arc<dyn World>);

impl Written {
    /// The World, where the stream reads that `fails` picks by their number
    /// fail with `error`.
    fn cut(&self, fails: fn(usize) -> bool, error: fn() -> WorldError) -> Cut {
        Cut {
            inner: self.0.clone(),
            fails,
            error,
            reads: Arc::default(),
        }
    }
}

#[derive(Clone)]
struct Cut {
    inner: Arc<dyn World>,
    fails: fn(usize) -> bool,
    error: fn() -> WorldError,
    reads: Arc<AtomicUsize>,
}

impl Streams for Cut {
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>> {
        self.inner.streams().write_multi(input)
    }

    fn close(&self, input: StreamsCloseInput) -> BoxFuture<'_, Result<(), WorldError>> {
        self.inner.streams().close(input)
    }

    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>> {
        if (self.fails)(self.reads.fetch_add(1, Ordering::SeqCst)) {
            return Box::pin(std::future::ready(Err((self.error)())));
        }
        // A page holds no more than the 100 chunks a World's does.
        Box::pin(async move {
            let mut page = self.inner.streams().get_chunks(input).await?;
            if page.data.len() > 100 {
                page.data.truncate(100);
                page.has_more = true;
                page.cursor = None;
            }
            Ok(page)
        })
    }

    fn get_info(
        &self,
        input: StreamsGetInfoInput,
    ) -> BoxFuture<'_, Result<StreamInfoResponse, WorldError>> {
        self.inner.streams().get_info(input)
    }

    fn list(&self, input: StreamsListInput) -> BoxFuture<'_, Result<Vec<String>, WorldError>> {
        self.inner.streams().list(input)
    }
}

impl World for Cut {
    fn capabilities(&self) -> WorldCapabilities {
        self.inner.capabilities()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version()
    }
}

impl Storage for Cut {
    fn runs(&self) -> &dyn Runs {
        self.inner.runs()
    }

    fn steps(&self) -> &dyn Steps {
        self.inner.steps()
    }

    fn events(&self) -> &dyn Events {
        self.inner.events()
    }

    fn hooks(&self) -> &dyn Hooks {
        self.inner.hooks()
    }
}

impl Queue for Cut {
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        self.inner.queue(input)
    }
}

impl Streamer for Cut {
    fn streams(&self) -> &dyn Streams {
        self
    }
}
