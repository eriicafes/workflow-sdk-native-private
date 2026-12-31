//! That each write wakes all who wait on what it changed, in this process
//! and from another, and nobody else.
//!
//! This process's writes don't move the database's data version, so a wait
//! here ends by its signal alone: one whose write reports too little times
//! out.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use workflow_sdk_rs_core::protocol::queue::QueuePayload;
use workflow_sdk_rs_core::protocol::rules::RulesCall;
use workflow_sdk_rs_core::protocol::status::Status;
use workflow_sdk_rs_core::protocol::store::{StoreAnswer, StoreRequest};

use super::super::signals::tests::{contents, differing};
use super::*;
use crate::worlds::{QueueHandlerResult, QueueMeta, StoreTransaction};

#[tokio::test]
async fn an_event_wakes_its_runs_waiters() {
    let world = world();
    let (run, other) = (start(&world).await, start(&world).await);
    let mut feed = feed(&world, &run, 1).await;
    let unrelated = waiter(&world, Subject::Run(other.clone()));

    // Through each of a run's writers: `events.create`,
    // `events.createBatch` and a call session on the Store.
    let mut next = parked(async { feed.next().await.unwrap().unwrap().kind.event_type() });
    dispatch(&world, event(&run, "step_1", step())).await;
    assert_eq!(woken(next).await, EventType::StepCreated);
    next = parked(async { feed.next().await.unwrap().unwrap().kind.event_type() });
    dispatch(
        &world,
        json!({"method": "events.createBatch", "input": {"runId": run, "events": [
            fields("step_2", step()), fields("step_3", step())]}}),
    )
    .await;
    assert_eq!(woken(next).await, EventType::StepCreated);
    assert_eq!(feed.next().await.unwrap().unwrap().correlation_id, "step_3");
    let next = parked(async { feed.next().await.unwrap().unwrap().correlation_id });
    let call: RulesCall = serde_json::from_value(event(&run, "step_4", step())).unwrap();
    crate::worlds::store::call(&world, world.now(), call)
        .await
        .0
        .unwrap();
    assert_eq!(woken(next).await, "step_4");

    let ended = parked(ended(&world, &run));
    end(&world, &run).await;
    assert_eq!(woken(ended).await, Status::Completed);
    assert!(!unrelated.has_changed());
}

/// A forced hook claim also writes the holder's log.
#[tokio::test]
async fn a_write_to_two_runs_wakes_the_waiters_of_both() {
    let world = world();
    let (holder, claimer) = (start(&world).await, start(&world).await);
    let hook = |force| ("hook_created", json!({"token": "tok_1", "force": force}));
    dispatch(&world, event(&holder, "hook_a", hook(false))).await;
    let mut feeds = [
        feed(&world, &holder, 2).await,
        feed(&world, &claimer, 1).await,
    ];
    let [of_holder, of_claimer] = feeds
        .each_mut()
        .map(|feed| parked(async { feed.next().await.unwrap().unwrap().kind.event_type() }));
    dispatch(&world, event(&claimer, "hook_b", hook(true))).await;
    assert_eq!(woken(of_holder).await, EventType::HookDisposed);
    assert_eq!(woken(of_claimer).await, EventType::HookCreated);
}

#[tokio::test]
async fn attributes_set_by_a_client_wake_the_runs_waiters() {
    let world = world();
    let (run, other) = (start(&world).await, start(&world).await);
    let waiters = [&run, &other].map(|run| waiter(&world, Subject::Run(run.clone())));
    client(
        &world,
        json!({"method": "runs.setAttributes", "input": {
            "runId": run, "changes": [{"key": "team", "value": "a"}]}}),
    )
    .await;
    assert_eq!(waiters.map(|waiter| waiter.has_changed()), [true, false]);
}

#[tokio::test]
async fn a_stream_write_wakes_its_readers() {
    let world = world();
    let run = start(&world).await;
    let unrelated = [
        waiter(&world, Subject::Stream("other".into())),
        waiter(&world, Subject::Run(run.clone())),
    ];

    let read = parked(chunks(&world, &run, "out", 0));
    write(&world, &run, "out").await;
    assert_eq!(woken(read).await, (1, false));

    let mut session = world
        .write_session(StreamsCreateWriteSessionInput {
            run_id: RunId(run.clone()),
            name: "out".into(),
            writer_id: "wrtr_1".into(),
        })
        .unwrap();
    let read = parked(chunks(&world, &run, "out", 1));
    session.write(vec![b"b".to_vec().into()]).await.unwrap();
    assert_eq!(woken(read).await, (1, false));

    let read = parked(chunks(&world, &run, "out", 2));
    client(
        &world,
        json!({"method": "streams.close", "input": {"runId": run, "name": "out"}}),
    )
    .await;
    assert_eq!(woken(read).await, (0, true));
    assert_eq!(unrelated.map(|waiter| waiter.has_changed()), [false; 2]);
}

/// Zero retention ends a run's open streams with the run, and deletes its
/// data in the same write.
#[tokio::test]
async fn a_purge_at_a_runs_end_wakes_the_readers_of_its_streams() {
    let world = world();
    let run = start(&world).await;
    for name in ["a", "b"] {
        write(&world, &run, name).await;
    }
    client(
        &world,
        json!({"method": "runs.setAttributes", "input": {
            "runId": run, "changes": [{"key": "$retention", "value": "0"}],
            "allowReservedAttributes": true}}),
    )
    .await;
    let unrelated = waiter(&world, Subject::Stream("c".into()));
    let ended = parked(ended(&world, &run));
    let reads = ["a", "b"].map(|name| parked(chunks(&world, &run, name, 1)));
    end(&world, &run).await;
    assert_eq!(woken(ended).await, Status::Completed);
    for read in reads {
        assert_eq!(woken(read).await, (0, true));
    }
    assert!(!unrelated.has_changed());

    // A stream first written after the purge ends at once.
    let read = parked(chunks(&world, &run, "late", 0));
    write(&world, &run, "late").await;
    assert_eq!(woken(read).await, (0, true));
}

#[tokio::test]
async fn deleting_runs_data_wakes_the_readers_of_their_streams() {
    let world = world();
    let runs = [start(&world).await, start(&world).await];
    for run in &runs {
        write(&world, run, &format!("{run}-out")).await;
        end(&world, run).await;
    }
    let names = runs.clone().map(|run| format!("{run}-out"));
    let reads = [0, 1].map(|n| parked(chunks(&world, &runs[n], &names[n], 1)));
    let waiters = runs.clone().map(|run| waiter(&world, Subject::Run(run)));
    client(
        &world,
        json!({"method": "runs.deleteDataMany", "input": {"runIds": runs}}),
    )
    .await;
    for read in reads {
        assert_eq!(woken(read).await, (0, true));
    }
    assert_eq!(waiters.map(|waiter| waiter.has_changed()), [true; 2]);
}

/// The Local World sets no retention that deletes runs, but serves the
/// write.
#[tokio::test]
async fn deleting_a_run_wakes_its_waiters() {
    let world = world();
    let run = start(&world).await;
    write(&world, &run, "out").await;
    let waited = parked(world.wait_run(wait_input(&run)));
    let stream = waiter(&world, Subject::Stream("out".into()));
    let mut commit = Commit(Some(json!({"commit": {"writes": [
        {"type": "deleteRun", "runId": run}]}})));
    let before = contents(world.data_dir());
    crate::worlds::Store::serve(&world, &mut commit).await;
    assert_eq!(
        differing(&before, &contents(world.data_dir())),
        [Subject::Run(run.clone()), Subject::Stream("out".into())].into()
    );
    assert_eq!(woken(waited).await.unwrap_err().sentinel, "run_not_found");
    assert!(stream.has_changed());
}

/// Reads and refused calls change nothing, so they wake nobody.
#[tokio::test]
async fn what_changes_nothing_wakes_nobody() {
    let world = world();
    let run = start(&world).await;
    write(&world, &run, "out").await;
    let waiters = [
        waiter(&world, Subject::Run(run.clone())),
        waiter(&world, Subject::Stream("out".into())),
    ];
    world.read_run(&RunId(run.clone())).unwrap();
    let refused = ("step_completed", json!({"result": "ZGV2bFsxXQ=="}));
    let call = serde_json::from_value(event(&run, "step_9", refused)).unwrap();
    world.dispatch(call).await.unwrap_err();
    assert_eq!(chunks(&world, &run, "out", 0).await, (1, false));
    assert_eq!(waiters.map(|waiter| waiter.has_changed()), [false; 2]);
}

#[tokio::test]
async fn the_poll_finds_what_another_process_wrote() {
    let world = world();
    let run = start(&world).await;
    // Another connection on the directory, as another process's is.
    let other = LocalWorld::open(Config {
        data_dir: Some(world.data_dir().to_owned()),
        executor: Some(Arc::new(Idle)),
        ..Config::default()
    })
    .unwrap();
    let mut feed = feed(&world, &run, 1).await;
    let next = parked(async { feed.next().await.unwrap().unwrap().kind.event_type() });
    let read = parked(chunks(&world, &run, "out", 0));
    let ended = parked(ended(&world, &run));
    write(&other, &run, "out").await;
    assert_eq!(woken(read).await, (1, false));
    end(&other, &run).await;
    assert_eq!(woken(ended).await, Status::Completed);
    assert_eq!(woken(next).await, EventType::RunCompleted);
}

/// A write between a waiter's read and its wait is not missed.
#[tokio::test]
async fn a_write_after_the_read_ends_the_wait() {
    let world = world();
    let run = start(&world).await;
    let mut waiter = world.inner.signals.subscribe(Subject::Run(run.clone()));
    let version = world.mark(&mut waiter);
    world.read_run(&RunId(run.clone())).unwrap();
    end(&world, &run).await;
    let forever = tokio::time::Instant::now() + Duration::from_secs(86_400);
    woken(Box::pin(world.wait_change(&mut waiter, version, forever))).await;
}

#[tokio::test]
async fn waits_that_end_or_are_dropped_leave_nothing_behind() {
    const WAITERS: usize = 10_000;
    let world = world();
    let run = start(&world).await;
    let signals = world.inner.signals.clone();
    {
        let mut waits = Vec::with_capacity(WAITERS);
        for n in 0..WAITERS {
            waits.push(parked(chunks(&world, &run, &format!("s{n}"), 0)));
        }
        assert_eq!(signals.len(), WAITERS);
        // One of them ends, the others are dropped as they wait.
        write(&world, &run, "s7").await;
        assert_eq!(woken(waits.swap_remove(7)).await, (1, false));
        assert_eq!(signals.len(), WAITERS - 1);
    }
    assert_eq!(signals.len(), 0);

    let mut events = feed(&world, &run, 1).await;
    drop(parked(events.next()));
    let (first, second) = (parked(ended(&world, &run)), parked(ended(&world, &run)));
    assert_eq!(signals.len(), 1);
    drop((events, first));
    end(&world, &run).await;
    assert_eq!(woken(second).await, Status::Completed);
    assert_eq!(signals.len(), 0);
}

type Parked<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Polls a wait once, which must leave it waiting.
fn parked<'a, T>(wait: impl Future<Output = T> + 'a) -> Parked<'a, T> {
    let mut wait: Parked<'a, T> = Box::pin(wait);
    assert!(wait.as_mut().now_or_never().is_none(), "nothing to wait on");
    wait
}

/// The outcome of a wait that something woke.
async fn woken<T>(wait: Parked<'_, T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), wait)
        .await
        .expect("the write didn't wake the wait")
}

/// A marked subscription, to tell whether its subject is signalled.
fn waiter(world: &LocalWorld, subject: Subject) -> Waiter {
    let mut waiter = world.inner.signals.subscribe(subject);
    waiter.mark();
    waiter
}

fn wait_input(run: &str) -> RunsWaitForTerminalStatusInput {
    RunsWaitForTerminalStatusInput {
        run_id: RunId(run.to_owned()),
        timeout: Duration::from_secs(3_600),
        resolve_data: Default::default(),
    }
}

/// Waits for the run's end, as `return_value` does.
async fn ended(world: &LocalWorld, run: &str) -> Status {
    world.wait_run(wait_input(run)).await.unwrap().status
}

/// A live feed of the run's events after a slot.
async fn feed(world: &LocalWorld, run: &str, after_slot: u64) -> EventFeed {
    let input = EventsSubscribeInput {
        run_id: RunId(run.to_owned()),
        after_slot,
    };
    world.subscribe_events(input).await.unwrap().unwrap()
}

/// Long-polls a stream from a chunk on: how many it reads, and whether the
/// stream has ended.
fn chunks(
    world: &LocalWorld,
    run: &str,
    name: &str,
    start: i64,
) -> impl Future<Output = (usize, bool)> + use<> {
    let (world, run, name) = (world.clone(), run.to_owned(), name.to_owned());
    async move {
        let call = json!({"method": "streams.getChunks", "input": {
            "runId": run, "name": name, "startIndex": start, "wait": 30_000}});
        match client(&world, call).await {
            ClientResult::StreamChunks(page) => (page.data.len(), page.done),
            other => panic!("{other:?}"),
        }
    }
}

async fn write(world: &LocalWorld, run: &str, name: &str) {
    let call = json!({"method": "streams.writeMulti", "input": {
        "runId": run, "name": name, "chunks": ["YQ=="]}});
    dispatch(world, call).await;
}

/// Creates a run.
async fn start(world: &LocalWorld) -> String {
    let run = format!("wrun_{}", crate::client::ulid());
    let data = json!({"workflowName": "order", "deploymentId": "dpl_1",
        "input": "ZGV2bFtbMV0sMTAwXQ=="});
    dispatch(world, event(&run, "", ("run_created", data))).await;
    run
}

async fn end(world: &LocalWorld, run: &str) {
    let completed = ("run_completed", json!({"output": "ZGV2bFs3XQ=="}));
    dispatch(world, event(run, "", completed)).await;
}

fn step() -> (&'static str, Value) {
    let data = json!({"stepName": "charge", "input": "ZGV2bFtbMV0sMTAwXQ=="});
    ("step_created", data)
}

/// An `events.create` call.
fn event(run: &str, correlation_id: &str, event: (&str, Value)) -> Value {
    json!({"method": "events.create", "input": {
        "runId": run, "event": fields(correlation_id, event), "options": {}}})
}

fn fields(correlation_id: &str, (event_type, data): (&str, Value)) -> Value {
    let mut fields = json!({"eventType": event_type, "specVersion": 11, "data": data});
    if !correlation_id.is_empty() {
        fields["correlationId"] = correlation_id.into();
    }
    fields
}

async fn dispatch(world: &LocalWorld, call: Value) -> WorldResult {
    let call = serde_json::from_value(call).unwrap();
    world.dispatch(call).await.unwrap()
}

async fn client(world: &LocalWorld, call: Value) -> ClientResult {
    let call = serde_json::from_value(call).unwrap();
    world.dispatch_client(call).await.unwrap()
}

fn world() -> LocalWorld {
    LocalWorld::open_temp(Idle)
}

/// Executes nothing, so the tests make every write.
struct Idle;

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        Box::pin(std::future::pending())
    }
}

/// A Store transaction of one commit.
struct Commit(Option<Value>);

impl StoreTransaction for Commit {
    fn request(&mut self) -> Option<StoreRequest> {
        let commit = self.0.take()?["commit"].take();
        Some(StoreRequest::Commit {
            commit: serde_json::from_value(commit).unwrap(),
        })
    }

    fn answer(&mut self, answer: StoreAnswer) {
        assert_eq!(answer, StoreAnswer::Committed);
    }
}
