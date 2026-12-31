# Workflow SDK for Rust

Durable workflows and steps in Rust, on the Workflow SDK's native core. Runs
are stored as the Workflow SDK stores them, so its web UI, CLI and Vercel's
dashboard show Rust runs too. The behavior every language shares is in the
[repository README](https://github.com/eriicafes/workflow-sdk-native#readme)
and [`spec/`](https://github.com/eriicafes/workflow-sdk-native/tree/main/spec).

```sh
cargo add workflow-sdk-rs --features local
cargo add tokio --features macros,rt-multi-thread
```

```rust
use std::sync::Arc;
use std::time::Duration;
use workflow::worlds::local::{Config, LocalWorld};
use workflow::{step, workflow, Registry};

#[step(max_retries = 5)]
async fn charge(order_id: String, cents: u64) -> Result<String, workflow::Error> {
    Ok(format!("{order_id}: charged {cents}"))
}

#[workflow]
async fn place_order(order_id: String, cents: u64) -> Result<String, workflow::Error> {
    let receipt = charge(order_id, cents).await?;
    workflow::sleep(Duration::from_secs(60)).await;
    Ok(receipt)
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = LocalWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })?;
    // The World `start`, `resume_hook` and `get_run` use: set once, in main.
    workflow::set_world(world);
    let run = place_order.start("order_1".into(), 4200).await?;
    println!("{}", run.return_value().await?);
    Ok(())
}
```

`place_order.start(...)` and `workflow::start(place_order, args)` return a
`Start`, the future of the run's handle. Outside workflow and step code
they start the run in the World `workflow::set_world` set, and fail when
none was set: creating a World does not set it. Code with several Worlds,
such as a test, names one with `workflow::start_on(&world, place_order, args)`
or `place_order.start_on(&world, ...)`, or runs in its scope with
`workflow::with_world(world, async { ... })`, where every function of the
crate root uses it. A task spawned there does not inherit the scope.

`workflow::start_with` takes the options of the Workflow SDK's `start` as a
`StartOptions`, one method each:

```rust
let options = workflow::StartOptions::new()
    .deployment_id(workflow::DeploymentId::Latest)
    .attributes([("customer", "c_1")])
    .hook("approval:order_2")
    .region("iad1")
    .retention(workflow::RunRetention::None);
let run = workflow::start_with(place_order, ("order_2".into(), 990), options).await?;
```

In workflow code, `start` starts a child run in a step, scheduled at the
call as a step's is, so the child starts in the order the workflow calls
`start` whenever the `Start` is awaited, `join_all` takes starts as they
are, and a replay gets the same run. The child records `$parentRunId` and
`$rootRunId`.
Awaiting a child's `return_value()` suspends the run on one completion hook its
children resume when they finish, as the Workflow SDK's parent does, so the
wait holds no worker. A run the workflow did not start, from
`workflow::get_run(id)`, is waited for by a step, and `status()` is read
in one.

A `Run` handle does what the Workflow SDK's `Run` does: `run_id()`,
`status()`, `return_value()`, `exists()`, `workflow_name()`,
`created_at()`, `started_at()` and `completed_at()` read the run;
`cancel()` and `cancel_with(CancelRunOptions)` cancel it, waking it and
resuming the completion hook of the run that started it; `wake_up()` and
`wake_up_with(StopSleepOptions)` end its sleeps early; and `delete()`
deletes its data once it has finished. In workflow code each runs in a
step, so a replay gets what the first delivery got. A handle serializes as
its run's ID, so it can be a step's argument or result. The crate root adds
`cancel_runs(ids, CancelRunOptions)`, which uses the World's
`runs.cancelMany` when it has one, `delete_runs(ids)` and
`get_hook_by_token(token)`. The World itself lists what it stores, such as
with `world.runs().list(...)`.

```rust
let run = workflow::get_run::<String>(run_id)?;
if run.exists().await? && run.completed_at().await?.is_none() {
    let options = workflow::CancelRunOptions::new().cancel_reason("superseded");
    run.cancel_with(options).await?;
}
let outcomes = client.cancel_runs(["wrun_a", "wrun_b"], Default::default()).await?;
let deleted = workflow::delete_runs(["wrun_c"]).await?;
```

`resume_hook(token, payload)` seals the payload to the run's public key,
writes its `hook_received` once, named by a resume ID and the payload's
digest on a World that deduplicates resumes, and wakes the run after the
write. A token another run takes over while the resume is in flight is
followed to its new owner. Workflow code can't resume hooks: call it in a
step. `StartOptions::new().namespace("eve")` starts a run on the queues of
another deployment's namespace, `__eve_wkf_workflow_*`, which the run records for
its later messages.

Steps write a run's streams with `workflow::stream::writer(name)`, the
SDK's `getWritable().getWriter()`: the run's default stream for an empty
name, and `getWritable({ namespace })` for any other, so a Workflow SDK
reader reads them. `write` buffers bytes as one `Uint8Array` chunk and
`write_value` a value; the writer stores buffered chunks in the background
and is released when the step returns, before its result is recorded.
`release_lock` gives the writer up, leaving the stream open for other
writers, and `close` closes the stream for every writer, as the SDK's
`releaseLock()` and `close()` do. These variables bound what a writer holds,
with the SDK's defaults:

| Variable | Default | |
| --- | --- | --- |
| `WORKFLOW_STREAM_MAX_BUFFERED_BYTES` | 8 MiB | The bytes not stored yet at which a write waits. |
| `WORKFLOW_STREAM_MAX_INFLIGHT_CHUNKS` | 1000 | The chunks not stored yet at which a write waits. |
| `WORKFLOW_STREAM_MAX_BYTES_PER_BATCH` | 1 MiB | The most bytes stored at once. A larger chunk is stored alone. |
| `WORKFLOW_STREAM_MAX_CHUNKS_PER_BATCH` | 1000 | The most chunks stored at once. |

```rust
#[step]
async fn report(total: u32) -> Result<(), workflow::Error> {
    let progress = workflow::stream::writer("progress").await?;
    for done in 1..=total {
        progress.write_value(&done).await?;
    }
    Ok(())
}
```

`run.get_readable::<T>(options)` reads a run's stream, as the SDK's
`run.getReadable({ namespace, startIndex })` does: a
`StreamReader`, which pairs with `StreamWriter`, of each value written, decoded into `T`
(`workflow::devalue::Value` for any, `Uint8Array` for bytes).
`ReadOptions::start_index` starts at a chunk, negative to
count back from the end, and `get_tail_index()` is the SDK's
`getTailIndex()`, the index of the last chunk, so a client that reconnects
resumes after the last one it got. `next` waits until a value is written
and returns `None` once the stream is closed, and the reader is a
`futures::Stream` of the values too. Steps read their own run's streams with
`workflow::stream::reader(options)`. The stream functions live in
`workflow::stream`, and the crate root re-exports its types. Readers and writers refuse workflow
code, which replays.

A reader of values goes on after a failed read, from the value after the
last one it returned, as the SDK's does. These variables bound how often,
with the SDK's defaults:

| Variable | Default | |
| --- | --- | --- |
| `WORKFLOW_FRAMED_STREAM_MAX_RECONNECTS` | 50 | The failed reads in a row a reader goes on after. |
| `WORKFLOW_FRAMED_STREAM_MAX_TOTAL_RECONNECTS` | 1000 | The failed reads one reader goes on after. |

```rust
let options = ReadOptions::new().namespace("progress");
let mut progress = run.get_readable::<u32>(options)?;
while let Some(done) = progress.next().await? {
    println!("{done} done");
}
```

`run.writer(namespace)` writes a run's stream from outside it, as the SDK's
`run.getWritable().getWriter()` does: its frames are sealed to the run's
public key, so the writer needs no access to the run's key. A run that
doesn't exist fails it with a fatal `EncryptionKeyLookupError`. Outside a
step nothing closes it: call `release_lock` to leave the stream open or
`close` to end it.

Streams pass between workflow code and steps as values, as the SDK's
`ReadableStream` and `WritableStream` do, written as the SDK writes them.
`workflow::get_writable(namespace)` is `getWritable()` in workflow code: a
`WritableStream` handle of the run's stream that a step writes with
`handle.get_writer()`; `run.get_writable(namespace)` is one of another
run's stream, sealed to it. `workflow::stream::readable_stream()` returns a writer
of a new stream of the step's run and its `ReadableStream` handle, closed
when the step returns, which the step returns for workflow code to pass to
other steps, which read it with `handle.get_reader()`, or to return to a
client, which reads it with `handle.get_reader()` too, or
`run.reader_of(&handle)`. `run.readable(options)` is a client's handle of a
run's stream, the SDK's `run.readable` as a value to pass to other runs. A
`ReadableStream`
of bytes (`type: 'bytes'`, raw or `framed-v1`) or of a body held in memory
(`bodyInit`) reads as bytes.

```rust
#[step]
async fn numbers(count: u32) -> Result<ReadableStream<u32>, workflow::Error> {
    let (writer, numbers) = workflow::stream::readable_stream::<u32>().await?;
    for n in 1..=count {
        writer.write_value(&n).await?;
    }
    Ok(numbers)
}

#[step]
async fn totals(numbers: ReadableStream<u32>, out: WritableStream) -> Result<u32, workflow::Error> {
    let (mut numbers, out) = (numbers.get_reader()?, out.get_writer().await?);
    let mut total = 0;
    while let Some(n) = numbers.next().await? {
        total += n;
        out.write_value(&total).await?;
    }
    out.close().await?;
    Ok(total)
}

#[workflow]
async fn running_total(count: u32) -> Result<u32, workflow::Error> {
    let numbers = numbers(count).await?;
    totals(numbers, workflow::get_writable("totals")?).await
}
```

A client passes a stream in a run's arguments, as the SDK's `start` takes
a `ReadableStream`: `ReadableStream::from_stream(source)` makes a handle of
any `futures::Stream` of `Result`s of serializable values, and
`ReadableStream::from_byte_stream(source)` one of bytes (`type: 'bytes'`,
written `framed-v1` and read as `Uint8Array`s). The handle serializes as a
new stream of the run, `strm_` and a ULID, which the workflow passes to a
step to read. Once the start succeeds, and with a start hook only once its
run is admitted, the source is piped into that stream in the background,
as the SDK's `start` pipes it: values are sealed to the run's public key,
as `run.writer()` seals them, and the stream is closed when the source
ends. A refused start never reads its source. A source error, or a write
that fails, aborts the stream, leaving it open with what was written, and
logs a warning; `handle.piped()` on a clone of the handle waits for the
pipe and returns how it ended. A handle is passed once, from outside
workflow code: to a start, in a hook's payload, piped before the payload
is sent, or as a step's return value, piped into the step's run once the
step completes. Serializing it anywhere else fails.

```rust
let lines = futures::stream::iter(["a", "b"].map(|line| Ok::<_, std::io::Error>(line.to_owned())));
let lines = ReadableStream::from_stream(lines);
let run = workflow::start(count_lines, lines.clone()).await?;
lines.piped().await?; // the source was written and the stream closed
```

A `ReadableStream` handle is bound to the run whose stream it names: the
run of the step or workflow code that decoded it, or the run whose result
or `readable` returned it. Within its run it keeps its name. Passed to
another run, it names a copy, as the SDK's `start` pipes any
`ReadableStream` it is passed: a new stream of that run, copied from the
handle's start index and closed when the stream closes, its values sealed
to the run and the handles they hold copied too. A start's arguments copy
the handles they hold into the run started, from a client, a step or
workflow code, whose copies are named from the run's seed and made by the
start step once it creates the child, a retried step continuing them. A
step that returns a handle of another run's stream returns a copy in its
own run, written in the background and into a fresh stream on each
attempt, as does a workflow's wait for a run's result, its writers that
name no run given that run's ID. A hook's payload copies its handles into
the hook's run, and the resume waits until each copy is closed before it
sends the payload. A refused start copies
nothing, and a handle bound to no run, such as one decoded outside a run,
is refused. `handle.piped()` waits for the copy the latest start made. A
`WritableStream` names its run, so a writer passed to another run writes
the stream it names.

```rust
let source = workflow::get_run::<()>(run_id)?;
// Copied into the new run while the source run writes it.
let progress = source.readable::<u32>(ReadOptions::new().namespace("progress"))?;
let run = workflow::start(watch_progress, progress.clone()).await?;
progress.piped().await?; // the source closed its stream
```

Steps stay regular functions: called outside a workflow they run their
body. Workflows and steps are found at link time, and named
`workflow//<module>//<function>` and `step//<module>//<function>`, with a `/`
for each `::` of the module: `app::orders::place` is
`workflow//app/orders//place`.
`workflow::rate_limit`, `workflow::lock` and `workflow::with_lock` are the
SDK's `experimental_rateLimit()` and `experimental_lock()`; a lock slot is
released when dropped. See [`examples/`](examples/): `order` and `locks` on
the Local World; `approval` (a run started with its hook), `cancellation`,
`saga` (compensating steps), `continue_as_new` (a loop that continues in a
new run), `typed_hook` (`define_hook` shared by the workflow and its
sender) and `testing` (tests with their own World and a paused clock) on
the test World; and `postgres` and `remote`.

## What workflow code may do

Workflow code replays from its start on every delivery, so it must reach the
same steps, sleeps and hooks in the same order every time. It calls steps,
starts and awaits runs, sleeps with `workflow::sleep`, waits on hooks, aborts
with `AbortController`, takes locks and rate limits, reads the time with
`workflow::now()`, draws randomness with `workflow::random()`, `random_bytes`
and `uuid()`, and runs futures together with `workflow::join!`, `try_join!`,
`select!` and `workflow::future`'s combinators, which poll in a fixed order.
Everything else, I/O above all, belongs in a step.

**At compile time**, `#[workflow]` reads the body as written and refuses
spawning tasks, threads or processes
(`tokio::spawn`, `spawn_blocking`, `std::thread::spawn`, a bare `spawn(..)`);
the system clock (`SystemTime::now`, `Instant::now`, `Utc::now`); randomness
(`rand`, `fastrand`, `getrandom`, `Uuid::new_v4`); Tokio's timers and
`std::thread::sleep`; file, process and socket I/O and the HTTP clients
`reqwest`, `ureq` and `hyper`; resuming hooks (`resume_hook`,
`TypedHook::resume`); Tokio's and futures' `select!`, which pick at
random, though a `tokio::select!` with `biased;` is accepted; and Tokio's
`join!` and `try_join!`, which poll in a rotating order. A bare `join!`,
`select!` or `try_join!` in a workflow body is the SDK's, whatever the module
imports.

The macro has no name resolution, so it misses a name imported or
re-exported outside the body and calls in helpers. Clippy resolves names: the
crate ships [`clippy/clippy.toml`](clippy/clippy.toml), whose
`disallowed-methods`, `disallowed-types` and `disallowed-macros` list the
same calls and the Tokio and futures macros that poll in a random or
rotating order, and `#[workflow]` denies the three lints on each workflow
body. Copy the file into your crate or workspace, or point
`CLIPPY_CONF_DIR` at a directory holding it, and allow the lints everywhere
else so steps may use them:

```toml
[lints.clippy]
disallowed_methods = "allow"
disallowed_types = "allow"
disallowed_macros = "allow"
```

`cargo clippy` then refuses `go(..)` in a workflow body after
`use tokio::spawn as go;`, and accepts it in a step. It misses a Tokio
macro imported under another name outside the body, such as
`use tokio::select as pick;`: clippy checks a macro whose expansion holds
attributes at the crate's lint level, where the lint is allowed.

**At run time**, workflow code runs on a thread of its own outside Tokio's
runtime, so a Tokio timer, socket or task it reaches, in a helper too,
panics at once and fails the run with an error naming Tokio; a future woken
from outside the replay, such as a channel another thread sends on, fails
the run as a future that is not a workflow operation, as does workflow code
that waits while no workflow operation is outstanding; the SDK's step-only
calls fail with an error saying so; and the core stops a replay whose
commands differ from the run's log. In tests, `TestWorld` replays each
completed run once more and fails it when the replay differs.

**By convention only**: iterate a `HashMap` or `HashSet` only where order
doesn't matter (use a `BTreeMap`, or sort); read no globals, statics or
environment variables that may change between deliveries; keep I/O, clocks
and randomness out of the helpers workflow code calls; and keep the order of
a deployed workflow's steps, sleeps and hooks.

## Errors

`workflow::Error` is the error workflows, steps and the SDK's calls
return, recorded as the Workflow SDK records errors. `FatalError::new(error)`
fails a step without a retry and `RetryableError::new(error, delay)`
retries it after a delay; both also take a message with `msg`, as
`Error::new` does. An error of one of the SDK's error types carries its
fields: `HookConflictError` (`token`, `conflicting_run_id`),
`HookForceClaimedError`, `HookNotFoundError`, `RateLimitMaxWaitError`
(`key`, `would_acquire_at`), `LockLostError` (`key`, `fencing_token`,
`lease_expires_at`), the other lock errors, `WorkflowRunFailedError`,
`WorkflowRunCancelledError` and `WorkflowRunNotFoundError` (`run_id`),
`TimeoutError` and `AbortError`. `T::is(&error)` tests for one, as the
SDK's `LockLostError.is(error)`, `error.downcast_ref::<T>()` reads it, and
`error.kind()` matches on all of them; other errors are known by their
`name()`.

```rust
match workflow::rate_limit(options).await {
    Ok(()) => call_api().await,
    Err(error) => match error.kind() {
        workflow::ErrorKind::RateLimitMaxWait(wait) => defer_until(wait.would_acquire_at).await,
        workflow::ErrorKind::LockLost(lost) => Err(workflow::FatalError::msg(format!("lost {}", lost.key)).into()),
        _ => Err(error),
    },
}
```

## JavaScript values

Arguments, results and hook payloads are serialized with serde to devalue,
as the Workflow SDK serializes them, so Rust and JavaScript workflows and
steps exchange values. `workflow::devalue` has the JavaScript types the
SDK's serializer writes: `Date`, `Set`, `Map`, `Url`, `UrlSearchParams`,
`Headers`, `RegExp`, `BigInt`, `ArrayBuffer`, `DataView` and the typed
arrays, `JsError` for `Error`, its subclasses, `DOMException` and the SDK's
errors, and `Request` and `Response`. A JavaScript step revives each as
the type itself.

```rust
use workflow::devalue::{Date, Headers, Set, Url};

#[derive(Serialize, Deserialize)]
struct Visit {
    at: Date,               // a Date
    page: Url,              // a URL
    tags: Set<Vec<String>>, // a Set
    headers: Headers,       // Headers
}
```

A class with custom serialization (`WORKFLOW_SERIALIZE`,
`WORKFLOW_DESERIALIZE` and a `classId`) is a Rust type that serializes to
the class's data and implements `SerializationClass`; `Instance<T>`, or
`#[serde(with = "workflow::devalue::instance")]` on a field, writes it as
an instance of the class. `devalue::Value` holds any value, keeping each
reduced value's type, for payloads a typed field cannot describe.

```rust
use workflow::devalue::{Instance, SerializationClass};

#[derive(Serialize, Deserialize)]
struct Point {
    x: f64,
    y: f64,
}

impl SerializationClass for Point {
    const CLASS_ID: &'static str = "class//./src/point//Point";
}

#[step]
async fn plot(point: Instance<Point>) -> Result<(), workflow::Error> {
    let Instance(Point { x, y }) = point;
    Ok(())
}
```

### State passed between steps

`Frozen<T>` marks a value frozen. A frozen step argument or result is stored
as the Workflow SDK stores frozen values: as a reference to a version the
run already holds, or as its changes from the version it was made from. A
state object each step returns a little changed is then stored as its
changes, not whole each time. Values that aren't frozen are stored whole.

```rust
use workflow::Frozen;

#[step]
async fn add_item(cart: Frozen<Cart>, item: Item) -> Frozen<Cart> {
    let mut cart = cart.into_inner();
    cart.items.push(item);
    Frozen::new(cart)
}
```

A frozen value has an identity: the value a
step returned, or a clone of it, is known for the version it was read as
when the workflow passes it on, while `Frozen::new` makes a new value,
however equal. Parts kept from version to version are known only when
they are `Frozen` too (`items: Vec<Frozen<Item>>`). Within one payload, a
frozen value written in several places is written once.

## Hooks, attributes and metadata

`workflow::create_hook_with(HookOptions)` takes the Workflow SDK's hook
options, set with `HookOptions::new()` and one method each: `token`, `force`
(`experimental_force`), `is_webhook`, `min_retention`, which keeps the token
for at least that long from the hook's creation even after the run ends,
and `metadata`, which a caller reads from the hook by its token; metadata
that does not encode creates no hook, and the hook's `next()` returns the
error. `workflow::define_hook::<T>()` is the SDK's `defineHook()`: one typed
definition that workflow code creates the hook from and callers resume it
through, with an optional check of each payload.

```rust
static APPROVAL: workflow::TypedHook<Approval> = workflow::define_hook::<Approval>().validate(|approval| {
    if approval.by.is_empty() {
        return Err(workflow::Error::new("who approved?"));
    }
    Ok(())
});

#[workflow]
async fn review(id: String) -> Result<Approval, workflow::Error> {
    APPROVAL
        .create_with(workflow::HookOptions::new().token(format!("approval:{id}")).min_retention(Duration::from_secs(7 * 24 * 60 * 60)))
        .await
}

// In a request handler, on the World set with `set_world`, or with
// `APPROVAL.resume_on(&client, ..)` on a client's:
APPROVAL.resume("approval:42", &approval).await?;
```

Awaiting a hook waits for its first payload, and `hook.next()` for each
next one. A hook, a webhook and a `StreamReader` are also `futures::Stream`s,
for the stream combinators; a hook's and a webhook's never end on their
own. Their own `next` shadows `StreamExt::next`.

```rust
#[workflow]
async fn collect(order: String) -> Result<Vec<u32>, workflow::Error> {
    use futures::{StreamExt, TryStreamExt};
    let scans = workflow::create_hook_with::<u32>(workflow::HookOptions::new().token(format!("scans:{order}")));
    scans.take(3).try_collect().await
}
```

`workflow::set_attributes_with` sets attributes with the reserved `$`
prefix when `SetAttributesOptions::new().allow_reserved_attributes()`
allows it.
`workflow::get_workflow_metadata()` describes the run in workflow and step
code: its ID, workflow, start time, the app's public URL (`url`, the World's
`public_url`) and `features.encryption`.

## Webhooks

`workflow::create_webhook()` is the Workflow SDK's `createWebhook()`: a hook
that HTTP requests to its URL resume. Its `url()` is
`/.well-known/workflow/v1/webhook/{token}` under the World's `public_url`, and
the World's webhook handler serves it (see [Serving a World](#serving-a-world)).
A webhook's token is always drawn from the run's seed. Each request resumes
it with a `WebhookRequest`: its method, URL and headers read anywhere, and
its body, a stream of the run, read in a step with `bytes()`, `text()` or
`json::<T>()`.

`create_webhook_with(WebhookOptions::new().respond_with(..))` says how requests
are answered, as the SDK's `respondWith` does: `RespondWith::Accepted` (202,
the default), `RespondWith::Response(response)`, the same
`workflow::devalue::Response` for every request, with its body from
`workflow::webhook::body_from_text` or `body_from_bytes`, or
`RespondWith::Manual`, where a step answers each request with
`request.respond_with(response)` and the request waits for it. The first
response sent answers, so a retried attempt's is ignored.

```rust
#[step]
async fn handle(request: workflow::WebhookRequest) -> Result<(), workflow::Error> {
    let event: Event = request.json().await?;
    let mut response = workflow::devalue::Response::new(200);
    response.body = Some(workflow::webhook::body_from_text(format!("got {}", event.id)));
    request.respond_with(response).await
}

#[workflow]
async fn listen() -> Result<(), workflow::Error> {
    let options = workflow::WebhookOptions::new().respond_with(workflow::RespondWith::Manual);
    let mut webhook = workflow::create_webhook_with(options);
    register_callback(webhook.url().to_owned()).await?;
    let request = webhook.next().await?;
    handle(request).await
}
```

`workflow::resume_webhook(token, request)` is the SDK's `resumeWebhook`, for
an app that serves webhooks at a route of its own: it takes an `http::Request<Bytes>` and
returns the webhook's `http::Response<Bytes>`. A token no active webhook
holds, a `create_hook` hook's included, fails as `HookNotFoundError`, and a
token another run took over as `HookForceClaimedError`; the World's
webhook handler answers those 404 and 503.

## Cancellation

`workflow::AbortController` and `workflow::AbortSignal` are the Workflow
SDK's `AbortController` and `AbortSignal`. In workflow code a controller is
durable: it creates a system hook, and `abort()` records the abort, so a
step that took its signal stops while it runs, and every replay sees the
abort at the same point. A step aborts a controller it was handed, which the
workflow sees before the step's result. A step that returns an `AbortError`
fails for good, with `FatalError("Aborted: <message>")`.

```rust
#[step]
async fn search(engine: String, query: String, signal: workflow::AbortSignal) -> Result<String, workflow::Error> {
    signal.run(engines::search(&engine, &query)).await?
}

#[workflow]
async fn fastest(query: String) -> Result<String, workflow::Error> {
    // The first answer wins; dropping the guard aborts the signal, stopping
    // the other search.
    let controller = workflow::AbortController::new();
    let _abort = controller.abort_on_drop();
    workflow::future::race([
        search("a".into(), query.clone(), controller.signal()),
        search("b".into(), query, controller.signal()),
    ])
    .await
}
```

`controller.abort_on_drop()` returns a guard that aborts the controller when
it is dropped, at the end of its scope, on `?` or when a panic unwinds; bind
it to a name such as `_abort`, since `let _ = controller.abort_on_drop();`
aborts at once, and call `guard.disarm()` to keep the steps running after a
success. `controller.child()` returns a controller that aborts with its
parent.

`signal.aborted()` waits for the abort and returns its reason,
`signal.run(future)` runs a future until the signal aborts, and
`signal.throw_if_aborted()` is the SDK's `throwIfAborted()`. `AbortSignal::any`
follows several signals, `AbortSignal::abort(reason)` is aborted from the
start, and `AbortSignal::timeout(duration)` aborts with a `TimeoutError`:
in workflow code on a durable timer, which the Workflow SDK refuses there.
`workflow::future::timeout(duration, future)` waits on a future for at most
a duration, and `race` and `any` are `Promise.race` and `Promise.any`; a
future they drop stops waiting, and a step it awaits stops only through an
abort signal it took. A run's own cancellation never reaches workflow code:
the World refuses the cancelled run's writes and the delivery drops the
workflow.

## Testing

The `testing` feature adds `workflow::worlds::testing`, the Rust
counterpart of the Workflow SDK's `@workflow/vitest`. A `TestWorld` is a
Local World in a temporary directory, with methods that start runs and
resume hooks in it: every
delivery runs in the test's process, and the directory is removed once the
World is dropped. Start a run and await it as in production:

```rust
use workflow::worlds::testing::{TestWorld, wait_for_hook, wait_for_sleep};
use workflow::StopSleepOptions;

#[tokio::test]
async fn places_an_order() {
    let world = TestWorld::new(); // every workflow and step in the binary
    let run = world.start(place_order, ("order_1".into(), 100)).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), "charged");
}

#[tokio::test]
async fn an_approved_order_ships() {
    let world = TestWorld::new();
    let run = world.start(review_order, "42".into()).await.unwrap();

    // Wait until the run is parked on its hook, then resume it.
    let hook = wait_for_hook(&run).await.unwrap();
    world.resume_hook(&hook.token, &Approval { approved: true }).await.unwrap();

    // Wake its sleep early instead of waiting it out.
    let sleep = wait_for_sleep(&run).await.unwrap();
    run.wake_up_with(StopSleepOptions::new().correlation_ids([sleep]))
        .await
        .unwrap();
    assert!(run.return_value().await.unwrap());
}
```

| Helper | What it does |
| --- | --- |
| `TestWorld::new`, `with_executor`, `from_world` | A temporary Local World executing the binary's workflows and steps, an executor's, or the helpers of a Local World opened with a `Config` of its own. |
| `TestWorld::run(workflow, args)` | Starts a run and waits for its result. |
| `TestWorld::replay_check(on)` | Turns the replay check, on by default, on or off. |
| `wait_for_sleep(&run)` | Waits until the run has a pending sleep and returns its correlation ID, skipping a sleep a `wake_up` is already completing, as `waitForSleep` does. |
| `wait_for_hook(&run)`, `wait_for_hook_with` | Waits until the run has a hook that hasn't received a payload and returns it, optionally the one with a token or other than a hook seen before, as `waitForHook` does. |
| `TestWorld::resume_webhook(token, request)` | Sends a webhook an `http::Request` in process and returns its response. |
| `events(&run)` | The run's event log, oldest first, with its data. |

The wait helpers give up after 30 seconds, reading the run every 100 ms;
`WaitOptions::new().timeout(..).poll_interval(..)` changes both. Steps are plain async functions: test them by
calling them.

A `TestWorld` checks that workflows are deterministic, as a replayer
checks a finished run's history: once a run's workflow completes, its
delivery runs the workflow once more from its start, fed the run's step
results, hook payloads and other jobs in the order the log gave them, and
fails the run when the second run sends a different command, such as a
step with other arguments, or returns a different value. The run's error
names the first difference. `TestWorld::new().replay_check(false)` turns
it off, for a test of a workflow meant to differ. `from_world` runs its
World's executor as it is, without the check.

With the feature on, the SDK's time follows Tokio's clock. On a runtime whose time is paused, a
sleep, a retry delay or a timeout of any length ends as soon as everything
else waits, and `workflow::now()` in steps and in the test reads the same
virtual time:

```rust
#[tokio::test(start_paused = true)]
async fn bills_a_month_apart() {
    let world = TestWorld::new();
    let run = world.start(monthly, "c_1".into()).await.unwrap();
    // Returns at once: the paused clock moves to the run's timer.
    tokio::time::sleep(Duration::from_secs(30 * 86_400 + 60)).await;
    assert_eq!(run.return_value().await.unwrap(), 2);
}
```

A call that waits on the World, such as `run.return_value()`, checks every
100 ms for another process's writes, so while it waits the paused clock
moves in 100 ms steps: sleep the test past a long sleep before waiting on
the run. The paused clock covers the Local World; a World reached over the
network lets it run ahead while it waits for answers.

The Local and Postgres Worlds decide their calls (the time an event is
recorded at, when a lease runs out) by `Config::clock`, a
`workflow::worlds::Clock`: the system time unless a test sets another with
`Clock::from_fn`.

### World conformance

`workflow::worlds::testing` also holds the World conformance suite. It plays the World vectors of this
repository's `spec/vectors` against a new World per vector, made with a
`Clock` that reads each call's time, and compares each answer with the
reference World's. A World crate runs it from its own tests:

```rust
use workflow::worlds::testing::{Divergences, Vectors, world_vectors};

#[tokio::test]
async fn my_world_conforms() {
    // `WORLD_VECTORS`, or the `spec/vectors` of a workflow-sdk-native
    // checkout holding or beside the working directory.
    let Some(vectors) = Vectors::locate().unwrap() else { return };
    let divergences = Divergences::new().call(
        "calls the reference World does not serve",
        0,
        "the World answers runs.getEncryptionKey with no key",
    );
    world_vectors(&vectors, &divergences, |clock| async move {
        MyWorld::connect(MyConfig { clock, ..MyConfig::default() }).await
    })
    .await
    .unwrap();
}
```

`Divergences` lists the calls a World answers otherwise, with why; a
listed call that answers as the vector does fails the suite, so the list
stays current. `world_streams(&world)` checks the World's streams, which the
vectors leave out. The Local and Postgres Worlds run both in
`tests/conformance.rs`.

## Limits

Each delivery reads its execution limits from the environment, as the
Workflow SDK does. A limit set with `Registry::limits` takes precedence.

| Variable | Default | What it sets |
| --- | --- | --- |
| `WORKFLOW_MAX_INLINE_STEPS` | 3 | How many new steps an orchestrator runs inline at once, up to 16. `0` runs none inline. |
| `WORKFLOW_V2_TIMEOUT_MS` | 2 minutes | How long an orchestrator runs steps inline. |
| `WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS` | 60 seconds | How long before the end of that window it stops starting steps inline. |
| `WORKFLOW_REPLAY_TIMEOUT_MS` | 240 seconds | How long one replay may run, from 30 seconds to 13 minutes. |
| `WORKFLOW_MAX_EVENTS_OVERRIDE` | the World's | The most events a run may record. It only lowers the World's limit. |
| `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` | 23 hours | The longest hop of a wait's timer, an integer of at least 1 second. The Vercel World's queue limit, 23 hours or `VERCEL_QUEUE_MAX_DELAY_SECONDS`, caps it; the Local and Postgres Worlds have none. |
| `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS` | 2 seconds | How close to due a wait is for a redelivered orchestrator to arm its timer again whatever delivery owns it, when above 5 seconds. |
| `WORKFLOW_TURBO` | on | Turbo mode, off for `0` or `false`: a run's first delivery, within 15 seconds of its start, starts the run without reading it and starts its new inline steps while their creation is written. |
| `WORKFLOW_OPTIMISTIC_INLINE_START` | on | `0` or `false` turns off starting steps while their start is written, in turbo and in step deliveries. |
| `WORKFLOW_OPTIMISTIC_BACKGROUND_START` | off | `1` or `true` has a step delivery's first attempt start the step while its start is written, for a step that may retry. |

## Live event feed

While an orchestrator delivery waits on the steps it runs inline, or on a
rate limit slot, it reads the events other writers append to its run, as
the Workflow SDK's `LiveLogFeed` does: a hook resume, a cancellation or a
background step's outcome reaches the workflow at once instead of after the
inline step returns. It takes them from the World's push
(`Events::subscribe`) when the World has one, and polls the log's tail
besides, so a push that fails, ends or skips an event, or a World without
one, still delivers every event.

| Variable | Default | What it sets |
| --- | --- | --- |
| `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS` | 2 seconds | How often the tail is polled while no push covers the run, backing off to 10 seconds while it finds nothing. `0` turns the poll off. |
| `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS` | 10 seconds | How often it is polled while the push is up, backing off to twice that; never less than the interval without one. |

The Local World pushes every event. The Postgres World's push stops at a
hook resume, as world-postgres's does, so the poll brings the resume, and
Vercel's reads the backend's events socket. The Remote World reads its
server's event feed when the server lists one.

## Features

| Feature | What it adds |
| --- | --- |
| `local` | The Workflow SDK's Local World, which stores runs in SQLite; `LocalWorld::open_temp` opens one in a temporary directory for tests. |
| `postgres` | The Workflow SDK's Postgres World, which stores runs in `@workflow/world-postgres`'s tables and delivers them with Graphile Worker. Needs Rust 1.94. |
| `vercel` | Vercel's World, as `@workflow/world-vercel` runs workflows on Vercel. |
| `handlers` | The RPC and webhook handlers on `http` types; `local`, `postgres`, `vercel`, `server` and `remote` turn it on. |
| `server` | Serves any World over World Remote on axum, and each World's `http` routes. |
| `remote` | A World a World Remote server serves, and the app's flow route. |
| `client` | Builds that only start workflows: `#[workflow]` keeps each workflow's name and signature, not its code. |
| `testing` | `workflow::worlds::testing`, the helpers for testing workflows on a temporary Local World and the World conformance suite, and the SDK's time following a paused Tokio clock; see [Testing](#testing). |
| `anyhow` | Conversions for anyhow's errors. |
| `opentelemetry` | OpenTelemetry spans and metrics, as the Workflow SDK records them; see [Telemetry](#telemetry). |

## Lifecycle hooks

`register_lifecycle_hooks` registers handlers of runs finishing, as the
Workflow SDK's `registerLifecycleHooks` does: `on_run_completed` gets the
run's workflow name and a `Run` handle, and `on_run_failed` also the error
the run failed with and its error code, such as `USER_ERROR`. Register them
at startup, never in workflow or step code.

```rust
let hooks = workflow::WorkflowLifecycleHooks::new()
    .on_run_completed(|params| async move {
        println!("{} completed", params.run.run_id());
    })
    .on_run_failed(|params| async move {
        eprintln!("{} failed ({}): {}", params.workflow_name, params.error_code, params.error);
    });
let registration = workflow::register_lifecycle_hooks(hooks)?;
// registration.unregister() removes them.
```

A hook is called only by the process whose delivery wrote the run's
`run_completed` or `run_failed`, once per run: a run cancelled or ended
elsewhere calls none, and a replay or redelivery of a run that has ended
calls none. Hooks run after the delivery on a task of their own, one after
the other in registration order; a hook that panics is logged and the next
one runs. They are not retried, so the run's events remain its record.

## Telemetry

With the `opentelemetry` feature the SDK records spans and metrics with
the global OpenTelemetry tracer and meter, both named `workflow`, under
the Workflow SDK's names:

| Span | Covers |
| --- | --- |
| `workflow.start <workflow>` | A start of a run. The run records it as the trace it was started in. |
| `workflow.execute <workflow>` | A delivery: a consumer span with `workflow.run.id`, `workflow.name`, `workflow.delivery.attempt` and the message's `messaging.*` attributes. |
| `workflow.run <workflow name>` | A workflow a delivery holds, from the replay that starts it until it returns, fails or is discarded, with `workflow.run.status` and `workflow.events.count`. |
| `step.execute <step>` | A step attempt, with `step.name`, `step.id`, `step.attempt`, `step.status` and the error and retry attributes, around a `step.execute` span of the step's own code. |
| `world.<namespace>.<method>`, `queue.publish` | Each World call a delivery makes, such as `world.events.create run_completed`; a message it queues is a producer span. |
| `hook.resume` | A hook resume, with `workflow.hook.token`, `workflow.hook.found` and the hook it reached. |
| `workflow.stream.flush`, `workflow.stream.close` | A writer's store of its buffered chunks, with their count, bytes and buffer dwell, and a close of a stream: client spans with `workflow.run.id` and `workflow.stream.name`. |
| `workflow.stream.read`, `workflow.stream.read.resolve_key`, `workflow.stream.read.complete` | A reader's wait for its first chunk, its lookup of the run's key, and its whole read once it reached the end, with the chunks and bytes it read. |

The histogram `workflow.step.execute.duration` records how long each
step's code ran, in milliseconds, with `workflow.step.status` `ok` or
`error`. Step code runs in its span's context, so spans it starts are
children of the step's.

`WORKFLOW_TRACE_MODE` sets how a delivery relates to the trace its run was
started in. `linked`, the default, makes each delivery its own trace,
linked to the run's start; `continuous` makes the start the parent of
every delivery's span. The messages a delivery queues carry the trace
context, as the SDK's do.

A delivery also logs the Workflow SDK's warnings about its run's log, with
`tracing`, once per process: a step the run keeps repeating
(`WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD`, 100 by default, warned at 1, 5
and 10 times it), a step that keeps running out of retries
(`WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD`, 10 by default), and a run
at 50, 80 and 95% of its event limit. A threshold of 0 turns its warning
off.

## On Local

The `local` feature stores runs in `world.db` in the data directory, as
`@workflow/world-local` does, and queues their messages in memory: at most
`Config::queue_concurrency` deliveries run at once, a run's orchestrator
deliveries run one at a time, a failed delivery is retried after 5 seconds,
then with a backoff up to a minute, and a message is dropped after 256
deliveries. `World::close` stops the queue and waits for the deliveries
running. Opening a data directory queues again the runs of its tag that
have not ended, each on the queue namespace its start recorded.
Every write wakes the World's waiters, so `runs.waitForTerminalStatus` and
reads of a stream that wait answer at once, and `events.subscribe` returns a
live feed of a run's events.

The World delivers with `Config::executor`, or posts each message to an
app's flow route without one (see [Serving the flow route](#serving-the-flow-route)):

```rust
use workflow::worlds::local::{Config, LocalWorld};

let world = LocalWorld::open(Config {
    executor: Some(Arc::new(workflow::Registry::registered())),
    ..Config::default()
})?;
```

A field of `Config` left unset reads world-local's variable:

| Variable | Default | What it sets |
| --- | --- | --- |
| `WORKFLOW_LOCAL_DATA_DIR` | `.workflow-data` | The data directory. |
| `WORKFLOW_LOCAL_QUEUE_CONCURRENCY` | 1000 | The deliveries that run at once. |
| `WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS` | on | `0` or `false` doesn't queue the unfinished runs again on opening. |
| `WORKFLOW_LOCAL_ANALYTICS` | on | `0` or `false` turns the `analytics.*` calls off; run usage is still served. |
| `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS` | 30 | The longest a hook's token is kept past its run. |
| `WORKFLOW_MAX_EVENTS` | 25000 | The most events a run may record. |
| `WORKFLOW_SPEC_VERSION` | 11 | The spec version of new runs, from 9 to 11. Set the version older processes read while they run beside newer ones. |
| `WORKFLOW_LOCAL_BASE_URL` | `http://localhost:$PORT`, port 3000 when unset | The base URL whose flow route deliveries are posted to without an executor. |

`world.db` holds world-local's tables, but
world-local can't open it: the SDK's CLI and web UI reach the runs through
the app's World Remote server.

### Serving the flow route

The Local and Postgres Worlds deliver to the first of these that is set:

| | Local | Postgres |
| --- | --- | --- |
| `skip_workers`, or `WORKFLOW_POSTGRES_SKIP_WORKERS=1` | | Runs no workers: other processes on the database deliver. |
| `executor` | Executes in this process. | Executes in this process. |
| `base_url`, then `WORKFLOW_LOCAL_BASE_URL` | Posts to its flow route. | Posts to its flow route. |
| None of them | Posts to `http://localhost:$PORT`. | Runs no workers. |

An app that deliveries are posted to serves `local::handler` or
`postgres::handler`, an axum `Router` of the flow route and the webhooks
(with the `server` feature), or mounts `flow` and `webhook`, which take and
return `http` types, in any framework:

```rust
use workflow::worlds::local::{self, Config, LocalWorld};

let world = LocalWorld::open(Config {
    base_url: Some("http://localhost:8080".into()),
    ..Config::default()
})?;
let app = local::handler(world, workflow::Registry::registered());
axum::serve(tokio::net::TcpListener::bind("0.0.0.0:8080").await?, app).await?;
```

The flow route serves only deliveries that carry the app's queue key in
`x-workflow-auth`, as the Workflow SDK's does. The Local World writes the
key to `queue-auth-key` in the data directory, and the Postgres World keeps
it in the database; `WORKFLOW_QUEUE_AUTH=off` serves every delivery. A
delivery the Local World gets no response to is posted again after 5
seconds and is not counted. The Postgres World starts posting to an app on
the same machine once its port accepts connections, after `open` returned.

`base_url` is only where deliveries are posted. Webhook URLs and
`workflow::get_workflow_metadata()` use `Config::public_url`, or
`WORKFLOW_PUBLIC_URL`, by default `https://$VERCEL_URL` on Vercel and
`http://localhost:$PORT` elsewhere.

## On Postgres

The `postgres` feature stores runs in the tables of the Workflow SDK's
`@workflow/world-postgres`, in the schema `workflow`, and delivers them
with Graphile Worker for Rust (`graphile_worker`): each message is a job of
the task `workflow_flows` in world-postgres's shape, so its queue behaves
as world-postgres's does. A database belongs to one language: its runs only
run where their workflows are defined. Opening the World migrates its tables and
Graphile Worker's, starts the worker, and queues again the runs that have
not ended, except runs parked on a hook or wait with nothing due and no
delivery running. Every write is decided by the World rules in one transaction.
Processes may share the database: each runs a worker if it has an executor
or a base URL and not `Config::skip_workers` (see
[Serving the flow route](#serving-the-flow-route)). Reads of a stream that wait are woken by `NOTIFY`.

```rust
use workflow::worlds::postgres::{Config, PostgresWorld};

let world = PostgresWorld::open(Config {
    executor: Some(Arc::new(workflow::Registry::registered())),
    ..Config::default()
})
.await?;
let run = place_order.start_on(&world, "order_1".into(), 2, 4_200).await?;
println!("{:?}", run.return_value().await?);
world.close().await;
```

A field of `Config` left unset reads world-postgres's variable:

| Variable | Default | What it sets |
| --- | --- | --- |
| `WORKFLOW_POSTGRES_URL` | `DATABASE_URL`, `POSTGRES_URL`, `WORKFLOW_POSTGRES_DIRECT_URL`, then `postgres://world:world@localhost:5432/world` | The database. |
| `WORKFLOW_POSTGRES_DIRECT_URL` | See [Connection poolers](#connection-poolers) | The database without a pooler, for migrations and `LISTEN`. |
| `WORKFLOW_POSTGRES_PREPARED_STATEMENTS` | on | `0` or `false` stops queries using named prepared statements, for [poolers](#connection-poolers) that don't support them. |
| `WORKFLOW_POSTGRES_MAX_POOL_SIZE` | 10 | The most connections the World opens. Raise it with the worker concurrency. |
| `GRAPHILE_WORKER_SCHEMA` | `graphile_worker` | The schema of Graphile Worker's tables. |
| `WORKFLOW_POSTGRES_WORKER_CONCURRENCY` | 50 | The jobs the worker runs at a time. |
| `WORKFLOW_POSTGRES_POLL_INTERVAL_MS` | 500 | How often an idle worker looks for jobs. |
| `WORKFLOW_LOCAL_BASE_URL` | | The base URL whose flow route jobs are posted to without an executor. |
| `WORKFLOW_POSTGRES_SKIP_WORKERS` | | `1` runs no worker: processes with workers deliver this one's runs. |
| `WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS` | 5000 | How long `close` waits for running deliveries. |
| `WORKFLOW_POSTGRES_DATA_RETENTION_DAYS` | | How long an ended run's data is kept. |
| `WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS` | | How long an ended run is kept. |
| `WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS` | 30 | The longest a hook's token is kept past its run. |
| `WORKFLOW_MAX_EVENTS` | 25000 | The most events a run may record. |
| `WORKFLOW_SPEC_VERSION` | 11 | The spec version of new runs, from 9 to 11. Set the version older processes read while they run beside newer ones. |
| `WORKFLOW_POSTGRES_ENCRYPTION_KEYS` | | Root keys encrypting runs' payloads, as world-postgres reads them; read when the World opens unless `Config::encryption_keys` is set. |
| `WORKFLOW_POSTGRES_JOB_PREFIX` | `workflow_` | The prefix of the World's Graphile tasks. |
| `WORKFLOW_POSTGRES_DEPLOYMENT_ID` | | The deployment this process serves: its jobs get their own tasks. |
| `WORKFLOW_QUEUE_NAMESPACE` | | The queue namespace the World's runs are delivered on. |
| `WORKFLOW_POSTGRES_JOB_LOCK_STALE_SECONDS` | `300` | How long a job's lock may go unrenewed before another process delivers the job; `0` neither renews nor releases locks. |

With a retention set, a Graphile Worker job sweeps every 5 minutes; a
run the sweep deleted refuses later writes as an ended run does.

As world-postgres does, the World runs no lock ticks: a lock call that
waits retries on its own. `Config::max_lock_waiters` and `max_lock_concurrency`
set the World rules' limits of those names, unset by default as in
world-postgres.

Runs are encrypted when keys are configured, with world-postgres's keys:
`Config::encryption_keys` or `WORKFLOW_POSTGRES_ENCRYPTION_KEYS` holds a
JSON list of `{"id", "from", "key"}` entries (`from` an ISO 8601 time or
epoch milliseconds, `key` 32 bytes in base64 or `null`), and each run uses
the newest entry from before its ID's ULID time, through HKDF-SHA256 with
the info `workflow-postgres|<runId>`. A run created before the oldest
entry, or under a `null` key, is stored unencrypted.
`Config::get_encryption_key_for_run` resolves keys some other way; it
can't be combined with a key list.

```rust
use workflow::worlds::postgres::{Config, EncryptionKeyEntry, KeyFrom, RootKey};

let config = Config {
    encryption_keys: Some(vec![EncryptionKeyEntry {
        id: "2027-01".into(),
        from: KeyFrom::Time("2027-01-01T00:00:00Z".into()),
        key: Some(RootKey::Base64(root_key_base64)),
    }]),
    ..Config::default()
};
```

Jobs are tasks of the job prefix: `workflow_flows` and
`workflow_retention_sweep` by default. With a deployment ID the prefix
gains it (`workflow_v1_flows` for `v1`), each deployment's workers run only
their own tasks, and the World declares deployment affinity: a message
pinned to another deployment goes to that deployment's task, and one
pinned to `postgres` to the unpinned task. `postgres::job_prefix_of` gives a
deployment's prefix.

The worker takes jobs of its tasks directly, each slot as its own Graphile
worker, woken by Graphile's `NOTIFY`. As world-postgres does, it:

- serializes each run's orchestrator deliveries with a run delivery lease
  (`workflow_run_delivery_leases`): a delivery of a run another job is
  delivering leaves its wake on the lease, which the owner runs next or
  re-adds when it lets the lease go, and leases whose owner died are
  recovered every minute. The lease is what runs a run's orchestrator
  deliveries one at a time, so an inline step a delivery still runs is
  never run again beside it;
- renews the locks of the jobs it runs and releases stale ones, as
  `jobLockStaleSeconds` sets, and completes a job only while it still
  holds its lock;
- skips a job whose idempotency key this process already delivered;
- without an executor, posts each job to the flow route with
  world-postgres's `x-vqs-*` headers.

`stop` stops the worker, waiting `shutdown_grace` for running deliveries, and `close` also
closes the pool the World opened. `worker_ids` lists the worker's slots.

The World serves `runs.getMany` in one query, waits for a run's end over
`LISTEN`, feeds a running delivery the run's new events over `LISTEN`
(`events.subscribe`), and serves analytics: run, step and event metadata
from their tables, attribute keys, and hooks and waits rebuilt from their
events.

The World has no invoke mode or executor lane, which need the invocation
mailbox the Rust runtime does not have, and does not move the jobs of
world-postgres's older per-run Graphile queues. See
[`examples/postgres.rs`](examples/postgres.rs).

### Connection poolers

Poolers in transaction mode, such as PgBouncer, do not support `LISTEN`. Behind
one, set `Config::direct_connection_string` to the database's direct or
session-mode URL. The World migrates and listens over it, and runs its other
queries through the pooler. For a pooler that doesn't support prepared
statements, such as Supabase's shared pooler, also set
`Config::prepared_statements` to `Some(false)`. A `pool` you pass in must then
have a `statement_cache_capacity` of 0.

When the connection string comes from the environment, so does the direct one:

| Connection string from | Direct connection string, the first set |
| --- | --- |
| `WORKFLOW_POSTGRES_URL` | `WORKFLOW_POSTGRES_DIRECT_URL` |
| `DATABASE_URL` | `WORKFLOW_POSTGRES_DIRECT_URL`, `DATABASE_URL_UNPOOLED`, or `POSTGRES_URL_NON_POOLING` unless `POSTGRES_URL` names another database |
| `POSTGRES_URL` | `WORKFLOW_POSTGRES_DIRECT_URL`, or `POSTGRES_URL_NON_POOLING` |

`WORKFLOW_POSTGRES_DIRECT_URL` alone is used for everything. With
`connection_string` or `pool` set, only `direct_connection_string` is used.

## On Vercel

The `vercel` feature stores runs with Vercel's workflow API and carries
their messages on Vercel Queues, which pushes each one to the deployment's
flow route, `/.well-known/workflow/v1/flow`. In a deployment,
`VercelWorld::new` reads all it needs from the variables Vercel sets, and
needs no `Config`. Elsewhere, name a Vercel token and the project:

```rust,ignore
let world = VercelWorld::new(Config {
    token: Some(token),
    project_config: Some(ProjectConfig {
        project_id: "prj_...".into(),
        team_id: "team_...".into(),
        environment: "preview".into(),
        git_branch: "main".into(),
    }),
    ..Config::default()
})?;
```

With a project ID and a team ID, requests go through Vercel's API, which
needs the token. Without a team ID, they go to the workflow server. Set
`vercel_api_url` to send the API's requests to a proxy that authenticates
them itself: they then need no token. `VERCEL_TOKEN` authorizes only run key
and latest deployment requests, when `Config::token` is unset.

Stream writes go over the backend's stream socket
with the OIDC token, and through HTTP while it opens, when it fails, through
Vercel's API proxy, or with `WORKFLOW_STREAMS_TRANSPORT=http`.
A write whose connection drops, times out or is answered with a 5xx before
the backend acknowledges it may or may not be stored. Once the backend has
shown that it deduplicates the writer's writes, the World sends such a write
again, up to 4 times in 15 seconds, and it is stored once. When it can't, or
the resends don't settle it, the write fails with an error named
`StreamWriteOutcomeUnknownError`, as does every later write of that writer,
and the step is retried. The API proxy and `WORKFLOW_STREAMS_TRANSPORT=http`
send no write again.
`events.subscribe` reads a run's live feed over the backend's events
socket, except through the API proxy or with
`WORKFLOW_EVENTS_TRANSPORT=http`; `runs.waitForTerminalStatus` holds the
read on the backend; `runs.cancelMany` cancels up to 500 runs in one
request. A request may take 60 seconds, or `WORKFLOW_REQUEST_TIMEOUT_MS`,
from 10 seconds to 2 minutes, and one to Vercel Queues 30 seconds, or
`WORKFLOW_VERCEL_QUEUE_TIMEOUT_MS`, from 5 seconds to 2 minutes.
`WORKFLOW_SPEC_VERSION` sets the spec version of new runs, from 9 to 11, 11 by
default. `Config::public_url`, or `WORKFLOW_PUBLIC_URL`, sets the app's
public URL, `https://$VERCEL_URL` by default. The flow route's
response to an orchestrator message names the steps it ran, at most ten, in
`x-vercel-internal-workflow-step-ids`, as world-vercel's
`recordStepExecution` does. Serve the
route with the handler
`workflow::worlds::vercel::flow` returns, which takes and returns `http` types,
from any framework, and add its `queue/v2beta` trigger to `vercel.json`:

```rust
let world = workflow::worlds::vercel::VercelWorld::new(Default::default())?;
let flow = workflow::worlds::vercel::flow(world.clone(), workflow::Registry::registered());
// In the flow route, with the request as `http::Request<bytes::Bytes>`:
let response = flow.handle(request).await;
```

Vercel sends a function its OIDC token in each request's
`x-vercel-oidc-token` header. The World's handlers take it from there. An
app's own routes give each request to the World `set_world` set with
`workflow::use_request`, such as in an axum layer:

```rust
let app = app.layer(axum::middleware::from_fn(|request: Request, next: Next| {
    workflow::use_request(request.headers());
    next.run(request)
}));
```

Without a request that brought a token, the World reads the file
`VERCEL_OIDC_TOKEN_FILE` names, or else the `VERCEL_OIDC_TOKEN` variable, as
the Workflow SDK does. It does not refresh an expired token with the Vercel
CLI's login, as the SDK does in development.

Or let `@eriicafes/workflow-native/vercel/rust` build the flow route and the webhook
route as Vercel functions after the app's build, with the trigger, from the
workflows and steps of library crates:

```ts
// vercel.ts
import { withWorkflow } from "@eriicafes/workflow-native/vercel/rust";

export const config = withWorkflow({}, { packages: ["orders"] });
```

## Webhooks

Each World serves its webhooks at the Workflow SDK's
`/.well-known/workflow/v1/webhook/{token}`. Each of
`workflow::worlds::local`, `postgres`, `vercel` and `remote` exports
`webhook(world)`, a framework-free handler on `http` types that the hook
token in the URL authorizes, and with the `server` feature
`workflow::server::webhooks(world)` is an axum `Router` of it to merge at the
root of the app.

An app serves its World's RPC only for other processes to use the World; see
[World Remote](#world-remote).

Runs started with `StartOptions::new().deployment_id(DeploymentId::Latest)` start on the newest
ready deployment in the same environment, as the Workflow
SDK's `deploymentId: 'latest'` does: Vercel's API resolves it from the
current deployment with the OIDC token, or, outside a deployment, from the
project's newest ready deployment in its environment, on
`ProjectConfig::git_branch` for a preview. Code running in a deployment sets
none of these, so the same code starts runs in production and in previews.
Worlds without deployments start them on the current deployment.

## Writing a World

A World implements `workflow::worlds::World` and its namespaces, as
`@workflow/world` defines them. `World` extends `Storage` (`runs`,
`steps`, `events`, `hooks`), `Queue` (`get_deployment_id`, `queue`,
`queue_batch`) and `Streamer` (`streams`), as the SDK's `World` extends
its `Storage`, `Queue` and `Streamer`, so a World implements each of
them. The members `@workflow/world` marks
optional have defaults a World overrides when its backend does better:

| Member | Default |
| --- | --- |
| `Runs::get_many` | Reads each run with `get`, `None` for a missing one (`workflow::worlds::get_runs_each`). |
| `Runs::wait_for_terminal_status` | Reads the run until it ends or the timeout passes. |
| `Runs::cancel_many` | Unsupported: callers cancel one run at a time. |
| `Events::subscribe` | No live feed: deliveries poll the log's tail. |
| `World::record_step_execution` | Nothing. Called before each step attempt runs, in the delivery's task. |
| `World::start`, `World::close` | Nothing. |
| `World::use_request` | Nothing. Called with a request's headers before a handler answers it. |
| `World::public_url` | `WORKFLOW_PUBLIC_URL`, else `https://$VERCEL_URL` on Vercel, otherwise `http://localhost:$PORT`, port 3000 when unset. |

The Local World waits for a run and has a live feed; Vercel's World reads
many runs at once, waits on the backend, cancels many runs and has a live
feed; the Remote World forwards the run members its server lists. A World
that overrides `get_many`, `cancel_many` or `subscribe` reports it in
`World::features` (`get_many`, `cancel_many`, `events_feed`): a World
Remote server lists only those, and callers such as `workflow::cancel_runs`
choose by them. `public_url`
is the app's absolute public URL, which webhook URLs are made under; `workflow::worlds::normalize_base_url` checks one a World is
configured with.

A World's queue delivers a run's orchestrator messages one at a time, as
Vercel Queues does under the run's concurrency key and the Local and
Postgres Worlds do with a gate per run; step messages run beside them. The
in-band fence refuses a second delivery's writes, but can't stop it from
running again an inline step the first delivery still runs.

A World crate checks itself with the World conformance suite; see
[World conformance](#world-conformance).

## World Remote

World Remote serves a World to another process over HTTP (see
[`spec/world-remote.md`](https://github.com/eriicafes/workflow-sdk-native/blob/main/spec/world-remote.md)).

### Serving

With the `server` feature, `workflow::worlds::remote::serve` returns an axum
`Router` that serves any Rust World, to nest under a path of the app's
choosing. It requires the token of its `ServeOptions`, which defaults to
`WORKFLOW_REMOTE_TOKEN`, and refuses every request when that is unset.
`middleware` runs after the token check. `token: None` requires no token:
without middleware of its own, whoever reaches the World can then read and
change every run. A World whose workflows
run in another app executes its deliveries with a `RemoteExecutor`, which
posts each one to that app's flow route:

```rust
use workflow::worlds::local::{Config, LocalWorld};
use workflow::worlds::remote::{self, RemoteExecutor, ServeOptions};

let flow = "http://localhost:3000/.well-known/workflow/v1/flow";
let world = LocalWorld::open(Config {
    executor: Some(Arc::new(RemoteExecutor::new(flow, Some(token.clone())))),
    ..Config::default()
})?;
let options = ServeOptions {
    token: Some(token),
    ..ServeOptions::default()
};
let app = axum::Router::new().nest("/v1/workflow", remote::serve(world, options));
axum::serve(tokio::net::TcpListener::bind("0.0.0.0:8080").await?, app).await?;
```

The flow route can also be a closure of the deployment a delivery is
addressed to, such as `|deployment: &str| Ok(format!("https://{deployment}.app.example.com/.well-known/workflow/v1/flow"))`,
with the World declaring deployment affinity, as the Local and Postgres
Worlds do with `Config::deployment_affinity`, so each run stays on the deployment that
started it.

`workflow::rpc::Server` is the same RPC as a framework-free handler on `http`
types, without any check of its own. It serves the stream socket when the
request carries hyper's upgrade in its extensions, as axum's do, and refuses
it otherwise, so writers use plain calls.

### Connecting

With the `remote` feature, `RemoteWorld::connect` takes a
`workflow::rpc::Client`, which holds the server's URL, token, headers and
HTTP client, and a `Config` with the app's deployment and public URL. The URL
ends with the path the server is nested under, and the token defaults to
`WORKFLOW_REMOTE_TOKEN`. Connecting makes one request, which tells the World
what the server's World supports:

```rust
use workflow::rpc;
use workflow::worlds::remote::{Config, RemoteWorld};

let client = rpc::Client::new("https://workflows.example.com/v1/workflow");
let world = RemoteWorld::connect(client, Config::default()).await?;
workflow::set_world(world.clone());
```

`rpc::Client::new("")` takes the URL from `WORKFLOW_REMOTE_URL`, and a
`Config` without a deployment ID takes `WORKFLOW_REMOTE_DEPLOYMENT_ID`. An
app that executes sets `Config::public_url` or `WORKFLOW_PUBLIC_URL`, which its
webhook URLs are made under: `remote::flow` and `remote::handler` panic without
either.

A member the server's World lacks falls back as it does on that World:
without `runs.getMany` each run is read with `runs.get`, without
`runs.cancelMany` `workflow::cancel_runs` cancels one run at a time, and
without `events.subscribe` there is no live feed. Streams are written over the
server's stream socket when it serves one, and through the RPC while the
socket opens or when it fails. A write that gets no answer or a 5xx may or may
not be stored. When the server's World records what each writer has stored,
through `StreamWriteDeduper`, such a write is sent again, up to 4 times in 15
seconds, and stored once. Otherwise, or when the resends don't settle it, the
write fails with an error named `StreamWriteOutcomeUnknownError`, as does every
later write of that writer, and the step is retried.

An app that also executes serves its flow route with
`workflow::worlds::remote::flow`, which requires the client's token. Without
a token it refuses every delivery, unless `authorize` decides instead:

```rust
let flow = workflow::worlds::remote::flow(world.clone(), workflow::Registry::registered());
// In the flow route, with the request as `http::Request<bytes::Bytes>`:
let response = flow.handle(request).await;
```

With the `server` feature, `remote::handler(world, executor)` is an axum `Router`
of the flow route and the webhooks, to merge at the root of the app.

See [`examples/remote.rs`](examples/remote.rs).

## License

MIT
