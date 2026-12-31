# Worker protocol

How one delivery executes. Types are in `crates/protocol/src/worker.rs`.
This is a draft (`PROTOCOL_VERSION` 0): messages change freely until the
first bindings run on it.

## Parties

- **Core**: a sans-IO state machine, one per delivery. It owns every rule of
  execution and does no I/O: no clocks, threads, randomness, network or files,
  and no calls into user code.
- **Host**: the binding's driver loop. It carries out the actions the core
  asks for: World calls, Store reads and commits, timers and the push of the
  run's events. It passes replays and step invocations to the SDK. It is the
  only party that talks to the World: in process, or over the World RPC.
- **SDK**: the language-facing library. It runs workflow code and step
  functions, converts its language's values to and from devalue text, and
  keeps workflow code deterministic in its language's way.

The core is the only party that decides anything about a run. The host and
SDK only carry out what it asks for, so every language executes runs the same
way.

## The loop

A `Host` message describes what a host's deliveries have in common: its
environment, its World's capabilities, methods and Store, and the workflows
and steps the SDK registered. The host sends it once, and starts every
delivery on it.

A delivery runs as a loop of turns. The host starts the machine with a
`DeliveryStart` and gets the first `Turn`; it carries out the turn's actions
and feeds what came of them back as answers in a `Feed`, which returns the
next turn:

```text
turn = start(Host, DeliveryStart)
loop:
  for action in turn.actions:
    WorldCall{id, call, once}
                         -> make the call, at most once
                            per process under `once`;    later WorldResult{id, result}
    Read{reads}          -> (Store Worlds) read in the write's transaction,
                            opening it;                  Store{records}
    Commit{commit}       -> (Store Worlds) commit, closing it;
                                                         Store{answer}
    Replay{jobs}         -> sdk.replay(jobs)             // may call machine.command(..)
                                                         Replayed{result}
                                                         // a suspended workflow stays
                                                         // with the SDK, parked
    SandboxReplay{engine, run, events}
                         -> engine.replay(events)        SandboxReplayed{result}
                                                         // a run on a sandboxed engine
                                                         // (see QuickJS runs)
    StartStep(step)      -> start the step function;     later StepDone{stepId, outcome,
                                                         codeStartedAt}
    RunStarted           -> let the attempts that await the run's start
                            write to the run
    CancelCall{id}       -> cancel the call; its answer is dropped
    Log{records}         -> log the records now
    StepAttributes{stepId, attributes}
                         -> set them on the returned step's span, then end it
    Timer{id, at}        -> arm a timer;                 later Fired{id}
    Watch{runId, afterSlot}
                         -> subscribe to the World's push of the run's
                            events after the slot;       later Events{events},
                                                         Watched{live}
    Done{outcome, runEnded, lingered, logs, exitReason, handoff}
                         -> log the log records not logged yet; call the lifecycle hooks of
                            the runs that ended; set the linger times and
                            the exit reason on the delivery's span;
                            ack, redeliver or fail the message; stop
  turn = feed(Feed{now, answers})   // what is ready, waiting for one answer
                                    // when nothing is
```

- A turn holds any number of actions, which are independent: the host may
  carry them out concurrently and in any order, and feeds their answers as
  they come, any number at a time and in any order. A turn may hold a
  replay and a write of the delivery's together (see Running ahead): the
  host feeds the write's answer as it comes, also between the replay's
  commands, and the core keeps it until the workflow yields. While a Store
  transaction is open, the turns that answer its reads hold only its next
  read or its commit.
- The core decides everything else: it keeps the steps that returned until
  it takes them, compares the events the push brings with those it knows,
  polls the run's log itself (`events.list`) on its own timers, and replays
  when it decides. A host without a push ignores `Watch`.
- `RunStarted`, `CancelCall` and `Log` are not answered. `RunStarted` comes
  once the World answered the `run_started` of a turbo delivery: the World
  takes nothing else for the run before it, so an attempt with
  `awaitsRunStart` holds what its step's code writes to the run until then,
  as the SDK's `runReadyBarrier`. A `StartStep` never awaits a `RunStarted`
  that came before it, in the same turn or an earlier one. `CancelCall`
  names a read the core gave up on: the host may cancel it. `Log` carries the
  records a delivery makes before it goes on for long (it starts over in
  place, or waits to send a write again), and `Done.logs` those after them.
- A World's error carries the HTTP `status` it answered with, when it has
  one, which the core's messages name as the SDK's do. An answer that breaks
  the World's contract, such as one the host can't decode, is an error with
  the sentinel `world_contract`: it is an answer, not a failure to retry.
- Every `Feed` carries the host's `now`. That is the core's only clock.
- `DeliveryStart.entropy` is 32 random bytes from the host. The core seeds
  the nonces and ephemeral keys of the payloads it encrypts from it, which
  keeps it free of randomness of its own. Workflow code's randomness comes
  from the run's seed instead, the same on every replay.
- On a Store World, `Host.store` holds the Store's configuration,
  and the core decides the delivery's `events.create`,
  `events.createBatch` and `locks.tick` itself, one at a time, asking the
  host to read records and commit them on the Store (`Read`, `Commit`,
  answered with `Store`); its `WorldCall`s are then only the other World
  calls. A World that serves its own writes leaves it out, and its writes
  are World calls. `spec/world-rules.md` describes Stores.
- The core does a delivery's work beside its machine the same way, with
  World calls and timers: it answers a health check (below) and tells the
  workflow that started a run that the run ended (see Child runs).
- `Done.runEnded` is the
  runs whose `run_completed` or `run_failed` the delivery wrote, a write the
  World took: their workflow, status, and for a failure its stored error and
  code, which the host's lifecycle hooks report. `Done.lingered` is how
  long an orchestrator lingered (see Lingering), for the host's span.
- A background attempt that ran ahead of a `step_started` which had failed
  by the time it returned gets `workflow.step.start_committed` (false) when
  the World refused the start, and `workflow.step.start_outcome_unknown`
  (true) when it gave no answer, in the turn's `StepAttributes`. A start
  that fails after the attempt returned reports only the warning.
- `Done.logs` are the records the SDK's runtime and step loggers log during
  a delivery, in order, each with its level (`debug`, `info`, `warn` or
  `error`), its logger (`namespace`: `runtime` unless it says `step`),
  text and structured attributes (`workflowRunId` and the others the SDK
  logs with it). The host logs a record with a `once` key only when it
  hasn't logged that key, remembering up to 10,000 keys, as the SDK does.
  The SDK prints warnings and errors always and debug and info records only
  when debug logging names their logger (`workflow:runtime:*`,
  `workflow:step:*`); a host logs them at those levels.
  Each has the SDK's text, level and attributes. Where the SDK's two engines
  log differently, the core logs as the one the run is on: the SDK's
  QuickJS orchestrator logs its own steps ("QuickJS runtime: ...") and
  leaves out most writes the World refused because it held them.
- `Done.exitReason` is why an orchestrator delivery ended early or
  restarted in place, as the SDK's exit reasons: `deadline` (a handoff at
  the end of the inline window), `quickjs-continue` (the same, or a spent
  replay budget, for a run on QuickJS), `superseded:<message>` (a write the fence refused),
  `start-conflict-restart` (a `run_started` that conflicted with an earlier
  start; once per delivery, as the SDK: a second conflict ends the delivery
  with `Retry`), `run-ahead-restart:<reason>` (a write sent ahead that the
  World refused or answered in a way that breaks what the workflow took, or
  on a sandboxed engine another writer's event that displaced one). The span
  carries the reason up to its first `:`, and a debug log the whole. `Done.handoff` reports a delivery that handed its run to the next
  delivery of its message (`Redeliver{after: 0}`). Whenever either is set,
  the host sets `workflow.delivery.exit_reason` and
  `workflow.delivery.handoff` on the delivery's span, as the SDK's
  `runSpec9Delivery` does.
- `Done.disableRunAhead` reports a World that recorded an outcome written
  ahead (see Running ahead) at a time other than the `occurredAt` it was
  sent, as the SDK's `disableRunAheadFor` records: the workflow read a
  `Date.now()` its replay never reproduces. The delivery stops its
  run-ahead, drops the inline attempts whose start that write carried,
  and continues in place from a fresh load (`run-ahead-restart`); the host
  sets `Limits.runAheadDepth` to 0 for that World in the deliveries it
  starts after, for the rest of the process.
- `Done.disableRunAheadLiveOrder` reports a World that answered a write
  carrying `consumedThrough` without it, as the SDK's
  `disableRunAheadLiveOrderFor` records: the host declares no
  `capabilities.consumedThrough` for that World in the deliveries it starts
  after, for the rest of the process.
- The warnings among `Done.logs` are those the SDK's orchestrator logs
  about the run's log before each replay, in its order and with its text
  and attributes, each under a `once` key naming the run, the warning and
  its milestone: a run
  nearing its event limit (at half, 80% and 95% of it), a step the run
  keeps repeating (`Limits.repeatedStepWarningThreshold`, 100 by default,
  again at 5 and 10 times that; steps of one name that run concurrently
  count once; only step names created in the events not counted before
  are checked), and a step that keeps running out of retries
  (`retryExhaustionWarningThreshold`, 10 by default: a `step_failed` after
  a retry and a new start, with its attempt past the step's `maxRetries`,
  or any such failure of a step the registry doesn't list). `0` turns a
  step warning off. The event-limit warning ends with the SDK's
  `QUICKJS_SNAPSHOT_REMEDIATION`, which suggests the SDK's snapshotting
  QuickJS VM, only for a run on `node` when `DeliveryStart.workflowVms`
  reports a host that runs it.
- `Done.memory` is what the process remembers of an orchestrator
  delivery's run from now on, as the SDK keeps it in module state: the
  host keeps it by run, for each World, for at most 10,000 runs (the SDK's
  `MAX_ENTRIES`, least recently used forgotten), in place of what it
  kept, and hands it to the run's next orchestrator delivery as
  `DeliveryStart.memory`. Unset leaves what the host keeps; empty forgets
  it. It holds the run's step counts for the repeated-step warning (the
  SDK's `RunTracker`): a log that continues the counts as a pure append is
  counted from where they stopped, another full log afresh, and the log
  after a restored checkpoint is a partial slice, added to the counts
  after the last event they hold, or whole when they hold none of it. The
  core hands counts back only for a run on QuickJS that created a step: a
  run on `node` replays its whole log, whose counts come out the same
  afresh. It also holds:
  - `consumed`, the position of the run's log up to which the process
    replayed it (the SDK's `consumed-position`): the highest slot, the
    earliest open wait, whether a lock call waits, and whether the run
    ended. The core records it once a delivery suspended with nothing left
    to do ends acknowledged, and at the writes that complete a wait or end
    the run, and forgets it when the fence refuses a write, a run-ahead
    stops, a start conflicts or a replay diverges. A wake of a run already
    seen to end is acknowledged without a call. A first delivery of a wake
    of a run with a position reads the log's last event alone
    (`events.list`, descending, `limit` 1, `resolveData: none`), and is
    acknowledged when it is still the recorded one and no recorded timer is
    due. A redelivered message may hold a timer the queue coalesced into it,
    so its delivery replays while the earliest open wait is within `rateWait`
    and the near-due window of 5 seconds (or the near-elapsed threshold when
    larger).
  - `fenceRefusals`, how many of the run's deliveries in a row the fence
    refused, as the SDK's `noteFenceRefusal` counts them: a warning at 3 and
    at each power of two above it.
  - `completedWaits`, the waits whose completion the process wrote, whose
    timers take that check even though they name a due wait.
  - `invocation`, the step messages a redelivery already sent again or
    left as too old, for the other re-runs of its message and
    `QueueMeta.invocationStartedAt`: the start of the function invocation,
    which a World that runs coalesced wakes in one invocation reports, and
    from which the time for inline steps is counted.
- `Done.attributes` are the attributes the core decides for the delivery's
  span, by the SDK's names (`workflow.noop_delivery`,
  `workflow.reenqueue.count`). The host sets them as they are.
- The push's `Events` carry each event's ID, which holds its slot, its type
  and the entity it is about, by which the core tells its own writes from
  other writers': it reads the events it does not know from the log.
- `DeliveryStart.runtimeDeadline` is when the host's invocation ends, as the
  World's `getRuntimeDeadline` answers. No write is sent again within
  `inlineStepDeadlineMargin` of it.
- `Host.registry` lists the workflows and steps the SDK registered,
  with each step's `maxRetries`. The core fails a run of an unregistered
  workflow, or a step of an unregistered name, without replaying it.

## Over the C ABI and wasm

Hosts outside Rust drive the machine through `crates/ffi`, whose header is
`crates/ffi/include/workflow_sdk_rs.h`; `crates/wasm` exports the same
functions from a module that imports its zstd from the host (below). One
session holds one delivery:

| Call | Does |
|---|---|
| `wdk_delivery_new(format)` | Creates a session. Format 0 is CBOR, and 1 JSON in a build with the `json` feature; another format gives null. |
| `wdk_host_new(format)` | Creates a host, in the format of its description, as `wdk_delivery_new`. |
| `wdk_host_describe(host, input, len)` | Describes it with a `Host`, before the first delivery starts on it. |
| `wdk_host_free(host)` | Frees the host. Deliveries started on it go on. |
| `wdk_delivery_start(session, host, input, len)` | Starts the delivery on a described host from a `DeliveryStart`. |
| `wdk_delivery_feed(session, input, len)` | Feeds a `Feed`. |
| `wdk_delivery_command(session, input, len)` | Answers a `Command` with its `CommandReply`, while a `Replay` is outstanding. |
| `wdk_delivery_step_command(session, input, len)` | Answers a `StepCommand` with its `CommandReply`, while the step it names runs. |
| `wdk_delivery_free(session)` | Frees the session. |
| `wdk_pure_new(format)`, `wdk_pure_call(session, input, len)`, `wdk_pure_free(session)` | Answers a `PureCall` with its `PureReply`: the core's pure functions (below). |
| `wdk_alloc(len)`, `wdk_free(ptr, len)` | wasm only: memory for the host's input. |

- Each call returns its output in one value, `WfnOutput`: its address and
  length, a `{ptr, len}` struct natively, and in wasm a `u64` with the
  address in the low 32 bits and the length in the high 32. The output's
  first byte is the call's status, and the rest its reply: the machine's
  `Turn` for `start` and `feed`, the `CommandReply` for `command` and
  `step_command`. A feed of any number of answers costs one call.
- The status is 0 when the call succeeded, 1 when the input did not decode,
  2 when the machine refused the message (`ProtocolError`), 3 when the call
  was out of order or its arguments invalid (a null session or input
  included), and 4 when the core panicked. The reply is the error as UTF-8
  text: on 1 to 3 the session stays usable, and on 4, "workflow runtime
  panicked: " and the panic's message, the session holds no delivery. In
  wasm a panic traps instead, and `wdk_panic_message` then returns where
  that text is, the address in the low 32 bits and the length in the high
  32. Reading it clears it, so it reads as empty until the next panic; the
  text stays valid until the next `wdk_panic_message` call.
- Input buffers stay the caller's. The output belongs to the session and
  stays valid until its next call; a null session's is static.
- Both builds speak CBOR only unless built with the `json` feature
  (`workflow-sdk-rs-ffi` or `workflow-sdk-rs-wasm`), for a host without a
  CBOR codec or for debugging. JSON is a third of the wasm module's size.
- The CBOR decoder reads 256 levels of nesting. Deeper input does not decode
  (status 1). A map's entries whose value is `undefined` are left out, and
  other `undefined` values read as null. An enum's tag may come anywhere in
  its map; it costs least to read first. The wasm module's stack is
  256 KiB; the deepest input the core reads needs under 64 KiB of it.
- The wasm module has no zstd of its own: it imports `zstd_compress` and
  `zstd_decompress` from the module `wfn`, which compress and decompress
  payloads where the native build uses libzstd. The Go module
  answers them with klauspost/compress and the JavaScript package with
  `node:zlib`. Both write one frame with its content size and no
  checksum, at level 3, as the Workflow SDK does, so the core never
  compresses in WebAssembly. Their pointers and lengths are `i32` offsets
  and sizes in the module's memory, and each returns an `i32`.

  | Import | Does |
  |---|---|
  | `zstd_compress(data, len, out)` | Compresses the `len` bytes at `data`. Allocates the frame's `n` bytes with `wdk_alloc(n)`, writes them there and their address at `out`, and returns `n`; -1 when the host has no zstd, and the core then writes the payload with gzip, as the SDK does where its runtime lacks zstd. |
  | `zstd_decompress(data, len, max, out)` | Decompresses the frames in the `len` bytes at `data` in the same way, leaving `out` alone for 0 bytes. Returns -1 when the host has no zstd, and the module then decodes them itself; -2 when they are not valid zstd; -3 when they open to more than `max` bytes. |

  The host reads `data` before it calls `wdk_alloc`, which can grow the
  memory. Payload bytes cross once each way: the host compresses from the
  module's memory and writes only the result into it.
- Commands cross one per call. A call costs decoding its message and
  encoding the next, not the crossing, which takes nanoseconds, so batching
  them would save nothing.

## Replays and commands

A replay holds jobs in event-log order. The SDK applies them one at a
time: after each job it lets the workflow code that job unblocks run until it
blocks again, then applies the next job. That way concurrent awaits (`all`,
`race`, select) resolve in the order the log recorded, in every language.

The SDK holds one workflow per delivery. A replay whose first job is
`StartWorkflow{at, input, run, stateRecords}` discards the workflow the SDK
holds, if any, and calls the workflow function from its start: the replay of
the run from its log, with every job the log holds after it. The first replay
of a delivery starts that way. Any other replay holds only the jobs the log
gained since the last one, and the SDK applies them to the workflow it holds,
which carries on where it suspended: its earlier commands are not sent again. A
workflow that returns `Suspended` stays with the SDK, parked, until the next
replay or the delivery's end, which discards it. `StartWorkflow` is never
anything but the first job.

`StartWorkflow`'s `run` is what workflow and step code read of their run:
its ID, workflow name, start time, root run and deployment, and, as the
Workflow SDK's `workflowMetadata`, its `url` (the host's
`DeliveryStart.baseUrl` without its query, fragment and trailing slashes),
`encryption` (whether the run's payloads are encrypted) and `streamPrefix`
(the name of its default user stream, `strm_<ULID>_user`; a stream with a
namespace adds `_` and the namespace in base64url without padding).

Every job carries `at`, the replay clock. Workflow code that reads the time
sees the `at` of the last job applied, starting at the time in the run's ID,
as the SDK's clock does.
Workflow code never reads the host's real clock.

As the workflow runs, the SDK sends a `Command` for each durable operation,
in the order the code reaches it, and gets a `CommandReply` at once:

| Command | Reply | Later job |
| --- | --- | --- |
| `Step{stepName, input, inline, replayOnly?}` | `StepScheduled{correlationId}` or `StepUnrecorded` | `StepCompleted` or `StepFailed` |
| `Sleep{until}` | `WaitScheduled{correlationId}` | `WaitCompleted` |
| `CreateHook{token?, metadata, webhook, force, system, tokenRetentionUntil}` | `HookCreated{hookId, token}` | `HookCreated` or `HookConflict`, `HookReceived` (any number), `HookClaimed` |
| `AwaitHookCreation{hookId}` | `Ok` | — |
| `DisposeHook{hookId}` | `Ok` | — |
| `SetAttributes{changes, allowReservedAttributes}` | `AttributesScheduled{attributesId}` | `AttributesSet` |
| `RateLimit{key, limit, periodMs, expiresAt, burst?, allowReservedKey}` | `RateScheduled{rateId}` | `RateAcquired` or `RateFailed` |
| `Lock{key, concurrency, leaseTtlMs, allowReservedKey}` | `LockScheduled{lockId}` | `LockAcquired` or `LockFailed`, then `LockReleased` |
| `ReleaseLock{lockId}` | `Ok` | `LockReleased` |
| `Random{count}` | `Random{values}` | — |
| `Ulid` | `Ulid{ulid}` | — |
| `AwaitChildRun{runId, child}` | `ChildRunAwaited{awaitId}` | `ChildRunCompleted` or `ChildRunFailed` |
| `CreateAbortController` | `AbortControllerCreated{hookId, token, streamName}` | `Aborted` |
| `Abort{token, reason?}` | `Ok` | — |

Commands are synchronous because workflow code needs the answers straight
away (a hook's token, a step's ID, random values), and because every ID comes
from the run's seed in declaration order.

A `Step` with `replayOnly` is replayed from the log and never scheduled, so it
leaves its `input` empty. When the log doesn't hold the step, the core
declares nothing and answers `StepUnrecorded`, and the SDK sends the step
again with its input. A replay so passes the recorded steps without
serializing their arguments.

`Random` draws values in [0, 1) from the run's seed, the stream the
Workflow SDK's `Math.random` reads, interleaved with the run's IDs. Every
SDK builds its randomness from these values the way the SDK's sandbox does,
so a workflow draws the same values in every language:

- a byte is the floor of a value times 256 (`crypto.getRandomValues`),
  which `RandomBytes{count}` draws;
- a UUID takes 31 values: for each of its 36 characters, a `-` at 8, 13, 18
  and 23, a `4` at 14 without a draw, `0123456789abcdef`[8 + floor(r × 4)]
  at 19, and `0123456789abcdef`[floor(r × 16)] elsewhere
  (`crypto.randomUUID`), which `Uuid` draws;
- any other value (an integer in a range, a shuffle) is the SDK's own, made
  from bytes or values in order.

`Ulid` draws the next ID from the stream the run's correlation IDs come
from, as the SDK's `generateUlid` does. A hook made for the SDK itself
sets `system`, which `hook_created` records as `isSystem`; the core makes
its own, an abort controller's and a parent's child-run completion hook,
that way.

When the SDK can make no more progress, it answers the replay with its
result:

- `Suspended`: it waits on jobs it has not received.
- `Completed{output}`: the workflow returned.
- `Failed{error, errorCode, report}`: the workflow threw or returned an
  error. `errorCode` is the SDK's `classifyRunError` code the run records
  (`USER_ERROR` when unset). With `report`, the error's name, message,
  stack mapped to the workflow's source and cause chain, the core logs the
  failure as the SDK's `failRun` does: `Error while running workflow` at
  error, with `workflowRunId`, `errorCode`, `errorName`, `errorMessage`,
  `errorStack` and `errorCause`.
- `Stopped`: the SDK stopped after a `Diverged` reply.

Within one delivery the core may replay the workflow again with more jobs:
for example, after it runs a step inline. When what the log gained gives the
workflow no job, the core goes on as if it returned `Suspended` again,
without replaying it.

### Replay and divergence

The core matches each command against the log by correlation ID. A command
whose ID the log has already declared must agree with the declaration: same
kind, and for a step, the same name. A command the log has not declared is
new, and the core records it when the workflow suspends.

The jobs follow the log in slot order, except for events marked with
`consumedThrough`. The SDK's orchestrator runs ahead on inline steps: it
hands a step's result to the workflow before the write lands, and with
speculative decisions on, marks the write with the highest slot its log
held then. An event another writer committed in between, above that mark
and below the marked event, reached the workflow after it, so a replay
consumes it after the marked event too, as the SDK's `consumptionOrder`
does. The core runs ahead only where no other writer can commit an event
the workflow takes as a job (see Running ahead), so a replay in slot order
takes the same jobs, and the logs it writes carry no marks.

A mismatch is a divergence: the code is not deterministic, or it changed under
a running run. The core replies `Diverged`, and the SDK stops running workflow
code and returns `Stopped`. A replay that suspends with a declaration of the
log it never reached diverges too, since every job was delivered, with the
SDK's message (`Replay could not consume event: ...`) and the context its
`describeDivergenceContext` gives (no invocation pending at the event's ID,
and the consumer stopped at the event's index among the log's events, with
nothing parked, after the event before it); one that completes or fails
first ends with it, as the SDK's replay does. As the SDK
does, the core then replays again within the delivery, from a fresh read of
the run and its log, once the writes made ahead are answered. When the replay after `Limits.replayDivergenceMaxRetries`
such recoveries (3 by default, as the SDK's
`WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES`) diverges too, it fails the run
with `errorCode` `CORRUPTED_EVENT_LOG`: a `CorruptedEventLogError` whose
cause is the last `ReplayDivergenceError`. As the SDK's
`ReplayRecoveryReporter`, the first `events.create` after a replay that got
past the divergences, and the run's failure, carry
`replayDivergenceCount` and `replayDivergenceEventIds` (the events the
replays diverged at, oldest first, the newest 8), request telemetry a World
may log and never stores. Each recovery logs the SDK's warning "Workflow
replay diverged; replaying again from a fresh load before declaring the
event log corrupted", and the failure the error "Error while running
workflow", with the SDK's fields (`divergenceEventId`, `divergenceCount`,
`isRecoveryReplay` and the rest, with `loopIteration` the passes the
delivery began, 0 on a sandboxed engine, as the SDK's), the failure also
with the error's `errorStack` and `errorCause`, the divergence it wraps.

The core sends a workflow the SDK holds only the jobs it has not taken, as
the Workflow SDK keeps its VM session between the passes of a delivery. The
workflow the SDK holds is a function of the jobs it took, in order, and of
the replies to its commands, which the core checked against the log as it
sent them. Before a replay carries on with it, the core checks that a
replay from the start would reach the same workflow:

- the events whose jobs the workflow took are the first of the log's jobs,
  in consumption order;
- no event the log gained since the workflow last took jobs is the
  declaration of an operation the workflow reached, other than one the
  delivery wrote itself;
- each event the log gained for an operation the workflow reached passes
  the check the workflow's command made of the log: a hook's events, up to
  its disposal, are hook events of its token; a `wait_completed` names its
  wait's `resumeAt`; a `lock_acquired` carries its fencing token and lease;
  a `lock_released` names the fencing token of the slot it releases.

When any of these fails, the log was read again after a write the World
reported incompletely (`hasMore`) or an attribute write the World already
held, or a divergence or a run's end discarded the workflow, the next
replay starts with `StartWorkflow` and replays the run from its start.
Every replay starts that way when `DeliveryStart.optimizations.retainedWorkflow`
is false, as the Workflow SDK's `WORKFLOW_RETAINED_VM=0` sets it.
The checks make a replay that carries on equal to the replay that
would start over: the jobs are the same, in the same order, so a
deterministic workflow sends the same commands, and each new command is
checked against the log as it is sent. A workflow that is not deterministic
within one delivery is caught at the next delivery's replay, as it is in
the Workflow SDK.

An SDK must make its workflow code reach the same commands in the same order
on every replay:

| SDK | How |
| --- | --- |
| JavaScript | The Workflow SDK's sandbox, with deterministic `Date`, `Math.random` and `crypto` backed by the replay clock and `Random` |
| Go | The `workflowcheck` vet analyzer; time and randomness through the workflow package |
| Rust | A single-threaded executor polled in a fixed order; time and randomness through the SDK |
| Swift | A custom serial executor for workflow tasks; time and randomness through the SDK |

## Orchestrator deliveries

An orchestrator delivery (a message without `stepId`) is the run's
orchestrator. Its writes are **in-band**: fenced by the run's in-band count,
so when two orchestrators of a run overlap, the World refuses the later
writer.

1. Read the run (`runs.get`, its metadata only, `resolveData: "none"`, as
   the SDK reads it; the core reads every run so). A terminal run ends the
   delivery with `Ack`.
   The delivery of an intermediate hop of a wait's timer reads nothing: it
   queues the next hop and acknowledges (see Waits). A run of a spec version
   before 9 belongs to the Workflow SDK's earlier orchestrator: the
   orchestrator queues its message again unchanged, with the run's spec
   version as `runSpecVersion` and addressed to the run's deployment, and
   acknowledges. A World with `maxConcurrency` and without `invoke`
   serializes a run's messages by the spec version they are stamped with, so
   an unstamped wake can be delivered beside the delivery that holds the run.
   One that carries no work, for a run of version 9 or later on its own
   deployment, is queued again stamped with the run's version and
   acknowledged before anything replays. Past the delivery limit a send that
   can't succeed is logged and acknowledged, and the run left as it is.
   On a World without the `inBandFence` capability, the
   orchestrator of a later run writes nothing: the delivery ends with
   `Retry` and the SDK's message, as the SDK's in-band writer refuses such
   a World (`assertWorldSupportsInBandFence`). When the run can't be read
   and the message carries `runInput`, the run's creation data on its first
   orchestrator message, the run's `run_created` may never have landed: the
   orchestrator writes a `run_started` carrying that data (resilient start),
   fenced at an empty log and the in-band count right after a run's creation
   (1), and the World creates the run and its `run_created` from it. Once
   it is written, the run the World answers with is the run read, as the
   SDK takes it (`started.run`), and the delivery goes on to step 2; an
   answer without the run, or a refusal with `run_already_started`, has
   the delivery read the run again from step 1. A refusal of the start hook `runInput` carries
   (`hook_conflict` or `START_HOOK_ADMISSION_REJECTED`) means the candidate
   never becomes a run, and ends with `Ack`, logging it as the SDK's
   `ackRefusedStartHookCandidate` does: "Start Hook candidate refused:
   another run owns the token, skipping" at info (with
   `conflictingRunId`), or "Start Hook candidate permanently rejected by
   the World, skipping" at error (with the World's `error`). Without `runInput`, a run that
   can't be read ends with `Retry`. The messages the core queues to continue
   a run never carry `runInput`. Before reading anything, a delivery whose
   `runInput.environment` differs from the host's (`Host.environment`,
   the environment its World writes in) ends with `Ack` and
   the SDK's "Refusing to run this workflow: ..." error in `Done.logs`
   (with the run, its workflow, both environments and its pinned
   deployment): the client created the run in
   another environment, and a resilient `run_started` here would create a
   second copy of it. The check is skipped when either environment is
   unknown, as the SDK's runtime skips it (`refuseCrossEnvironmentDelivery`).

   The first delivery of the run's first message (`runInput`, attempt and
   delivery count 1, queued at most 15 seconds before by the message's
   `createdAt`) starts the run without reading it, as the SDK's turbo
   delivery does, unless `DeliveryStart.optimizations.turbo` is false
   (`WORKFLOW_TURBO=0`), the message carries a hook payload, its spec
   version is before 9, the World lacks `inBandFence`, or the World has
   deployment affinity and `runInput`'s deployment is not the host's. A
   start hook candidate takes this path too, as the SDK's
   `startHookFirstDelivery` does, but its delivery is not turbo: it records
   no `turbo`, and starts no step ahead of its creation. A refusal of its
   start hook ends with `Ack`, and any other conflict reads the run from
   step 1. `Done.turbo` reports a turbo delivery, which the host sets on
   its span as the SDK's `workflow.turbo`, and
   `Done.turboSkippedMessageAgeMs` the age of a first delivery's message
   too old for it, as `workflow.turbo_skipped_message_age_ms`. Such a delivery finds the run pending with
   only its `run_created`, so it writes the `run_started` of step 4 with
   `runInput`'s creation data first, fenced at the in-band count right
   after the run's creation (1) and `eventCount` 1, and reads the run's key
   beside it. A turbo delivery does not wait for the World's answer: the run,
   as `runInput` creates it and started at the delivery's `now`, and the log
   with `run_created` at slot 1, rebuilt from `runInput` as the SDK's
   `turboRunCreatedEvent` rebuilds it, are what the workflow replays. Its
   other in-band writes follow the start's, and the events the answer
   reports join the log like any write's; an incomplete report has the log
   read again before the delivery decides more. A start hook candidate waits
   for the answer, and reads the run from step 1 when it holds less than the
   whole log. A refusal with `run_already_started` has the delivery start
   over from step 1, off this path; one with `in_band_superseded` ends a
   turbo delivery as any refused write, and has a start hook candidate start
   over; one because the run ended ends with `Ack`.
2. Read the whole log and the run's key, the first page and the key
   together. The run's creation data is the log's first event: its
   `run_created`, or a `run_started` at the first slot carrying it, which
   is how a World records a run its resilient start created (the SDK's
   `isRunCreationEvent`). A log that starts with neither (a legacy run,
   or a World whose log starts later) replays on `node` with the input of
   the run, read with `runs.get` and `resolveData: all` before the replay;
   a sandboxed engine is given the events alone. The first page's `snapshot.seqInBand` fences the
   orchestrator's writes. The read
   stops early once it holds as many events as the run's ceiling (see Event
   ceiling). A replay runs the workflow's code for each step's arguments, so
   every read of the log asks for `resolveData: "skip-step-inputs"`, and a
   World may leave the inputs out of `step_created` and creating
   `step_started` events. The delivery reads the creation of a step it runs
   inline without its input back with `events.get` before the step starts.
3. Check the run's deployment (see Deployment affinity), before the
   orchestrator writes anything. Then fail a run whose read stopped at its
   ceiling.
4. Append `run_started` on the run's first orchestrator (a `pending` run),
   with the creation data and spec version of the message's `runInput`
   when it carries one. A refusal because another delivery started the run
   (`run_already_started`) reads the run again from step 1; one of the start
   hook `runInput` carries ends with `Ack`, as in step 1; one because the run
   ended (`entity_conflict` or `run_expired`) ends with `Ack`. Then append the
   `hook_received` of a resume carried on the message (see Hooks).
5. On the `node` engine, end with `Ack` when the log holds a terminal
   event of the run (`run_completed`, `run_failed` or `run_cancelled`),
   such as one a write's report brought in, logging "Run reached terminal
   event, exiting" at debug, as the SDK's node orchestrator checks before
   each pass; its QuickJS orchestrator goes on to the write the World
   refuses. Fail a run whose workflow the SDK didn't register with
   `WorkflowNotRegisteredError` (`WORKFLOW_NOT_REGISTERED`), without
   replaying it. Then, on `node`, check the replay budget (see Replay
   budget); this step and the next run at the start of every replay of the
   delivery.
6. Complete the waits that are due, or that the message names in
   `completeWaits` (see Waits), and claim the slots of waiting rate limit
   and lock calls (see Rate limits and locks).
   Before the replay, fail a run whose log holds as many events as its
   ceiling.
7. Replay the workflow with the jobs of the log: a `StepCompleted` for
   each `step_completed`, a `StepFailed` for each `step_failed`, a
   `WaitCompleted` for each `wait_completed`, and the hook jobs (see
   Hooks), in log order. The delivery's first replay, and one after the
   workflow the SDK holds
   fell out of step with the log (see Replay and divergence), starts with
   `StartWorkflow` and the run's input and holds every job; any other holds
   only the jobs the workflow has not taken, and when there are none the
   delivery goes on to step 8 without replaying it. `StartWorkflow`'s run
   carries the run's start, which workflow
   code reads as `workflowStartedAt`: the run's `startedAt`, else its
   `run_started`'s time, else the delivery's `now`; and its `rootRunId`, as
   step messages carry it (see Step messages). Inline steps get the same.
   The rate limit and lock jobs follow their events (see Rate limits and
   locks). Commands are matched by the ULID of their correlation ID against
   the log's declarations: `step_created`, `wait_created`, `hook_created`,
   `hook_conflict`, an inline step's first `step_started`, and the first
   event of a rate limit or lock call.
8. When it returns `Suspended`:
   1. Record the hooks (see Hooks). When a new hook's token was taken, or
      a creation the workflow awaits landed, go back to step 6 and replay
      the workflow again, so it sees it, keeping the steps and waits it
      declared to record once it suspends again; when the World already held an
      awaited creation, read the run again from step 1 first. Then record
      the pass's rate limit and lock calls (see Rate limits and locks); when
      the World settled one at once, go back to step 6 the same way.
   2. Append the new steps' `step_created`, or an inline step's first
      `step_started`, then the new waits' `wait_created`, in-band, in
      batches of at most 64 events and 512 KiB (counting 1 KiB for each
      event besides its input). A lone event goes out as its own write
      (`events.create`), never as a batch of one, as the SDK's in-band
      writer sends it; on a World without the `createBatch` feature every
      event is its own write, as the SDK writes on a World with no
      `events.createBatch`.
   3. Queue a message for each new step that doesn't run inline
      (`queue.queueBatch`, 16 at a time), keyed by the step's ID and the
      FNV-1a hash of its name's UTF-16 units, kept 7 days, or 1 day for a
      step without retries. Steps owed a message again are queued with them
      (see Step messages).
   4. Run the inline steps (see Inline steps), one attempt at a time,
      replaying the workflow from step 6 after each result is written.
   5. When a wait is due by now, such as one created already due, or a
      write reported another writer's event (see below), go back to step
      6 and replay the workflow again. Otherwise arm the timers the delivery owns and
      end with `Ack`.
9. When it returns `Completed` or `Failed`, append `run_completed` or
   `run_failed` (`USER_ERROR`) in-band. Hooks, steps and waits the workflow
   declared but never awaited are recorded first, as the SDK records them,
   without messages or timers; a step or wait the World refuses because it
   holds it or the run ended is left unrecorded, and any other failure to
   record them but a write the fence refused is logged and leaves the run's
   end as it is. When the World answers the end with a run that ended
   otherwise, the parent run gets no notice. End with `Ack`, after
   waking the runs the write handed lock slots to.

Every in-band write carries `inBand`, the fence (`expectedSeqInBand`) and
the log's length. An event the workflow takes before the World answers (see
Running ahead) carries its `occurredAt`, the time the workflow reads from it:
the host's `now`, or, for the outcome of an inline attempt that returned while
the delivery was busy, when the attempt returned. So does a resume the message
carries, at the time of its `resumeId`. Any other event carries none, and the
World stamps it. An accepted write advances the fence by the slots it allocated: the World's
`allocated`, or, when it reports none, one for each written event the log did
not hold before the write, as the SDK's in-band writer infers it. A
written event the World answers without a payload the write sent takes the
sent one, as the SDK's in-band writer answers with the data it sent
(`withWrittenEventData`). A `run_started` the World answers with the run
alone, as the SDK's Postgres World answers one of a running run, counts as
written, but joins no log; any other write answered without its event
failed. A `hook_created` written on its own by a delivery that is not turbo
carries `sinceCursor`, the cursor of the log it holds, as the SDK's inline
delta: a World that answers with every event after it, the written one
included, and a `cursor`, moves the log's cursor past them, so the next read
starts there. A write whose outcome the World left unknown (a
transient failure, or no answer) is sent again as it was, as the SDK's
writer does: from 250 ms after the failure, doubling up to 4 seconds, or
after the wait the World asks for when that is longer, for 60 seconds from
its first failure and only before the runtime deadline. The delivery decides
nothing more until it is answered, and its span counts them
(`workflow.world_errors.*`). The
events a write reports from the slots it skipped (`events`) are other
writers': the core adds those the log lacks, and since the workflow hasn't
seen them, it replays before it waits on its inline steps or ends, as the
SDK wakes on any event that isn't its own. A report the World marks
incomplete (`hasMore`) has the core read the log again first. A write the
World refuses during the replay (steps 6 to 9) ends the delivery as the
SDK's replay does:

- Another orchestrator wrote first (`in_band_superseded`): `Redeliver{after:
  1000}`, without retrying the write, once the delivery sent the messages of
  the background steps its own writes created. An unstamped message in a
  World that may deliver it beside its run's holder ends with `Retry`
  instead, so the World retries the same message with its count intact.
- A transient failure (`throttled`, or the codes `resource_exhausted`,
  `internal`, `deadline_exceeded` and `cancelled`) that outlived the resends:
  `Retry`.
- A refusal that may mean the run ended under the delivery
  (`entity_conflict` or `run_expired`): the orchestrator reads the run again
  (`runs.get`). A run that ended, or a read the World refuses with
  `run_expired`, ends with `Ack`, logging "Run already finished during
  replay, skipping" at info with the run's `status`, or `runExpired`, and
  the refusal's `message`, as the SDK's `runEndedUnderReplay` does; a
  transient failure of the read ends with `Retry`. A run still going, or a
  read that fails otherwise, fails the run with the refusal.
- Anything else fails the run with the refusal.

A run failed by a refusal is logged as the SDK's `failRun` logs it: "Error
while running workflow" at error, with `workflowRunId`, `errorCode`,
`errorName`, `errorMessage` and `errorStack`.

A run failed by a refusal records it as the SDK does: a plain error named
after the SDK's class for it (`WorldError.name` when the World gives one,
else from its sentinel: `EntityConflictError`, `RunExpiredError`,
`TooEarlyError`, `HookConflictError`, `HookNotFoundError`,
`WorkflowRunNotFoundError`, or `WorkflowWorldError`), with code
`USER_ERROR`. A refused `run_completed` or `run_failed` ends with `Ack` when
the run ended (`entity_conflict` or `run_expired`), since another writer
ended it first, and with `Retry` otherwise.

This is how an orchestrator meets cancellation. `run_cancelled` is written
out-of-band, by `runs.cancel`, and is terminal: workflow code never sees it.
A delivery that reads a cancelled run acknowledges in step 1, and one whose
run is cancelled while it replays acknowledges when the World refuses its
next write. A step delivery meets it the same way: the World refuses its
`step_started` or outcome with `run_expired`, and the delivery acknowledges.

### Attributes

`SetAttributes{changes, allowReservedAttributes}` changes the run's
attributes. The core checks the changes as the Workflow SDK does: keys of 1
to 256 UTF-16 units, without the reserved `$` prefix unless allowed, values
of at most 256 UTF-8 bytes, no key twice, at most 64 values. A failed check
answers `Rejected{message, name: "FatalError", code: "attributes_invalid"}`,
or `code: "attribute_key_reserved"` with the key and the prefix in `fields`
for a reserved key, without drawing an ID. Otherwise the core draws the
write's ID, `attr_<ULID>`, and rejects data over 8192 UTF-8 JSON bytes
(`attributes_too_large`, with `bytes` and `max` in `fields`) unless the log
already holds the write. It answers `AttributesScheduled{attributesId}`.

A write the log holds must match: an `attr_set` of that ID, written by the
workflow, with the same changes and `allowReservedAttributes`; otherwise the
replay diverges ("Unexpected attribute event"). A new write is recorded as
`attr_set{changes, writer: {type: workflow}}` in-band, first in the pass's
batch, and the orchestrator replays again in the same delivery. A write the
World already holds (`entity_conflict`) stands, and the next pass reads the
log again to find it; one the World finds invalid (`invalid_argument`, such
as its per-run limit) fails the run with `FatalError("setAttributes failed
World validation: <message>")`, the World's error as its cause. The
workflow's call resolves with `AttributesSet{attributesId}`, in log order,
which does not move the replay clock. Writes made as the run ends are
recorded before its end.

### Event ceiling

A run may record at most the events its World reports as `maxEvents`, on a
log page or on the result of `run_started`, lowered by `Limits.maxEvents`
(which applies alone when the World reports none). Every event but a `noop`
counts. An orchestrator fails a run whose log holds that many with
`MaxEventsExceededError` (`MAX_EVENTS_EXCEEDED`), in-band; when its read
stopped at the ceiling, the message says the log holds at least that many.

### Payloads that do not decrypt

A payload of the log the orchestrator opens for the workflow (the run's
input, a step's result or error, a hook's payload, and the events a
sandboxed engine replays) that fails to decrypt fails the run, as the SDK's
replay throws its `RuntimeDecryptionError` and `failRun` records it: an
encrypted or sealed payload without the run's key, or one whose layer is
too short or does not open with it. The core logs "Error while running
workflow" and writes `run_failed` with that error (`RUNTIME_ERROR`),
in-band. Retrying would open it no better. A payload that fails to open for
another reason, such as a layer that does not decompress, retries the
delivery. A step's input is not the workflow's: the inline attempt that
reads it fails with the `RuntimeDecryptionError`, which the step's retries
retry, as a step delivery's does, and a sandboxed engine is given it empty.

### Most deliveries

An orchestrator message whose `meta.attempt` is past `Limits.maxDeliveries`
(48 by default, held between 1 and 48, as the SDK's
`WORKFLOW_MAX_QUEUE_DELIVERIES`) does nothing but fail the run, as the
SDK's `writeMaxDeliveriesFailure`, before it hops a wait's timer or starts
a run. It logs "Workflow handler exceeded max deliveries ({attempt}/{max})"
at the error level, reads the run's log and its key by the run's ID alone,
and writes a `run_failed` with a `FatalError` ("Workflow exceeded maximum
queue deliveries ({attempt}/{max})", `MAX_DELIVERIES_EXCEEDED`), in-band,
without replaying. It reads the run first only when the message is
stamped with no spec (see below), as step 1 does, and then reads the key
with the run's deployment. A terminal run, a write refused because the run
ended, and the write's success end the delivery with `Ack`. The run the
write answers with, or the one read, names the parent to notify; a write
answered without either has the delivery read the run for it. A refusal by the in-band fence
ends it with `Retry`, so its redelivery, still past the limit, tries the
failure again from a fresh read, logging the SDK's warning; so does a
retryable World error, with the SDK's "Transient error marking run as
failed after max deliveries" warning. Any other failure is logged at the
error level as the SDK's "Failed to mark run as failed after {attempt}
delivery attempts. ..." and ends with `Ack`, leaving the run as it is.

A run of an earlier spec version (below 9) fails as the SDK's spec 8
orchestrator fails it. Its spec is the one the message is stamped with, as
the SDK's `resolveRunSpec` takes it (`runInput.specVersion`, else
`runContext.specVersion`, else `runSpecVersion`), and otherwise the run's,
read as step 1 does; past the limit such a run is failed instead of handed
on. The delivery reads the run's key by its ID alone (`runs.getEncryptionKey`
with no deployment) and writes the same `run_failed` out of band, as a spec
8 event with no `occurredAt`, without reading the log. Its answers end the
delivery as above.

A host that names the earliest spec version it runs (`Host.minSpecVersion`)
has every run below it failed this way on its first delivery instead of handed
on, with the code `RUNTIME_ERROR` and the message "The run has spec version
{version}, but this SDK runs versions {min} to {max}". The Workflow SDK sets
none: it has an orchestrator of its own for those runs.

Lock ticks have no delivery limit: the SDK runs a tick before it checks
the limit.

### Reading before parking

A pass that ends with nothing left to run reads the log's tail once more
before it waits, lingers or ends the delivery, as the SDK's `loadAfter` after
a pass that wrote something (`wroteSomething`): when the pass created steps
or waits, or the workflow holds a hook, a rate limit call or a lock call
open. An event of another writer that landed since the workflow decided is
replayed now, as its own wake would find this position consumed. A log with
no cursor is read from the start. A sandboxed engine makes no such read: it
feeds its events in order, and its recorded position covers only what it fed.

### Lingering

A pass that ends with nothing left to run, and no rate limit slot to wait
for, lingers in the delivery instead of ending it when the World pushes its
run's events (`events.subscribe`), as the SDK's `lingerForExternalWork`
does. How long is the SDK's `orchestratorLingerUntil`: while the run waits
on a background step (a step not yet done that isn't inline, or was
retried), `Limits.orchestratorLinger` (5 seconds by default); while it waits
on open hooks alone, `orchestratorHookLinger` (5 seconds by default, never
more than `orchestratorLinger`; the child-run completion hook counts only
while the workflow awaits a child); and, when the run's next wait is due
within `orchestratorWaitLinger` (by default and at most
`orchestratorLinger`) of now, plus a second's slack, and by the inline
cutoff, until a second past that wait when that is later. Never past the
inline cutoff (`inlineStepDeadlineMargin` before the end of the inline
window), and `0` for `orchestratorLinger` turns every linger off. A
linger for a wait arms the timers the delivery owns first; another arms
them as it ends.

The session watches the run's log while it lingers, as it does while
inline steps run (`Watch` and the poll), with a `Timer` for the linger's end
or the run's next wait, whichever is sooner. Another writer's event reads
the log again and starts a pass; a wait falling due starts a pass; the
push going down (`Watched{live: false}`) or the time running out ends the
delivery as it would have ended without lingering. Lingering is not replay
work. `Done.lingered` reports how long the delivery lingered for a wait, a
step and hooks, which the host sets on its span as the SDK's
`workflow.linger.wait_ms`, `workflow.linger.step_ms` and
`workflow.linger.hook_ms`.

### Replay budget

An orchestrator delivery may spend `Limits.replayTimeout` (240 seconds by
default, held between 30 and 780) on everything but its inline steps and its
waits for rate limit slots, measured by the `now` of the host's messages. A
delivery that has spent it, at the start of a replay, ends with `Retry`
("Workflow replay exceeded maximum duration ({seconds}s)") on its first
`Limits.replayTimeoutMaxRetries` deliveries (3 by default, as the SDK's
`WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES`), and on later ones fails the run
with a `FatalError`
(`REPLAY_TIMEOUT`), in-band.

A run on QuickJS that spent it is handed to the next delivery instead (see
QuickJS runs), and the check comes where the SDK's QuickJS orchestrator starts
its loop over: each time the workflow blocks, before what it asks for is
written, and once those writes are in the log, before the delivery ends or
waits. So a budget that runs out while a write is on the wire hands the run
off, and a workflow that ends in that replay still ends in the delivery. On
`node` a run whose budget runs out during its last writes suspends as usual.

### Inline steps

An orchestrator runs a new step itself instead of queueing it when the
step's `inline` policy is `always`, or when it is `auto` and a slot is free:
the orchestrator has `Limits.maxInlineSteps` slots (3 by default, at most
16), less the open steps it could run and the steps it queues in the same
pass, and only until `inlineStepDeadlineMargin` (60 seconds by default)
before the end of its inline window, `maxInlineStepsDuration` (2 minutes by
default) from the delivery's start. `never` always queues.

A pass that would start at or past the end of the inline window, with no
inline step running, hands the run to the next delivery instead, as the
SDK's delivery loop does ("Invocation deadline reached"): it arms the timer
of its own chain's earliest open wait, and of each of its open rate limit
and lock calls, that the delivery created, as the SDK's
`armCreatedWaitTimers` does, and ends with `Redeliver{after: 0}`, a
handoff. The next delivery of the message continues from the log. A run on
QuickJS checks the window where it checks its replay budget.

When a step returns, the host waits for the chunks its stream writers hold
to be stored before it feeds the outcome, for at most
`WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS` (30 seconds by default, as the
SDK's `settleReleasedStepStreams`); past it a completed step fails with a
`WorkflowRuntimeError` ("Timed out draining step stream writes after
{ms}ms"). The core does no stream IO, so this is the host's.

An inline step's first `step_started{attempt: 1, inline: true}`, with its
name, workflow and input, creates it, in the batch with the pass's other
declarations; there is no `step_created`. A pass's inline steps run in
parallel, as the SDK runs them: the core asks the host to start each with
`StartStep` (`inline: true`), and the host feeds each outcome with
`StepDone` as the step returns; the core keeps the outcomes it is not ready
to take. `StepDone.wroteToRun` tells that the attempt wrote to its own run
(an abort, or a hook's resume), whose outcome the core then writes before the
workflow takes it. An outcome `NotRun{after}` tells that the host ran no
step code, as another delivery of its process runs the step or a write the
attempt starts behind failed: the core records nothing, and the message is
delivered again. While they run the workflow still reacts to the rest of the run, as
the SDK's `awaitInlineProgress` does: before it waits the core arms the
timers it owns, as it would were the delivery ending, and a `Timer` for when
the run's next wait falls due. It watches the run's log for another
writer's events (a hook payload, a cancellation), as the SDK's
`LiveLogFeed` does: through the World's push of the run's events when the
World has `events.subscribe` (`Watch`), and by reading the log's tail
itself (`events.list`). Without a push it reads every
`Limits.orchestratorPollInterval` (2 seconds by default, 0 for never),
doubling the interval up to 10 seconds while it finds nothing; with one,
every `orchestratorFeedPollInterval` (10 seconds by default), backing off
up to twice that. Each page of a read has the SDK's read deadline with one
attempt, `Limits.orchestratorReadTimeout` (5 seconds by default, 0 for
none), on a `Timer`: a page that hasn't answered by then is abandoned, its
answer dropped whenever it comes, the core reports the SDK's "Event log
read timed out" warning in `Done.logs`, and the read counts as failed. A failed
read, one that finds an event, a write of the delivery without a push, and
a push that fails or leaves a gap put it back at the poll interval. The feed passes an event on only when it takes the
next slot, so a late, repeated or out-of-order push is dropped and the poll
fills in; an event whose ID names no slot is passed on when the delivery
does not know it. When the feed brings an event the delivery does not know,
the core reads the log again and replays with the steps still running.
As the SDK's `loadAfter` does, it reads only the log's tail, the events
after the cursor of the last page it read (`events.list` with that
cursor), adds those it doesn't hold, and hands the workflow it holds only
their jobs; the in-band count it writes with stays as its writes left it.
A cursor the World rejects (`invalid_argument`) reads the whole log
instead, once per delivery.
The read of the tail runs under the deadline of the SDK's
`readWithDeadline` (3 attempts), a `Timer` of `orchestratorReadTimeout`
that doubles with each attempt: an attempt that runs out is abandoned with
the same warning, its pages dropped, and the read is sent again from the
same cursor; past the third the delivery ends with `Retry` and the SDK's
`TIMEOUT` message ("Incremental event log read did not answer within ...ms
(attempt 3 of 3)"). A read that waits for outcomes written ahead (see
Running ahead) gets its deadline once it is sent. With no cursor in hand
the core reads the run and its whole log again, which has no deadline, as
the SDK's full load. The same read after a wait or a linger has it too;
that pass may complete the run or start more steps. When a write before the
wait reported another writer's event, such as one in a slot a step's
`step_started` skipped, the core replays with the steps running at once.
The core writes each outcome as a step delivery does (see Step deliveries): `step_completed`, `step_failed` (with `afterStepBody`), or
`step_retrying` with the orchestrator's message ID as `creatorMessageId`.
As the SDK writes each attempt's outcome as it returns, behind the
writes before it, the outcomes of attempts the host reported while a write
was in flight are written next, before the replay. Once a reply's outcomes are written the orchestrator replays (or replays
first and writes them with what the workflow declares next; see Running
ahead), so the workflow takes the results in the same delivery, and the next pass's steps
start while the others still run; the slots count the running steps. A
retry hands the step to step deliveries for good: the orchestrator queues
its next attempt's message, `notBefore` the retry time.

When the delivery ends while steps still run (the run completed, failed or
was cancelled, or the delivery stops), the core waits for them, without
timers, and writes each outcome as it returns, without replaying, as the SDK's `drainInline` lets every running
body write its own: a World takes a running step's result on a run that
has ended. A retry queues no message then, and a write the World refuses
leaves the delivery's end as it was. Then it returns `Done`.

#### Optimistic starts

A turbo delivery (see step 1 of Orchestrator deliveries) starts its new
inline steps' bodies while the batch that creates them is written, as the
SDK's `optimisticCreation` and `optimisticFanOut` do: the core asks the
host to start them in the turn that sends the batch
(`turboOptimistic`). It does so for a pass whose new steps all allow
retries, with no new wait, no failed declaration, nothing run ahead and
any inline step, and stops for the rest of the delivery once a pass
declares anything but steps and attributes (a hook, wait, rate limit or lock
call). The messages of the background steps beside them go out as each
batch of creations commits.
A step missing from the registry isn't started: it fails once the batch
commits.
`DeliveryStart.optimizations.optimisticInlineStart` false
(`WORKFLOW_OPTIMISTIC_INLINE_START=0`) turns it off, and so does a World
that runs ahead (`batchOutcomeBarrier` or a Store), where the SDK creates
the steps speculatively instead (`preclaimedStart`). The core holds an
outcome that returns before the batch's answer until the answer; when the
World refuses the step's `step_started`, it drops the outcome, logs the
SDK's `START_REFUSED_WARNING` as a warning, and handles the refusal as for
any batch, so the attempt is not in the log.

A step delivery's first attempt that reads no log starts the body while its
`step_started` is written, as the SDK's background start does with
`WORKFLOW_OPTIMISTIC_BACKGROUND_START=1`
(`DeliveryStart.optimizations.optimisticBackgroundStart`), for a step that
allows retries, unless optimistic inline starts are turned off. The core
reads the run's key first, since the body's input needs it. It writes the
outcome only once the start committed; when the World refuses the start,
it waits for the body, drops its outcome and ends the delivery as for an
awaited start's refusal (`throttled` and `too_early` ask for the message
again, `run_expired` acknowledges it).

#### Running ahead

As the SDK's run-ahead, the core hands an inline attempt's result to the
workflow before its `step_completed` (or, for an attempt that failed for
good, `step_failed`) is written: the write and the replay go out in one
turn, and the log holds the outcome at the slot the write will take. What
the workflow then decides is written behind it, and a next inline step's body
starts before its own `step_started` is written (`preclaimedStart`). A
sequence of inline steps then waits on no write.

The delivery has one in-band write on the wire at a time, as each carries
the fence the one before it moved. On a World whose batches stop at a
refused outcome, with `createBatch` (one that declares
`batchOutcomeBarrier`, and every Store World, whose writes the core
decides), the writes that wait behind it join one batch, of at most 16
events and 512 KiB; elsewhere each goes out alone. There, when the World also
decides rate events in a batch (`rateEventsInBatch`), the `rate_created` or
`rate_acquired` of rate limit calls the workflow made from an outcome that
still waits goes out behind it in its batch, as the SDK's `writeRate`: a
refused outcome refuses them with it, and one the World left undecided is
written again. Every other write of the delivery, a full read of its log, and
its end wait until none is left.

A read of the log's tail (`events.list` after a cursor) goes out beside those
writes, as the SDK's `loadAfter` does, and the outcome of an attempt that
returns while the read is out is written at once, above the events the feed
named. The host answers the two in any order. An event the read brings at a
slot the log holds a write ahead at stays out of the log, with all above it:
the answer brings the delivery's own, and another writer's has the delivery
wait for its writes and take the slots the World gave, as below. The next
read then starts after the same cursor. An answer to a write that leaves out
events before its own (`hasMore`) has the tail read before the next pass, not
at once.

It runs ahead of at most `Limits.runAheadDepth` outcomes at once (10 by
default, at most 16, `0` for never), as the SDK's `WORKFLOW_RUN_AHEAD_DEPTH`
bounds its unconfirmed outcomes, and not again in a delivery whose replay
diverged. It runs ahead only when no
attempt that returned is to be retried, the workflow the SDK holds is in step with
the log, the replay budget and the event ceiling allow the pass, the inline
window has not ended, the attempt didn't write to its own run, and the
boundary is inert, as the SDK's `observeOutOfBandWriters` finds it: every
step the log leaves open runs in this delivery, no wait falls due within
`Limits.openWaitClockSkew` (30 seconds by default) of the end of the
steps the delivery runs, and the workflow waits on no open hook. The SDK
says which hooks it waits on as it suspends (`Suspended.observedHooks`,
or a sandboxed engine's `openHooks`), the hooks whose next payload its code
awaits; when it leaves them out, the core takes every open hook as one. No
other writer can then commit an event that gives the workflow a job, so an
event that lands before the write changes nothing the workflow took.
Elsewhere the outcome is written before the workflow takes it.

The World may give a write another slot than the one the workflow took it
at, when another writer's event landed first. The log takes the slots the
World gave, and the workflow the SDK holds goes on when it took the same
events in the same order, or starts over from the log. A sandboxed engine
can't take an event back: its delivery starts over from a fresh load, ahead
of nothing more. So does any delivery whose write ahead the World refused,
other than with the fence, or answered at another `occurredAt`, once; the
second time it hands the run to the next delivery of its message. The span
carries what the SDK's records of it (`workflow.run_ahead.*`,
`workflow.out_of_band.*`).

With speculative decisions, open steps run elsewhere, hooks and waits
leave the boundary inert too, as the SDK's `speculativeDecisions` does: the
World stores `consumedThrough` (`capabilities.consumedThrough`) and the run
allows them (`allowsSpeculativeDecisions`): it records its engine
(`executionContext.workflowVm`), and its own `allowSpeculativeDecisions`
stamp decides, or, without one, the host's
`Limits.allowSpeculativeDecisions` (`WORKFLOW_ALLOW_SPECULATIVE_DECISIONS`),
which turns them off for every run when `false`. Rate limit and lock calls
still make it eventful. Every event of a write that carries outcomes taken
ahead, the declarations the workflow made after taking them included,
then carries `consumedThrough`: the highest slot the log held a committed
event at, never lower than the delivery's last mark (the SDK's
`consumedThroughNow`). The outcome of an attempt that returned while a full
read or another write held it takes the mark of when it returned, or the last
mark written when that is higher, and goes ahead before the next replay, so
the workflow takes it before the events that call then reports. A replay consumes another writer's event that
lands below them after them, where this delivery did (see Replay). The
World must echo each mark: a write answered with an event without it, as
the SDK's `checkConsumedThrough` finds, has the delivery make no more marked
writes and report `Done.disableRunAheadLiveOrder`, stop running ahead, and,
once it took the answer, read the run and its log again and replay from
cold in place, with the info log and exit `run-ahead-restart` the SDK
gives. The
hosts' starts stamp the run's setting, from their start option or
`WORKFLOW_ALLOW_SPECULATIVE_DECISIONS`, and `workflowVm: "node"` with it
when it allows them, as the SDK's `start` does.

Nothing the workflow does becomes visible before the outcomes it ran ahead
of commit: the messages of the steps it queues and the delivery's end go out
after their answer, and the World refuses every event of a batch that
follows a refused outcome (see `spec/world-rules.md`). The inline steps are
the exception. A pass that declares only inline steps that allow retries, at
most 64 events and 512 KiB with their allowances, all but the first within
the depth, starts their bodies before the write that creates them, unless
optimistic inline starts are off, as the SDK's speculative creation does
(`writeCreationAhead`). When the World refuses that write, or the delivery
stops before it, the core drops their outcomes, logs the SDK's
`START_REFUSED_WARNING` as a warning for a start the log doesn't hold, and
runs them again from the fresh load. The timer of a wait the workflow
creates goes before it, as a new wait's timer always does, and a timer that
finds no wait does nothing. A delivery that stops before an outcome commits
leaves the step started inline without a result, which the next orchestrator
runs again.

A step the log shows started inline, without a result and never retried (a
stopped delivery left it), runs again in the next orchestrator: the core
writes its next `step_started` and runs that attempt. Each step runs at most
once per delivery. The World's queue delivers a run's orchestrator messages
one at a time (a concurrency key per run, as Vercel Queues has, a gate per
run, as world-local has, or a delivery lease per run, as world-postgres has:
a delivery of a run another delivery holds leaves its wake on the lease, and
the holder runs it next), so a step a live delivery runs
is never taken for one a stopped delivery left: the in-band fence refuses a
second delivery's writes, but its `step_started` lands before the first
delivery's next write and its attempt runs beside the live one.

### Unserializable step arguments

A step whose arguments failed to serialize is scheduled with the SDK's
`SerializationError` as its `inputError`, and fails rather than runs, with
the log the SDK's `finalizeUnserializableStep` leaves. After the pass's other
declarations, in the same batch, its `step_created` holds the SDK's
placeholder input (an argument list holding a marker, and the flag
`__workflowUnserializableStepInput`) with `inline: true`, and its
`step_failed` (attempt 1) holds the error; the SDK writes the two one at a
time. The orchestrator queues no message for it and replays, so the
workflow takes the error in the same delivery. A step whose creation holds
the placeholder and no result, as a stopped SDK delivery can leave it, fails
with a `SerializationError` instead of running, in an orchestrator or a step
delivery.

### State references

Step inputs and outputs may hold state records (see
[data-model.md](data-model.md), State references), which the core writes and
reads; an SDK sees one only when its host keeps the run's state (below). Replay
registers the run's input and the hook payloads it hands over as sources, and
reads each step output it hands over with its state context, handing over the
value the records stand for. A new step's input is written with the context and
marked `stateRefs: 1`, and a step's output is written with the context its
input was read with: the values an SDK wraps in devalue's `Frozen` type
(`FROZEN_TAG`) are written as state, without the type, and everything else as
it is. With `DeliveryStart.frozenIdentity`, each object of a value the core
rebuilds from state is handed over as `["Frozen", index, token]`, and the SDK
wraps the object with that token when it passes it on, so the core knows it for
the same object. An inline step's input is read with the replay's context, and
its output written against it in a layer of its own.

Handing over whole values costs time in the size of the state for every step
that takes or returns it. A host that has the Workflow SDK's own state
context can keep the state instead, and pay only for what changed: it sets
`DeliveryStart.stateRecords`, with `awaitsRuns`. The core then neither reads
nor writes records, on any engine:

- `StartWorkflow` says so with `stateRecords`. The step outputs and hook
  payloads the workflow is handed are as the log holds them. The host
  registers the run's input under the source `run`, and the payload of each
  `HookReceived` under `hook:` and the job's `eventId`, once it read it.
- The host writes the input of each `Command::Step` as the log is to hold
  it: records, the `stateRefs: 1` marker, and no `Frozen` type.
- Each `StepInvocation`, inline or of a step delivery, says so with
  `stateRecords`: its input is as the log holds it, and the core records the
  output as the host wrote it. The host reads an inline step's input with
  the replay's context, and rebuilds the context from the run's log when an
  input refers to versions it lacks; the core reads no log for it.

The host follows what `StartWorkflow` and each `StepInvocation` say, not what
it asked for: a core from before `stateRecords` ignores it and hands over
values, with their tokens when the host also sets `frozenIdentity`. Without
`awaitsRuns` the core ignores it too, as it reads the outputs of the steps it
waits for child runs with. The records are the same either way, so a run may
move between hosts that keep the state and hosts that don't.

### Step messages

An orchestrator queues a step's message again when its own message may have
been lost. Each new step's message is queued once. On a redelivered
orchestrator (`deliveryCount` other than 1) the core also queues, marked
`stepResent`:

- steps not run inline that were created in the last 23 hours and haven't
  started;
- inline steps whose last event is a `step_retrying` with a
  `creatorMessageId`, retried in the last 23 hours;

with `stepAttempt` the attempt after the last start, and `stepCreatedAt`
for steps created with `step_created` when the message is for their first
attempt. A recovery orchestrator queues every step that is neither finished nor
running inline.

Every step message carries, as the SDK's `stepDispatchMessage` writes it:

- `runContext`: the run's deployment, spec version (1 when the run names
  none), `startedAt` when the run has one, and `rootRunId`, its `$rootRunId`
  attribute or the run's own ID. The run is the one the orchestrator read,
  or the one the World answered its `run_started` with;
- `stepCreatedEventId`: the event that created the step, its `step_created`
  or an inline step's first `step_started`;
- `stepInput`: the step's input from that event, when the message is the
  first this orchestrator sends for the step (not `stepResent`), the run's spec
  version is 3 or later, and the input is at most 128 KiB.

A step message re-routed to its run's deployment keeps these fields.

### Waits

`Sleep{until}` declares a wait, `wait_` and a correlation ULID. Replay
matches it against the log's `wait_created`, whose `resumeAt` stands for the
replay's; a `wait_completed` that names another `resumeAt` than its
`wait_created` diverges.

A wait is armed by a timer: an orchestrator message `notBefore` the wait's
`resumeAt`, with a `waitContinuation` naming the wait. A wait further ahead
than the longest hop is reached in hops anchored on its deadline: the last hop is due with the wait and each earlier one a maximum
delay before the next, and a sender sends the earliest hop still ahead of
it. Every hop but the last carries the wait's `resumeAt` and its own
`hopAt`, and its delivery only queues the next hop. A hop is keyed
`wait:<waitId>:<resumeAtMs>:<hopAtMs>`, so every sender of one hop sends one
message. This is the SDK's spec 9 scheme (`spec9/wait-timer.ts`); the
SDK's spec 8 runtime keys its continuations by correlation ID and hop index
instead (`wait-continuation.ts`).

The longest hop is the SDK's: 23 hours on every World
(`WAIT_CONTINUATION_MAX_DELAY_SECONDS`), or what the host sets with
`WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS`, higher or lower. A World
whose queue reaches less far declares its limit as `maxQueueDelayMs`, which
caps the hop: the Vercel World of the Rust SDK and go-workflow declares 23
hours, or `VERCEL_QUEUE_MAX_DELAY_SECONDS`, and go-workflow's AWS World
without EventBridge Scheduler SQS's 15 minutes. The JavaScript package's
glue for the SDK's Worlds, the Local and Postgres Worlds of the Rust SDK and
go-workflow, and go-workflow's AWS World with Scheduler declare none.

A host passes the SDK's environment variables, which it reads as the SDK's
`envNumber` does (a value that isn't a finite number, or
an integer where one is wanted, is ignored; one below the minimum is
clamped to it) and passes in `DeliveryStart.limits`:

| Variable | Limit | Default |
|---|---|---|
| `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` | `waitContinuationMaxDelay`: the longest hop, an integer of at least 1 second. A timer hops at the smaller of it and the World's limit, so it never lifts a World's. | 23 hours |
| `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS` | `nearElapsedWaitThreshold`: a nonnegative number of seconds. A delivery that may hold a coalesced timer arms every open wait due within the larger of it and 5 seconds (see below). | 2 seconds |

A World may refuse a message due further ahead than its queue reaches,
with the sentinel `queue_delay_unsupported`: the core fails the run with
that refusal, since no retry brings the timer closer. Any other refused
queue call is retried, as the SDK retries a failed send. go-workflow's AWS
World without Scheduler refuses a delivery due more than an hour ahead,
and a hop of a wait due later, so a sleep, step retry, rate limit wait, or
hook or lock timeout that far ahead fails its run there.

Before it replays, an orchestrator completes every open wait that is due, or
that the message names in `completeWaits`, in the order they were created:
it appends `wait_completed` with the wait's `resumeAt`, in-band, one at a
time.

The waits a message's deliveries create form its chain (`creatorMessageId`),
and only the chain's owners arm its timers, and only its earliest open
wait's, so a chain has one timer out at a time:

- An orchestrator that creates waits first queues the timer of its chain's
  earliest open wait when that is one of them and not due yet, then records
  them.
- An orchestrator that completes a wait first queues the timer of the next
  open wait of its chain, and owns the chain from then on.
- As it ends, an orchestrator queues the timer of the earliest open wait of
  each chain it owns (every chain, for a `recovery` message). A timer
  delivered before its wait was due arms the wait again, keyed with
  `:a<attempt>`.
- A redelivered message may hold a timer the queue coalesced into it, so its
  orchestrator also arms every open wait due within 5 seconds, or the
  near-elapsed threshold when larger, whatever its chain, and keys those
  and any last hop it arms
  `wait:<waitId>:<resumeAtMs>:s<second>` by the second of its `now`.
- A rate limit call the World reserves again waits for a new slot, which gets
  a timer of its own.

A delivery of a hop of a run on spec version 9 or later reads the run and
queues the next hop only while the run goes on: one that ended ends the
chain with `Ack`.

A delivery arms each wait, or each slot of a rate limit call, once. The core keeps nothing between deliveries,
so the re-runs of a busy run's deliveries each send their near-due timers.
The SDK skips a near-due timer its process already sent under the same key,
remembering the 10,000 newest keys and forgetting a key whose send failed.
The core names such a call's key as the `WorldCall`'s `once`, and the host
keeps the keys, without reading them, as the SDK does: it answers a repeat
with `queued` without making it; the queue would drop it by its key anyway.

### Hooks

`CreateHook` draws the hook's ID, `hook_` and a correlation ULID, and then,
when the workflow gave no token, its token: 21 characters from 34 draws, as
the SDK's seeded nanoid makes it. A replay matches it against the log's
`hook_created` or `hook_conflict`; any event of the hook that names another
token diverges, as does an event of another type for its ID. The first hook
with the token of the run's start hook (`run_created`'s `startHook`) opens
it: it still draws a ULID, takes the start hook's ID, `hook_` and the run
ID's ULID, and records nothing, as the run's creation claimed the token.
No other hook draws that ID. Options it could not apply (metadata, token
retention, a webhook, a forced claim) are `Rejected` with the SDK's
`startHookOptionsError` message (`start_hook_options`, the options in
`fields.options`), before the World's capabilities are checked, and the
workflow throws it.

Payloads sent to the token are appended out-of-band as `hook_received`, and
each one queues an orchestrator. The replay takes, in log order:

- `HookCreated` for a `hook_created`, which moves the replay clock as the
  SDK's delivery of a hook's registration does;
- `HookReceived` for each `hook_received`, once per `resumeId`;
- `HookConflict` for a `hook_conflict`, which the World appends in place of
  a `hook_created` whose token another run holds. A hook that asked for a
  forced claim fails with the SDK's `FatalError` carrying
  `forceUnsupported` when the conflict gives no `forceRefusedReason`, as
  a World that does not support forcing answers, and with a
  `HookConflictError` otherwise;
- `HookClaimed` for a `hook_disposed` that names the hook a forced claim
  gave the token to (`forceClaimedBy`).

A hook receives nothing after its `hook_disposed`.

A blocked orchestrator records the hooks its replay reached before its steps
and waits, one in-band `events.create` at a time, in the order the workflow
reached them: a new hook's `hook_created`, then the `hook_disposed` of one
the workflow disposed of, unless its creation conflicted or the log records
the disposal. A disposal before a new hook with the same token lets that
hook claim it. A write the World already holds (`entity_conflict`), and a
disposal of a hook the World no longer has (`not_found`) or of a run that
ended (`run_expired`), are taken as done. A creation refused because the run
ended (`run_expired`) is skipped with its disposal, and one the World finds
invalid (`invalid_argument`) fails the run with `FatalError("createHook
failed World validation: <message>")`, the World's error as its cause. Other
refusals follow the replay's rules above.

`AwaitHookCreation` says the workflow waits on a hook's creation, as the
SDK's `hook.getConflict()` does until the hook's `HookCreated` or
`HookConflict`. An orchestrator whose `hook_created` for an awaited hook lands
replays again in the same delivery instead of declaring its steps and
waits, so the workflow sees the creation; when the World already holds the
creation (`entity_conflict`), the orchestrator reads the run and its log again
first.

An orchestrator whose replay completed or failed records its new hooks too,
but only the disposals a later hook with the same token needs, or of a hook
whose token is retained, the start hook's too; the run's end releases the
rest. The start hook's retention is the one the run's creation, the message's
run input or the run records.

`force` takes the token from the run that holds it, and needs the World's
`hookForceClaim` capability; retention needs `hookRetention`.

`Rejected{message, name, code, fields}` is the error the workflow throws
where it made the call: `message` is the SDK's, with its JavaScript API
names, `name` its class (`Error`, `FatalError` or `RangeError`), `code`
the check that refused the command and `fields` the values its message
names, so a host can word the error with its own API names. `CreateHook`
checks its options as the SDK's `createHook()` does, in its order, before
it draws an ID: an empty token (`hook_token_empty`, `Error`), the start
hook's options (above), a webhook with token retention
(`webhook_retention`, `Error`), retention the World does not support
(`hook_retention_unsupported`, `FatalError`), a forced claim without a
token (`hook_force_without_token`, `Error`), a forced webhook
(`webhook_force`, `Error`), and a forced claim the World does not support
(`hook_force_unsupported`, `FatalError`). The retention checks name the
option `CreateHook.retentionOption` says set it (`minRetention` unless set),
in `fields.option`. The World records the victim on the new
`hook_created` (`forceClaimedFrom`) and appends the victim's
`hook_disposed`, and the orchestrator wakes the victim with an orchestrator
message (`queue.queue`), keyed `hook-force-claim-<hookId>` only for a run
before spec version 9. An orchestrator that records hooks first wakes again
every run its forced claims of the last 24 hours took a token from, in case
a wake was lost. A wake that fails is not retried: the victim reads its loss
on its next orchestrator.

Retention (`tokenRetentionUntil`) keeps a token reserved after its run ends.

A resume normally appends its `hook_received` before it queues the
orchestrator. Older producers instead carry the resume on the orchestrator
message (`hookInput`: its `resumeId`, `hookId`, `token`, `payload` and
`payloadDigest`), and the orchestrator appends the `hook_received` in-band
before the replay unless the log holds one with that `resumeId`: the payload
as carried, with `resumeId` and `resumePayloadDigest` as write options, at
the time of the resume ID's ULID (none when it is not one). A refusal
because the hook or the run is gone (`hook_not_found` or `run_expired`) ends
with `Ack`, a fence refusal asks for the message again, and anything else
retries.

### Abort controllers

Workflow code creates an abort controller, as the SDK's `new
AbortController()` does, with `CreateAbortController`: the core draws a
ULID, then creates the system hook `abrt_` and the ULID, and answers its
hook, token and stream, `strm_<ULID>_system_abort`. `Abort{token, reason?}`
aborts it, `reason` being the abort's reason as a value (none reads as an
`AbortError`): the core records it as the SDK's suspension does, after the
pass's hook creations and disposals, with an in-band `hook_received` of the
payload `{ aborted: true, reason }`, skipped for a hook whose creation
conflicted or that the workflow disposed of, or when the run ended
(`entity_conflict`, `run_expired`). It then writes the payload, in the
payload envelope, as one frame of the controller's stream and closes the
stream, best-effort, so steps that hold the signal stop. An abort the log
already holds, or one already sent, changes nothing.

The replay hands the workflow the abort where the log holds the hook's
first `hook_received`, whoever made it, as `Aborted{hookId, reason?}`. The
hook's other events are the core's own. The SDK aborts the controller's
signal there, unless workflow code already did.

### Rate limits and locks

Rate limits (spec version 10) and locks (spec version 11) are calls the
World decides. Each call is one correlation ID, `rate_<ULID>` or
`lock_<ULID>`, drawn from the run's seed like a step's. The language layer
does what the SDK's `experimental_rateLimit()` and `experimental_lock()` do
before they draw it: refusing a run below spec 9 (the single orchestrator),
turning `maxWait` into the call's `expiresAt`, and refusing protected work
once a held slot's lease has passed (see Leases).

`RateLimit` and `Lock` are checked as the World checks them: a key of 1 to
512 UTF-8 bytes without the reserved `$` prefix unless allowed, a whole
`limit` and `concurrency` from 1 to 2^53 - 1, a `periodMs` of at most a day,
a `burst` of at least 1 that saves up no more than a day of the limit, a
`leaseTtlMs` from a minute to a day. A failed
check answers `Rejected` with a `RangeError` and the check's code
(`rate_key_empty`, `lock_key_reserved`, `lock_concurrency_invalid` and the
like, the values in `fields`), without drawing an ID. A `burst` of 1 is written as none. A call the log
holds must match: an event of another type for its ID, or one for another
key, diverges, as does a `lock_acquired` without a fencing token or lease.
`ReleaseLock` gives back the slot the call holds; a call that holds none is
the SDK's error.

A blocked orchestrator records, after its hooks, the pass's attribute
writes, then `rate_created{key, limit, periodMs, expiresAt, burst,
creatorMessageId}` (spec version 10), `lock_created{key, concurrency,
leaseTtlMs, creatorMessageId}` and `lock_released{fencingToken,
acquiredSlot}` (spec version 11), in-band, one at a time. The World commits
its decision in place of a request:

- `rate_acquired` or `lock_acquired{fencingToken, leaseExpiresAt}`: the
  call goes ahead;
- `rate_failed` (its slot comes after `expiresAt`) or
  `lock_failed{reason, maxConcurrency}`: the call fails;
- the request itself, with `acquireAt` or `retryAt`: the call waits.

When a write settled a call (acquired, failed or released), the orchestrator
replays again so the workflow sees it. A write the World already holds
(`entity_conflict`) stands. A rate limit call the World finds invalid fails
the run with `FatalError("experimental_rateLimit() failed World
validation: <message>")`; a lock call or release it finds invalid or
refuses for good (`lock-request-mismatch`,
`lock-acquired-without-lock-created`, `lock-not-held`,
`lock-call-unknown`) fails it with `FatalError("experimental_lock() call
was refused by the World: <message>")`, or `release`. Either message is
the SDK's spec version message instead when the World's names the spec
(`/spec[ -]?(version )?1[01]/i`), and the World's error is the cause. A
release refused as `lock-not-held` reads the run first: one that ended
lets the release go.

The replay takes `RateAcquired{rateId}` for a `rate_acquired`,
`RateFailed{rateId, acquireAt}` for a `rate_failed`,
`LockAcquired{lockId, fencingToken, leaseExpiresAt}`, `LockFailed{lockId,
reason, maxConcurrency}` and `LockReleased{lockId, released,
leaseExpired}`, each at its event's time.

**Waiting calls.** A waiting call is an open wait. Before it replays, a
orchestrator claims each one that is due, with `rate_acquired{createdSlot}` or
`lock_acquired{createdSlot}` naming the request's slot:

- a rate limit call when its `acquireAt` has come. A claim the World finds
  too early (`too_early`), its clock a little behind the host's, is made
  again after waiting 10, 20, 40 and 80 ms (a `Timer`) while
  `Limits.rateWait` isn't 0 and the wait ends `inlineStepDeadlineMargin`
  before the end of the inline window. After that it
  re-arms its timer at the later of `acquireAt` and `now` plus
  `retryAfter` (at least a second), and the delivery leaves the call to
  it;
- a lock call once per delivery, unless this delivery heard a retry time
  for it (from its own `lock_created` or an earlier claim) that has not
  come, and at once when a write of this delivery handed it a slot. A claim
  still too early carries the World's next retry time (`retryAt`, else
  `now` plus `retryAfter`, at least a second), which the call is not asked
  again before, and arms its timer.

A claim the World already holds (`entity_conflict`) reads the run again. A
lock claim refused for good fails the run with
`FatalError("experimental_lock() claim was refused by the World:
<message>")`.

Every delivery that sees a call waiting arms its timer, keyed like a wait's
(`wait:<id>:<resumeAtMs>:<hopAtMs>`). A rate limit call's timer is at its
`acquireAt`, or, when that is further than `Limits.rateWait` away, one
`rateWait` before it (`notBefore`; the key keeps `acquireAt`), so the
delivery it starts waits the rest in process. A lock call's is on the call's
grid: from its logged `retryAt`, in steps of a minute doubled up to 6 times
while the retry time is that far ahead, at the latest point before the retry
time that is more than 2 seconds away, else the retry time itself; so every
delivery arms the one timer the call has. A lock call without a retry time
has no timer: a handoff wakes it.

**Waiting for a slot.** A pass that blocks with a rate limit call whose
`acquireAt` is after `now` and at most `Limits.rateWait` (5 seconds by
default; 0 turns it off) away, its 15 ms margin included, and at least
`inlineStepDeadlineMargin` before the end of the inline window, waits for it in the delivery instead of ending. It first arms
the timers it would arm on ending, so the run is woken if the delivery
stops, then arms a `Timer` for 15 ms past the nearest such slot, or for
when another wait falls due first (a sleep's `resumeAt`, a lock call's retry
time), which the run sees before the call goes ahead. Waiting doesn't count
against the replay budget. When the timer fires, the orchestrator starts a
new pass, which claims the slot. The delivery logs the wait at debug as it
begins and as it ends early ("Waiting in process for a rate limit slot" with
`waitMs`, "In-process rate limit wait ended early" with `waitedMs`), each
with a `Log` action, since it holds the delivery open. On a World with `events.subscribe` it
watches the run's log while it waits (`Watch`, with the poll above as its
safety net): when the feed brings an event it does not know, it reads the
run and its log again and replays, so another writer's event (a hook
payload, a step's outcome) is ordered before the call. Without a push it
only wakes on time. A rate limit call already due when a pass blocks is left to its timer:
its claim was refused.

**Handoffs.** A lock write's result, or a too-early claim's refusal, can
name slots it handed to waiting calls (`lockHandoffs`). The orchestrator
claims its own run's in the same delivery, and before it ends, however it
ends, wakes each other run once: an orchestrator message `{runId,
workflowName, deploymentId, runSpecVersion: 11}` without an idempotency key,
as the SDK's wakes are. A run whose workflow the World did not name claims
its slot at its timer. A wake that fails is let go: the waiter's timer finds
the slot, which the World keeps for it. This includes the write that ends
the run, which releases its slots.

**Lock ticks.** A World that declares `lockTicks` runs one recurring wake
per waiting lock queue and deployment instead of a timer per waiting call.
The orchestrator then marks its `lock_created` and `lock_acquired` claims
`lockTicks: true`, and the World may answer a waiting call with the tick
that serves its queue (`lockTick{id, at}`, on an event's result or a
too-early claim's refusal) instead of a retry time: the call then has no
timer, and is not asked again in the delivery. Before the delivery ends,
however it ends, it arms the tick of every answer that named one, also when
two answers name the same tick, after its wakes:
`queue.queue` with a `LockTickPayload` `{id, deploymentId}` (its own
deployment) on its lock tick queue, due at the tick's time rounded up to a
5-second grid and keyed `lock-tick:<id>:<gridMs>`, so every waiter's arm of
one tick is one message.
A tick that fails to arm fails the delivery (`Retry`), as nothing else would
wake those calls; its redelivery asks again and arms again. The orchestrator
logs it as "Could not arm a lock tick; the delivery will be retried to arm it
again". A tick ID
outside `[A-Za-z0-9:_-]{1,256}` is dropped, as if the World named none.

The lock tick queue is the SDK's `getLockTickQueueName`, and the host
delivers its messages with the `LockTickPayload` as `DeliveryStart.message`.
That delivery runs `locks.tick{id, deploymentId}`: it wakes each
run the tick handed a slot to, as above, and while the World names a next
tick, arms it at the later of its time and a second from `now`, on the grid.
A tick the World refuses for good (`invalid_argument`), and any tick on a
World that does not declare `lockTicks`, is dropped with `Ack`; another
failure of the tick or its re-arm ends with `Retry`.

**Leases.** A slot's lease ends at its `leaseExpiresAt`. Once it has passed
while the run holds the slot, nothing more may run under it:

- In workflow code, the language layer refuses a step, sleep, hook,
  rate limit or lock call with the SDK's `LockLostError`, by the replay
  clock and the `LockAcquired` job's lease, as the SDK's `lockLeaseLost`
  does. System hooks are not refused.
- A step created while the run held the slot, and still holds it, does not
  run a retry after the lease: its step delivery, or the orchestrator that
  re-runs it inline, writes `step_failed` with `LockLostError` (`key`,
  `fencingToken`, `leaseExpiresAt`) for the attempt instead. A first attempt
  runs whenever it starts.

### Child runs

Workflow code starts a child run from a step, with the SDK's `start()`,
which stamps the child's `executionContext` with `completionParentRunId`,
the parent's run ID. It awaits a run's value, as the SDK's
`run.returnValue` does, with `AwaitChildRun{runId, child}`, `child` set for
a run it started. The core answers `ChildRunAwaited{awaitId}` and later
hands over the value as `ChildRunCompleted{awaitId, output}` or the run's
error as `ChildRunFailed{awaitId, error}`. The core does what the SDK's
child-run completion dispatcher does (`orchestrator/children.rs`):

- A child is awaited on one hook of the parent's, with the token
  `wkf_child_run_completion:` and its run ID (`isSystem`), which the first
  await creates and waits on (`AwaitHookCreation`), and which stays open
  for the rest of the run. Every child resumes it with `{ runId, status }`
  once its end is recorded (below).
- Once the hook's creation is applied, the core reads the children awaited
  since the last read with the Workflow SDK's step `Run.readFinishedRunIds`
  (`step//@workflow/core/runtime/run@5.13.2//Run.readFinishedRunIds`),
  which returns the IDs of those that are completed, failed, cancelled or
  not found, in their order. Children awaited while the core waits are read
  together, when the workflow next waits.
- It then waits for the hook's payloads, each of which releases the child
  it names, and keeps a safety sleep that reads every waiting child again
  in case a resume was lost: 5 minutes from the replay clock when the wait
  starts, doubling with each that fires, up to 6 hours. A sleep that fires
  while the core is not waiting is dropped.
- A conflict on the hook, a claim of its token, or a payload without a
  `runId` releases every child, current and later, at once; a read that
  fails for good releases the waiting ones.
- A released child's value, and at once that of a run the workflow did not
  start, is read with the SDK's step `Run#readReturnValue`
  (`step//@workflow/core/runtime/run@5.13.2//Run#readReturnValue`): it
  waits for the run to end and returns its output, or fails for good with
  its error, a cancellation as the SDK's `WorkflowRunCancelledError`. Its
  outcome is the job. `awaitId` is the run ID for a child, which a second
  await of the same child shares, and the step's ID for another run.

Both steps are named as the SDK's builders name its `Run` class's steps,
under the `@workflow/core` release the core follows, and their inputs are
what the SDK's `useStep` writes: `{ args, closureVars, thisVal }` with
`closureVars` undefined, `Run.readFinishedRunIds` taking `args: [runIds]`
with the `Run` class as `thisVal`, and `Run#readReturnValue` taking
`args: []` with the run's `Run` instance as `thisVal`, whose data is
`{ runId, resilientStart: false, parentRunId }`, `parentRunId` only for a
child. They run inline within the inline limits, as the SDK runs them.
These steps and sleeps are recorded as any other; their jobs, and the
hook's, are the core's own. The core applies each where the log holds it,
after the workflow took the jobs before it, so the workflow runs on those
first, as the SDK's events consumer orders them. While the log holds the
completion hook, the core only knows whether a wait's completion, a read's
outcome or an event of the hook is its own once the workflow sent the
commands before it, so an activation ends before each such job. Every SDK
registers both built-in steps under these names.

A host whose workflow code runs the SDK's own dispatcher
(`child-run-completion.ts`), as the JS port's does, sets
`DeliveryStart.awaitsRuns` and never sends `AwaitChildRun`. The hook, the
steps and the sleeps are then the workflow's: their jobs reach it like any
other, and the hook is observed while its replay results name it.

An orchestrator that writes its run's `run_completed` or `run_failed` (any
of them: the workflow's result, a failure of the core's own, or a deployment
mismatch) tells the parent, when the run names a non-empty
`completionParentRunId`, before the delivery ends, as the SDK's
`notifyParentOfRunCompletion` does: it resumes the hook with the token
`wkf_child_run_completion:` and the parent's run ID with the payload
`{ runId, status }`, `status` being `completed` or `failed`, as a client's
resume does. It reads the hook (`hooks.getByToken`), and for a hook the
World answers without a resume context, the hook's run (`runs.get`), whose
resume context it takes as the SDK's `resumeContextFromRun` derives it, and
ends the notice when that run has ended; it wraps the payload for
the parent's run in the formats its runtime reads, as the SDK's
`getRunCapabilities` detects them from the `workflowCoreVersion` and
`nodeVersion` its resume context records: sealed to the public key the
context names, or else encrypted with the run's key
(`runs.getEncryptionKey`) when the run reads that, and compressed from spec
version 5 with the host's `DeliveryStart.codec` when the run reads it,
gzip when it reads only that or the codec is gzip, and not at all without a
release it knows or with the codec `none`; appends the `hook_received` at
the parent's spec version, with the token and, from spec 9, the workflow's
name (on a World that deduplicates resumes, or attests it on the hook as
`resumeCapabilities`, with a resume ID and the payload's SHA-256, so a
retry records it once; on a Store, decided as a client's write); and
queues the parent's orchestrator at its spec version, addressed from the
hook's resume context, once the `hook_received` is recorded: a write the
World refuses because the hook is gone or its run ended (`hook_not_found`,
`hook_not_active` or `run_expired`) ends the notice without a wake, as the
SDK's `resumeHook` fails with `HookNotFoundError` there. The wake carries,
as the SDK's `resumeHook` sends it, the `traceCarrier` of the resume
context, the `wakeEventId` of the `hook_received` the attempt committed
(absent when it committed none) and `hookResumeTiming`
(`resumeRequestedAtMs`, the feed's time when the attempt started,
`queuePublishRequestedAtMs`, its time when the attempt first asked to queue
the wake, and `strategy: "sequential"`); it is queued under the idempotency
key `hook-` and the resume ID only for a named resume of a run before spec
version 9. A hook or run that is gone ends the notice;
a conflict or retryable failure is tried again after 250 ms, 1 s, 3 s and
6 s on the core's timers; any other failure is logged at the error level
as the SDK logs it ("Failed to resume the parent workflow's child-run
completion hook. ..."). The
delivery's outcome never depends on it. A write refused because another
writer ended the run first leaves the notice to that writer, and step
deliveries, which fail a run only for its deployment, send none, as in the
SDK.

The core runs no compensations: the SDK has none, and go-workflow's
rollbacks are its own.

## QuickJS runs

The Workflow SDK runs a workflow's code on one of two engines, which
`WORKFLOW_VM` and a run's `executionContext.workflowVm` name: `node`, the
language's own runtime, and `quickjs`, the SDK's QuickJS VM, a sandboxed
engine that replays a run from its events. `DeliveryStart.workflowVms`
lists the engines a host runs (`node` alone by default), and
`DeliveryStart.workflowVm` is the host's `WORKFLOW_VM`. A host that runs
QuickJS sends `DeliveryStart.quickjs`: its `WORKFLOW_SNAPSHOT_THRESHOLD`
(`snapshotThreshold`) and `WORKFLOW_SNAPSHOT_ALLOW_UNENCRYPTED`
(`unencryptedSnapshots`), whether the World stores VM snapshots
(`worldSnapshots`) and supplies run keys (`runKeys`), and whether the
process saw the run below or at its snapshot threshold (`belowThreshold`,
`atThreshold`, the SDK's `runsBelowSnapshotThreshold` and
`runsAtSnapshotThreshold`).

The core chooses a run's engine as the SDK's `useQuickJSVm` does: the
engine its `executionContext.workflowVm` records, else the host's
`WORKFLOW_VM` when set and not empty, else `node`. A value that names no
engine the host runs fails the run before its workflow is looked up, as
the SDK fails a run whose setup throws a `WorkflowRuntimeError`
(`recordFatalRunError`): an out-of-band `run_failed` with code
`RUNTIME_ERROR` and a plain error named `WorkflowRuntimeError`, such as
`Invalid executionContext.workflowVm value: "bogus". Expected one of: node,
quickjs.` or `Invalid WORKFLOW_VM value: "bogus". ...`, listing the
engines the host runs. The write is of the run's spec version, or, on the
turbo path, which has read no run, of the SDK's current spec version
(`SPEC_VERSION_CURRENT`) and uncompressed. The delivery reports
"Fatal runtime error during workflow setup" at the error level, with the
message as its `error`, and acknowledges its message. A run on `quickjs` delivered to a host that
runs only `node` fails this way: no host can run it unless it runs the
engine, so delivering it again would not help.

The core replays a run on `node` with jobs and commands, as above. It
replays a run on a sandboxed engine with `SandboxReplay{engine, run, events}`
instead, answered with `SandboxReplayed{result}`:

- `events` are events of the run's log with their payloads opened, in the
  order the workflow consumes them (`consumptionOrder`). A replay with
  `run` boots the engine for the run and hands it the run's whole log; the
  host discards the workflow it held. A replay without `run` hands the
  workflow the host holds the events the core has not handed it yet.
- The engine replays the workflow itself: it matches each operation the
  workflow makes against the events, draws the operation's ID from the
  run's seed, and keeps the run's clock. The core sends no command replies.
- The engine keeps the run's state (see State references), so a step it runs
  inline starts with `StepInvocation.stateRecords`: the core hands over the
  input as the log holds it, records included, and the host reads them and
  writes the output's own with the engine's context.
- `result` is where the workflow stopped. `Suspended{operations}` lists
  the operations it holds open, in the order it made them, as the SDK's
  QuickJS VM reports its `PendingOperation`s: `step`, `wait`, `rate`,
  `lock`, `lockRelease`, `hook`, `attribute` and `hookDispose`, each with
  its correlation ID and `hasCreatedEvent`, whether the log holds the
  event that declares it. `Completed{output, operations}` and
  `Failed{error, errorCode, operations}` list the operations it left open,
  whose events the run records before it ends, with only the disposals it
  needs (the SDK's `drainOperations`); a failure's `error` and
  `errorCode` are as the SDK's QuickJS orchestrator records them
  (`classifyRunError`). With `report`, the core logs the failure as that
  orchestrator does: `QuickJS runtime: workflow failed` at error, with
  `workflowRunId`, `errorName`, `errorMessage`, `errorStack` and
  `errorCode`. `Diverged{message, eventId}` reports a replay
  divergence the engine found, its message without the docs link the core
  adds when it records the divergence.

The core records what the workflow holds open as it records the commands of
a replay on `node`: each operation the log does not declare yet
(`hasCreatedEvent` false) is declared with the correlation ID the engine
drew, a hook's disposal or abort is recorded unless the log holds it, and a
completed or failed workflow ends the run with its `output`, or its `error`
and `errorCode`. The engine checks the log against the workflow itself, so
the core does not look for declarations the replay left unreached. A
divergence recovers as one found on `node` does, and the next replay boots
the engine again. The core boots the engine again too when a replay would
hand the workflow events the log no longer starts with, or the host does
not retain workflows (`Optimizations.retainedWorkflow` false).

Where the SDK's QuickJS orchestrator differs from `node`, the core follows
it for a run on QuickJS:

- The values the workflow produced (a step's input, a hook's metadata, the
  run's output or error) are written encrypted but never compressed, as the
  SDK writes its VM's bytes.
- A step's latency telemetry: a turn counts as `retained` once the delivery
  has handed its workflow events since it booted (on the turbo path the
  `run_started` that lands while the engine boots is one); turbo's
  optimistic starts end at the first suspension holding anything but steps
  and attribute writes, created or not; a batch's lone new step, or any step
  when the World writes no batches, has its start written on its own and
  reports no `preclaimedStart`; and the batch's TTFS and STSO are decided
  from the log after the pass's hook, lock and rate limit writes, with only
  hooks the pass created keeping it from STSO.
- Running ahead: the workflow takes each outcome written ahead at the slot
  after the events the log holds, and once the outcome's write commits
  there the workflow the host holds goes on from it. The engine can't take
  back an event it consumed, so when another writer's event takes that slot
  (or the outcome commits at another), the delivery continues in place from
  a fresh load, with no run-ahead for the rest of it: the info log
  `Run-ahead stopped before writing from a speculative state; continuing in
  place from a fresh load` and the exit `run-ahead-restart:<reason>`, the
  reason as the SDK words it (`the speculative step_completed placed at
  <slot ID> was displaced by a <event type>`).
- Continuing in the next delivery: past the inline window, or once the
  replay budget is spent (where a run on `node` retries or fails with
  `REPLAY_TIMEOUT`), the delivery hands the run to the next delivery with
  the exit `quickjs-continue`, as the SDK's `continueInNextDelivery`; the
  deadline's info log carries `inlineStepsExecuted`, the inline attempts the
  delivery started.

### QuickJS checkpoints

A run on QuickJS resumes from a checkpoint of its workflow's heap rather
than from its start: a heap the process parked in RAM, or a snapshot the
World stores (`experimental_snapshots`). The core decides when a delivery
looks for one, restores from it, captures the heap, and stores, parks,
evicts or deletes it, as the SDK's QuickJS orchestrator decides; the host
keeps the bytes, with the SDK's own codec, so a snapshot either writes the
other resumes.

`DeliveryStart.quickjs` also carries what the host's process holds:
whether the run's last capture was too large to keep (`oversized`, the
SDK's oversized latch), whether it parks heaps (`parking`, a parked cache
with room) and from how many events (`parkingMinEvents`), and the heap it
parked for the run (`parked`): its cursor and event count, why it is
unusable when the host can tell (`unusable`, such as `format_mismatch`),
the events since its snapshot was last stored (`eventsSincePersisted`), and
the retry-exhaustion scan of the log it consumed (`scan`).

Looking for a checkpoint. Once the delivery has read the run, the core
takes a parked heap when the delivery holds no divergence, run input, hook
input or recovery, and the heap is usable and the run is running on
QuickJS; otherwise the delivery reports why in `Done.checkpoint.parkedMiss`
(`invalid_metadata`, `not_applicable`, or the host's reason) and the host
drops it. Without one, the core asks the host to load the stored snapshot
(`LoadCheckpoint{engine, run}`, answered with `CheckpointLoaded{result}`)
when the SDK's `shouldProbeSnapshotBeforeFullLoad` would: for a message
stamped with no spec version on the run it read, else on the host's
`WORKFLOW_VM`, and whatever the run's status, though it uses the snapshot
only for a running run on QuickJS whose threshold is positive. The host
answers `missing`, `unusable{stored, reason}` (it logs the SDK's warnings)
or `loaded{eventsCursor, eventCount}`, holding the opened bytes.

Reading the tail. With a checkpoint, the core reads the log after its
cursor, with the fence its first page carries, and checks the read as the
SDK's `validateSnapshotTail` does: positions that follow the checkpoint's
count without a gap, and no `consumedThrough` mark below the first of
them. A read that fails the check, a cursor the World refuses, or an engine
that can't restore the heap (`Unrestored{reason}`, logged as the SDK logs
it) falls back to reading the whole log and replaying from the run's start;
a parked heap is then evicted. A delivery that read the whole log without
looking first looks after the read, as the SDK's entrypoint does, and
restores when the log holds the snapshot's positions as its first events.

Replaying from a checkpoint. `SandboxReplay` carries `restore` (`parked` or
`storage`), with `run`, and `tailLoad`, whether the delivery read only the
tail; `events` are the tail's. The core counts the checkpoint's positions
with the log's: the event ceiling and its warnings, the slots outcomes run
ahead to, and the marks of its writes. The events before the cursor it
needs it reads by correlation (`events.listByCorrelationId`), as the SDK's
`hydratePreSnapshotCorrelations`: the declarations of open steps, and of
waits when one is due and another is open; the warning scans leave them
out. A delivery restored from a parked heap continues the retry-exhaustion
scan the heap carried over the tail, as the SDK's parked cache carries
`retryExhaustionScan`, so exhaustions before the cursor still count; from a
stored snapshot, only those after it count. A sleep the heap holds whose creation is before the cursor completes
when due, from the heap's operations. An event of another delivery handed
to a restored workflow whose `consumedThrough` mark is below a position the
workflow consumed unmarked restarts the delivery from a fresh load, as the
SDK's `checkFedOrder`.

Capturing. As it ends, a delivery whose workflow suspended with nothing
unseen, unwritten or unconfirmed captures its heap
(`Done.checkpoint.capture`) to store it (`persist`, once the events
consumed since the last stored snapshot reach the run's threshold, on a
World that stores snapshots, for a run with a key unless unencrypted
snapshots are allowed) and to park it (`park`, with a parked cache, when it
persists or the run reached `parkingMinEvents`). Before it captures, the
core hands the workflow the delivery's own writes it hasn't consumed, as
the SDK's log view hands its VM its own creations, so the heap covers them.
The capture names the cursor and count of the delivery's last read, the
highest position the workflow consumed (`fedThroughSlot`), and whether the
log's IDs are positions and the run can never write a mark, and, when it
parks with the retry-exhaustion warning on, the scan through the positions
the workflow consumed (`scan`), which the host keeps with the parked heap;
the host
places the heap at the cursor through exactly those positions (the SDK's
`positionCoveringHeap`), parks it at once when that cursor covers it, and
stores it after the response (`safeWaitUntil`), deleting it again when the
run has finished meanwhile. `belowThreshold` updates the process's latch;
a run that ended has its checkpoints evicted, deleted (`delete`, when it
stored one or reached its threshold) and its latches forgotten (`forget`).
`Done.checkpoint.telemetry` reports what the delivery's span records, the
SDK's `workflow.quickjs.snapshot.*` attributes: where it restored from,
whether it read only the tail, and why it didn't restore from a stored
snapshot.

## Deployment affinity

In a World that declares `deploymentAffinity`, a run executes only on the
deployment it is pinned to (`Run.deploymentId`). A delivery whose
`DeliveryStart.deploymentId` differs queues its message again (`queue.queue`)
addressed to the run's deployment, with `deploymentMismatchRetryCount` one
higher, `notBefore` 1, 2, 4, then at most 8 seconds later, and the run's spec
version, and ends with `Ack`. An orchestrator's copy is a plain wake, with the
resume it carried (`hookInput`); a step's keeps
its step fields and retention but not its idempotency key, which the queue
holds for the message being acknowledged. Both keep the resume's timing
(`hookResumeTiming`).

Once a message has been re-routed `Limits.deploymentMismatchMaxRetries` (3)
times, or when the queue refuses a re-route because the deployment is gone
(`deployment_unavailable`), the delivery fails the run with
`WorkflowDeploymentMismatchError` (`DEPLOYMENT_MISMATCH`), with the enqueue
error as its cause in the second case. The error is written unencrypted,
since the run's key comes from its deployment, with the run's spec version
(at most 11; 8 when the run names none): in-band from an orchestrator,
out-of-band from a step. A refusal because the run already ended
(`run_expired` or `entity_conflict`) acknowledges; any other failed call
retries.

## Step deliveries

A step delivery (a message with `stepId`) runs one attempt of one step, by
name, without replaying the workflow, as the Workflow SDK's step handler
does. Its writes are **out-of-band**. The core is in `crates/core/src/step.rs`.

A step's retries come from its registration (`Registry.steps[].maxRetries`,
3 when unset), never from the call that scheduled it, so a step delivery
knows them without the workflow.

1. Take the run's identity from the message's `runContext`, or read the run
   (`runs.get`) when it carries none; a run that is not `running` ends the
   delivery with `Ack`. Then check its deployment (see Deployment affinity).
2. On the first delivery of a message (`deliveryCount` 1) that is not a
   retry's (`stepAttempt` above 1), not `stepResent` and not past
   `maxDeliveries`, run the message's attempt (`stepAttempt`, or 1) without
   reading the log. Any other delivery reads the whole log (`events.list`,
   page by page) and decides from it, in order:

   | Log shows | Delivery |
   | --- | --- |
   | `run_completed`, `run_failed` or `run_cancelled` | `Ack` |
   | `step_completed` or `step_failed` for the step | queue an orchestrator,
   `Ack` |
   | the step's last event is a `step_retrying` whose `retryAfter` is after
   `now` | `Redeliver` when it is due |
   | a retry of a step created under a lock slot the run still holds, whose
   lease has passed | `step_failed` with `LockLostError`, queue an
   orchestrator, `Ack` |
   | the next attempt (`step_started` count + 1) above `maxRetries + 1` |
   `step_failed`, queue an orchestrator, `Ack` |
   | a message past `maxDeliveries` (48) whose step shows no activity for an
   hour | `step_failed`, queue an orchestrator, `Ack` |
   | otherwise | run the next attempt |

   An event of the run that ended it ends the delivery even while the run's
   status lags. Activity is a `step_created`, `step_started` or
   `step_retrying`, or a `retryAfter` within the hour.
3. The run's key (`runs.getEncryptionKey`) is read with the delivery's first
   read of the log or of the step's creation, or alone when it needs it
   before then.
4. Take the step's input from the message's `stepInput`. Without one, read
   the event that created the step (`events.get`): the one the message
   names in `stepCreatedEventId`, else the first the log shows, reading the
   log for it when the delivery did not. The creation is a `step_created`,
   or an inline step's first `step_started`; a step without one, or a
   message that names another event, ends the delivery with `Retry`. An
   unregistered step gets `step_failed` without starting.
5. Append `step_started` with the attempt (and on the first attempt
   `stepCreatedAt`, from the message or from a log the delivery read), then
   `StartStep` with the step's input, opened from its envelope and read
   with a state context: a fresh one, or, when the input refers to versions
   a fresh one lacks, one rebuilt from the run (`runs.get`) and its log
   (`events.list`, 1,000 events a page, oldest first, at most 1,000 pages);
   see State references. `startedAt` is the
   first attempt's start as the log shows it, else this `step_started`'s.
   The step's run carries the run's `startedAt`, or the delivery's `now`
   when the run has none, and its `rootRunId`. An input that fails to
   decrypt does not start the SDK's attempt: the attempt fails with the
   SDK's `RuntimeDecryptionError`, which the step's retries retry, as the
   SDK's step handler throws it from the attempt.
6. Append the outcome the SDK returned:
   - `completed`: `step_completed` with the output, written with the state
     context its input was read with;
   - `failed` and `aborted` (the step's abort signal ended it):
     `step_failed` with a `FatalError`, `Aborted: ` and the error's
     message, with the error's stack and no cause, as the SDK's
     `promoteAbortErrorToFatal` makes it;
   - `failed` and `fatal`: `step_failed` with the error;
   - `failed` on the last attempt: `step_failed` with a `FatalError`,
     `Step "<name>" failed after <n> retries: <message>`, whose cause is the
     step's error and whose stack is that error's, when it has one;
   - otherwise `step_retrying`, due `retryAfterMs` (the error's
     `retryAfter`, which the host sends as a delay) after the `now` of the
     feed that brings the outcome, or one second after it. A retry due after the step's message expires (7
     days after it was queued, 1 day for a step without retries, less 30
     minutes) fails the step instead, like the last attempt.
7. Queue an orchestrator to consume the outcome (`queue.queue`, unkeyed),
   then `Ack`, or after `step_retrying`, `Redeliver` when the retry is due:
   a retrying step stays on its message until it ends.

`Redeliver` delays are whole seconds, at least one, as the SDK asks its
queue. A start the World throttles (`throttled` or `too_early`) redelivers
after the time the World names. A write the World refuses because the run
ended (`run_expired`) ends the delivery with `Ack`. Any other failed World
call ends it with `Retry`.

Outputs and errors are wrapped in the run's envelope: encrypted when the run
has a key, and compressed from spec version 5 with the host's
`DeliveryStart.codec` (`zstd`, or `gzip` or `none` as
`WORKFLOW_COMPRESSION_CODEC` and `WORKFLOW_DISABLE_COMPRESSION` choose,
zstd when unset), as the orchestrator wraps the run's payloads.

### While a step runs

Step code talks to the World without the core, except for attributes:

- **Attributes.** Step code sends `SetAttributes` as a `StepCommand` with
  its step ID while it runs, in a step delivery or an orchestrator's inline
  step (`wdk_delivery_step_command`); several steps may send them at once. The core
  checks the changes as for the workflow, without the run's existing keys,
  and answers `Rejected` or `Call{call}`: the out-of-band
  `events.create` of `attr_set{changes, writer: {type: step, stepId,
  attempt}}`, with no correlation ID and the run's write spec version, as
  the SDK's `setAttributes()` writes it in a step. The host makes the call
  and its result answers step code, which throws on a failure. A replay
  passes over these writes: they are not the workflow's.
- **Streams.** Step code writes and closes run streams through the World
  (`streams.write`, `streams.close`). A run's stream is named after the
  run's ID with `strm_` in place of `wrun_`, then `_user`, then `_<namespace
  in unpadded base64url>` for a namespace; each chunk is one frame, a 4-byte
  big-endian length and the value in the payload envelope. Chunks carry no
  idempotency key, so a retried attempt writes its chunks again. The SDK
  finishes a step's stream writes before it feeds `StepDone`, waiting
  at most 30 seconds. Workflow code writes no streams: it holds stream names
  and hands them to steps.
- **Cancellation.** A step's attempt runs to its end: the SDK gives step code
  no signal of the run's cancellation, and the World refuses the outcome of
  a run that ended (`run_expired`, then `Ack`). An `AbortSignal` the
  workflow passes to a step is a value of the SDK's, backed by its
  controller's stream and hook (Abort controllers, below), which the step's
  copy follows while it runs. Step code that aborts a controller it was
  handed sends `Abort{token, reason?}` as a `StepCommand` and is answered
  `AbortRecord{token, payload, streamName, wake}`; the host records the
  abort as the SDK's `resumeHook` does, before the step's outcome: it
  appends `payload` to the hook as a `hook_received`, queueing the run's
  orchestrator when `wake` is set (a step delivery; an inline step's
  orchestrator reads it as it writes the outcome), then writes `payload`
  as one frame of the stream and closes it. A step that throws an
  `AbortError` fails for good: the SDK sends `failed` with `fatal`, as the
  Workflow SDK makes it a `FatalError("Aborted: <message>")`.

go-workflow replays the workflow to reach the step. Its Go binding will
register steps by name instead.

## Errors the core writes

Some failures are the core's own: attempts used up, deliveries exceeded,
replay divergence, unregistered workflow or step, maximum events exceeded,
payloads that do not decrypt.
For these, the core writes error payloads in the SDK's error format, so it
carries a small devalue encoder for errors. Every other value comes from the
SDK as an `EncodedValue`: `devl`, then the devalue text, as a payload's
envelope holds it. The SDK adds the prefix to the values it sends and finds
it on those it gets, and the core refuses a value without it.

When the core's error wraps an SDK value, such as the error of a step's last
attempt, it splices that value in as its cause, as the SDK's encoding of
its own wrapper flattens it: it appends the value's devalue items and shifts
the indices they hold, copying everything else as written, and an item
equal to a primitive the wrapper already holds, such as the stack both
carry, takes that primitive's index. The core reads devalue text nested at most 512 arrays and objects deep;
it splices no cause from deeper text, which no devalue encoder writes, and
does not take deeper step input for the SDK's placeholder of arguments that
failed to serialize.

## Health checks

A health check message (`{__healthCheck: true, correlationId,
probeRunId?}`) is answered by the core, as the SDK's
`handleHealthCheckMessage` answers it. For a `probeRunId`, it reads the
run's key (`runs.getEncryptionKey`, under the host's deployment) and
publishes its public key in base64; a failure there is logged as the
SDK's warning ("Health check could not derive a run public key; ..."),
and the answer goes without it. It writes the answer, one
JSON chunk, to the stream `__health_check__<correlationId>` of the run
`wrun_hc_<correlationId>` (`streams.writeMulti`), then closes the stream
(`streams.close`), and ends with `Ack`; a failed write ends with `Retry`.
The answer holds, in order, `healthy: true`, `correlationId`,
`specVersion`, the spec version the World declares
(`Host.specVersion`, or else the SDK's `SPEC_VERSION_CURRENT`, 8,
as the SDK answers for a World that declares none), `workflowCoreVersion`, `nodeVersion` when the host runs
on Node.js (`DeliveryStart.nodeVersion`), `hookResumeInputVersion` and
`childRunCompletionVersion` (both 1), `dynamicWorkflowVersion` (1) when
the host executes dynamic workflows (`DeliveryStart.dynamicWorkflows`),
`encryptionPublicKey` when published, the World's `capabilities` when it
declares them, as it declares them, and `timestamp`, the delivery's
`now`. `workflowCoreVersion` is the
`@workflow/core` release whose payload formats the core reads
(`WORKFLOW_CORE_VERSION`, 5.13.2), which callers detect the deployment's
formats by. A host on another runtime leaves `nodeVersion` empty, and the
answer leaves it out, as the SDK leaves it out where it cannot read one, so
callers write that deployment gzip rather than zstd.

The rest of a health check is the host's, through pure functions (see
Pure functions). An app's flow route answers a request whose query has a
`__health` parameter itself, as the SDK's `withHealthCheck` does
(`withHealthCheck`): 204 with the CORS headers to an `OPTIONS` preflight,
and otherwise 200 with `Content-Type: application/json`, the CORS headers
and `{healthy: true, endpoint, specVersion, workflowCoreVersion,
nodeVersion}`, `endpoint` the request's path and `specVersion` the
World's. A prober, as the SDK's `healthCheck` does, takes a correlation ID
(a run ID from a World that mints its own, else a ULID), queues the probe
the core makes (`healthCheck`) with the World's queue, and reads the
answer's stream until its timeout (30 s by default): each read waits at
most 500 ms, and a read that times out, fails or holds no answer is made
again after 100 ms. The core reads what the chunks report
(`parseHealthCheckResponse`), to which the prober adds its latency, and a
prober that runs out of time reports `healthy: false` and the error
`Health check timed out after <timeout>ms`.

## Delivery outcomes

- `Ack`: done.
- `Redeliver{after}`: deliver the same message again. Zero is a handoff,
  which doesn't count as an attempt.
- `Retry{message, error}`: the delivery failed. The World retries it as its
  queue retries failures. When a World call failed, `error` is the World's
  error, and a host fails the delivery with the error its World threw, as
  the SDK does; `message` names the call (`events.create failed
  (in_band_superseded): …`).

## World capabilities

`Host.capabilities` tells the core what the World supports. It
is the SDK World's own `capabilities` object, passed as the World declares
it, and left unset when the World declares none: the SDK's
`WorldCapabilities` in their names and shapes (`hookRetention` and
`atomicStartHook` are `{active}`, the others booleans). As there, an unset
capability is unsupported, and the core ignores a capability it doesn't
know and reads one of another shape as unset. A health check answers with
the object as the World declares it, its unknown and malformed keys
included, in its order, and leaves it out when the World declares none,
as the SDK does. Those the core reads:

| Capability | What it changes |
|---|---|
| `inBandFence` | Orchestrators of runs of spec version 9 or later write only with it (see Orchestrator deliveries). |
| `deploymentAffinity` | Runs replay only on their deployment (see Deployment affinity). |
| `hookRetention`, `hookForceClaim` | Hooks may retain their token and take it from another run (see Hooks). |
| `lockTicks` | Lock calls may wait for a tick (see Rate limits and locks). |
| `batchOutcomeBarrier` | With `createBatch`, the writes an orchestrator sends ahead join batches (see Running ahead). |
| `rateEventsInBatch` | With `createBatch`, rate limit calls made at once, or from an outcome that waits to be written, go out in one batch. |
| `consumedThrough` | Runs that allow it run ahead beside other writers (see Running ahead). |

`Host.methods` lists the World's methods by their dotted names
in the SDK's World, such as `events.createBatch` or `analytics.runs.list`,
and the core finds the optional members it uses there, as the SDK tells
them by the World having the method:

| Method | What it changes |
|---|---|
| `events.createBatch` | The orchestrator writes its events in batches, else one at a time. |

`Host.maxQueueDelayMs` is the furthest ahead the World's queue
takes a message, when it has a limit, which caps the hops of a wait's
timer (see Waits). Unset, the queue takes a message due any time ahead.

A host declares its World's: the JavaScript package passes a Workflow SDK
World's `capabilities` and its methods, and the Rust SDK's and
go-workflow's Worlds declare their own (Vercel's through
`workflow::worlds::vercel::VercelWorld`).
The SDK's other capabilities govern what the core doesn't do: `start()`
with a hook, rate limit and lock admission at `start()`, and the queue's
concurrency.

## Pure functions

What every host needs outside a delivery, and must do exactly as the SDK
does, is a pure function of the core, which a host calls (`wdk_pure_call`
with a `PureCall`) rather than keep a copy of:

| Call | Answers |
|---|---|
| `route{message, specVersion?}` | How a World's queue routes a message: its gate (a run's orchestrator message, other than an intermediate hop of a wait's timer, its run's ID; a lock tick `lock-tick:` and its ID), its concurrency key (the gate, for a run's message only from spec version 9 by its own or its options'), the run's spec version as `messageRunSpecVersion` reads it, and whether a message waiting behind its run's delivery may be coalesced into it. |
| `streamName{runId, namespace?}` | The stored name of a run's user stream, as `getWorkflowRunStreamId` names it. |
| `writeFrame{value, protection, entropy}`, `readFrames{bytes, runKey?}` | An object stream's frames: a big-endian `u32` length and the value's payload, never compressed; reading returns the whole frames' values and the bytes after them. |
| `deriveRunKey{key, scope, runId}` | A run's key: HKDF-SHA256 of the key, 32 zero bytes as salt, `<scope>|<runId>` as info (Vercel's project ID, or `workflow-postgres`). |
| `publicKey{runKey}` | The run's X25519 public key, which payloads written from outside the run are sealed to. |
| `withHealthCheck{method, url, specVersion?, nodeVersion?}` | The flow route's answer to a request, as `withHealthCheck` answers, or none for a request whose query (`url` is its path and query) has no `__health` parameter: its status, its headers in the SDK's order and its body (see Health checks). |
| `healthCheck{correlationId, probeRunId?, namespace?, deploymentId?}` | The probe `healthCheck` sends: the message `{__healthCheck, correlationId, probeRunId?}` on the `health_check` queue of the namespace's prefix, with spec version 1 (`SPEC_VERSION_LEGACY`) and the deployment in its options, and the run `wrun_hc_<correlationId>` and stream `__health_check__<correlationId>` its answer is read from. |
| `parseHealthCheckResponse{chunks}` | What the answer's chunks report, as `parseHealthCheckResponse` reads them: a JSON object with a boolean `healthy` and its fields of the right types (capabilities as `parseWorldCapabilities` reads them), `{healthy: true, format: text}` for text that is not JSON, or none. |
| `wrap{value, specVersion?, codec, protection, entropy, reader?}`, `open{payload, runKey?}` | The payload envelope: compressed with the host's `codec` (`zstd`, or `gzip` or `none` as `WORKFLOW_COMPRESSION_CODEC` and `WORKFLOW_DISABLE_COMPRESSION` choose) from spec version 5, at 1 KiB and a 5% saving; encrypted with the run's key or sealed to its public key. A payload written into another run names its `reader`, the `workflowCoreVersion` and `nodeVersion` that run records, and uses only the formats it reads, as the SDK's `getRunCapabilities` detects them: no compression without a release it knows, gzip without a Node.js that has zstd, and no run-key encryption before the release that reads it. |

`spec/vectors/pure` holds a call and its reply for each, which every host's
core gives. A wrapped payload's compressed bytes are its codec
implementation's, so a payload is compared by its format and the value it
opens to.

## What a binding implements

- **Host**:
  - the loop above: World calls, Store transactions, timers, and the push
    of the run's events when its World has one;
  - declaring its World's capabilities (see World capabilities);
  - mapping `WorldCall` to its World. Where a World keeps event data in the
    SDK's JSON (payloads in base64, times as ISO 8601 strings), the host
    converts it to the protocol's form and back;
  - the queue consumer that turns deliveries, lock tick messages among
    them, into `DeliveryStart` and outcomes into acks;
  - logging `Done.logs` and calling its lifecycle hooks for
    `Done.runEnded`;
  - keeping the `once` keys of World calls (see Waits);
  - the core's pure functions for what it does outside a delivery (see
    Pure functions).
- **SDK**:
  - workflow and step registration;
  - value conversion to and from devalue text, behind its `devl` prefix;
  - the executor that holds the delivery's workflow, applies jobs to it and
    sends commands, and discards it on `StartWorkflow` and at the
    delivery's end;
  - the user-facing API.

The Rust SDK (`crates/sdk`) is a binding that links the core as a crate: its
host loop is `runtime.rs`, which runs step functions on tokio, and its
executor is `executor.rs`, which holds the delivery's workflow on a thread
of its own between replays, polls it there, and lets it reach the replay
through a thread-local while it does.
Go and JavaScript reach the core through the wasm module.

## Telemetry

The core records no telemetry; the host and the SDK record what the
Workflow SDK does, under its tracer `workflow` and its names, so traces of
every language read alike:

- a span `workflow.execute <workflow>` per delivery, with `workflow.name`
  and the queue message's `messaging.*` attributes;
- a span `workflow.run <workflow>` per workflow the SDK holds, from the
  replay that starts it until it is discarded, with
  `workflow.run.id`, `workflow.run.status` and `workflow.events.count`;
- a span `step.execute <step>` per step attempt, with `step.name`,
  `step.id`, `step.attempt`, `workflow.run.id` and the outcome's
  `step.status`, and the histogram `workflow.step.execute.duration`.

World calls have no spans of their own. A first `step_started` carries the
step's `stepCreatedAt` option, as the SDK's does.

The core writes the Workflow SDK's step latency fields
(`StepLatencyEventData`) on the `step_completed` or `step_failed` of the
first attempt of the first step of each batch an orchestrator runs inline,
with the SDK's rules (`runtime/step-latency.ts`), so a backend reads a run's
latencies from its events: `ttfs` (from the run's creation to the step's
start, for a run's first steps when the delivery's first read of the log
held nothing but the run's creation and start and attribute writes, ending
at the first attribute write when there is one), `stso`, `stepCount` and
`eventCount` (from the previous step's outcome to the step's start, when
that outcome is the last event of the log and the workflow holds no open
wait or hook), `rsfs` (from the answer to the `run_started` the delivery
wrote to the write of the step's start), `finalSchedulingReplay` (the replay
that scheduled the step) and `optimizations`, in the SDK's order: `turbo`
(a turbo delivery), `optimisticStart` (the body started while its start was
written; see Optimistic starts), `preclaimedStart` (the start written with
the step's creation before the body) and `retained` (a workflow the SDK
held rather than replayed). Under turbo the run's creation is the time its
ID records, as the SDK reads it. The core sees time only in the host's
feeds, so each instant is the `now` of the feed the core acted on: a step
starts when the core has the host start it, a write is sent in the turn
that holds it, and a replay runs from the turn that activates the workflow
to the feed that reports it yielded. Whether a hook keeps `stso` from being
measured is read from the hooks the workflow holds open when it suspends,
as the SDK's suspension counts them: a hook created and disposed in the
same delivery, or disposed by an earlier one, does not. Step deliveries, as
the SDK's, record none.

The core hands the same values to the host with the attempt
(`StepInvocation.latency`), for each attempt that measures them, and the
host sets them on the attempt's `step.execute` span as the SDK does before
the step's code runs: `step.ttfs_ms`, `step.stso_ms`, `step.rsfs_ms`,
`step.final_scheduling_replay_ms` and `step.latency_optimizations`. An
attempt whose outcome isn't written, such as an optimistic start the World
refused, still carries them on its span.

### Hook-resume time to resume

The wake of a hook resume carries `hookResumeTiming`: when the resume
started (T0) and asked to queue the wake (T1). Its delivery tracks it as the
SDK's `resumeTrackingFromMessage` does, with T2 its `DeliveryStart.now`, T3
the time of the feed it first asks to replay in, and T4 the time of the
first replay that suspends awaiting a step, as the SDK's
`suspension.stepCount > 0`: a step it declares, or one it reached that the
log leaves without an outcome. The setup source is `run_started` when it
wrote the run's start and `event_load` otherwise. The batch of attempts
that runs inline next takes the resume, and the first of them to return
whose attempt can report reports the resume's time to resume as the SDK's
step executor does: the host reports when the attempt's code started (T7)
in `StepDone.codeStartedAt`, and the turn that answers it holds
`StepAttributes` with the `workflow.resume.*` attributes of
`computeResumeTtrAttributes`, from the write of its start (T5, the batch or
`step_started` that carries it), that write's answer (T6, left out when it
came after T7) and T7. The host keeps the attempt's span open until that
turn, sets the attributes on it and ends it. The batch reports once, and
not at all when none of its attempts can (only first attempts do, and only
when the times never go back). When a pass's new steps all run from their
own messages, the first step message it queues carries the timing on
instead, with `consumerStartedAtMs`, `replayStartedAtMs`,
`nextStepEncounteredAtMs` and `setupSource` (the SDK's
`resumeTimingForMessage`), and the step delivery reports it on that
attempt, with `stepExecution: "dispatched"`, from its own `step_started`
write, answer and the code start its host reports. A step message without
`consumerStartedAtMs` reports nothing.

## Open questions

- **Vercel's World against the live service.** The Rust SDK's Vercel World
  is checked against the SDK's client code and its encoding, not against
  Vercel's servers. It writes streams over the stream socket, fetches run
  keys and reads the live feed of `events.subscribe` over the events
  socket, but sends `events.create` over HTTP rather than the events
  socket, and does not preload the event log a `run_started` answers.
