# Data model

The World data a run is recorded in. Types are in `crates/protocol`
(`ids`, `time`, `payload`, `status`, `event`, `entities`, `queue`, `world`,
`client`).
The shapes follow the Workflow SDK's World spec, version 9
(`SPEC_VERSION`), so SDK tooling reads runs of every language.

## Runs are event logs

A run is an append-only log of events. Runs, steps, hooks and waits are views
a World derives from it, and the log is the only copy of their payloads:
views record which event holds a payload and read it from there.

Every event has a `runId`, an `eventId`, an `eventType` with its `data`, a
`correlationId` (the step, hook or wait it belongs to; empty for run events),
a `createdAt` and the writer's `specVersion`. `occurredAt` and `resumeId` are
set when the writer gave them, and `consumedThrough` on a write the SDK's
orchestrator made running ahead (see the worker protocol's Replay). An
in-band write's `createdAt` is its `occurredAt` when it has one, and the run's
lifecycle times follow it, except that a run never starts before its
`createdAt`: a `run_started` the writer decided before the run existed, as a
resilient start's can be, starts the run at its creation. A run is created at
the World's clock, whether by its `run_created` or by a resilient start's
`run_started`.

| Event | Correlation | Data | Payload field |
| --- | --- | --- | --- |
| `run_created` | — | `workflowName`, `input`, `attributes`, `deploymentId`, `encryptionPublicKey`, `executionContext`, `startHook`, `allowReservedAttributes` | `input` |
| `run_started` | — | none, or the run's creation when it creates the run | `input` |
| `run_completed` | — | `output` | `output` |
| `run_failed` | — | `error`, `errorCode` | `error` |
| `run_cancelled` | — | none, or `cancelReason` | — |
| `attr_set` | — | `changes`, `writer`, `allowReservedAttributes` | — |
| `step_created` | step | `stepName`, `workflowName`, `input`, `inline`, `creatorMessageId` | `input` |
| `step_started` | step | `stepName`, `attempt`; on an inline step's first start also `workflowName`, `input`, `inline` | `input` |
| `step_completed` | step | `stepName`, `attempt`, `result`, telemetry | `result` |
| `step_retrying` | step | `stepName`, `attempt`, `error`, `retryAfter` | `error` |
| `step_failed` | step | `stepName`, `attempt`, `error`, telemetry | `error` |
| `hook_created` | hook | `token`, `metadata`, `isWebhook`, `isSystem`, `tokenRetentionUntil`, `force`, `forceClaimedFrom` | `metadata` |
| `hook_received` | hook | `payload`, `workflowName`, `token` | `payload` |
| `hook_disposed` | hook | none, or `token`, `forceClaimedBy` | — |
| `hook_conflict` | hook | `token`, `conflictingRunId`, `forceRefusedReason`? | — |
| `wait_created` | wait | `resumeAt`, `creatorMessageId` | — |
| `wait_completed` | wait | none, or `resumeAt` | — |
| `noop` | — | none | — |

Deleting a run's data removes each event's payload field and keeps the rest.
A `hook_created` without `isWebhook` reads as a webhook's.

Only a World writes `hook_conflict` and `noop`, and `run_created` is written
by creating a run, never appended.

## Identifiers

| ID | Form |
| --- | --- |
| Run | `wrun_` and a ULID. The ULID's time is the run's creation time; a World with regional run IDs sets its top bit as a region tag, which readers clear. |
| Step, hook, wait | `step_`, `hook_`, `wait_` and a correlation ULID drawn from the run's seed. |
| Event | `evnt_` and the event's slot as 26 decimal digits, from 1, so IDs sort in log order. |
| Wait view | The run ID and the wait's correlation ID joined by `-`. |

## The run's seed

Every ID, hook token and random value a run's workflow code uses comes from
one generator, so every replay draws the same values in the same order:

- The generator is seedrandom's ARC4, seeded with
  `<run ID>:<workflow name>:<deployment ID>`.
- Correlation IDs are monotonic ULIDs at the run's creation time. The first
  draws 16 values, one per character, each the floor of the value times 32,
  prepended so the first draw ends last. Each later ID is the previous one
  plus one and draws nothing.
- A hook token is 21 characters of Nano ID's URL alphabet, read from the end
  of 34 drawn bytes, each byte the floor of a value times 256, masked to 6
  bits.
- Workflow code's random values are the generator's values themselves, as
  `Math.random` returns them, and its random bytes are drawn as above,
  interleaved with the IDs in the order the code asks.
- A run with a start hook reserves the start hook's ID, `hook_` and the run
  ID's ULID. A hook that draws that ID draws again.
- Every value comes from the JavaScript libraries the Workflow SDK uses:
  seedrandom, ulid's `monotonicFactory` and Nano ID. The seed vectors in
  `vectors/seed/` hold their output.

The core's implementation is `crates/core/src/seed.rs`, checked against
the seed vectors.

## Payloads

A value is stored as a payload. Payloads are made in two layers:

1. **Devalue text**: the Workflow SDK's value format, a JSON superset that
   keeps JavaScript types (dates, maps, sets, typed arrays, errors, and so on).
   Each SDK maps its language's values onto it. On the worker protocol this is
   an `EncodedValue`.
2. **The envelope**: a format prefix, optional compression (zstd by default,
   or gzip, for payloads of at least 1 KiB that save at least 5%), and
   optional encryption with the run's key (`encr`) or sealing to the run's
   public key (`encp`). This is a `Payload`, and only the core makes and opens
   it.

The envelope's layers, from the outside in:

- `encr`: AES-256-GCM with the run's 32-byte key, a 12-byte nonce in front
  of the ciphertext and tag. Payloads a run writes for itself use this.
- `encp`: sealed to the run's X25519 public key, for payloads written into a
  run by someone without its key. The run's scalar is HKDF-SHA256 of its key
  (a salt of 32 zero bytes, info `workflow/encp/x25519/v1`). A sealed payload
  is an ephemeral public key, a 12-byte nonce, and AES-256-GCM ciphertext
  and tag, under the key HKDF-SHA256 makes of the shared secret (zero salt,
  info `workflow/encp/aes256gcm/v1`, the ephemeral public key and the
  recipient public key).
- `zstd` or `gzip`: the layer inside it, compressed. A layer is compressed
  only when it is at least 1024 bytes, `devl` included, and the compressed
  layer with its prefix is under 95% of it. A compressed layer opens to at
  most 100,000,000 bytes.
- `devl`: the devalue text.

Layers nest only in that order, each at most once, as the Workflow SDK writes
them; anything else is refused. The codec follows the run being written to:
zstd, or gzip when its readers lack zstd or the core has no zstd to write
with. zstd is written at level 3 in one frame with its content size and no
checksum, as the SDK writes it: the native core with libzstd, whose bytes
are the SDK's, and the wasm module with its host's zstd (see
[worker-protocol.md](worker-protocol.md)), whose bytes may differ from the
SDK's while opening to the same text. Nonces and ephemeral keys come from ChaCha20 seeded with the
host's `DeliveryStart.entropy`; workflow code never draws from it.

A run's argument list is stored as `[input]`, and a step's the same way.

Errors are stored in the SDK's error format, devalue text the SDK reads back
as the same error types. A plain `Error` is `["Error", i]` and an object of
`name`, `message`, `stack` and, when it has one, `cause`. An error type the
SDK serializes on its own (`FatalError`, `HookConflictError`, ...) is
`[type, i]` and an object of `message`, `stack`, its own fields and, when it
has one, `cause`. The core runs no JavaScript, so its stacks have no
frames: `stack` is the header V8 starts a stack with, `<name>: <message>`
(the name alone when the message is empty). The SDK's `WorkflowError`s
(its runtime and World errors) read their stack in their constructor
before they set their name, and follow it with `Caused by:` and the stack
of a cause that is an error, so theirs is `Error: <message>` and the cause's
stack on the next line. The wrapper of a step's last failure takes the stack
of the step's error when it has one.
Strings are written as devalue writes them: `JSON.stringify`, with `<`,
U+2028 and U+2029 escaped. Equal strings share one index.

The core's implementation is `crates/core/src/envelope.rs` and
`crates/core/src/error.rs`; go-workflow's is `internal/devalue`,
`internal/envelope` and `internal/sdkerror`.

### State references

A run whose steps pass a value from one to the next (a state object that
each step returns changed) would store the whole value again with every
step. The Workflow SDK stores its deeply frozen values instead as state
records, devalue's `StateRefV1` type, and the core does the same
(`crates/core/src/state/`):

- `{ kind: "ref", logId, version }`: a version the reader already knows.
- `{ kind: "patch", logId, base, version, ops }`: the changes (`set`,
  `del`, `append`, `order`) from a known version of the same log.
- `{ kind: "full", logId, version, value }`: the whole value, a shallow copy
  whose children are written inline.

A version's log is the chain of versions built on each other. A value is
written whole again once its changes since the last whole copy pass 64 KiB
and half its JSON size, or after 1,000 changes; the size is measured once
and reused while the changes since can't have grown enough. A change's
strings of 128 characters or more that the run's input or a hook payload
holds are written as `StateSrcV1` references `[id, path]` to them, `id`
being `run` or `hook:<eventId>`.

Only step outputs and step inputs hold records, and readers rebuild them
from the run's own log: replay registers the versions of the step outputs
it takes and the strings of the run's input and of the hook payloads it
takes. Step inputs are written with references to the versions replay
knows, and not remembered. A step reads its input with a fresh context,
unless the input refers to versions a fresh context lacks: then it first
rebuilds the context from the run's input and its log's `hook_received`
and `step_completed` events, in order, without writing source references.
Its output is written against what that context knows, in a layer of its
own: steps never build on each other's uncommitted output. A version the
log lacks fails the step for good with a `FatalError` (`Cannot read the
frozen state in this step's input: ...`) whose cause is the SDK's
`WorkflowStateMissingError`; any other record that can't be read is the
attempt's error, which the step retries. Records are handed only to a host
that keeps the run's state: a sandboxed engine's, or one that sets
`DeliveryStart.stateRecords` (see [worker-protocol.md](worker-protocol.md),
State references). For any other, the core replaces them with the values they
stand for, and removes a step input's marker.

A workflow that reads records marks each step input
`{ args, closureVars?, thisVal? }` it writes with `stateRefs: 1`, after its
other keys; a step whose input lacks the marker writes no records. The
core marks every such input it writes, its own steps' too; a host that keeps
the state marks its own.

The Workflow SDK writes as state the values a workflow froze, with
`Object.freeze` or immer, and knows them by object identity: a value is a
known version when it is the object a step handed back (`versionOf`), and
the parts of a new value that are objects of known versions (immer's
shared subtrees) are those versions' parts. A value that is not a known
object is compared with the closest known version by value
(`sameState`): arrays and plain objects by their items and keys, Dates by
their time and `Uint8Array`s by their bytes, and other objects (Maps,
Sets, buffers and other typed arrays) by identity alone. Within one
payload, devalue writes an object once wherever it recurs, and two
separate equal objects apart.

The core keeps those identities (`crates/core/src/state/`). Its arena gives
each object of a payload its own node, never one node for equal objects,
and the sharing a payload's devalue graph expresses is kept: a step output
read back shares the objects it holds with the previous version of its log
as the SDK's `shareState` shares them, except those the payload also holds
outside the shared copy (`PayloadAliases`). Other languages mark a frozen
value in a step's arguments or result by wrapping it in devalue's `Frozen`
type (`FROZEN_TAG`): go-workflow's `workflow.Frozen[T]`
(`workflow.Freeze`) and the Rust SDK's `workflow::Frozen<T>`. The core
writes each value a mark wraps, and everything it holds, as state, and
writes the payload without the marks; unmarked values are written as they
are, as a JavaScript workflow's unfrozen values are.

A host that sets `DeliveryStart.frozenIdentity` gets each object of a value
the core rebuilds from state wrapped as `["Frozen", index, token]`: the
token names that object in the core's state context (a workflow pass, or a
step attempt), as JavaScript's identity names the object. The host keeps
the token with the value it reads (a frozen value, and in Go also the
pointers, maps and slices of its contents), and wraps the value with it
when it passes the value on. The core takes a tokened value for its object
when the value still holds the object's data, item for item, else as a new
object. A value wrapped as `["Frozen", index]` without a token is a value
frozen anew: a new object, however equal to a known one. Tokens are good
only in the context that handed them out; a host can't keep identity
across deliveries, nor can a JavaScript workflow, which replays.

For the same object graph, the records the core writes are the SDK's, byte
for byte, including those a step rebuilds from the log. A host's values
carry identity only where the host gives them one: Go's value structs,
arrays and strings, and Rust values other than `Frozen<T>`, have none,
so parts kept from version to version keep their identity only when the
host holds them as pointers, maps or slices (Go) or `Frozen<T>` (Rust).
Version ids are random UUIDs, as the SDK's are.

## Wire encoding

Across the C ABI and WebAssembly, every message is CBOR. JSON is supported for
debugging and test vectors. In both, field names are camelCase and enum values
are snake_case. Bytes are CBOR byte strings, or standard base64 strings in
JSON. In CBOR a time (`Timestamp`) is a tag 1 time of epoch seconds, an
integer when it falls on a whole second and a float otherwise, as `cbor-x`
writes a JavaScript `Date` and World Remote writes its times; in JSON it is
Unix milliseconds as an integer. Readers take a time in any of these forms:
a tag 1 time, a tag 0 RFC 3339 time, RFC 3339 text, or milliseconds as an
integer or a float with no fractional part (cbor-x writes integers past 32
bits as floats). The SDK's numeric times (`UnixMillis`: `stepCreatedAt`,
`runContext.startedAt`, a wait continuation's `resumeAtMs` and `hopAtMs`,
a lock tick's `at`) stay milliseconds. Durations are milliseconds. A
`Result` is `{"ok": value}` or `{"err": error}`.

`spec/schema/protocol.json` is a JSON Schema (draft 2020-12) of every
message, derived from `crates/protocol` and checked against it in CI. Hosts
generate their protocol types from it, as the Go module's `go/protocol` is.
The schema also says which fields hold bytes and times, which is what a host
converting a World's JSON event data needs.

It also tells a host the exact bytes the core writes. A struct's
properties are in the order the core writes its fields. A field with a
`default` is always written; any other field that is not required is left
out when empty. A struct that flattens another, such as `Event`, is written
as a map of indefinite length; its `x-flatten` names the field the
flattened entries follow (`""` for first). The core writes floats in eight
bytes and maps' keys in byte order.

## The World interface

Every SDK's World has the shape of `@workflow/world`'s `World`, so a World,
an executor and a client written in different languages work together:

- **Methods.** A World has the JavaScript World's namespaces and methods:
  `runs.get`, `events.create`, `hooks.list`, `queue.queue`,
  `queue.queueBatch`, `locks.tick`, `streams.write` and the rest. A group
  that is optional in JavaScript, such as `locks`, is optional in every
  SDK, and a World without it answers `unimplemented`. In Rust each
  namespace is a trait the `World` returns, `world.runs().get(input)`, and
  an optional one is an `Option`, `world.locks()`.
- **Inputs.** A method takes one input, named after the method
  (`EventsCreateInput` for `events.create`), whose fields are the
  JavaScript method's parameters under their names. `queue(queueName,
  message, opts)` takes `QueueInput` with `queueName`, `message` and
  `opts`.
- **Types.** A type keeps its JavaScript name: `QueuePayload`,
  `WorkflowInvokePayload`, `HealthCheckPayload`, `LockTickPayload`,
  `QueueOptions`, `QueueResult`, `QueueBatchResult`, `RunInput`,
  `StepDispatchInput`, `RunDispatchContext`, `HookResumeInput`,
  `WaitContinuation`, `StartHook`, `LockTickResult` and `Capabilities` for
  `WorldCapabilities`. A type JavaScript leaves unnamed takes the name of
  the parameter or method it comes from: `QueueMeta` for a queue handler's
  `meta`, `QueueHandlerResult` for what the handler returns, and `Spec` for
  World Remote's `world.spec`. Names carry no transport prefix, and a
  function is named for what it returns.
- **Capabilities.** A World declares its `Capabilities` under the
  JavaScript names and meanings. What else it serves, such as batch writes
  or analytics, it declares in `Features`.
- **Handlers.** An executor takes a delivered message and its `QueueMeta`
  (`queueName`, `messageId`, `attempt`, `deliveryCount`, `createdAt`, the
  platform's `requestId` for the request delivering it when it has one,
  which the orchestrator's logs carry where the SDK's do, and the
  `deploymentId` the message was addressed to, which JavaScript's meta
  leaves out) and
  answers a `QueueHandlerResult`: empty to acknowledge the message, or
  `timeoutSeconds` to have it delivered again after that many seconds. An
  error has the World retry it as its queue retries failures.

World Remote's RPC methods are the same methods, under the same names, and
take the same inputs.

### Queue messages

Every message of a run is queued on its workflow's queue,
`__wkf_workflow_<workflowName>`, or `__<namespace>_wkf_workflow_<workflowName>`
under a queue namespace, and a lock tick on the lock tick queue,
`__wkf_workflow_$lock-ticks`. The message is a `QueuePayload`, one of:

- `WorkflowInvokePayload`: a run's orchestrator or step message. It holds
  the run (`runId`, `runSpecVersion`), a step message's step (`stepId`,
  `stepName`, `stepAttempt`, `stepResent`, `stepCreatedAt`,
  `stepCreatedEventId`, `stepInput`, `runContext`), a wait's timer
  (`waitContinuation`), a run's creation on its first message
  (`runInput`), a hook resume (`hookInput`) and the rest of the SDK's
  fields the native runtimes read: `recovery`, `completeWaits`,
  `replayDivergence`, `deploymentMismatchRetryCount` and `traceCarrier`,
  and on a resume's wake `wakeEventId` and `hookResumeTiming`.
- `HealthCheckPayload`: `{__healthCheck: true, correlationId}`.
- `LockTickPayload`: `{__lockTick: true, id, deploymentId}`.

`QueueOptions` holds what the queue keeps outside the message:
`deploymentId`, `idempotencyKey`, `delaySeconds`, `retentionSeconds` and the
run's `specVersion`. Times in a message are Unix milliseconds, except
`runInput.startHook.tokenRetentionUntil`, a time. In JSON, bytes are written
as `{"__type":"Uint8Array","data":"<base64>"}` and that time as
`Date.toISOString` writes it; in CBOR they are a byte string and a time.

## World adapters

The core sees events, runs, steps and hooks in the protocol's form. A host
converts them from and to its World's own form, field by field, using the
schema's marks for bytes and times:

- **Worlds that keep the SDK's JSON** store bytes as standard base64 strings and times as ISO 8601
  strings. A host writes a time as JavaScript's `Date.toISOString` does
  (UTC, three fractional digits, `Z`, e.g. `2025-03-26T10:15:05.176Z`), and
  reads any RFC 3339 time, truncated to the millisecond. Numbers, strings
  and the rest of the JSON stay as they are.
- **The SDK's own Worlds** (world-local, world-postgres, Vercel's) hand the
  JavaScript host `Date`s and `Uint8Array`s, which cbor-x writes as the
  core's tag 1 times and byte strings, so the host passes them through.

Fields the schema doesn't mark as bytes or times keep their JSON values.

### The SDK's World interface

`@eriicafes/workflow-native/world` (`js/native/src/world.ts`) answers World calls with a World
that implements `@workflow/world`'s `Storage`, passing the World's values
through: the core reads the SDK's shapes as they are, ignoring fields the
protocol doesn't define (`ownerId`, `projectId`, `environment` on hooks),
and reads an event's `eventData` as its `data`. `describeWorld` gives the
core the World's `capabilities` object and its methods, and no
`maxQueueDelayMs`, as the SDK's Worlds declare no queue limit, `limits` reads the SDK's wait hop and poll variables from the
environment (see Waits in the worker protocol), and `optimizations` reads
`WORKFLOW_TURBO`, `WORKFLOW_OPTIMISTIC_INLINE_START` and
`WORKFLOW_OPTIMISTIC_BACKGROUND_START` (see Optimistic starts). The calls map as follows:

- An event's `data` is the SDK's `eventData`, and its `occurredAt`,
  `consumedThrough` and the options of `events.create` are the SDK's create
  params (`eventCount`,
  `resumeId`, `resumePayloadDigest`, `afterStepBody`, `stepCreatedAt`).
- The in-band fence (`inBand`, `expectedSeqInBand`), a page's `snapshot`
  (`seq`, `seqInBand`) and a write's `allocated` and `hasMore` are the
  SDK's, passed as they are. An `events.create` that is not in-band, other
  than a `run_created`, says so (`inBand: false`), as the SDK marks the
  writes it makes outside the run's orchestrator.
- A run, step or hook the World answers without a `specVersion` is a
  legacy one (1), as the SDK reads it (`SPEC_VERSION_LEGACY`).
- `runs.get` reads with the call's `resolveData`, `"all"` when it names
  none; `events.list` and `events.get` read with `resolveData: "all"`.
  `events.list` reads the log in ascending order unless its pagination asks
  for `desc`. `events.create` passes the call's `skipPreload`, which the
  core sets on the `run_started` a run's first delivery writes without
  reading the log, as the SDK does.
- An event a write is answered with keeps only the payloads its data holds
  as bytes: a World may answer with references in their place, and the core
  takes the payloads the write sent.
- `events.create` with a `run_created`, or a `run_started` that carries the
  run's creation, is the SDK's `events.create` of that event, with a null
  run ID when the call's is empty.
- The SDK answers a `run_started` of a running run with the run and no
  event; the core reads that answer as the run already started.
- Calls the World has no method for answer `unimplemented`.

A thrown error becomes a `WorldError`: its `name` is the error's class name,
and the classes the core branches on set the code and sentinel:

| Class | Code | Sentinel |
| --- | --- | --- |
| `EntityConflictError` | `conflict` | `entity_conflict` |
| `RunExpiredError` | `conflict` | `run_expired` |
| `InBandSupersededError` | `conflict` | `in_band_superseded` |
| `HookConflictError` | `conflict` | `hook_conflict` |
| `HookNotFoundError` | `not_found` | `hook_not_found` |
| `WorkflowRunNotFoundError` | `not_found` | `run_not_found` |
| `TooEarlyError` | `too_early` | `too_early` |
| `ThrottleError` | `resource_exhausted` | `throttled` |

Any other error takes its sentinel from the SDK's `code` (such as
`wait-completion-in-band-only` or `lock-not-held`; `run-already-started` is
`run_already_started`) and its code from its
HTTP `status`: 400 and 422 `invalid_argument`, 404 `not_found`, 409, 410 and
412 `conflict`, 425 `too_early`, 429 `resource_exhausted`, and `internal`
otherwise. A `retryAfter` in seconds becomes milliseconds, and a
`retryAfter` time becomes `retryAt`.

### Client calls

`client` holds the World calls tools and clients make, which the core never
does: `ClientCall`, answered with a `ClientResult` or a `WorldError`. They
are the rest of `@workflow/world`'s World interface, under its method names:
`runs.list`, `runs.setAttributes`, `runs.deleteDataMany`, `steps.get`,
`steps.list`, `events.listByCorrelationId`, `hooks.get`,
`hooks.list`, `streams.close`, `streams.getChunks`, `streams.getInfo`,
`streams.list` and the `analytics.*` reads. `runs.waitForTerminalStatus`
and `analytics.usage.getRun` are left out. Each follows the SDK's method:

- A list takes `pagination` (`cursor`, `limit`, `sortOrder` `asc` or
  `desc`) and answers a page: `data`, `cursor`, `hasMore` and, from a World
  that limits how far back it searches, `pageInfo`. Defaults, orders and
  cursors are the World's own, as the SDK's World answers them.
- `resolveData` `none` leaves payloads out: a run's and a step's input and
  output, a hook's metadata, and each event's payload field as the SDK's
  `stripEventDataRefs` strips it. An event keeps its other data.
- `streams.getChunks` reads after a `cursor`, or from `startIndex` when
  there is none, negative to count back from the end. `wait` asks a World
  that can hold a read to wait, at most 30 seconds, for a chunk while there
  is none and the stream is open. Chunks number from 0.
- `runs.deleteDataMany` answers a summary and one outcome per run, in the
  order asked: `deleted`, `already_deleted`, `skipped`, `not_created`,
  `not_found` or `failed`.

`Features` names the optional calls a World serves, such as `analytics`,
`setAttributes`, `deleteData` and `createBatch`. A World answers a call it does not serve
with `unimplemented`.

### Vercel's World

The Rust SDK's `vercel` feature answers World calls against Vercel's World
over HTTP, without the SDK: it ports `@workflow/world-vercel`'s client,
sending each request and waiting out its retries as the client does. It
maps calls and errors as
the SDK's World interface above does, and speaks the World's wire:

- `runs.get` is `GET /v2/runs/<id>` in CBOR, with `remoteRefBehavior`
  `lazy` and the payloads left out for `resolveData: "none"`, and `resolve`
  otherwise. Event calls go through
  `/v5/runs/<id>/events` for runs of spec version 9 and later and `/v4`
  before; `events.list` and `events.get` take the client's spec version,
  writes their event's.
- A write is one frame (`u32` meta length, CBOR meta, `u32` body length,
  raw payload) with the SDK's meta keys in the SDK's order, encoded as
  `cbor-x` encodes them: times as tag 1 dates, the in-band fence as
  `inBand` and `expectedSeqInBand`, the writer's event count as `maxSlot`,
  hook fields as `hookToken` and the like. `events.createBatch` sends its
  frames back to back to `.../events/batch`; an in-band batch's events take
  the slots after the expected count, one each.
- Reads return frame streams ending in an `_end` frame, whose `snapshot`
  (or the `x-wf-snapshot-*` headers) gives the page's snapshot.
  Writes return a CBOR map with the event and its entities.
- Errors map by status and body code as `errorForResponse` does, then as
  the table above. A `409 run-already-started` is `run_already_started`, a
  404 on `runs.get` is `run_not_found`, and a 404 with a code on
  `hook_received` or `hook_disposed` is `hook_not_found`. A request that
  got no response is `TRANSPORT` (`internal`), `TIMEOUT`
  (`deadline_exceeded`) or `ABORTED` (`cancelled`).
- Retries follow the SDK: reads retry 500, 502, 503 and 504 and broken
  connections five times (500 ms doubling, at most 30 s, or the
  `Retry-After`), and a full-log read resumes a cut stream after its last
  event twice. Writes wait out a 429 for at most 30 s in all (15 minutes
  for a step's outcome) and a `503 start-hook-run-pending` for 30 s from
  the first attempt, both stopping 15 s before the configured deadline,
  and retry transient failures (no response, 5xx, an unreadable body)
  twice after 100 and 200 ms, never for an in-band write and only for the
  event types the SDK retries. The SDK adds up to 50 ms of jitter to the
  last; the client, having no randomness, adds none.

Payload envelopes pass through as bytes: the core opens their `gzip` and
`zstd` layers itself. The client sends no preload, so a `run_started`
answers no events, and it uses only HTTP, where the SDK writes over the
run's WebSocket when one is open. Fetching a run's encryption key
(`runs.getEncryptionKey`) and queues answer `unimplemented`. Its `capabilities()` are the
SDK's Vercel World's that the core reads, and its `features()` have
`createBatch` and a `maxQueueDelayMs` of 23 hours, the delay world-vercel
clamps to.

A `ClientOperation` answers client calls the same way, over the routes
world-vercel's methods use: `/v2/runs`, `/v2/runs/<id>/steps`, `/v2/hooks`,
`/v2/runs/<id>/attributes`, `/v4/runs/purge`, `/v4/runs/<id>/events` and
`/v4/events` for events by correlation ID, the stream routes under
`/v2/runs/<id>` and `/v2/analytics`. It checks what world-vercel checks
before sending (the analytics IDs, limits, windows and attribute filters,
and a single `status` for `runs.list`), maps purge outcomes to the SDK's
(`purged` is `deleted`). `streams.getChunks` answers at once and reads after a
cursor only: a `startIndex` without a cursor answers `unimplemented`.
