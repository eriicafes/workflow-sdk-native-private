# World rules

How a World decides its writes. Types are in
`crates/protocol/src/rules.rs` and `crates/protocol/src/store.rs`; the
machine is `crates/core/src/rules/`, and the sessions that run it on a
Store are `crates/core/src/session.rs` and `crates/core/src/store.rs`.

A World stores runs and answers World calls. Which writes a call may make,
and what they change, are the same for every World: a step is created once,
a finished run takes no new entities, a hook's token has one owner, a lock
key admits at most its concurrency. The core decides them, as it decides
how a delivery executes, so Worlds of every language store the same runs
and refuse the same writes. A World that leaves its writes to the core is
a Store: it only reads its records and commits what the core decides.

The rules are those of the Workflow SDK's Local World,
`@workflow/world-local`, with its error codes, sentinels and messages: the
in-band fence, `run_created` with its start hook, the resilient start,
terminal-run guards, step ordering, hook tokens, forced claims and
retention, hook resume deduplication, waits, attributes, rate limits,
locks and their reclaim when a run ends, zero retention, which deletes
a run's payloads when it ends, and the deletion of a run's data on demand
(`runs.deleteData`). The machine also decides a lock tick
(`locks.tick`), which world-local doesn't run, from the Workflow SDK's lock
rules (`@workflow/world`'s `locks.ts`), a World's own limits on locks
and on the release of an ended run, and a World's time-based retention
(`runs.expire`), which world-local lacks, as go-workflow's Postgres World
keeps it.

## Parties

- **Rules**: a sans-IO state machine, one per decision. It does no I/O and
  keeps no state between decisions.
- **Session**: the core's driver of the rules for one write, on a Store
  (see "Stores and sessions"). It runs the machine, decides again when the
  Store reports a conflict, and does what follows a decision: naming lock
  ticks, continuing an ended run's release, filling the answer.
- **Store**: the World. It reads the records a session asks for and commits
  what it decides, atomically.

## The loop

```text
machine = Rules::start(RulesStart{call, now, limits, tag})
loop:
  match machine.next():
    Read{reads}     -> answers = [store.read(read) for read in reads]
                       machine.send(RulesAnswer{answers})
    Done{decision}  -> store.append(decision.events)
                       store.apply(decision.writes)
                       commit
                       answer the call with decision.result,
                       or with decision.error
```

- `call` is `events.create`, `events.createBatch` or `locks.tick`, with
  the World call's input, `runs.reclaim` (see "Releasing an ended
  run"), or `runs.deleteData` or `runs.expire` (see "Retention"). Other
  calls are the World's own.
- `now` is the World's clock; the machine has no other. `limits` holds
  `maxEvents`, the most events a run records (reported as a result's
  `maxEvents`), `hookRetentionDays`, the longest a hook token's retention
  may reach past now, and the optional limits under "Limits". `tag` is the
  World's tag, or none.
- A `Read` names records by key. The World answers each, in order, with the
  record or with `none`. Its first `Read` asks for the records the call's
  events name, which their decisions check unless they are refused first:
  their run; a step event's step and a wait event's wait; a
  `hook_received`'s or `hook_disposed`'s hook and disposal, and a
  resume's record; a `hook_created`'s token, disposal and earlier
  `hook_created` (`findEvent`); and the lock calls and hooks a
  `run_completed`, `run_failed` or `run_cancelled` releases; and the log
  a `run_started` preloads, its first `maxEvents` slots (`events`), unless
  it asks for no preload (`skipPreload`). A tick's
  first asks for the tick, a reclaim's for the run, its lock calls and its
  hooks, a data deletion's for the run, and an expiry's for the run and its
  hooks. After that it asks for one record at a time, or for several it
  knows it needs together, and decides again from the start with every
  record it has, so it asks for a record at most once per call. A run's
  common writes need no read beyond the first; a `hook_disposed` reads its
  hook's token in a second round, since only the hook names it.
- The machine reads its own writes: a batch's later events see the writes
  of the earlier ones.
- `Done` carries the events to append, the record writes, and what the call
  answers: `result`, or `error` instead. It names in `reclaimPending` a
  run whose end left records to release, carries in `lockHandoffs`
  the slots a `runs.reclaim` handed on, and, when the call ended a run,
  carries in `expireAt` when `runs.expire` first has something to do for
  it (see "`runs.expire`"). A refused call carries no events
  and no writes, unless the refusal is recorded: a start hook admission
  refused for a token another run holds records the refusal
  (`putStartHookRejection`), and a `lock_acquired` whose call still waits
  records the key's state (`putLockKey`, `putLockCall`). The session
  commits those and answers the error.

## Stores and sessions

A Store World runs no rules itself. The core decides each of its writes in
a session, and the World serves the session's requests from its records:

```text
session = CallSession::start(CallStart{call, now, store})   # a client's write
loop:
  match session.next():
    Read{reads}      -> store.answer(Records{[read(read) for read in reads]})
    Commit{commit}   -> append commit.events, apply commit.writes,
                        check commit.conditions, commit:
                        Committed, or Conflict when a record read or a
                        condition changed
    Done{result, lockHandoffs} -> answer the call
```

- **Transactions.** Each decision is one Store transaction: its first
  `Read` opens it, more `Read`s follow, and its `Commit` closes it. Every
  transaction ends with a `Commit`, empty for a decision that writes
  nothing. A Store answers `Conflict` when the commit would not hold, and
  the session decides the write again from fresh reads, at most 64 times;
  `Failed` ends the write with the Store's error.
- **`StoreConfig`.** `tag` and `limits` are what the rules decide by.
  `conditions` says that the Store checks a commit's `conditions`
  (`StoreCondition::Run`: a run's event count and in-band count are as
  given): a delivery's session then decides its next write from the
  records its last commit left (see "Payloads") and conditions the commit
  on them, rather than reading them again. A Store that holds what it read
  until it commits, such as a database's row or advisory locks, sets none.
- **A delivery's writes.** A delivery on a Store World
  (`Host.store`) decides its `events.create`,
  `events.createBatch` and `locks.tick` itself, one at a time, before its
  other World calls: it asks with `Action::Read` and `Action::Commit`, and
  the host answers with `Answer::Store`.
- **A client's writes.** A client's `events.create` and
  `events.createBatch` (a run's creation, a cancel, a hook resume), and a
  World's own `locks.tick`, `runs.deleteData` and `runs.expire`, go through
  a call session: `CallStart` starts it, `CallNext` asks, `StoreAnswer`
  answers. `CallNext::Done` carries the answer and, in `lockHandoffs`, the
  slots its releases handed on that no result holds; the World wakes their
  runs.
- **`expire`.** A commit whose decision ended a run carries when
  `runs.expire` first has something to do for it (`RunExpiry`), for a
  Store that schedules expiries per run.
- **`reclaim`.** A commit whose decision ended a run and left its release
  to `runs.reclaim` names the run, which the session reclaims once the
  commit committed. A Store that recovers a release a stopped process
  left, such as by queueing a delivery that reclaims the run, records it
  with the commit.

Around each decision the session:

- refuses a batch whole, committing nothing, when one of its events is
  refused because its run does not exist (`run_not_found`);
- refuses a write to a run retention deleted, which the Store reads as
  `swept` (see "Deleted runs");
- names the lock ticks a lock write needs and answers it with the first
  (see "Lock ticks");
- gives an `in_band_superseded` refusal the run's counts, `seq` and
  `seqInBand`;
- answers a client's `run_started` of a run that started with the run and
  no event, in band with `allocated` 0, and with the log the rules read for
  its preload unless it asks for none, as world-local answers it; a
  delivery's is refused with `run_already_started`, which the core handles
  itself;
- once a write that ended a run commits, continues the run's release with
  `runs.reclaim` while a decision names the run in `reclaimPending`, at
  most `maxEvents` + 1 times, adding the slots each hands on to the write's
  answer (to the batch result that ended the run, for a batch). A failed
  reclaim ends the release silently, except in `runs.expire`, which
  reports it: the run's end has committed, and its expiry releases the
  rest. A `runs.expire` that left a release expires the run again, at most
  4 times, merging what each did into one `runExpired`.

## Payloads

The rules never read a payload's bytes: they only check whether a step's
first `step_started` has an input, and move payloads from the call to the
events, records and result of the decision. A Store may therefore read its
run, step and hook records without their payloads.

A delivery's session answers the core without echoing payloads the core
already holds: the results of its writes carry the run, step and hook as
the records left them, and the only payload it reads after a decision is a
started run's input, when the Store read the run without it. Between a
delivery's writes the session keeps the run and step records its last
commit left, with their payloads stripped, and decides the next write from
them.

A client's answer carries every payload, as the Workflow SDK's Worlds
answer: after the decision, in the same transaction, the session reads
`runPayloads`, `stepPayloads` and `hookPayloads` for the entities it
answers with whose records it read without them. A run or step the call
created, and a hook it created, hold the payloads of their event.

## Committing

A Store commits a decision's events and writes together, or none of them,
and only while every record the machine read is unchanged:

- a Store with transactions (SQLite, Postgres) reads and commits in one
  transaction, holding the database's write lock or the records' locks;
- a Store with conditional writes conditions each write on the records it
  read and on the commit's `conditions`, and when one fails answers
  `Conflict`, and the session decides the write again.

It appends the events first, then applies the writes in order. Each event
carries its event ID, `EventId::for_slot` of the next slot of its run's
log, from the event count the machine read. Appending an event raises its
run's event count to the event's slot: a decision may append to a run it
does not write, such as the `hook_disposed` a forced claim writes to the
hook's holder.

## Records

| Read | Key | Record |
| --- | --- | --- |
| `run` | `runId` | `run`: a `RunRecord`, the run with its `eventCount` (the highest slot of its log), `seqInBand` (its in-band count) and `dataPurged` (its data was deleted by a `purgeRun`), of a run the World serves |
| `runAnyTag` | `runId` | `run`, of a run stored under any tag, such as a token's owner |
| `lastSlot` | `runId` | `slot`: the highest slot of a run's log, for a run with no record |
| `step` | `runId`, `stepId` | `step`: a `Step` |
| `wait` | `runId`, `correlationId` | `wait`: a `Wait` |
| `hook` | `hookId` | `hook`: a live or retained `Hook` |
| `runHooks` | `runId` | `hooks`: the run's live and retained `Hook`s |
| `token` | `token` | `token`: a `TokenOwner`, the hook and run holding the token and its `retentionUntil` |
| `disposal` | `hookId` | `disposal`: a `HookDisposal`, the disposed hook's run and, for a forced claim, the hook that took its token |
| `resume` | `runId`, `resumeId` | `resume`: a `HookResume`, the hook, slot and `payloadDigest` of an accepted `hook_received` |
| `startHookRejection` | `runId` | `startHookRejection`: a `StartHookRejection`, the token and the run holding it |
| `eventAt` | `runId`, `slot` | `event` |
| `findEvent` | `runId`, `correlationId`, `eventType` | `event`: the first such event |
| `correlationAfter` | `runId`, `correlationId`, `after` | `slot`: the first slot after `after` holding an event of the correlation ID |
| `events` | `runId`, `after`, `before` | `events`: the events strictly between two slots, in order |
| `lockKey` | `key`, `tag` | `lockKey`: a `LockKeyState`, the key's open calls in order and its `lastToken` and `lastSeq` |
| `lockCall` | `runId`, `correlationId` | `lockCall`: a `LockCallRecord`, what the call asked for, its key's tag, and how it closed |
| `runLockCalls` | `runId` | `lockCalls`: the run's `LockCallRecord`s |
| `rateKey` | `key` | `rateKey`: a `RateKeyState`, the key's next free slot (`tatUs`) in the World's tag |
| `lockTick` | `id` | `lockTick`: a `LockTickRecord`, the `key` and `tag` of the lock key a tick the World named serves |

A tagged World serves untagged runs and its own (`run`); `runAnyTag` reads
past the tag. Lock keys are partitioned by tag: a call records its key's
tag, so a run's end reclaims it there. A World keeps rate limit keys under
its own tag (`''` untagged).

The events a World answers with carry their payloads: the machine returns
them, as an accepted resume's event, a run's `run_created`, the log a
`run_started` preloads and the events a writer skipped. Other records may
leave payloads out (a run's input, output and error, a step's input, output
and error, a hook's metadata): the rules don't read them. A World that leaves them out keeps the stored payloads
when a put's record has none, except after a purge.

## Writes

| Write | Fields | Does |
| --- | --- | --- |
| `putRun` | `record` | Writes a run's record, with its event count, in-band count and `dataPurged`. A new run takes the World's tag. |
| `putStep` | `step` | Writes a step. |
| `putWait` | `correlationId`, `wait` | Writes a wait. |
| `deleteRunWaits` | `runId` | Deletes a run's waits. |
| `putHook` | `hook` | Writes a hook. Its `resumeContext` is its run's, and need not be stored. |
| `deleteHook` | `hookId` | Deletes a hook. |
| `putToken` | `token`, `owner` | Gives a token to a hook. |
| `deleteToken` | `token` | Releases a token. |
| `putDisposal` | `hookId`, `disposal` | Records a hook's disposal, which is permanent. |
| `putResume` | `runId`, `resumeId`, `resume` | Records an accepted `hook_received`. |
| `putStartHookRejection` | `runId`, `rejection` | Records a refused start hook admission, which is permanent. |
| `putLockKey` | `key`, `tag`, `state` | Writes a lock key's state. A key's state is never deleted: its `lastToken` keeps fencing tokens increasing. |
| `putLockCall` | `call` | Writes a run's lock call. |
| `putRateKey` | `key`, `state` | Writes a rate limit key's next free slot. |
| `purgeRun` | `runId`, `purgedBefore` | Deletes a run's payloads: its steps' input, output and error, its events' payload fields, its hooks' metadata, its stream chunks (each stream ends empty) and its snapshot. `purgedBefore` reports that the run's data was deleted before, so its records no longer hold what it wrote (world-local saves no usage sizes from them). |
| `purgeStepWrite` | `runId`, `stepId`, `slot` | Deletes what a step that was running when its run's data was deleted wrote since: the step's output and error and the payload of the event at `slot`. |
| `deleteRun` | `runId` | Deletes a run and every record of it (see "Retention"). |
| `putLockTick` | `id`, `key`, `tag`, `deploymentId` | Records the lock tick `id` serves `key` for a deployment, if it isn't recorded yet. Only a session writes it (see "Lock ticks"). |

A purge or a `deleteRun` comes after the writes it follows. The call's
result already leaves out what `purgeStepWrite` deletes; `purgeRun` leaves
the result's event as it was written. A `purgeRun` follows the `putRun`
that drops the run's own payloads and sets its `dataPurged`.

## Calls

- `events.create`: one event, `run_created` included, fenced when in band:
  an in-band write commits only while the run's `seqInBand` is its
  `expectedSeqInBand`, and one that appends counts one more.
- `events.createBatch`: the events in order, each decided against the
  writes of those before it, with its own outcome in `results`. An in-band
  batch is fenced once, and refused whole with `in_band_superseded` when
  the fence fails; each event then takes the in-band count after the slots
  of the events before it, and `allocated` is their sum. A refused event's
  writes are discarded, except a recorded refusal's.
  A refused event refuses every later event with its correlation ID
  (409 `batch-earlier-item-failed`), so an entity's outcome never commits
  behind its refused creation. In band, a refused outcome (`step_completed`,
  `step_failed`, `step_retrying`, `wait_completed` or `rate_acquired`)
  refuses every later event of the batch (409
  `batch-earlier-position-failed`), since a later event may have been
  decided from it: a World on the machine meets `batchOutcomeBarrier`.
- `locks.tick`: a lock key's housekeeping with no call, for a World that
  declares `lockTicks`. Below.
- `runs.reclaim`: the next part of an ended run's release. Below.
- `runs.deleteData` and `runs.expire`: a run's data deletion and its
  retention. Under "Retention".

## Lock ticks

A lock write that asks for lock ticks (`lockTicks` on its `lock_created`
or `lock_acquired`) and leaves calls of its run's deployment waiting on a
key is answered with the tick that serves the key's queue for that
deployment (`lockTick`). The session names it, not the machine: its ID is
`lk:` and the hex of the first 20 bytes of the SHA-256 of the key's tag,
a zero byte, the deployment, a zero byte and the key; it is due at the
rules' `next_tick_at` of the key's state; and the commit records it with
`putLockTick`. A `too_early` refusal carries it too. The runtime arms the
tick and later calls `locks.tick` with its ID and deployment. The machine
decides it as the World's half of the Workflow SDK's lock ticks
(`@workflow/world`'s `lock-ticks.ts`), on the lock rules of every other
lock write:

1. It refuses with a 400 an ID that isn't a tick ID, and one the World
   has no `lockTick` record of. The runtime drops a tick refused so.
2. It reads the key's state. While calls are queued on it, it reads the
   runs (`runAnyTag`) of the calls holding or handed a slot, in one
   round, and closes as `reclaimed` each whose run has ended or is gone.
   With `maxRunEndRecords` it closes, in the key's order, the most of
   them whose writes (each closed call's `putLockCall`, and the key's
   `putLockKey`) fit the limit, each whole or not at all, and at least
   one, so each tick makes progress even when one alone writes more.
3. It does the key's housekeeping, as every lock write does first:
   closes holders whose lease ran out, sends grants nobody claimed in
   time back to the end of the queue, and hands free slots to the
   queue's heads.
4. It writes the key's state when it changed, and how each closed call
   ended on its `lockCall`.
5. It answers a `lockTick` result: the slots it handed on
   (`lockHandoffs`), whose runs the runtime wakes, and, while calls of the
   tick's deployment still wait on the key (queued, or handed a slot they
   haven't claimed), the next tick: the same ID, at the first lease to run
   out or grant that may move on, and within the near-head backstop (65
   seconds) of now. While calls of ended runs are left unclosed, the next
   tick is at now, so the World runs it straight away and the key drains
   over as many ticks as the limit takes.

## Limits

`limits` may hold a World's own limits. Each is optional; without it the
machine decides as the Workflow SDK's Local World does.

- `maxLockWaiters`: the most calls that may wait on a lock key, 100,000
  (the SDK's `MAX_LOCK_WAITERS`) without it. A new call that would wait
  beyond it commits `lock_failed` with reason `waitlist_full` in place of
  its `lock_created`, as the SDK's `decideLockAcquire` decides with
  `maxWaiters`.
- `maxLockConcurrency`: the most concurrency a lock call may ask for;
  the SDK sets none. A `lock_created` asking for more commits, in band and
  in place of the call, `lock_failed` with reason `concurrency_too_high`
  and `maxConcurrency`, without touching the key or recording the call.
  It is checked where the SDK's World contract puts it: after the call's
  validation (a 400) and the fence and run checks, before the key is asked
  for a slot.
- `maxRunEndRecords`: the most record writes an ended run's release adds
  to one decision (below), and a lock tick's closing of ended runs' calls
  (under "Lock ticks"), such as to keep a decision within a store's
  transaction limit.
- `dataRetentionMs` and `metadataRetentionMs`: how long after a run ends
  its data, and the run with every record of it, are kept. Under
  "Retention".

## Releasing an ended run

A run that ends (`run_completed`, `run_failed`, `run_cancelled`) lets go
of what it holds: its waits are deleted (`deleteRunWaits`), its lock
calls are closed as `reclaimed`, handing the slots this frees to waiting
calls, and its hooks are deleted and their tokens released, except a hook
whose token is still retained, which stays until its retention ends.
Without `maxRunEndRecords` all of it is in the end's own decision.

With `maxRunEndRecords`, the release after the waits adds at most that
many record writes (`putLockKey`, `putLockCall`, `deleteHook`,
`deleteToken`) to the decision. It releases lock calls first, in
correlation ID order, then hooks, each whole or not at all, and stops at
the first that doesn't fit. A decision that leaves anything names the run
in `reclaimPending`. The session then decides `runs.reclaim` with the
run, in a transaction of its own, after committing, and again while that
decision names the run; each releases the next part, and at least one lock
call or hook, so it ends even when one alone writes more than the limit.
`runs.reclaim` answers `done`; the slots it hands on are in the
decision's `lockHandoffs`, which the session adds to the answer of the
call that ended the run. It refuses with a 409
(`run-not-ended`) a run that hasn't ended, and does nothing for a run the
World doesn't hold. The waits and the run's purge (`purgeRun`) stay in the
end's decision, one write each.

`runs.reclaim` decides from its reads like any call: a lock call already
closed and a hook already deleted are not released again (it skips closed
lock calls even without `maxRunEndRecords`), so it is
idempotent, and two at once are safe, since the World commits each only
while the records it read are unchanged, and the one that loses decides
again. A World may decide it for any ended run at any time, in a call
session, such as from a sweep after a crash.

Between the end and its last reclaim, the run's remaining records stay,
and what is guaranteed is:

- No call waits forever on a slot of an ended run. A held slot is handed
  on when its lease runs out (at most a day), and a slot handed to a call
  of an ended run moves on when its grant's grace runs out, the call
  queueing again behind the others. A World that
  runs lock ticks does better: while calls wait on a key, each tick closes
  the calls of ended runs holding or handed a slot, and hands their slots
  on. Both read only the key's state and the runs of the slots in use.
- A hook token held by an ended run is taken by the next hook that asks
  for it, as for any token whose run ended and whose retention is over.
- A call of an ended run still queued on a key takes no slot from anyone
  ahead of it: it is closed when its run's release reaches it, or when a
  tick finds it handed a slot.

## Retention

A run's data is its payloads: its input, output and error, its steps',
events' and hooks' payloads, its streams' chunks and its snapshot. Its
metadata is the rest: the run, step, event and hook records with their
IDs, names, statuses, times and attributes. A run's `expiredAt` is when its
data is gone: once it has passed, readers see no payloads of the run, and
`ranPurge` holds, so a step still running then has what it writes deleted
(`purgeStepWrite`). Its record's `dataPurged` says that the deletion itself
(`purgeRun`) has been done.

### `runs.deleteData`

`runs.deleteData {runId}` deletes one finished run's data, as
world-local's `deleteRunData` does for each run of `runs.deleteDataMany`.
The World calls it once per run ID, each in a decision of its own, and
builds the call's `summary` from the outcomes, in the order asked; it
checks the request (1 to 100 distinct IDs) and answers a run whose
decision failed to commit `failed` with `internal_error`, retryable. One
call per run keeps each decision to one run's records, as each
`deleteRunData` is its own transaction in world-local and Postgres, so a
run that fails leaves the others deleted.

It answers `runDataDeleted`, a `DeleteRunDataResult` in the SDK's shape:

| Outcome | When | Writes |
| --- | --- | --- |
| `not_found` | the ID is no run's: not a safe ID, or no run the World serves has it | none |
| `skipped`, `reason: run_not_terminal`, `status` | the run hasn't ended | none |
| `deleted` | the run ended and its `expiredAt` is unset or ahead | `putRun` without the run's payloads, `expiredAt` now and `dataPurged`, then `purgeRun` |
| `already_deleted` | the run's `expiredAt` has passed (zero retention, an earlier deletion or the World's retention) | `purgeRun` with `purgedBefore`, after a `putRun` setting `dataPurged` if it wasn't set; the first `expiredAt` stays |

An already deleted run is purged again, so anything an earlier pass left
behind goes too. The rules never answer `not_created`: like world-local,
they record no run cancelled before it was created.

### Limits

- `dataRetentionMs`: the write that ends a run (`run_completed`,
  `run_failed`, `run_cancelled`) sets its `expiredAt` to its end
  (`completedAt`) plus this, unless it has one; a run ending with zero
  retention is purged in that write instead, its `expiredAt` the World's
  clock then. Its data
  is deleted by `runs.expire` once `expiredAt` has passed.
- `metadataRetentionMs`: a run is deleted, with every record of it, by
  `runs.expire` once this has passed since its end, the token retention
  of its last retained hook has ended, and the run ID's window has closed
  (see "Deleted runs"), whichever is latest.

Without them, a run's data and records are kept, except as zero retention
and `runs.deleteData` delete its data.

### `runs.expire`

`runs.expire {runId}` does what retention has made due for one run at
`now`, and answers `runExpired`. A World calls it for each run its own
indexes find due, such as from a sweep: a run whose `expiredAt` has passed
and isn't `dataPurged`, a run that ended `metadataRetentionMs` ago, or a
run with a hook whose token retention has ended. Its first read is the run
and its hooks; it reads the run's lock calls only when the run's deletion
is due. A run the World doesn't serve, or that hasn't ended, has nothing
due. Otherwise, in one decision:

1. **The run's deletion**, once its metadata retention has passed, no
   hook of it still retains its token, and its ID's window has closed.
   First its release ends, as
   `runs.reclaim` continues it: its open lock calls are closed as
   `reclaimed`, handing the slots this frees on (`lockHandoffs`), and its
   hooks are deleted and their tokens released, within
   `maxRunEndRecords`. When the release doesn't fit, the decision names
   the run in `reclaimPending`, the World continues it with
   `runs.reclaim`, and the deletion waits for the next `runs.expire`
   (`nextAt` is now). Otherwise the decision ends with `deleteRun`, and
   does nothing else.
2. **Hook expiry**: each hook of the run whose token retention has ended
   is deleted, and its token released if the hook still holds it, within
   `maxRunEndRecords` as above.
3. **The run's data**, once its `expiredAt` has passed and it isn't
   `dataPurged`: a `putRun` without the run's own payloads, keeping its
   `expiredAt` and setting `dataPurged`, then `purgeRun`. This is
   go-workflow's Postgres `purgeRunData`: it deletes the payloads of the
   run's events, steps and hooks and its streams' chunks.

The result reports `purged`, `hooksDeleted`, `deleted`, and `nextAt`: when
the run next has something due once the decision commits (its
`expiredAt`, a retained hook's retention end, its deletion, which is held
until its ID's window has closed), or none. A
World that schedules each run's expiry, such as with a queue, schedules
the next at `nextAt`.

The decision that ends a run reports the first such time as `expireAt`,
computed as `nextAt` is once the run's release has ended: the earliest of
its `expiredAt`, unless the decision purged its data, its deletion, and
the end of the token retention of each hook that still retains its token.
It is absent when nothing of the run will ever be due. A `runs.expire` of
the run right after that decision commits, with its release done, reports
the same time as `nextAt`.

A `deleteRun` deletes, under the run's ID:

- the run's record and its log counts (event count, in-band count);
- its events;
- its steps;
- its waits;
- its hooks, and the tokens their owner names it as run of;
- the disposals of its hooks (`disposal` records whose `runId` is it);
- its resumes;
- its start hook rejection;
- its lock calls, which the decision made sure are all closed, so no lock
  key's state holds an entry of the run;
- the World's own records of it: its stream chunks, its snapshot, its
  queued messages, its saved usage sizes.

Lock keys, rate limit keys and lock ticks belong to no run and stay; a lock
key's `lastToken` keeps its fencing tokens increasing.

`runs.expire` decides from its reads like any call, so it is safe to call
for any run at any time, again and at once: what it did is not done again
(a `dataPurged` run is not purged again, a deleted hook or run is not
there), and of two decisions at once the World commits the first and
decides the second again, which then finds nothing due. A hook never
outlives its run's metadata, since a retained token holds the run's
deletion until its retention ends, so a World expires hooks through
`runs.expire` and needs no call per hook.

Between a hook's retention end and its expiry, its token is still
releasable as before: the next hook that asks for the token takes it, and
deletes the retained hook.

### Deleted runs

A run is created only with an ID whose ULID time is within its window of
now: at most 24 hours in the past and 5 minutes in the future
(`validateUlidTimestamp`). Every write that creates a run checks it:

- `run_created`, refused with the SDK's message, and with
  `START_HOOK_ADMISSION_REJECTED` when it carries a start hook;
- a resilient `run_started` with the run's creation data, refused with
  `run_expired` for an ID whose window has passed, which the orchestrator
  acknowledges, and with the SDK's message otherwise;
- a start hook's admission, from either, refused with
  `START_HOOK_ADMISSION_REJECTED`.

Child runs and start hooks are created through these writes, and nothing
else writes a run. An ID that holds no ULID time is refused at any time.

`runs.expire` deletes a run only from the first millisecond its ID is
refused as too old (its ULID time plus 24 hours, and a millisecond), so
no write can create a deleted run again. A late write to a deleted run is
answered as one to a run that never existed: `run_started`, `run_completed`,
`run_failed`, `run_cancelled`, `attr_set` and `hook_created` with
`run_not_found`, a write to a step, hook or wait the run had with that
entity's not-found refusal, and an in-band write with `in_band_superseded`
unless it expects the count right after a run's creation (but see "Open
questions"). A Store that keeps a record of the runs it deleted answers a
`run` read of one with `swept`, and the session refuses a write to it as
world-postgres refuses it: `run_expired` for a `run_started`, a
`hook_received` and a `step_started` that does not create its step, which
the runtime drops rather than retries, and a conflict otherwise. A `swept`
run read for any other call reads as `none`.

## Over the C ABI and wasm

A call session is a session like a delivery's: `wdk_call_new` creates it,
`wdk_call_start` takes a `CallStart`, `wdk_call_send` takes a
`StoreAnswer`, and each returns its status and the next `CallNext` in one
output, as a delivery's calls do; `wdk_call_free` frees it. Messages are
CBOR, as the worker protocol's are. Go drives it with
`(*core.Instance).StartCall` and `(*core.CallSession).Send`, and
JavaScript with `Instance.startCall` and `CallSession.send`. A delivery's
writes go through its own session (`wdk_delivery_*`).

## Worlds

The Rust SDK's Local World (`crates/sdk/src/worlds/local`) is a Store
for `events.create`, `events.createBatch` and each run of
`runs.deleteDataMany` (`runs.deleteData`): each transaction is one SQLite
`IMMEDIATE` transaction that answers the session's reads from the
database and commits what it asks to, so it checks no conditions. Like world-local, it runs no lock ticks
and sets none of the optional limits, so each run's end releases
everything in its own transaction, and it has no time-based retention. It
stores no `dataPurged`: it stamps a run's `expiredAt` only in the write
that purges its data, so it answers `dataPurged` for a run with one.

The Rust SDK's Postgres World (`crates/sdk/src/worlds/postgres`) stores
runs in `@workflow/world-postgres`'s tables and is a Store for the same
calls and for `runs.expire`, each transaction one
`READ COMMITTED` transaction. Each round of reads is one round trip: a statement that takes
the transaction-scoped advisory locks of the records it reads, keyed as
go-workflow's Postgres World keys them (a run's covers its log, steps,
waits, resumes, start hook admission and lock calls; a hook, a token, a
lock key and a rate limit key each have their own), then one that reads
them all as `jsonb`, its records without their payloads. The commit is
one more round trip, which takes the locks of what it writes. Since a
transaction holds the locks of what it read, it checks no conditions. A
deadlock, serialization failure or unique violation answers a conflict. Disposals and resumes are its `hook_disposed` and
`hook_received` events; a start hook rejection is a
`workflow_start_hook_admissions` row. Like world-postgres, it runs no lock ticks. `maxLockWaiters`,
`maxLockConcurrency` and `maxRunEndRecords` are set from its `Config`,
unset by default as in world-postgres, and `metadataRetentionMs` from its
retention. It sets no `dataRetentionMs`: its retention sweep deletes
the data of runs that ended `dataRetention` ago with `runs.deleteData`,
then calls `runs.expire` for runs due by `metadataRetentionMs` or a hook's
token retention. It takes only the runs of its own app, as world-postgres's
`inScope` decides. Each half goes on in batches until one isn't full or a
minute has passed since the sweep began, and gets at least one. It stamps a
run's `expiredAt` only when it deletes the run's data, as world-postgres's
sweep does. `deleteRun` leaves the run's ID in
`workflow_swept_runs`, and a `run` read of it answers `swept`. It answers `runs.getEncryptionKey` with
world-postgres's run keys: HKDF-SHA256 of the root key of the newest
configured entry whose time is at or before the time of the run ID's ULID,
with a zero salt and the info `workflow-postgres|<runId>`. Vercel's World
has no rules of its own: its server decides.

## Conformance

The World vectors (`vectors/world/`, `vectors/world-local/`) play through
call sessions on an in-memory Store that checks conditions
(`crates/core/tests/world_rules_vectors.rs`), so the rules pass every World
vector before a World stores anything. The Store vectors
(`vectors/store/`) play what the session adds around the rules on the same
Store: lock tick IDs, a client's `run_already_started`, and an ended run's
release over several `runs.reclaim`s. The store answers `runs.get`,
`events.list` and `events.get` itself. As with the Local World, the
`vectors/world/` vectors, whose reference is world-sim, play up to the calls
where world-local answers otherwise. No vector holds a lock tick or a
limit, since world-local has neither; `crates/core/tests/world_rules_locks.rs`
plays them with the same store, and `crates/core/tests/world_rules_retention.rs`
plays `runs.deleteData` and `runs.expire`, which no vector holds either.

## Open questions

- As world-local does for any run it has no record of, the rules accept
  a `step_created` or `wait_created` written out of band to a deleted run,
  writing its step or wait and its event under the run's ID, which no
  `runs.expire` then deletes. go-workflow's Postgres World records each
  deleted run's ID and refuses calls to it itself; the rules could read
  such a record, or refuse a child entity of a run that doesn't exist.
