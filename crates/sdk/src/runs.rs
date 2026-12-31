//! Run cancellation, and what a run's end owes besides its terminal event:
//! the completion hook of the parent that started it, and the runs its
//! released lock slots were handed to.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde::Serialize;
use workflow_sdk_rs_core::aside::NOTIFY_RETRY_DELAYS;
use workflow_sdk_rs_core::protocol::client::{
    DeleteDataOutcome, DeleteDataSummary, DeleteRunDataResult, DeleteRunsDataResult,
    PaginationOptions, ResolveData, RunsDeleteDataManyInput, SortOrder,
};
use workflow_sdk_rs_core::protocol::entities;
use workflow_sdk_rs_core::protocol::event::{
    CreateEventRequest, EventKind, JsonValue, RunCancelledData,
};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, EventsListInput, LockHandoff, RunsGetInput, WorldError,
    WorldErrorCode,
};
use workflow_sdk_rs_core::protocol::{SPEC_VERSION, SPEC_VERSION_LOCKS};

use crate::Error;
use crate::children::COMPLETION_TOKEN_PREFIX;
use crate::client::world_failure;
use crate::client::{Client, queue_prefix, queue_prefix_for};
use crate::worlds::{
    BULK_CANCEL_MAX_RUN_IDS, BulkCancelWorkflowRunResult, BulkCancelWorkflowRunsResult,
    CancelOutcome, CancelSummary, RunsCancelManyInput, World,
};
use crate::worlds::{SPEC_VERSION_MAX_SUPPORTED, SPEC_VERSION_MIN_SUPPORTED};

/// The execution context key naming the run a child's end notifies.
const COMPLETION_PARENT_RUN_ID: &str = "completionParentRunId";

/// The sentinel of a cancellation that fenced a `start({ hook })`
/// candidate that never created its run.
const CANDIDATE_CANCELLED: &str = "START_HOOK_CANDIDATE_CANCELLED";

/// Cancels a run as the Workflow SDK's `cancelRun` does: writes its
/// `run_cancelled` out of band, with `reason` when there is one, then wakes
/// the run's orchestrator, wakes the runs the World handed the run's lock
/// slots to, and resumes the completion hook of the run that started it.
///
/// A run that can't be found is cancelled all the same on a World with
/// start hooks, which fences a candidate that never created its run; on
/// another World, and when the World finds no candidate either, it fails
/// as not found.
pub(crate) async fn cancel_run(
    world: &Arc<dyn World>,
    run_id: &RunId,
    reason: Option<String>,
) -> Result<(), WorldError> {
    let get = RunsGetInput {
        run_id: run_id.clone(),
        resolve_data: ResolveData::None,
    };
    let run = match world.runs().get(get).await {
        Ok(run) => Some(run),
        Err(error)
            if error.code == WorldErrorCode::NotFound
                && world
                    .capabilities()
                    .atomic_start_hook
                    .is_some_and(|hook| hook.active) =>
        {
            None
        }
        Err(error) => return Err(error),
    };
    let spec_version = run.as_ref().map_or(SPEC_VERSION, |run| run.spec_version);
    supported(spec_version)?;
    let event = CreateEventRequest {
        kind: EventKind::RunCancelled(
            reason
                .filter(|reason| !reason.is_empty())
                .map(|cancel_reason| RunCancelledData { cancel_reason }),
        ),
        correlation_id: String::new(),
        occurred_at: None,
        consumed_through: None,
        spec_version,
    };
    let create = EventsCreateInput {
        run_id: run_id.clone(),
        event,
        options: EventsCreateOptions::default(),
    };
    let written = match world.events().create(create).await {
        Ok(written) => written,
        Err(error) if error.sentinel == CANDIDATE_CANCELLED => return Ok(()),
        Err(error) => return Err(error),
    };
    let Some(run) = run else {
        return Ok(());
    };
    wake_run(world, &run).await;
    wake_lock_handoffs(world, Some(run_id), &written.lock_handoffs).await;
    notify_parent(world, &run, "cancelled").await;
    Ok(())
}

/// Resumes the completion hook of the run that started `run`, after the
/// write of its end, with `{ runId, status }`, as the Workflow SDK's
/// `notifyParentOfRunCompletion` does. A run no workflow started notifies
/// nothing. It never fails: see [`resume_parent`].
pub(crate) async fn notify_parent(world: &Arc<dyn World>, run: &entities::Run, status: &str) {
    let Some(parent) = run
        .execution_context
        .get(COMPLETION_PARENT_RUN_ID)
        .and_then(|parent| match parent {
            JsonValue::String(parent) if !parent.is_empty() => Some(parent.clone()),
            _ => None,
        })
    else {
        return;
    };
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Completion<'a> {
        run_id: &'a str,
        status: &'a str,
    }
    let payload = crate::devalue::to_string(&Completion {
        run_id: &run.run_id.0,
        status,
    })
    .expect("a completion encodes");
    let token = format!("{COMPLETION_TOKEN_PREFIX}{parent}");
    resume_parent(world, &RunId(parent), &token, payload).await;
}

/// Resumes a parent's child-run completion hook with `payload`, devalue
/// text, after a client's cancel, as a delivery's core does after the run
/// ends: a hook or run that is gone ends it, a conflict or retryable
/// failure is tried again after the core's delays, and any other failure is
/// logged: it never fails, since the parent reads its children again at its
/// next safety check.
async fn resume_parent(
    world: &Arc<dyn World>,
    parent_run_id: &RunId,
    token: &str,
    payload: String,
) {
    let client = Client::from_arc(world.clone());
    let mut delays = NOTIFY_RETRY_DELAYS.iter();
    loop {
        let error = match client.resume_hook_text(token, payload.clone()).await {
            Ok(()) => return,
            Err(error) => error,
        };
        let gone =
            matches!(error.code, WorldErrorCode::NotFound) || error.sentinel == "run_expired";
        if gone {
            return;
        }
        let delay = delays.next().filter(|_| retryable(&error));
        let Some(delay) = delay else {
            tracing::error!(
                parent_run_id = %parent_run_id,
                error = %error.message,
                "Failed to resume the parent workflow's child-run completion hook"
            );
            return;
        };
        tokio::time::sleep(Duration::from_millis(*delay as u64)).await;
    }
}

/// Queues a run's orchestrator after a write it did not make, as the Workflow SDK's
/// `wakeRunAfterOutOfBandWrite` does, so a live or later delivery reads it.
/// The wake has no idempotency key, and a failure to queue it is logged:
/// the run's next delivery reads the write either way.
pub(crate) async fn wake_run(world: &Arc<dyn World>, run: &entities::Run) {
    let mut opts = QueueOptions {
        spec_version: Some(run.spec_version),
        ..QueueOptions::default()
    };
    if world.capabilities().deployment_affinity {
        opts.deployment_id = run.deployment_id.clone();
    }
    let wake = QueueInput {
        queue_name: workflow_queue_name(&run_queue_prefix(run, None), &run.workflow_name),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: run.run_id.clone(),
            run_spec_version: run.spec_version,
            ..WorkflowInvokePayload::default()
        })),
        opts,
    };
    if let Err(error) = world.queue(wake).await {
        tracing::warn!(
            run_id = %run.run_id,
            error = %error.message,
            "Failed to wake the run after an out-of-band write"
        );
    }
}

/// Queues the orchestrators of the runs a lock write handed slots to, as
/// the Workflow SDK's `publishLockHandoffWakes` does: one wake per run,
/// leaving out `writer`, which claims its own slots, and a run whose
/// workflow the World did not name, which claims its slot at its backstop.
/// A wake that can't be queued is logged: the waiter's backstop finds the
/// slot, which the World keeps for it.
pub(crate) async fn wake_lock_handoffs(
    world: &Arc<dyn World>,
    writer: Option<&RunId>,
    handoffs: &[LockHandoff],
) {
    let mut woken: Vec<&RunId> = Vec::new();
    for handoff in handoffs {
        if writer == Some(&handoff.run_id) || woken.contains(&&handoff.run_id) {
            continue;
        }
        woken.push(&handoff.run_id);
        let Some(workflow_name) = &handoff.workflow_name else {
            tracing::warn!(
                run_id = %handoff.run_id,
                "Handed a lock slot to a run whose workflow name is unknown; it claims it at its backstop"
            );
            continue;
        };
        let wake = QueueInput {
            queue_name: workflow_queue_name(&queue_prefix(), workflow_name),
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: handoff.run_id.clone(),
                run_spec_version: SPEC_VERSION_LOCKS,
                ..WorkflowInvokePayload::default()
            })),
            opts: QueueOptions {
                deployment_id: handoff.deployment_id.clone().unwrap_or_default(),
                spec_version: Some(SPEC_VERSION_LOCKS),
                ..QueueOptions::default()
            },
        };
        if let Err(error) = world.queue(wake).await {
            tracing::warn!(
                run_id = %handoff.run_id,
                error = %error.message,
                "Handed a lock slot to a run but could not wake it; it claims the slot at its backstop"
            );
        }
    }
}

/// Reports whether a World call that failed with `error` may succeed when
/// tried again.
pub(crate) fn retryable(error: &WorldError) -> bool {
    matches!(
        error.code,
        WorldErrorCode::Conflict
            | WorldErrorCode::Internal
            | WorldErrorCode::DeadlineExceeded
            | WorldErrorCode::ResourceExhausted
            | WorldErrorCode::Cancelled
    )
}

/// The execution context key naming the queue namespace a run's messages
/// travel on.
pub(crate) const QUEUE_NAMESPACE: &str = "queueNamespace";

/// The prefix of the queues a run's messages are sent to: under
/// `namespace` when it names one, else the namespace the run's execution
/// context records, else the one `WORKFLOW_QUEUE_NAMESPACE` names.
pub(crate) fn run_queue_prefix(run: &entities::Run, namespace: Option<&str>) -> String {
    let recorded = match run.execution_context.get(QUEUE_NAMESPACE) {
        Some(JsonValue::String(namespace)) => Some(namespace.as_str()),
        _ => None,
    };
    queue_prefix_for(namespace.filter(|n| !n.is_empty()).or(recorded))
}

/// The most runs whose woken waits [`pending_wake_ups`] keeps, the oldest
/// forgotten first.
const MAX_TRACKED_WAKE_UP_RUNS: usize = 1000;

/// The waits of each run that a [`wake_up_run`] in this process asked its
/// orchestrator to complete, the runs in the order they were last woken.
static WAKE_UPS: std::sync::Mutex<Vec<(RunId, Vec<String>)>> = std::sync::Mutex::new(Vec::new());

/// The waits of `run_id` that a [`wake_up_run`] in this process asked its
/// orchestrator to complete, as the Workflow SDK's `pendingWakeUpWaits`
/// lists them. On a run of spec version 9 or later the wake returns before
/// the orchestrator writes their `wait_completed`, so a caller looking for
/// the run's next pending sleep skips these.
#[cfg_attr(not(feature = "testing"), allow(dead_code))]
pub(crate) fn pending_wake_ups(run_id: &RunId) -> Vec<String> {
    let wake_ups = WAKE_UPS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    wake_ups
        .iter()
        .find(|(run, _)| run == run_id)
        .map(|(_, waits)| waits.clone())
        .unwrap_or_default()
}

/// Lists `waits` as being woken, before their wake is queued, and returns
/// the rollback for a queue call that failed, which forgets the waits this
/// call added.
fn remember_wake_up(run_id: &RunId, waits: &[String]) -> impl FnOnce() + use<> {
    let mut wake_ups = WAKE_UPS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut known = match wake_ups.iter().position(|(run, _)| run == run_id) {
        Some(at) => wake_ups.remove(at).1,
        None => Vec::new(),
    };
    let added: Vec<String> = waits
        .iter()
        .filter(|wait| !known.contains(wait))
        .cloned()
        .collect();
    known.extend(added.iter().cloned());
    wake_ups.push((run_id.clone(), known));
    if wake_ups.len() > MAX_TRACKED_WAKE_UP_RUNS {
        wake_ups.remove(0);
    }
    let run_id = run_id.clone();
    move || {
        let mut wake_ups = WAKE_UPS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(at) = wake_ups.iter().position(|(run, _)| *run == run_id) {
            wake_ups[at].1.retain(|wait| !added.contains(wait));
            if wake_ups[at].1.is_empty() {
                wake_ups.remove(at);
            }
        }
    }
}

/// Refuses a call on a run of a spec version the SDK doesn't run.
pub(crate) fn supported(spec_version: u32) -> Result<(), WorldError> {
    if (SPEC_VERSION_MIN_SUPPORTED..=SPEC_VERSION_MAX_SUPPORTED).contains(&spec_version) {
        return Ok(());
    }
    Err(workflow_sdk_rs_core::rules::errors::run_not_supported(
        spec_version,
    ))
}

/// Wakes a run's pending sleeps early, as the Workflow SDK's `wakeUpRun`
/// does, and returns how many it asked to complete: those of
/// `correlation_ids`, or every one when it is empty.
///
/// The run's orchestrator completes them: it is queued with their
/// correlation IDs, when there are any.
pub(crate) async fn wake_up_run(
    world: &Arc<dyn World>,
    run_id: &RunId,
    correlation_ids: &[String],
    namespace: Option<&str>,
) -> Result<usize, WorldError> {
    let run = world
        .runs()
        .get(RunsGetInput {
            run_id: run_id.clone(),
            resolve_data: ResolveData::None,
        })
        .await?;
    supported(run.spec_version)?;
    let mut created = Vec::new();
    let mut completed = HashSet::new();
    let mut cursor = None;
    loop {
        let input = EventsListInput {
            run_id: run_id.clone(),
            pagination: PaginationOptions {
                cursor: cursor.take(),
                sort_order: Some(SortOrder::Asc),
                ..PaginationOptions::default()
            },
            resolve_data: ResolveData::None,
        };
        let page = world.events().list(input).await?;
        for event in page.data {
            match event.kind {
                EventKind::WaitCreated(_) => created.push(event.correlation_id),
                EventKind::WaitCompleted(_) => {
                    completed.insert(event.correlation_id);
                }
                _ => {}
            }
        }
        match page.cursor {
            Some(next) if page.has_more => cursor = Some(next),
            _ => break,
        }
    }
    let named: HashSet<&String> = correlation_ids.iter().collect();
    let waits: Vec<String> = created
        .into_iter()
        .filter(|wait| !completed.contains(wait))
        .filter(|wait| named.is_empty() || named.contains(wait))
        .collect();
    let mut opts = QueueOptions {
        spec_version: Some(run.spec_version),
        ..QueueOptions::default()
    };
    if world.capabilities().deployment_affinity {
        opts.deployment_id = run.deployment_id.clone();
    }
    let wake = |complete_waits: Vec<String>| QueueInput {
        queue_name: workflow_queue_name(&run_queue_prefix(&run, namespace), &run.workflow_name),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: run_id.clone(),
            run_spec_version: run.spec_version,
            complete_waits,
            ..WorkflowInvokePayload::default()
        })),
        opts: opts.clone(),
    };
    let count = waits.len();
    if count > 0 {
        let forget = remember_wake_up(run_id, &waits);
        if let Err(error) = world.queue(wake(waits)).await {
            forget();
            return Err(error);
        }
    }
    Ok(count)
}

/// The most single-run cancellations [`cancel_runs`] makes at once on a
/// World without `runs.cancelMany`.
const CANCEL_RUNS_FALLBACK_CONCURRENCY: usize = 20;

/// Cancels several runs and returns each one's outcome, in their order, as
/// the Workflow SDK's `cancelRuns` does. A World whose features list
/// `cancel_many` cancels them in one call, after which the parent of each
/// run it cancelled is notified; on another World each run is cancelled with
/// [`cancel_run`], at most 20 at a time, and a cancellation that fails is
/// reported as `failed` with the code `internal_error`, retryable.
///
/// It fails, without retrying, when `run_ids` is empty, holds the same ID
/// twice or more than [`BULK_CANCEL_MAX_RUN_IDS`] IDs.
pub(crate) async fn cancel_runs(
    world: &Arc<dyn World>,
    run_ids: Vec<RunId>,
    reason: Option<String>,
) -> Result<BulkCancelWorkflowRunsResult, Error> {
    check_run_ids("cancel_runs", &run_ids, BULK_CANCEL_MAX_RUN_IDS)?;
    if world.features().cancel_many {
        let input = RunsCancelManyInput {
            run_ids,
            cancel_reason: reason,
        };
        let result = world
            .runs()
            .cancel_many(input)
            .await
            .map_err(world_failure)?;
        // The batch write can't resume the completion hooks of the parents
        // waiting on its runs, so each cancelled run's parent is notified
        // here.
        let cancelled = result
            .results
            .iter()
            .filter(|result| result.outcome == CancelOutcome::Cancelled);
        futures_util::stream::iter(cancelled)
            .for_each_concurrent(CANCEL_RUNS_FALLBACK_CONCURRENCY, |result| async move {
                let get = RunsGetInput {
                    run_id: result.run_id.clone(),
                    resolve_data: ResolveData::None,
                };
                match world.runs().get(get).await {
                    Ok(run) => notify_parent(world, &run, "cancelled").await,
                    Err(error) => tracing::warn!(
                        run_id = %result.run_id,
                        error = %error.message,
                        "failed to read a cancelled run to notify its parent"
                    ),
                }
            })
            .await;
        return Ok(result);
    }
    let results: Vec<BulkCancelWorkflowRunResult> = futures_util::stream::iter(run_ids)
        .map(|run_id| {
            let reason = reason.clone();
            async move {
                match cancel_run(world, &run_id, reason).await {
                    Ok(()) => BulkCancelWorkflowRunResult::new(run_id, CancelOutcome::Cancelled),
                    Err(_) => BulkCancelWorkflowRunResult {
                        code: Some("internal_error".to_owned()),
                        retryable: Some(true),
                        ..BulkCancelWorkflowRunResult::new(run_id, CancelOutcome::Failed)
                    },
                }
            }
        })
        .buffered(CANCEL_RUNS_FALLBACK_CONCURRENCY)
        .collect()
        .await;
    Ok(BulkCancelWorkflowRunsResult {
        summary: CancelSummary::of(&results),
        results,
    })
}

/// The most runs one [`delete_runs`] deletes the data of.
pub(crate) const DELETE_RUNS_MAX_RUN_IDS: usize = 100;

/// How long a step waits before it sends its retryable failures again.
const DELETE_RUNS_IN_CALL_RETRY_DELAY: Duration = Duration::from_secs(1);

/// How long a step waits before it retries a deletion that still failed,
/// or that the World throttled without saying for how long.
const DELETE_RUNS_STEP_RETRY_DELAY: Duration = Duration::from_secs(10);

/// Deletes the stored data of finished runs with the World's
/// `runs.deleteDataMany`, and returns each one's outcome, in their order,
/// as the Workflow SDK's `deleteRuns` does.
///
/// In a step, the runs that failed retryably are sent again once, after a
/// second; when some still fail, or the World throttles the call, the step
/// is retried after 10 s, or the time the World asks for. Elsewhere
/// retryable failures are returned for the caller to retry.
///
/// It fails, without retrying, when `run_ids` is empty, holds the same ID
/// twice or more than 100 IDs, when the World can't delete run data, and
/// when the World doesn't answer exactly once for each run.
pub(crate) async fn delete_runs(
    world: &Arc<dyn World>,
    run_ids: Vec<RunId>,
) -> Result<DeleteRunsDataResult, Error> {
    check_run_ids("delete_runs", &run_ids, DELETE_RUNS_MAX_RUN_IDS)?;
    let in_step = crate::step::get_step_metadata().is_some();
    let mut results = request_deletion(world, &run_ids, in_step).await?;
    if in_step {
        let retry: Vec<RunId> = retryable_deletions(&results);
        if !retry.is_empty() {
            tokio::time::sleep(DELETE_RUNS_IN_CALL_RETRY_DELAY).await;
            let retried = request_deletion(world, &retry, in_step).await?;
            for retried in retried {
                if let Some(result) = results
                    .iter_mut()
                    .find(|result| result.run_id == retried.run_id)
                {
                    *result = retried;
                }
            }
        }
        let failed = retryable_deletions(&results);
        if !failed.is_empty() {
            let mut codes: Vec<&str> = results
                .iter()
                .filter(|result| failed.contains(&result.run_id))
                .filter_map(|result| result.code.as_deref())
                .collect();
            codes.dedup();
            return Err(crate::RetryableError::new(
                Error::new(format!(
                    "Deleting the data of {} failed ({}) and will be retried.",
                    describe_run_ids(&failed),
                    codes.join(", ")
                )),
                DELETE_RUNS_STEP_RETRY_DELAY,
            )
            .into());
        }
    }
    Ok(DeleteRunsDataResult {
        summary: DeleteDataSummary::of(&results),
        results,
    })
}

/// One `runs.deleteDataMany` call, its results in the order of `run_ids`.
async fn request_deletion(
    world: &Arc<dyn World>,
    run_ids: &[RunId],
    in_step: bool,
) -> Result<Vec<DeleteRunDataResult>, Error> {
    let input = RunsDeleteDataManyInput {
        run_ids: run_ids.to_vec(),
    };
    let response = match world.runs().delete_data_many(input).await {
        Ok(response) => response,
        Err(error) if in_step && error.code == WorldErrorCode::ResourceExhausted => {
            let delay = error
                .retry_after
                .map_or(DELETE_RUNS_STEP_RETRY_DELAY, |millis| {
                    Duration::from_millis(millis.0)
                });
            return Err(crate::RetryableError::new(
                Error::new(format!(
                    "The World rate-limited deleting the data of {}.",
                    describe_run_ids(run_ids)
                )),
                delay,
            )
            .into());
        }
        Err(error) if error.code == WorldErrorCode::Unimplemented => {
            return Err(
                Error::new("The configured World does not support deleting run data.").into_fatal(),
            );
        }
        Err(error) => return Err(world_failure(error)),
    };
    let mut ordered = Vec::with_capacity(run_ids.len());
    for run_id in run_ids {
        let mut answers = response
            .results
            .iter()
            .filter(|result| &result.run_id == run_id);
        match (answers.next(), answers.next()) {
            (Some(result), None) => ordered.push(result.clone()),
            _ => {
                return Err(Error::new(format!(
                    "The World did not answer the deletion of the data of {} with exactly one result per run (requested {}, received {}).",
                    describe_run_ids(run_ids),
                    run_ids.len(),
                    response.results.len()
                ))
                .into_fatal());
            }
        }
    }
    if response.results.len() != run_ids.len() {
        return Err(Error::new(format!(
            "The World did not answer the deletion of the data of {} with exactly one result per run (requested {}, received {}).",
            describe_run_ids(run_ids),
            run_ids.len(),
            response.results.len()
        ))
        .into_fatal());
    }
    Ok(ordered)
}

/// The runs whose deletion failed retryably.
fn retryable_deletions(results: &[DeleteRunDataResult]) -> Vec<RunId> {
    results
        .iter()
        .filter(|result| {
            result.outcome == DeleteDataOutcome::Failed && result.retryable == Some(true)
        })
        .map(|result| result.run_id.clone())
        .collect()
}

/// Checks the runs a bulk call is asked for: at least one, at most `max`,
/// and no ID twice.
fn check_run_ids(call: &str, run_ids: &[RunId], max: usize) -> Result<(), Error> {
    let invalid = |message: String| Err(Error::new(message).into_fatal());
    if run_ids.is_empty() {
        return invalid(format!("{call} requires at least one run ID."));
    }
    if run_ids.len() > max {
        return invalid(format!(
            "{call} accepts at most {max} run IDs (received {}).",
            run_ids.len()
        ));
    }
    let mut seen = std::collections::HashSet::new();
    if !run_ids.iter().all(|run_id| seen.insert(run_id)) {
        return invalid(format!(
            "{call} requires unique run IDs (duplicates found)."
        ));
    }
    Ok(())
}

/// `run wrun_a`, or `runs wrun_a, wrun_b, wrun_c and 3 more`, for error
/// messages.
fn describe_run_ids(run_ids: &[RunId]) -> String {
    let shown: Vec<&str> = run_ids.iter().take(3).map(|id| id.0.as_str()).collect();
    let more = if run_ids.len() > 3 {
        format!(" and {} more", run_ids.len() - 3)
    } else {
        String::new()
    };
    let noun = if run_ids.len() == 1 { "run" } else { "runs" };
    format!("{noun} {}{more}", shown.join(", "))
}

#[cfg(all(test, feature = "local"))]
mod tests {
    use std::sync::Mutex;

    use workflow_sdk_rs_core::protocol::client::{ClientCall, ClientResult};
    use workflow_sdk_rs_core::protocol::queue::{QueueHandlerResult, QueueMeta};
    use workflow_sdk_rs_core::protocol::status::Status;
    use workflow_sdk_rs_core::protocol::world::{WorldCall, WorldResult};

    use super::*;
    use crate::children::Lineage;
    use crate::runtime::{Executor, Runtime};
    use crate::start::StartOptions;
    use crate::worlds::local::LocalWorld;
    use crate::worlds::{
        BoxFuture, Features, Hook, HooksGetByTokenInput, Queue, Storage, WorldCapabilities,
    };

    /// Executes nothing, so the runs stay as their start left them.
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

    /// A World with `runs.cancelMany`, which records the tokens it is
    /// asked to look hooks up by.
    #[derive(Clone)]
    struct Batch {
        world: LocalWorld,
        lookups: Arc<Mutex<Vec<String>>>,
    }

    impl Batch {
        fn dispatch(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
            self.world.dispatch(call)
        }

        fn dispatch_client(
            &self,
            call: ClientCall,
        ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
            self.world.dispatch_client(call)
        }

        fn hook_by_token(
            &self,
            input: HooksGetByTokenInput,
        ) -> BoxFuture<'_, Result<Hook, WorldError>> {
            self.lookups.lock().unwrap().push(input.token.clone());
            self.world.hook_by_token(input)
        }

        fn cancel_many(
            &self,
            input: RunsCancelManyInput,
        ) -> BoxFuture<'_, Result<BulkCancelWorkflowRunsResult, WorldError>> {
            Box::pin(async move {
                let mut results = Vec::new();
                for run_id in input.run_ids {
                    let event = CreateEventRequest {
                        kind: EventKind::RunCancelled(None),
                        correlation_id: String::new(),
                        occurred_at: None,
                        consumed_through: None,
                        spec_version: SPEC_VERSION,
                    };
                    let create = EventsCreateInput {
                        run_id: run_id.clone(),
                        event,
                        options: EventsCreateOptions::default(),
                    };
                    let outcome = match self.world.events().create(create).await {
                        Ok(_) => CancelOutcome::Cancelled,
                        Err(_) => CancelOutcome::NotFound,
                    };
                    results.push(BulkCancelWorkflowRunResult::new(run_id, outcome));
                }
                Ok(BulkCancelWorkflowRunsResult {
                    summary: CancelSummary::of(&results),
                    results,
                })
            })
        }
    }

    impl World for Batch {
        fn capabilities(&self) -> WorldCapabilities {
            self.world.capabilities()
        }

        fn spec_version(&self) -> u32 {
            self.world.spec_version()
        }

        crate::worlds::namespace_accessors!();
    }

    impl Queue for Batch {
        crate::worlds::queue_calls!();
    }

    impl Batch {
        fn base_features(&self) -> Features {
            self.world.features()
        }
    }

    crate::worlds::serve_namespaces!(Batch, cancel_many = cancel_many);

    #[tokio::test(flavor = "multi_thread")]
    async fn bulk_cancels_notify_the_parents_of_runs_they_cancel() {
        let batch = Batch {
            world: LocalWorld::open_temp(Idle),
            lookups: Arc::default(),
        };
        let world: Arc<dyn World> = Arc::new(batch.clone());
        let client = Client::from_arc(world.clone());
        let lineage = Lineage {
            run_id: RunId(format!("wrun_{}", crate::client::ulid())),
            parent: "wrun_parent".to_owned(),
            root: "wrun_parent".to_owned(),
        };
        let child = client
            .start_child_text(
                "workflow//child",
                "[]".to_owned(),
                StartOptions::default(),
                lineage,
                Default::default(),
            )
            .await
            .unwrap();
        let missing = RunId("wrun_01JZZZZZZZZZZZZZZZZZZZZZZZ".to_owned());
        let result = cancel_runs(&world, vec![child.clone(), missing], None)
            .await
            .unwrap();
        assert_eq!(result.results[0].outcome, CancelOutcome::Cancelled);
        assert_eq!(result.results[1].outcome, CancelOutcome::NotFound);
        let run = world
            .runs()
            .get(RunsGetInput {
                run_id: child,
                ..RunsGetInput::default()
            })
            .await
            .unwrap();
        assert_eq!(run.status, Status::Cancelled);
        assert_eq!(
            *batch.lookups.lock().unwrap(),
            [format!("{COMPLETION_TOKEN_PREFIX}wrun_parent")]
        );
    }

    #[tokio::test]
    async fn bulk_calls_check_their_run_ids() {
        let world: Arc<dyn World> = Arc::new(LocalWorld::open_temp(Idle));
        let one = RunId("wrun_a".to_owned());
        let error = cancel_runs(&world, Vec::new(), None).await.unwrap_err();
        assert!(error.is_fatal());
        let error = delete_runs(&world, vec![one.clone(), one.clone()])
            .await
            .unwrap_err();
        assert!(error.message().contains("unique"), "{error:?}");
        let many = (0..=DELETE_RUNS_MAX_RUN_IDS)
            .map(|n| RunId(format!("wrun_{n}")))
            .collect();
        let error = delete_runs(&world, many).await.unwrap_err();
        assert!(error.message().contains("at most 100"), "{error:?}");
    }

    #[test]
    fn run_ids_are_described_briefly() {
        let ids: Vec<RunId> = (1..=5).map(|n| RunId(format!("wrun_{n}"))).collect();
        assert_eq!(describe_run_ids(&ids[..1]), "run wrun_1");
        assert_eq!(
            describe_run_ids(&ids),
            "runs wrun_1, wrun_2, wrun_3 and 2 more"
        );
    }
}
