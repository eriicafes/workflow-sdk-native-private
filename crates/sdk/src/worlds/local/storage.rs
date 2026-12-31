//! The client calls, as world-local's storage answers them: listings of
//! runs, steps, events and hooks, attribute writes and data deletion. The
//! analytics calls are in `analytics` and the stream calls in `streamer`.

use std::collections::BTreeSet;

use rusqlite::{Connection, TransactionBehavior, params_from_iter};
use workflow_sdk_rs_protocol::client::{
    ClientCall, ClientResult, DeleteDataOutcome, DeleteDataSummary, DeleteRunDataResult,
    DeleteRunsDataResult, PaginatedResponse, PaginationOptions, ResolveData, RunsListInput,
    SortOrder, StreamInfoResponse,
};
use workflow_sdk_rs_protocol::entities::{AttributeChange, Hook, Run, Step};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::rules::{RulesCall, RunsDeleteDataParams};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{
    EventListResponse, EventLogSnapshot, EventsListInput, WorldError, WorldResult,
};

use workflow_sdk_rs_core::rules::{self, attributes, errors};

use super::db::{Storage, fail_error, store_error};
use super::records::{self, Store, StoreResult};
use super::signals::Subject;
use super::streamer::{stream_info, stream_names};
use super::{analytics, codec, store};
use crate::worlds::RunsGetManyInput;

/// The page size of `runs.list` when the call names none.
const RUNS_PAGE_LIMIT: u32 = 200;

/// The page size of `steps.list`, `hooks.list` and
/// `events.listByCorrelationId` when the call names none.
const DEFAULT_PAGE_LIMIT: u32 = 20;

/// The most runs one `runs.deleteDataMany` takes.
const DELETE_RUNS_DATA_MAX_RUN_IDS: usize = 100;

/// The fewest hook rows `hooks.list` reads at a time.
const HOOKS_READ_BATCH: u32 = 100;

impl Storage {
    /// Answers a client call made when the World's clock reads `now`, as
    /// world-local's storage, streamer and analytics answer it.
    /// `streams.getChunks` answers at once; it never waits.
    pub fn client_call(
        &mut self,
        now: Timestamp,
        call: ClientCall,
    ) -> Result<ClientResult, WorldError> {
        if call.is_analytics() {
            return analytics::call(&self.db, self.config.tag.as_deref(), call).map_err(fail_error);
        }
        match call {
            ClientCall::RunsList(input) => self.list_runs(input).map(ClientResult::Runs),
            ClientCall::RunsSetAttributes(input) => self
                .set_attributes(
                    now,
                    &input.run_id.0,
                    &input.changes,
                    input.allow_reserved_attributes,
                )
                .map(ClientResult::Attributes),
            ClientCall::RunsDeleteDataMany(input) => {
                let run_ids: Vec<String> = input.run_ids.into_iter().map(|id| id.0).collect();
                self.delete_data_many(now, &run_ids)
                    .map(ClientResult::DeletedData)
            }
            ClientCall::StepsGet(input) => {
                check_id("runId", &input.run_id.0)?;
                check_id("stepId", &input.step_id.0)?;
                let mut step = self
                    .store()
                    .get_step(&input.run_id.0, &input.step_id.0)
                    .map_err(store_error)?
                    .ok_or_else(|| {
                        errors::internal(format!(
                            "Step {} in run {} not found",
                            input.step_id, input.run_id
                        ))
                    })?;
                if input.resolve_data.is_none() {
                    step.strip_data();
                }
                Ok(ClientResult::Step(Box::new(step)))
            }
            ClientCall::StepsList(input) => {
                check_id("runId", &input.run_id.0)?;
                let (rows, has_more) = entity_rows(
                    &self.db,
                    "steps",
                    "step_id",
                    &["run_id = ?"],
                    vec![input.run_id.0.into()],
                    &input.pagination,
                    DEFAULT_PAGE_LIMIT,
                    SortOrder::Desc,
                )
                .map_err(store_error)?;
                let data = rows
                    .iter()
                    .map(|(doc, _, _)| records::decode_entity(doc))
                    .collect::<StoreResult<Vec<Step>>>()
                    .map_err(store_error)?;
                let mut page = page_of(data, has_more);
                if input.resolve_data.is_none() {
                    page.data.iter_mut().for_each(Step::strip_data);
                }
                set_entity_cursor(&mut page, |step| (step.created_at, &step.step_id.0));
                Ok(ClientResult::Steps(page))
            }
            ClientCall::EventsListByCorrelationId(input) => {
                check_id("runId", &input.run_id.0)?;
                check_id("correlationId", &input.correlation_id)?;
                let pagination = &input.pagination;
                let (mut data, has_more) = store::page(
                    &self.store(),
                    &input.run_id.0,
                    Some(&input.correlation_id),
                    pagination.cursor.as_deref(),
                    pagination.limit.unwrap_or(DEFAULT_PAGE_LIMIT),
                    pagination.sort_order == Some(SortOrder::Desc),
                )
                .map_err(fail_error)?;
                strip_events(&mut data, input.resolve_data);
                Ok(ClientResult::CorrelatedEvents(PaginatedResponse {
                    cursor: data
                        .last()
                        .map(|event| store::event_cursor(&event.event_id)),
                    data,
                    has_more,
                    page_info: None,
                }))
            }
            ClientCall::HooksGet(input) => {
                check_id("hookId", &input.hook_id.0)?;
                let store = self.store();
                let hook = store.get_hook(&input.hook_id.0).map_err(store_error)?;
                let hook = match hook {
                    Some(hook) if is_available(&store, now, &hook).map_err(store_error)? => hook,
                    _ => return Err(errors::hook_not_found()),
                };
                let mut hook = store::with_context(&store, hook).map_err(store_error)?;
                if input.resolve_data.is_none() {
                    hook.strip_data();
                }
                Ok(ClientResult::Hook(Box::new(hook)))
            }
            ClientCall::HooksList(input) => {
                let run_id = input.run_id.filter(|run_id| !run_id.0.is_empty());
                self.list_hooks(
                    now,
                    run_id.as_ref().map(|id| id.0.as_str()),
                    &input.pagination,
                    input.resolve_data,
                )
                .map(ClientResult::Hooks)
                .map_err(store_error)
            }
            ClientCall::StreamsClose(stream) => {
                self.close_stream(now, &stream.run_id.0, &stream.name)
                    .map_err(store_error)?;
                Ok(ClientResult::Done)
            }
            ClientCall::StreamsGetChunks(input) => self
                .read_chunks(&input)
                .map(ClientResult::StreamChunks)
                .map_err(store_error),
            ClientCall::StreamsGetInfo(stream) => {
                let (count, done) = stream_info(&self.db, &stream.name).map_err(store_error)?;
                Ok(ClientResult::StreamInfo(StreamInfoResponse {
                    tail_index: count - 1,
                    done,
                }))
            }
            ClientCall::StreamsList(run) => {
                let names = stream_names(&self.db, &run.run_id.0).map_err(store_error)?;
                Ok(ClientResult::StreamNames(names))
            }
            other => Err(errors::unimplemented(other.method())),
        }
    }

    /// `runs.getMany`: the runs in one read, in the order asked, `None` for
    /// each that doesn't exist.
    pub(crate) fn get_many_runs(
        &self,
        input: &RunsGetManyInput,
    ) -> Result<Vec<Option<Run>>, WorldError> {
        // One transaction, so every run is read as of the same moment.
        let tx = self
            .db
            .unchecked_transaction()
            .map_err(|error| store_error(error.into()))?;
        let store = Store {
            db: &tx,
            tag: self.config.tag.as_deref(),
        };
        input
            .run_ids
            .iter()
            .map(|id| {
                if check_id("runId", &id.0).is_err() {
                    // No run is stored under an unsafe ID.
                    return Ok(None);
                }
                let mut run = store
                    .get_run(&id.0)
                    .map_err(store_error)?
                    .map(|row| row.run);
                if input.resolve_data.is_none() {
                    run.iter_mut().for_each(Run::strip_data);
                }
                Ok(run)
            })
            .collect()
    }

    /// `events.list`: a page of a run's events, with the log's counts as of
    /// the read.
    pub(crate) fn list_events(
        &self,
        input: EventsListInput,
    ) -> Result<EventListResponse, WorldError> {
        check_id("runId", &input.run_id.0)?;
        let store = self.store();
        // Read before the page: a load that follows its cursor to
        // the end sees every in-band write this count stands for.
        let row = store
            .get_run_any_tag(&input.run_id.0)
            .map_err(store_error)?;
        let snapshot = EventLogSnapshot {
            seq: row.as_ref().map_or(0, |row| row.event_count),
            seq_in_band: row
                .as_ref()
                .map_or(rules::IN_BAND_SEQ_AT_RUN_CREATION, |row| row.seq_in_band),
        };
        let pagination = &input.pagination;
        let (mut data, has_more) = store::page(
            &store,
            &input.run_id.0,
            None,
            pagination.cursor.as_deref(),
            pagination.limit.unwrap_or(self.limits.max_events),
            pagination.sort_order == Some(SortOrder::Desc),
        )
        .map_err(fail_error)?;
        strip_events(&mut data, input.resolve_data);
        Ok(EventListResponse {
            cursor: data
                .last()
                .map(|event| store::event_cursor(&event.event_id)),
            data,
            has_more,
            snapshot: Some(snapshot),
            max_events: row.map(|row| store::max_events_for(&row.run, &self.limits)),
        })
    }

    /// `runs.list`: runs of every tag, newest first unless asked otherwise.
    fn list_runs(&self, input: RunsListInput) -> Result<PaginatedResponse<Run>, WorldError> {
        let mut clauses = Vec::new();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(name) = input.workflow_name.filter(|name| !name.is_empty()) {
            clauses.push("workflow_name = ?".to_owned());
            values.push(name.into());
        }
        if let Some(statuses) = input.status {
            if statuses.is_empty() {
                return Ok(PaginatedResponse::default());
            }
            clauses.push(format!(
                "status IN ({})",
                vec!["?"; statuses.len()].join(", ")
            ));
            values.extend(
                statuses
                    .into_iter()
                    .map(|status| errors::status_name(status).to_owned().into()),
            );
        }
        let clauses: Vec<&str> = clauses.iter().map(String::as_str).collect();
        let (rows, has_more) = entity_rows(
            &self.db,
            "runs",
            "run_id",
            &clauses,
            values,
            &input.pagination,
            RUNS_PAGE_LIMIT,
            SortOrder::Desc,
        )
        .map_err(store_error)?;
        let data = rows
            .into_iter()
            .map(|row| Ok(records::run_row(row)?.run))
            .collect::<StoreResult<Vec<Run>>>()
            .map_err(store_error)?;
        let mut page = page_of(data, has_more);
        if input.resolve_data.is_none() {
            page.data.iter_mut().for_each(Run::strip_data);
        }
        set_entity_cursor(&mut page, |run| (run.created_at, &run.run_id.0));
        Ok(page)
    }

    /// `experimentalSetAttributes`: validates and applies the changes in
    /// one transaction, and answers the run's attributes after them.
    fn set_attributes(
        &mut self,
        now: Timestamp,
        run_id: &str,
        changes: &[AttributeChange],
        allow_reserved: bool,
    ) -> Result<std::collections::BTreeMap<String, String>, WorldError> {
        check_id("runId", run_id)?;
        let tag = self.config.tag.as_deref();
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| store_error(error.into()))?;
        let store = Store { db: &tx, tag };
        let mut run = store
            .get_run(run_id)
            .map_err(store_error)?
            .ok_or_else(|| errors::run_not_found(run_id))?
            .run;
        attributes::validate(changes, Some(&run.attributes), allow_reserved)
            .map_err(errors::attribute_invalid)?;
        attributes::apply(&mut run.attributes, changes);
        run.updated_at = now;
        store.update_run(&run).map_err(store_error)?;
        self.changed.insert(Subject::Run(run_id.to_owned()));
        tx.commit().map_err(|error| store_error(error.into()))?;
        Ok(run.attributes)
    }

    /// `deleteDataMany`: deletes the payloads of each finished run, each in
    /// its own transaction, as the World rules' `runs.deleteData` decides.
    fn delete_data_many(
        &mut self,
        now: Timestamp,
        run_ids: &[String],
    ) -> Result<DeleteRunsDataResult, WorldError> {
        if run_ids.is_empty() || run_ids.len() > DELETE_RUNS_DATA_MAX_RUN_IDS {
            return Err(delete_data_invalid(format!(
                "runIds must hold from 1 to {DELETE_RUNS_DATA_MAX_RUN_IDS} IDs"
            )));
        }
        if run_ids.iter().collect::<BTreeSet<_>>().len() != run_ids.len() {
            return Err(delete_data_invalid(
                "runIds must not contain duplicates".into(),
            ));
        }
        let mut results = Vec::with_capacity(run_ids.len());
        for run_id in run_ids {
            let id = workflow_sdk_rs_protocol::ids::RunId(run_id.clone());
            let call = RulesCall::RunsDeleteData(RunsDeleteDataParams { run_id: id.clone() });
            results.push(match self.decide(now, call) {
                Ok(WorldResult::RunDataDeleted(result)) => result,
                _ => DeleteRunDataResult {
                    code: Some("internal_error".into()),
                    retryable: Some(true),
                    ..DeleteRunDataResult::new(id, DeleteDataOutcome::Failed)
                },
            });
        }
        if results.iter().any(|result| {
            matches!(
                result.outcome,
                DeleteDataOutcome::Deleted | DeleteDataOutcome::AlreadyDeleted
            )
        }) {
            self.checkpoint();
        }
        Ok(DeleteRunsDataResult {
            summary: DeleteDataSummary::of(&results),
            results,
        })
    }

    /// `db.checkpoint`: moves the WAL into the database without waiting for
    /// other processes' readers. A checkpoint that fails is left to the next.
    fn checkpoint(&self) {
        let _ = self.db.execute_batch(&format!(
            "PRAGMA busy_timeout = 0; PRAGMA wal_checkpoint(TRUNCATE); PRAGMA busy_timeout = {};",
            super::db::BUSY_TIMEOUT_MS
        ));
    }

    /// `hooks.list`: available hooks, of one run when given, oldest first
    /// unless asked otherwise.
    fn list_hooks(
        &self,
        now: Timestamp,
        run_id: Option<&str>,
        pagination: &PaginationOptions,
        resolve_data: ResolveData,
    ) -> StoreResult<PaginatedResponse<Hook>> {
        let order = pagination.sort_order.unwrap_or(SortOrder::Asc);
        let limit = pagination.limit.unwrap_or(DEFAULT_PAGE_LIMIT).max(1);
        let mut clauses = Vec::new();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(run_id) = run_id {
            clauses.push("run_id = ?".to_owned());
            values.push(run_id.to_owned().into());
        }
        if let Some((sql, params)) =
            entity_cursor_clause(pagination.cursor.as_deref(), order, "created_at", "hook_id")
        {
            clauses.push(sql);
            values.extend(params);
        }
        let direction = direction(order);
        let sql = format!(
            "SELECT doc FROM hooks {} ORDER BY created_at {direction}, hook_id {direction} LIMIT ? OFFSET ?",
            where_clause(&clauses)
        );
        let store = self.store();
        let batch = (limit + 1).max(HOOKS_READ_BATCH);
        let mut data = Vec::new();
        let mut has_more = false;
        let mut offset = 0;
        loop {
            let mut query = values.clone();
            query.push(i64::from(batch).into());
            query.push(offset.into());
            let docs: Vec<String> = self
                .db
                .prepare_cached(&sql)?
                .query_map(params_from_iter(query), |row| row.get(0))?
                .collect::<Result<_, _>>()?;
            offset += docs.len() as i64;
            for doc in &docs {
                let hook = records::decode_hook(doc)?;
                if !is_available(&store, now, &hook)? {
                    continue;
                }
                if data.len() as u32 == limit {
                    has_more = true;
                    break;
                }
                data.push(hook);
            }
            if has_more || (docs.len() as u32) < batch {
                break;
            }
        }
        let mut data = data
            .into_iter()
            .map(|hook| store::with_context(&store, hook))
            .collect::<StoreResult<Vec<_>>>()?;
        if resolve_data.is_none() {
            data.iter_mut().for_each(Hook::strip_data);
        }
        let mut page = page_of(data, has_more);
        set_entity_cursor(&mut page, |hook| (hook.created_at, &hook.hook_id.0));
        Ok(page)
    }
}

/// `isAvailable`: a hook not disposed of whose token is retained or whose
/// run has not ended.
fn is_available(store: &Store<'_>, now: Timestamp, hook: &Hook) -> StoreResult<bool> {
    if store.get_disposal(&hook.hook_id.0)?.is_some() {
        return Ok(false);
    }
    if hook.token_retention_until.is_some_and(|until| until > now) {
        return Ok(true);
    }
    Ok(store
        .get_run_any_tag(&hook.run_id.0)?
        .is_some_and(|row| !row.run.status.is_terminal()))
}

/// A row of an entity table: its document, and for a run the log's event
/// count and in-band count.
type EntityRow = (String, i64, i64);

/// The rows of a page of an entity table, ordered by `(created_at, id)`
/// and paged with `<ISO time>|<id>` cursors, the way storage lists runs and
/// steps, and whether more follow. Each row is the document and, for runs,
/// the log's counts.
#[allow(clippy::too_many_arguments)]
fn entity_rows(
    db: &Connection,
    table: &str,
    id_column: &str,
    clauses: &[&str],
    mut values: Vec<rusqlite::types::Value>,
    pagination: &PaginationOptions,
    default_limit: u32,
    default_order: SortOrder,
) -> StoreResult<(Vec<EntityRow>, bool)> {
    let order = pagination.sort_order.unwrap_or(default_order);
    let limit = pagination.limit.unwrap_or(default_limit).max(1);
    let mut clauses: Vec<String> = clauses.iter().map(|clause| (*clause).to_owned()).collect();
    if let Some((sql, params)) =
        entity_cursor_clause(pagination.cursor.as_deref(), order, "created_at", id_column)
    {
        clauses.push(sql);
        values.extend(params);
    }
    let direction = direction(order);
    values.push(i64::from(limit + 1).into());
    let counts = if table == "runs" {
        "seq, seq_in_band"
    } else {
        "0, 0"
    };
    let sql = format!(
        "SELECT doc, {counts} FROM {table} {} ORDER BY created_at {direction}, {id_column} {direction} LIMIT ?",
        where_clause(&clauses)
    );
    let mut rows = db
        .prepare_cached(&sql)?
        .query_map(params_from_iter(values), |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let has_more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    Ok((rows, has_more))
}

/// A page of `data` without a cursor yet.
fn page_of<T>(data: Vec<T>, has_more: bool) -> PaginatedResponse<T> {
    PaginatedResponse {
        data,
        cursor: None,
        has_more,
        page_info: None,
    }
}

/// Sets a page's cursor to its last item's, as storage does on every page
/// that has items.
fn set_entity_cursor<T>(page: &mut PaginatedResponse<T>, key: impl Fn(&T) -> (Timestamp, &str)) {
    page.cursor = page.data.last().map(|last| {
        let (at, id) = key(last);
        entity_cursor(at, id)
    });
}

/// `entityCursor`: `<ISO time>|<id>`.
pub(crate) fn entity_cursor(at: Timestamp, id: &str) -> String {
    format!("{}|{id}", codec::iso(at.0))
}

/// `parseEntityCursor`: a cursor's time and ID, or `None` for no cursor or
/// one whose time does not parse.
pub(crate) fn parse_entity_cursor(cursor: Option<&str>) -> Option<(i64, Option<&str>)> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let mut parts = cursor.split('|');
    let time = codec::parse_iso(parts.next()?)?;
    let id = parts.next().filter(|id| !id.is_empty());
    Some((time, id))
}

/// `entityCursorClause`: the `WHERE` fragment and parameters a
/// `(created_at, id)` cursor adds.
pub(crate) fn entity_cursor_clause(
    cursor: Option<&str>,
    order: SortOrder,
    time_column: &str,
    id_column: &str,
) -> Option<(String, Vec<rusqlite::types::Value>)> {
    let (time, id) = parse_entity_cursor(cursor)?;
    let op = if order == SortOrder::Asc { ">" } else { "<" };
    Some(match id {
        None => (format!("{time_column} {op} ?"), vec![time.into()]),
        Some(id) => (
            format!("({time_column} {op} ? OR ({time_column} = ? AND {id_column} {op} ?))"),
            vec![time.into(), time.into(), id.to_owned().into()],
        ),
    })
}

/// The SQL direction of an order.
pub(crate) fn direction(order: SortOrder) -> &'static str {
    match order {
        SortOrder::Asc => "ASC",
        SortOrder::Desc => "DESC",
    }
}

/// `WHERE` and the clauses joined, or nothing for none.
pub(crate) fn where_clause(clauses: &[String]) -> String {
    if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", clauses.join(" AND "))
    }
}

/// `assertSafeEntityId`, as an error.
fn check_id(kind: &str, value: &str) -> Result<(), WorldError> {
    store::check_id(kind, value).map_err(fail_error)
}

fn strip_events(events: &mut [Event], resolve_data: ResolveData) {
    if resolve_data.is_none() {
        events.iter_mut().for_each(Event::strip_data);
    }
}

/// The refusal of a malformed `runs.deleteDataMany`.
fn delete_data_invalid(message: String) -> WorldError {
    WorldError {
        sentinel: "delete_data_invalid".into(),
        ..errors::world_error(400, "", message)
    }
}
