//! The World's reads and the client calls: runs, steps, events and hooks
//! as world-postgres's storage lists them, attribute writes, data deletion
//! and streams.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value as Json;
use sqlx::Row;
use workflow_sdk_rs_core::rules::{self, attributes, errors};
use workflow_sdk_rs_protocol::client::{
    ClientCall, ClientResult, DeleteDataOutcome, DeleteDataSummary, DeleteRunDataResult,
    DeleteRunsDataResult, PaginatedResponse, PaginationOptions, RunsListInput, SortOrder,
};
use workflow_sdk_rs_protocol::entities::{AttributeChange, Hook, Run, Step};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::ids::{EventId, RunId};
use workflow_sdk_rs_protocol::rules::{RulesCall, RunRecord, RunsDeleteDataParams};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{
    EventListResponse, EventLogSnapshot, EventResult, EventsGetInput, EventsListInput, WorldError,
    WorldResult,
};

use super::codec::Sql;
use super::store::{Db, Fail, Session};
use super::{notify, sql, streamer};

/// The page size of `runs.list` when the call names none.
const RUNS_PAGE_LIMIT: u32 = 200;

/// The page size of `steps.list`, `hooks.list` and
/// `events.listByCorrelationId` when the call names none.
const DEFAULT_PAGE_LIMIT: u32 = 20;

/// The most runs one `runs.deleteDataMany` takes.
const DELETE_RUNS_DATA_MAX_RUN_IDS: usize = 100;

impl Db {
    /// Reads rows of one `jsonb` column.
    pub(super) async fn objects(&self, sql: Sql) -> Result<Vec<Json>, Fail> {
        let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                row.try_get::<sqlx::types::Json<Json>, _>(0)
                    .map(|value| value.0)
                    .map_err(Fail::from)
            })
            .collect()
    }

    /// A run's record, with its payloads.
    pub(super) async fn run_record(&self, run_id: &str) -> Result<Option<RunRecord>, Fail> {
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ",
            sql::run_record_object(true)
        ))
        .text(run_id);
        match self.objects(sql).await?.pop() {
            Some(value) => Ok(Some(sql::run_record(value)?)),
            None => Ok(None),
        }
    }

    /// `runs.get`.
    pub(super) async fn get_run(&self, run_id: &str) -> Result<Run, WorldError> {
        self.run_record(run_id)
            .await
            .map_err(Fail::into_world)?
            .map(|record| record.run)
            .ok_or_else(|| errors::run_not_found(run_id))
    }

    /// `runs.getMany`: the runs in one query, in the order asked, `None`
    /// for each that doesn't exist.
    pub(super) async fn get_many_runs(
        &self,
        input: crate::worlds::RunsGetManyInput,
    ) -> Result<Vec<Option<Run>>, WorldError> {
        if input.run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = input.run_ids.iter().map(|id| id.0.as_str()).collect();
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ANY(",
            sql::run_object(true)
        ))
        .text_array(&ids)
        .push(")");
        let mut runs: BTreeMap<String, Run> = BTreeMap::new();
        for value in self.objects(sql).await.map_err(Fail::into_world)? {
            let mut run = sql::run(value).map_err(|e| Fail::Store(e).into_world())?;
            if input.resolve_data.is_none() {
                run.strip_data();
            }
            runs.insert(run.run_id.0.clone(), run);
        }
        Ok(ids.iter().map(|id| runs.get(*id).cloned()).collect())
    }

    /// The hook that holds `token`, with its metadata.
    pub(super) async fn hook_by_token(&self, token: &str) -> Result<Option<Hook>, Fail> {
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_hooks h WHERE h.claims_token AND h.token = ",
            sql::hook_object(true)
        ))
        .text(token);
        match self.objects(sql).await?.pop() {
            Some(value) => Ok(Some(sql::hook(value)?)),
            None => Ok(None),
        }
    }

    /// `events.get`.
    pub(super) async fn get_event(&self, input: EventsGetInput) -> Result<EventResult, WorldError> {
        let EventsGetInput { run_id, event_id } = input;
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::event_object(true)
        ))
        .text(&run_id.0)
        .push(" AND e.id = ")
        .text(&event_id.to_string());
        let event = match self.objects(sql).await.map_err(Fail::into_world)?.pop() {
            Some(value) => sql::event(value).map_err(|e| Fail::Store(e).into_world())?,
            None => {
                return Err(errors::world_error(
                    404,
                    "",
                    format!("Event {event_id} in run {run_id} not found"),
                ));
            }
        };
        Ok(event_result(event))
    }

    /// `events.list`: a page of a run's events, with the log's counts as of
    /// the read.
    pub(super) async fn list_events(
        &self,
        input: EventsListInput,
    ) -> Result<EventListResponse, WorldError> {
        errors::check_id("runId", &input.run_id.0)?;
        // Read before the page: a load that follows its cursor to the end
        // sees every in-band write this count stands for.
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ",
            sql::run_record_object(false)
        ))
        .text(&input.run_id.0);
        let record = match self.objects(sql).await.map_err(Fail::into_world)?.pop() {
            Some(value) => Some(sql::run_record(value).map_err(|e| Fail::Store(e).into_world())?),
            None => None,
        };
        let snapshot = EventLogSnapshot {
            seq: record.as_ref().map_or(0, |record| record.event_count),
            seq_in_band: record
                .as_ref()
                .map_or(rules::IN_BAND_SEQ_AT_RUN_CREATION, |record| {
                    record.seq_in_band
                }),
        };
        let pagination = &input.pagination;
        let (mut data, has_more) = self
            .events_page(
                &input.run_id.0,
                None,
                pagination,
                pagination.limit.unwrap_or(self.limits.max_events),
            )
            .await
            .map_err(Fail::into_world)?;
        if input.resolve_data.is_none() {
            data.iter_mut().for_each(Event::strip_data);
        }
        Ok(EventListResponse {
            cursor: data.last().map(|event| event_cursor(&event.event_id)),
            data,
            has_more,
            snapshot: Some(snapshot),
            max_events: record
                .map(|record| rules::max_events_for(&record.run, self.limits.max_events)),
        })
    }

    /// Up to `limit` events of a run after the pagination's cursor, of one
    /// correlation ID when given, and whether more follow.
    pub(super) async fn events_page(
        &self,
        run_id: &str,
        correlation_id: Option<&str>,
        pagination: &PaginationOptions,
        limit: u32,
    ) -> Result<(Vec<Event>, bool), Fail> {
        let limit = i64::from(limit.max(1));
        let descending = pagination.sort_order == Some(SortOrder::Desc);
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::event_object(true)
        ))
        .text(run_id);
        if let Some(correlation_id) = correlation_id {
            sql.push(" AND e.correlation_id = ").text(correlation_id);
        }
        if let Some(slot) = parse_event_cursor(pagination.cursor.as_deref()) {
            sql.push(if descending {
                " AND e.id < "
            } else {
                " AND e.id > "
            })
            .text(&sql::event_id(slot));
        }
        sql.push(if descending {
            " ORDER BY e.id DESC LIMIT "
        } else {
            " ORDER BY e.id LIMIT "
        })
        .int(limit + 1);
        let mut events = self
            .objects(sql)
            .await?
            .into_iter()
            .map(sql::event)
            .collect::<Result<Vec<_>, String>>()?;
        let has_more = events.len() as i64 > limit;
        events.truncate(limit as usize);
        Ok((events, has_more))
    }

    /// Answers a client call.
    pub(super) async fn client_call(
        &self,
        now: Timestamp,
        notifications: &notify::Notifications,
        call: ClientCall,
    ) -> Result<ClientResult, WorldError> {
        let fail = Fail::into_world;
        match call {
            ClientCall::RunsList(input) => self.list_runs(input).await.map(ClientResult::Runs),
            ClientCall::RunsSetAttributes(input) => self
                .set_attributes(
                    now,
                    &input.run_id.0,
                    &input.changes,
                    input.allow_reserved_attributes,
                )
                .await
                .map(ClientResult::Attributes),
            ClientCall::RunsDeleteDataMany(input) => {
                let run_ids: Vec<String> = input.run_ids.into_iter().map(|id| id.0).collect();
                self.delete_data_many(now, &run_ids)
                    .await
                    .map(ClientResult::DeletedData)
            }
            ClientCall::StepsGet(input) => {
                errors::check_id("runId", &input.run_id.0)?;
                errors::check_id("stepId", &input.step_id.0)?;
                let mut sql = self.sql();
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_steps s WHERE s.step_id = ",
                    sql::step_object(true)
                ))
                .text(&input.step_id.0)
                .push(" AND s.run_id = ")
                .text(&input.run_id.0);
                let value = self
                    .objects(sql)
                    .await
                    .map_err(fail)?
                    .pop()
                    .ok_or_else(|| {
                        errors::world_error(
                            404,
                            "",
                            format!("Step {} in run {} not found", input.step_id, input.run_id),
                        )
                    })?;
                let mut step = sql::step(value).map_err(|e| fail(Fail::Store(e)))?;
                if input.resolve_data.is_none() {
                    step.strip_data();
                }
                Ok(ClientResult::Step(Box::new(step)))
            }
            ClientCall::StepsList(input) => {
                errors::check_id("runId", &input.run_id.0)?;
                let mut filter = self.sql();
                filter.push("s.run_id = ").text(&input.run_id.0);
                let (values, has_more) = self
                    .entity_page(
                        &format!("{} FROM workflow.workflow_steps s", sql::step_object(true)),
                        (Some("s.created_at"), "s.step_id"),
                        Some(filter),
                        &input.pagination,
                        DEFAULT_PAGE_LIMIT,
                    )
                    .await
                    .map_err(fail)?;
                let mut data = values
                    .into_iter()
                    .map(sql::step)
                    .collect::<Result<Vec<Step>, String>>()
                    .map_err(|e| fail(Fail::Store(e)))?;
                if input.resolve_data.is_none() {
                    data.iter_mut().for_each(Step::strip_data);
                }
                let mut page = page_of(data, has_more);
                set_entity_cursor(&mut page, |step| (step.created_at, &step.step_id.0));
                Ok(ClientResult::Steps(page))
            }
            ClientCall::EventsListByCorrelationId(input) => {
                errors::check_id("runId", &input.run_id.0)?;
                errors::check_id("correlationId", &input.correlation_id)?;
                let pagination = &input.pagination;
                let (mut data, has_more) = self
                    .events_page(
                        &input.run_id.0,
                        Some(&input.correlation_id),
                        pagination,
                        pagination.limit.unwrap_or(DEFAULT_PAGE_LIMIT),
                    )
                    .await
                    .map_err(fail)?;
                if input.resolve_data.is_none() {
                    data.iter_mut().for_each(Event::strip_data);
                }
                Ok(ClientResult::CorrelatedEvents(PaginatedResponse {
                    cursor: data.last().map(|event| event_cursor(&event.event_id)),
                    data,
                    has_more,
                    page_info: None,
                }))
            }
            ClientCall::HooksGet(input) => {
                errors::check_id("hookId", &input.hook_id.0)?;
                let mut filter = self.sql();
                filter.push("h.hook_id = ").text(&input.hook_id.0);
                let mut sql = self.sql();
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_hooks h WHERE ",
                    sql::hook_object(true)
                ))
                .push_raw(filter.as_str())
                .push(" AND ");
                available(&mut sql, now);
                let value = self
                    .objects(sql)
                    .await
                    .map_err(fail)?
                    .pop()
                    .ok_or_else(errors::hook_not_found)?;
                let mut hook = sql::hook(value).map_err(|e| fail(Fail::Store(e)))?;
                if input.resolve_data.is_none() {
                    hook.strip_data();
                }
                Ok(ClientResult::Hook(Box::new(hook)))
            }
            ClientCall::HooksList(input) => {
                let mut filter = self.sql();
                available(&mut filter, now);
                if let Some(run_id) = input.run_id.filter(|run_id| !run_id.0.is_empty()) {
                    filter.push(" AND h.run_id = ").text(&run_id.0);
                }
                let mut pagination = input.pagination.clone();
                pagination.sort_order.get_or_insert(SortOrder::Asc);
                let (values, has_more) = self
                    .entity_page(
                        &format!("{} FROM workflow.workflow_hooks h", sql::hook_object(true)),
                        (None, "h.hook_id"),
                        Some(filter),
                        &pagination,
                        DEFAULT_PAGE_LIMIT,
                    )
                    .await
                    .map_err(fail)?;
                let mut data = values
                    .into_iter()
                    .map(sql::hook)
                    .collect::<Result<Vec<Hook>, String>>()
                    .map_err(|e| fail(Fail::Store(e)))?;
                if input.resolve_data.is_none() {
                    data.iter_mut().for_each(Hook::strip_data);
                }
                let mut page = page_of(data, has_more);
                page.cursor = page.data.last().map(|hook| hook.hook_id.0.clone());
                Ok(ClientResult::Hooks(page))
            }
            ClientCall::StreamsClose(stream) => {
                streamer::append(self, &stream.run_id.0, &stream.name, &[], true, None)
                    .await
                    .map_err(fail)?;
                Ok(ClientResult::Done)
            }
            ClientCall::StreamsGetChunks(input) => {
                let page = if input.wait.is_some() {
                    streamer::read_waiting(self, notifications, &input).await
                } else {
                    streamer::read(self, &input).await
                };
                page.map(ClientResult::StreamChunks).map_err(fail)
            }
            ClientCall::StreamsGetInfo(stream) => streamer::info(self, &stream.name)
                .await
                .map(ClientResult::StreamInfo)
                .map_err(fail),
            ClientCall::StreamsList(run) => streamer::list(self, &run.run_id.0)
                .await
                .map(ClientResult::StreamNames)
                .map_err(fail),
            other => Err(errors::unimplemented(other.method())),
        }
    }

    /// `runs.list`: runs by ID, the last first unless asked otherwise. Run
    /// IDs are ULIDs, so that is newest first.
    async fn list_runs(&self, input: RunsListInput) -> Result<PaginatedResponse<Run>, WorldError> {
        let mut filter = self.sql();
        filter.push("true");
        if let Some(name) = input.workflow_name.filter(|name| !name.is_empty()) {
            filter.push(" AND r.name = ").text(&name);
        }
        if let Some(statuses) = input.status {
            if statuses.is_empty() {
                return Ok(PaginatedResponse::default());
            }
            // Compared as the enum, so the index on it serves the list: a
            // text array would need a cast of the column.
            filter.push(" AND r.status IN (");
            for (index, status) in statuses.iter().enumerate() {
                if index > 0 {
                    filter.push(", ");
                }
                filter.text(errors::status_name(*status));
            }
            filter.push(")");
        }
        let (values, has_more) = self
            .entity_page(
                &format!("{} FROM workflow.workflow_runs r", sql::run_object(true)),
                (None, "r.id"),
                Some(filter),
                &input.pagination,
                RUNS_PAGE_LIMIT,
            )
            .await
            .map_err(Fail::into_world)?;
        let mut data = values
            .into_iter()
            .map(sql::run)
            .collect::<Result<Vec<Run>, String>>()
            .map_err(|e| Fail::Store(e).into_world())?;
        if input.resolve_data.is_none() {
            data.iter_mut().for_each(Run::strip_data);
        }
        let mut page = page_of(data, has_more);
        page.cursor = page.data.last().map(|run| run.run_id.0.clone());
        Ok(page)
    }

    /// A page of an entity table in descending order unless asked otherwise,
    /// and whether more follow. It is ordered by ID and paged with bare IDs,
    /// or, for a table with a `time`, ordered by `(time, id)` and paged with
    /// `<ISO time>|<id>` cursors. The database compares a cursor's ID and
    /// orders the rows by the ID column's one collation, so they agree.
    async fn entity_page(
        &self,
        select: &str,
        (time, id): (Option<&str>, &str),
        filter: Option<Sql>,
        pagination: &PaginationOptions,
        default_limit: u32,
    ) -> Result<(Vec<Json>, bool), Fail> {
        let order = pagination.sort_order.unwrap_or(SortOrder::Desc);
        let limit = i64::from(pagination.limit.unwrap_or(default_limit).max(1));
        let direction = if order == SortOrder::Asc {
            "ASC"
        } else {
            "DESC"
        };
        let op = if order == SortOrder::Asc { ">" } else { "<" };
        let mut sql = self.sql();
        sql.push("SELECT ").push(select).push(" WHERE ");
        match filter {
            Some(filter) => sql.push_raw(filter.as_str()),
            None => sql.push("true"),
        };
        let cursor = pagination.cursor.as_deref();
        if let Some(time) = time {
            if let Some((at, cursor_id)) = parse_entity_cursor(cursor) {
                sql.push(&format!(" AND ({time} {op} ")).time(at);
                if let Some(cursor_id) = cursor_id {
                    sql.push(&format!(" OR ({time} = "))
                        .time(at)
                        .push(&format!(" AND {id} {op} "))
                        .text(cursor_id)
                        .push(")");
                }
                sql.push(")");
            }
            sql.push(&format!(" ORDER BY {time} {direction}, "));
        } else {
            if let Some(cursor) = cursor.filter(|cursor| !cursor.is_empty()) {
                sql.push(&format!(" AND {id} {op} ")).text(cursor);
            }
            sql.push(" ORDER BY ");
        }
        sql.push(&format!("{id} {direction} LIMIT ")).int(limit + 1);
        let mut values = self.objects(sql).await?;
        let has_more = values.len() as i64 > limit;
        values.truncate(limit as usize);
        Ok((values, has_more))
    }

    /// `experimentalSetAttributes`: validates and applies the changes under
    /// the run's lock, and answers the run's attributes after them.
    async fn set_attributes(
        &self,
        now: Timestamp,
        run_id: &str,
        changes: &[AttributeChange],
        allow_reserved: bool,
    ) -> Result<BTreeMap<String, String>, WorldError> {
        errors::check_id("runId", run_id)?;
        let mut session = Session::new(&self.pool)
            .await
            .map_err(|e| Fail::from(e).into_world())?;
        let result = async {
            let mut sql = self.sql();
            sql.push("SELECT count(pg_advisory_xact_lock(hashtextextended(")
                .text(&format!("{}:r:{run_id}", self.schema))
                .push(", 0)));\nSELECT attributes FROM workflow.workflow_runs WHERE id = ")
                .text(run_id);
            let rows = session.run(sql.as_str()).await.map_err(Fail::from)?;
            let Some(row) = rows.iter().find(|row| {
                row.columns()
                    .first()
                    .is_some_and(|column| sqlx::Column::name(column) == "attributes")
            }) else {
                return Err(Fail::Refuse(errors::run_not_found(run_id)));
            };
            let stored: sqlx::types::Json<BTreeMap<String, String>> =
                row.try_get(0).map_err(Fail::from)?;
            let mut stored = stored.0;
            attributes::validate(changes, Some(&stored), allow_reserved)
                .map_err(|error| Fail::Refuse(errors::attribute_invalid(error)))?;
            attributes::apply(&mut stored, changes);
            let mut sql = self.sql();
            sql.push("UPDATE workflow.workflow_runs SET attributes = ")
                .json(&serde_json::to_value(&stored).unwrap_or_default())
                .push(", updated_at = ")
                .time(now.0)
                .push(" WHERE id = ")
                .text(run_id);
            Ok((stored, sql.into_string()))
        }
        .await;
        match result {
            Ok((attributes, sql)) => {
                session
                    .commit(&sql)
                    .await
                    .map_err(|e| Fail::from(e).into_world())?;
                Ok(attributes)
            }
            Err(fail) => {
                session.abort().await;
                Err(fail.into_world())
            }
        }
    }

    /// `deleteDataMany`: deletes the data of each finished run, each in its
    /// own transaction, as the World rules' `runs.deleteData` decides.
    async fn delete_data_many(
        &self,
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
            let id = RunId(run_id.clone());
            let call = RulesCall::RunsDeleteData(RunsDeleteDataParams { run_id: id.clone() });
            results.push(match self.answer(now, call).await {
                Ok(WorldResult::RunDataDeleted(result)) => result,
                _ => DeleteRunDataResult {
                    code: Some("internal_error".into()),
                    retryable: Some(true),
                    ..DeleteRunDataResult::new(id, DeleteDataOutcome::Failed)
                },
            });
        }
        Ok(DeleteRunsDataResult {
            summary: DeleteDataSummary::of(&results),
            results,
        })
    }
}

/// Appends the condition of an available hook, of the row `h`: with its
/// token retained or its run not ended, and not disposed of. `OFFSET 0`
/// keeps the planner from reading every active run and every disposal in the
/// log to join them: a page looks up its own hooks'.
fn available(sql: &mut Sql, now: Timestamp) {
    sql.push("(h.token_retention_until > ")
        .time(now.0)
        .push(" OR EXISTS (SELECT 1 FROM workflow.workflow_runs hr WHERE hr.id = h.run_id AND hr.status IN ('pending', 'running') OFFSET 0)) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_events d WHERE d.type = 'hook_disposed' AND d.correlation_id = h.hook_id OFFSET 0)");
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

/// Sets a page's cursor to its last item's.
fn set_entity_cursor<T>(page: &mut PaginatedResponse<T>, key: impl Fn(&T) -> (Timestamp, &str)) {
    page.cursor = page.data.last().map(|last| {
        let (at, id) = key(last);
        format!("{}|{id}", crate::wire::format_iso(at.0))
    });
}

/// A `<ISO time>|<id>` cursor's time and ID.
fn parse_entity_cursor(cursor: Option<&str>) -> Option<(i64, Option<&str>)> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let mut parts = cursor.split('|');
    let time = crate::wire::parse_iso(parts.next()?)?;
    let id = parts.next().filter(|id| !id.is_empty());
    Some((time, id))
}

/// An events cursor: `key:<eventId>`.
fn event_cursor(event_id: &EventId) -> String {
    format!("key:{event_id}")
}

/// The slot an events cursor stands for: `key:<eventId>`, a bare event ID,
/// or `<iso>|<eventId>`.
fn parse_event_cursor(cursor: Option<&str>) -> Option<u64> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let id = match cursor.strip_prefix("key:") {
        Some(id) => id,
        None => cursor.split_once('|').map_or(cursor, |(_, id)| id),
    };
    EventId::from(id).slot()
}

/// `events.get`'s answer.
pub(super) fn event_result(event: Event) -> EventResult {
    EventResult {
        event: Some(event),
        events: Vec::new(),
        has_more: false,
        cursor: None,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: None,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}

/// The refusal of a malformed `runs.deleteDataMany`.
fn delete_data_invalid(message: String) -> WorldError {
    WorldError {
        sentinel: "delete_data_invalid".into(),
        ..errors::world_error(400, "", message)
    }
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
