//! The World as a [`Store`](crate::worlds::Store): the core's sessions
//! decide `events.create`, `events.createBatch`,
//! `runs.deleteData` and `runs.expire`, each write in one Postgres
//! transaction.
//!
//! Each round of the rules' reads is one round trip: a statement that takes
//! the transaction-scoped advisory lock of every record the round reads
//! that the transaction doesn't hold yet, and one that reads them all, as
//! `jsonb` objects. The lock comes first, so the read's snapshot sees every
//! write committed by a transaction that held it. Each write takes the
//! locks of the records it writes, so the records a decision read stay as
//! it read them until it commits. The decision's events and writes then go
//! in one more round trip with the `COMMIT`. A transaction that deadlocks
//! on the locks, or loses a race on a unique index, answers a conflict, and
//! the session decides the write again.
//!
//! The locks are keyed by record kind: a run's (`r`) covers its record,
//! events, steps, waits, resumes, start hook admission and lock calls; a
//! hook's (`h`) covers it and its disposal; a token's (`t`) its owner; a
//! lock key's (`l`) and a rate limit key's (`q`) their state.

use std::collections::{BTreeSet, HashMap};

use serde_json::Value as Json;
use sqlx::pool::PoolConnection;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, Row};
use workflow_sdk_rs_core::rules::errors;
use workflow_sdk_rs_protocol::entities::Hook;
use workflow_sdk_rs_protocol::event::{Event, EventKind, EventType};
use workflow_sdk_rs_protocol::rules::{
    HookDisposal, HookResume, RulesCall, RulesLimits, RulesRead, RulesRecord, RulesWrite,
    RunRecord, StartHookRejection, TokenOwner,
};
use workflow_sdk_rs_protocol::store::{StoreAnswer, StoreCommit, StoreConfig, StoreRequest};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{LockHandoff, WorldError, WorldResult};

use super::codec::{self, Sql};
use super::queries::Queries;
use super::sql;
use crate::worlds::{BoxFuture, StoreTransaction};

/// The database the World stores runs in.
#[derive(Clone)]
pub(super) struct Db {
    pub(super) pool: PgPool,
    pub(super) queries: Queries,
    /// The World's schema.
    pub(super) schema: String,
    /// The scope of rate limit and lock keys: world-postgres's base job
    /// prefix, which runs record as their `app_prefix`.
    pub(super) scope: String,
    /// The effective job prefix runs record as their `job_prefix`: the
    /// base prefix, and the deployment's ID when the World has one.
    pub(super) job_prefix: String,
    pub(super) limits: RulesLimits,
}

/// A failure of the database, or a refusal that ends a call.
pub(super) enum Fail {
    Db(sqlx::Error),
    Refuse(WorldError),
    Store(String),
}

impl From<sqlx::Error> for Fail {
    fn from(error: sqlx::Error) -> Self {
        // The World rules take an `attr_set` from a step or another writer
        // whatever its correlation ID; the index refuses a repeated one.
        if let sqlx::Error::Database(database) = &error
            && database.constraint() == Some("workflow_events_entity_creation_unique")
        {
            return Fail::Refuse(errors::entity_conflict(database.message().to_owned()));
        }
        Fail::Db(error)
    }
}

impl From<String> for Fail {
    fn from(error: String) -> Self {
        Fail::Store(error)
    }
}

impl Fail {
    /// Whether a new attempt may succeed.
    fn retryable(&self) -> bool {
        let Fail::Db(sqlx::Error::Database(error)) = self else {
            return false;
        };
        matches!(error.code().as_deref(), Some("40P01" | "40001" | "23505"))
    }

    /// The error a World call answers.
    pub(super) fn into_world(self) -> WorldError {
        match self {
            Fail::Refuse(error) => error,
            Fail::Db(error) => errors::internal(error.to_string()),
            Fail::Store(error) => errors::internal(error.to_string()),
        }
    }
}

/// A transaction on one connection, begun by its first statement. One that
/// is dropped before it ends, as when its call is cancelled, closes its
/// connection.
pub(super) struct Session {
    conn: PoolConnection<Postgres>,
    /// Whether the transaction may be open on the server.
    open: bool,
}

impl Session {
    /// A connection to begin a transaction on.
    pub(super) async fn new(pool: &PgPool) -> Result<Self, sqlx::Error> {
        Ok(Session {
            conn: pool.acquire().await?,
            open: false,
        })
    }

    /// Runs SQL text in the transaction, beginning it first, and returns
    /// the rows of its statements.
    pub(super) async fn run(&mut self, sql: &str) -> Result<Vec<PgRow>, sqlx::Error> {
        let text = if self.open {
            sql.to_owned()
        } else {
            self.open = true;
            format!(
                "BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL standard_conforming_strings = on; {sql}"
            )
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(text))
            .fetch_all(&mut *self.conn)
            .await
    }

    /// Commits the transaction with the SQL text, which runs first.
    pub(super) async fn commit(self, sql: &str) -> Result<(), sqlx::Error> {
        self.finish(sql, true).await.map(|_| ())
    }

    /// Runs the SQL text in the transaction, then commits it or rolls it
    /// back, in one round trip, and returns the text's rows.
    pub(super) async fn finish(
        mut self,
        sql: &str,
        commit: bool,
    ) -> Result<Vec<PgRow>, sqlx::Error> {
        let end = if commit { "COMMIT" } else { "ROLLBACK" };
        let result = self.run(&format!("{sql};\n{end}")).await;
        match result {
            Ok(_) => self.open = false,
            Err(_) => self.abort().await,
        }
        result
    }

    /// Ends the transaction without committing it. A connection that can't
    /// roll back is closed.
    pub(super) async fn abort(mut self) {
        if self.open {
            let rollback = sqlx::raw_sql("ROLLBACK").execute(&mut *self.conn);
            self.open = rollback.await.is_err();
        }
    }
}

impl Drop for Session {
    /// SQLx doesn't know of a transaction begun with SQL text, and would
    /// return the connection to its pool with the transaction open.
    fn drop(&mut self) {
        if self.open {
            self.conn.close_on_drop();
        }
    }
}

impl Db {
    /// Empty SQL text for the World's schema.
    pub(super) fn sql(&self) -> Sql {
        Sql::new(&self.schema)
    }

    /// The key of an advisory lock.
    fn lock_key(&self, kind: char, key: &str) -> String {
        format!("{}:{kind}:{key}", self.schema)
    }

    /// Decides a write in a call session on the World, and returns its
    /// answer with the slots its releases handed on that it doesn't hold.
    pub(super) async fn call(
        &self,
        now: Timestamp,
        call: RulesCall,
    ) -> (Result<WorldResult, WorldError>, Vec<LockHandoff>) {
        crate::worlds::store::call(self, now, call).await
    }

    /// Decides a write in a call session on the World, and returns its
    /// answer.
    pub(super) async fn answer(
        &self,
        now: Timestamp,
        call: RulesCall,
    ) -> Result<WorldResult, WorldError> {
        self.call(now, call).await.0
    }

    /// How the World serves as a Store: untagged, with its limits, and
    /// without conditions, since a transaction holds the advisory lock of
    /// every record it read until it commits.
    pub(super) fn store_config(&self) -> StoreConfig {
        StoreConfig {
            tag: None,
            limits: self.limits.clone(),
            conditions: false,
        }
    }

    /// Runs one write's transaction: answers the session's reads, then
    /// commits what it asks to commit. A deadlock, a serialization failure
    /// or a unique violation answers a conflict, after a short pause.
    async fn serve_tx(&self, tx: &mut (dyn StoreTransaction + Send)) {
        let mut session = match Session::new(&self.pool).await {
            Ok(session) => session,
            Err(error) => {
                return tx.answer(StoreAnswer::Failed {
                    error: Box::new(Fail::Db(error).into_world()),
                });
            }
        };
        let mut store = Store {
            db: self,
            locked: BTreeSet::new(),
            hook_runs: HashMap::new(),
        };
        let result = async {
            while let Some(request) = tx.request() {
                match request {
                    StoreRequest::Read { reads } => {
                        let records = store.read(&mut session, &reads).await?;
                        tx.answer(StoreAnswer::Records { records });
                    }
                    StoreRequest::Commit { commit } => return Ok(Some(commit)),
                }
            }
            Ok(None)
        }
        .await;
        let result = match result {
            Ok(Some(commit)) if commit.events.is_empty() && commit.writes.is_empty() => {
                session.abort().await;
                Ok(true)
            }
            Ok(Some(commit)) => match store.commit(&mut session, &commit).await {
                Ok(sql) => session
                    .commit(&sql)
                    .await
                    .map(|()| true)
                    .map_err(Fail::from),
                Err(fail) => {
                    session.abort().await;
                    Err(fail)
                }
            },
            Ok(None) => {
                session.abort().await;
                Ok(false)
            }
            Err(fail) => {
                session.abort().await;
                Err(fail)
            }
        };
        match result {
            Ok(true) => tx.answer(StoreAnswer::Committed),
            Ok(false) => {}
            Err(fail) if fail.retryable() => {
                let jitter = u64::from(getrandom::u32().unwrap_or(0) % 20);
                tokio::time::sleep(std::time::Duration::from_millis(5 + jitter)).await;
                tx.answer(StoreAnswer::Conflict);
            }
            Err(fail) => tx.answer(StoreAnswer::Failed {
                error: Box::new(fail.into_world()),
            }),
        }
    }
}

impl crate::worlds::Store for Db {
    fn store_config(&self) -> StoreConfig {
        Db::store_config(self)
    }

    fn serve<'a>(&'a self, tx: &'a mut (dyn StoreTransaction + Send)) -> BoxFuture<'a, ()> {
        Box::pin(self.serve_tx(tx))
    }
}

/// The records of one decision's transaction.
struct Store<'a> {
    db: &'a Db,
    /// The advisory locks the transaction holds.
    locked: BTreeSet<String>,
    /// The run of each hook the transaction read, whose lock a hook's
    /// deletion takes.
    hook_runs: HashMap<String, String>,
}

impl Store<'_> {
    /// Answers a round of reads: locks the records, then reads them, in one
    /// round trip.
    async fn read(
        &mut self,
        session: &mut Session,
        reads: &[RulesRead],
    ) -> Result<Vec<RulesRecord>, Fail> {
        let mut locks = Vec::new();
        let mut selects = Vec::new();
        for (index, read) in reads.iter().enumerate() {
            if let Some((kind, key)) = lock_of(read) {
                locks.push(self.db.lock_key(kind, &key));
            }
            if let Some(select) = self.select(read) {
                selects.push(format!("SELECT {index}::int4 AS i, ({select}) AS r"));
            }
        }
        let mut sql = self.lock_sql(locks);
        if !selects.is_empty() {
            sql.push_str(&selects.join("\nUNION ALL\n"));
        }
        let rows = if sql.is_empty() {
            Vec::new()
        } else {
            session.run(&sql).await?
        };
        let mut found: Vec<Option<Json>> = vec![None; reads.len()];
        for row in rows {
            if row.len() != 2 {
                continue;
            }
            let index: i32 = row.try_get("i")?;
            let value: Option<sqlx::types::Json<Json>> = row.try_get("r")?;
            if let Some(slot) = found.get_mut(index as usize) {
                *slot = value.map(|value| value.0).filter(|value| !value.is_null());
            }
        }
        let mut answers = Vec::with_capacity(reads.len());
        for (read, value) in reads.iter().zip(found) {
            answers.push(self.record(read, value)?);
        }
        Ok(answers)
    }

    /// The statement that takes the locks the transaction doesn't hold yet,
    /// in order, or nothing.
    fn lock_sql(&mut self, keys: Vec<String>) -> String {
        let new: BTreeSet<String> = keys
            .into_iter()
            .filter(|key| !self.locked.contains(key))
            .collect();
        if new.is_empty() {
            return String::new();
        }
        let mut sql = self.db.sql();
        sql.push("SELECT count(pg_advisory_xact_lock(hashtextextended(k, 0))) FROM unnest(");
        let keys: Vec<&str> = new.iter().map(String::as_str).collect();
        sql.text_array(&keys);
        sql.push(") AS k;\n");
        self.locked.extend(new);
        sql.into_string()
    }

    /// The SQL that reads a record as one `jsonb` value, or `None` for a
    /// read that has no record.
    fn select(&self, read: &RulesRead) -> Option<String> {
        let mut sql = self.db.sql();
        match read {
            RulesRead::Run { run_id } | RulesRead::RunAnyTag { run_id } => {
                sql.push(&format!(
                    "COALESCE((SELECT {} FROM workflow.workflow_runs r WHERE r.id = ",
                    sql::run_record_object(false)
                ))
                .text(&run_id.0)
                .push("), (SELECT '{\"swept\": true}'::jsonb FROM workflow.workflow_swept_runs WHERE run_id = ")
                .text(&run_id.0)
                .push("))");
            }
            RulesRead::LastSlot { run_id } => {
                sql.push("SELECT to_jsonb(substr(max(id), 6)::int8) FROM workflow.workflow_events WHERE run_id = ")
                    .text(&run_id.0);
            }
            RulesRead::Step { run_id, step_id } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_steps s WHERE s.step_id = ",
                    sql::step_object(false)
                ))
                .text(&step_id.0)
                .push(" AND s.run_id = ")
                .text(&run_id.0);
            }
            RulesRead::RunPayloads { run_id } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ",
                    sql::run_object(true)
                ))
                .text(&run_id.0);
            }
            RulesRead::StepPayloads { run_id, step_id } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_steps s WHERE s.step_id = ",
                    sql::step_object(true)
                ))
                .text(&step_id.0)
                .push(" AND s.run_id = ")
                .text(&run_id.0);
            }
            RulesRead::HookPayloads { hook_id } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_hooks h WHERE h.hook_id = ",
                    sql::hook_object(true)
                ))
                .text(&hook_id.0);
            }
            RulesRead::Wait {
                run_id,
                correlation_id,
            } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_waits w WHERE w.wait_id = ",
                    sql::wait_object()
                ))
                .text(&format!("{run_id}-{correlation_id}"));
            }
            RulesRead::Hook { hook_id } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_hooks h WHERE h.hook_id = ",
                    sql::hook_object(false)
                ))
                .text(&hook_id.0);
            }
            RulesRead::RunHooks { run_id } => {
                sql.push(&format!(
                    "SELECT COALESCE(jsonb_agg({} ORDER BY h.hook_id), '[]'::jsonb) FROM workflow.workflow_hooks h WHERE h.run_id = ",
                    sql::hook_object(false)
                ))
                .text(&run_id.0);
            }
            RulesRead::Token { token } => {
                sql.push(&format!(
                    "SELECT jsonb_strip_nulls(jsonb_build_object('hookId', hook_id, 'runId', run_id, 'retentionUntil', {})) FROM workflow.workflow_hooks WHERE claims_token AND token = ",
                    codec::millis("token_retention_until")
                ))
                .text(token);
            }
            RulesRead::Disposal { hook_id } => {
                sql.push("SELECT jsonb_build_object('runId', run_id, 'data', encode(payload_cbor, 'base64')) FROM workflow.workflow_events WHERE type = 'hook_disposed' AND correlation_id = ")
                    .text(&hook_id.0)
                    .push(" ORDER BY created_at DESC, id DESC LIMIT 1");
            }
            RulesRead::Resume { run_id, resume_id } => {
                sql.push("SELECT jsonb_strip_nulls(jsonb_build_object('hookId', correlation_id, 'slot', substr(id, 6)::int8, 'payloadDigest', resume_payload_digest)) FROM workflow.workflow_events WHERE type = 'hook_received' AND run_id = ")
                    .text(&run_id.0)
                    .push(" AND resume_id = ")
                    .text(resume_id);
            }
            RulesRead::StartHookRejection { run_id } => {
                sql.push("SELECT jsonb_build_object('token', token, 'conflictingRunId', COALESCE(conflicting_run_id, '')) FROM workflow.workflow_start_hook_admissions WHERE decision = 'rejected' AND run_id = ")
                    .text(&run_id.0);
            }
            RulesRead::EventAt { run_id, slot } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
                    sql::event_object(true)
                ))
                .text(&run_id.0)
                .push(" AND e.id = ")
                .text(&sql::event_id(*slot));
            }
            RulesRead::FindEvent {
                run_id,
                correlation_id,
                event_type,
            } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
                    sql::event_object(true)
                ))
                .text(&run_id.0)
                .push(" AND e.correlation_id = ")
                .text(correlation_id)
                .push(" AND e.type = ")
                .text(event_type.as_str())
                .push(" ORDER BY e.id LIMIT 1");
            }
            RulesRead::CorrelationAfter {
                run_id,
                correlation_id,
                after,
            } => {
                sql.push("SELECT to_jsonb(substr(id, 6)::int8) FROM workflow.workflow_events WHERE run_id = ")
                    .text(&run_id.0)
                    .push(" AND correlation_id = ")
                    .text(correlation_id)
                    .push(" AND id > ")
                    .text(&sql::event_id(*after))
                    .push(" ORDER BY id LIMIT 1");
            }
            RulesRead::Events {
                run_id,
                after,
                before,
            } => {
                sql.push(&format!(
                    "SELECT COALESCE(jsonb_agg({} ORDER BY e.id), '[]'::jsonb) FROM workflow.workflow_events e WHERE e.run_id = ",
                    sql::event_object(true)
                ))
                .text(&run_id.0)
                .push(" AND e.id > ")
                .text(&sql::event_id(*after))
                .push(" AND e.id < ")
                .text(&sql::event_id(*before));
            }
            RulesRead::LockKey { key, .. } => {
                sql.push("SELECT state FROM workflow.workflow_lock_keys WHERE scope = ")
                    .text(&self.db.scope)
                    .push(" AND key = ")
                    .text(key);
            }
            RulesRead::LockCall {
                run_id,
                correlation_id,
            } => {
                sql.push(&format!(
                    "SELECT {} FROM workflow.workflow_lock_calls c WHERE c.run_id = ",
                    sql::lock_call_object()
                ))
                .text(&run_id.0)
                .push(" AND c.correlation_id = ")
                .text(correlation_id);
            }
            RulesRead::RunLockCalls { run_id } => {
                sql.push(&format!(
                    "SELECT COALESCE(jsonb_agg({} ORDER BY c.correlation_id), '[]'::jsonb) FROM workflow.workflow_lock_calls c WHERE c.run_id = ",
                    sql::lock_call_object()
                ))
                .text(&run_id.0);
            }
            RulesRead::RateKey { key } => {
                sql.push("SELECT jsonb_build_object('tatUs', tat_us) FROM workflow.workflow_rate_limits WHERE tat_us IS NOT NULL AND scope = ")
                    .text(&self.db.scope)
                    .push(" AND key = ")
                    .text(key);
            }
            // The World runs no lock ticks.
            RulesRead::LockTick { .. } => return None,
        }
        Some(sql.into_string())
    }

    /// The record a read's value answers.
    fn record(&mut self, read: &RulesRead, value: Option<Json>) -> Result<RulesRecord, Fail> {
        let Some(value) = value else {
            return Ok(match read {
                RulesRead::RunHooks { .. } => RulesRecord::Hooks { hooks: Vec::new() },
                RulesRead::Events { .. } => RulesRecord::Events { events: Vec::new() },
                RulesRead::RunLockCalls { .. } => RulesRecord::LockCalls { calls: Vec::new() },
                _ => RulesRecord::None,
            });
        };
        Ok(match read {
            RulesRead::Run { .. } | RulesRead::RunAnyTag { .. } => {
                if value.get("swept").is_some() {
                    return Ok(RulesRecord::Swept);
                }
                RulesRecord::Run {
                    record: Box::new(sql::run_record(value)?),
                }
            }
            RulesRead::RunPayloads { .. } => RulesRecord::Run {
                record: Box::new(RunRecord {
                    run: sql::run(value)?,
                    event_count: 0,
                    seq_in_band: 0,
                    data_purged: false,
                }),
            },
            RulesRead::LastSlot { .. } | RulesRead::CorrelationAfter { .. } => {
                match value.as_u64().filter(|slot| *slot > 0) {
                    Some(slot) => RulesRecord::Slot { slot },
                    None => RulesRecord::None,
                }
            }
            RulesRead::Step { .. } | RulesRead::StepPayloads { .. } => RulesRecord::Step {
                step: Box::new(sql::step(value)?),
            },
            RulesRead::Wait { .. } => RulesRecord::Wait {
                wait: sql::wait(value)?,
            },
            RulesRead::Hook { .. } | RulesRead::HookPayloads { .. } => {
                let hook = sql::hook(value)?;
                self.hook_runs
                    .insert(hook.hook_id.0.clone(), hook.run_id.0.clone());
                RulesRecord::Hook {
                    hook: Box::new(hook),
                }
            }
            RulesRead::RunHooks { .. } => {
                let hooks = array(value)
                    .into_iter()
                    .map(sql::hook)
                    .collect::<Result<Vec<Hook>, String>>()?;
                for hook in &hooks {
                    self.hook_runs
                        .insert(hook.hook_id.0.clone(), hook.run_id.0.clone());
                }
                RulesRecord::Hooks { hooks }
            }
            RulesRead::Token { .. } => RulesRecord::Token {
                owner: codec::from_json::<TokenOwner>(value, "token owner")?,
            },
            RulesRead::Disposal { .. } => {
                let run_id = value
                    .get("runId")
                    .and_then(Json::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let mut data =
                    serde_json::json!({ "data": value.get("data").cloned().unwrap_or(Json::Null) });
                codec::cbor_field(&mut data, "data")?;
                let force_claimed_by = data
                    .get("data")
                    .and_then(|data| data.get("forceClaimedBy"))
                    .cloned()
                    .map(|by| codec::from_json(by, "hook disposal"))
                    .transpose()?;
                RulesRecord::Disposal {
                    disposal: HookDisposal {
                        run_id: workflow_sdk_rs_protocol::ids::RunId(run_id),
                        force_claimed_by,
                    },
                }
            }
            RulesRead::Resume { .. } => RulesRecord::Resume {
                resume: codec::from_json::<HookResume>(value, "hook resume")?,
            },
            RulesRead::StartHookRejection { .. } => RulesRecord::StartHookRejection {
                rejection: codec::from_json::<StartHookRejection>(value, "start hook rejection")?,
            },
            RulesRead::EventAt { .. } | RulesRead::FindEvent { .. } => RulesRecord::Event {
                event: Box::new(sql::event(value)?),
            },
            RulesRead::Events { .. } => RulesRecord::Events {
                events: array(value)
                    .into_iter()
                    .map(sql::event)
                    .collect::<Result<Vec<Event>, String>>()?,
            },
            RulesRead::LockKey { .. } => RulesRecord::LockKey {
                state: sql::lock_state(value)?,
            },
            RulesRead::LockCall { .. } => RulesRecord::LockCall {
                call: sql::lock_call(value)?,
            },
            RulesRead::RunLockCalls { .. } => RulesRecord::LockCalls {
                calls: array(value)
                    .into_iter()
                    .map(sql::lock_call)
                    .collect::<Result<Vec<_>, String>>()?,
            },
            RulesRead::RateKey { .. } => RulesRecord::RateKey {
                state: codec::from_json(value, "rate limit key")?,
            },
            RulesRead::LockTick { .. } => RulesRecord::None,
        })
    }

    /// Writes a decision: the locks of what it writes, the scrubbed payloads
    /// of a purge, then its events and its writes in order. Returns the SQL
    /// text that commits it.
    async fn commit(
        &mut self,
        session: &mut Session,
        decision: &StoreCommit,
    ) -> Result<String, Fail> {
        let mut locks = Vec::new();
        for event in &decision.events {
            locks.push(self.db.lock_key('r', &event.run_id.0));
        }
        for write in &decision.writes {
            for (kind, key) in self.write_locks(write) {
                locks.push(self.db.lock_key(kind, &key));
            }
        }
        let lock_sql = self.lock_sql(locks);
        // A purge scrubs the payloads of the run's stored events, which are
        // CBOR, so it reads them first.
        let purged: Vec<&str> = decision
            .writes
            .iter()
            .filter_map(|write| match write {
                RulesWrite::PurgeRun { run_id, .. } => Some(run_id.0.as_str()),
                _ => None,
            })
            .collect();
        let late: Vec<(&str, String)> = decision
            .writes
            .iter()
            .filter_map(|write| match write {
                RulesWrite::PurgeStepWrite { run_id, slot, .. } => {
                    Some((run_id.0.as_str(), sql::event_id(*slot)))
                }
                _ => None,
            })
            .collect();
        let mut sql = self.db.sql();
        if !purged.is_empty() || !late.is_empty() {
            let mut select = self.db.sql();
            select.push_raw(&lock_sql);
            select.push("SELECT run_id, id, type, payload_cbor FROM workflow.workflow_events WHERE payload_cbor IS NOT NULL AND (run_id = ANY(");
            select.text_array(&purged);
            select.push(")");
            for (run_id, id) in &late {
                select
                    .push(" OR (run_id = ")
                    .text(run_id)
                    .push(" AND id = ")
                    .text(id)
                    .push(")");
            }
            select.push(")");
            let rows = session.run(select.as_str()).await?;
            for row in rows {
                if row.len() != 4 {
                    continue;
                }
                let run_id: String = row.try_get(0)?;
                let id: String = row.try_get(1)?;
                let event_type: String = row.try_get(2)?;
                let data: Vec<u8> = row.try_get(3)?;
                if let Some(scrubbed) = super::retention::scrub_event_data(&event_type, &data) {
                    sql.push("UPDATE workflow.workflow_events SET payload_cbor = ")
                        .opt_bytes(scrubbed.as_deref())
                        .push(" WHERE run_id = ")
                        .text(&run_id)
                        .push(" AND id = ")
                        .text(&id)
                        .push(";\n");
                }
            }
        } else {
            sql.push_raw(&lock_sql);
        }
        let mut digests: HashMap<(String, String), Option<String>> = HashMap::new();
        for write in &decision.writes {
            if let RulesWrite::PutResume { run_id, resume, .. } = write {
                digests.insert(
                    (run_id.0.clone(), sql::event_id(resume.slot)),
                    resume.payload_digest.clone(),
                );
            }
        }
        let scrubbed_runs: BTreeSet<&str> = purged.iter().copied().collect();
        let late_ids: BTreeSet<(&str, &str)> = late
            .iter()
            .map(|(run_id, id)| (*run_id, id.as_str()))
            .collect();
        for event in &decision.events {
            let id = event.event_id.to_string();
            let digest = digests.remove(&(event.run_id.0.clone(), id.clone()));
            let mut data = event_data(&event.kind);
            if scrubbed_runs.contains(event.run_id.0.as_str())
                || late_ids.contains(&(event.run_id.0.as_str(), id.as_str()))
            {
                data = data.and_then(|data| {
                    super::retention::scrub_event_data(event.kind.event_type().as_str(), &data)
                        .unwrap_or(Some(data))
                });
            }
            insert_event(
                &mut sql,
                event,
                data.as_deref(),
                digest.flatten().as_deref(),
            );
        }
        let mut tokens = self.db.sql();
        for write in &decision.writes {
            self.write(&mut sql, &mut tokens, write);
        }
        for ((run_id, id), digest) in digests {
            sql.push("UPDATE workflow.workflow_events SET resume_payload_digest = ")
                .opt_text(digest.as_deref())
                .push(" WHERE run_id = ")
                .text(&run_id)
                .push(" AND id = ")
                .text(&id)
                .push(";\n");
        }
        sql.push_raw(tokens.as_str());
        announce(&mut sql, decision);
        Ok(sql.into_string())
    }

    /// The locks a write takes: those of the records it writes.
    fn write_locks(&self, write: &RulesWrite) -> Vec<(char, String)> {
        match write {
            RulesWrite::PutRun { record } => vec![('r', record.run.run_id.0.clone())],
            RulesWrite::PutStep { step } => vec![('r', step.run_id.0.clone())],
            RulesWrite::PutWait { wait, .. } => vec![('r', wait.run_id.0.clone())],
            RulesWrite::DeleteRunWaits { run_id }
            | RulesWrite::PutResume { run_id, .. }
            | RulesWrite::PutStartHookRejection { run_id, .. }
            | RulesWrite::PurgeRun { run_id, .. }
            | RulesWrite::PurgeStepWrite { run_id, .. }
            | RulesWrite::DeleteRun { run_id } => vec![('r', run_id.0.clone())],
            RulesWrite::PutHook { hook } => {
                vec![('h', hook.hook_id.0.clone()), ('r', hook.run_id.0.clone())]
            }
            RulesWrite::DeleteHook { hook_id } => {
                let mut locks = vec![('h', hook_id.0.clone())];
                if let Some(run_id) = self.hook_runs.get(&hook_id.0) {
                    locks.push(('r', run_id.clone()));
                }
                locks
            }
            RulesWrite::PutDisposal { hook_id, disposal } => {
                vec![('h', hook_id.0.clone()), ('r', disposal.run_id.0.clone())]
            }
            RulesWrite::PutToken { token, .. } | RulesWrite::DeleteToken { token } => {
                vec![('t', token.clone())]
            }
            RulesWrite::PutLockKey { key, .. } => vec![('l', key.clone())],
            RulesWrite::PutLockCall { call } => vec![('r', call.run_id.0.clone())],
            RulesWrite::PutRateKey { key, .. } => vec![('q', key.clone())],
            RulesWrite::PutLockTick { .. } => Vec::new(),
        }
    }

    /// Appends the statements of one write. Token writes go to `tokens`,
    /// which follow the rest, since they update hook rows other writes of
    /// the decision may insert.
    fn write(&self, sql: &mut Sql, tokens: &mut Sql, write: &RulesWrite) {
        let scope = self.db.scope.as_str();
        match write {
            RulesWrite::PutRun { record } => {
                let run = &record.run;
                sql.push("INSERT INTO workflow.workflow_runs (id, deployment_id, status, name, spec_version, execution_context_cbor, input_cbor, output_cbor, error_cbor, error_code, attributes, encryption_public_key, job_prefix, app_prefix, start_hook_cbor, created_at, updated_at, completed_at, started_at, expired_at) VALUES (")
                    .text(&run.run_id.0)
                    .push(", ")
                    .text(&run.deployment_id)
                    .push(", ")
                    .text(errors::status_name(run.status))
                    .push(", ")
                    .text(&run.workflow_name)
                    .push(", ")
                    .text(&run.spec_version.to_string())
                    .push(", ")
                    .opt_bytes(
                        (!run.execution_context.is_empty())
                            .then(|| {
                                codec::encode(&crate::wire::cbor_x::from_json(
                                    serde_json::to_value(&run.execution_context)
                                        .unwrap_or_default(),
                                ))
                            })
                            .as_deref(),
                    )
                    .push(", ")
                    .opt_bytes(codec::opt_payload(run.input.as_ref()).as_deref())
                    .push(", ")
                    .opt_bytes(codec::opt_payload(run.output.as_ref()).as_deref())
                    .push(", ")
                    .opt_bytes(codec::opt_payload(run.error.as_ref()).as_deref())
                    .push(", ")
                    .text_or_null(&run.error_code)
                    .push(", ")
                    .json(&serde_json::to_value(&run.attributes).unwrap_or_default())
                    .push(", ")
                    .text_or_null(&run.encryption_public_key)
                    .push(", ")
                    .text(&self.db.job_prefix)
                    .push(", ")
                    .text(scope)
                    .push(", ")
                    .opt_bytes(
                        run.start_hook
                            .as_ref()
                            .map(codec::to_cbor_x)
                            .as_deref(),
                    )
                    .push(", ")
                    .time(run.created_at.0)
                    .push(", ")
                    .time(run.updated_at.0)
                    .push(", ")
                    .opt_time(run.completed_at.map(|at| at.0))
                    .push(", ")
                    .opt_time(run.started_at.map(|at| at.0))
                    .push(", ")
                    .opt_time(run.expired_at.map(|at| at.0))
                    .push(") ON CONFLICT (id) DO UPDATE SET deployment_id = EXCLUDED.deployment_id, status = EXCLUDED.status, name = EXCLUDED.name, spec_version = EXCLUDED.spec_version, execution_context_cbor = COALESCE(EXCLUDED.execution_context_cbor, workflow_runs.execution_context_cbor), input_cbor = COALESCE(EXCLUDED.input_cbor, workflow_runs.input_cbor), output_cbor = COALESCE(EXCLUDED.output_cbor, workflow_runs.output_cbor), error_cbor = COALESCE(EXCLUDED.error_cbor, workflow_runs.error_cbor), error_code = EXCLUDED.error_code, attributes = EXCLUDED.attributes, encryption_public_key = EXCLUDED.encryption_public_key, start_hook_cbor = EXCLUDED.start_hook_cbor, created_at = EXCLUDED.created_at, updated_at = EXCLUDED.updated_at, completed_at = EXCLUDED.completed_at, started_at = EXCLUDED.started_at, expired_at = EXCLUDED.expired_at;\n");
                sql.push(
                    "INSERT INTO workflow.workflow_event_slots (run_id, seq_in_band) VALUES (",
                )
                .text(&run.run_id.0)
                .push(", ")
                .int(record.seq_in_band.min(i32::MAX as u64))
                .push(") ON CONFLICT (run_id) DO UPDATE SET seq_in_band = EXCLUDED.seq_in_band;\n");
            }
            RulesWrite::PutStep { step } => {
                sql.push("INSERT INTO workflow.workflow_steps (run_id, step_id, step_name, status, input_cbor, output_cbor, error_cbor, attempt, started_at, completed_at, created_at, updated_at, retry_after, spec_version) VALUES (")
                    .text(&step.run_id.0)
                    .push(", ")
                    .text(&step.step_id.0)
                    .push(", ")
                    .text(&step.step_name)
                    .push(", ")
                    .text(errors::status_name(step.status))
                    .push(", ")
                    .opt_bytes(codec::opt_payload(step.input.as_ref()).as_deref())
                    .push(", ")
                    .opt_bytes(codec::opt_payload(step.output.as_ref()).as_deref())
                    .push(", ")
                    .opt_bytes(codec::opt_payload(step.error.as_ref()).as_deref())
                    .push(", ")
                    .int(step.attempt)
                    .push(", ")
                    .opt_time(step.started_at.map(|at| at.0))
                    .push(", ")
                    .opt_time(step.completed_at.map(|at| at.0))
                    .push(", ")
                    .time(step.created_at.0)
                    .push(", ")
                    .time(step.updated_at.0)
                    .push(", ")
                    .opt_time(step.retry_after.map(|at| at.0))
                    .push(", ")
                    .int(step.spec_version)
                    .push(") ON CONFLICT (step_id) DO UPDATE SET run_id = EXCLUDED.run_id, step_name = EXCLUDED.step_name, status = EXCLUDED.status, input_cbor = COALESCE(EXCLUDED.input_cbor, workflow_steps.input_cbor), output_cbor = COALESCE(EXCLUDED.output_cbor, workflow_steps.output_cbor), error_cbor = COALESCE(EXCLUDED.error_cbor, workflow_steps.error_cbor), attempt = EXCLUDED.attempt, started_at = EXCLUDED.started_at, completed_at = EXCLUDED.completed_at, created_at = EXCLUDED.created_at, updated_at = EXCLUDED.updated_at, retry_after = EXCLUDED.retry_after, spec_version = EXCLUDED.spec_version;\n");
            }
            RulesWrite::PutWait { wait, .. } => {
                sql.push("INSERT INTO workflow.workflow_waits (wait_id, run_id, status, resume_at, completed_at, created_at, updated_at, spec_version) VALUES (")
                    .text(&wait.wait_id)
                    .push(", ")
                    .text(&wait.run_id.0)
                    .push(", ")
                    .text(match wait.status {
                        workflow_sdk_rs_protocol::status::WaitStatus::Waiting => "waiting",
                        workflow_sdk_rs_protocol::status::WaitStatus::Completed => "completed",
                    })
                    .push(", ")
                    .opt_time(wait.resume_at.map(|at| at.0))
                    .push(", ")
                    .opt_time(wait.completed_at.map(|at| at.0))
                    .push(", ")
                    .time(wait.created_at.0)
                    .push(", ")
                    .time(wait.updated_at.0)
                    .push(", ")
                    .int(wait.spec_version)
                    .push(") ON CONFLICT (wait_id) DO UPDATE SET run_id = EXCLUDED.run_id, status = EXCLUDED.status, resume_at = EXCLUDED.resume_at, completed_at = EXCLUDED.completed_at, created_at = EXCLUDED.created_at, updated_at = EXCLUDED.updated_at, spec_version = EXCLUDED.spec_version;\n");
            }
            RulesWrite::DeleteRunWaits { run_id } => {
                sql.push("DELETE FROM workflow.workflow_waits WHERE run_id = ")
                    .text(&run_id.0)
                    .push(";\n");
            }
            RulesWrite::PutHook { hook } => {
                sql.push("INSERT INTO workflow.workflow_hooks (run_id, hook_id, token, owner_id, project_id, environment, created_at, token_retention_until, metadata_cbor, spec_version, is_webhook, is_system, resume_context, claimed_from) VALUES (")
                    .text(&hook.run_id.0)
                    .push(", ")
                    .text(&hook.hook_id.0)
                    .push(", ")
                    .text(&hook.token)
                    .push(", '', '', '', ")
                    .time(hook.created_at.0)
                    .push(", ")
                    .opt_time(hook.token_retention_until.map(|at| at.0))
                    .push(", ")
                    .opt_bytes(codec::opt_payload(hook.metadata.as_ref()).as_deref())
                    .push(", ")
                    .int(hook.spec_version)
                    .push(", ")
                    .bool(hook.is_webhook)
                    .push(", ")
                    .bool(hook.is_system)
                    .push(", ")
                    .bytes(&codec::to_cbor_x(&hook.resume_context))
                    .push(", ")
                    .opt_bytes(
                        hook.claimed_from
                            .as_ref()
                            .map(codec::to_cbor_x)
                            .as_deref(),
                    )
                    .push(") ON CONFLICT (hook_id) DO UPDATE SET run_id = EXCLUDED.run_id, token = EXCLUDED.token, created_at = EXCLUDED.created_at, token_retention_until = EXCLUDED.token_retention_until, metadata_cbor = COALESCE(EXCLUDED.metadata_cbor, workflow_hooks.metadata_cbor), spec_version = EXCLUDED.spec_version, is_webhook = EXCLUDED.is_webhook, is_system = EXCLUDED.is_system, resume_context = EXCLUDED.resume_context, claimed_from = EXCLUDED.claimed_from;\n");
            }
            RulesWrite::DeleteHook { hook_id } => {
                sql.push("DELETE FROM workflow.workflow_hooks WHERE hook_id = ")
                    .text(&hook_id.0)
                    .push(";\n");
            }
            RulesWrite::PutToken { token, owner } => {
                tokens
                    .push("UPDATE workflow.workflow_hooks SET claims_token = false WHERE claims_token AND token = ")
                    .text(token)
                    .push(" AND hook_id <> ")
                    .text(&owner.hook_id.0)
                    .push(";\nUPDATE workflow.workflow_hooks SET claims_token = true, token_retention_until = ")
                    .opt_time(owner.retention_until.map(|at| at.0))
                    .push(" WHERE hook_id = ")
                    .text(&owner.hook_id.0)
                    .push(";\n");
            }
            RulesWrite::DeleteToken { token } => {
                tokens
                    .push("UPDATE workflow.workflow_hooks SET claims_token = false WHERE claims_token AND token = ")
                    .text(token)
                    .push(";\n");
            }
            // A disposal is its hook's hook_disposed event, which the
            // decision appends.
            RulesWrite::PutDisposal { .. } => {}
            // A resume is its hook_received event, which records its
            // digest.
            RulesWrite::PutResume { .. } => {}
            RulesWrite::PutStartHookRejection { run_id, rejection } => {
                sql.push("INSERT INTO workflow.workflow_start_hook_admissions (run_id, token, decision, conflicting_run_id) VALUES (")
                    .text(&run_id.0)
                    .push(", ")
                    .text(&rejection.token)
                    .push(", 'rejected', ")
                    .text(&rejection.conflicting_run_id.0)
                    .push(") ON CONFLICT (run_id) DO UPDATE SET token = EXCLUDED.token, decision = EXCLUDED.decision, conflicting_run_id = EXCLUDED.conflicting_run_id;\n");
            }
            RulesWrite::PutLockKey { key, state, .. } => {
                sql.push("INSERT INTO workflow.workflow_lock_keys (scope, key, state) VALUES (")
                    .text(scope)
                    .push(", ")
                    .text(key)
                    .push(", ")
                    .json(&sql::lock_state_json(state))
                    .push(") ON CONFLICT (scope, key) DO UPDATE SET state = EXCLUDED.state;\n");
            }
            RulesWrite::PutLockCall { call } => {
                let closed = call.closed.as_ref();
                sql.push("INSERT INTO workflow.workflow_lock_calls (run_id, correlation_id, scope, key, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms) VALUES (")
                    .text(&call.run_id.0)
                    .push(", ")
                    .text(&call.correlation_id)
                    .push(", ")
                    .text(scope)
                    .push(", ")
                    .text(&call.key)
                    .push(", ")
                    .int(call.concurrency)
                    .push(", ")
                    .int(call.lease_ttl_ms)
                    .push(", ")
                    .opt_text(closed.map(|closed| closed.reason.as_str()))
                    .push(", ")
                    .opt_int(closed.and_then(|closed| closed.fencing_token))
                    .push(", ")
                    .opt_int(closed.map(|closed| closed.closed_at_ms))
                    .push(") ON CONFLICT (run_id, correlation_id) DO UPDATE SET scope = EXCLUDED.scope, key = EXCLUDED.key, concurrency = EXCLUDED.concurrency, lease_ttl_ms = EXCLUDED.lease_ttl_ms, closed_reason = EXCLUDED.closed_reason, fencing_token = EXCLUDED.fencing_token, closed_at_ms = EXCLUDED.closed_at_ms;\n");
            }
            RulesWrite::PutRateKey { key, state } => {
                sql.push("INSERT INTO workflow.workflow_rate_limits (scope, key, tat_us) VALUES (")
                    .text(scope)
                    .push(", ")
                    .text(key)
                    .push(", ")
                    .int(state.tat_us)
                    .push(") ON CONFLICT (scope, key) DO UPDATE SET tat_us = EXCLUDED.tat_us;\n");
            }
            RulesWrite::PurgeRun { run_id, .. } => {
                super::retention::purge_run_sql(sql, &run_id.0);
            }
            RulesWrite::PurgeStepWrite {
                run_id, step_id, ..
            } => {
                sql.push("UPDATE workflow.workflow_steps SET output_cbor = NULL, error_cbor = NULL WHERE run_id = ")
                    .text(&run_id.0)
                    .push(" AND step_id = ")
                    .text(&step_id.0)
                    .push(";\n");
            }
            RulesWrite::DeleteRun { run_id } => {
                super::retention::delete_run_sql(sql, &run_id.0);
            }
            RulesWrite::PutLockTick { .. } => {}
        }
    }
}

/// The event types whose write leaves a run something to deliver, as
/// world-postgres marks them: the run's `wake_pending` is set in their
/// transaction, so startup recovery doesn't treat the run as parked.
const WAKING_EVENTS: [EventType; 6] = [
    EventType::RunStarted,
    EventType::StepCompleted,
    EventType::StepFailed,
    EventType::WaitCompleted,
    EventType::HookReceived,
    EventType::HookDisposed,
];

/// Appends what a decision's commit announces and marks: `wake_pending` on
/// the runs its events wake, a `NOTIFY` on
/// [`RUN_EVENTS_TOPIC`](super::notify::RUN_EVENTS_TOPIC) for each run of
/// spec 9 or later it writes events of, and one on
/// [`RUN_STATUS_TOPIC`](super::notify::RUN_STATUS_TOPIC) for each run it
/// ends. Postgres delivers a transaction's notifications once it commits.
fn announce(sql: &mut Sql, decision: &StoreCommit) {
    let mut woken = BTreeSet::new();
    let mut written = BTreeSet::new();
    for event in &decision.events {
        if WAKING_EVENTS.contains(&event.kind.event_type()) {
            woken.insert(event.run_id.0.as_str());
        }
        if event.spec_version >= 9 {
            written.insert(event.run_id.0.as_str());
        }
    }
    for run_id in woken {
        sql.push("UPDATE workflow.workflow_runs SET wake_pending = true WHERE id = ")
            .text(run_id)
            .push(" AND wake_pending IS NOT TRUE;\n");
    }
    for run_id in written {
        sql.push(&format!("NOTIFY {}, ", super::notify::RUN_EVENTS_TOPIC))
            .text(run_id)
            .push(";\n");
    }
    let ended: BTreeSet<&str> = decision
        .writes
        .iter()
        .filter_map(|write| match write {
            RulesWrite::PutRun { record } if record.run.status.is_terminal() => {
                Some(record.run.run_id.0.as_str())
            }
            _ => None,
        })
        .collect();
    for run_id in ended {
        sql.push(&format!("NOTIFY {}, ", super::notify::RUN_STATUS_TOPIC))
            .text(run_id)
            .push(";\n");
    }
}

/// The lock a read takes: the kind and key of the record it reads.
fn lock_of(read: &RulesRead) -> Option<(char, String)> {
    Some(match read {
        RulesRead::Run { run_id }
        | RulesRead::RunAnyTag { run_id }
        | RulesRead::LastSlot { run_id }
        | RulesRead::Step { run_id, .. }
        | RulesRead::Wait { run_id, .. }
        | RulesRead::RunHooks { run_id }
        | RulesRead::Resume { run_id, .. }
        | RulesRead::StartHookRejection { run_id }
        | RulesRead::EventAt { run_id, .. }
        | RulesRead::FindEvent { run_id, .. }
        | RulesRead::CorrelationAfter { run_id, .. }
        | RulesRead::Events { run_id, .. }
        | RulesRead::LockCall { run_id, .. }
        | RulesRead::RunLockCalls { run_id } => ('r', run_id.0.clone()),
        RulesRead::Hook { hook_id } | RulesRead::Disposal { hook_id } => ('h', hook_id.0.clone()),
        // Payloads are read for an answer, in a transaction that already
        // holds the locks of what it wrote.
        RulesRead::RunPayloads { .. }
        | RulesRead::StepPayloads { .. }
        | RulesRead::HookPayloads { .. } => return None,
        RulesRead::Token { token } => ('t', token.clone()),
        RulesRead::LockKey { key, .. } => ('l', key.clone()),
        RulesRead::RateKey { key } => ('q', key.clone()),
        RulesRead::LockTick { .. } => return None,
    })
}

/// The items of a `jsonb` array.
fn array(value: Json) -> Vec<Json> {
    match value {
        Json::Array(items) => items,
        _ => Vec::new(),
    }
}

/// An event's data as world-postgres's `payload_cbor` holds it: the SDK's
/// `eventData`, or `None` for an event without data.
pub(super) fn event_data(kind: &EventKind) -> Option<Vec<u8>> {
    let serialized = ciborium::value::Value::serialized(kind).ok()?;
    let data = crate::wire::cbor_x::field(&serialized, "data")?.clone();
    if data.is_null() {
        return None;
    }
    Some(codec::encode(&codec::sdk_value(data, None)))
}

/// Appends the insert of an event.
fn insert_event(sql: &mut Sql, event: &Event, data: Option<&[u8]>, digest: Option<&str>) {
    sql.push("INSERT INTO workflow.workflow_events (id, type, correlation_id, created_at, run_id, payload_cbor, spec_version, resume_id, resume_payload_digest, consumed_through) VALUES (")
        .text(&event.event_id.to_string())
        .push(", ")
        .text(event.kind.event_type().as_str())
        .push(", ")
        .text_or_null(&event.correlation_id)
        .push(", ")
        .time(event.created_at.0)
        .push(", ")
        .text(&event.run_id.0)
        .push(", ")
        .opt_bytes(data)
        .push(", ")
        .int(event.spec_version)
        .push(", ")
        .opt_text(event.resume_id.as_deref())
        .push(", ")
        .opt_text(digest)
        .push(", ")
        .opt_int(event.consumed_through.map(|through| through.min(i32::MAX as u64)))
        .push(");\n");
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
