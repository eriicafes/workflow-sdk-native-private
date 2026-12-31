//! The transactions of calls that are cancelled: none stays open on a
//! connection that goes back to the pool.

use std::time::Duration;

use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool, Row};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::queue::{QueueInput, QueueOptions, QueuePayload};
use workflow_sdk_rs_protocol::world::WorldCall;

use super::Session;
use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::queries::{Queries, pool_options};
use crate::worlds::postgres::testing::{database_url, schema};
use crate::worlds::postgres::{Config, PostgresWorld};

/// A call cancelled while its first statement waits leaves nothing on its
/// connection: a message queued on it next is stored, whatever a later call
/// rolls back, and the run's lock is free.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_queued_after_a_cancelled_call_is_kept() {
    let Some(url) = database_url() else {
        return;
    };
    let config = Config {
        connection_string: Some(url.clone()),
        // Its LISTEN connection, and one for the calls.
        max_pool_size: Some(2),
        schema: Some(schema("cancel")),
        graphile_schema: Some(schema("cancel_jobs")),
        skip_workers: true,
        ..Config::default()
    };
    let world = PostgresWorld::connect(Settings::new(config).unwrap())
        .await
        .unwrap();
    let config = world.config();
    let (schema, jobs) = (config.schema.clone(), config.graphile_schema.clone());
    let mut other = PgConnection::connect(&url).await.unwrap();
    let pid = backend(world.pool()).await;

    let run = format!("wrun_{}", crate::client::ulid());
    let key = format!("{schema}:r:{run}");
    lock(&mut other, &key).await;
    let call = crate::worlds::call(&world, event(&run, "run_created"));
    cancel_while_waiting(call, &mut other, pid).await;
    unlock(&mut other, &key).await;

    let message = json!({ "runId": run });
    let input = QueueInput {
        queue_name: "__wkf_workflow_w".into(),
        message: serde_json::from_value::<QueuePayload>(message).unwrap(),
        opts: QueueOptions::default(),
    };
    world.jobs().queue(input, None).await.unwrap();
    // A call the rules refuse, which rolls its transaction back.
    let refused = crate::worlds::call(&world, event(&run, "step_started")).await;
    refused.unwrap_err();

    let stored: i64 = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM \"{jobs}\"._private_jobs"
    )))
    .fetch_one(&mut other)
    .await
    .unwrap()
    .get(0);
    assert_eq!(stored, 1, "the queued message was lost");
    assert!(released(&mut other, pid).await, "a transaction stayed open");

    world.pool().close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA \"{schema}\" CASCADE; DROP SCHEMA \"{jobs}\" CASCADE"
    )))
    .execute(&mut other)
    .await
    .unwrap();
}

/// A transaction dropped at any point ends, on a connection taken with a
/// ping, as from a pool an app made, or without one.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_transaction_does_not_stay_open() {
    let Some(url) = database_url() else {
        return;
    };
    let mut other = PgConnection::connect(&url).await.unwrap();
    let key = schema("dropped");
    let wait = format!("SELECT pg_advisory_xact_lock(hashtextextended('{key}', 0))");
    let mut left_open = Vec::new();
    let held = format!("SELECT pg_advisory_xact_lock(hashtextextended('{key}_held', 0))");
    let cases = ["begin", "between", "statement", "commit", "failing commit"];
    let pools = [PgPoolOptions::new, pool_options];
    for (case, options) in cases
        .iter()
        .flat_map(|case| pools.map(|pool| (*case, pool)))
    {
        let pool = options().max_connections(1).connect(&url).await.unwrap();
        let queries = Queries::new(pool.clone(), true);
        let pid = backend(&pool).await;
        lock(&mut other, &key).await;
        let mut session = Session::new(&queries);
        if case != "begin" {
            session.run(&held).await.unwrap();
        }
        match case {
            "between" => drop(session),
            "begin" | "statement" => {
                let wait = &wait;
                let call = async move { session.run(wait).await };
                cancel_while_waiting(call, &mut other, pid).await;
            }
            "commit" => cancel_while_waiting(session.commit(&wait), &mut other, pid).await,
            _ => {
                let failing = format!("{wait}; SELECT 1 / 0");
                cancel_while_waiting(session.commit(&failing), &mut other, pid).await;
            }
        }
        unlock(&mut other, &key).await;
        // The pool serves its next caller, outside of any transaction.
        for _ in 0..2 {
            let served = sqlx::query("SELECT pg_backend_pid()").fetch_one(&pool);
            served
                .await
                .unwrap_or_else(|error| panic!("{case}: {error}"));
        }
        if !released(&mut other, pid).await {
            left_open.push(case);
        }
        pool.close().await;
    }
    assert!(left_open.is_empty(), "left open: {left_open:?}");
}

/// Transactions that end by themselves keep their connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_finished_transaction_keeps_its_connection() {
    let Some(url) = database_url() else {
        return;
    };
    let options = PgPoolOptions::new().max_connections(1);
    let pool = options.connect(&url).await.unwrap();
    let pid = backend(&pool).await;
    let queries = Queries::new(pool.clone(), true);
    let session = || Session::new(&queries);
    drop(session());
    session().commit("SELECT 1").await.unwrap();
    session().finish("SELECT 1", false).await.unwrap();
    session().commit("SELECT 1 / 0").await.unwrap_err();
    session().abort().await;
    let mut open = session();
    open.run("SELECT 1").await.unwrap();
    open.abort().await;
    assert_eq!(backend(&pool).await, pid);
    pool.close().await;
}

/// The call that writes an event of `run`.
fn event(run: &str, event_type: &str) -> WorldCall {
    let event = match event_type {
        "run_created" => json!({
            "eventType": event_type, "specVersion": 9,
            "data": {"deploymentId": "d", "workflowName": "w", "input": "AQID"},
        }),
        _ => json!({"eventType": event_type, "specVersion": 9, "correlationId": "step_1"}),
    };
    serde_json::from_value(json!({
        "method": "events.create",
        "input": {"runId": RunId(run.into()), "event": event, "options": {}},
    }))
    .unwrap()
}

/// The server process of the pool's one connection.
async fn backend(pool: &PgPool) -> i32 {
    let row = sqlx::query("SELECT pg_backend_pid()").fetch_one(pool);
    row.await.unwrap().get(0)
}

async fn lock(conn: &mut PgConnection, key: &str) {
    let sql = "SELECT pg_advisory_lock(hashtextextended($1, 0))";
    sqlx::query(sql).bind(key).execute(conn).await.unwrap();
}

async fn unlock(conn: &mut PgConnection, key: &str) {
    let sql = "SELECT pg_advisory_unlock(hashtextextended($1, 0))";
    sqlx::query(sql).bind(key).execute(conn).await.unwrap();
}

/// Drops `call` once the server process `pid` waits for a lock in it.
async fn cancel_while_waiting(
    call: impl Future<Output: std::fmt::Debug>,
    conn: &mut PgConnection,
    pid: i32,
) {
    let waiting = until(
        conn,
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
        pid,
    );
    tokio::select! {
        result = call => panic!("the call didn't wait: {result:?}"),
        waiting = waiting => assert!(waiting, "the call never waited"),
    }
}

/// Whether the server process `pid` has no transaction open, and with it no
/// lock.
async fn released(conn: &mut PgConnection, pid: i32) -> bool {
    until(
        conn,
        "SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state LIKE 'idle in transaction%')
            AND NOT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory')",
        pid,
    )
    .await
}

/// Whether a condition on a server process holds within a few seconds.
async fn until(conn: &mut PgConnection, sql: &'static str, pid: i32) -> bool {
    for _ in 0..200 {
        let row = sqlx::query(sql).bind(pid).fetch_one(&mut *conn).await;
        if row.unwrap().get(0) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}
