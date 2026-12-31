//! The World's queries without named prepared statements and on lost
//! connections, and the retention sweep's ticks.

use sqlx::{Connection, Row};
use time::{Duration, OffsetDateTime};

use super::{PING_AFTER_IDLE, is_lost};
use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::store::Session;
use crate::worlds::postgres::testing::{database_url, schema};
use crate::worlds::postgres::world::next_sweep;
use crate::worlds::postgres::{Config, PostgresWorld};

/// A World without workers whose pool has one connection, beside the one that
/// listens.
async fn world(name: &str, prepared_statements: bool) -> Option<PostgresWorld> {
    let url = database_url()?;
    let config = Config {
        connection_string: Some(url.clone()),
        direct_connection_string: Some(url),
        max_pool_size: Some(1),
        prepared_statements: Some(prepared_statements),
        schema: Some(schema(name)),
        graphile_schema: Some(schema("graphile")),
        skip_workers: true,
        ..Config::default()
    };
    Some(
        PostgresWorld::connect(Settings::new(config).unwrap())
            .await
            .unwrap(),
    )
}

async fn drop_world(world: PostgresWorld) {
    let config = world.config();
    for schema in [&config.schema, &config.graphile_schema] {
        let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
        )))
        .execute(world.pool())
        .await;
    }
    world.close().await;
}

/// Without prepared statements a query runs in a transaction of its own, and
/// leaves no named statement on its connection.
#[tokio::test(flavor = "multi_thread")]
async fn queries_without_prepared_statements_run_in_a_transaction() {
    for prepared in [true, false] {
        let Some(world) = world("prepared", prepared).await else {
            return;
        };
        world
            .queries()
            .fetch_one(sqlx::query("SELECT $1::int").bind(1))
            .await
            .unwrap();
        // Postgres refuses a cursor outside a transaction block.
        let cursor = sqlx::query("DECLARE one CURSOR FOR SELECT 1");
        assert_eq!(world.queries().fetch_all(cursor).await.is_err(), prepared);
        let named = sqlx::raw_sql("SELECT count(*) FROM pg_prepared_statements WHERE name <> ''")
            .fetch_one(world.pool())
            .await
            .unwrap();
        assert_eq!(named.get::<i64, _>(0) > 0, prepared);
        drop_world(world).await;
    }
}

/// A connection the server closed since its last use fails no query that
/// takes it, pinged or not.
#[tokio::test(flavor = "multi_thread")]
async fn queries_replace_a_connection_closed_while_idle() {
    for prepared in [true, false] {
        let Some(world) = world("closed", prepared).await else {
            return;
        };
        let queries = world.queries();
        let one = || sqlx::query("SELECT $1::int").bind(1);

        close_pooled(&world).await;
        assert_eq!(queries.read("SELECT 1").await.unwrap().len(), 1);
        close_pooled(&world).await;
        queries.fetch_one(one()).await.unwrap();
        close_pooled(&world).await;
        let mut tx = queries.begin().await.unwrap();
        one().fetch_one(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        for commit in [true, false] {
            close_pooled(&world).await;
            let session = Session::new(&queries);
            let rows = session.finish("SELECT 1", commit).await.unwrap();
            assert_eq!(rows.len(), 1);
        }
        drop_world(world).await;
    }
}

/// Text that begins a transaction runs once more when the connection it took
/// without a ping is lost. Text that commits never runs twice, nor does any
/// on a connection that was pinged or is new.
#[tokio::test(flavor = "multi_thread")]
async fn text_that_commits_runs_once_on_a_lost_connection() {
    let Some(world) = world("lost", true).await else {
        return;
    };
    let queries = world.queries();
    queries.read("SELECT 1").await.unwrap();
    let schema = &world.config().schema;
    let sequence = |name: &str| format!("\"{schema}\".{name}");
    // A sequence counts the runs of the text, whatever became of them.
    let count = async |sql: String| -> i64 {
        let row = sqlx::raw_sql(sqlx::AssertSqlSafe(sql));
        row.fetch_one(world.pool()).await.unwrap().get(0)
    };
    for (name, commits, idle, runs) in [
        ("begins", false, std::time::Duration::ZERO, 2),
        ("commits", true, std::time::Duration::ZERO, 1),
        ("idles", false, PING_AFTER_IDLE * 5 / 4, 1),
    ] {
        let sequence = sequence(name);
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE SEQUENCE {sequence}")))
            .execute(world.pool())
            .await
            .unwrap();
        tokio::time::sleep(idle).await;
        let lost = queries
            .begin_with(
                &format!(
                    "SELECT nextval('{sequence}'); SELECT pg_terminate_backend(pg_backend_pid())"
                ),
                commits,
            )
            .await;
        assert!(is_lost(&lost.err().unwrap()), "{name}");
        let last = format!("SELECT last_value FROM {sequence}");
        assert_eq!(count(last).await, runs, "{name}");
    }
    // Without an answer in time it runs once more, on a connection that was
    // pinged and so has no limit.
    let sequence = sequence("waits");
    count(format!(
        "CREATE SEQUENCE {sequence}; SELECT last_value FROM {sequence}"
    ))
    .await;
    let text = format!("SELECT nextval('{sequence}'); SELECT pg_sleep(0.5)");
    let within = std::time::Duration::from_millis(100);
    let (connection, rows) = queries.start_over(&text, within, false).await.unwrap();
    assert_eq!(rows.unwrap().len(), 2);
    drop(connection);
    let last = format!("SELECT last_value FROM {sequence}");
    assert_eq!(count(last).await, 2);
    drop_world(world).await;
}

/// Closes the World's pooled connection from the server's side while it is
/// idle.
async fn close_pooled(world: &PostgresWorld) {
    let pid: i32 = sqlx::raw_sql("SELECT pg_backend_pid()")
        .fetch_one(world.pool())
        .await
        .unwrap()
        .get(0);
    let mut other = sqlx::PgConnection::connect(&database_url().unwrap())
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT pg_terminate_backend({pid}, 5000)"
    )))
    .execute(&mut other)
    .await
    .unwrap();
}

/// A tick adds one job, whichever process adds it first.
#[tokio::test(flavor = "multi_thread")]
async fn a_tick_adds_one_sweep() {
    let Some(world) = world("tick", true).await else {
        return;
    };
    let tick = OffsetDateTime::from_unix_timestamp(1_767_225_600).unwrap();
    let next = tick + Duration::minutes(5);
    for tick in [tick, tick, next, tick] {
        world.jobs().add_cron("sweep", tick).await.unwrap();
    }
    let graphile = &world.config().graphile_schema;
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT payload::text, max_attempts::int4, extract(epoch FROM run_at)::int8 FROM \"{graphile}\"._private_jobs ORDER BY run_at"
    )))
    .fetch_all(world.pool())
    .await
    .unwrap();
    let jobs: Vec<(serde_json::Value, i32, i64)> = rows
        .iter()
        .map(|row| {
            let payload = row.get::<String, _>(0);
            (
                serde_json::from_str(&payload).unwrap(),
                row.get(1),
                row.get(2),
            )
        })
        .collect();
    let job = |ts: &str, at: OffsetDateTime| {
        let payload = serde_json::json!({"_cron": {"ts": ts, "backfilled": false}});
        (payload, 1, at.unix_timestamp())
    };
    assert_eq!(
        jobs,
        [
            job("2026-01-01T00:00:00.000Z", tick),
            job("2026-01-01T00:05:00.000Z", next)
        ]
    );
    drop_world(world).await;
}

#[test]
fn sweeps_run_every_5_minutes_on_the_clock() {
    let tick = OffsetDateTime::from_unix_timestamp(1_767_225_600).unwrap();
    let next = tick + Duration::minutes(5);
    assert_eq!(next_sweep(tick), next);
    assert_eq!(next_sweep(tick + Duration::milliseconds(1_500)), next);
    assert_eq!(next_sweep(next - Duration::milliseconds(1)), next);
}
