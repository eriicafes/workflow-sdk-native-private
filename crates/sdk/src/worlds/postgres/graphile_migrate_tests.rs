//! [`migrate`] against the crate's own migration, on the database
//! `DATABASE_URL` names; skipped without it.

use sqlx::postgres::PgPoolOptions;

use super::*;
use crate::worlds::postgres::schema::ident;
use crate::worlds::postgres::testing::{database_url, schema};

/// Every object of the schema `$1`, and how it is defined.
const OBJECTS: &str = "
    WITH ns AS (SELECT oid, nspowner, nspacl FROM pg_namespace WHERE nspname = $1)
    SELECT format('schema owner %s acl %s', nspowner::regrole, nspacl) AS object FROM ns
    UNION ALL SELECT format('relation %s kind %s owner %s acl %s security %s %s options %s view %s',
        c.relname, c.relkind, c.relowner::regrole, c.relacl, c.relrowsecurity, c.relforcerowsecurity, c.reloptions,
        CASE WHEN c.relkind = 'v' THEN pg_get_viewdef(c.oid) END)
        FROM pg_class c JOIN ns ON c.relnamespace = ns.oid
    UNION ALL SELECT format('column %s.%s %s %s null %s default %s identity %s generated %s acl %s', c.relname, a.attnum,
        a.attname, format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, pg_get_expr(d.adbin, d.adrelid),
        a.attidentity, a.attgenerated, a.attacl)
        FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN ns ON c.relnamespace = ns.oid
        LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
        WHERE a.attnum > 0
    UNION ALL SELECT format('index %s', pg_get_indexdef(i.indexrelid))
        FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN ns ON c.relnamespace = ns.oid
    UNION ALL SELECT format('constraint %s %s', k.conname, pg_get_constraintdef(k.oid))
        FROM pg_constraint k JOIN ns ON k.connamespace = ns.oid
    UNION ALL SELECT format('trigger %s', pg_get_triggerdef(t.oid))
        FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN ns ON c.relnamespace = ns.oid
        WHERE NOT t.tgisinternal
    UNION ALL SELECT format('policy %s.%s', p.polrelid::regclass, p.polname)
        FROM pg_policy p JOIN pg_class c ON c.oid = p.polrelid JOIN ns ON c.relnamespace = ns.oid
    UNION ALL SELECT format('function owner %s acl %s %s', f.proowner::regrole, f.proacl, pg_get_functiondef(f.oid))
        FROM pg_proc f JOIN ns ON f.pronamespace = ns.oid
    UNION ALL SELECT format('type %s kind %s', t.typname, t.typtype)
        FROM pg_type t JOIN ns ON t.typnamespace = ns.oid
    ORDER BY object";

/// What a migration left in `schema`: its result, the revisions recorded,
/// and the schema's objects.
#[derive(Debug, PartialEq)]
struct Outcome {
    result: Result<(), String>,
    revisions: Vec<(i32, bool)>,
    objects: Vec<String>,
}

/// One connection, so a transaction left open breaks what follows it.
async fn connect(url: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(1)
        .connect(url)
        .await
        .unwrap()
}

async fn run(pool: &PgPool, sql: String) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .unwrap();
}

async fn drop_schema(pool: &PgPool, schema: &str) {
    run(
        pool,
        format!("DROP SCHEMA IF EXISTS {} CASCADE", ident(schema)),
    )
    .await;
}

async fn outcome(pool: &PgPool, schema: &str, result: Result<(), String>) -> Outcome {
    Outcome {
        result,
        revisions: sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, breaking FROM {}.migrations ORDER BY id",
            ident(schema)
        )))
        .fetch_all(pool)
        .await
        .unwrap(),
        objects: sqlx::query_scalar(OBJECTS)
            .bind(schema)
            .fetch_all(pool)
            .await
            .unwrap(),
    }
}

/// Runs the crate's migration, then [`migrate`], each on a new schema that
/// `prepare` has run on, and returns their outcome, which must be the same.
async fn compare(pool: &PgPool, schema: &str, prepare: &str) -> Outcome {
    let mut outcomes = Vec::new();
    for batched in [false, true] {
        drop_schema(pool, schema).await;
        run(pool, prepare.to_owned()).await;
        let result = if batched {
            migrate(pool, schema).await
        } else {
            crate_migrate(pool, schema).await
        };
        outcomes.push(outcome(pool, schema, result).await);
    }
    drop_schema(pool, schema).await;
    let batched = outcomes.pop().unwrap();
    assert_eq!(outcomes[0], batched, "prepared with:\n{prepare}");
    batched
}

async fn crate_migrate(pool: &PgPool, schema: &str) -> Result<(), String> {
    WorkerUtils::new(pool.clone(), schema)
        .migrate()
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn installs_what_the_crate_installs() {
    let Some(url) = database_url() else { return };
    let pool = connect(&url).await;
    let plain = schema("graphile");
    for name in [
        plain.clone(),
        format!("{plain} Wild \"q\" 'it''s' $1 -- ;"),
        format!("{plain}'"),
    ] {
        let outcome = compare(&pool, &name, "").await;
        assert_eq!(outcome.result, Ok(()));
        assert!(outcome.objects.len() > 50);

        // Everything went in the one request, and nothing is left to do.
        let transactions = record(&pool, &name).await.unwrap().unwrap();
        assert_eq!(transactions.len(), outcome.revisions.len() + 1);
        send(&pool, &transactions).await.unwrap();
        assert_eq!(record(&pool, &name).await, Ok(Some(Vec::new())));
        drop_schema(&pool, &name).await;
    }

    // The crate's function bodies are `$$` strings that hold the name.
    let outcome = compare(&pool, &format!("{plain}$$"), "").await;
    assert!(outcome.result.unwrap_err().contains("syntax error"));
}

#[tokio::test]
async fn finishes_from_every_revision_as_the_crate_does() {
    let Some(url) = database_url() else { return };
    let pool = connect(&url).await;
    let schema = schema("graphile_from");
    let transactions = record(&pool, &schema).await.unwrap().unwrap();
    let latest = compare(&pool, &schema, "").await;
    let table = format!("{schema}.migrations");
    for revision in 0..transactions.len() {
        let mut prepare = transactions[..=revision].concat();
        assert_eq!(compare(&pool, &schema, &prepare).await, latest);

        // A table from before revisions were marked as breaking.
        if revision % 5 == 0 {
            prepare += &format!("ALTER TABLE {table} DROP COLUMN breaking;");
            assert_eq!(compare(&pool, &schema, &prepare).await.result, Ok(()));
        }
    }

    // Revisions newer than the crate's.
    let latest = transactions.concat();
    let newer = |breaking| {
        format!("{latest} INSERT INTO {table} (id, breaking) VALUES (1000, {breaking});")
    };
    let outcome = compare(&pool, &schema, &newer(false)).await;
    assert_eq!(outcome.result, Ok(()));
    let error = compare(&pool, &schema, &newer(true)).await.result;
    assert!(error.unwrap_err().contains("breaking migration 1000"));

    // Migration 11 refuses locked jobs, and those before it stay.
    let locked = transactions[..=8].concat()
        + &format!("INSERT INTO {schema}.job_queues (queue_name, job_count, locked_at, locked_by) VALUES ('q', 1, now(), 'w');
            INSERT INTO {schema}.jobs (queue_name, task_identifier, locked_at, locked_by) VALUES ('q', 't', now(), 'w');");
    let outcome = compare(&pool, &schema, &locked).await;
    assert!(outcome.result.unwrap_err().contains("locked jobs"));
    assert_eq!(outcome.revisions.len(), 10);
}

#[tokio::test]
async fn processes_install_together() {
    let Some(url) = database_url() else { return };
    let schema = schema("graphile_race");
    let pool = connect(&url).await;
    let expected = compare(&pool, &schema, "").await;
    let pools = futures_util::future::join_all((0..6).map(|_| connect(&url))).await;
    let schema = schema.as_str();
    for _ in 0..5 {
        drop_schema(&pool, schema).await;
        // Half of them install as the crate does, as an earlier release.
        let results = futures_util::future::join_all(pools.iter().enumerate().map(
            |(index, pool)| async move {
                if index % 2 == 0 {
                    migrate(pool, schema).await
                } else {
                    crate_migrate(pool, schema).await
                }
            },
        ))
        .await;
        for result in results {
            assert_eq!(result, Ok(()));
        }
        assert_eq!(outcome(&pool, schema, Ok(())).await, expected);
    }
    drop_schema(&pool, schema).await;
}

#[tokio::test]
async fn a_lost_connection_is_an_error_the_next_migration_recovers_from() {
    let Some(url) = database_url() else { return };
    let pool = connect(&url).await;
    let schema = schema("graphile_lost");
    let expected = compare(&pool, &schema, "").await;
    drop_schema(&pool, &schema).await;

    let mut transactions = record(&pool, &schema).await.unwrap().unwrap();
    transactions.truncate(8);
    transactions.push("BEGIN; SELECT pg_terminate_backend(pg_backend_pid()); COMMIT;".to_owned());
    assert!(send(&pool, &transactions).await.is_err());

    assert_eq!(migrate(&pool, &schema).await, Ok(()));
    assert_eq!(outcome(&pool, &schema, Ok(())).await, expected);
    drop_schema(&pool, &schema).await;
}

#[test]
fn binds_what_it_reads_and_refuses_the_rest() {
    let params = [
        DbValue::I32(-1),
        DbValue::Bool(true),
        DbValue::Text("it's $1".to_owned()),
    ];
    assert_eq!(
        bind(
            r#"insert into "a$1""b" values ($1, $2::bool, $3, '$2''')"#,
            &params
        )
        .unwrap(),
        r#"insert into "a$1""b" values ((-1)::int4, (true)::bool, ('it''s $1'::text), '$2''')"#
    );
    for sql in ["select $4", "select $0", "select $$a$$", "select 'a"] {
        assert_eq!(bind(sql, &params), None, "{sql}");
    }
    assert_eq!(bind("select $1", &[DbValue::I32Array(vec![1])]), None);
}
