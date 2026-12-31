//! What the storage tests share. They run on the database `DATABASE_URL`
//! names, each in a schema of its own, and are skipped when it names none.

use std::sync::atomic::{AtomicU64, Ordering};

use sqlx::Row;

use crate::worlds::postgres::Config;
use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::world::Storage;

/// The database the tests run on, when `DATABASE_URL` names one.
pub(super) fn database_url() -> Option<String> {
    std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
}

/// A schema no other test uses.
pub(super) fn schema(name: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "wtest_{}_{}_{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// Storage in a new schema, with `config`'s other settings.
pub(super) async fn open(url: &str, name: &str, config: Config) -> Storage {
    let config = Config {
        connection_string: Some(url.to_owned()),
        max_pool_size: Some(4),
        schema: Some(schema(name)),
        // The vectors' runs are single-orchestrator runs.
        ..config
    };
    Storage::connect(&Settings::new(config).unwrap())
        .await
        .unwrap()
}

/// Drops the storage's schema and closes its pool.
pub(super) async fn drop_storage(storage: Storage) {
    let sql = format!(
        "DROP SCHEMA IF EXISTS {} CASCADE",
        crate::worlds::postgres::schema::ident(&storage.db.schema)
    );
    let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&storage.db.pool)
        .await;
    storage.db.pool.close().await;
}

/// Runs SQL that names the World's schema as `workflow.`.
pub(super) async fn execute(world: &Storage, sql: &str) {
    let mut text = world.db.sql();
    text.push(sql);
    sqlx::raw_sql(sqlx::AssertSqlSafe(text.into_string()))
        .execute(&world.db.pool)
        .await
        .unwrap_or_else(|error| panic!("{error}: {sql}"));
}

/// The text column a query reads, in SQL that names the World's schema as
/// `workflow.`.
pub(super) async fn texts(world: &Storage, sql: &str) -> Vec<String> {
    let mut text = world.db.sql();
    text.push(sql);
    sqlx::raw_sql(sqlx::AssertSqlSafe(text.into_string()))
        .fetch_all(&world.db.pool)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}
