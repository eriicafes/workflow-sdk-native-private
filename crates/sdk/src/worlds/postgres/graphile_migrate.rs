//! Graphile Worker's migrations, sent as one request.
//!
//! The `graphile_worker` crate sends a migration one statement at a time,
//! each a round trip or two, which takes long on an empty database that is
//! far away. So [`migrate`] runs the crate's migration on a [`Recorder`],
//! which reads from the database but only records what the crate would
//! write, sends the recorded transactions together, and then runs the
//! crate's migration itself. That one decides the outcome: it finds nothing
//! left to do, or it does what is left and reports its own errors.

use std::any::Any;
use std::sync::{Arc, Mutex, MutexGuard};

use graphile_worker::{
    BoxFuture, Database, DatabaseDriver, DbError, DbExecutor, DbParams, DbRow, DbTransaction,
    DbValue, NotificationStream, TransactionDriver, WorkerUtils,
};
use sqlx::{Executor, PgPool};

/// Brings Graphile Worker's tables in `schema` up to date, as the crate's
/// own migration does.
pub(super) async fn migrate(pool: &PgPool, schema: &str) -> Result<(), String> {
    match record(pool, schema).await? {
        // The crate's migration only read, so it is already the check.
        Some(transactions) if transactions.is_empty() => return Ok(()),
        // The error is worded as the crate's own.
        Some(transactions) => send(pool, &transactions)
            .await
            .map_err(|error| format!("Error occurred while migrate: {error}"))?,
        None => {}
    }
    WorkerUtils::new(pool.clone(), schema)
        .migrate()
        .await
        .map_err(|error| error.to_string())
}

/// The transactions the crate's migration would commit on the database, in
/// order, without committing them, or its error. `None` when it does what a
/// [`Recorder`] refuses.
async fn record(pool: &PgPool, schema: &str) -> Result<Option<Vec<String>>, String> {
    let recording = Arc::new(Mutex::new(Recording::default()));
    let recorder = Recorder {
        database: Database::from(pool),
        recording: recording.clone(),
    };
    let result = WorkerUtils::new(Database::new(recorder), schema)
        .migrate()
        .await;
    let recording = std::mem::take(&mut *lock(&recording));
    if recording.refused {
        return Ok(None);
    }
    result.map_err(|error| error.to_string())?;
    Ok(Some(recording.transactions))
}

/// Sends `transactions` as one request. They commit one by one, up to the
/// first that fails, which is left to the crate's migration: another process
/// may have made it, or it reports why. A lost connection is an error, as it
/// is to the crate's.
async fn send(pool: &PgPool, transactions: &[String]) -> Result<(), sqlx::Error> {
    let mut connection = pool.acquire().await?;
    let sql = transactions.concat();
    let sent = connection
        .execute(sqlx::raw_sql(sqlx::AssertSqlSafe(sql)))
        .await;
    if let Err(error) = sent {
        // The failed transaction is still open, and sqlx doesn't know of it.
        if connection.execute("ROLLBACK").await.is_err() {
            connection.close_on_drop();
            return Err(error);
        }
        tracing::debug!(
            %error,
            "[world-postgres] Graphile Worker's migrations go one statement at a time"
        );
    }
    Ok(())
}

/// What a [`Recorder`] was asked to do.
#[derive(Debug, Default)]
struct Recording {
    /// The committed transactions, each from its `BEGIN` to its `COMMIT`.
    transactions: Vec<String>,
    /// Whether it refused something, so the transactions aren't all.
    refused: bool,
}

/// Refuses `sql`, which can't be recorded.
fn refuse(recording: &Mutex<Recording>, sql: &str) -> DbError {
    lock(recording).refused = true;
    DbError::new(format!("can't record {sql}"))
}

/// A database that answers reads from the real one until something is
/// committed, and records transactions instead of running them. It refuses
/// what it can't record.
#[derive(Debug)]
struct Recorder {
    database: Database,
    recording: Arc<Mutex<Recording>>,
}

impl DatabaseDriver for Recorder {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn begin<'a>(&'a self) -> BoxFuture<'a, Result<DbTransaction, DbError>> {
        Box::pin(async {
            Ok(DbTransaction::new(Box::new(RecordedTransaction {
                sql: Mutex::new("BEGIN;\n".to_owned()),
                recording: self.recording.clone(),
            })))
        })
    }

    fn listen<'a>(
        &'a self,
        _channel: &'a str,
    ) -> BoxFuture<'a, Result<Option<NotificationStream>, DbError>> {
        Box::pin(async { Err(refuse(&self.recording, "LISTEN")) })
    }
}

impl DbExecutor for Recorder {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        _params: DbParams,
    ) -> BoxFuture<'a, Result<u64, DbError>> {
        Box::pin(async move { Err(refuse(&self.recording, sql)) })
    }

    fn fetch_all<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<Vec<DbRow>, DbError>> {
        // The database doesn't have the recorded transactions yet.
        if !lock(&self.recording).transactions.is_empty() {
            return Box::pin(async move { Err(refuse(&self.recording, sql)) });
        }
        self.database.fetch_all(sql, params)
    }
}

/// A transaction of a [`Recorder`]. Dropped, it leaves nothing.
struct RecordedTransaction {
    sql: Mutex<String>,
    recording: Arc<Mutex<Recording>>,
}

impl TransactionDriver for RecordedTransaction {
    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<(), DbError>> {
        Box::pin(async move {
            let mut sql = self
                .sql
                .into_inner()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            sql.push_str("COMMIT;\n");
            lock(&self.recording).transactions.push(sql);
            Ok(())
        })
    }
}

impl DbExecutor for RecordedTransaction {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<u64, DbError>> {
        Box::pin(async move {
            let statement = if params.values().is_empty() {
                sql.to_owned()
            } else {
                bind(sql, params.values()).ok_or_else(|| refuse(&self.recording, sql))?
            };
            let mut recorded = lock(&self.sql);
            recorded.push_str(&statement);
            // On its own line, in case the statement ends in a comment.
            recorded.push_str("\n;\n");
            Ok(0)
        })
    }

    fn fetch_all<'a>(
        &'a self,
        sql: &'a str,
        _params: DbParams,
    ) -> BoxFuture<'a, Result<Vec<DbRow>, DbError>> {
        Box::pin(async move { Err(refuse(&self.recording, sql)) })
    }
}

/// `sql` with its parameters as literals of their types, since a request of
/// many statements takes none. `None` when it has something this doesn't
/// read, such as a dollar-quoted string or a parameter of another type.
fn bind(sql: &str, params: &[DbValue]) -> Option<String> {
    let mut out = String::with_capacity(sql.len());
    let mut quote = None;
    let mut chars = sql.chars().peekable();
    while let Some(ch) = chars.next() {
        if quote.is_some() || ch != '$' {
            match quote {
                Some(open) if open == ch => quote = None,
                None if matches!(ch, '\'' | '"') => quote = Some(ch),
                _ => {}
            }
            out.push(ch);
            continue;
        }
        let mut number = String::new();
        while let Some(digit) = chars.next_if(char::is_ascii_digit) {
            number.push(digit);
        }
        let index = number.parse::<usize>().ok()?.checked_sub(1)?;
        out.push_str(&match params.get(index)? {
            DbValue::Bool(value) => format!("({value})"),
            DbValue::I32(value) => format!("({value})::int4"),
            DbValue::Text(value) => format!("({}::text)", super::codec::literal(value)),
            _ => return None,
        });
    }
    quote.is_none().then_some(out)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
#[path = "graphile_migrate_tests.rs"]
mod tests;
