//! The World's pool, and the queries it runs on it.

use std::cell::Cell;
use std::time::Duration;

use graphile_worker::{BoxFuture, Database, DbError, DbExecutor, DbParams, DbRow, DbTransaction};
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgArguments, PgPoolOptions, PgRow};
use sqlx::{Connection, PgPool, Postgres, Transaction};

/// How long a pooled connection may have been idle, since its last answer,
/// for [`Queries::start_over`] to take it without a ping.
const PING_AFTER_IDLE: Duration = Duration::from_secs(1);

/// How long [`Queries::start_over`] waits for the answer of a connection it
/// took without a ping, whose peer may have vanished without closing it: as
/// long as the pool waits for a ping's.
const ANSWER_WITHIN: Duration = Duration::from_secs(30);

tokio::task_local! {
    /// Set while [`Queries::start_over`] takes a connection from the pool:
    /// whether it came without a ping.
    static UNPINGED: Cell<bool>;
}

/// The options of the pool the World opens. A pooled connection is pinged
/// when it is taken, which costs a round trip, except by
/// [`Queries::start_over`], which can do without.
pub(super) fn pool_options() -> PgPoolOptions {
    PgPoolOptions::new()
        .test_before_acquire(false)
        .before_acquire(|connection, metadata| {
            Box::pin(async move {
                let skip = metadata.idle_for < PING_AFTER_IDLE
                    && UNPINGED.try_with(|unpinged| unpinged.set(true)).is_ok();
                if !skip {
                    connection.ping().await?;
                }
                Ok(true)
            })
        })
}

/// A pooled connection that SQL text may begin a transaction on.
pub(super) struct Held {
    pub(super) conn: PoolConnection<Postgres>,
    /// Whether the transaction may be open on the server, or the connection
    /// was lost: it is then closed when dropped.
    pub(super) open: bool,
}

impl Drop for Held {
    /// SQLx doesn't know of a transaction begun with SQL text, and would
    /// return the connection to its pool with the transaction open.
    fn drop(&mut self) {
        if self.open {
            self.conn.close_on_drop();
        }
    }
}

/// The connection of a transaction, and the result of the text that began it.
type Begun = (Held, Result<Vec<PgRow>, sqlx::Error>);

type Query<'q> = sqlx::query::Query<'q, Postgres, PgArguments>;

/// Runs the World's queries on its pool. SQLx sends a query with bound values
/// as two requests, one that prepares its statement and one that runs it. A
/// transaction-mode pooler may hand each to a different connection, and one
/// that doesn't support named prepared statements then loses the statement, so
/// without them each query runs in a transaction, which keeps its connection.
/// SQL text without bound values is one request, and needs no transaction: see
/// [`Queries::read`].
#[derive(Clone)]
pub(super) struct Queries {
    pool: PgPool,
    prepared_statements: bool,
}

impl Queries {
    pub(super) fn new(pool: PgPool, prepared_statements: bool) -> Self {
        Queries {
            pool,
            prepared_statements,
        }
    }

    pub(super) async fn begin(&self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        self.pool.begin().await
    }

    /// Runs SQL text that begins a transaction, and ends it too when `ends`,
    /// and returns its connection with its result. Text that ends it may
    /// commit, so it is never run twice. The connection of a statement that
    /// failed still needs its rollback; a lost one is an error.
    pub(super) async fn begin_with(&self, sql: &str, ends: bool) -> Result<Begun, sqlx::Error> {
        if ends {
            self.run(sql, true).await
        } else {
            self.start_over(sql, ANSWER_WITHIN, true).await
        }
    }

    /// Runs SQL text that only reads.
    pub(super) async fn read(&self, sql: &str) -> Result<Vec<PgRow>, sqlx::Error> {
        let (_connection, rows) = self.start_over(sql, ANSWER_WITHIN, false).await?;
        rows
    }

    /// Runs SQL text that commits nothing: it reads, or `begins` a
    /// transaction, which ends with its connection. It takes a connection
    /// used just now without a ping, and when that one turns out to be lost,
    /// or doesn't answer `within` this long, runs the text once more on
    /// another.
    async fn start_over(
        &self,
        sql: &str,
        within: Duration,
        begins: bool,
    ) -> Result<Begun, sqlx::Error> {
        let taken = UNPINGED.scope(Cell::new(false), async {
            let conn = self.pool.acquire().await?;
            Ok::<_, sqlx::Error>((conn, UNPINGED.with(Cell::get)))
        });
        let (conn, unpinged) = taken.await?;
        if !unpinged {
            return run_on(conn, sql, begins).await;
        }
        let mut held = Held { conn, open: begins };
        match tokio::time::timeout(within, raw(sql).fetch_all(&mut *held.conn)).await {
            Ok(Err(error)) if is_lost(&error) => {}
            Ok(result) => return Ok((held, result)),
            Err(_) => {}
        }
        held.open = true;
        drop(held);
        self.run(sql, begins).await
    }

    /// Runs SQL text, which may begin a transaction when it `begins`, on a
    /// connection the pool pinged.
    async fn run(&self, sql: &str, begins: bool) -> Result<Begun, sqlx::Error> {
        run_on(self.pool.acquire().await?, sql, begins).await
    }

    pub(super) async fn fetch_all(&self, query: Query<'_>) -> Result<Vec<PgRow>, sqlx::Error> {
        if self.prepared_statements {
            return query.fetch_all(&self.pool).await;
        }
        let mut tx = self.begin().await?;
        let rows = query.fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok(rows)
    }

    pub(super) async fn fetch_optional(
        &self,
        query: Query<'_>,
    ) -> Result<Option<PgRow>, sqlx::Error> {
        Ok(self.fetch_all(query).await?.into_iter().next())
    }

    pub(super) async fn fetch_one(&self, query: Query<'_>) -> Result<PgRow, sqlx::Error> {
        self.fetch_optional(query)
            .await?
            .ok_or(sqlx::Error::RowNotFound)
    }

    /// What one of Graphile Worker's own queries runs on, committed after it.
    pub(super) async fn graphile(&self) -> Result<GraphileQueries, DbError> {
        let database = Database::from(self.pool.clone());
        Ok(if self.prepared_statements {
            GraphileQueries::Pool(database)
        } else {
            GraphileQueries::Transaction(database.begin().await?)
        })
    }
}

/// See [`Queries::graphile`].
pub(super) enum GraphileQueries {
    Pool(Database),
    Transaction(DbTransaction),
}

impl GraphileQueries {
    pub(super) async fn commit(self) -> Result<(), DbError> {
        match self {
            GraphileQueries::Pool(_) => Ok(()),
            GraphileQueries::Transaction(tx) => tx.commit().await,
        }
    }
}

impl DbExecutor for GraphileQueries {
    fn execute<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<u64, DbError>> {
        match self {
            GraphileQueries::Pool(database) => database.execute(sql, params),
            GraphileQueries::Transaction(tx) => tx.execute(sql, params),
        }
    }

    fn fetch_all<'a>(
        &'a self,
        sql: &'a str,
        params: DbParams,
    ) -> BoxFuture<'a, Result<Vec<DbRow>, DbError>> {
        match self {
            GraphileQueries::Pool(database) => database.fetch_all(sql, params),
            GraphileQueries::Transaction(tx) => tx.fetch_all(sql, params),
        }
    }
}

/// Runs SQL text on `conn`, which is closed when it is lost, or when the call
/// is dropped before the text that `begins` a transaction was answered.
async fn run_on(
    conn: PoolConnection<Postgres>,
    sql: &str,
    begins: bool,
) -> Result<Begun, sqlx::Error> {
    let mut held = Held { conn, open: begins };
    match raw(sql).fetch_all(&mut *held.conn).await {
        Err(error) if is_lost(&error) => {
            held.open = true;
            Err(error)
        }
        result => Ok((held, result)),
    }
}

/// Whether `error` says the connection was lost, by the socket or by the
/// server or proxy that closed it.
fn is_lost(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_) => true,
        sqlx::Error::Database(error) => error.code().is_some_and(|code| {
            code.starts_with("08") || matches!(code.as_ref(), "57P01" | "57P02" | "57P03" | "57P05")
        }),
        _ => false,
    }
}

/// SQL text without bound values.
fn raw(sql: &str) -> sqlx::RawSql {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
}

#[cfg(test)]
#[path = "queries_tests.rs"]
mod tests;
