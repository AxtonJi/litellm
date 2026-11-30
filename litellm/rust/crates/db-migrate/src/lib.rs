//! Applies PostgreSQL SQL files while sharing migration history and locks with Prisma.

mod connection;
mod error;
mod execute;
mod ledger;
pub mod policy;
mod recovery;
mod service;
mod targets;

pub use recovery::{is_inert_migration, recover};

pub use error::Error;

use std::{path::Path, time::Duration};

use sqlx::{AssertSqlSafe, PgConnection};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use uuid::Uuid;

const PRISMA_LOCK: i64 = 72707369;
pub const UNCONFIRMED_LOG: &str =
    "SQL migration may have committed independently. Verify its effects before resolving.";
pub const TRANSACTION_ROLLED_BACK_LOG: &str = "PostgreSQL rolled back the migration transaction.";

/// Startup settings that let the writer verify pool routing and cancel its own backend.
struct WriterRoute {
    search_path: String,
    application_name: String,
}

fn identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn db_error(url: &str, err: &sqlx::Error) -> Error {
    let detail = connection::redact(url, &err.to_string());
    if err.as_database_error().is_none()
        || err
            .as_database_error()
            .and_then(|e| e.code())
            .is_some_and(|s| s.starts_with("08") || s.starts_with("57P"))
    {
        Error::Connection(detail)
    } else {
        Error::History(detail)
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "migration SQL files and schema-qualified DDL are selected at runtime"
)]
async fn raw(conn: &mut PgConnection, query: impl Into<String>) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(AssertSqlSafe(query.into()))
        .execute(conn)
        .await?;
    Ok(())
}

async fn acquire(
    url: &str,
    limit: Duration,
) -> Result<(PgConnection, connection::SelectedTarget), Error> {
    tracing::info!(
        "Waiting for the Prisma migration lock (up to {}s)",
        limit.as_secs_f64()
    );
    let result = timeout(limit, async {
        let (mut conn, target) = connection::connect(url).await?;
        loop {
            raw(&mut conn, "BEGIN ISOLATION LEVEL READ COMMITTED")
                .await
                .map_err(|e| db_error(url, &e))?;
            let acquired: bool = sqlx::query_scalar!(
                r#"SELECT pg_try_advisory_xact_lock($1) AS "acquired!""#,
                PRISMA_LOCK
            )
            .persistent(false)
            .fetch_one(&mut conn)
            .await
            .map_err(|e| db_error(url, &e))?;
            if acquired {
                target.pin(url, &mut conn).await?;
                raw(&mut conn, "SELECT 1")
                    .await
                    .map_err(|e| db_error(url, &e))?;
                tracing::info!("Acquired the Prisma migration lock");
                return Ok((conn, target));
            }
            raw(&mut conn, "ROLLBACK")
                .await
                .map_err(|e| db_error(url, &e))?;
            sleep(Duration::from_millis(250)).await;
        }
    })
    .await;
    result.unwrap_or_else(|_| Err(Error::History(format!("Timed out waiting for another Prisma migration after {}s. Check the running migration or increase LITELLM_MIGRATION_LOCK_TIMEOUT.", limit.as_secs_f64()))))
}

/// Applies pending files, returning the number of completed migrations.
pub async fn deploy(
    database_url: &str,
    schema: &str,
    migrations_dir: &Path,
    timeout: Duration,
    lock_timeout: Duration,
) -> Result<usize, Error> {
    let (mut lock, target) = acquire(database_url, lock_timeout).await?;
    let application_name = format!("litellm_migration_{}", Uuid::new_v4().simple());
    let route = WriterRoute {
        search_path: format!("{}, {}", identifier(schema), identifier(&application_name)),
        application_name,
    };
    let deadline = Instant::now() + timeout;
    let mut writer = timeout_at(deadline, target.writer(database_url, &route))
        .await
        .map_err(|_| Error::Timeout)??;
    let ledger = ledger::Ledger::new(schema);
    let pending = timeout_at(
        deadline,
        ledger.pending(&mut writer, database_url, migrations_dir),
    )
    .await
    .map_err(|_| Error::Timeout)??;
    for migration in &pending {
        execute::apply(
            database_url,
            &mut lock,
            &mut writer,
            &ledger,
            migration,
            &route,
            deadline,
        )
        .await?;
    }
    raw(&mut lock, "COMMIT")
        .await
        .map_err(|e| db_error(database_url, &e))?;
    Ok(pending.len())
}

/// Records an operator resolution, optionally guarded by the original attempt's start timestamp.
pub async fn resolve(
    database_url: &str,
    schema: &str,
    migrations_dir: &Path,
    name: &str,
    applied: bool,
    expected_started_at: Option<&str>,
    lock_timeout: Duration,
) -> Result<(), Error> {
    let (mut lock, _) = acquire(database_url, lock_timeout).await?;
    ledger::Ledger::new(schema)
        .resolve(
            &mut lock,
            database_url,
            migrations_dir,
            name,
            applied,
            expected_started_at,
        )
        .await?;
    raw(&mut lock, "COMMIT")
        .await
        .map_err(|e| db_error(database_url, &e))?;
    Ok(())
}
