//! Applies PostgreSQL SQL files while sharing migration history and locks with Prisma.

mod connection;
mod error;
mod execute;
mod ledger;
mod libpq;
pub mod policy;
mod recovery;
mod session;

pub use error::Error;
pub use libpq::initialize_libpq;
pub use recovery::{is_inert_migration, recover};

use connection::{DbError, SelectedTarget, Session};
use std::{
    path::Path,
    thread::sleep,
    time::{Duration, Instant},
};
use uuid::Uuid;

const PRISMA_LOCK: &str = "72707369";
pub const UNCONFIRMED_LOG: &str =
    "SQL migration may have committed independently. Verify its effects before resolving.";
pub const TRANSACTION_ROLLED_BACK_LOG: &str = "PostgreSQL rolled back the migration transaction.";

/// A unique startup search path lets the writer detect poolers that discard its routing.
struct WriterRoute {
    search_path: String,
    application_name: String,
}

fn identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

fn db_error(url: &str, error: &DbError) -> Error {
    if error.is_timeout() {
        return Error::Timeout;
    }
    let detail = connection::redact(url, &error.detail);
    match error.sqlstate.as_deref() {
        Some("57014") => Error::Timeout,
        Some(code) if !code.starts_with("08") && !code.starts_with("57P") => Error::History(detail),
        _ => Error::Connection(detail),
    }
}

fn acquire(url: &str, limit: Duration) -> Result<(Session, SelectedTarget), Error> {
    tracing::info!(
        "Waiting for the Prisma migration lock (up to {}s)",
        limit.as_secs_f64()
    );
    let deadline = Instant::now() + limit;
    let (mut conn, target) = connection::connect(url, deadline)?;
    let db = |e| db_error(url, &e);
    conn.set_deadline(Some(deadline));
    while Instant::now() < deadline {
        conn.exec("BEGIN ISOLATION LEVEL READ COMMITTED", &[])
            .map_err(db)?;
        let locked = conn
            .exec(
                "SELECT 1 WHERE pg_try_advisory_xact_lock($1)",
                &[Some(PRISMA_LOCK)],
            )
            .map_err(db)?;
        if !locked.rows.is_empty() {
            target.pin(url, &mut conn)?;
            conn.exec("SELECT 1", &[]).map_err(db)?;
            conn.set_deadline(Some(Instant::now() + limit));
            tracing::info!("Acquired the Prisma migration lock");
            return Ok((conn, target));
        }
        conn.exec("ROLLBACK", &[]).map_err(db)?;
        sleep(Duration::from_millis(250).min(deadline.saturating_duration_since(Instant::now())));
    }
    Err(Error::History(format!(
        "Timed out waiting for another Prisma migration after {}s. Check the running migration or increase LITELLM_MIGRATION_LOCK_TIMEOUT.",
        limit.as_secs_f64()
    )))
}

/// Applies pending files, returning the number of completed migrations.
pub fn deploy(
    database_url: &str,
    schema: &str,
    migrations_dir: &Path,
    timeout: Duration,
    lock_timeout: Duration,
) -> Result<usize, Error> {
    let (mut lock, target) = acquire(database_url, lock_timeout)?;
    let application_name = format!("litellm_migration_{}", Uuid::new_v4().simple());
    let route = WriterRoute {
        search_path: format!("{}, {}", identifier(schema), identifier(&application_name)),
        application_name,
    };
    let deadline = Instant::now() + timeout;
    let mut writer = target.writer(database_url, &route, deadline)?;
    writer.set_deadline(Some(deadline));
    lock.set_deadline(Some(deadline));
    let ledger = ledger::Ledger::new(schema);
    let pending = ledger.pending(&mut writer, database_url, migrations_dir)?;
    for script in &pending {
        execute::apply(
            database_url,
            &mut lock,
            &mut writer,
            &ledger,
            script,
            &route,
            deadline,
        )?;
    }
    lock.exec("COMMIT", &[])
        .map_err(|e| db_error(database_url, &e))?;
    Ok(pending.len())
}

/// Records an operator resolution, optionally guarded by the original attempt's start timestamp.
pub fn resolve(
    database_url: &str,
    schema: &str,
    migrations_dir: &Path,
    name: &str,
    applied: bool,
    expected_started_at: Option<&str>,
    lock_timeout: Duration,
) -> Result<(), Error> {
    let (mut lock, _) = acquire(database_url, lock_timeout)?;
    ledger::Ledger::new(schema).resolve(
        &mut lock,
        database_url,
        migrations_dir,
        name,
        applied,
        expected_started_at,
    )?;
    lock.exec("COMMIT", &[])
        .map_err(|e| db_error(database_url, &e))?;
    Ok(())
}
