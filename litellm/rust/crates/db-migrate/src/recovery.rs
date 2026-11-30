//! Recovers only attempts whose committed or rolled-back state is proven by the Prisma ledger.
use std::{path::Path, sync::LazyLock, time::Duration};

use sha2::{Digest, Sha256};

use crate::{
    Error, TRANSACTION_ROLLED_BACK_LOG, UNCONFIRMED_LOG, acquire, db_error, ledger::Ledger,
    ledger::fields, policy,
};

static TRANSACTION_CONTROL: LazyLock<regex::bytes::Regex> = LazyLock::new(|| {
    regex::bytes::Regex::new(r"(?i)\b(?:ABORT|CALL|COMMIT|CONCURRENTLY|DO|END|PREPARE|ROLLBACK)\b")
        .expect("valid transaction control expression")
});
fn skip_trivia(mut sql: &str) -> Option<&str> {
    loop {
        sql = sql.trim_start_matches(|ch: char| ch.is_ascii_whitespace());
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment.find(['\r', '\n']).map_or("", |end| &comment[end..]);
        } else if let Some(mut rest) = sql.strip_prefix("/*") {
            let mut depth = 1;
            while depth > 0 {
                let delimiter = rest.find(['/', '*'])?;
                rest = &rest[delimiter..];
                if let Some(after) = rest.strip_prefix("*/") {
                    depth -= 1;
                    rest = after;
                } else if let Some(after) = rest.strip_prefix("/*") {
                    depth += 1;
                    rest = after;
                } else {
                    rest = &rest[1..];
                }
            }
            sql = rest;
        } else {
            return Some(sql);
        }
    }
}

pub fn is_inert_migration(mut sql: &str) -> bool {
    while let Some(statement) = skip_trivia(sql) {
        if statement.is_empty() {
            return true;
        }
        if let Some(rest) = statement.strip_prefix(';') {
            sql = rest;
            continue;
        }
        if !statement
            .get(..6)
            .is_some_and(|s| s.eq_ignore_ascii_case("SELECT"))
        {
            return false;
        }
        let remainder = &statement[6..];
        let Some(argument) = skip_trivia(remainder).filter(|s| s.len() < remainder.len()) else {
            return false;
        };
        let Some(end) = argument.strip_prefix('1').and_then(skip_trivia) else {
            return false;
        };
        if end.is_empty() {
            return true;
        }
        let Some(rest) = end.strip_prefix(';') else {
            return false;
        };
        sql = rest;
    }
    false
}

/// Evidence recorded under the advisory lock for one full migration name.
struct Progress {
    id: String,
    checksum: String,
    steps: i32,
    logs: String,
    finished: bool,
    same_attempt: bool,
}

enum Action {
    Finish,
    RollBack,
}

impl Progress {
    fn action(&self, name: &str, source: &[u8], legacy: bool) -> Option<Action> {
        if self.finished || !self.same_attempt {
            return None;
        }
        let matches = || policy::matches_migration_checksum(name, source, &self.checksum);
        match self.steps {
            1 if self.logs.trim().is_empty() && matches() => Some(Action::Finish),
            0 if (std::str::from_utf8(source).is_ok_and(is_inert_migration)
                || policy::superseded_checksum(name, &self.checksum))
                && matches() =>
            {
                Some(Action::RollBack)
            }
            0 if legacy
                && self
                    .logs
                    .strip_prefix(TRANSACTION_ROLLED_BACK_LOG)
                    .is_some_and(|s| s.starts_with('\n')) =>
            {
                Some(Action::RollBack)
            }
            0 if !self.logs.starts_with(UNCONFIRMED_LOG)
                && !self.logs.starts_with(TRANSACTION_ROLLED_BACK_LOG)
                && self.logs.lines().any(|line| {
                    matches!(
                        line.trim_end(),
                        "ERROR: deadlock detected"
                            | "ERROR: canceling statement due to lock timeout"
                    )
                })
                && !TRANSACTION_CONTROL.is_match(source)
                && hex::encode(Sha256::digest(source)) == self.checksum =>
            {
                Some(Action::RollBack)
            }
            _ => None,
        }
    }
}

/// Returns true when the named attempt has completed or is safe to retry.
pub fn recover(
    database_url: &str,
    schema: &str,
    migrations_dir: &Path,
    name: &str,
    started_at: Option<&str>,
    legacy: bool,
    lock_timeout: Duration,
) -> Result<bool, Error> {
    if Path::new(name).file_name().and_then(|s| s.to_str()) != Some(name) || name.contains('\\') {
        return Ok(false);
    }
    let script = match std::fs::read(migrations_dir.join(name).join("migration.sql")) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    let (mut conn, _) = acquire(database_url, lock_timeout)?;
    let db = |err| db_error(database_url, &err);
    conn.batch("SET LOCAL row_security = off").map_err(db)?;
    let table = Ledger::new(schema).table;
    let rows = conn
        .exec(
            &format!(
                "SELECT id, checksum, applied_steps_count, coalesce(logs, ''),
            finished_at IS NOT NULL, ($2::text IS NULL OR started_at = $2::text::timestamptz)
         FROM {table} WHERE migration_name = $1 AND rolled_back_at IS NULL FOR UPDATE"
            ),
            &[Some(name), started_at],
        )
        .map_err(db)?
        .rows
        .into_iter()
        .map(|row| {
            let [id, checksum, steps, logs, finished, same_attempt] = fields(row)?;
            Ok(Progress {
                id,
                checksum,
                steps: steps.parse().map_err(|_| {
                    Error::History("Invalid step count in migration history".into())
                })?,
                logs,
                finished: finished == "t",
                same_attempt: same_attempt == "t",
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let recovered = match rows.as_slice() {
        [row] if let Some(action) = row.action(name, &script, legacy) => {
            let field = match action { Action::Finish => "finished_at", Action::RollBack => "rolled_back_at" };
            conn.exec(&format!("UPDATE {table} SET {field} = now() WHERE id = $1 AND finished_at IS NULL AND rolled_back_at IS NULL"),
                &[Some(&row.id)]).map_err(db)?.affected == 1
        }
        _ if rows.iter().all(|r| r.finished) => rows.iter().any(|r| policy::matches_migration_checksum(name, &script, &r.checksum)) ||
            !conn.exec(&format!("SELECT 1 FROM {table} WHERE migration_name = $1 AND started_at = $2::text::timestamptz AND rolled_back_at IS NOT NULL"),
                &[Some(name), started_at]).map_err(db)?.rows.is_empty(),
        _ => false,
    };
    conn.batch("COMMIT").map_err(db)?;
    Ok(recovered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::committed(1, "", b"CREATE TABLE item (id int);", true)]
    #[case::no_checkpoint(0, "", b"CREATE TABLE item (id int);", false)]
    #[case::failed(1, "permission denied", b"CREATE TABLE item (id int);", false)]
    #[case::different_sql(1, "", b"CREATE TABLE item (id text);", false)]
    #[case::unexpected_steps(2, "", b"CREATE TABLE item (id int);", false)]
    fn completion_requires_matching_committed_sql(
        #[case] steps: i32,
        #[case] logs: &str,
        #[case] script: &[u8],
        #[case] finish: bool,
    ) {
        let progress = Progress {
            id: "1".into(),
            checksum: hex::encode(Sha256::digest(b"CREATE TABLE item (id int);")),
            steps,
            logs: logs.into(),
            finished: false,
            same_attempt: true,
        };
        assert_eq!(
            matches!(progress.action("item", script, false), Some(Action::Finish)),
            finish
        );
    }
}
