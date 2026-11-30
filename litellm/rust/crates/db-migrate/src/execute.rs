//! Fences a migration by its ledger row and records the SQL checkpoint before marking completion.

use std::time::{Duration, Instant};
use uuid::Uuid;

use crate::{
    Error, TRANSACTION_ROLLED_BACK_LOG, UNCONFIRMED_LOG, WriterRoute,
    connection::{self, DbError, Rows, Session},
    db_error, identifier,
    ledger::{Ledger, Script},
    policy::{MigrationIndex, replayable_index},
};

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

enum Failure {
    Sql(DbError),
    Partial(DbError),
    Control(Error),
    Unapplied(Error),
}

impl From<DbError> for Failure {
    fn from(error: DbError) -> Self {
        Self::Sql(error)
    }
}

fn scalar(result: &Rows) -> Option<&str> {
    match result.rows.as_slice() {
        [row] => match row.as_slice() {
            [value] => value.as_deref(),
            _ => None,
        },
        _ => None,
    }
}

fn boolean(v: bool) -> Option<&'static str> {
    Some(if v { "true" } else { "false" })
}

/// One attempt owns a ledger UUID until it completes or an operator resolves it.
struct Attempt<'a> {
    url: &'a str,
    ledger: &'a Ledger<'a>,
    route: &'a WriterRoute,
    id: String,
    name: &'a str,
    index: Option<MigrationIndex>,
    deadline: Instant,
}

impl Attempt<'_> {
    fn keeps_schema(&self, conn: &mut Session) -> Result<bool, Failure> {
        let result = conn.exec(
            "SELECT current_setting('search_path') = $1 OR ($2::bool AND current_schemas(true) = ARRAY['pg_catalog','public']::name[])",
            &[Some(&self.route.search_path), boolean(self.ledger.schema == "public")],
        )?;
        Ok(scalar(&result) == Some("t"))
    }

    fn claim(&self, writer: &mut Session, lock: &mut Session) -> Result<(), Failure> {
        let result = writer.exec(&format!("UPDATE {} SET logs = $1 WHERE id = $2 AND rolled_back_at IS NULL AND finished_at IS NULL
             RETURNING logs = $1", self.ledger.table), &[Some(UNCONFIRMED_LOG), Some(&self.id)])?;
        if scalar(&result) != Some("t") {
            return Err(Failure::Control(Error::History(
                "Migration history changed before its SQL could be applied".into(),
            )));
        }
        self.check_lock(lock).map_err(Failure::Unapplied)
    }

    fn check_lock(&self, lock: &mut Session) -> Result<(), Error> {
        lock.exec("SELECT 1", &[])
            .map(|_| ())
            .map_err(|e| db_error(self.url, &e))
    }

    fn run_sql(
        &self,
        writer: &mut Session,
        lock: &mut Session,
        statement: &str,
    ) -> Result<(), DbError> {
        let tag = format!("/*litellm-migration:{}*/", self.id);
        writer.batch_with_cancel(&format!("{tag} {statement}"), || {
            lock.set_deadline(Some(Instant::now() + CLEANUP_TIMEOUT));
            if lock.exec("SELECT pg_stat_clear_snapshot()", &[]).is_err() {
                return;
            }
            let _ = lock.exec(
                "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname = current_database()
                 AND pid <> pg_backend_pid() AND ((state = 'active' AND starts_with(query, $1))
                    OR (state = 'disabled' AND application_name = $2))",
                &[Some(&tag), Some(&self.route.application_name)],
            );
            let _ = lock.exec("SELECT 1", &[]);
        })
    }

    fn checkpoint(&self, conn: &mut Session) -> Result<(), Failure> {
        let checkpoint = format!(
            "UPDATE {} SET applied_steps_count = 1, logs = NULL WHERE id = $1
             AND rolled_back_at IS NULL AND finished_at IS NULL
             RETURNING applied_steps_count = 1 AND logs IS NULL AND rolled_back_at IS NULL AND finished_at IS NULL",
            self.ledger.table,
        );
        let result = conn.exec(&checkpoint, &[Some(&self.id)])?;
        if scalar(&result) != Some("t") {
            return Err(Failure::Control(Error::History(
                "Could not record the completed SQL step in migration history".into(),
            )));
        }
        Ok(())
    }

    fn transactional(
        &self,
        writer: &mut Session,
        lock: &mut Session,
        script: &str,
    ) -> Result<(), Failure> {
        let remaining = self
            .deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .clamp(1, i32::MAX as u128);
        writer.exec(
            "SELECT set_config('statement_timeout', least(nullif(setting,'0')::bigint, $1::bigint)::text, true)
             FROM pg_settings WHERE name = 'statement_timeout'", &[Some(&remaining.to_string())]
        )?;
        self.claim(writer, lock)?;
        let savepoint = identifier(&format!("litellm_{}", self.id));
        writer.exec(&format!("SAVEPOINT {savepoint}"), &[])?;
        let pinned = self.keeps_schema(writer)?;
        writer.exec(
            &format!(
                "SET LOCAL search_path TO {}",
                identifier(self.ledger.schema)
            ),
            &[],
        )?;
        let protected;
        let statement = if pinned {
            script
        } else {
            protected = writer.exec(
                "SELECT pg_catalog.format('DO LANGUAGE plpgsql %L', pg_catalog.format('BEGIN EXECUTE %L; END', $1::text))",
                &[Some(script)],
            )?;
            scalar(&protected).ok_or_else(|| {
                Failure::Control(Error::History(
                    "Could not protect the migration transaction".into(),
                ))
            })?
        };
        if let Err(e) = self.run_sql(writer, lock, statement) {
            writer.set_deadline(Some(Instant::now() + CLEANUP_TIMEOUT));
            if !pinned
                && (e.sqlstate.as_deref() == Some("2D000")
                    || (e.sqlstate.as_deref() == Some("0A000")
                        && e.detail
                            .contains("EXECUTE of transaction commands is not implemented")))
            {
                return Err(Failure::Unapplied(Error::Connection("Set DIRECT_URL to the PostgreSQL writer to run a migration with transaction control in the configured schema.".into())));
            }
            // A script can explicitly discard the original transaction and commit subsequent SQL.
            // Reaching the original savepoint proves the entire attempt can still be rolled back.
            return if writer
                .exec(&format!("ROLLBACK TO SAVEPOINT {savepoint}"), &[])
                .is_ok()
            {
                Err(Failure::Sql(e))
            } else {
                Err(Failure::Partial(e))
            };
        }
        if let Err(cause) = self.check_lock(lock) {
            writer.set_deadline(Some(Instant::now() + CLEANUP_TIMEOUT));
            return if writer
                .exec(&format!("ROLLBACK TO SAVEPOINT {savepoint}"), &[])
                .is_ok()
            {
                Err(Failure::Unapplied(cause))
            } else {
                Err(Failure::Control(cause))
            };
        }
        self.checkpoint(writer)
    }

    fn verify_index(
        &self,
        writer: &mut Session,
        lock: &mut Session,
        index: MigrationIndex,
    ) -> Result<(), Failure> {
        writer.exec(
            "BEGIN; SET LOCAL quote_all_identifiers = off; SET LOCAL search_path TO pg_catalog",
            &[],
        )?;
        let found = writer.exec("SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
             JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
             CROSS JOIN LATERAL (SELECT pg_get_indexdef(i.indexrelid) AS actual,
             format('CREATE INDEX %I ON %I.%I USING %s', c.relname, n.nspname, t.relname, $1::text) AS expected) d
             WHERE n.nspname = $2 AND c.relname = $3 AND t.relname = $4
             AND pg_get_expr(i.indpred, i.indrelid) IS NOT DISTINCT FROM $5
             AND (actual = expected OR starts_with(actual, expected || ' WHERE ')
             OR starts_with(actual, expected || ' WITH (') OR starts_with(actual, expected || ' TABLESPACE '))",
            &[Some(index.definition), Some(self.ledger.schema), Some(index.name), Some(index.table), index.predicate])?;
        writer.exec("COMMIT", &[])?;
        match scalar(&found) {
            Some("t") => Ok(()),
            Some("f") => {
                self.run_sql(
                    writer,
                    lock,
                    &format!(
                        "REINDEX INDEX CONCURRENTLY {}.{}",
                        identifier(self.ledger.schema),
                        identifier(index.name)
                    ),
                )?;
                Ok(())
            }
            _ => Err(Failure::Control(Error::History(format!(
                "Migration did not create the expected index {}.{} on {}",
                self.ledger.schema, index.name, index.table
            )))),
        }
    }

    fn standalone(
        &self,
        writer: &mut Session,
        lock: &mut Session,
        script: &str,
    ) -> Result<(), Failure> {
        writer.exec("BEGIN", &[])?;
        if !self.keeps_schema(writer)? {
            return Err(Failure::Unapplied(Error::Connection("Set DIRECT_URL to the PostgreSQL writer to run a standalone migration in the configured schema.".into())));
        }
        writer.prepare_single(script)?;
        self.claim(writer, lock)?;
        writer.exec("COMMIT", &[])?;
        lock.exec("SAVEPOINT before_standalone", &[])?;
        let result = (|| {
            let fence = format!(
                "SELECT 1 FROM {} WHERE id = $1 AND logs = $2 AND finished_at IS NULL
                 AND rolled_back_at IS NULL FOR UPDATE",
                self.ledger.table,
            );
            let fence = lock.exec(&fence, &[Some(&self.id), Some(UNCONFIRMED_LOG)])?;
            if fence.rows.is_empty() {
                return Err(Failure::Control(Error::History(
                    "Migration history changed before its SQL could be applied".into(),
                )));
            }
            // Discard the parameterized query's portal snapshot before a concurrent index build.
            self.check_lock(lock).map_err(Failure::Control)?;
            self.run_sql(writer, lock, script)?;
            if let Some(index) = self.index {
                self.verify_index(writer, lock, index)?;
            }
            Ok(())
        })();
        if result.is_err() {
            lock.set_deadline(Some(Instant::now() + CLEANUP_TIMEOUT));
        }
        lock.exec(
            "ROLLBACK TO SAVEPOINT before_standalone; RELEASE SAVEPOINT before_standalone",
            &[],
        )
        .map_err(|e| Failure::Control(db_error(self.url, &e)))?;
        result?;
        self.checkpoint(writer)
    }

    fn run(&self, writer: &mut Session, lock: &mut Session, script: &str) -> Result<(), Failure> {
        writer.exec("BEGIN", &[])?;
        match self.transactional(writer, lock, script) {
            Ok(()) => {
                writer.exec("COMMIT", &[])?;
                Ok(())
            }
            Err(Failure::Sql(error)) if error.sqlstate.as_deref() == Some("25001") => {
                writer.set_deadline(Some(Instant::now() + CLEANUP_TIMEOUT));
                writer
                    .exec("ROLLBACK", &[])
                    .map_err(|e| Failure::Control(db_error(self.url, &e)))?;
                writer.set_deadline(Some(self.deadline));
                self.standalone(writer, lock, script)
            }
            Err(error) => Err(error),
        }
    }

    fn failed(&self, writer: &mut Session, failure: Failure) -> Result<(), Error> {
        let partial = matches!(&failure, Failure::Partial(_));
        let unapplied = matches!(&failure, Failure::Unapplied(_));
        let (retry, detail, error) = match failure {
            Failure::Unapplied(error) => (false, None, error),
            Failure::Control(error) => return Err(error),
            Failure::Sql(e) | Failure::Partial(e) => {
                let Some(state) = e.sqlstate.as_deref() else {
                    return Err(db_error(self.url, &e));
                };
                let detail = connection::redact(self.url, &e.detail);
                let retry = !partial && matches!(state, "57014" | "55P03" | "40P01");
                (
                    retry,
                    Some(detail.clone()),
                    Error::MigrationFailed {
                        name: self.name.to_owned(),
                        sqlstate: e.sqlstate,
                        detail,
                    },
                )
            }
        };
        let replayable_index = retry && self.index.is_some();
        writer.set_deadline(Some(Instant::now() + CLEANUP_TIMEOUT));
        if writer.exec("ROLLBACK", &[]).is_err() {
            return Err(error);
        }
        let failure = format!(
            "UPDATE {} SET logs = CASE WHEN $1::text IS NULL THEN logs
                WHEN $2::bool THEN $3 || chr(10) || $1 WHEN logs IS NULL THEN $4 || chr(10) || $1
                WHEN logs = $3 AND NOT $5::bool THEN logs || chr(10) || $1 ELSE $1 END,
            rolled_back_at = CASE WHEN (logs IS NULL AND $6::bool) OR $5::bool THEN now() END WHERE id = $7
            AND (logs IS NULL OR logs = $3) AND applied_steps_count = 0 AND rolled_back_at IS NULL AND finished_at IS NULL",
            self.ledger.table,
        );
        writer
            .exec(
                &failure,
                &[
                    detail.as_deref(),
                    boolean(partial),
                    Some(UNCONFIRMED_LOG),
                    Some(TRANSACTION_ROLLED_BACK_LOG),
                    boolean(replayable_index),
                    boolean(retry || unapplied),
                    Some(&self.id),
                ],
            )
            .map_err(|e| db_error(self.url, &e))?;
        Err(error)
    }
}

pub(crate) fn apply(
    url: &str,
    lock: &mut Session,
    writer: &mut Session,
    ledger: &Ledger<'_>,
    script: &Script,
    route: &WriterRoute,
    deadline: Instant,
) -> Result<(), Error> {
    let attempt = Attempt {
        url,
        ledger,
        route,
        id: Uuid::new_v4().to_string(),
        name: &script.name,
        index: replayable_index(&script.name, &script.checksum),
        deadline,
    };
    let start = writer
        .exec(
            &format!(
                "INSERT INTO {} (id, checksum, migration_name) VALUES ($1,$2,$3)",
                ledger.table
            ),
            &[
                Some(&attempt.id),
                Some(&script.checksum),
                Some(&script.name),
            ],
        )
        .map_err(|e| db_error(url, &e))?;
    if start.affected != 1 {
        return Err(Error::History(
            "Could not record the start in migration history".into(),
        ));
    }
    tracing::info!("Applying migration {}", script.name);
    if let Err(err) = attempt.run(writer, lock, script.text.trim_start_matches('\u{feff}')) {
        return attempt.failed(writer, err);
    }
    let finish = format!(
        "UPDATE {} SET finished_at = now() WHERE id = $1 AND rolled_back_at IS NULL
         AND finished_at IS NULL AND applied_steps_count = 1
         RETURNING finished_at IS NOT NULL AND rolled_back_at IS NULL AND applied_steps_count = 1",
        ledger.table,
    );
    let finished = writer
        .exec(&finish, &[Some(&attempt.id)])
        .map_err(|e| db_error(url, &e))?;
    if scalar(&finished) != Some("t") {
        return Err(Error::History(format!(
            "Could not mark migration {} finished in migration history",
            script.name
        )));
    }
    Ok(())
}
