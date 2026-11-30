//! Keeps each SQL script and its success checkpoint atomic where PostgreSQL allows it.

use std::time::Duration;

use sqlx::{
    AssertSqlSafe, Connection, Executor, PgConnection, Row, SqlSafeStr, postgres::PgDatabaseError,
};
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};
use uuid::Uuid;

use crate::{
    Error, TRANSACTION_ROLLED_BACK_LOG, UNCONFIRMED_LOG, WriterRoute, connection, db_error,
    identifier,
    ledger::{Ledger, Script},
    policy::{MigrationIndex, replayable_index},
    raw,
};

enum Failure {
    Sql(sqlx::Error),
    Partial(sqlx::Error),
    Control(Error),
}

impl From<sqlx::Error> for Failure {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(error)
    }
}

fn sqlstate(error: &sqlx::Error) -> Option<&str> {
    error
        .as_database_error()?
        .try_downcast_ref::<PgDatabaseError>()
        .map(PgDatabaseError::code)
}

/// Fences an attempt by its ledger row. Each artifact and diagnostic belongs to this UUID.
struct Attempt<'a> {
    url: &'a str,
    schema: &'a str,
    table: &'a str,
    route: &'a WriterRoute,
    record: Uuid,
    name: &'a str,
    index: Option<MigrationIndex>,
    deadline: Instant,
}

impl Attempt<'_> {
    async fn keeps_schema(&self, conn: &mut PgConnection) -> Result<bool, Failure> {
        Ok(sqlx::query_scalar!(
            r#"SELECT current_setting('search_path') = $1 OR ($2 AND current_schemas(true) = ARRAY['pg_catalog','public']::name[]) AS "routed!""#,
            self.route.search_path, self.schema == "public"
        ).fetch_one(conn).await?)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the ledger uses a runtime-quoted schema"
    )]
    async fn claim(
        &self,
        writer: &mut PgConnection,
        lock: &mut PgConnection,
    ) -> Result<(), Failure> {
        let row: Option<bool> = sqlx::query_scalar(AssertSqlSafe(format!("UPDATE {} SET logs = $1 WHERE id = $2 AND rolled_back_at IS NULL AND finished_at IS NULL RETURNING logs = $1", self.table)))
            .bind(UNCONFIRMED_LOG).bind(self.record.to_string()).fetch_optional(writer).await?;
        if row != Some(true) {
            return Err(Failure::Control(Error::History(
                "Migration history changed before its SQL could be applied".into(),
            )));
        }
        raw(lock, "SELECT 1")
            .await
            .map_err(|e| Failure::Control(db_error(self.url, &e)))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the ledger uses a runtime-quoted schema and the checkpoint also runs after explicit COMMIT"
    )]
    async fn checkpoint(&self, conn: &mut PgConnection) -> Result<(), Failure> {
        let updated = sqlx::raw_sql(AssertSqlSafe(format!(
            "UPDATE {} SET applied_steps_count = 1, logs = NULL WHERE id = '{}' AND rolled_back_at IS NULL AND finished_at IS NULL \
             RETURNING applied_steps_count = 1 AND logs IS NULL AND rolled_back_at IS NULL AND finished_at IS NULL", self.table, self.record
        ))).fetch_optional(conn).await?;
        if updated.map(|row| row.try_get::<bool, _>(0)).transpose()? != Some(true) {
            return Err(Failure::Control(Error::History(
                "Could not record the completed SQL step in migration history".into(),
            )));
        }
        Ok(())
    }

    async fn execute_sql(
        &self,
        conn: &mut PgConnection,
        lock: &mut PgConnection,
        sql: &str,
    ) -> Result<(), Failure> {
        if Instant::now() >= self.deadline {
            return Err(Failure::Control(Error::Timeout));
        }
        // SQLx has no wire cancellation handle. Match the exact in-flight attempt on the server,
        // including through a transaction pooler where the next command may reach another backend.
        let prefix = format!("/*litellm-migration:{}*/", self.record);
        let statement = format!("{prefix} {sql}");
        let running = raw(conn, statement);
        tokio::pin!(running);
        tokio::select! {
            biased;
            result = &mut running => return result.map_err(Failure::Sql),
            () = sleep_until(self.deadline) => (),
        }
        tokio::select! {
            result = running => result.map_err(Failure::Sql),
            result = self.cancel_until_complete(lock, &prefix) => result.map_err(|e| Failure::Control(db_error(self.url, &e))),
        }
    }

    async fn cancel_until_complete(
        &self,
        lock: &mut PgConnection,
        prefix: &str,
    ) -> Result<(), sqlx::Error> {
        loop {
            raw(lock, "SELECT pg_stat_clear_snapshot()").await?;
            sqlx::query_scalar!(
                r#"SELECT pg_cancel_backend(pid) AS "canceled!" FROM pg_stat_activity WHERE datname = current_database()
                   AND pid <> pg_backend_pid() AND ((state = 'active' AND starts_with(query, $1))
                       OR (state = 'disabled' AND application_name = $2))"#,
                prefix, self.route.application_name
            ).persistent(false).fetch_all(&mut *lock).await?;
            raw(lock, "SELECT 1").await?;
            sleep(Duration::from_millis(50)).await;
        }
    }

    async fn in_transaction(
        &self,
        conn: &mut PgConnection,
        lock: &mut PgConnection,
        script: &str,
    ) -> Result<(), Failure> {
        let remaining = self
            .deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .clamp(1, i32::MAX as u128) as i64;
        sqlx::query_scalar!(
            r#"SELECT set_config('statement_timeout', least(nullif(setting,'0')::bigint, $1::bigint)::text, true) AS "timeout!"
               FROM pg_settings WHERE name = 'statement_timeout'"#, remaining
        ).fetch_one(&mut *conn).await?;
        self.claim(conn, lock).await?;
        let savepoint = identifier(&format!("litellm_{}", self.record));
        raw(conn, format!("SAVEPOINT {savepoint}")).await?;
        let pinned = self.keeps_schema(conn).await?;
        raw(
            conn,
            format!("SET LOCAL search_path TO {}", identifier(self.schema)),
        )
        .await?;
        let protected;
        let sql = if pinned {
            script
        } else {
            protected = sqlx::query_scalar!(r#"SELECT pg_catalog.format('DO LANGUAGE plpgsql %L', pg_catalog.format('BEGIN EXECUTE %L; END', $1::text)) AS "script!""#, script).fetch_one(&mut *conn).await?;
            &protected
        };
        match self.execute_sql(conn, lock, sql).await {
            Err(Failure::Sql(error)) => {
                if !pinned
                    && (sqlstate(&error) == Some("2D000")
                        || (sqlstate(&error) == Some("0A000")
                            && error.as_database_error().is_some_and(|e| {
                                e.message() == "EXECUTE of transaction commands is not implemented"
                            })))
                {
                    return Err(Failure::Control(Error::Connection("Set DIRECT_URL to the PostgreSQL writer to run a migration with transaction control in the configured schema.".into())));
                }
                // ROLLBACK inside a script can erase the claim before a later COMMIT. Only the
                // original savepoint proves that every statement rolled back with this attempt.
                return if raw(conn, format!("ROLLBACK TO SAVEPOINT {savepoint}"))
                    .await
                    .is_ok()
                {
                    Err(Failure::Sql(error))
                } else {
                    Err(Failure::Partial(error))
                };
            }
            other => other?,
        }
        raw(lock, "SELECT 1")
            .await
            .map_err(|e| Failure::Control(db_error(self.url, &e)))?;
        self.checkpoint(conn).await
    }

    async fn verify_index(
        &self,
        conn: &mut PgConnection,
        lock: &mut PgConnection,
        index: MigrationIndex,
    ) -> Result<(), Failure> {
        let mut tx = conn.begin().await?;
        raw(
            &mut tx,
            "SET LOCAL quote_all_identifiers = off; SET LOCAL search_path TO pg_catalog",
        )
        .await?;
        let found: Option<bool> = sqlx::query_scalar!(
            r#"SELECT i.indisvalid AS "valid!" FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
             JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
             CROSS JOIN LATERAL (SELECT pg_get_indexdef(i.indexrelid) AS actual,
             format('CREATE INDEX %I ON %I.%I USING %s', c.relname, n.nspname, t.relname, $1::text) AS expected) d
             WHERE n.nspname = $2 AND c.relname = $3 AND t.relname = $4
             AND pg_get_expr(i.indpred, i.indrelid) IS NOT DISTINCT FROM $5
             AND (actual = expected OR starts_with(actual, expected || ' WHERE ')
             OR starts_with(actual, expected || ' WITH (') OR starts_with(actual, expected || ' TABLESPACE '))"#,
            index.definition, self.schema, index.name, index.table, index.predicate
        )
            .fetch_optional(&mut *tx).await?;
        tx.commit().await?;
        match found {
            Some(true) => Ok(()),
            Some(false) => {
                self.execute_sql(
                    conn,
                    lock,
                    &format!(
                        "REINDEX INDEX CONCURRENTLY {}.{}",
                        identifier(self.schema),
                        identifier(index.name)
                    ),
                )
                .await
            }
            None => Err(Failure::Control(Error::History(format!(
                "Migration did not create the expected index {}.{} on {}",
                self.schema, index.name, index.table
            )))),
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the row fence uses the runtime-quoted ledger"
    )]
    async fn standalone(
        &self,
        conn: &mut PgConnection,
        lock: &mut PgConnection,
        script: &str,
    ) -> Result<(), Failure> {
        let mut claim = conn.begin().await?;
        if !self.keeps_schema(&mut claim).await? {
            return Err(Failure::Control(Error::Connection("Set DIRECT_URL to the PostgreSQL writer to run a standalone migration in the configured schema.".into())));
        }
        // Parse while the backend is pinned. PostgreSQL rejects multi-statement input here.
        // The standalone execution then needs no prepared state across pool checkouts.
        claim
            .prepare(AssertSqlSafe(script.to_owned()).into_sql_str())
            .await?;
        self.claim(&mut claim, lock).await?;
        claim.commit().await?;
        raw(lock, "SAVEPOINT before_standalone").await?;
        let owned: Option<i32> = sqlx::query_scalar(AssertSqlSafe(format!("SELECT 1 FROM {} WHERE id = $1 AND logs = $2 AND finished_at IS NULL AND rolled_back_at IS NULL FOR UPDATE", self.table)))
            .bind(self.record.to_string()).bind(UNCONFIRMED_LOG).fetch_optional(&mut *lock).await?;
        if owned.is_none() {
            return Err(Failure::Control(Error::History(
                "Migration history changed before its SQL could be applied".into(),
            )));
        }
        // A prepared portal's snapshot can otherwise block CREATE INDEX CONCURRENTLY.
        raw(lock, "SELECT 1").await?;
        let result: Result<(), Failure> = async {
            self.execute_sql(conn, lock, script).await?;
            if let Some(index) = self.index {
                self.verify_index(conn, lock, index).await?;
            }
            Ok(())
        }
        .await;
        raw(
            lock,
            "ROLLBACK TO SAVEPOINT before_standalone; RELEASE SAVEPOINT before_standalone",
        )
        .await
        .map_err(|e| Failure::Control(db_error(self.url, &e)))?;
        result?;
        self.checkpoint(conn).await
    }

    async fn run(
        &self,
        conn: &mut PgConnection,
        lock: &mut PgConnection,
        script: &str,
    ) -> Result<(), Failure> {
        raw(conn, "BEGIN").await?;
        match self.in_transaction(conn, lock, script).await {
            Ok(()) => {
                raw(conn, "COMMIT").await?;
                Ok(())
            }
            Err(err) => {
                raw(conn, "ROLLBACK")
                    .await
                    .map_err(|e| Failure::Control(db_error(self.url, &e)))?;
                if matches!(&err, Failure::Sql(e) if sqlstate(e) == Some("25001")) {
                    self.standalone(conn, lock, script).await
                } else {
                    Err(err)
                }
            }
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the diagnostic updates the runtime-quoted ledger"
    )]
    async fn failed(&self, conn: &mut PgConnection, failure: Failure) -> Result<(), Error> {
        let partial = matches!(&failure, Failure::Partial(_));
        let (retry, detail, safe_without_marker, error) = match failure {
            Failure::Control(control) => {
                if !matches!(control, Error::Connection(_) | Error::Timeout) {
                    return Err(control);
                }
                (
                    matches!(control, Error::Timeout) && self.index.is_some(),
                    None,
                    true,
                    control,
                )
            }
            Failure::Sql(error) | Failure::Partial(error) => {
                let Some(pg) = error
                    .as_database_error()
                    .and_then(|e| e.try_downcast_ref::<PgDatabaseError>())
                else {
                    return Err(db_error(self.url, &error));
                };
                let state = pg.code();
                let detail = connection::redact(
                    self.url,
                    &match pg.detail() {
                        Some(detail) => format!("{}\nDETAIL:  {detail}", pg.message()),
                        None => pg.message().to_owned(),
                    },
                );
                let retry = !partial && matches!(state, "57014" | "55P03" | "40P01");
                (
                    retry && self.index.is_some(),
                    Some(detail.clone()),
                    retry,
                    Error::MigrationFailed {
                        name: self.name.to_owned(),
                        sqlstate: Some(state.to_owned()),
                        detail,
                    },
                )
            }
        };
        let mut cleanup = conn.begin().await.map_err(|e| db_error(self.url, &e))?;
        sqlx::query(AssertSqlSafe(format!("UPDATE {} SET logs = CASE WHEN $1::text IS NULL THEN logs \
                WHEN $2 THEN $3 || chr(10) || $1 WHEN logs IS NULL THEN $4 || chr(10) || $1 \
                WHEN logs = $3 AND NOT $5 THEN logs || chr(10) || $1 ELSE $1 END, \
            rolled_back_at = CASE WHEN (logs IS NULL AND $6) OR $5 THEN now() END WHERE id = $7 \
            AND (logs IS NULL OR logs = $3) AND applied_steps_count = 0 AND rolled_back_at IS NULL AND finished_at IS NULL", self.table)))
            .bind(detail).bind(partial).bind(UNCONFIRMED_LOG).bind(TRANSACTION_ROLLED_BACK_LOG)
            .bind(retry).bind(safe_without_marker).bind(self.record.to_string()).execute(&mut *cleanup).await.map_err(|e| db_error(self.url,&e))?;
        cleanup.commit().await.map_err(|e| db_error(self.url, &e))?;
        Err(error)
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "start and finish records use the runtime-quoted ledger"
)]
pub(crate) async fn apply(
    url: &str,
    lock: &mut PgConnection,
    writer: &mut PgConnection,
    ledger: &Ledger<'_>,
    script: &Script,
    route: &WriterRoute,
    deadline: Instant,
) -> Result<(), Error> {
    let attempt = Attempt {
        url,
        schema: ledger.schema,
        table: &ledger.table,
        route,
        record: Uuid::new_v4(),
        name: &script.name,
        index: replayable_index(&script.name, &script.checksum),
        deadline,
    };
    let insert = async {
        let mut tx = writer.begin().await.map_err(|e| db_error(url, &e))?;
        let inserted = sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {} (id, checksum, migration_name) VALUES ($1,$2,$3)",
            ledger.table
        )))
        .bind(attempt.record.to_string())
        .bind(&script.checksum)
        .bind(&script.name)
        .execute(&mut *tx)
        .await
        .map_err(|e| db_error(url, &e))?;
        if inserted.rows_affected() != 1 {
            return Err(Error::History(
                "Could not record the start in migration history".into(),
            ));
        }
        tx.commit().await.map_err(|e| db_error(url, &e))
    };
    timeout_at(deadline, insert)
        .await
        .map_err(|_| Error::Timeout)??;
    tracing::info!("Applying migration {}", script.name);
    let result = timeout_at(
        deadline + Duration::from_secs(3),
        attempt.run(writer, lock, script.text.trim_start_matches('\u{feff}')),
    )
    .await
    .map_err(|_| Error::Timeout)?;
    if let Err(failure) = result {
        return timeout(Duration::from_secs(5), attempt.failed(writer, failure))
            .await
            .map_err(|_| Error::Timeout)?;
    }
    let finish = sqlx::raw_sql(AssertSqlSafe(format!(
        "UPDATE {} SET finished_at = now() WHERE id = '{}' AND rolled_back_at IS NULL AND finished_at IS NULL AND applied_steps_count = 1 \
         RETURNING finished_at IS NOT NULL AND rolled_back_at IS NULL AND applied_steps_count = 1",
        ledger.table, attempt.record
    )));
    let finished = timeout_at(deadline, finish.fetch_optional(writer))
        .await
        .map_err(|_| Error::Timeout)?
        .and_then(|row| row.map(|r| r.try_get::<bool, _>(0)).transpose())
        .map_err(|e| db_error(url, &e))?;
    if finished != Some(true) {
        return Err(Error::History(format!(
            "Could not mark migration {} finished in migration history",
            script.name
        )));
    }
    Ok(())
}
