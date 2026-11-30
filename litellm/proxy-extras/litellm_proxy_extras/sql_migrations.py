"""Deploy PostgreSQL migration.sql files using the existing Prisma migration history."""

from __future__ import annotations

import hashlib
import re
import time
from codecs import BOM_UTF8
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Timer
from typing import TYPE_CHECKING, Final, Literal
from uuid import uuid4

from litellm_proxy_extras._logging import logger
from litellm_proxy_extras._redaction import _redact_credentials
from litellm_proxy_extras.migration_lock import (
    PRISMA_LOCK,
    MigrationConnectionError,
    MigrationCoordinator,
    migration_lock,
)
from litellm_proxy_extras.migration_policy import (
    REPLAYABLE_INDEXES,
    MigrationIndex,
    matches_migration_checksum,
    pending_names,
)

if TYPE_CHECKING:
    import psycopg


TRANSACTION_ROLLED_BACK_LOG: Final = "PostgreSQL rolled back the migration transaction."
UNCONFIRMED_LOG: Final = "SQL migration may have committed independently. Verify its effects before resolving."
_RETRYABLE: Final = frozenset({"40P01", "55P03", "57014"})


class ExistingSchema(RuntimeError):
    pass


class InvalidMigrationHistory(RuntimeError):
    pass


class UnfinishedMigration(RuntimeError):
    def __init__(self, name: str, started_at: str, logs: str) -> None:
        super().__init__(f"Migration {name} started at {started_at} has no completion record. {logs}")
        self.name = name
        self.started_at = started_at
        self.logs = logs


class MigrationFailed(RuntimeError):
    def __init__(self, name: str, sqlstate: str | None, detail: str) -> None:
        super().__init__(f"Migration {name} failed ({sqlstate}): {detail}")
        self.name = name
        self.sqlstate = sqlstate
        self.detail = detail


def create_ledger(connection: psycopg.Connection[tuple[object, ...]], schema: str) -> None:
    from psycopg import sql

    connection.execute(
        sql.SQL(
            "CREATE TABLE {} (id varchar(36) PRIMARY KEY NOT NULL, checksum varchar(64) NOT NULL, "
            "finished_at timestamptz, migration_name varchar(255) NOT NULL, logs text, rolled_back_at timestamptz, "
            "started_at timestamptz NOT NULL DEFAULT now(), applied_steps_count integer NOT NULL DEFAULT 0)"
        ).format(sql.Identifier(schema, "_prisma_migrations"))
    )


def ledger_state(
    connection: psycopg.Connection[tuple[object, ...]], schema: str
) -> Literal["missing", "empty", "populated"]:
    from psycopg import sql

    with connection.transaction():
        connection.execute("SET LOCAL row_security = off")
        ledger: Final = sql.Identifier(schema, "_prisma_migrations")
        exists: Final = connection.execute("SELECT to_regclass(%s)", (ledger.as_string(connection),)).fetchone()
        if exists is None or exists[0] is None:
            return "missing"
        row: Final = connection.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(ledger)).fetchone()
        return "populated" if row is not None else "empty"


def _has_user_tables(connection: psycopg.Connection[tuple[object, ...]], schema: str) -> bool:
    tables: Final = connection.execute(
        "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND c.relname <> '_prisma_migrations' "
        "AND lower(c.relname) NOT IN ('spatial_ref_sys', 'geometry_columns', 'geography_columns', "
        "'raster_columns', 'raster_overviews') LIMIT 1",
        (schema,),
    ).fetchone()
    return tables is not None


def schema_needs_baseline(connection: psycopg.Connection[tuple[object, ...]], schema: str) -> bool:
    return ledger_state(connection, schema) != "populated" and _has_user_tables(connection, schema)


def _ensure_ledger(connection: psycopg.Connection[tuple[object, ...]], schema: str, *, baseline: bool) -> None:
    from psycopg import sql

    state: Final = ledger_state(connection, schema)
    if state == "populated":
        return
    if not baseline and _has_user_tables(connection, schema):
        raise ExistingSchema(f"Database schema {schema} is not empty and has no migration history")
    if state == "empty":
        return
    namespace: Final = connection.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (schema,)).fetchone()
    if namespace is None:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    create_ledger(connection, schema)


@dataclass(frozen=True, slots=True)
class _Writer:
    connection: psycopg.Connection[tuple[object, ...]]
    coordinator: MigrationCoordinator
    schema: str
    search_path: str

    def keeps_schema(self) -> bool:
        routed: Final = self.connection.execute(
            "SELECT current_setting('search_path') = %s OR (%s AND "
            "current_schemas(true) = ARRAY['pg_catalog', 'public']::name[])",
            (self.search_path, self.schema == "public"),
        ).fetchone()
        return routed == (True,)


@contextmanager
def _writer(database_url: str, schema: str) -> Iterator[_Writer]:
    with migration_lock(database_url, PRISMA_LOCK) as coordinator:
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import conninfo_to_dict

        coordinator.release_statement_snapshot()
        # A pooler can silently discard startup options. The unique path lets the standalone
        # command verify that its requested schema follows the client across backend checkouts.
        sentinel: Final = f"litellm_{uuid4().hex}"
        search_path: Final = sql.SQL("{}, {}").format(sql.Identifier(schema), sql.Identifier(sentinel)).as_string()
        argument: Final = re.sub(r"([\\\s])", r"\\\1", search_path)
        options: Final = f"{conninfo_to_dict(database_url).get('options', '')} -csearch_path={argument}"

        def connect() -> psycopg.Connection[tuple[object, ...]]:
            try:
                return psycopg.connect(
                    database_url,
                    connect_timeout=10,
                    autocommit=True,
                    client_encoding="utf8",
                    prepare_threshold=None,
                    options=options,
                )
            except psycopg.OperationalError:
                return psycopg.connect(
                    database_url, connect_timeout=10, autocommit=True, client_encoding="utf8", prepare_threshold=None
                )

        try:
            with connect() as connection:
                yield _Writer(connection, coordinator, schema, search_path)
        except psycopg.OperationalError as exc:
            raise MigrationConnectionError(_redact_credentials(str(exc))) from None
        except psycopg.Error as exc:
            raise RuntimeError(_redact_credentials(str(exc))) from None


@contextmanager
def _deadline(connection: psycopg.Connection[tuple[object, ...]], deadline: float) -> Iterator[Callable[[], None]]:
    import psycopg

    remaining: Final = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("SQL migration deploy timed out")
    done: Final = Event()

    def cancel() -> None:
        # A cancel arriving between statements can miss the query that needs to stop.
        while not done.is_set():
            connection.cancel_safe()
            done.wait(0.1)

    timer: Final = Timer(remaining, cancel)

    def stop() -> None:
        done.set()
        timer.cancel()
        timer.join()

    timer.start()
    try:
        yield stop
    except psycopg.errors.QueryCanceled:
        if time.monotonic() >= deadline:
            raise TimeoutError("SQL migration deploy timed out") from None
        raise
    finally:
        stop()


class _TransactionEnded(Exception):
    def __init__(self, error: psycopg.Error) -> None:
        super().__init__()
        self.error = error


@contextmanager
def _verify_rollback(connection: psycopg.Connection[tuple[object, ...]], record: str) -> Iterator[None]:
    import psycopg
    from psycopg import sql

    savepoint: Final = sql.Identifier(f"litellm_{record}")
    connection.execute(sql.SQL("SAVEPOINT {}").format(savepoint))
    try:
        yield
    except psycopg.Error as exc:
        if connection.broken or connection.closed:
            raise
        try:
            connection.execute(sql.SQL("ROLLBACK TO SAVEPOINT {}").format(savepoint))
        except psycopg.Error:
            # A script can roll back the claim, commit a later statement, and then fail.
            # Only PostgreSQL's original savepoint proves no intervening transaction committed.
            raise _TransactionEnded(exc) from None
        raise


def execute_atomically(connection: psycopg.Connection[tuple[object, ...]], script: str) -> None:
    """Execute SQL under PostgreSQL's prohibition on transaction control inside a function."""
    from psycopg import sql

    body: Final = sql.SQL("BEGIN EXECUTE {}; END").format(sql.Literal(script)).as_string(connection)
    connection.execute(sql.SQL("DO LANGUAGE plpgsql {}").format(sql.Literal(body)))


def _execute_script(
    writer: _Writer,
    source: bytes,
    record: str,
    packaged_index: MigrationIndex | None,
    deadline: float,
) -> None:
    import psycopg
    from psycopg import sql

    connection: Final = writer.connection
    coordinator: Final = writer.coordinator
    ledger: Final = sql.Identifier(writer.schema, "_prisma_migrations")

    def checkpoint() -> None:
        row: Final = connection.execute(
            sql.SQL(
                "UPDATE {} SET applied_steps_count = 1, logs = NULL WHERE id = %s "
                "AND rolled_back_at IS NULL AND finished_at IS NULL "
                "RETURNING applied_steps_count, logs, rolled_back_at, finished_at"
            ).format(ledger),
            (record,),
        ).fetchone()
        if row != (1, None, None, None):
            raise RuntimeError("Could not record the completed SQL step in migration history")

    def claim() -> None:
        result: Final = connection.execute(
            sql.SQL("UPDATE {} SET logs = %s WHERE id = %s AND rolled_back_at IS NULL AND finished_at IS NULL").format(
                ledger
            ),
            (UNCONFIRMED_LOG, record),
        )
        if result.rowcount != 1:
            raise RuntimeError("Migration history changed before its SQL could be applied")
        coordinator.check_connection()

    try:
        with connection.transaction():
            claim()
            with _verify_rollback(connection, record):
                pinned: Final = writer.keeps_schema()
                connection.execute(sql.SQL("SET LOCAL search_path TO {}").format(sql.Identifier(writer.schema)))
                if pinned:
                    connection.execute(source, prepare=False)
                else:
                    try:
                        execute_atomically(connection, source.decode("utf-8"))
                    except (psycopg.errors.InvalidTransactionTermination, psycopg.errors.FeatureNotSupported) as exc:
                        if (
                            exc.sqlstate == "0A000"
                            and exc.diag.message_primary != "EXECUTE of transaction commands is not implemented"
                        ):
                            raise
                        raise MigrationConnectionError(
                            "Set DIRECT_URL to the PostgreSQL writer to run a migration with transaction control "
                            "in the configured schema."
                        ) from None
                coordinator.check_connection()
                checkpoint()
    except psycopg.errors.ActiveSqlTransaction:
        # PostgreSQL requires commands such as CREATE INDEX CONCURRENTLY to run alone.
        # The extended protocol rejects a multi-statement file before executing it.
        if not writer.keeps_schema():
            raise MigrationConnectionError(
                "Set DIRECT_URL to the PostgreSQL writer to run a standalone migration in the configured schema."
            ) from None
        claim()
        with coordinator.connection.transaction(force_rollback=True):
            with _deadline(coordinator.connection, deadline):
                owned: Final = coordinator.connection.execute(
                    sql.SQL(
                        "SELECT 1 FROM {} WHERE id = %s AND logs = %s AND finished_at IS NULL "
                        "AND rolled_back_at IS NULL FOR UPDATE"
                    ).format(ledger),
                    (record, UNCONFIRMED_LOG),
                ).fetchone()
                if owned is None:
                    raise RuntimeError("Migration history changed before its SQL could be applied")
                coordinator.release_statement_snapshot()
            connection.execute(source, prepare=True)
            if packaged_index is not None:
                _ensure_valid_index(writer, packaged_index)
        coordinator.check_connection()
        checkpoint()


def _ensure_valid_index(writer: _Writer, index: MigrationIndex) -> None:
    from psycopg import sql

    with writer.connection.transaction():
        writer.connection.execute("SET LOCAL quote_all_identifiers = off")
        writer.connection.execute("SET LOCAL search_path TO pg_catalog")
        found: Final = writer.connection.execute(
            "SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
            "CROSS JOIN LATERAL (SELECT pg_get_indexdef(i.indexrelid) AS actual, "
            "format('CREATE INDEX %%I ON %%I.%%I USING %%s', c.relname, n.nspname, t.relname, %s::text) AS expected) d "
            "WHERE n.nspname = %s AND c.relname = %s AND t.relname = %s "
            "AND pg_get_expr(i.indpred, i.indrelid) IS NOT DISTINCT FROM %s "
            "AND (actual = expected OR starts_with(actual, expected || ' WHERE ') "
            "OR starts_with(actual, expected || ' WITH (') OR starts_with(actual, expected || ' TABLESPACE '))",
            (index.definition, writer.schema, index.name, index.table, index.predicate),
        ).fetchone()
    if found is None:
        raise RuntimeError(f"Migration did not create the expected index {writer.schema}.{index.name} on {index.table}")
    if found == (False,):
        writer.connection.execute(
            sql.SQL("REINDEX INDEX CONCURRENTLY {}").format(sql.Identifier(writer.schema, index.name))
        )


def _apply(
    writer: _Writer,
    path: Path,
    deadline: float,
    stop_timer: Callable[[], None],
) -> None:
    import psycopg
    from psycopg import sql

    name: Final = path.parent.name
    script: Final = path.read_bytes()
    checksum: Final = hashlib.sha256(script).hexdigest()
    source: Final = script.removeprefix(BOM_UTF8)
    connection: Final = writer.connection
    ledger: Final = sql.Identifier(writer.schema, "_prisma_migrations")
    record: Final = str(uuid4())
    if time.monotonic() >= deadline:
        raise TimeoutError("SQL migration deploy timed out before applying " + name)
    connection.execute(
        sql.SQL("INSERT INTO {} (id, checksum, migration_name) VALUES (%s, %s, %s)").format(ledger),
        (record, checksum, name),
    )
    logger.info("Applying migration %s", name)
    index: Final = REPLAYABLE_INDEXES.get((name, checksum))
    try:
        _execute_script(writer, source, record, index, deadline)
    except (TimeoutError, MigrationConnectionError) as exc:
        replayable: Final = isinstance(exc, TimeoutError) and index is not None
        stop_timer()
        with _deadline(connection, time.monotonic() + 5):
            connection.execute(
                sql.SQL(
                    "UPDATE {} SET rolled_back_at = now() WHERE id = %s AND (logs IS NULL OR (%s AND logs = %s)) "
                    "AND applied_steps_count = 0 AND rolled_back_at IS NULL AND finished_at IS NULL"
                ).format(ledger),
                (record, replayable, UNCONFIRMED_LOG),
            )
        raise
    except (psycopg.Error, _TransactionEnded) as failure:
        unconfirmed: Final = isinstance(failure, _TransactionEnded)
        error: Final = failure.error if isinstance(failure, _TransactionEnded) else failure
        if connection.broken or connection.closed:
            raise MigrationConnectionError(_redact_credentials(str(error))) from None
        detail: Final = _redact_credentials(str(error))
        retryable: Final = not unconfirmed and error.sqlstate in _RETRYABLE
        stop_timer()
        with _deadline(connection, time.monotonic() + 5):
            connection.execute(
                sql.SQL(
                    "UPDATE {} SET logs = CASE WHEN %(unconfirmed)s THEN %(marker)s || chr(10) "
                    "WHEN logs IS NULL THEN %(rolled_back_note)s || chr(10) "
                    "WHEN logs = %(marker)s AND NOT %(replayable)s "
                    "THEN logs || chr(10) ELSE '' END || %(detail)s, "
                    "rolled_back_at = CASE WHEN %(retryable)s AND (logs IS NULL OR %(replayable)s) THEN now() END "
                    "WHERE id = %(record)s AND (logs IS NULL OR logs = %(marker)s) AND applied_steps_count = 0 "
                    "AND rolled_back_at IS NULL AND finished_at IS NULL"
                ).format(ledger),
                {
                    "marker": UNCONFIRMED_LOG,
                    "rolled_back_note": TRANSACTION_ROLLED_BACK_LOG,
                    "unconfirmed": unconfirmed,
                    "retryable": retryable,
                    "replayable": retryable and index is not None,
                    "detail": detail,
                    "record": record,
                },
            )
        raise MigrationFailed(name, error.sqlstate, detail) from None
    finished: Final = connection.execute(
        sql.SQL(
            "UPDATE {} SET finished_at = now() WHERE id = %s AND rolled_back_at IS NULL "
            "AND finished_at IS NULL AND applied_steps_count = 1 "
            "RETURNING finished_at IS NOT NULL AND rolled_back_at IS NULL AND applied_steps_count = 1"
        ).format(ledger),
        (record,),
    ).fetchone()
    if finished != (True,):
        raise RuntimeError(f"Could not mark migration {name} finished in migration history")


def deploy(database_url: str, schema: str, migrations_dir: Path, timeout: float) -> int:
    with _writer(database_url, schema) as writer:
        deadline: Final = time.monotonic() + timeout
        with _deadline(writer.connection, deadline) as stop_timer:
            pending: Final = _pending(writer.connection, schema, migrations_dir)
            for migration in pending:
                _apply(writer, migration, deadline, stop_timer)
            return len(pending)


def _pending(connection: psycopg.Connection[tuple[object, ...]], schema: str, migrations_dir: Path) -> tuple[Path, ...]:
    from psycopg import sql

    ledger: Final = sql.Identifier(schema, "_prisma_migrations")
    with connection.transaction():
        _ensure_ledger(connection, schema, baseline=False)
        failed: Final = connection.execute(
            sql.SQL(
                "SELECT migration_name, started_at::text, coalesce(logs, '') FROM {} "
                "WHERE finished_at IS NULL AND rolled_back_at IS NULL ORDER BY started_at LIMIT 1"
            ).format(ledger)
        ).fetchone()
        if failed:
            raise UnfinishedMigration(str(failed[0]), str(failed[1]), _redact_credentials(str(failed[2])))
        return pending_scripts(connection, schema, migrations_dir, has_history=True)


def pending_scripts(
    connection: psycopg.Connection[tuple[object, ...]], schema: str, migrations_dir: Path, *, has_history: bool
) -> tuple[Path, ...]:
    from psycopg import sql

    query: Final = sql.SQL(
        "SELECT migration_name, checksum FROM {} WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL"
    ).format(sql.Identifier(schema, "_prisma_migrations"))
    applied: Final = connection.execute(query).fetchall() if has_history else ()
    scripts: Final = {p.name: p / "migration.sql" for p in migrations_dir.iterdir() if p.is_dir()}
    for script in scripts.values():
        if not script.is_file():
            raise FileNotFoundError(f"Missing migration SQL file: {script}")
    for name, checksum in applied:
        if (path := scripts.get(str(name))) is not None:
            _verify_finished_script(path, str(checksum))
    return tuple(scripts[name] for name in pending_names(scripts, (str(row[0]) for row in applied)))


def _verify_finished_script(path: Path, checksum: str) -> None:
    source: Final = path.read_bytes()
    if not matches_migration_checksum(path.parent.name, source, checksum):
        raise InvalidMigrationHistory(
            f"Migration {path.parent.name} has an unrecognized checksum. "
            f"History records {checksum}, but {path} has SHA-256 {hashlib.sha256(source).hexdigest()}. "
            "Verify the applied SQL and restore the matching migration file before retrying."
        )


def resolve(
    database_url: str,
    schema: str,
    migrations_dir: Path,
    name: str,
    *,
    applied: bool,
    expected_started_at: str | None = None,
) -> None:
    with migration_lock(database_url, PRISMA_LOCK) as coordinator:
        from psycopg import sql

        connection: Final = coordinator.connection
        ledger: Final = sql.Identifier(schema, "_prisma_migrations")
        if applied:
            if name in ("", ".", "..") or Path(name).name != name or "\\" in name:
                raise ValueError("Invalid migration directory name")
            _ensure_ledger(connection, schema, baseline=True)
            existing: Final = connection.execute(
                sql.SQL(
                    "SELECT 1 FROM {} WHERE migration_name = %s AND finished_at IS NOT NULL AND rolled_back_at IS NULL"
                ).format(ledger),
                (name,),
            ).fetchone()
            if existing:
                return
        updated: Final = connection.execute(
            sql.SQL(
                "UPDATE {} SET rolled_back_at = now() WHERE migration_name = %s AND finished_at IS NULL "
                "AND rolled_back_at IS NULL AND (%s::timestamptz IS NULL OR (started_at = %s::timestamptz "
                "AND applied_steps_count = 0 AND NOT starts_with(coalesce(logs, ''), %s)))"
            ).format(ledger),
            (name, expected_started_at, expected_started_at, UNCONFIRMED_LOG),
        )
        if applied:
            script: Final = (migrations_dir / name / "migration.sql").read_bytes()
            connection.execute(
                sql.SQL("INSERT INTO {} (id, checksum, migration_name, finished_at) VALUES (%s, %s, %s, now())").format(
                    ledger
                ),
                (str(uuid4()), hashlib.sha256(script).hexdigest(), name),
            )
        elif updated.rowcount == 0 and expected_started_at is None:
            raise RuntimeError(f"Migration {name} has no unfinished record to roll back")
