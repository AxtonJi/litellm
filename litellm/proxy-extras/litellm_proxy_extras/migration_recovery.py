import hashlib
import re
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final
from uuid import uuid4

from litellm_proxy_extras import prisma_toolchain
from litellm_proxy_extras._logging import logger
from litellm_proxy_extras._redaction import _redact_credentials
from litellm_proxy_extras.migration_lock import MigrationCoordinator
from litellm_proxy_extras.migration_policy import SUPERSEDED_CHECKSUMS, matches_migration_checksum
from litellm_proxy_extras.sql_migrations import (
    TRANSACTION_ROLLED_BACK_LOG,
    UNCONFIRMED_LOG,
    create_ledger,
    ledger_state,
)

if TYPE_CHECKING:
    import psycopg


@dataclass(frozen=True, slots=True)
class MigrationProgress:
    checksum: str
    applied_steps_count: int
    logs: str
    id: str = ""
    finished: bool = False

    def confirms_completion(self, name: str, script: bytes) -> bool:
        return (
            self.applied_steps_count == 1
            and not self.logs.strip()
            and matches_migration_checksum(name, script, self.checksum)
        )


def _migration_records(
    connection: "psycopg.Connection[tuple[object, ...]]", schema: str, migration: Path
) -> tuple[MigrationProgress, ...]:
    from psycopg import sql
    from psycopg.rows import class_row

    connection.execute("SET LOCAL row_security = off")
    with connection.cursor(row_factory=class_row(MigrationProgress)) as cursor:
        records: Final = cursor.execute(
            sql.SQL(
                "SELECT id, checksum, applied_steps_count, coalesce(logs, '') AS logs, "
                "finished_at IS NOT NULL AS finished FROM {} "
                "WHERE migration_name = %s AND rolled_back_at IS NULL FOR UPDATE"
            ).format(sql.Identifier(schema, "_prisma_migrations")),
            (migration.parent.name,),
        ).fetchall()
    return tuple(records)


def migration_script(directory: str, name: str) -> Path | None:
    if Path(name).name != name or "\\" in name or name in ("", ".", ".."):
        return None
    path: Final = Path(directory) / "migrations" / name / "migration.sql"
    return path if path.is_file() else None


def recover_completed_migration(coordinator: MigrationCoordinator, schema: str, migration: Path) -> bool:
    """Finish a proven successful row without erasing its durable completion evidence.

    The caller commits the ledger update before attempting another migration.
    """
    from psycopg import sql

    coordinator.acquire_prisma_lock()
    records: Final = _migration_records(coordinator.connection, schema, migration)
    unfinished: Final = tuple(record for record in records if not record.finished)
    script: Final = migration.read_bytes()
    if not unfinished:
        return any(matches_migration_checksum(migration.parent.name, script, record.checksum) for record in records)
    if len(records) != 1 or not unfinished[0].confirms_completion(migration.parent.name, script):
        return False
    progress: Final = unfinished[0]
    result: Final = coordinator.connection.execute(
        sql.SQL(
            "UPDATE {} SET finished_at = current_timestamp "
            "WHERE id = %s AND checksum = %s AND applied_steps_count = 1 "
            "AND finished_at IS NULL AND rolled_back_at IS NULL AND coalesce(logs, '') = %s"
        ).format(sql.Identifier(schema, "_prisma_migrations")),
        (progress.id, progress.checksum, progress.logs),
    )
    if result.rowcount != 1:
        raise RuntimeError("Could not complete the confirmed migration history row; retry startup.")
    logger.info("Completed migration %s using its successful SQL step and matching checksum", migration.parent.name)
    return True


_PRISMA_LOCK_ERROR: Final = re.compile(
    r"^ERROR: (?:deadlock detected|canceling statement due to lock timeout)\s*$", re.MULTILINE
)
_NONTRANSACTIONAL_SQL: Final = re.compile(
    rb"\b(?:ABORT|CALL|COMMIT|CONCURRENTLY|DO|END|PREPARE|ROLLBACK)\b", re.IGNORECASE
)


def roll_back_failed_transaction(
    coordinator: MigrationCoordinator, schema: str, migration: Path, started_at: str, *, retry_native: bool = False
) -> bool:
    from psycopg import sql

    coordinator.acquire_prisma_lock()
    records: Final = _migration_records(coordinator.connection, schema, migration)
    if len(records) != 1 or records[0].finished or records[0].applied_steps_count != 0:
        return False
    record: Final = records[0]
    native: Final = retry_native and record.logs.startswith(TRANSACTION_ROLLED_BACK_LOG + "\n")
    if not native:
        if not _PRISMA_LOCK_ERROR.search(record.logs) or record.logs.startswith(
            (UNCONFIRMED_LOG, TRANSACTION_ROLLED_BACK_LOG)
        ):
            return False
        source: Final = migration.read_bytes()
        if _NONTRANSACTIONAL_SQL.search(source) or hashlib.sha256(source).hexdigest() != record.checksum:
            return False
    result: Final = coordinator.connection.execute(
        sql.SQL("UPDATE {} SET rolled_back_at = now() WHERE id = %s AND started_at = %s::timestamptz").format(
            sql.Identifier(schema, "_prisma_migrations")
        ),
        (record.id, started_at),
    )
    return result.rowcount == 1


def recover_legacy_migration(
    coordinator: MigrationCoordinator, schema: str, directory: str, name: str, started_at: str
) -> None:
    from psycopg import sql

    migration: Final = migration_script(directory, name)
    if migration is None:
        raise RuntimeError(f"Missing migration.sql for unfinished migration {name}. Inspect its migration history.")
    if (
        recover_completed_migration(coordinator, schema, migration)
        or roll_back_replayable_failed_migration(coordinator, schema, migration)
        or roll_back_failed_transaction(coordinator, schema, migration, started_at, retry_native=True)
    ):
        return
    unfinished: Final = coordinator.connection.execute(
        sql.SQL(
            "SELECT coalesce(logs, '') FROM {} WHERE migration_name = %s AND started_at = %s::timestamptz "
            "AND finished_at IS NULL AND rolled_back_at IS NULL"
        ).format(sql.Identifier(schema, "_prisma_migrations")),
        (name, started_at),
    ).fetchone()
    if unfinished:
        raise RuntimeError(
            f"Migration {name} has SQL whose completion cannot be verified. Inspect its migration history. "
            f"{_redact_credentials(str(unfinished[0]))}"
        )


def migration_files(directory: Path) -> tuple[tuple[str, str], ...]:
    return tuple(
        (path.name, hashlib.sha256((path / "migration.sql").read_bytes()).hexdigest())
        for path in sorted((directory / "migrations").iterdir())
        if path.is_dir()
    )


def has_packaged_history(migrations_dir: Path) -> bool:
    """Whether `migrations_dir` carries exactly the migration files and schema.prisma this package ships,
    the only history the boot baselines an existing database onto."""
    packaged_dir: Final = Path(__file__).parent
    migrations: Final = migration_files(migrations_dir)
    return (
        bool(migrations)
        and migrations == migration_files(packaged_dir)
        and (migrations_dir / "schema.prisma").read_bytes() == (packaged_dir / "schema.prisma").read_bytes()
    )


def baseline_current_schema(
    coordinator: MigrationCoordinator,
    schema: str,
    migrations_dir: Path,
    prisma_command: str,
    prisma_env: Mapping[str, str],
) -> None:
    coordinator.acquire_prisma_lock()
    if ledger_state(coordinator.connection, schema) == "populated":
        return
    if not has_packaged_history(migrations_dir):
        raise RuntimeError("Cannot automatically baseline an existing database with custom migration history.")
    migrations: Final = migration_files(migrations_dir)
    try:
        prisma_toolchain.schema_diff(
            prisma_command,
            (
                "--from-schema-datasource",
                str(migrations_dir / "schema.prisma"),
                "--to-schema-datamodel",
                str(migrations_dir / "schema.prisma"),
                "--exit-code",
            ),
            prisma_env,
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(
            "Cannot automatically baseline this database: its schema has not been verified to match this build. "
            "Establish the existing migration history before retrying. No schema reconciliation was performed. "
            "If using a transaction pooler, configure DIRECT_URL to reach the same database without the pooler. "
            f"Schema verification detail: {_redact_credentials(str(exc.stderr or exc.stdout or type(exc).__name__))}"
        ) from None

    record_baseline(coordinator.connection, schema, migrations)
    logger.warning(
        "Legacy migration history was missing. The existing Prisma schema matches this build; "
        "adopted %s packaged migrations as a baseline. No schema changes were applied, and "
        "historical data backfills were not replayed or verified. Continuing startup; "
        "review any feature-specific backfill requirements.",
        len(migrations),
    )


def record_baseline(
    connection: "psycopg.Connection[tuple[object, ...]]", schema: str, migrations: tuple[tuple[str, str], ...]
) -> None:
    from psycopg import sql

    ledger: Final = sql.Identifier(schema, "_prisma_migrations")
    if ledger_state(connection, schema) == "missing":
        create_ledger(connection, schema)
    with connection.cursor() as cursor:
        cursor.executemany(
            sql.SQL(
                "INSERT INTO {} (id, checksum, migration_name, logs, started_at, finished_at) "
                "VALUES (%s, %s, %s, '', current_timestamp, current_timestamp)"
            ).format(ledger),
            tuple((str(uuid4()), checksum, name) for name, checksum in migrations),
        )
        if cursor.rowcount != len(migrations):
            raise RuntimeError("Could not record every baseline migration. Inspect the migration history table.")


_COMMENT: Final = re.compile(r"--[^\r\n]*|/\*(?:[^*/]|/(?!\*)|\*(?!/))*\*/")
_NO_OP_STATEMENT_RE: Final = re.compile(r"\s*(?:SELECT\s+1\s*)?", re.IGNORECASE | re.ASCII)


def is_inert_migration(script: str) -> bool:
    """Whether a migration file changes nothing: only comments and `SELECT 1`, so
    applying it can neither repeat nor skip a database change."""
    stripped: Final = _COMMENT.sub(" ", script)
    return all(_NO_OP_STATEMENT_RE.fullmatch(part) is not None for part in stripped.split(";"))


def roll_back_replayable_failed_migration(coordinator: MigrationCoordinator, schema: str, migration: Path) -> bool:
    """Roll back the failed ledger row of a migration this build can safely replay, so
    `migrate deploy` applies the current file on its next pass. Either the file is now
    inert, or the row recorded an earlier shipped file listed in SUPERSEDED_CHECKSUMS
    whose index the migration job now builds. A failed run of the current file is left
    for the operator. The caller commits this checkpoint before retrying.
    """
    from psycopg import sql

    script: Final = migration.read_bytes()
    inert: Final = is_inert_migration(script.decode("utf-8"))
    superseded: Final = SUPERSEDED_CHECKSUMS.get(migration.parent.name, frozenset())
    if not inert and not superseded:
        return False
    coordinator.acquire_prisma_lock()
    records: Final = _migration_records(coordinator.connection, schema, migration)
    unfinished: Final = tuple(record for record in records if not record.finished)
    if len(records) != 1 or len(unfinished) != 1:
        return False
    checksum: Final = unfinished[0].checksum
    if not (inert or checksum in superseded) or not matches_migration_checksum(migration.parent.name, script, checksum):
        return False
    result: Final = coordinator.connection.execute(
        sql.SQL(
            "UPDATE {} SET rolled_back_at = current_timestamp "
            "WHERE id = %s AND finished_at IS NULL AND rolled_back_at IS NULL"
        ).format(sql.Identifier(schema, "_prisma_migrations")),
        (unfinished[0].id,),
    )
    if result.rowcount != 1:
        raise RuntimeError("Could not roll back the failed migration history row; rerun the database setup.")
    logger.info(
        "Rolled back the failed history row of %s: this build replays it safely, "
        "its index is built by the migration job",
        migration.parent.name,
    )
    return True
