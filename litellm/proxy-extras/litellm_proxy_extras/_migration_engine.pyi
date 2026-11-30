from collections.abc import Sequence
from os import PathLike

class ExistingSchemaError(RuntimeError): ...
class InvalidHistoryError(RuntimeError): ...

class UnfinishedError(RuntimeError):
    args: tuple[str, str, str]

class FailedError(RuntimeError):
    args: tuple[str, str | None, str]

class ConnectionError(RuntimeError): ...

class MissingDatabaseError(RuntimeError):
    args: tuple[str]

def deploy(
    database_url: str, schema: str, migrations_dir: PathLike[str] | str, timeout: float, lock_timeout: float
) -> int: ...
def resolve(
    database_url: str,
    schema: str,
    migrations_dir: PathLike[str] | str,
    name: str,
    applied: bool,
    expected_started_at: str | None,
    lock_timeout: float,
) -> None: ...
def recover(
    database_url: str,
    schema: str,
    migrations_dir: PathLike[str] | str,
    name: str,
    started_at: str | None,
    legacy: bool,
    lock_timeout: float,
) -> bool: ...
def is_inert_migration(script: str) -> bool: ...
def libpq_version() -> int: ...
def matches_migration_checksum(name: str, source: bytes, checksum: str) -> bool: ...
def pending_names(bundled: Sequence[str], finished: Sequence[str]) -> list[str]: ...
def unrecognized_history(bundled: Sequence[str], active: Sequence[str]) -> list[str]: ...
def newer_than_build(bundled: Sequence[str], finished: Sequence[str]) -> list[str]: ...

__all__ = [
    "ConnectionError",
    "ExistingSchemaError",
    "FailedError",
    "InvalidHistoryError",
    "MissingDatabaseError",
    "UnfinishedError",
    "deploy",
    "is_inert_migration",
    "libpq_version",
    "matches_migration_checksum",
    "newer_than_build",
    "pending_names",
    "recover",
    "resolve",
    "unrecognized_history",
]
