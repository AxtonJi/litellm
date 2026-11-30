"""Compatibility rules shared with the Rust migration host."""

from collections.abc import Iterable
from typing import Final

from litellm_proxy_extras import _migration_engine
from litellm_proxy_extras._migration_engine import matches_migration_checksum

LEGACY_BASELINE: Final = "0_init"


def pending_names(bundled: Iterable[str], finished: Iterable[str]) -> tuple[str, ...]:
    return tuple(_migration_engine.pending_names(tuple(bundled), tuple(finished)))


def unrecognized_history(bundled: Iterable[str], active: Iterable[str]) -> tuple[str, ...]:
    return tuple(_migration_engine.unrecognized_history(tuple(bundled), tuple(active)))


def newer_than_build(bundled: Iterable[str], finished: Iterable[str]) -> tuple[str, ...]:
    return tuple(_migration_engine.newer_than_build(tuple(bundled), tuple(finished)))


__all__ = [
    "LEGACY_BASELINE",
    "matches_migration_checksum",
    "newer_than_build",
    "pending_names",
    "unrecognized_history",
]
