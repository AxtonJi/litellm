"""Compatibility rules for the migration history shipped with LiteLLM."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping
from functools import cache
from pathlib import Path
from types import MappingProxyType
from typing import Final, NamedTuple

LEGACY_BASELINE: Final = "0_init"


def pending_names(bundled: Iterable[str], finished: Iterable[str]) -> tuple[str, ...]:
    return tuple(sorted(frozenset(bundled).difference(finished)))


def unrecognized_history(bundled: Iterable[str], active: Iterable[str]) -> tuple[str, ...]:
    return tuple(sorted(frozenset(active).difference(bundled, (LEGACY_BASELINE,))))


def newer_than_build(bundled: Iterable[str], finished: Iterable[str]) -> tuple[str, ...]:
    def timestamp(name: str) -> str:
        match: Final = re.match(r"^(\d{14})_", name)
        return match[1] if match else ""

    newest: Final = max(map(timestamp, bundled), default="")
    return tuple(sorted(name for name in finished if timestamp(name) > newest))


class MigrationIndex(NamedTuple):
    name: str
    table: str
    definition: str
    predicate: str | None = None


REPLAYABLE_INDEXES: Final = MappingProxyType(
    {
        (
            "20260415120000_health_check_latest_per_model_index",
            "e5dce697bc2b61744f058f64892ebd7ef4112a46fc82ba42cd6104785e977ccb",
        ): MigrationIndex(
            "LiteLLM_HealthCheckTable_model_id_model_name_checked_at_idx",
            "LiteLLM_HealthCheckTable",
            "btree (model_id, model_name, checked_at DESC)",
        ),
        (
            "20261003000000_add_managed_file_flat_ids_gin_index",
            "6a7ae2add00763cef3d22eca54ff4de8716e796055e24d75f3a4baf254555581",
        ): MigrationIndex(
            "LiteLLM_ManagedFileTable_flat_model_file_ids_idx", "LiteLLM_ManagedFileTable", "gin (flat_model_file_ids)"
        ),
        (
            "20261005230000_lens_trace_findings_indexes",
            "0d8a4bb1f55b830ea44720588cdbde1d4196de7e689cd1e5c857093d5a1bc5e4",
        ): MigrationIndex(
            "LiteLLM_LensRun_completed_executions_idx",
            "LiteLLM_LensRun",
            "gin ((((data -> 'sample'::text) -> 'executions'::text)) jsonb_path_ops)",
            "((data ->> 'status'::text) = 'completed'::text)",
        ),
        (
            "20261005230100_lens_current_findings_index",
            "5451ade10cbb9a6fb820668cfa72ac90300df52520e64dba4fc8e5dfab5eae05",
        ): MigrationIndex("LiteLLM_Lens_jobs_idx", "LiteLLM_Lens", "gin (((data -> 'jobs'::text)) jsonb_path_ops)"),
        (
            "20261008000100_lens_due_at_index",
            "68d45aa95922ddf3047ea0856086df8a6633001e13a180ea5f0832f57673d677",
        ): MigrationIndex("LiteLLM_Lens_due_at_idx", "LiteLLM_Lens", "btree (due_at)"),
        (
            "20261016000000_background_interaction_settlement_settled_at_index",
            "7607eff1009a6da6938dca9d89e4221850f36f2efb183713c18a2ea80ff9354a",
        ): MigrationIndex(
            "idx_background_interaction_settlement_settled_at",
            "LiteLLM_BackgroundInteractionSettlement",
            "btree (settled_at)",
        ),
        (
            "20261021000000_managed_file_created_by_created_at_index",
            "20ce27dab417ac6d59452ae3ee02123d3f5744669de144cee8401d94bd40a4c7",
        ): MigrationIndex(
            "LiteLLM_ManagedFileTable_created_by_created_at_idx",
            "LiteLLM_ManagedFileTable",
            "btree (created_by, created_at DESC)",
        ),
    }
)


# SHA-256 of earlier shipped files whose successful run applied everything the current file does,
# and whose failed run the current file can replay.
SUPERSEDED_CHECKSUMS: Final = MappingProxyType(
    {
        "20260226120000_add_spend_log_tool_index": frozenset(
            {"019ae3e4e71f35763d6d515e1d463d97e75b8c50e7637c842e4e16ce59009a4b"}
        )
    }
)


@cache
def _released_checksums() -> Mapping[str, frozenset[str]]:
    manifest: Final = Path(__file__).with_name("released_migration_checksums.txt")
    rows: Final = (line.split("\t") for line in manifest.read_text(encoding="ascii").splitlines())
    return MappingProxyType({name: frozenset(checksums) for name, *checksums in rows})


def matches_migration_checksum(name: str, script: bytes, checksum: str) -> bool:
    if hashlib.sha256(script).hexdigest() == checksum:
        return True
    lf: Final = script.replace(b"\r\n", b"\n")
    digests: Final = frozenset(hashlib.sha256(data).hexdigest() for data in (lf, lf.replace(b"\n", b"\r\n")))
    if checksum in digests:
        return True
    released: Final = _released_checksums().get(name, frozenset())
    return checksum in released and not digests.isdisjoint(released)
