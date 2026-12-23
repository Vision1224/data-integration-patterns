"""Value objects shared by the pipeline stages."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, asdict
from typing import Any, Iterable, Mapping

ERROR = "error"
WARNING = "warning"


@dataclass(frozen=True)
class Issue:
    """A single data-quality finding.

    ``severity == 'error'`` means the record cannot be loaded and goes to quarantine;
    ``warning`` means it is loaded and the finding is recorded in the run report.
    """

    code: str
    field: str
    message: str
    severity: str = ERROR

    def as_dict(self) -> dict[str, str]:
        return asdict(self)


@dataclass(frozen=True)
class RawRow:
    """One source record exactly as it arrived, plus its provenance."""

    entity: str
    source_file: str
    source_row: int
    payload: Mapping[str, str]

    @property
    def content_hash(self) -> str:
        return content_hash(self.payload)

    def natural_key(self, field_name: str) -> str:
        return clean_key(self.payload.get(field_name))


@dataclass
class StagedRecord:
    """A row that survived transform + validation and is ready to load."""

    raw: RawRow
    record: dict[str, Any]
    warnings: list[Issue] = field(default_factory=list)

    @property
    def natural_key(self) -> str:
        return str(self.record.get("_key", ""))


@dataclass
class RejectedRecord:
    raw: RawRow
    errors: list[Issue]

    @property
    def codes(self) -> list[str]:
        return sorted({issue.code for issue in self.errors})


@dataclass
class LoadStats:
    """Outcome counters. Every extracted row lands in exactly one bucket."""

    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    stale: int = 0
    duplicate: int = 0
    quarantined: int = 0
    applied_already: int = 0

    def __iadd__(self, other: "LoadStats") -> "LoadStats":
        self.inserted += other.inserted
        self.updated += other.updated
        self.unchanged += other.unchanged
        self.stale += other.stale
        self.duplicate += other.duplicate
        self.quarantined += other.quarantined
        self.applied_already += other.applied_already
        return self

    @property
    def loaded(self) -> int:
        return self.inserted + self.updated

    @property
    def skipped(self) -> int:
        return self.unchanged + self.stale + self.duplicate + self.applied_already

    @property
    def extracted(self) -> int:
        return self.loaded + self.skipped + self.quarantined

    def as_dict(self) -> dict[str, int]:
        data = asdict(self)
        data["loaded"] = self.loaded
        data["skipped"] = self.skipped
        data["extracted"] = self.extracted
        return data


@dataclass
class RunResult:
    run_id: str
    pipeline: str
    status: str
    stats: LoadStats
    batches: int
    entities: dict[str, dict[str, int]] = field(default_factory=dict)
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "pipeline": self.pipeline,
            "status": self.status,
            "batches": self.batches,
            "stats": self.stats.as_dict(),
            "entities": self.entities,
            "error": self.error,
        }


def content_hash(payload: Mapping[str, Any]) -> str:
    """Stable hash of a source payload, independent of key order."""
    canonical = json.dumps(
        {str(k): "" if v is None else str(v) for k, v in payload.items()},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def batch_checksum(rows: Iterable[tuple[int, str]]) -> str:
    """Checksum over (source_row, content_hash) pairs; recomputable from the landing zone."""
    digest = hashlib.sha256()
    for source_row, row_hash in sorted(rows):
        digest.update(f"{source_row}:{row_hash}\n".encode("utf-8"))
    return digest.hexdigest()[:32]


def clean_key(value: Any) -> str:
    return "" if value is None else str(value).strip()
