"""Dated snapshot metadata shared by the v2 reader and trusted converter."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from ionbus_parquet_cache.snapshot_history import (
    SnapshotLineage,
    SnapshotProvenanceRef,
)

if TYPE_CHECKING:
    from ionbus_parquet_cache.dated_dataset import FileMetadata


@dataclass
class SnapshotMetadata:
    """
    Metadata for a DPD snapshot.

    In-memory view of a snapshot, independent of its storage format.

    Attributes:
        name: Dataset name.
        suffix: Snapshot suffix (base-36 timestamp).
        schema: PyArrow schema of the data.
        files: List of FileMetadata objects for each parquet file.
        cache_start_date: Earliest date in the cache.
        cache_end_date: Latest date in the cache.
        partition_values: Dict of partition column -> distinct values.
        lineage: How this snapshot was produced.
        provenance: Optional reference to an external provenance sidecar.
        yaml_config: Full YAML configuration at time of snapshot.
    """

    name: str
    suffix: str
    schema: pa.Schema
    files: list[FileMetadata]
    yaml_config: dict[str, Any]  # Full YAML configuration
    cache_start_date: dt.date | None = None
    cache_end_date: dt.date | None = None
    partition_values: dict[str, list[Any]] = field(default_factory=dict)
    lineage: SnapshotLineage | None = None
    provenance: SnapshotProvenanceRef | None = None
