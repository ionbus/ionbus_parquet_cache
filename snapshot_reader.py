"""Manifest-driven snapshot reads shared by local and remote storage."""

from __future__ import annotations

import datetime as dt
import hashlib
import os
import re
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import AbstractContextManager
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
from pyarrow import fs

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    ValidationError,
)
from ionbus_parquet_cache.snapshot_manifest import Manifest, validate_identity


class SnapshotReader(ABC):
    name: str
    kind: str

    @abstractmethod
    def _read_bytes(self, path: str, *, limit: int) -> bytes:
        """Read a bounded pointer or provenance object."""

    @abstractmethod
    def _manifest_source(
        self, suffix: str
    ) -> AbstractContextManager[Path | pa.NativeFile]:
        """Return a local path or readable snapshot manifest."""

    @abstractmethod
    def _data_files(
        self, rows: list[dict]
    ) -> tuple[fs.FileSystem, list[str]]:
        """Resolve data paths in inventory order."""

    def _ids(self) -> Iterator[str]:
        raise ValidationError(
            "Recovery requires listing access. Supply a snapshot ID."
        )

    def latest(self) -> str:
        try:
            raw = self._read_bytes("latest", limit=10)
        except FileNotFoundError as exc:
            raise SnapshotNotFoundError(
                f"Missing latest for {self.name}. Check for a 1.x dataset needing conversion."
            ) from exc
        if not re.fullmatch(rb"[0-9A-Z]{7}(?:\r?\n)?", raw):
            raise ValidationError(f"Invalid latest for {self.name}")
        return raw[:7].decode("ascii")

    def open(
        self, suffix: str | None = None, *, ignore_latest: bool = False
    ) -> Manifest:
        if ignore_latest:
            if suffix is not None:
                raise ValidationError(
                    "Choose an explicit ID or a recovery scan"
                )
            suffix = max(self._ids(), default=None)
            if suffix is None:
                raise SnapshotNotFoundError(f"No manifests for {self.name}")
        if suffix is None:
            suffix = self.latest()
        validate_identity(self.name, self.kind, suffix)
        with self._manifest_source(suffix) as source:
            return Manifest.read(
                source, name=self.name, kind=self.kind, suffix=suffix
            )

    def read_provenance(self, manifest: Manifest) -> dict:
        ref = manifest.header.get("provenance")
        if not ref:
            return {}
        raw = self._read_bytes(ref["path"], limit=ref["size_bytes"] + 1)
        if (
            len(raw) != ref["size_bytes"]
            or hashlib.blake2b(raw).hexdigest() != ref["checksum"]
        ):
            raise ValidationError(
                f"Size or checksum mismatch for {ref['path']}"
            )
        data = snapshot_json.loads(raw)
        if not isinstance(data, dict):
            raise ValidationError("Expected a provenance dictionary")
        return data

    def dataset(self, manifest: Manifest) -> ds.Dataset:
        """Use only the selected manifest, including virtual partition fields."""
        expressions = []
        h = manifest.header
        schema = manifest.schema
        partition_type = manifest.inventory.schema.field(
            "partition_values"
        ).type
        for name in h["partition_columns"]:
            if name not in schema.names:
                schema = schema.append(partition_type.field(name))
        rows = manifest.inventory.to_pylist()
        filesystem, paths = self._data_files(rows)
        for row in rows:
            expr = ds.scalar(True)
            for key, value in (row["partition_values"] or {}).items():
                if h.get("date_partition") == "day" and key == h.get(
                    "date_col"
                ):
                    value = dt.date.fromisoformat(value)
                field = ds.field(key)
                expr = expr & (
                    field.is_null()
                    if value is None
                    else field
                    == pa.scalar(value, type=schema.field(key).type)
                )
            expressions.append(expr)
        return ds.FileSystemDataset.from_paths(
            paths,
            schema=schema,
            format=ds.ParquetFileFormat(),
            filesystem=filesystem,
            partitions=expressions,
        )

    def read_data(
        self,
        manifest: Manifest,
        *,
        date_mode: str | None = None,
        **scan_options,
    ) -> pd.DataFrame:
        table = self.dataset(manifest).to_table(**scan_options)
        return to_pandas(table, date_mode=date_mode)


def to_pandas(
    table: pa.Table, *, date_mode: str | None = None
) -> pd.DataFrame:
    """Choose the pandas representation of calendar dates on each read."""
    if date_mode is None:
        date_mode = (
            os.environ.get("IBU_PARQUET_DATE_MODE", "").strip() or None
        )
    modern = int(pd.__version__.split(".", 1)[0]) >= 2
    if date_mode is None:
        date_mode = "arrow" if modern else "datetime"
    if date_mode == "arrow":
        if not modern:
            raise ValidationError(
                "date_mode='arrow' requires pandas 2.0 or newer"
            )
        return table.to_pandas(
            types_mapper=lambda t: (
                pd.ArrowDtype(t) if pa.types.is_date(t) else None
            )
        )
    if date_mode in ("datetime", "python"):
        as_object = date_mode == "python"
        frame = table.to_pandas(date_as_object=as_object)
        # Pandas metadata can restore the writer's ArrowDtype even when
        # date_as_object was set. Preserve the index and other extension types.
        for name, dtype in frame.dtypes.items():
            arrow_type = getattr(dtype, "pyarrow_dtype", None)
            if arrow_type is not None and pa.types.is_date(arrow_type):
                dates = pa.array(frame[name])
                frame[name] = dates.to_pandas(date_as_object=as_object).array
        return frame
    raise ValidationError(
        f"Invalid date_mode {date_mode!r}. Set date_mode or IBU_PARQUET_DATE_MODE "
        "to 'arrow', 'datetime' or 'python'."
    )
