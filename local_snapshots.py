"""Local v2 publication and reads. The caller serializes dataset writes."""

from __future__ import annotations

import datetime as dt
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from uuid import uuid4

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
from pyarrow import fs

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    SnapshotPublishError,
    SyncError,
    ValidationError,
)
from ionbus_parquet_cache.layout_guard import check_dataset
from ionbus_parquet_cache.snapshot_manifest import (
    Manifest,
    file_reference,
    local_path,
    validate_dataset,
    validate_identity,
)


def check_snapshot_order(current: str | None, proposed: str) -> None:
    """Reject a duplicate timestamp or a move backwards before writing."""
    if current is None or proposed > current:
        return
    if proposed == current:
        raise SnapshotPublishError(
            f"Snapshot suffix collision: '{proposed}' is already current. "
            "Two updates or imports can generate the same ID within the "
            "same second. Wait a second and retry."
        )
    raise SnapshotPublishError(
        f"Snapshot ID must increase. Proposed '{proposed}' is older "
        f"than current '{current}'. Check the writer's clock."
    )


@contextmanager
def staged_file(target: Path) -> Iterator[Path]:
    """Close the temporary file before replacement, including on Windows."""
    target.parent.mkdir(parents=True, exist_ok=True)
    # Exclusive creation uses 0666 filtered by the process umask and the
    # directory ACL. Never change the process-wide umask in a worker.
    path = target.parent / f".{uuid4().hex}.tmp"
    path.touch(mode=0o666, exist_ok=False)
    try:
        yield path
        os.replace(path, target)
    finally:
        path.unlink(missing_ok=True)


@dataclass(frozen=True)
class LocalSnapshots:
    root: Path
    name: str
    kind: str

    def __post_init__(self) -> None:
        validate_dataset(self.name, self.kind)
        if re.match(r"^(gs|s3|https?):/", str(self.root), re.IGNORECASE):
            raise ValidationError("Local snapshots require a filesystem path")

    def _manifest_path(self, suffix: str) -> Path:
        validate_identity(self.name, self.kind, suffix)
        return local_path(
            self.root, f"_meta_data/{self.name}_{suffix}.parquet"
        )

    def latest(self) -> str:
        try:
            with local_path(self.root, "latest").open("rb") as file:
                raw = file.read(10)
        except FileNotFoundError as exc:
            raise SnapshotNotFoundError(
                f"Missing latest for {self.name}. Check for a 1.x dataset needing conversion."
            ) from exc
        if not re.fullmatch(rb"[0-9A-Z]{7}(?:\r?\n)?", raw):
            raise ValidationError(f"Invalid latest for {self.name}")
        return raw[:7].decode("ascii")

    def _ids(self) -> Iterator[str]:
        pattern = re.compile(
            re.escape(self.name) + r"_([0-9A-Z]{7})\.parquet"
        )
        directory = local_path(self.root, "_meta_data")
        if directory.is_dir():
            for path in directory.iterdir():
                match = pattern.fullmatch(path.name)
                if match and path.is_file():
                    yield match[1]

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
        path = self._manifest_path(suffix)
        if not path.is_file():
            raise SnapshotNotFoundError(f"Missing manifest {path}")
        return Manifest.read(
            path, name=self.name, kind=self.kind, suffix=suffix
        )

    def upstream(self) -> dict | None:
        """Return the validated replica owner, or None for local ownership."""
        path = self.root / "_upstream.json"
        if not os.path.lexists(path):
            return None
        if path.is_symlink() or not path.is_file():
            raise SyncError(f"Invalid ownership record: {path}")
        record = snapshot_json.loads(path.read_bytes())
        if (
            not isinstance(record, dict)
            or set(record) != {"root", "name", "kind"}
            or record["name"] != self.name
            or record["kind"] != self.kind
            or not isinstance(record["root"], str)
            or not Path(record["root"]).is_absolute()
        ):
            raise SyncError(f"Invalid ownership record: {path}")
        return record

    def check_writer(self) -> None:
        if os.path.lexists(self.root / "_upstream.json"):
            raise SnapshotPublishError(f"{self.name} is an upstream replica")
        self.check_layout()

    def check_layout(self) -> None:
        """Reject legacy data before either publication or replica sync."""
        local_path(self.root, "_meta_data")
        check_dataset(self.root, non_dated=self.kind == "non-dated", writer=2)

    def _verify(self, ref: dict) -> None:
        path = ref["path"]
        actual = file_reference(self.root, path)
        if any(actual[key] != ref[key] for key in actual):
            raise ValidationError(f"Size or checksum mismatch for {path}")

    def _set_latest(self, suffix: str) -> None:
        with staged_file(local_path(self.root, "latest")) as staged:
            staged.write_bytes(suffix.encode("ascii"))

    def repair_latest(self) -> str:
        """Restore only the local pointer, preserving replica ownership."""
        self.check_layout()
        self.upstream()  # A damaged ownership record must still stop writes.
        manifest = self.open(ignore_latest=True)
        for row in manifest.inventory.to_pylist():
            self._verify(row)
        if manifest.header.get("provenance"):
            self._verify(manifest.header["provenance"])
        suffix = manifest.header["suffix"]
        self._set_latest(suffix)
        return suffix

    def current_for_write(self) -> str | None:
        """Distinguish a new dataset from a missing or stale pointer."""
        self.check_writer()
        previous = max(self._ids(), default=None)
        if (
            previous is not None or os.path.lexists(self.root / "latest")
        ) and self.latest() != previous:
            raise SnapshotPublishError("Repair latest before publishing")
        return previous

    def publish(
        self, manifest: Manifest, *, provenance: dict | None = None
    ) -> Manifest:
        """Commit an inventory of completed files. Never roll latest back."""
        manifest.validate()
        h = manifest.header
        if (h["name"], h["kind"]) != (self.name, self.kind):
            raise ValidationError("Snapshot identity mismatch")
        suffix = h["suffix"]
        target = self._manifest_path(suffix)
        previous = self.current_for_write()
        check_snapshot_order(previous, suffix)
        for row in manifest.inventory.to_pylist():
            path = local_path(self.root, row["path"])
            if not path.is_file() or path.stat().st_size != row["size_bytes"]:
                raise ValidationError(
                    f"Missing or incomplete data file: {path}"
                )
        if provenance is not None and not isinstance(provenance, dict):
            raise ValidationError("Expected a provenance dictionary")
        if provenance:
            relative = f"_provenance/{self.name}_{suffix}.json"
            with staged_file(local_path(self.root, relative)) as staged:
                staged.write_bytes(snapshot_json.dumps(provenance))
            ref = dict(file_reference(self.root, relative), format="json")
            manifest = replace(manifest, header=dict(h, provenance=ref))
        elif h.get("provenance"):
            self._verify(h["provenance"])
        with staged_file(target) as staged:
            manifest.write(staged)
        self._set_latest(suffix)
        return manifest

    def read_provenance(self, manifest: Manifest) -> dict:
        ref = manifest.header.get("provenance")
        if not ref:
            return {}
        self._verify(ref)
        data = snapshot_json.loads(
            local_path(self.root, ref["path"]).read_bytes()
        )
        if not isinstance(data, dict):
            raise ValidationError("Expected a provenance dictionary")
        return data

    def dataset(self, manifest: Manifest) -> ds.Dataset:
        """Use only the selected manifest, including virtual partition fields."""
        paths, expressions = [], []
        h = manifest.header
        schema = manifest.schema
        partition_type = manifest.inventory.schema.field(
            "partition_values"
        ).type
        for name in h["partition_columns"]:
            if name not in schema.names:
                schema = schema.append(partition_type.field(name))
        for row in manifest.inventory.to_pylist():
            path = local_path(self.root, row["path"])
            if not path.is_file():
                raise SnapshotNotFoundError(f"Missing data file {path}")
            paths.append(str(path))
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
            filesystem=fs.LocalFileSystem(),
            partitions=expressions,
        )

    def read_data(self, manifest: Manifest, **scan_options) -> pd.DataFrame:
        table = self.dataset(manifest).to_table(**scan_options)
        return to_pandas(table, manifest.header.get("date_col"))


def to_pandas(table: pa.Table, date_col: str | None) -> pd.DataFrame:
    """Preserve pandas .dt access only for the designated calendar date."""
    frame = table.to_pandas()
    if date_col in table.column_names:
        frame[date_col] = (
            table[date_col].to_pandas(date_as_object=False).array
        )
    return frame
