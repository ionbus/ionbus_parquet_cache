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
        return local_path(self.root, f"_meta_data/{suffix}.parquet")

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
        pattern = re.compile(r"([0-9A-Z]{7})\.parquet")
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

    def check_layout(self) -> None:
        """Reject legacy data before either publication or sync."""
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

    def repair_latest(self, *, dry_run: bool = False) -> str:
        """Verify the newest snapshot and optionally restore its pointer."""
        self.check_layout()
        manifest = self.open(ignore_latest=True)
        for ref in manifest.references():
            self._verify(ref)
        suffix = manifest.header["suffix"]
        # Preserve the reader grace clock if the pointer is already correct.
        try:
            current = self.latest()
        except (SnapshotNotFoundError, ValidationError):
            current = None
        if not dry_run and current != suffix:
            self._set_latest(suffix)
        return suffix

    def current_for_write(self) -> str | None:
        """Distinguish a new dataset from a missing or stale pointer."""
        self.check_layout()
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
            relative = f"_provenance/{suffix}.json"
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
        date_mode = os.environ.get("IBU_PARQUET_DATE_MODE")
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


def _local_root(cache_dir: str | Path) -> Path:
    if str(cache_dir).lower().startswith(("gs:", "s3:", "http:", "https:")):
        raise ValidationError("RC1 requires a local cache directory")
    return Path(cache_dir)


def _store(cache_dir: str | Path, name: str, kind: str) -> LocalSnapshots:
    path = name if kind == "dated" else f"non-dated/{name}"
    return LocalSnapshots(
        local_path(_local_root(cache_dir), path), name, kind
    )


def _update_store(cache_dir: str | Path, name: str) -> LocalSnapshots:
    """Validate a local update target before loading configured code."""
    store = _store(cache_dir, name, "dated")
    if name.casefold() in {"code", "yaml", "non-dated"} or ":" in name:
        raise ValidationError(f"Reserved dataset name: {name}")
    if store.root.is_symlink() or (
        store.root.exists() and not store.root.is_dir()
    ):
        raise ValidationError(f"Invalid update directory: {store.root}")
    return store
