"""Local v2 publication and reads. The caller serializes dataset writes."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, replace
from pathlib import Path
from uuid import uuid4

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
from ionbus_parquet_cache.snapshot_reader import SnapshotReader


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
class LocalSnapshots(SnapshotReader):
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

    def _read_bytes(self, path: str, *, limit: int) -> bytes:
        with local_path(self.root, path).open("rb") as file:
            return file.read(limit)

    def _ids(self) -> Iterator[str]:
        pattern = re.compile(r"([0-9A-Z]{7})\.parquet")
        directory = local_path(self.root, "_meta_data")
        if directory.is_dir():
            for path in directory.iterdir():
                match = pattern.fullmatch(path.name)
                if match and path.is_file():
                    yield match[1]

    def _manifest_source(self, suffix: str) -> nullcontext[Path]:
        path = self._manifest_path(suffix)
        if not path.is_file():
            raise SnapshotNotFoundError(f"Missing manifest {path}")
        return nullcontext(path)

    def _data_files(
        self, rows: list[dict]
    ) -> tuple[fs.FileSystem, list[str]]:
        paths = []
        for row in rows:
            path = local_path(self.root, row["path"])
            if not path.is_file():
                raise SnapshotNotFoundError(f"Missing data file {path}")
            paths.append(str(path))
        return fs.LocalFileSystem(), paths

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


def _local_root(cache_dir: str | Path) -> Path:
    if str(cache_dir).lower().startswith(("gs:", "s3:", "http:", "https:")):
        raise ValidationError(
            "This operation requires a local cache directory"
        )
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
