"""Identify incompatible cache layouts by name, without decoding metadata.

Keep this module independent of the v2 reader for the final 1.x release.
"""

from __future__ import annotations

import re
from pathlib import Path

from ionbus_parquet_cache.exceptions import SnapshotPublishError


def _version(name: str, parts: tuple[str, ...], non_dated: bool) -> int:
    if parts in (("latest",), ("_upstream.json",)):
        return 2
    prefix = re.escape(name) + r"_[0-9A-Z]{7}"
    if len(parts) == 2 and parts[0] == "_meta_data":
        if re.fullmatch(r"(?:.+_)?[0-9A-Z]{7}\.parquet", parts[1]):
            return 2
        if re.fullmatch(prefix + r"(?:_trimmed)?\.pkl\.gz", parts[1]):
            return 1
    if (
        non_dated
        and parts
        and re.fullmatch(prefix + r"(?:\.parquet)?", parts[0])
    ):
        return 1
    return 0


def _reject(root: str | Path, versions: set[int], writer: int) -> None:
    if {1, 2} <= versions:
        raise SnapshotPublishError(
            f"Mixed 1.x and v2 dataset at {root}. Stop all writers, back up "
            "the directory and restore a known-good copy in a separate root. "
            "Review both histories before resuming updates."
        )
    if writer == 1 and 2 in versions:
        raise SnapshotPublishError(
            f"Refusing to run a 1.x operation on v2 data at {root}. "
            "Use the v2 tools or a separate 1.x cache."
        )
    if writer == 2 and 1 in versions:
        raise SnapshotPublishError(f"Convert 1.x dataset {root} first")


def check_dataset(
    root: Path, *, non_dated: bool = False, writer: int = 1
) -> None:
    """Inspect only layout markers and metadata, never the data tree."""
    versions = set()
    for marker in ("latest", "_upstream.json"):
        try:
            (root / marker).lstat()
        except FileNotFoundError:
            continue
        versions.add(2)
    try:
        for item in (root / "_meta_data").iterdir():
            versions.add(
                _version(root.name, ("_meta_data", item.name), non_dated)
            )
    except FileNotFoundError:
        pass
    if non_dated and root.is_dir():
        for item in root.iterdir():
            versions.add(_version(root.name, (item.name,), True))
    _reject(root, versions, writer)


def check_legacy_cache(root: Path) -> None:
    """Preflight a whole 1.x command before it can alter any dataset."""
    if not root.exists():
        return
    check_dataset(root, non_dated=root.parent.name == "non-dated")
    for child in root.iterdir():
        if not child.is_dir():
            continue
        if child.name == "non-dated":
            for dataset in child.iterdir():
                if dataset.is_dir():
                    check_dataset(dataset, non_dated=True)
        else:
            check_dataset(child)


def check_legacy_blobs(root: str, blobs: list[str]) -> None:
    """Check a GCS listing before collecting pickle references or uploading."""
    prefix = root.rstrip("/") + "/"
    layouts: dict[str, set[int]] = {}
    for blob in blobs:
        parts = blob.removeprefix(prefix).split("/")
        npd = parts[0] == "non-dated"
        depth = 2 if npd else 1
        if len(parts) <= depth:
            continue
        key = "/".join(parts[:depth])
        version = _version(parts[depth - 1], tuple(parts[depth:]), npd)
        if version:
            layouts.setdefault(key, set()).add(version)
    for key, versions in layouts.items():
        _reject(prefix + key, versions, 1)
