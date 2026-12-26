"""Preview or retire local v2 snapshots under the single-writer rule."""

from __future__ import annotations

import argparse
import time
from dataclasses import dataclass
from pathlib import Path

from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.local_snapshots import LocalSnapshots
from ionbus_parquet_cache.v2 import _store


@dataclass(frozen=True)
class RetentionPlan:
    protected: frozenset[Path]
    removals: tuple[Path, ...]
    deferred: frozenset[str]


def _regular_file(root: Path, path: Path):
    parent = path
    while parent != root:
        if parent.is_symlink():
            raise ValidationError(f"Link in cleanup path: {parent}")
        parent = parent.parent
    if not path.is_file():
        raise ValidationError(f"Missing file: {path}")
    return path.stat()


def plan_retention(
    store: LocalSnapshots, expired: set[str], *, grace_seconds: int
) -> RetentionPlan:
    """Validate the full history before authorizing any file removal."""
    if grace_seconds < 0:
        raise ValidationError("Reader grace cannot be negative")
    root = store.root
    latest = root / "latest"
    metadata = root / "_meta_data"
    if root.is_symlink() or metadata.is_symlink():
        raise ValidationError(f"Linked dataset or metadata directory: {root}")
    published = _regular_file(root, latest).st_mtime
    current = store.current_for_write()
    ids = set(store._ids())
    if not current or current in expired or expired - ids:
        raise ValidationError("Only existing historical snapshots can expire")
    # _ids ignores non-files and unrecognized names. Never silently omit
    # a broken link or an older manifest naming convention during cleanup.
    for path in metadata.iterdir():
        if path.suffix == ".parquet" and path.stem not in ids:
            raise ValidationError(f"Unrecognized manifest: {path}")

    # The last pointer switch bounds the replacement time of every
    # historical snapshot, including those copied in from another cache.
    deferred = expired if time.time() < published + grace_seconds else set()
    retire = expired - deferred
    protected = {latest}
    manifests = []
    candidates = set()
    identities = {}
    references = {}
    for suffix in sorted(ids):
        path = store._manifest_path(suffix)
        _regular_file(root, path)
        if suffix in retire:
            manifests.append(path)
        else:
            protected.add(path)
        for ref in store.open(suffix).references():
            target = root / ref["path"]
            signature = ref["size_bytes"], ref["checksum"]
            if references.setdefault(target, signature) != signature:
                raise ValidationError(f"Conflicting references: {target}")
            if target not in identities:
                info = _regular_file(root, target)
                if info.st_size != ref["size_bytes"]:
                    raise ValidationError(f"Size mismatch: {target}")
                identities[target] = info.st_dev, info.st_ino
            if suffix in retire:
                candidates.add(target)
            else:
                protected.add(target)

    # Two spellings can address one file on case-insensitive volumes.
    in_use = {key for path, key in identities.items() if path in protected}
    unused = sorted(p for p in candidates if identities[p] not in in_use)
    return RetentionPlan(
        frozenset(protected), tuple(manifests + unused), frozenset(deferred)
    )


def cleanup(
    store: LocalSnapshots,
    *,
    grace_seconds: int,
    keep_last: int | None = None,
    snapshot: str | None = None,
    apply: bool = False,
) -> RetentionPlan:
    """Select one dataset. Serialize with publication, sync and repair."""
    if (keep_last is None) == (snapshot is None):
        raise ValidationError("Specify either keep_last or snapshot")
    if keep_last is not None:
        if keep_last < 1:
            raise ValidationError("Keep at least one snapshot")
        expired = set(sorted(store._ids())[:-keep_last])
    else:
        expired = {snapshot}
    plan = plan_retention(store, expired, grace_seconds=grace_seconds)
    if apply:
        # Retire manifests first so interruption leaves at worst orphans.
        for path in plan.removals:
            path.unlink()
    return plan


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cache")
    parser.add_argument("dataset")
    parser.add_argument("--non-dated", action="store_true")
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--keep-last", type=int)
    selection.add_argument("--snapshot")
    parser.add_argument("--grace-seconds", type=int, required=True)
    parser.add_argument(
        "--apply", action="store_true", help="Delete the listed files"
    )
    args = parser.parse_args()
    kind = "non-dated" if args.non_dated else "dated"
    store = _store(args.cache, args.dataset, kind)
    if args.non_dated and store.root.parent.is_symlink():
        parser.error("Linked non-dated directory")
    plan = cleanup(
        store,
        grace_seconds=args.grace_seconds,
        keep_last=args.keep_last,
        snapshot=args.snapshot,
        apply=args.apply,
    )
    for suffix in sorted(plan.deferred):
        print(f"Reader grace protects {suffix}")
    for path in plan.removals:
        print("Deleted" if args.apply else "Would delete", path)
    if not plan.removals:
        print("No files to remove")


if __name__ == "__main__":
    main()
