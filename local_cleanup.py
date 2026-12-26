"""Preview or retire local v2 snapshots under the single-writer rule."""

from __future__ import annotations

import argparse
import time
from dataclasses import dataclass
from pathlib import Path

from ionbus_parquet_cache.exceptions import ParquetCacheError, ValidationError
from ionbus_parquet_cache.local_snapshots import LocalSnapshots, _store


@dataclass(frozen=True)
class RetentionPlan:
    protected: frozenset[Path]
    removals: tuple[Path, ...]
    deferred: frozenset[str]


def _regular_file(root: Path, path: Path):
    path.relative_to(root)
    parent = path
    while parent != root:
        if parent.is_symlink():
            raise ValidationError(f"Link in cleanup path: {parent}")
        parent = parent.parent
    if not path.is_file():
        raise ValidationError(f"Missing file: {path}")
    return path.stat()


def checked_history(store: LocalSnapshots) -> set[str]:
    """Require a complete local listing and a consistent current pointer."""
    root = store.root
    metadata = root / "_meta_data"
    if (
        root.is_symlink()
        or metadata.is_symlink()
        or (store.kind == "non-dated" and root.parent.is_symlink())
    ):
        raise ValidationError(f"Linked dataset or metadata directory: {root}")
    current = store.current_for_write()
    ids = set(store._ids())
    if current != max(ids, default=None):
        raise ValidationError(f"History changed during preflight: {root}")
    if current:
        _regular_file(root, root / "latest")
    if metadata.exists():
        for path in metadata.iterdir():
            if path.suffix.casefold() == ".parquet":
                if (
                    path.name != f"{path.stem}.parquet"
                    or path.stem not in ids
                ):
                    raise ValidationError(f"Unrecognized manifest: {path}")
                _regular_file(root, path)
    return ids


def plan_retention(
    store: LocalSnapshots,
    expired: set[str],
    *,
    grace_seconds: int,
    incoming_tip: str | None = None,
    incoming_files: dict[Path, tuple[int, str]] | None = None,
) -> RetentionPlan:
    """Plan against existing history and any preflighted sync publication.

    Apply removals only after all incoming files and the pointer are committed.
    """
    if grace_seconds < 0:
        raise ValidationError("Reader grace cannot be negative")
    root = store.root
    latest = root / "latest"
    ids = checked_history(store)
    current = max(ids, default=None)
    advancing = incoming_tip is not None and (
        not current or incoming_tip > current
    )
    if expired - ids or (current in expired and not advancing):
        raise ValidationError("Only existing historical snapshots can expire")
    if not current:
        if not advancing:
            raise ValidationError("No current snapshot")
        return RetentionPlan(frozenset(), (), frozenset())
    published = latest.stat().st_mtime
    # The last pointer switch bounds the replacement time of every
    # historical snapshot, including those copied in from another cache.
    waiting = grace_seconds > 0 and (
        advancing or time.time() < published + grace_seconds
    )
    deferred = expired if waiting else set()
    retire = expired - deferred
    protected = {latest}
    manifests = []
    candidates = set()
    identities = {}
    incoming_files = incoming_files or {}
    references = dict(incoming_files)
    protected.update(incoming_files)
    for target in incoming_files:
        if target.exists():
            info = _regular_file(root, target)
            identities[target] = info.st_dev, info.st_ino
    for suffix in sorted(ids):
        path = store._manifest_path(suffix)
        if suffix in retire:
            manifests.append(path)
        else:
            protected.add(path)
        for ref in store.open(suffix).references():
            target = root / ref["path"]
            signature = ref["size_bytes"], ref["checksum"]
            if references.setdefault(target, signature) != signature:
                raise ValidationError(f"Conflicting references: {target}")
            if target not in identities and target not in incoming_files:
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
    unused = sorted(
        p
        for p in candidates
        if p not in protected and identities[p] not in in_use
    )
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


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        prog="ionbus-cache cleanup", description=__doc__
    )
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
    args = parser.parse_args(argv)
    kind = "non-dated" if args.non_dated else "dated"
    try:
        store = _store(args.cache, args.dataset, kind)
        plan = cleanup(
            store,
            grace_seconds=args.grace_seconds,
            keep_last=args.keep_last,
            snapshot=args.snapshot,
            apply=args.apply,
        )
    except (ParquetCacheError, OSError, ValueError) as exc:
        parser.error(f"{kind} dataset {args.dataset!r}: {exc}")
    for suffix in sorted(plan.deferred):
        print(f"Reader grace protects {suffix}")
    for path in plan.removals:
        print("Deleted" if args.apply else "Would delete", path)
    if not plan.removals:
        print("No files to remove")


if __name__ == "__main__":
    main()
