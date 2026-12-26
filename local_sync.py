"""Transfer local v2 snapshots and manage destination-local replica ownership."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath
from typing import Any

from ionbus_utils.file_utils import get_file_hash

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.exceptions import ParquetCacheError, SyncError
from ionbus_parquet_cache.local_snapshots import LocalSnapshots, staged_file
from ionbus_parquet_cache.snapshot_manifest import local_path
from ionbus_parquet_cache.v2 import _local_root, _store

_RECORD = "_upstream.json"
_SOURCE_FILES = "_sync_sources.json"
logger = logging.getLogger(__name__)


def take_ownership(cache: str | Path, name: str, kind: str = "dated") -> None:
    """Detach a validated replica. Only call after reviewing downloaded code."""
    store = _store(cache, name, kind)
    if store.upstream() is None:
        raise SyncError(f"{name} is not a replica")
    store.check_layout()
    store.open()
    (store.root / _RECORD).unlink()


def _check_file(path: Path, size: int, checksum: str | None = None) -> None:
    if (
        not path.is_file()
        or path.stat().st_size != size
        or (checksum is not None and get_file_hash(path) != checksum)
    ):
        raise SyncError(f"Size or checksum mismatch: {path}")


def _exists(target: Path, size: int, checksum: str | None = None) -> bool:
    """Immutable files keep the same dataset-relative path across snapshots."""
    if not os.path.lexists(target):
        return False
    if target.is_symlink():
        raise SyncError(f"Refusing to follow destination link: {target}")
    _check_file(target, size, checksum)
    return True


@dataclass(frozen=True)
class _Copy:
    source: Path
    target: Path
    size: int
    checksum: str

    def needed(self, *, verify: bool) -> bool:
        exists = _exists(
            self.target, self.size, self.checksum if verify else None
        )
        _check_file(
            self.source,
            self.size,
            self.checksum if verify or not exists else None,
        )
        return not exists

    def copy(self) -> None:
        with staged_file(self.target) as staged:
            shutil.copyfile(self.source, staged)
            _check_file(staged, self.size, self.checksum)


@dataclass
class _Transfer:
    destination: LocalSnapshots
    record: dict | None
    files: list[_Copy]
    manifests: list[_Copy]
    latest: str | None

    def apply(self) -> None:
        # Record the owner before any files become visible. Failed pulls
        # can be resumed only by the same source.
        if self.record is not None:
            with staged_file(self.destination.root / _RECORD) as staged:
                staged.write_bytes(snapshot_json.dumps(self.record))
        for item in self.files:
            item.copy()
        for item in self.manifests:
            item.copy()
        if self.latest is not None:
            self.destination._set_latest(self.latest)


def _preview(value: Any, key: str = "metadata") -> None:
    if isinstance(value, dict):
        for name, item in value.items():
            _preview(item, f"{key}.{name}")
    elif isinstance(value, list):
        for i, item in enumerate(value):
            _preview(item, f"{key}[{i}]")
    elif isinstance(value, str) and (
        value.startswith(("/", "~/", "./", "../"))
        or PureWindowsPath(value).drive
        or key.endswith(
            (".lock_dir", ".source_cache", ".dest_cache", ".subset_spec_path")
        )
    ):
        print(f"Review local path in {key}: {value}")


def _nonempty(store: LocalSnapshots) -> bool:
    return store.root.exists() and any(store.root.iterdir())


def _plan(
    source: LocalSnapshots,
    dest: LocalSnapshots,
    owner: dict | None,
    ids: list[str],
    preview: bool,
    verify: bool,
) -> _Transfer:
    dest.check_layout()
    existing = dest.upstream()
    if existing is not None and owner != existing:
        raise SyncError(
            f"{dest.name} already follows another source or requires takeover"
        )
    if existing is None and owner is not None and _nonempty(dest):
        raise SyncError(f"Cannot claim locally owned dataset {dest.name}")
    current = max(dest._ids(), default=None)
    previous = None
    pinned = None
    if os.path.lexists(dest.root / "latest"):
        previous = dest.open()
        pinned = previous.header["suffix"]
    # A matching replica may have committed its manifest just before
    # interruption. A newer incoming snapshot supersedes that pointer.
    if (
        current is not None
        and pinned != current
        and current not in ids
        and (existing is None or max(ids) < current)
    ):
        problem = "Missing" if pinned is None else "Stale"
        raise SyncError(
            f"{problem} destination pointer for {dest.name}. "
            "Repair latest before syncing older history."
        )

    files = {}
    manifests = []
    for suffix in ids:
        path = source._manifest_path(suffix)
        target = dest._manifest_path(suffix)
        if not path.is_file():
            raise SyncError(f"Missing source manifest: {path}")
        size = path.stat().st_size
        checksum = get_file_hash(path) if verify else None
        if _exists(target, size, checksum):
            # The local inventory is authoritative for an existing snapshot.
            manifest = (
                previous
                if previous is not None and suffix == pinned
                else dest.open(suffix)
            )
        else:
            checksum = checksum or get_file_hash(path)
            manifest = source.open(suffix)
            manifests.append(_Copy(path, target, size, checksum))
        if preview:
            print(f"Snapshot {source.name} {suffix}")
            print(snapshot_json.dumps(manifest.header).decode())
            _preview(manifest.header)
            if manifest.header.get("provenance"):
                provenance = source.read_provenance(manifest)
                print(snapshot_json.dumps(provenance).decode())
                _preview(provenance, "provenance")
        refs = manifest.inventory.to_pylist()
        if manifest.header.get("provenance"):
            refs.append(manifest.header["provenance"])
        for ref in refs:
            relative = ref["path"]
            item = _Copy(
                local_path(source.root, relative),
                local_path(dest.root, relative),
                ref["size_bytes"],
                ref["checksum"],
            )
            if relative in files and files[relative] != item:
                raise SyncError(
                    f"Conflicting snapshot references to {relative}"
                )
            files[relative] = item
    latest = max(ids + ([current] if current else []))
    return _Transfer(
        dest,
        owner if existing is None else None,
        [item for item in files.values() if item.needed(verify=verify)],
        manifests,
        latest if latest != pinned else None,
    )


def _sources(
    root: Path, names: list[str] | None, *, allow_empty: bool = False
) -> list[LocalSnapshots]:
    stores = []
    if names is None:
        names = [
            p.name
            for p in root.iterdir()
            if p.is_dir()
            and p.name not in ("yaml", "code", "non-dated")
            and (
                (p / "latest").exists()
                or (p / "_meta_data").is_dir()
                or os.path.lexists(p / _RECORD)
            )
        ]
        folder = root / "non-dated"
        if folder.is_dir():
            names.extend(p.name for p in folder.iterdir() if p.is_dir())
    for name in dict.fromkeys(names):
        if name in ("yaml", "code", "non-dated"):
            raise SyncError(f"Reserved dataset name {name}")
        found = False
        for kind in ("dated", "non-dated"):
            store = _store(root, name, kind)
            if store.root.is_dir():
                stores.append(store)
                found = True
        if not found:
            raise SyncError(f"Dataset not found: {name}")
    if not stores and not allow_empty:
        raise SyncError("No datasets selected")
    return stores


def _source_records(dst: Path) -> dict:
    record = dst / _SOURCE_FILES
    previous = {}
    if os.path.lexists(record):
        if record.is_symlink() or not record.is_file():
            raise SyncError(f"Invalid source file record: {record}")
        try:
            previous = json.loads(record.read_bytes())
        except ValueError as error:
            raise SyncError(
                f"Invalid source file record: {record}"
            ) from error
        if not isinstance(previous, dict) or not all(
            isinstance(v, dict) for v in previous.values()
        ):
            raise SyncError(f"Invalid source file record: {record}")
    return previous


def _write_source_records(dst: Path, records: dict) -> None:
    with staged_file(dst / _SOURCE_FILES) as staged:
        staged.write_text(
            json.dumps(records, sort_keys=True), encoding="utf-8"
        )


def _origin(src: Path) -> str:
    # Push destinations may be public. Keep local source paths out of this record.
    return hashlib.sha256(os.fsencode(src)).hexdigest()


def _plan_sources(
    src: Path,
    dst: Path,
    include_yaml: bool,
    include_code: bool,
    update_code: bool,
) -> tuple[list[_Copy], dict | None]:
    """Track the last synchronized version of each cache-wide source file."""
    if not (include_yaml or include_code):
        return [], None
    # Inspect ownership only if an existing file would be replaced.
    protected = False if update_code else None
    previous = _source_records(dst)
    origin = _origin(src)
    updated = previous.copy()
    extras = []
    for folder, enabled in (("yaml", include_yaml), ("code", include_code)):
        if not enabled:
            continue
        for path in sorted(local_path(src, folder).rglob("*")):
            if path.is_symlink():
                raise SyncError(f"Refusing to copy link: {path}")
            if (
                not path.is_file()
                or "__pycache__" in path.parts
                or path.name == _RECORD
            ):
                continue
            relative = path.relative_to(src).as_posix()
            item = _Copy(
                path,
                local_path(dst, relative),
                path.stat().st_size,
                get_file_hash(path),
            )
            if os.path.lexists(item.target):
                if item.target.is_symlink() or not item.target.is_file():
                    raise SyncError(
                        f"Invalid source file destination: {item.target}"
                    )
                local = get_file_hash(item.target)
                if local == item.checksum:
                    # Bootstrap replicas created before tracking was introduced.
                    if (
                        relative not in previous
                        or previous[relative].get("origin") == origin
                    ):
                        updated[relative] = {
                            "origin": origin,
                            "checksum": local,
                        }
                    continue
                if previous.get(relative) != {
                    "origin": origin,
                    "checksum": local,
                }:
                    logger.warning(
                        "Sync conflict for %s. Keeping local file.",
                        item.target,
                    )
                    continue
                if protected is None:
                    # These directories are shared across the whole cache.
                    protected = any(
                        store.upstream() is None
                        for store in _sources(dst, None, allow_empty=True)
                    )
                if protected:
                    logger.warning(
                        "Keeping %s because this cache has locally owned "
                        "datasets. Review upstream changes before using --update-code.",
                        item.target,
                    )
                    continue
            extras.append(item)
            updated[relative] = {"origin": origin, "checksum": item.checksum}

    return extras, updated if updated != previous else None


def _check_history(replica: LocalSnapshots, source: LocalSnapshots) -> str:
    """Require a valid common snapshot and reject conflicting shared IDs."""
    replica.check_layout()
    source.check_layout()
    replica.open()
    source.open()
    shared = set(replica._ids()).intersection(source._ids())
    if not shared:
        raise SyncError(
            f"No shared snapshot for {replica.kind} {replica.name}"
        )
    for suffix in shared:
        if get_file_hash(replica._manifest_path(suffix)) != get_file_hash(
            source._manifest_path(suffix)
        ):
            raise SyncError(
                f"Conflicting manifest for {replica.name} at {suffix}"
            )
    newest = max(shared)
    replica.open(newest)
    return newest


def relocate_source(
    cache: str | Path,
    old_source: str | Path,
    new_source: str | Path,
    *,
    datasets: list[str] | None = None,
    dry_run: bool = False,
) -> list[Path]:
    """Rebind replicas from a moved root without transferring data or taking ownership."""
    dst = _local_root(cache).resolve(strict=True)
    old = _local_root(old_source).resolve()
    src = _local_root(new_source).resolve(strict=True)
    if old == src:
        raise SyncError("Old and new source roots are identical")
    if src.is_relative_to(dst) or dst.is_relative_to(src):
        raise SyncError("Source and destination must be separate cache roots")

    changes = {}
    problems = []
    selected = None if datasets is None else set(datasets)
    unmatched = set(datasets or [])
    for replica in _sources(dst, None, allow_empty=True):
        if selected is not None and replica.name not in selected:
            continue
        label = f"{replica.kind} {replica.name}"
        try:
            record = replica.upstream()
            if record is None:
                continue
            if record["root"] == str(src):
                # A previous run may already have moved this record.
                unmatched.discard(replica.name)
                continue
            if record["root"] != str(old):
                continue
            unmatched.discard(replica.name)
            source = _store(src, replica.name, replica.kind)
            if not source.root.is_dir():
                raise SyncError(f"Missing relocated dataset: {source.root}")
            upstream = source.upstream()
            if upstream and upstream["root"] == str(dst):
                raise SyncError("Relocation would create a cycle")
            shared = _check_history(replica, source)
        except (ParquetCacheError, OSError, ValueError) as exc:
            unmatched.discard(replica.name)
            problems.append(f"{label}: {exc}")
            continue
        changes[replica.root / _RECORD] = dict(record, root=str(src))
        if dry_run:
            print(f"{label} (shared {shared}): {old} -> {src}")
    for name in sorted(unmatched):
        problems.append(f"{name}: no replica follows {old}")
    if problems:
        raise SyncError("Cannot relocate source:\n" + "\n".join(problems))
    if not changes:
        raise SyncError(f"No replicas follow {old}")

    records = _source_records(dst)
    previous = _origin(old)
    replacement = _origin(src)
    updated = False
    for entry in records.values():
        if entry.get("origin") == previous:
            entry["origin"] = replacement
            updated = True
    paths = list(changes)
    if updated:
        paths.append(dst / _SOURCE_FILES)
    if dry_run:
        for path in paths:
            print(f"WRITE {path.relative_to(dst)}")
        return paths

    # Write the cache-wide record first. If interrupted, the same command
    # can finish any remaining replicas still pointing at the old root.
    if updated:
        _write_source_records(dst, records)
    for path, record in changes.items():
        with staged_file(path) as staged:
            staged.write_bytes(snapshot_json.dumps(record))
    return paths


def sync_local(
    source: str | Path,
    destination: str | Path,
    *,
    mode: str = "pull",
    datasets: list[str] | None = None,
    snapshots: list[str] | None = None,
    all_snapshots: bool = False,
    independent: bool = False,
    include_yaml: bool = True,
    include_code: bool = True,
    update_code: bool = False,
    dry_run: bool = False,
    verify: bool = False,
) -> list[Path]:
    """Return the paths selected for transfer. A dry run creates no files."""
    src = _local_root(source).resolve(strict=True)
    dst = _local_root(destination).resolve()
    if src.is_relative_to(dst) or dst.is_relative_to(src):
        raise SyncError("Source and destination must be separate cache roots")
    if mode not in ("push", "pull") or (mode == "push" and independent):
        raise SyncError("Use pull, pull --independent, or push")
    if snapshots and all_snapshots:
        raise SyncError("Select explicit snapshots or all snapshots")
    transfers = []
    for store in _sources(src, datasets):
        target = _store(dst, store.name, store.kind)
        if (
            not snapshots
            and not os.path.lexists(store.root / "latest")
            and store.upstream() is not None
        ):
            message = f"Incomplete pull for {store.kind} {store.name}: missing latest"
            if datasets is not None or mode != "pull":
                raise SyncError(message)
            logger.warning("Skipping %s", message)
            continue
        if independent and _nonempty(target):
            raise SyncError(
                "Independent pulls require a new destination dataset"
            )
        owner = None
        if mode == "pull" and not independent:
            if (
                datasets is None
                and not os.path.lexists(target.root / _RECORD)
                and _nonempty(target)
            ):
                logger.warning(
                    "Skipping locally owned %s dataset %s",
                    store.kind,
                    store.name,
                )
                continue
            owner = {"root": str(src), "kind": store.kind, "name": store.name}
        ids = sorted(set(snapshots)) if snapshots else [store.latest()]
        if all_snapshots:
            ids = sorted(set(ids).union(store._ids()))
        transfers.append(_plan(store, target, owner, ids, dry_run, verify))

    if not transfers:
        return []
    extras, changes = _plan_sources(
        src, dst, include_yaml, include_code, update_code
    )
    selected = [item.target for item in extras]
    if changes is not None:
        selected.append(dst / _SOURCE_FILES)
    for transfer in transfers:
        root = transfer.destination.root
        if transfer.record:
            selected.append(root / _RECORD)
        selected.extend(
            item.target for item in transfer.files + transfer.manifests
        )
        if transfer.latest is not None:
            selected.append(root / "latest")
    if dry_run:
        for path in selected:
            print(f"WRITE {path.relative_to(dst)}")
    else:
        for item in extras:
            item.copy()
        if changes is not None:
            _write_source_records(dst, changes)
        for transfer in transfers:
            transfer.apply()
    return selected


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="mode", required=True)
    for mode in ("pull", "push"):
        cmd = commands.add_parser(mode)
        cmd.add_argument("source")
        cmd.add_argument("destination")
        cmd.add_argument("--datasets", "--dataset", nargs="+")
        group = cmd.add_mutually_exclusive_group()
        group.add_argument("--snapshot", dest="snapshots", nargs="+")
        group.add_argument("--all-snapshots", action="store_true")
        cmd.add_argument("--dry-run", action="store_true")
        cmd.add_argument(
            "--verify",
            action="store_true",
            help="Recheck all selected snapshot files on both sides",
        )
        cmd.add_argument(
            "--no-yaml", dest="include_yaml", action="store_false"
        )
        cmd.add_argument(
            "--no-code", dest="include_code", action="store_false"
        )
        cmd.add_argument(
            "--update-code",
            action="store_true",
            help="Allow replacing unmodified code and YAML in a cache with locally owned datasets",
        )
        if mode == "pull":
            cmd.add_argument("--independent", action="store_true")
    move = commands.add_parser(
        "relocate-source",
        help="Follow a moved source after checking shared snapshot history.",
    )
    move.add_argument("cache")
    move.add_argument("old_source")
    move.add_argument("new_source")
    move.add_argument("--datasets", "--dataset", nargs="+", action="extend")
    move.add_argument("--dry-run", action="store_true")
    detach = commands.add_parser(
        "take-ownership",
        help="Stop following the source. Review downloaded code before enabling local updates.",
    )
    detach.add_argument("cache")
    detach.add_argument("name")
    detach.add_argument(
        "--kind", choices=["dated", "non-dated"], default="dated"
    )
    args = parser.parse_args()
    if args.mode == "take-ownership":
        take_ownership(args.cache, args.name, args.kind)
    elif args.mode == "relocate-source":
        relocate_source(
            args.cache,
            args.old_source,
            args.new_source,
            datasets=args.datasets,
            dry_run=args.dry_run,
        )
    else:
        sync_local(**vars(args))


if __name__ == "__main__":
    main()
