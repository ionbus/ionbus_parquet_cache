"""Sync local caches, pull hosted snapshots or push to S3 and GCS."""

from __future__ import annotations

import argparse
import logging
import os
import shutil
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath
from tempfile import TemporaryDirectory
from typing import Any

from ionbus_utils.file_utils import get_file_hash

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.exceptions import (
    ParquetCacheError,
    SyncError,
)
from ionbus_parquet_cache.local_cleanup import (
    RetentionPlan,
    checked_history,
    plan_retention,
)
from ionbus_parquet_cache.local_snapshots import (
    LocalSnapshots,
    _local_root,
    _store,
    staged_file,
)
from ionbus_parquet_cache.object_push import ObjectPush
from ionbus_parquet_cache.object_snapshots import OBJECT_PREFIXES, _access
from ionbus_parquet_cache.remote_sync import (
    RemoteSource,
    hosted,
    prepare_remote,
)
from ionbus_parquet_cache.snapshot import is_valid_suffix
from ionbus_parquet_cache.snapshot_manifest import (
    local_path,
    validate_dataset,
)

_LOG = logging.getLogger(__name__)
_RESERVED = {"code", "yaml", "non-dated"}


def _same_bytes(left: Path, right: Path) -> bool:
    """Compare file contents without relying on mtime or a hash cache."""
    if left.stat().st_size != right.stat().st_size:
        return False
    with left.open("rb") as a, right.open("rb") as b:
        while True:
            block = a.read(1 << 20)
            if block != b.read(1 << 20):
                return False
            if not block:
                return True


def _check_file(path: Path, size: int, checksum: str | None = None) -> None:
    if (
        not path.is_file()
        or path.stat().st_size != size
        or (checksum is not None and get_file_hash(path) != checksum)
    ):
        raise SyncError(f"Size or checksum mismatch: {path}")


def _exists(target: Path) -> bool:
    if not os.path.lexists(target):
        return False
    if target.is_symlink() or not target.is_file():
        raise SyncError(f"Invalid sync destination: {target}")
    return True


@dataclass(frozen=True)
class _Copy:
    source: Path
    target: Path
    size: int
    checksum: str

    def needed(
        self, *, verify: bool, force: bool, local: bool = True
    ) -> bool:
        exists = _exists(self.target)
        if local:
            _check_file(
                self.source,
                self.size,
                self.checksum if verify or not exists else None,
            )
        if not exists:
            return True
        if self.target.stat().st_size == self.size and (
            not verify or get_file_hash(self.target) == self.checksum
        ):
            return False
        if not force:
            raise SyncError(f"Size or checksum mismatch: {self.target}")
        if local and not verify:
            _check_file(self.source, self.size, self.checksum)
        return True

    def copy(self) -> None:
        with staged_file(self.target) as staged:
            shutil.copyfile(self.source, staged)
            _check_file(staged, self.size, self.checksum)


@dataclass
class _Transfer:
    destination: LocalSnapshots
    files: list[_Copy]
    manifests: list[_Copy]
    latest: str | None
    retention: RetentionPlan | None = None
    superseded: str | None = None

    def apply(self) -> None:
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


def _check_replacements(dest: LocalSnapshots, replacements: dict) -> None:
    """Only restore bytes that agree with every retained reference."""
    for suffix in dest._ids():
        manifest = dest.open(suffix)
        for ref in manifest.references():
            item = replacements.get(ref["path"])
            if item and (ref["size_bytes"], ref["checksum"]) != (
                item.size,
                item.checksum,
            ):
                raise SyncError(
                    f"Replacing {item.target} would invalidate retained snapshot {suffix}"
                )


def _skips_snapshot(parents: dict[str, str], tip: str, pinned: str) -> bool:
    """Follow only selected manifests. A gap in the chain proves nothing."""
    while tip > pinned:
        parent = parents.get(tip)
        if parent is None or parent >= tip:
            return False
        tip = parent
    return tip < pinned


def _plan(
    source: LocalSnapshots,
    dest: LocalSnapshots,
    ids: list[str],
    *,
    history: bool,
    preview: bool,
    verify: bool,
    force: bool,
    grace_seconds: int | None,
    remote: RemoteSource | None = None,
) -> _Transfer:
    dest.check_layout()
    current = max(dest._ids(), default=None)
    pinned = None
    if os.path.lexists(dest.root / "latest"):
        pinned = dest.open().header["suffix"]
    incoming = max(ids)
    if current is not None and current > incoming:
        if pinned != current:
            raise SyncError(
                f"Repair latest for {dest.name} before syncing older history"
            )
        if not history and not force:
            raise SyncError(
                f"Destination {dest.name} is newer ({current} > {incoming})"
            )

    superseded = None
    if remote is None:
        # Only local sync checks for corrections outside the selection.
        # The newest local manifest can be ahead of an interrupted pointer.
        for suffix in dict.fromkeys((current, pinned)):
            if suffix is None or suffix in ids:
                continue
            tip = source._manifest_path(suffix)
            if tip.is_file():
                if not _same_bytes(tip, dest._manifest_path(suffix)):
                    raise SyncError(
                        f"Conflicting manifest for {dest.name} at {suffix}"
                    )
            elif suffix == pinned and incoming > suffix:
                superseded = suffix

    parents = {}
    files = {}
    manifests = []
    for suffix in ids:
        path = source._manifest_path(suffix)
        target = dest._manifest_path(suffix)
        if not path.is_file():
            raise SyncError(f"Missing source manifest: {path}")
        if _exists(target):
            if not _same_bytes(path, target):
                raise SyncError(
                    f"Conflicting manifest for {dest.name} at {suffix}"
                )
            manifest = dest.open(suffix)
        else:
            manifest = source.open(suffix)
            manifests.append(
                _Copy(path, target, path.stat().st_size, get_file_hash(path))
            )
        if remote and pinned:
            lineage = manifest.header.get("lineage")
            if isinstance(lineage, dict):
                parent = lineage.get("base_snapshot")
                if isinstance(parent, str) and is_valid_suffix(parent):
                    parents[suffix] = parent
        if preview:
            print(f"Snapshot {source.name} {suffix}")
            print(snapshot_json.dumps(manifest.header).decode())
            _preview(manifest.header)
            if manifest.header.get("provenance"):
                provenance = (
                    remote.reader if remote else source
                ).read_provenance(manifest)
                print(snapshot_json.dumps(provenance).decode())
                _preview(provenance, "provenance")
        for ref in manifest.references():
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
    pending = []
    replacements = {}
    for relative, item in files.items():
        needed = item.needed(verify=verify, force=force, local=remote is None)
        if remote and (verify or (needed and not preview)):
            remote.download(relative, item.source, item.size)
            _check_file(item.source, item.size, item.checksum)
            if not needed or preview:
                item.source.unlink()
        if needed:
            pending.append(item)
            if item.target.exists():
                replacements[relative] = item
    if replacements:
        _check_replacements(dest, replacements)
    latest = max(current, incoming) if current else incoming
    if remote and pinned and latest == incoming and incoming > pinned:
        if _skips_snapshot(parents, incoming, pinned):
            superseded = pinned
    transfer = _Transfer(
        dest,
        pending,
        manifests,
        latest if latest != pinned else None,
        superseded=superseded,
    )
    if grace_seconds is not None:
        # A forced transfer to a newer destination can fill older gaps,
        # but the source has no authority over history beyond its own tip.
        expired = {
            suffix for suffix in dest._ids() if suffix < incoming
        } - set(ids)
        transfer.retention = plan_retention(
            dest,
            expired,
            grace_seconds=grace_seconds,
            incoming_tip=incoming,
            incoming_files={
                item.target: (item.size, item.checksum)
                for item in files.values()
            },
        )
    return transfer


def _sources(
    root: Path, names: list[str] | None, selected_kind=None
) -> list[LocalSnapshots]:
    stores = []
    kinds = (selected_kind,) if selected_kind else ("dated", "non-dated")
    if names is None:
        names = []
        if "dated" in kinds:
            names.extend(
                p.name
                for p in root.iterdir()
                if p.is_dir()
                and p.name not in _RESERVED
                and ((p / "latest").exists() or (p / "_meta_data").is_dir())
            )
        folder = root / "non-dated"
        if "non-dated" in kinds and folder.is_dir():
            names.extend(p.name for p in folder.iterdir() if p.is_dir())
    for name in dict.fromkeys(names):
        if name in _RESERVED:
            raise SyncError(f"Reserved dataset name {name}")
        found = False
        for kind in kinds:
            store = _store(root, name, kind)
            if store.root.is_dir():
                stores.append(store)
                found = True
        if not found:
            raise SyncError(f"Dataset not found: {name}")
    if not stores:
        raise SyncError("No datasets selected")
    return stores


def _source_files(src, include_yaml, include_code):
    for folder, enabled in (("yaml", include_yaml), ("code", include_code)):
        if not enabled:
            continue
        directory = local_path(src, folder)
        if directory.is_symlink():
            raise SyncError(f"Refusing to copy link: {directory}")
        for path in sorted(directory.rglob("*")):
            if path.is_symlink():
                raise SyncError(f"Refusing to copy link: {path}")
            if not path.is_file() or "__pycache__" in path.parts:
                continue
            yield path, path.relative_to(src).as_posix()


def _plan_sources(
    src: Path,
    dst: Path,
    include_yaml: bool,
    include_code: bool,
    force: bool,
    problems: list[str],
) -> list[_Copy]:
    extras = []
    for path, relative in _source_files(src, include_yaml, include_code):
        target = local_path(dst, relative)
        if _exists(target):
            if _same_bytes(path, target):
                continue
            if not force:
                problems.append(
                    f"Different {relative.split('/')[0]} file: {target}"
                )
                continue
        extras.append(
            _Copy(path, target, path.stat().st_size, get_file_hash(path))
        )
    return extras


def _check_write_paths(root: Path, selected: list[Path]) -> None:
    """Reject overlapping paths and links before the first staged copy."""
    files = set(selected)
    parents = set()
    for path in selected:
        parent = path.parent
        while parent != root and parent not in parents:
            if (
                parent in files
                or parent.is_symlink()
                or (parent.exists() and not parent.is_dir())
            ):
                raise SyncError(
                    f"Invalid sync destination directory: {parent}"
                )
            parents.add(parent)
            parent = parent.parent


def _target_name(store, mapping):
    name = mapping.get(store.name, store.name)
    validate_dataset(name, store.kind)
    if name.casefold() in _RESERVED:
        raise SyncError(f"Reserved destination name {name}")
    return name


def _target(dst, store, mapping, targets):
    target = _store(dst, _target_name(store, mapping), store.kind)
    key = str(target.root.resolve()).casefold()
    if key in targets:
        raise SyncError(f"Duplicate destination: {target.root}")
    targets.add(key)
    return target


def _pull_remote(
    source,
    dst,
    *,
    datasets,
    snapshots,
    all_snapshots,
    force,
    dry_run,
    verify,
    kind,
    get_client,
    filesystem,
    anonymous,
):
    if not datasets:
        raise SyncError(
            "Hosted pulls require --dataset or a YAML dataset mapping"
        )
    if source.startswith(OBJECT_PREFIXES):
        if get_client is not None:
            raise SyncError("get_client requires HTTPS")
    elif filesystem is not None or anonymous:
        raise SyncError("Cloud filesystem options require an S3 or GCS cache")
    mapping = datasets if isinstance(datasets, dict) else {}
    problems = []
    transfers = []
    targets = set()
    with TemporaryDirectory() as staging:
        for index, name in enumerate(dict.fromkeys(datasets)):
            try:
                if name.casefold() in _RESERVED:
                    raise SyncError(f"Reserved dataset name {name}")
                remote, ids = prepare_remote(
                    source,
                    Path(staging) / str(index),
                    name,
                    kind=kind,
                    snapshots=snapshots,
                    all_snapshots=all_snapshots,
                    get_client=get_client,
                    filesystem=filesystem,
                    anonymous=anonymous,
                )
                store = remote.staged
                target = _target(dst, store, mapping, targets)
                transfers.append(
                    _plan(
                        store,
                        target,
                        ids,
                        history=bool(snapshots),
                        preview=dry_run,
                        verify=verify,
                        force=force,
                        grace_seconds=None,
                        remote=remote,
                    )
                )
            except (ParquetCacheError, OSError, ValueError) as exc:
                problems.append(f"{name}: {exc}")
        if problems:
            raise SyncError("Sync preflight failed:\n" + "\n".join(problems))
        return _finish(dst, transfers, [], dry_run)


def sync_local(
    source: str | Path,
    destination: str | Path,
    *,
    mode: str = "pull",
    datasets: list[str] | dict[str, str] | None = None,
    snapshots: list[str] | None = None,
    all_snapshots: bool = False,
    include_yaml: bool = True,
    include_code: bool = True,
    force: bool = False,
    dry_run: bool = False,
    verify: bool = False,
    delete: bool = False,
    grace_seconds: int | None = None,
    kind: str | None = None,
    get_client=None,
    filesystem=None,
    anonymous: bool = False,
) -> list[Path] | list[str]:
    """Return selected local paths or uploaded S3/GCS object URIs.

    Hosted sources require named datasets. Pull only snapshot references,
    without the separate code and YAML directories. Use get_client for HTTPS
    or filesystem/anonymous for S3 or GCS. Dry runs leave the destination untouched.
    """
    if mode not in ("push", "pull"):
        raise SyncError("Use pull or push")
    if snapshots and all_snapshots:
        raise SyncError("Select explicit snapshots or all snapshots")
    if delete and not all_snapshots:
        raise SyncError("--delete requires --all-snapshots")
    if delete and (grace_seconds is None or grace_seconds < 0):
        raise SyncError("--delete requires nonnegative --grace-seconds")
    if not delete and grace_seconds is not None:
        raise SyncError("--grace-seconds requires --delete")
    if kind not in (None, "dated", "non-dated"):
        raise SyncError("Expected dated or non-dated")
    if isinstance(destination, str) and destination.startswith(
        OBJECT_PREFIXES
    ):
        if (
            mode != "push"
            or hosted(source)
            or delete
            or get_client is not None
            or anonymous
        ):
            raise SyncError(
                "Cloud destinations require a local push without --delete, get_client or anonymous"
            )
        src = _local_root(source).resolve(strict=True)
        if not src.is_dir():
            raise SyncError("Source must be a directory")
        mapping = datasets if isinstance(datasets, dict) else {}
        targets = set()
        stores = _sources(
            src, list(datasets) if datasets is not None else None, kind
        )
        push = ObjectPush(destination, filesystem, verify=verify, force=force)
        try:
            with _access(push.factory.provider, push.root):
                for store in stores:
                    if (
                        store.root.is_symlink()
                        or store.root.parent.is_symlink()
                    ):
                        raise SyncError(
                            f"Refusing to publish linked dataset: {store.root}"
                        )
                    store.check_layout()
                    name = _target_name(store, mapping)
                    key = (store.kind, name.casefold())
                    if key in targets:
                        raise SyncError(f"Duplicate destination: {name}")
                    targets.add(key)
                    ids = (
                        sorted(set(snapshots))
                        if snapshots
                        else [store.latest()]
                    )
                    if all_snapshots:
                        ids = sorted(set(ids).union(store._ids()))
                    push.dataset(store, name, ids, history=bool(snapshots))
                for path, relative in _source_files(
                    src, include_yaml, include_code
                ):
                    push.extra(path, relative)
            return push.finish(dry_run)
        except (OSError, ValueError) as exc:
            raise SyncError(f"Cloud push failed: {exc}") from exc
    dst = _local_root(destination).resolve()
    if dst.exists() and not dst.is_dir():
        raise SyncError("Source and destination must be directories")
    if hosted(source):
        if mode != "pull" or delete:
            raise SyncError(
                "Hosted sources support pull without --delete only"
            )
        return _pull_remote(
            source,
            dst,
            datasets=datasets,
            snapshots=snapshots,
            all_snapshots=all_snapshots,
            force=force,
            dry_run=dry_run,
            verify=verify,
            kind=kind,
            get_client=get_client,
            filesystem=filesystem,
            anonymous=anonymous,
        )
    if get_client is not None or filesystem is not None or anonymous:
        raise SyncError("Remote options require a hosted source")
    src = _local_root(source).resolve(strict=True)
    if not src.is_dir():
        raise SyncError("Source and destination must be directories")
    if src.is_relative_to(dst) or dst.is_relative_to(src):
        raise SyncError("Source and destination must be separate cache roots")
    problems = []
    transfers = []
    mapping = datasets if isinstance(datasets, dict) else {}
    names = list(datasets) if datasets is not None else None
    targets = set()
    for store in _sources(src, names, kind):
        try:
            target = _target(dst, store, mapping, targets)
            ids = sorted(set(snapshots)) if snapshots else [store.latest()]
            if delete:
                ids = sorted(checked_history(store))
            elif all_snapshots:
                ids = sorted(set(ids).union(store._ids()))
            transfers.append(
                _plan(
                    store,
                    target,
                    ids,
                    history=bool(snapshots),
                    preview=dry_run,
                    verify=verify,
                    force=force,
                    grace_seconds=grace_seconds,
                )
            )
        except (ParquetCacheError, OSError, ValueError) as exc:
            problems.append(f"{store.kind} {store.name}: {exc}")

    extras = _plan_sources(
        src, dst, include_yaml, include_code, force, problems
    )
    if problems:
        raise SyncError("Sync preflight failed:\n" + "\n".join(problems))
    return _finish(dst, transfers, extras, dry_run)


def _finish(dst, transfers, extras, dry_run):
    selected = [item.target for item in extras]
    for transfer in transfers:
        root = transfer.destination.root
        selected.extend(
            item.target for item in transfer.files + transfer.manifests
        )
        if transfer.latest is not None:
            selected.append(root / "latest")
    _check_write_paths(dst, selected)
    removals = []
    for transfer in transfers:
        if transfer.superseded:
            _LOG.warning(
                "%s: advancing from destination snapshot %s to %s may "
                "supersede local corrections. Review the previous "
                "snapshot before retiring it.",
                transfer.destination.root,
                transfer.superseded,
                transfer.latest,
            )
        plan = transfer.retention
        if plan is not None:
            removals.extend(plan.removals)
            if dry_run:
                for suffix in sorted(plan.deferred):
                    print(
                        f"DEFER {transfer.destination.name} {suffix} (reader grace)"
                    )
    if dry_run:
        for path in selected:
            print(f"WRITE {path.relative_to(dst)}")
        for path in removals:
            print(f"DELETE {path.relative_to(dst)}")
    else:
        for item in extras:
            item.copy()
        for transfer in transfers:
            transfer.apply()
        for path in removals:
            path.unlink()
    return selected


def load_sync_config(path: Path) -> dict:
    """Read declarative transfer settings. Destructive options stay on the CLI."""
    with path.open(encoding="utf-8") as stream:
        config = snapshot_json.load_yaml_metadata(stream)
    allowed = {
        "source_cache",
        "dest_cache",
        "datasets",
        "include_code",
        "include_yaml",
    }
    if not isinstance(config, dict):
        raise SyncError("Expected a sync YAML mapping")
    unknown = set(config) - allowed
    if unknown:
        raise SyncError(f"Unknown sync settings: {unknown}")
    options = {}
    for key, option in (
        ("source_cache", "source"),
        ("dest_cache", "destination"),
    ):
        root = config.get(key)
        if not isinstance(root, str) or not root.strip():
            raise SyncError(f"Missing or invalid {key}")
        options[option] = (
            root
            if hosted(root)
            and (option == "source" or root.startswith(OBJECT_PREFIXES))
            else path.parent / _local_root(root)
        )
    for key in ("include_yaml", "include_code"):
        enabled = config.get(key, True)
        if type(enabled) is not bool:
            raise SyncError(f"Expected a boolean for {key}")
        options[key] = enabled
    if "datasets" in config:
        entries = config["datasets"]
        if not isinstance(entries, dict) or not entries:
            raise SyncError("Expected a nonempty datasets mapping")
        mapping = {}
        for name, entry in entries.items():
            validate_dataset(name, "dated")
            if not isinstance(entry, dict) or set(entry) - {"dest_name"}:
                raise SyncError(f"Invalid sync settings for {name}")
            mapping[name] = entry.get("dest_name", name)
        options["datasets"] = mapping
    return options


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        prog="ionbus-cache sync", description=__doc__
    )
    commands = parser.add_subparsers(dest="mode", required=True)
    for mode in ("pull", "push"):
        cmd = commands.add_parser(mode)
        cmd.add_argument("source", nargs="?")
        cmd.add_argument("destination", nargs="?")
        cmd.add_argument(
            "--config",
            type=Path,
            help="Sync YAML with roots and dataset mappings",
        )
        cmd.add_argument("--datasets", "--dataset", nargs="+")
        cmd.add_argument(
            "--kind",
            choices=("dated", "non-dated"),
            help="Select one dataset type, bypassing automatic probing",
        )
        if mode == "pull":
            cmd.add_argument(
                "--anonymous",
                action="store_true",
                help="Read a public S3 or GCS bucket without credentials",
            )
        group = cmd.add_mutually_exclusive_group()
        group.add_argument("--snapshot", dest="snapshots", nargs="+")
        group.add_argument("--all-snapshots", action="store_true")
        cmd.add_argument("--dry-run", action="store_true")
        cmd.add_argument(
            "--delete",
            action="store_true",
            help="Retire destination history absent from --all-snapshots after publication",
        )
        cmd.add_argument(
            "--grace-seconds",
            type=int,
            help="Reader grace required with --delete",
        )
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
            "--force",
            action="store_true",
            help="Accept source code and YAML changes and safe file repairs. Never replace conflicting manifests.",
        )
    args = vars(parser.parse_args(argv))
    config = args.pop("config")
    if config is not None:
        if any(
            args[key] is not None
            for key in ("source", "destination", "datasets")
        ):
            parser.error("--config supplies both roots and dataset selection")
        options = load_sync_config(config)
        for key in ("include_yaml", "include_code"):
            options[key] = options[key] and args[key]
        args.update(options)
    elif not args["source"] or not args["destination"]:
        parser.error("Specify source and destination or --config")
    try:
        sync_local(**args)
    except (ParquetCacheError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
