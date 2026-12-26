"""Rename one local v2 dataset without rewriting its snapshots."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from ionbus_parquet_cache.exceptions import ParquetCacheError, ValidationError
from ionbus_parquet_cache.local_cleanup import plan_retention
from ionbus_parquet_cache.local_snapshots import _store
from ionbus_parquet_cache.snapshot_manifest import validate_dataset


def rename_dataset(
    cache: str | Path,
    old_name: str,
    new_name: str,
    *,
    kind: str = "dated",
    apply: bool = False,
) -> Path:
    """Preview or perform a sibling rename. Serialize writes to both names."""
    for name in (old_name, new_name):
        validate_dataset(name, kind)
        if name.casefold() in {"code", "yaml", "non-dated"} or ":" in name:
            raise ValidationError(f"Reserved dataset name: {name}")
    source = _store(cache, old_name, kind)
    target = _store(cache, new_name, kind).root
    if not source.root.is_dir():
        raise FileNotFoundError(f"Missing dataset: {source.root}")
    if os.path.lexists(target):
        raise FileExistsError(f"Destination already exists: {target}")

    # Check every retained reference before moving its containing directory.
    # The empty expiration set keeps every manifest and all operator files.
    plan_retention(source, set(), grace_seconds=0)
    if apply:
        if os.path.lexists(target):
            raise FileExistsError(f"Destination already exists: {target}")
        source.root.rename(target)
    return target


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        prog="ionbus-cache rename", description=__doc__
    )
    parser.add_argument("cache")
    parser.add_argument("old_name")
    parser.add_argument("new_name")
    parser.add_argument("--non-dated", action="store_true")
    parser.add_argument(
        "--apply", action="store_true", help="Move the dataset directory"
    )
    args = parser.parse_args(argv)
    try:
        target = rename_dataset(
            args.cache,
            args.old_name,
            args.new_name,
            kind="non-dated" if args.non_dated else "dated",
            apply=args.apply,
        )
    except (OSError, ValueError, ParquetCacheError) as exc:
        parser.error(str(exc))
    verb = "Renamed" if args.apply else "Would rename"
    print(f"{verb} {args.old_name} to {target}")
    if args.apply:
        print(
            "Update YAML references and republish any advertised catalog listing."
        )


if __name__ == "__main__":
    main()
