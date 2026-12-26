"""Verify the newest local v2 snapshot and repair its latest pointer."""

from __future__ import annotations

import argparse

from ionbus_parquet_cache.exceptions import ParquetCacheError
from ionbus_parquet_cache.local_snapshots import _store


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        prog="ionbus-cache repair", description=__doc__
    )
    parser.add_argument("cache")
    parser.add_argument("dataset")
    parser.add_argument("--non-dated", action="store_true")
    parser.add_argument(
        "--rebuild-latest",
        action="store_true",
        required=True,
        help="Restore latest to the greatest verified snapshot ID",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Verify without writing"
    )
    args = parser.parse_args(argv)
    kind = "non-dated" if args.non_dated else "dated"
    try:
        store = _store(args.cache, args.dataset, kind)
        if store.root.is_symlink() or (
            args.non_dated and store.root.parent.is_symlink()
        ):
            parser.error("Linked dataset directory")
        suffix = store.repair_latest(dry_run=args.dry_run)
    except (OSError, ValueError, ParquetCacheError) as exc:
        parser.error(str(exc))
    print(f"Verified {args.dataset} snapshot {suffix}")
    print("No changes made" if args.dry_run else f"latest points to {suffix}")


if __name__ == "__main__":
    main()
