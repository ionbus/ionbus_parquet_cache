"""Maintain the local combined catalog and search it offline."""

from __future__ import annotations

import argparse
import sys

import duckdb

from ionbus_parquet_cache.exceptions import ParquetCacheError
from ionbus_parquet_cache.federated_catalog import FederatedCatalog
from ionbus_parquet_cache.object_snapshots import OBJECT_PREFIXES


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="ionbus-cache catalog", description=__doc__
    )
    parser.add_argument(
        "--catalog", help="Local file overriding IBU_PARQUET_CATALOG"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    refresh = commands.add_parser(
        "refresh", help="Import a site or update all imported sites"
    )
    group = refresh.add_mutually_exclusive_group(required=True)
    group.add_argument("source", nargs="?", help="Site catalog path or URL")
    group.add_argument(
        "--all", action="store_true", help="Refresh previously imported sites"
    )
    refresh.add_argument(
        "--anonymous",
        action="store_true",
        help="Use anonymous S3 or GCS access",
    )
    refresh.add_argument(
        "--relocate",
        metavar="SITE_ID",
        help="Approve a new catalog address for an existing site",
    )
    search = commands.add_parser(
        "search", help="Search offline by dataset name, description or tag"
    )
    search.add_argument("text")
    commands.add_parser("list", help="List imported caches and aliases")
    args = parser.parse_args(argv)
    if args.command == "refresh" and args.all and args.relocate is not None:
        parser.error("--relocate requires one new catalog address")
    errors = (ParquetCacheError, OSError, ValueError, duckdb.Error)
    try:
        catalog = FederatedCatalog(args.catalog)
        if args.command == "list":
            print(catalog.caches().to_string(index=False))
        elif args.command == "search":
            matches = catalog.search(args.text)
            print(
                matches[
                    [
                        "alias",
                        "name",
                        "kind",
                        "site_id",
                        "cache_id",
                        "description",
                    ]
                ].to_string(index=False)
            )
        else:
            sources = [args.source]
            if args.all:
                status = catalog.status()
                sources = status.loc[
                    status.site_id.notna(), "source"
                ].tolist()
            failed = False
            for source in sources:
                try:
                    site = catalog.refresh(
                        source,
                        relocate=args.relocate,
                        anonymous=args.anonymous
                        and source.startswith(OBJECT_PREFIXES),
                    )
                    print(f"Refreshed {site}")
                except errors as exc:
                    failed = True
                    print(f"Refresh failed. {exc}", file=sys.stderr)
            if failed:
                raise SystemExit(1)
    except errors as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
