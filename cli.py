"""Manage IonBus Parquet Cache datasets and federated site catalogs."""

from __future__ import annotations

import argparse
import sys

from ionbus_parquet_cache import (
    convert_cache,
    federated_cli,
    local_cleanup,
    local_rename,
    local_repair,
    local_restore,
    local_sync,
    publish_catalog,
)
from ionbus_parquet_cache.import_npd import import_npd_main
from ionbus_parquet_cache.local_subset import local_subset_main
from ionbus_parquet_cache.update_datasets import update_cache_main
from ionbus_parquet_cache.yaml_create_datasets import create_cache_main

_COMMANDS = {
    "create": (create_cache_main, "Create or reconfigure datasets from YAML"),
    "update": (update_cache_main, "Update datasets using saved settings"),
    "import": (import_npd_main, "Import a non-dated Parquet snapshot"),
    "subset": (local_subset_main, "Build a dated subset from YAML"),
    "sync": (local_sync.main, "Pull or push selected snapshots"),
    "catalog": (federated_cli.main, "Refresh, search or list site catalogs"),
    "publish": (publish_catalog.main, "Publish a site's DuckDB catalog"),
    "cleanup": (local_cleanup.main, "Retire old snapshots and unused files"),
    "restore": (local_restore.main, "Trim, undo a trim or roll back"),
    "repair": (local_repair.main, "Verify a snapshot and rebuild latest"),
    "rename": (local_rename.main, "Rename a dataset"),
    "convert": (convert_cache.main, "Convert a trusted 1.x cache to 2.0"),
}


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="ionbus-cache",
        description=__doc__,
        epilog="Run ionbus-cache COMMAND --help for command-specific options.",
    )
    commands = parser.add_subparsers(
        title="commands", metavar="COMMAND", required=True
    )
    for name, (handler, description) in _COMMANDS.items():
        commands.add_parser(
            name, help=description, add_help=False
        ).set_defaults(handler=handler)
    # Leave the command's flags (including --help) to its own parser.
    args = sys.argv[1:] if argv is None else argv
    command = parser.parse_args(args[:1])
    return command.handler(args[1:])
