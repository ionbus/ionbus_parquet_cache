"""Publish a local v2 trim, undo or rollback without deleting history."""

from __future__ import annotations

import argparse
import datetime as dt
from dataclasses import asdict, replace

import pyarrow.compute as pc
from ionbus_utils.date_utils import date_partition_range

from ionbus_parquet_cache.exceptions import ParquetCacheError, ValidationError
from ionbus_parquet_cache.local_cleanup import checked_history
from ionbus_parquet_cache.local_snapshots import (
    LocalSnapshots,
    _store,
    check_snapshot_order,
)
from ionbus_parquet_cache.partition import date_partition_column_name
from ionbus_parquet_cache.snapshot import generate_snapshot_suffix
from ionbus_parquet_cache.snapshot_history import SnapshotLineage
from ionbus_parquet_cache.snapshot_manifest import Manifest


def _trim(
    store: LocalSnapshots, source: Manifest, before: dt.date
) -> Manifest | None:
    """Keep complete partitions, including any that overlap the cutoff."""
    h = source.header
    unit = h["date_partition"]
    col = h["date_col"]
    key = date_partition_column_name(unit, col)
    values = source.inventory.column("partition_values").to_pylist()
    if any(row[key] is None for row in values):
        raise ValidationError("Missing date partition value")
    ranges = {
        v: date_partition_range(v, unit) for v in {row[key] for row in values}
    }
    retained = [
        i for i, row in enumerate(values) if ranges[row[key]][1] >= before
    ]
    if not retained:
        raise ValidationError("Trim would remove every partition")
    if len(retained) == len(values):
        return None
    start = min(ranges[values[i][key]][0] for i in retained)
    if unit != "day":
        # The first retained trading day can be later than the calendar
        # boundary. Read just its partition across all instrument buckets.
        first = [i for i in retained if ranges[values[i][key]][0] == start]
        boundary = replace(source, inventory=source.inventory.take(first))
        batches = store.dataset(boundary).to_batches(columns=[col])
        minima = (pc.min(batch.column(0)).as_py() for batch in batches)
        start = min((day for day in minima if day is not None), default=None)
        if start is None:
            raise ValidationError("No dates in first retained partition")
    return replace(
        source,
        header=dict(h, cache_start_date=start.isoformat()),
        inventory=source.inventory.take(retained),
    )


def republish(
    store: LocalSnapshots,
    operation: str,
    *,
    snapshot: str | None = None,
    before: dt.date | None = None,
    apply: bool = False,
) -> Manifest | None:
    """Verify a proposed publication. Only apply under the single-writer rule."""
    checked_history(store)
    current = store.open()
    prior = current.header["suffix"]
    lineage = current.header.get("lineage") or {}
    if not isinstance(lineage, dict):
        raise ValidationError("Invalid current snapshot lineage")
    if operation == "trim":
        if (
            store.kind != "dated"
            or type(before) is not dt.date
            or snapshot is not None
        ):
            raise ValidationError(
                "Trim requires a dated dataset and cutoff date"
            )
        source = current
    elif operation in ("undo-trim", "rollback"):
        if not snapshot or before is not None:
            raise ValidationError("Specify one snapshot ID")
        if operation == "undo-trim":
            if (
                store.kind != "dated"
                or snapshot != prior
                or lineage.get("operation") != "trim"
            ):
                raise ValidationError(
                    "Only the current trim can be undone. Review later changes before rollback."
                )
            snapshot = lineage.get("source_snapshot")
            if not snapshot or snapshot != lineage.get("base_snapshot"):
                raise ValidationError("Missing or inconsistent trim source")
        source = store.open(snapshot)
        if source.header["suffix"] >= prior:
            raise ValidationError("Restore requires an older snapshot")
    else:
        raise ValidationError(f"Unknown operation: {operation}")

    # Check all source files, including those needed for a subsequent undo.
    for row in source.inventory.to_pylist():
        store._verify(row)
    provenance = store.read_provenance(source)
    selected = _trim(store, source, before) if operation == "trim" else source
    if selected is None:
        return None
    suffix = generate_snapshot_suffix()
    check_snapshot_order(prior, suffix)
    record = SnapshotLineage(
        operation=operation,
        base_snapshot=prior,
        source_snapshot=source.header["suffix"],
        first_snapshot_id=lineage.get("first_snapshot_id"),
        requested_date_range=None,
        instrument_column=source.header.get("instrument_column"),
    )
    header = dict(
        selected.header,
        name=store.name,
        suffix=suffix,
        lineage=asdict(record),
    )
    header.pop("provenance", None)
    result = replace(selected, header=header)
    result.validate()
    if apply:
        return store.publish(result, provenance=provenance)
    return result


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        prog="ionbus-cache restore", description=__doc__
    )
    actions = parser.add_subparsers(dest="operation", required=True)
    for action in ("trim", "undo-trim", "rollback"):
        cmd = actions.add_parser(action)
        cmd.add_argument("cache")
        cmd.add_argument("dataset")
        if action == "trim":
            cmd.add_argument(
                "--before", type=dt.date.fromisoformat, required=True
            )
        else:
            cmd.add_argument("snapshot")
        if action == "rollback":
            cmd.add_argument("--non-dated", action="store_true")
        cmd.add_argument(
            "--apply", action="store_true", help="Publish the new snapshot"
        )
    args = vars(parser.parse_args(argv))
    kind = "non-dated" if args.pop("non_dated", False) else "dated"
    try:
        store = _store(args.pop("cache"), args.pop("dataset"), kind)
        result = republish(store, **args)
    except (ParquetCacheError, OSError, ValueError) as exc:
        parser.error(str(exc))
    if result is None:
        print("No complete partitions to trim")
        return
    h = result.header
    record = h["lineage"]
    verb = "Published" if args["apply"] else "Would publish"
    print(
        f"{verb} {store.name} {h['suffix']} ({record['operation']}) "
        f"from {record['source_snapshot']} after {record['base_snapshot']}, "
        f"{len(result.inventory)} files"
    )


if __name__ == "__main__":
    main()
