"""Convert trusted local 1.x caches. Loading legacy pickles can execute code."""

from __future__ import annotations

import argparse
import datetime as dt
import os
import re
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from ionbus_parquet_cache import v2
from ionbus_parquet_cache.dated_dataset import (
    DatedParquetDataset,
    FileMetadata,
    SnapshotMetadata,
)
from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.non_dated_dataset import NonDatedParquetDataset
from ionbus_parquet_cache.snapshot import dpd_metadata_suffix
from ionbus_parquet_cache.snapshot_manifest import (
    file_reference,
    local_path,
    normalize_date,
)


def _date_schema(schema: pa.Schema, column: str) -> pa.Schema:
    if column not in schema.names:
        raise ValidationError(f"Missing date column {column}")
    return normalize_date(schema.empty_table(), column).schema


def _convert_file(source: Path, target: Path, column: str) -> int:
    """Rewrite only files with a physical timestamp date, in bounded batches."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with pq.ParquetFile(source) as old:
        schema = old.schema_arrow
        count = old.metadata.num_rows
        if column in schema.names and schema.field(column).type != pa.date32():
            schema = _date_schema(schema, column)
            with pq.ParquetWriter(target, schema, compression="zstd") as out:
                for batch in old.iter_batches():
                    out.write_table(
                        normalize_date(pa.Table.from_batches([batch]), column)
                    )
        else:
            shutil.copy2(source, target)
    with pq.ParquetFile(target) as new:
        if new.metadata.num_rows != count or not new.schema_arrow.equals(
            schema
        ):
            raise ValidationError(
                f"Conversion verification failed for {source}"
            )
    return count


def _convert_dated(root: Path, dest: Path, name: str, ids: list[str]) -> None:
    legacy = DatedParquetDataset(cache_dir=root, name=name)
    copied = {}
    for suffix in ids:
        meta_path = local_path(
            root, f"{name}/_meta_data/{name}_{suffix}.pkl.gz"
        )
        meta = SnapshotMetadata.from_pickle(meta_path)
        if not isinstance(meta, SnapshotMetadata) or (
            meta.name,
            meta.suffix,
        ) != (name, suffix):
            raise ValidationError(f"Invalid legacy metadata {meta_path}")
        dataset = v2.DatedParquetDataset._from_config(
            dest, name, meta.yaml_config
        )
        files = []
        count = 0
        for old in meta.files:
            path = old.path.replace("\\", "/")
            if path.split("/")[0] in {
                "_meta_data",
                "_provenance",
                "latest",
                "_upstream.json",
            }:
                raise ValidationError(f"Reserved legacy path {path}")
            if path not in copied:
                src = local_path(root / name, path)
                dst = local_path(dest / name, path)
                ref = file_reference(root / name, path)
                if (
                    ref["checksum"] != old.checksum
                    or ref["size_bytes"] != old.size_bytes
                ):
                    raise ValidationError(
                        f"Legacy file integrity failure: {path}"
                    )
                n = _convert_file(src, dst, dataset.date_col)
                copied[path] = (
                    old.checksum,
                    n,
                    file_reference(dest / name, path),
                )
            checksum, rows, new_ref = copied[path]
            if old.checksum != checksum:
                raise ValidationError(
                    f"Conflicting legacy references for {path}"
                )
            values = dict(old.partition_values)
            if dataset.date_partition == "day":
                day = values[dataset.date_col]
                if type(day) is dt.date:
                    values[dataset.date_col] = day.isoformat()
            files.append(FileMetadata(**new_ref, partition_values=values))
            count += rows
        dataset._publish_snapshot(
            files=files,
            schema=_date_schema(meta.schema, dataset.date_col),
            cache_start_date=meta.cache_start_date,
            cache_end_date=meta.cache_end_date,
            yaml_config=meta.yaml_config,
            lineage=meta.lineage,
            provenance=legacy.read_provenance(suffix),
            suffix=suffix,
        )
        reopened = v2.DatedParquetDataset.open(dest, name)
        if reopened.pyarrow_dataset().count_rows() != count:
            raise ValidationError(f"Row count mismatch for {name} at {suffix}")
        reopened.pyarrow_dataset().head(1)


def _convert_non_dated(
    root: Path, dest: Path, name: str, snapshots: dict
) -> None:
    legacy = NonDatedParquetDataset(cache_dir=root, name=name)
    dataset = v2.NonDatedParquetDataset(cache_dir=dest, name=name)
    for suffix, path in snapshots.items():
        dataset._import_with_id(
            path,
            suffix,
            legacy._load_snapshot_info(suffix),
            legacy.read_provenance(suffix),
        )
        original = legacy.pyarrow_dataset(snapshot=suffix)
        converted = dataset.pyarrow_dataset()
        if (
            original.count_rows() != converted.count_rows()
            or not original.schema.equals(converted.schema)
        ):
            raise ValidationError(f"Import mismatch for {name} at {suffix}")
        converted.head(1)


def _build(root: Path, staging: Path, all_snapshots: bool) -> int:
    count = 0
    for directory in sorted(root.iterdir()):
        if not directory.is_dir() or directory.name in {
            "non-dated",
            "yaml",
            "code",
        }:
            continue
        meta = directory / "_meta_data"
        if not meta.is_dir():
            continue
        if (directory / "latest").exists() or any(meta.glob("*.parquet")):
            raise ValidationError(f"Already contains v2 metadata: {directory}")
        ids = sorted(
            s
            for p in meta.iterdir()
            if (s := dpd_metadata_suffix(p.name, directory.name))
        )
        if ids:
            selected = ids if all_snapshots else ids[-1:]
            _convert_dated(root, staging, directory.name, selected)
            count += len(selected)
    npds = root / "non-dated"
    if npds.is_dir():
        for directory in sorted(npds.iterdir()):
            if not directory.is_dir():
                continue
            if (directory / "latest").exists() or (
                directory / "_data"
            ).exists():
                raise ValidationError(f"Already contains v2 data: {directory}")
            pattern = re.compile(
                re.escape(directory.name) + r"_([0-9A-Z]{7})(?:\.parquet)?"
            )
            snapshots = {}
            for p in sorted(directory.iterdir()):
                match = pattern.fullmatch(p.name)
                if match:
                    if match[1] in snapshots:
                        raise ValidationError(f"Duplicate legacy snapshot {p}")
                    snapshots[match[1]] = p
            if snapshots:
                if not all_snapshots:
                    suffix = max(snapshots)
                    snapshots = {suffix: snapshots[suffix]}
                _convert_non_dated(root, staging, directory.name, snapshots)
                count += len(snapshots)
    if not count:
        raise ValidationError(f"No 1.x datasets found in {root}")
    for subdir in ("yaml", "code"):
        if (root / subdir).is_dir():
            shutil.copytree(root / subdir, staging / subdir)
    return count


def convert_trusted_cache(
    source: Path,
    destination: Path,
    *,
    all_snapshots: bool = False,
    dry_run: bool = False,
) -> int:
    """Stage a new root beside its destination. Only use trusted pickle sources."""
    root = source.resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    if os.path.lexists(destination):
        raise FileExistsError(destination)
    dest = destination.resolve()
    if dest.is_relative_to(root):
        raise ValidationError(
            "Conversion destination must be outside the source"
        )
    if not dry_run:
        dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=None if dry_run else dest.parent) as tmp:
        staging = Path(tmp) / "cache"
        count = _build(root, staging, all_snapshots)
        if dry_run:
            for path in sorted(staging.rglob("*")):
                if not path.is_file():
                    continue
                print(path.relative_to(staging))
                if (
                    path.parent.name == "_meta_data"
                    and path.suffix == ".parquet"
                ):
                    print(
                        pq.read_metadata(path)
                        .metadata[b"snapshot"]
                        .decode("utf-8")
                    )
                elif (
                    path.parent.name == "_provenance"
                    and path.suffix == ".json"
                ):
                    print(path.read_text(encoding="utf-8"))
        else:
            if os.path.lexists(dest):
                raise FileExistsError(dest)
            staging.rename(dest)
        return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--all-snapshots", action="store_true")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate a temporary copy and preview metadata without publishing",
    )
    args = parser.parse_args()
    count = convert_trusted_cache(
        args.source,
        args.destination,
        all_snapshots=args.all_snapshots,
        dry_run=args.dry_run,
    )
    print(f"{count} snapshots {'verified' if args.dry_run else 'converted'}")


if __name__ == "__main__":
    main()
