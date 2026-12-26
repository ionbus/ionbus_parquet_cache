"""Convert trusted local 1.x caches. Loading legacy pickles can execute code."""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import os
import pickle
import re
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.dated_dataset import (
    DatedParquetDataset,
    FileMetadata,
    SnapshotMetadata,
    _LegacyDatedParquetDataset,
)
from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.non_dated_dataset import (
    NonDatedParquetDataset,
    _LegacyNonDatedParquetDataset,
)
from ionbus_parquet_cache.snapshot import dpd_metadata_suffix
from ionbus_parquet_cache.snapshot_manifest import (
    file_reference,
    local_path,
    normalize_date,
)


def _read_metadata(path: Path) -> SnapshotMetadata:
    """Preserve pandas compatibility with metadata from older releases."""
    metadata = pd.read_pickle(path)
    if isinstance(metadata, SnapshotMetadata):
        metadata._normalize_legacy_state()
    return metadata


class _TrustedSidecars:
    """Only conversion instances can deserialize local 1.x sidecars."""

    def _read_legacy_pickle(self, path: Path):
        root = Path(self.cache_dir)
        if not isinstance(path, Path) or not path.resolve().is_relative_to(
            root.resolve()
        ):
            raise ValidationError(
                f"Expected a local sidecar inside {root}: {path}"
            )
        with gzip.open(path, "rb") as stream:
            return pickle.load(stream)


class _DatedSource(_TrustedSidecars, _LegacyDatedParquetDataset):
    pass


class _NonDatedSource(_TrustedSidecars, _LegacyNonDatedParquetDataset):
    pass


def _date_schema(schema: pa.Schema, column: str) -> pa.Schema:
    if column not in schema.names:
        raise ValidationError(f"Missing date column {column}")
    return normalize_date(schema.empty_table(), column).schema


def _convert_file(source: Path, target: Path, column: str) -> int:
    """Normalize physical dates one source row group at a time."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with pq.ParquetFile(source) as old:
        schema = old.schema_arrow
        count = old.metadata.num_rows
        if (
            column in schema.names
            and schema.field(column).type != pa.date32()
        ):
            schema = _date_schema(schema, column)
            with pq.ParquetWriter(target, schema, compression="zstd") as out:
                for index in range(old.num_row_groups):
                    group = normalize_date(old.read_row_group(index), column)
                    # Preserve groups larger than the default writer size.
                    out.write_table(
                        group, row_group_size=max(1, group.num_rows)
                    )
                    del group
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


def _dated_metadata(root: Path, dest: Path, name: str, suffix: str):
    """Normalize a legacy inventory without reading the data it references."""
    meta_path = local_path(root, f"{name}/_meta_data/{name}_{suffix}.pkl.gz")
    meta = _read_metadata(meta_path)
    if not isinstance(meta, SnapshotMetadata) or (meta.name, meta.suffix) != (
        name,
        suffix,
    ):
        raise ValidationError(f"Invalid legacy metadata {meta_path}")
    dataset = DatedParquetDataset._from_config(dest, name, meta.yaml_config)
    for old in meta.files:
        old.path = old.path.replace("\\", "/")
        local_path(root / name, old.path)
        if dataset.date_partition == "day":
            day = old.partition_values[dataset.date_col]
            if type(day) is dt.date:
                old.partition_values[dataset.date_col] = day.isoformat()
    return (
        dataset,
        meta.provenance,
        {
            "files": meta.files,
            "schema": _date_schema(meta.schema, dataset.date_col),
            "cache_start_date": meta.cache_start_date,
            "cache_end_date": meta.cache_end_date,
            "yaml_config": meta.yaml_config,
            "lineage": meta.lineage,
            "suffix": suffix,
        },
    )


def _convert_dated(root: Path, dest: Path, name: str, ids: list[str]) -> None:
    legacy = _DatedSource(cache_dir=root, name=name)
    copied = {}
    for suffix in ids:
        dataset, provenance, metadata = _dated_metadata(
            root, dest, name, suffix
        )
        files = []
        count = 0
        for old in metadata.pop("files"):
            path = old.path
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
            files.append(
                FileMetadata(**new_ref, partition_values=old.partition_values)
            )
            count += rows
        dataset._publish_snapshot(
            files=files,
            provenance=legacy._read_provenance(provenance),
            **metadata,
        )
        reopened = DatedParquetDataset.open(dest, name)
        if reopened.pyarrow_dataset().count_rows() != count:
            raise ValidationError(
                f"Row count mismatch for {name} at {suffix}"
            )
        reopened.pyarrow_dataset().head(1)


def _convert_non_dated(
    root: Path, dest: Path, name: str, snapshots: dict
) -> None:
    legacy = _NonDatedSource(cache_dir=root, name=name)
    dataset = NonDatedParquetDataset(cache_dir=dest, name=name)
    for suffix, path in snapshots.items():
        sidecar = legacy._load_info_sidecar_payload(suffix)
        dataset._import_with_id(
            path,
            suffix,
            sidecar["info"],
            legacy._read_provenance(sidecar["provenance"]),
        )
        original = legacy.pyarrow_dataset(snapshot=suffix)
        converted = dataset.pyarrow_dataset()
        if (
            original.count_rows() != converted.count_rows()
            or not original.schema.equals(converted.schema)
        ):
            raise ValidationError(f"Import mismatch for {name} at {suffix}")
        converted.head(1)


def _discover(root: Path, all_snapshots: bool, datasets: list[str] | None):
    selected = set(datasets or [])
    dated = {}
    non_dated = {}
    for directory in sorted(root.iterdir()):
        if selected and directory.name not in selected:
            continue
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
            raise ValidationError(
                f"Already contains v2 metadata: {directory}"
            )
        ids = sorted(
            s
            for p in meta.iterdir()
            if (s := dpd_metadata_suffix(p.name, directory.name))
        )
        if ids:
            dated[directory.name] = ids if all_snapshots else ids[-1:]
    npds = root / "non-dated"
    if npds.is_dir():
        for directory in sorted(npds.iterdir()):
            if selected and directory.name not in selected:
                continue
            if not directory.is_dir():
                continue
            if (directory / "latest").exists() or (
                directory / "_data"
            ).exists():
                raise ValidationError(
                    f"Already contains v2 data: {directory}"
                )
            pattern = re.compile(
                re.escape(directory.name) + r"_([0-9A-Z]{7})(?:\.parquet)?"
            )
            snapshots = {}
            for p in sorted(directory.iterdir()):
                match = pattern.fullmatch(p.name)
                if match:
                    if match[1] in snapshots:
                        raise ValidationError(
                            f"Duplicate legacy snapshot {p}"
                        )
                    snapshots[match[1]] = p
            if snapshots:
                if not all_snapshots:
                    suffix = max(snapshots)
                    snapshots = {suffix: snapshots[suffix]}
                non_dated[directory.name] = snapshots
    missing = selected.difference(dated, non_dated)
    if missing:
        raise ValidationError(
            f"Unknown 1.x datasets: {', '.join(sorted(missing))}"
        )
    if not dated and not non_dated:
        raise ValidationError(f"No 1.x datasets found in {root}")
    return dated, non_dated


def _preflight(
    root: Path, staging: Path, dated: dict, non_dated: dict
) -> None:
    """Inspect all selected metadata before copying the first data file.

    Reload one snapshot at a time during conversion so full history does
    not require retaining every overlapping file inventory in memory.
    """
    # Legacy pickle hooks can raise arbitrary exceptions. Collect them per
    # snapshot and fail the entire preflight before any files are copied.
    problems = []
    for kind, groups, cls in (
        ("dated", dated, _DatedSource),
        ("non-dated", non_dated, _NonDatedSource),
    ):
        for name, snapshots in groups.items():
            legacy = cls(cache_dir=root, name=name)
            for suffix in snapshots:
                label = f"{kind} {name} [{suffix}]"
                provenance = None
                try:
                    if kind == "dated":
                        dataset, provenance, metadata = _dated_metadata(
                            root, staging, name, suffix
                        )
                        header = dataset._build_manifest(**metadata).header
                    else:
                        sidecar = legacy._load_info_sidecar_payload(suffix)
                        header = sidecar["info"]
                        provenance = sidecar["provenance"]
                    for error in snapshot_json.validation_errors(header):
                        problems.append(f"{label}: {error}")
                except Exception as exc:  # noqa: BLE001
                    problems.append(f"{label}: {exc}")
                try:
                    payload = legacy._read_provenance(provenance)
                    for error in snapshot_json.validation_errors(
                        {"provenance": payload}
                    ):
                        problems.append(f"{label}: {error}")
                except Exception as exc:  # noqa: BLE001
                    problems.append(f"{label} provenance: {exc}")
    if problems:
        raise ValidationError(
            "Conversion preflight failed:\n" + "\n".join(problems)
        )


def _build(
    root: Path, staging: Path, all_snapshots: bool, datasets: list[str] | None
) -> int:
    dated, non_dated = _discover(root, all_snapshots, datasets)
    _preflight(root, staging, dated, non_dated)
    count = 0
    for name, ids in dated.items():
        _convert_dated(root, staging, name, ids)
        count += len(ids)
    for name, snapshots in non_dated.items():
        _convert_non_dated(root, staging, name, snapshots)
        count += len(snapshots)
    for subdir in ("yaml", "code"):
        if (root / subdir).is_dir():
            shutil.copytree(root / subdir, staging / subdir)
    return count


def convert_trusted_cache(
    source: Path,
    destination: Path,
    *,
    all_snapshots: bool = False,
    datasets: list[str] | None = None,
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
        count = _build(root, staging, all_snapshots, datasets)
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


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        prog="ionbus-cache convert", description=__doc__
    )
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--all-snapshots", action="store_true")
    parser.add_argument(
        "--dataset",
        "--datasets",
        dest="datasets",
        nargs="+",
        action="extend",
        help="Convert only these names, including both kinds when present",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate a temporary copy and preview metadata without publishing",
    )
    args = parser.parse_args(argv)
    count = convert_trusted_cache(
        args.source,
        args.destination,
        all_snapshots=args.all_snapshots,
        datasets=args.datasets,
        dry_run=args.dry_run,
    )
    print(f"{count} snapshots {'verified' if args.dry_run else 'converted'}")


if __name__ == "__main__":
    main()
