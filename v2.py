"""Local RC1 dataset APIs. No automatic fallback to the 1.x decoder."""

from __future__ import annotations

import datetime as dt
import os
import shutil
from contextlib import nullcontext
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
from pydantic import PrivateAttr

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.cache_registry import CacheRegistry as BaseRegistry
from ionbus_parquet_cache.cache_registry import DatasetType
from ionbus_parquet_cache.dated_dataset import (
    DatedParquetDataset as BaseDated,
)
from ionbus_parquet_cache.dated_dataset import (
    FileMetadata,
    SnapshotMetadata,
    dpd_config_for_metadata,
    dpd_from_metadata_config,
)
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    SnapshotPublishError,
    ValidationError,
)
from ionbus_parquet_cache.local_snapshots import (
    LocalSnapshots,
    check_snapshot_order,
    to_pandas,
)
from ionbus_parquet_cache.non_dated_dataset import (
    NonDatedParquetDataset as BaseNonDated,
)
from ionbus_parquet_cache.parquet_dataset_base import (
    SNAPSHOT_INFO_KEYS,
    ParquetDataset,
)
from ionbus_parquet_cache.partition import PartitionSpec
from ionbus_parquet_cache.snapshot import generate_snapshot_suffix
from ionbus_parquet_cache.snapshot_history import (
    DateRange,
    SnapshotLineage,
    SnapshotProvenanceRef,
)
from ionbus_parquet_cache.snapshot_manifest import (
    Manifest,
    file_reference,
    local_path,
    normalize_date,
)
from ionbus_parquet_cache.update_pipeline import UpdatePlan, validate_schema

__all__ = [
    "CacheRegistry",
    "DatasetType",
    "DatedParquetDataset",
    "NonDatedParquetDataset",
    "local_subset",
]


def local_subset(spec_path: str | Path, **options):
    """Materialize dated subsets using only local v2 snapshots."""
    from ionbus_parquet_cache.local_subset import local_subset as subset

    return subset(spec_path, dataset_cls=DatedParquetDataset, **options)


def _local_root(cache_dir: str | Path) -> Path:
    if str(cache_dir).lower().startswith(("gs:", "s3:", "http:", "https:")):
        raise ValidationError("RC1 requires a local cache directory")
    return Path(cache_dir)


def _store(cache_dir: str | Path, name: str, kind: str) -> LocalSnapshots:
    path = name if kind == "dated" else f"non-dated/{name}"
    return LocalSnapshots(
        local_path(_local_root(cache_dir), path), name, kind
    )


def _update_store(cache_dir: str | Path, name: str) -> LocalSnapshots:
    """Validate a local update target before loading configured code."""
    store = _store(cache_dir, name, "dated")
    if name.casefold() in {"code", "yaml", "non-dated"} or ":" in name:
        raise ValidationError(f"Reserved dataset name: {name}")
    if store.root.is_symlink() or (
        store.root.exists() and not store.root.is_dir()
    ):
        raise ValidationError(f"Invalid update directory: {store.root}")
    return store


def _lineage(value: dict | None) -> SnapshotLineage | None:
    if value is None:
        return None
    data = dict(value)
    if data.get("requested_date_range"):
        data["requested_date_range"] = DateRange(
            **data["requested_date_range"]
        )
    for key in ("added_date_ranges", "rewritten_date_ranges"):
        data[key] = [DateRange(**v) for v in data.get(key, [])]
    return SnapshotLineage(**data)


def _config(header: dict) -> dict:
    """Required reader fields always take precedence over captured settings."""
    config = dict(header.get("yaml_config", {}))
    for key in (
        "partition_columns",
        "date_col",
        "date_partition",
        "instrument_column",
        "num_instrument_buckets",
        "description",
        *SNAPSHOT_INFO_KEYS,
    ):
        if key in header:
            config[key] = header[key]
    return config


def _metadata_from_manifest(manifest: Manifest) -> SnapshotMetadata:
    h = manifest.header
    files = [FileMetadata(**row) for row in manifest.inventory.to_pylist()]
    partitions = {}
    for col in h["partition_columns"]:
        values = {f.partition_values[col] for f in files}
        partitions[col] = sorted(values, key=lambda x: (x is None, x))
    ref = h.get("provenance")
    return SnapshotMetadata(
        name=h["name"],
        suffix=h["suffix"],
        schema=manifest.schema,
        files=files,
        yaml_config=_config(h),
        partition_values=partitions,
        cache_start_date=(
            dt.date.fromisoformat(h["cache_start_date"])
            if h["cache_start_date"]
            else None
        ),
        cache_end_date=(
            dt.date.fromisoformat(h["cache_end_date"])
            if h["cache_end_date"]
            else None
        ),
        lineage=_lineage(h.get("lineage")),
        provenance=(
            SnapshotProvenanceRef(
                ref["path"], ref["checksum"], ref["size_bytes"]
            )
            if ref
            else None
        ),
    )


class _LocalDataset(ParquetDataset):
    """Pin a validated manifest until the next explicit refresh."""

    _manifest: Manifest | None = PrivateAttr(default=None)

    def model_post_init(self, context: Any, /) -> None:
        super().model_post_init(context)
        _store(self.cache_dir, self.name, self._kind)

    @property
    def _kind(self) -> str:
        return "dated" if self.is_dated_dataset_type else "non-dated"

    @property
    def _store(self) -> LocalSnapshots:
        return _store(self.cache_dir, self.name, self._kind)

    def _discover_current_suffix(self) -> str:
        return self._store.latest()

    def _pin(self, manifest: Manifest) -> None:
        self.invalidate_read_cache()
        self.current_suffix = manifest.header["suffix"]
        self._manifest = manifest
        self._schema = manifest.schema

    def invalidate_read_cache(self) -> None:
        super().invalidate_read_cache()
        self._manifest = None

    def _selected(self, snapshot: str | None = None) -> Manifest:
        if self._manifest is not None and snapshot in (
            None,
            self.current_suffix,
        ):
            return self._manifest
        manifest = self._store.open(
            snapshot if snapshot is not None else self.current_suffix
        )
        if snapshot is None:
            self._pin(manifest)
        return manifest

    def refresh(self) -> bool:
        suffix = self._store.latest()
        if suffix == self.current_suffix:
            return False
        self._pin(self._store.open(suffix))
        return True

    def _load_schema(self) -> pa.Schema | None:
        if self.current_suffix is None and not self._store.root.exists():
            return None
        return self._selected().schema

    def _build_dataset(self) -> ds.Dataset:
        return self._store.dataset(self._selected())

    def _build_dataset_for_snapshot(self, suffix: str) -> ds.Dataset:
        return self._store.dataset(self._selected(suffix))

    def _load_snapshot_info(self, snapshot: str | None = None) -> dict:
        return _config(self._selected(snapshot).header)

    def read_provenance(self, snapshot: str | None = None) -> dict:
        return self._store.read_provenance(self._selected(snapshot))

    def _before_write(self) -> None:
        suffix = self._store.current_for_write()
        if self.current_suffix is not None and self.current_suffix != suffix:
            raise SnapshotPublishError(
                "Stale snapshot. Refresh before writing."
            )
        if suffix is not None:
            self._selected()


class DatedParquetDataset(_LocalDataset, BaseDated):
    """Use the existing chunk planner and merge rules with v2 publication."""

    date_col: str = "Date"

    @classmethod
    def open(cls, cache_dir, name, *, snapshot=None, ignore_latest=False):
        manifest = _store(cache_dir, name, "dated").open(
            snapshot, ignore_latest=ignore_latest
        )
        dataset = cls._from_config(cache_dir, name, _config(manifest.header))
        dataset._pin(manifest)
        return dataset

    @classmethod
    def _from_config(cls, cache_dir, name, settings):
        return dpd_from_metadata_config(
            cache_dir, name, settings, dataset_cls=cls
        )

    def _pin(self, manifest: Manifest) -> None:
        h = manifest.header
        for key in (
            "date_col",
            "date_partition",
            "partition_columns",
            "instrument_column",
            "num_instrument_buckets",
        ):
            if getattr(self, key) != h.get(key):
                raise ValidationError(f"{key} mismatch for {self.name}")
        metadata = _metadata_from_manifest(manifest)
        super()._pin(manifest)
        self._metadata = metadata

    def _load_metadata_for_snapshot(self, suffix: str) -> SnapshotMetadata:
        if self._metadata is not None and suffix == self._metadata.suffix:
            return self._metadata
        return _metadata_from_manifest(self._selected(suffix))

    def _load_metadata(self) -> SnapshotMetadata:
        self._selected()
        assert self._metadata is not None
        return self._metadata

    def _default_yaml_config(self):
        if self._metadata is not None:
            return dict(self._metadata.yaml_config)
        return super()._default_yaml_config()

    def _check_write_layout(self) -> None:
        self._store.check_layout()

    def create_source_from_metadata(self):
        self._store.check_layout()
        return super().create_source_from_metadata()

    def create_cleaner_from_metadata(self):
        self._store.check_layout()
        return super().create_cleaner_from_metadata()

    def update(self, source, *args, **kwargs):
        self._before_write()
        if self._metadata:
            root = self._store.root
            # Never silently drop a reused file during consolidation.
            for file in self._metadata.files:
                if not local_path(root, file.path).is_file():
                    raise SnapshotNotFoundError(
                        f"Missing data file {file.path}"
                    )
        return super().update(source, *args, **kwargs)

    def _partition_filename(self, file_base: str, suffix: str) -> str:
        # The directory already identifies the partition.
        return f"{suffix}.parquet"

    def _validate_update_plan(self, plan: UpdatePlan) -> None:
        check_snapshot_order(self.current_suffix, plan.suffix)
        root = self._store.root
        seen = set()
        for group in plan.groups.values():
            assert group.final_path is not None
            for path in [group.final_path, *group.temp_files]:
                local_path(root, path.relative_to(root).as_posix())
                if path in seen or os.path.lexists(path):
                    raise SnapshotPublishError(f"Refusing to replace {path}")
                seen.add(path)

    def _prepare_update_table(
        self, table: pa.Table, spec: PartitionSpec
    ) -> pa.Table:
        if self.date_col not in table.column_names:
            raise ValidationError(f"Missing date column {self.date_col}")
        table = normalize_date(table, self.date_col)
        if self.date_partition == "day":
            day = dt.date.fromisoformat(spec.partition_values[self.date_col])
            values = table[self.date_col]
            if values.null_count or pc.any(pc.not_equal(values, day)).as_py():
                raise ValidationError(
                    f"{self.date_col} does not match day {day}"
                )
        if self._metadata:
            validate_schema(table.schema, self._metadata.schema, self.name)
        return table

    def _publish_update(self, *, provenance_payload, **kwargs):
        return self._publish_snapshot(provenance=provenance_payload, **kwargs)

    def _build_manifest(
        self,
        files,
        schema,
        cache_start_date=None,
        cache_end_date=None,
        partition_values=None,
        yaml_config=None,
        lineage=None,
        suffix=None,
    ):
        config = dict(yaml_config or {})
        config.update(dpd_config_for_metadata(self, config))
        if config.get("lock_dir") is not None:
            config["lock_dir"] = str(config["lock_dir"])
        fields = []
        for col in self.partition_columns:
            values = [f.partition_values[col] for f in files]
            dtype = pa.array(values).type
            if pa.types.is_null(dtype):
                dtype = pa.string()
            fields.append(pa.field(col, dtype))
        return Manifest.build(
            name=self.name,
            kind="dated",
            suffix=suffix or generate_snapshot_suffix(),
            schema=schema,
            partitions=pa.schema(fields),
            files=[
                {**asdict(file), "path": Path(file.path).as_posix()}
                for file in files
            ],
            date_col=self.date_col,
            date_partition=self.date_partition,
            instrument_column=self.instrument_column,
            num_instrument_buckets=self.num_instrument_buckets,
            cache_start_date=cache_start_date,
            cache_end_date=cache_end_date,
            yaml_config=config,
            lineage=asdict(lineage) if lineage else None,
        )

    def _publish_snapshot(self, *, provenance=None, **kwargs):
        manifest = self._build_manifest(**kwargs)
        self._pin(self._store.publish(manifest, provenance=provenance))
        return self.current_suffix

    def read_data(
        self,
        start_date=None,
        end_date=None,
        filters=None,
        columns=None,
        snapshot=None,
        instruments=None,
    ):
        filters = self._build_instrument_filters(instruments, filters)
        table = self.to_table(
            start_date, end_date, filters, columns, snapshot
        )
        return to_pandas(table, self.date_col)


class NonDatedParquetDataset(_LocalDataset, BaseNonDated):
    """Import immutable files or Hive-partitioned directories."""

    @classmethod
    def open(cls, cache_dir, name, *, snapshot=None, ignore_latest=False):
        dataset = cls(cache_dir=cache_dir, name=name)
        dataset._pin(
            dataset._store.open(snapshot, ignore_latest=ignore_latest)
        )
        return dataset

    def _pin(self, manifest: Manifest) -> None:
        super()._pin(manifest)
        self._is_directory_snapshot = manifest.header.get(
            "directory_snapshot"
        )

    def import_snapshot(
        self,
        source_path,
        info=None,
        provenance=None,
        *,
        dry_run: bool = False,
        skip_validation: bool = False,
    ) -> str:
        """Validate a local import and return its proposed or published ID."""
        self._before_write()
        return self._import_with_id(
            _local_root(source_path),
            generate_snapshot_suffix(),
            self._resolve_import_info(info),
            self._normalize_import_provenance(provenance),
            dry_run=dry_run,
            skip_validation=skip_validation,
        )

    def _import_with_id(
        self,
        source: Path,
        suffix: str,
        attributes: dict,
        payload: dict | None,
        *,
        dry_run: bool = False,
        skip_validation: bool = False,
    ):
        """Used by normal imports and the trusted converter."""
        store = self._store
        store.check_layout()
        manifest_path = store._manifest_path(suffix)
        if not source.exists():
            raise FileNotFoundError(source)
        if "_meta_data" in source.resolve().parts:
            raise ValidationError("Cannot import snapshot metadata as data")
        snapshot_json.dumps(attributes)
        snapshot_json.dumps(payload)
        if not source.is_file() and not source.is_dir():
            raise SnapshotPublishError(f"Invalid import source {source}")
        check_snapshot_order(self.current_suffix, suffix)
        target = local_path(store.root, f"_data/{suffix}")
        if os.path.lexists(target):
            raise SnapshotPublishError(
                f"Destination already exists: {target}"
            )
        directory = source.is_dir()
        dataset = ds.dataset(
            source,
            format="parquet",
            partitioning="hive" if directory else None,
        )
        partition_keys = set()
        files = []
        if not dry_run:
            target.parent.mkdir(parents=True, exist_ok=True)
        with (
            nullcontext()
            if dry_run
            else TemporaryDirectory(dir=target.parent)
        ) as staging:
            staged = Path(staging) / suffix if staging is not None else None
            for fragment in dataset.get_fragments():
                path = Path(fragment.path)
                if directory and not path.resolve().is_relative_to(
                    source.resolve()
                ):
                    raise ValidationError(
                        f"File outside import directory: {path}"
                    )
                relative = (
                    path.relative_to(source)
                    if directory
                    else Path("data.parquet")
                )
                if "_meta_data" in path.resolve().parts:
                    raise ValidationError(
                        "Cannot import snapshot metadata as data"
                    )
                if not skip_validation:
                    # Dataset discovery can infer the schema from only one file.
                    _ = fragment.physical_schema
                if staged is None:
                    ref = file_reference(path.parent, path.name)
                else:
                    dest = local_path(staged, relative.as_posix())
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(path, dest)
                    ref = file_reference(staged, relative.as_posix())
                ref["path"] = f"_data/{suffix}/{relative.as_posix()}"
                values = ds.get_partition_keys(fragment.partition_expression)
                partition_keys.update(values)
                ref["partition_values"] = values or None
                files.append(ref)
            if not files:
                raise ValidationError("No Parquet files to import")
            partitions = pa.schema(
                [
                    field
                    for field in dataset.schema
                    if field.name in partition_keys
                ]
            )
            manifest = Manifest.build(
                name=self.name,
                kind="non-dated",
                suffix=suffix,
                schema=dataset.schema,
                partitions=partitions,
                files=files,
                directory_snapshot=directory,
                **attributes,
            )
            if staged is None:
                return suffix
            staged.rename(target)
        try:
            published = store.publish(manifest, provenance=payload)
        except Exception:
            # A failed pointer replacement leaves a recoverable manifest.
            if not manifest_path.exists():
                shutil.rmtree(target)
            raise
        self._pin(published)
        return suffix

    def summary(self):
        result = ParquetDataset.summary(self)
        result.update(
            npd_dir=str(self.npd_dir),
            is_directory_snapshot=self._is_directory_snapshot,
            snapshot_count=sum(1 for _ in self._store._ids()),
        )
        return result


class CacheRegistry(BaseRegistry):
    """Local v2 lookup by name or cache alias, without pickle discovery."""

    _instance = None

    def add_cache(self, name, path):
        path = _local_root(path)
        if self._caches.get(name) != path:
            for cache in (self._dpd_cache, self._npd_cache):
                for key in list(cache):
                    if key[0] == name:
                        del cache[key]
        super().add_cache(name, path)

    def get_dataset(self, name, cache_name=None, dataset_type=None):
        if ":" in name:
            if cache_name is not None:
                raise ValidationError(
                    "Cannot combine alias:name and cache_name"
                )
            cache_name, name = name.split(":", 1)
            if (
                cache_name not in self._caches
                or not cache_name
                or ":" in name
            ):
                raise ValidationError(
                    "Unknown cache alias or malformed reference"
                )
        return super().get_dataset(name, cache_name, dataset_type)

    @staticmethod
    def _require_root(cache_name, root):
        message = f"Cache {cache_name!r} is unavailable at {root}"
        try:
            if not root.is_dir():
                raise ValidationError(message)
        except OSError as exc:
            raise ValidationError(message) from exc

    def _get_local(self, name, cache_name, kind, cache, cls):
        root = self._caches[cache_name]
        key = (cache_name, name)
        if key in cache:
            self._require_root(cache_name, root)
            return cache[key]
        store = _store(root, name, kind)
        try:
            store.root.stat()
        except FileNotFoundError:
            # Only a miss inside an available cache permits fallback.
            self._require_root(cache_name, root)
            return None
        except OSError as exc:
            raise ValidationError(
                f"Cannot access cache {cache_name!r} at {store.root}"
            ) from exc
        cache[key] = cls.open(root, name)
        return cache[key]

    def _get_dpd(self, name, cache_name):
        return self._get_local(
            name, cache_name, "dated", self._dpd_cache, DatedParquetDataset
        )

    def _get_npd(self, name, cache_name):
        return self._get_local(
            name,
            cache_name,
            "non-dated",
            self._npd_cache,
            NonDatedParquetDataset,
        )

    @staticmethod
    def discover_dpds(cache_path):
        root = Path(cache_path)
        if not root.is_dir():
            return {}
        return {
            p.name: p
            for p in root.iterdir()
            if p.name != "non-dated"
            and p.is_dir()
            and ((p / "latest").exists() or (p / "_meta_data").is_dir())
        }

    def discover_npds(self, cache_path):
        root = Path(cache_path) / "non-dated"
        if not root.is_dir():
            return {}
        return {p.name: p for p in root.iterdir() if p.is_dir()}
