"""Schema 1.0 of the version 2 Parquet snapshot manifest."""

from __future__ import annotations

import base64
import datetime as dt
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from ionbus_utils.file_utils import get_file_hash

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.bucketing import INSTRUMENT_BUCKET_COL
from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.partition import date_partition_column_name
from ionbus_parquet_cache.snapshot import SUFFIX_PATTERN


def relative_path(path: str) -> str:
    """Validate raw paths before any normalization or filesystem access."""
    if (
        not isinstance(path, str)
        or "\\" in path
        or "\x00" in path
        or "://" in path
        or any(
            part in ("", ".", "..") or PureWindowsPath(part).drive
            for part in path.split("/")
        )
    ):
        raise ValidationError(f"Invalid relative path: {path!r}")
    return path


def local_path(root: Path, path: str) -> Path:
    target = root / relative_path(path)
    if not target.resolve().is_relative_to(root.resolve()):
        raise ValidationError(f"Path escapes dataset: {path!r}")
    return target


def validate_dataset(name: str, kind: str) -> None:
    if "/" in relative_path(name) or kind not in ("dated", "non-dated"):
        raise ValidationError(f"Invalid dataset identity: {kind}/{name}")


def validate_identity(name: str, kind: str, suffix: str) -> None:
    validate_dataset(name, kind)
    if not isinstance(suffix, str) or not SUFFIX_PATTERN.fullmatch(suffix):
        raise ValidationError(f"Invalid snapshot ID: {suffix!r}")


def normalize_date(table: pa.Table, column: str) -> pa.Table:
    """Convert midnight-only timestamps without losing a time of day."""
    field = table.schema.field(column)
    values = table[column]
    if pa.types.is_date32(field.type):
        return table
    if not (
        pa.types.is_date64(field.type)
        or (pa.types.is_timestamp(field.type) and field.type.tz is None)
    ):
        raise ValidationError(
            f"{column}: expected a timezone-free calendar date"
        )
    dates = pc.cast(values, pa.date32(), safe=False)
    if not pc.cast(dates, field.type).equals(values):
        raise ValidationError(f"{column}: date contains a non-midnight time")
    return table.set_column(
        table.schema.get_field_index(column),
        field.with_type(pa.date32()),
        dates,
    )


def file_reference(root: Path, path: str) -> dict:
    file = local_path(root, path)
    return {
        "path": path,
        "size_bytes": file.stat().st_size,
        "checksum": get_file_hash(file),
    }


def _check_reference(ref: dict) -> str:
    path = relative_path(ref.get("path"))
    size = ref.get("size_bytes")
    checksum = ref.get("checksum")
    if type(size) is not int or size < 0:
        raise ValidationError(f"Invalid size for {path}")
    if not isinstance(checksum, str) or not re.fullmatch(
        "[0-9a-f]{128}", checksum
    ):
        raise ValidationError(f"Invalid checksum for {path}")
    return path


def _inventory_schema(partitions: pa.Schema) -> pa.Schema:
    return pa.schema(
        [
            ("path", pa.string()),
            (
                "partition_values",
                pa.struct(list(partitions)) if len(partitions) else pa.null(),
            ),
            ("size_bytes", pa.int64()),
            ("checksum", pa.string()),
        ]
    )


def _check_keys(values: Any, names: list[str]) -> None:
    if not names and values is None:
        return
    if not isinstance(values, dict) or not names or set(values) != set(names):
        raise ValidationError(
            f"Expected partition keys {names}, got {values!r}"
        )


@dataclass(frozen=True)
class Manifest:
    """An ordered inventory and the decoded dataset schema and footer."""

    header: dict[str, Any]
    schema: pa.Schema
    inventory: pa.Table

    @classmethod
    def build(
        cls,
        *,
        kind: str,
        name: str,
        suffix: str,
        schema: pa.Schema,
        partitions: pa.Schema,
        files: list[dict],
        cache_start_date: dt.date | None = None,
        cache_end_date: dt.date | None = None,
        **metadata: Any,
    ) -> Manifest:
        for row in files:
            # Arrow otherwise silently turns missing fields into nulls.
            _check_keys(row.get("partition_values"), partitions.names)
        inventory = pa.Table.from_pylist(
            files, schema=_inventory_schema(partitions)
        )
        header = dict(
            **metadata,
            format_version="1.0",
            kind=kind,
            name=name,
            suffix=suffix,
            schema_ipc_base64=base64.b64encode(schema.serialize()).decode(
                "ascii"
            ),
            partition_columns=partitions.names,
            cache_start_date=(
                cache_start_date.isoformat() if cache_start_date else None
            ),
            cache_end_date=(
                cache_end_date.isoformat() if cache_end_date else None
            ),
        )
        result = cls(header, schema, inventory)
        result.validate()
        return result

    def references(self) -> Iterator[dict]:
        """Yield every data and provenance reference in this snapshot."""
        yield from self.inventory.to_pylist()
        if self.header.get("provenance"):
            yield self.header["provenance"]

    def validate(self) -> None:
        h = self.header
        validate_identity(h.get("name"), h.get("kind"), h.get("suffix"))
        version = h.get("format_version")
        if not isinstance(version, str) or not re.fullmatch(
            r"1\.[0-9]+", version
        ):
            raise ValidationError(f"Unsupported manifest version {version!r}")
        for field in ("cache_start_date", "cache_end_date"):
            if field not in h:
                raise ValidationError(f"Missing {field}")
            if h[field] is not None:
                _day(h[field])
        if (
            h["cache_start_date"]
            and h["cache_end_date"]
            and h["cache_start_date"] > h["cache_end_date"]
        ):
            raise ValidationError("Inverted cache date range")
        if (
            self.inventory.column_names
            != _inventory_schema(pa.schema([])).names
        ):
            raise ValidationError("Invalid inventory columns")
        dtype = self.inventory.schema.field("partition_values").type
        fields = (
            pa.schema(list(dtype))
            if pa.types.is_struct(dtype)
            else pa.schema([])
        )
        if (
            fields.names != h.get("partition_columns")
            or len(set(fields.names)) != len(fields)
            or self.inventory.schema != _inventory_schema(fields)
        ):
            raise ValidationError(
                "Invalid inventory schema or partition order"
            )
        date_key = None
        if h["kind"] == "dated":
            col = h.get("date_col")
            if (
                col not in self.schema.names
                or self.schema.field(col).type != pa.date32()
            ):
                raise ValidationError("Expected date_col of type date32")
            try:
                date_key = date_partition_column_name(
                    h.get("date_partition"), col
                )
            except ValueError as exc:
                raise ValidationError(str(exc)) from exc
            if (
                date_key not in fields.names
                or fields.field(date_key).type != pa.string()
            ):
                raise ValidationError("Missing or invalid date partition key")
        buckets = h.get("num_instrument_buckets")
        if (
            buckets is not None or INSTRUMENT_BUCKET_COL in fields.names
        ) and (
            type(buckets) is not int
            or not 1 <= buckets <= 36**3
            or h.get("instrument_column") not in self.schema.names
            or INSTRUMENT_BUCKET_COL not in fields.names
        ):
            raise ValidationError("Incomplete instrument bucket settings")
        seen = set()
        for row in self.inventory.to_pylist():
            path = _check_reference(row)
            if path in seen or path.split("/")[0].casefold() in (
                "_meta_data",
                "_provenance",
                "_upstream.json",
                "latest",
            ):
                raise ValidationError(
                    f"Duplicate or reserved data path: {path}"
                )
            seen.add(path)
            values = row["partition_values"]
            _check_keys(values, fields.names)
            if h.get("date_partition") == "day" and date_key:
                _day(values[date_key])
            if buckets:
                bucket = values[INSTRUMENT_BUCKET_COL]
                if (
                    not isinstance(bucket, str)
                    or not re.fullmatch("[A-Z0-9]{3}", bucket)
                    or int(bucket, 36) >= buckets
                ):
                    raise ValidationError("Invalid instrument bucket")
        if h.get("provenance") is not None:
            ref = h["provenance"]
            expected = f"_provenance/{h['suffix']}.json"
            if (
                not isinstance(ref, dict)
                or _check_reference(ref) != expected
                or ref.get("format") != "json"
            ):
                raise ValidationError("Invalid provenance reference")

    def write(self, path: Path) -> None:
        self.validate()
        table = self.inventory.replace_schema_metadata(
            {b"snapshot": snapshot_json.dumps(self.header)}
        )
        pq.write_table(table, path, compression="zstd")

    @classmethod
    def read(
        cls, path: Path | pa.NativeFile, *, name: str, kind: str, suffix: str
    ) -> Manifest:
        validate_identity(name, kind, suffix)
        with pq.ParquetFile(path) as file:
            header = snapshot_json.loads(
                (file.metadata.metadata or {}).get(b"snapshot", b"")
            )
            # The header keeps the name at creation, even after a rename.
            # validate() checks that name independently of the local one.
            if (
                not isinstance(header, dict)
                or header.get("kind") != kind
                or header.get("suffix") != suffix
            ):
                raise ValidationError("Snapshot identity mismatch")
            try:
                raw = base64.b64decode(
                    header["schema_ipc_base64"], validate=True
                )
                schema = pa.ipc.read_schema(pa.BufferReader(raw))
            except (
                KeyError,
                ValueError,
                TypeError,
                OSError,
                pa.ArrowException,
            ) as exc:
                raise ValidationError("Invalid dataset schema") from exc
            result = cls(
                header, schema, file.read().replace_schema_metadata(None)
            )
        result.validate()
        return result


def _day(text: str) -> dt.date:
    try:
        value = dt.date.fromisoformat(text)
        if text == value.isoformat():
            return value
    except (TypeError, ValueError):
        pass
    raise ValidationError(f"Invalid calendar date {text!r}")
