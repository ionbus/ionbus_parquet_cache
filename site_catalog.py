"""Local publication and validation of a single site's DuckDB catalog."""

from __future__ import annotations

import datetime as dt
import os
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import urlsplit

import duckdb

from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.snapshot_manifest import validate_dataset

# Only these columns are selected, even if an export has additional tables.
_TABLES = {
    "export_info": {
        "format_version": "VARCHAR",
        "export_id": "VARCHAR",
        "published_at": "TIMESTAMP",
    },
    "sites": {
        "site_id": "VARCHAR",
        "name": "VARCHAR",
        "catalog_uri": "VARCHAR",
    },
    "caches": {
        "site_id": "VARCHAR",
        "cache_id": "VARCHAR",
        "name": "VARCHAR",
        "root_uri": "VARCHAR",
    },
    "datasets": {
        "site_id": "VARCHAR",
        "cache_id": "VARCHAR",
        "kind": "VARCHAR",
        "name": "VARCHAR",
        "relative_path": "VARCHAR",
        "description": "VARCHAR",
        "tags": "VARCHAR[]",
        "schema_summary": 'STRUCT("name" VARCHAR, "type" VARCHAR)[]',
        "expected_frequency": "VARCHAR",
        "expected_coverage": "VARCHAR",
    },
}


def _check_uri(value: str, field: str) -> None:
    # A catalog address must be reusable without the publisher's credentials.
    # Never echo a rejected address in diagnostics.
    try:
        parsed = urlsplit(value)
        invalid = (
            parsed.username is not None
            or "?" in value
            or "#" in value
            or any(ord(char) < 32 for char in value)
            or ("://" in value and "\\" in value)
            or (
                parsed.scheme in ("http", "https", "s3", "gs")
                and not parsed.hostname
            )
        )
    except ValueError:
        invalid = True
    if invalid:
        raise ValidationError(f"Invalid or credential-bearing {field}")


def _check_keys(rows: dict[str, list[dict]]) -> None:
    for table, records in rows.items():
        for row in records:
            for key in row:
                if key not in _TABLES[table]:
                    raise ValidationError(
                        f"Unknown catalog field {table}.{key}"
                    )
            if table == "datasets":
                for column in row.get("schema_summary") or []:
                    if not isinstance(column, dict) or set(column) != {
                        "name",
                        "type",
                    }:
                        raise ValidationError(
                            "Expected name and type in schema_summary"
                        )


def _check_rows(rows: dict[str, list[dict]]) -> None:
    if len(rows["export_info"]) != 1 or len(rows["sites"]) != 1:
        raise ValidationError("Expected one site and one export record")
    info = rows["export_info"][0]
    if (
        info["format_version"] != "1.0"
        or not info["export_id"]
        or not info["published_at"]
    ):
        raise ValidationError("Invalid or unsupported catalog export")
    site = rows["sites"][0]
    if not all(site.values()):
        raise ValidationError("Incomplete site identity")
    _check_uri(site["catalog_uri"], "sites.catalog_uri")
    caches = set()
    for cache in rows["caches"]:
        if (
            not all(cache.values())
            or cache["site_id"] != site["site_id"]
            or cache["cache_id"] in caches
        ):
            raise ValidationError("Invalid or duplicate catalog cache")
        _check_uri(cache["root_uri"], "caches.root_uri")
        caches.add(cache["cache_id"])
    seen = set()
    for row in rows["datasets"]:
        key = row["cache_id"], row["kind"], row["name"]
        if (
            row["site_id"] != site["site_id"]
            or row["cache_id"] not in caches
            or row["kind"] not in ("dated", "non-dated")
            or not row["name"]
            or key in seen
        ):
            raise ValidationError("Invalid or duplicate catalog dataset")
        validate_dataset(row["name"], row["kind"])
        prefix = "non-dated/" if row["kind"] == "non-dated" else ""
        if row["relative_path"] != prefix + row["name"]:
            raise ValidationError(
                "Catalog relative_path does not match dataset"
            )
        seen.add(key)


def read_catalog(
    path: Path,
    *,
    max_bytes: int = 256 << 20,
    max_rows: int = 1_000_000,
    max_value_bytes: int = 1 << 20,
) -> dict[str, list[dict[str, Any]]]:
    """Read bounded core tables from a local export, never query a site view."""
    if path.stat().st_size > max_bytes:
        raise ValidationError("Catalog exceeds size limit")
    result = {}
    with duckdb.connect(str(path), read_only=True) as con:
        con.execute("SET enable_external_access=false")
        tables = {
            name
            for (name,) in con.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema='main' AND table_type='BASE TABLE'"
            ).fetchall()
        }
        for name, columns in _TABLES.items():
            if name not in tables:
                raise ValidationError(f"Expected a base table named {name}")
            fields = ", ".join(f'"{col}"' for col in columns)
            actual = con.execute(
                f"DESCRIBE SELECT {fields} FROM main.{name}"
            ).fetchall()
            for (column, dtype, *_), expected in zip(
                actual, columns.values()
            ):
                if dtype.replace('"', "") != expected.replace('"', ""):
                    raise ValidationError(
                        f"Unexpected type for {name}.{column}"
                    )
            count = con.execute(
                f"SELECT count(*) FROM main.{name}"
            ).fetchone()[0]
            if count > max_rows:
                raise ValidationError("Catalog exceeds row limit")
            max_rows -= count
            # Check decompressed values before materializing Python objects.
            # For lists, bound the entire field including its nested values.
            sizes = ", ".join(
                f'octet_length(encode(CAST("{col}" AS VARCHAR)))'
                for col in columns
            )
            if con.execute(
                f"SELECT 1 FROM main.{name} WHERE greatest({sizes}) > ? LIMIT 1",
                [max_value_bytes],
            ).fetchone():
                raise ValidationError(
                    f"Catalog value exceeds size limit in {name}"
                )
            data = con.execute(f"SELECT {fields} FROM main.{name}").fetchall()
            result[name] = [dict(zip(columns, row)) for row in data]
    _check_rows(result)
    return result


def publish_catalog(
    path: Path, *, site: dict, caches: list[dict], datasets: list[dict]
) -> str:
    """Build a standalone export and replace the served file only after validation."""
    export_id = uuid.uuid4().hex
    rows = {
        "export_info": [
            {
                "format_version": "1.0",
                "export_id": export_id,
                "published_at": dt.datetime.now(dt.timezone.utc).replace(
                    tzinfo=None
                ),
            }
        ],
        "sites": [site],
        "caches": caches,
        "datasets": datasets,
    }
    _check_keys(rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as tmp:
        staged = Path(tmp).resolve() / "catalog.duckdb"
        version = tuple(int(n) for n in duckdb.__version__.split(".")[:2])
        with duckdb.connect() as con:
            quoted = str(staged).replace("'", "''")
            options = (
                " (STORAGE_VERSION 'v1.0.0')" if version >= (1, 2) else ""
            )
            con.execute(f"ATTACH '{quoted}' AS site{options}")
            con.execute("USE site")
            con.execute("BEGIN")
            for name, columns in _TABLES.items():
                fields = ", ".join(
                    f'"{col}" {dtype}' for col, dtype in columns.items()
                )
                con.execute(f"CREATE TABLE {name} ({fields})")
                if rows[name]:
                    params = ", ".join("?" for _ in columns)
                    con.executemany(
                        f"INSERT INTO {name} VALUES ({params})",
                        [
                            [row.get(col) for col in columns]
                            for row in rows[name]
                        ],
                    )
            con.execute("COMMIT")
            con.execute("CHECKPOINT site")
        if read_catalog(staged)["export_info"][0]["export_id"] != export_id:
            raise ValidationError("Catalog validation failed")
        os.replace(staged, path)
    return export_id
