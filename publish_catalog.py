"""Build one local DuckDB site catalog from explicit cache listings."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import yaml

from ionbus_parquet_cache.exceptions import ParquetCacheError, ValidationError
from ionbus_parquet_cache.local_snapshots import _local_root, _store
from ionbus_parquet_cache.parquet_dataset_base import _config
from ionbus_parquet_cache.site_catalog import publish_catalog, read_catalog
from ionbus_parquet_cache.snapshot_json import load_yaml_metadata

_SITE = {"site_id", "name", "catalog_uri", "caches"}
_CACHE = {"name", "root_uri", "local_root", "listing"}
_KINDS = ("dated", "non-dated")
_FIELDS = {
    "description",
    "tags",
    "expected_frequency",
    "expected_coverage",
    "include_schema",
}


def _mapping(value, label: str, fields=None) -> dict:
    if not isinstance(value, dict) or any(
        not isinstance(key, str) or not key.strip() for key in value
    ):
        raise ValidationError(f"Expected a mapping with text keys in {label}")
    if fields is not None:
        unknown = set(value) - set(fields)
        if unknown:
            raise ValidationError(
                f"Unknown fields in {label}: {sorted(unknown)}"
            )
    return value


def _load(path: Path, fields) -> dict:
    with path.open(encoding="utf-8") as stream:
        data = load_yaml_metadata(stream, reject_duplicates=True)
    return _mapping(data, str(path), fields)


def _required(data: dict, key: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"Missing or invalid catalog field {key}")
    return value


def _dataset(root, cache, kind, name, entry):
    settings = _mapping(entry, name, _FIELDS)
    include_schema = settings.get("include_schema", True)
    if type(include_schema) is not bool:
        raise ValidationError(f"Expected boolean include_schema for {name}")
    tags = settings.get("tags", [])
    if not isinstance(tags, list) or not all(
        isinstance(t, str) for t in tags
    ):
        raise ValidationError(f"Expected text tags for {name}")
    store = _store(root, name, kind)
    manifest = store.open()
    row = {
        "site_id": cache["site_id"],
        "cache_id": cache["cache_id"],
        "kind": kind,
        "name": name,
        "relative_path": store.root.relative_to(root).as_posix(),
        "tags": tags,
    }
    if include_schema:
        row["schema_summary"] = [
            {"name": f.name, "type": str(f.type)} for f in manifest.schema
        ]
    for field in ("description", "expected_frequency", "expected_coverage"):
        if field in settings:
            row[field] = settings[field]
        elif field == "description" and kind == "dated":
            row[field] = _config(manifest.header).get("description")
        else:
            continue
        if row[field] is not None and not isinstance(row[field], str):
            raise ValidationError(f"Expected text {field} for {name}")
    return row


def catalog_definition(path: Path) -> dict:
    """Read only named manifests. Keep local paths and source settings out."""
    config = _load(path, _SITE)
    site = {
        key: _required(config, key)
        for key in ("site_id", "name", "catalog_uri")
    }
    caches = []
    datasets = []
    for cache_id, entry in _mapping(config.get("caches"), "caches").items():
        entry = _mapping(entry, cache_id, _CACHE)
        cache = {
            "site_id": site["site_id"],
            "cache_id": cache_id,
            "name": _required(entry, "name"),
            "root_uri": _required(entry, "root_uri"),
        }
        caches.append(cache)
        root = path.parent / _local_root(_required(entry, "local_root"))
        listing = path.parent / _local_root(_required(entry, "listing"))
        if not root.is_dir():
            raise ValidationError(f"Missing local root for {cache_id}")
        groups = _load(listing, _KINDS)
        for kind in _KINDS:
            entries = _mapping(groups.get(kind, {}), kind)
            for name, settings in entries.items():
                datasets.append(_dataset(root, cache, kind, name, settings))
    return {"site": site, "caches": caches, "datasets": datasets}


def publish_from_yaml(
    config: Path, output: Path, *, dry_run: bool = False
) -> str | None:
    """Check the full export before replacing an existing site catalog."""
    definition = catalog_definition(config)
    if output.exists():
        current = read_catalog(output)
        if current["sites"][0]["site_id"] != definition["site"]["site_id"]:
            raise ValidationError(
                "Destination catalog belongs to another site"
            )
    if dry_run:
        with TemporaryDirectory() as temp:
            preview = Path(temp) / "preview.duckdb"
            publish_catalog(preview, **definition)
            rows = read_catalog(preview)
        del rows["export_info"]
        print(json.dumps(rows, indent=2, ensure_ascii=False))
        return None
    return publish_catalog(output, **definition)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        prog="ionbus-cache publish", description=__doc__
    )
    parser.add_argument("site", help="Site YAML file")
    parser.add_argument("output", help="Local DuckDB catalog")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and show public rows without replacing the catalog",
    )
    args = parser.parse_args(argv)
    try:
        export_id = publish_from_yaml(
            _local_root(args.site),
            _local_root(args.output),
            dry_run=args.dry_run,
        )
    except (
        ParquetCacheError,
        OSError,
        ValueError,
        duckdb.Error,
        yaml.YAMLError,
    ) as exc:
        parser.error(str(exc))
    if export_id:
        print(f"Published {args.output} ({export_id})")


if __name__ == "__main__":
    main()
