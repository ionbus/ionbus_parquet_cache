"""Offline DuckDB search and explicit registration of trusted site catalogs."""

from __future__ import annotations

import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import RLock
from urllib.parse import unquote, urlsplit

import duckdb

from ionbus_parquet_cache.exceptions import (
    ConfigurationError,
    ValidationError,
)
from ionbus_parquet_cache.http_snapshots import (
    _HttpObjects,
    _validate_http_cache,
)
from ionbus_parquet_cache.remote_sync import hosted
from ionbus_parquet_cache.s3_snapshots import _cache_path, _s3_filesystem
from ionbus_parquet_cache.site_catalog import _TABLES, read_catalog
from ionbus_parquet_cache.snapshot_manifest import relative_path

_LOCK = RLock()
_TABLE_NAMES = ("sites", "caches", "datasets")


def _location(value):
    value = str(value)
    if value.startswith("s3://"):
        _cache_path(value)
    elif hosted(value):
        _validate_http_cache(value)
    elif "://" in value:
        raise ValidationError("Unsupported catalog location")
    else:
        value = str(Path(value).resolve())
    return value


def _root(source, advertised, override):
    # Only resolve relative directories beneath the configured site. An
    # absolute URL or external path requires a locally supplied root.
    if override is not None:
        return _location(override)
    if hosted(source):
        base = source.rsplit("/", 1)[0]
        if advertised.rstrip("/") == base:
            return base
        if advertised.startswith(base + "/"):
            advertised = advertised[len(base) + 1 :]
    if urlsplit(advertised).scheme or advertised.startswith(("/", "\\")):
        raise ValidationError(
            "Supply an explicit root for an absolute cache address"
        )
    path = advertised.rstrip("/")
    if path == ".":
        return base if hosted(source) else str(Path(source).parent)
    relative_path(path)
    if hosted(source):
        relative_path(unquote(path, errors="strict"))
        return base + "/" + path
    parent = Path(source).parent
    resolved = (parent / path).resolve()
    if not resolved.is_relative_to(parent):
        raise ValidationError("Cache escapes its site directory")
    return str(resolved)


def _fetch(source, limit, get_client, filesystem, anonymous):
    if get_client is not None and not source.startswith("https://"):
        raise ValidationError("get_client requires HTTPS")
    if (filesystem is not None or anonymous) and not source.startswith(
        "s3://"
    ):
        raise ValidationError("S3 options require an S3 catalog")
    if not hosted(source):
        return read_catalog(Path(source), max_bytes=limit)
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "catalog.duckdb"
        with path.open("xb") as output:
            if source.startswith("s3://"):
                fs = _s3_filesystem(filesystem, anonymous)
                with fs.open_input_file(_cache_path(source)) as stream:
                    size = stream.size()
                    if size > limit:
                        raise ValidationError("Catalog exceeds size limit")
                    # A single read avoids assembling ranges from different exports.
                    data = stream.read(size)
                    if len(data) != size:
                        raise ValidationError("Incomplete S3 catalog")
                    output.write(data)
            else:
                _HttpObjects(source, get_client).download_catalog(
                    output, limit
                )
        return read_catalog(path, max_bytes=limit)


def catalog_path(path=None):
    """Resolve the local combined database, leaving federation opt-in."""
    if path is None:
        path = os.environ.get("IBU_PARQUET_CATALOG", "").strip()
    if not path:
        return None
    if "://" in str(path):
        raise ConfigurationError(
            "IBU_PARQUET_CATALOG requires a local DuckDB path"
        )
    return Path(path).expanduser().resolve()


class FederatedCatalog:
    """Combine complete site exports in a user-owned DuckDB database."""

    def __init__(self, path=None):
        self.path = catalog_path(path)
        if self.path is None:
            raise ConfigurationError(
                "Specify a catalog path or set IBU_PARQUET_CATALOG"
            )
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._clients = {}
        with _LOCK, duckdb.connect(str(self.path)) as con:
            tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
            if tables:
                if (
                    not {"site_imports", "cache_aliases", *_TABLE_NAMES}
                    <= tables
                ):
                    raise ValidationError(
                        "Expected a local federation database"
                    )
                return
            con.execute("BEGIN")
            for name in _TABLE_NAMES:
                fields = ", ".join(
                    f'"{col}" {dtype}' for col, dtype in _TABLES[name].items()
                )
                con.execute(f"CREATE TABLE {name} ({fields})")
            con.execute(
                """CREATE TABLE site_imports (
                source VARCHAR PRIMARY KEY, site_id VARCHAR UNIQUE,
                export_id VARCHAR, refreshed_at TIMESTAMPTZ, last_error VARCHAR)"""
            )
            con.execute("""CREATE TABLE cache_aliases (
                site_id VARCHAR, cache_id VARCHAR, alias VARCHAR UNIQUE,
                root VARCHAR, PRIMARY KEY(site_id, cache_id))""")
            con.execute("COMMIT")

    def refresh(
        self,
        source,
        *,
        get_client=None,
        filesystem=None,
        anonymous=False,
        max_bytes=256 << 20,
    ):
        """Replace just this site's listings. Return its stable site ID."""
        source = _location(source)
        if hosted(source) and not urlsplit(source).path.strip("/"):
            raise ValidationError(
                "Supply the complete catalog URL including the file name"
            )
        if source == str(self.path):
            raise ValidationError(
                "The federation database cannot be a site export"
            )
        # Allow offline search while downloading. A slower refresh must not
        # overwrite a newer import that completed during its download.
        with _LOCK, duckdb.connect(str(self.path), read_only=True) as con:
            before = con.execute(
                "SELECT export_id, refreshed_at FROM site_imports WHERE source=?",
                [source],
            ).fetchone()
        try:
            rows = _fetch(
                source, max_bytes, get_client, filesystem, anonymous
            )
            site = rows["sites"][0]["site_id"]
            export = rows["export_info"][0]["export_id"]
            with _LOCK, duckdb.connect(str(self.path)) as con:
                con.execute("BEGIN")
                previous = con.execute(
                    "SELECT site_id, export_id, refreshed_at FROM site_imports WHERE source=?",
                    [source],
                ).fetchone()
                if previous and previous[0] not in (None, site):
                    raise ValidationError(
                        "Site ID changed at registered location"
                    )
                if (previous[1:] if previous else None) != before:
                    raise ValidationError(
                        "Concurrent refresh completed. Retry this import."
                    )
                if con.execute(
                    "SELECT 1 FROM site_imports WHERE site_id=? AND source<>?",
                    [site, source],
                ).fetchone():
                    raise ValidationError(
                        "Site ID already registered at another location"
                    )
                for name in _TABLE_NAMES:
                    con.execute(f"DELETE FROM {name} WHERE site_id=?", [site])
                    if rows[name]:
                        params = ", ".join("?" for _ in _TABLES[name])
                        con.executemany(
                            f"INSERT INTO {name} VALUES ({params})",
                            [
                                [row[col] for col in _TABLES[name]]
                                for row in rows[name]
                            ],
                        )
                if not previous:
                    con.execute(
                        "INSERT INTO site_imports(source) VALUES (?)",
                        [source],
                    )
                con.execute(
                    """UPDATE site_imports SET site_id=?, export_id=?,
                    refreshed_at=current_timestamp, last_error=NULL WHERE source=?""",
                    [site, export, source],
                )
                con.execute("COMMIT")
                self._clients[site] = dict(
                    get_client=get_client,
                    filesystem=filesystem,
                    anonymous=anonymous,
                )
            return site
        except Exception as exc:
            # Never persist client error messages containing credentials.
            with _LOCK, duckdb.connect(str(self.path)) as con:
                if before is None:
                    con.execute(
                        """INSERT INTO site_imports(source, last_error)
                        VALUES (?, ?) ON CONFLICT DO NOTHING""",
                        [source, type(exc).__name__],
                    )
                else:
                    con.execute(
                        """UPDATE site_imports SET last_error=? WHERE source=?
                        AND refreshed_at IS NOT DISTINCT FROM ?""",
                        [type(exc).__name__, source, before[1]],
                    )
            raise

    def status(self):
        with _LOCK, duckdb.connect(str(self.path), read_only=True) as con:
            return con.execute(
                "SELECT * FROM site_imports ORDER BY source"
            ).fetchdf()

    def caches(self):
        """List every advertised cache, including caches with no datasets."""
        with _LOCK, duckdb.connect(str(self.path), read_only=True) as con:
            return con.execute("""SELECT c.*,
                coalesce(a.alias,c.site_id || '_' || c.cache_id) AS alias
                FROM caches c
                LEFT JOIN cache_aliases a USING(site_id,cache_id)
                ORDER BY c.site_id,c.cache_id""").fetchdf()

    def search(self, text=""):
        """Search offline by literal name, description or tag across all sites."""
        with _LOCK, duckdb.connect(str(self.path), read_only=True) as con:
            return con.execute(
                """SELECT d.*,
                coalesce(a.alias,c.site_id || '_' || c.cache_id) AS alias, c.root_uri
                FROM datasets d JOIN caches c USING(site_id,cache_id)
                LEFT JOIN cache_aliases a USING(site_id,cache_id)
                WHERE contains(lower(d.name), lower(?))
                   OR contains(lower(d.description), lower(?))
                   OR contains(lower(CAST(d.tags AS VARCHAR)), lower(?))
                ORDER BY d.name,d.site_id,d.cache_id,d.kind""",
                [text] * 3,
            ).fetchdf()

    def _bind_alias(self, registry, alias):
        """Resolve the whole alias, without parsing underscores or contacting a site."""
        with _LOCK:
            with duckdb.connect(str(self.path), read_only=True) as con:
                matches = con.execute(
                    """
                    SELECT c.site_id,c.cache_id FROM caches c
                    LEFT JOIN cache_aliases a USING(site_id,cache_id)
                    WHERE coalesce(a.alias,c.site_id || '_' || c.cache_id)=?
                    LIMIT 2""",
                    [alias],
                ).fetchall()
            if len(matches) > 1:
                raise ValidationError(
                    f"Ambiguous catalog alias {alias!r}. Register a distinct alias."
                )
            if matches:
                return self.register(registry, *matches[0], alias=alias)

    def register(
        self, registry, site_id, cache_id, *, alias=None, root=None, **auth
    ):
        """Bind one advertised cache to an explicit-only alias in this registry."""
        key = [site_id, cache_id]
        with _LOCK, duckdb.connect(str(self.path)) as con:
            row = con.execute(
                """SELECT i.source,c.root_uri,a.alias,a.root
                FROM caches c JOIN site_imports i USING(site_id)
                LEFT JOIN cache_aliases a USING(site_id,cache_id)
                WHERE c.site_id=? AND c.cache_id=?""",
                key,
            ).fetchone()
            if not row:
                raise ValidationError("Unknown site or cache")
            source, advertised, saved, old_root = row
            alias = alias or saved or f"{site_id}_{cache_id}"
            if not alias.strip() or ":" in alias:
                raise ValidationError("Invalid cache alias")
            if (
                saved != alias
                and con.execute(
                    """SELECT 1 FROM cache_aliases WHERE alias=?
                    UNION ALL SELECT 1 FROM caches c
                    LEFT JOIN cache_aliases a USING(site_id,cache_id)
                    WHERE a.alias IS NULL AND c.site_id || '_' || c.cache_id=?
                    AND (c.site_id<>? OR c.cache_id<>?)""",
                    [alias, alias, *key],
                ).fetchone()
            ):
                raise ValidationError(
                    "Alias already registered. Choose another alias."
                )
            location = _root(source, advertised, root)
            if old_root and old_root != location and root is None:
                raise ValidationError(
                    "Cache root changed. Supply an approved root."
                )
            if root is None and not auth:
                auth = self._clients.get(site_id, {})
            listings = con.execute(
                "SELECT name, kind FROM datasets WHERE site_id=? AND cache_id=?",
                key,
            ).fetchall()
            registry._register_site(
                alias, location, (source, site_id, cache_id), listings, auth
            )
            if not saved:
                con.execute(
                    "INSERT INTO cache_aliases VALUES (?, ?, ?, ?)",
                    [*key, alias, location],
                )
            elif location != old_root or alias != saved:
                con.execute(
                    "UPDATE cache_aliases SET alias=?,root=? WHERE site_id=? AND cache_id=?",
                    [alias, location, *key],
                )
                if alias != saved:
                    registry._forget_site(saved, (source, site_id, cache_id))
            return alias
