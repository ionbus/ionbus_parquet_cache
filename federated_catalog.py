"""Offline DuckDB search and explicit registration of trusted site catalogs."""

from __future__ import annotations

import os
import time
from contextlib import contextmanager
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
from ionbus_parquet_cache.object_snapshots import (
    OBJECT_PREFIXES,
    _access,
    cache_path,
    object_filesystem,
    object_reader,
)
from ionbus_parquet_cache.remote_sync import hosted
from ionbus_parquet_cache.site_catalog import _TABLES, read_catalog
from ionbus_parquet_cache.snapshot_manifest import relative_path

_LOCK = RLock()
_TABLE_NAMES = ("sites", "caches", "datasets")


def _location(value):
    value = str(value)
    if value.startswith(OBJECT_PREFIXES):
        cache_path(value)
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


def _default_root(source, advertised):
    """An external address has no implicitly approved cache root."""
    try:
        return _root(source, advertised, None)
    except ValidationError:
        return None


def _update_approvals(con, site, source, previous_source, caches):
    """Compare against the previous export before replacing its listings."""
    incoming = {row["cache_id"]: row["root_uri"] for row in caches}
    saved = con.execute(
        """SELECT a.cache_id, a.root, c.root_uri FROM cache_aliases a
           LEFT JOIN caches c USING(site_id,cache_id)
           WHERE a.site_id=? AND a.root IS NOT NULL""",
        [site],
    ).fetchall()
    for cache, approved, advertised in saved:
        replacement = None
        if advertised is not None and incoming.get(cache) == advertised:
            if previous_source == source:
                continue
            # An explicit move follows unchanged site-relative paths. Custom
            # locations need fresh approval at the new site.
            if approved == _default_root(previous_source, advertised):
                replacement = _default_root(source, advertised)
        con.execute(
            "UPDATE cache_aliases SET root=? WHERE site_id=? AND cache_id=?",
            [replacement, site, cache],
        )


def _site_version(con, site):
    return con.execute(
        """SELECT source, export_id, epoch_us(refreshed_at)
           FROM site_imports WHERE site_id=?""",
        [site],
    ).fetchone()


def _fetch(source, limit, get_client, filesystem, anonymous):
    if get_client is not None and not source.startswith("https://"):
        raise ValidationError("get_client requires HTTPS")
    if (filesystem is not None or anonymous) and not source.startswith(
        OBJECT_PREFIXES
    ):
        raise ValidationError(
            "Cloud filesystem options require an S3 or GCS catalog"
        )
    if not hosted(source):
        return read_catalog(Path(source), max_bytes=limit)
    with TemporaryDirectory() as tmp:
        path = Path(tmp) / "catalog.duckdb"
        with path.open("xb") as output:
            if source.startswith(OBJECT_PREFIXES):
                fs = object_filesystem(source, filesystem, anonymous)
                key = cache_path(source)
                with (
                    _access(object_reader(source).provider, key),
                    fs.open_input_file(key) as stream,
                ):
                    size = stream.size()
                    if size > limit:
                        raise ValidationError("Catalog exceeds size limit")
                    # A single read avoids assembling ranges from different exports.
                    data = stream.read(size)
                    if len(data) != size:
                        raise ValidationError("Incomplete cloud catalog")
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
    return Path(path).expanduser().absolute()


def _connect(path, write, empty):
    if empty:
        return duckdb.connect()
    # Retry connection acquisition only. Never replay a transaction.
    for attempt in range(6):
        try:
            return duckdb.connect(str(path), read_only=not write)
        except duckdb.IOException as exc:
            if attempt == 5 or "lock" not in str(exc).lower():
                raise
            time.sleep(0.025 * (2**attempt))


class FederatedCatalog:
    """Combine complete site exports in a user-owned DuckDB database."""

    def __init__(self, path=None):
        self.path = catalog_path(path)
        if self.path is None:
            raise ConfigurationError(
                "Specify a catalog path or set IBU_PARQUET_CATALOG"
            )
        self._clients = {}

    @contextmanager
    def _connection(self, *, write=False):
        """Keep reads shared across workers, including automatic alias binding."""
        with _LOCK:
            if write:
                self.path.parent.mkdir(parents=True, exist_ok=True)
            # An uninitialized catalog searches like an empty one. Only an
            # explicit write should create the persistent database.
            empty = not write and not self.path.exists()
            with _connect(self.path, write, empty) as con:
                tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
                if not tables and (write or empty):
                    self._initialize(con)
                elif (
                    not {"site_imports", "cache_aliases", *_TABLE_NAMES}
                    <= tables
                ):
                    raise ValidationError(
                        "Expected a local federation database"
                    )
                yield con

    @staticmethod
    def _initialize(con):
        con.execute("BEGIN")
        for name in _TABLE_NAMES:
            fields = ", ".join(
                f'"{col}" {dtype}' for col, dtype in _TABLES[name].items()
            )
            con.execute(f"CREATE TABLE {name} ({fields})")
        # Keep primary keys immutable. Check uniqueness of mutable site IDs
        # and aliases under the writer lock before assigning them. DuckDB
        # 1.0 and 1.1 cannot reliably update secondary unique indexes.
        con.execute(
            """CREATE TABLE site_imports (
            source VARCHAR PRIMARY KEY, site_id VARCHAR,
            export_id VARCHAR, refreshed_at TIMESTAMPTZ, last_error VARCHAR)"""
        )
        con.execute("""CREATE TABLE cache_aliases (
            site_id VARCHAR, cache_id VARCHAR, alias VARCHAR,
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
        relocate=None,
    ):
        """Import a site. Pass its existing ID as relocate to approve a move."""
        source = _location(source)
        if hosted(source) and not urlsplit(source).path.strip("/"):
            raise ValidationError(
                "Supply the complete catalog URL including the file name"
            )
        if source == str(self.path.resolve()):
            raise ValidationError(
                "The federation database cannot be a site export"
            )
        # Allow offline search while downloading. A slower refresh must not
        # overwrite a newer import that completed during its download.
        with self._connection() as con:
            before = con.execute(
                "SELECT export_id, epoch_us(refreshed_at) FROM site_imports WHERE source=?",
                [source],
            ).fetchone()
            if relocate is not None:
                original = _site_version(con, relocate)
                if not original or original[0] == source:
                    raise ValidationError(
                        "Relocation requires an existing site and a new source"
                    )
        try:
            rows = _fetch(
                source, max_bytes, get_client, filesystem, anonymous
            )
            site = rows["sites"][0]["site_id"]
            if relocate is not None and site != relocate:
                raise ValidationError(
                    "Relocation site ID does not match the new catalog"
                )
            export = rows["export_info"][0]["export_id"]
            with self._connection(write=True) as con:
                con.execute("BEGIN")
                previous = con.execute(
                    "SELECT site_id, export_id, epoch_us(refreshed_at) FROM site_imports WHERE source=?",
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
                current = _site_version(con, site)
                if relocate is not None:
                    if current != original:
                        raise ValidationError(
                            "Site changed during relocation. Retry the move."
                        )
                    con.execute(
                        "DELETE FROM site_imports WHERE source=?",
                        [original[0]],
                    )
                elif current and current[0] != source:
                    raise ValidationError(
                        "Site ID already registered at another location. Use --relocate SITE_ID to move it."
                    )
                if current:
                    _update_approvals(
                        con, site, source, current[0], rows["caches"]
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
                if previous:
                    con.execute(
                        """UPDATE site_imports SET site_id=?, export_id=?,
                        refreshed_at=current_timestamp, last_error=NULL WHERE source=?""",
                        [site, export, source],
                    )
                else:
                    con.execute(
                        """INSERT INTO site_imports(source,site_id,export_id,refreshed_at)
                        VALUES (?, ?, ?, current_timestamp)""",
                        [source, site, export],
                    )
                con.execute("COMMIT")
                if relocate is not None:
                    self._clients.pop((original[0], site), None)
                self._clients[source, site] = dict(
                    get_client=get_client,
                    filesystem=filesystem,
                    anonymous=anonymous,
                )
            return site
        except Exception as exc:
            # Never persist client error messages containing credentials.
            with self._connection(write=True) as con:
                if before is None:
                    con.execute(
                        """INSERT INTO site_imports(source, last_error)
                        VALUES (?, ?) ON CONFLICT DO NOTHING""",
                        [source, type(exc).__name__],
                    )
                else:
                    con.execute(
                        """UPDATE site_imports SET last_error=? WHERE source=?
                        AND epoch_us(refreshed_at) IS NOT DISTINCT FROM ?""",
                        [type(exc).__name__, source, before[1]],
                    )
            raise

    def status(self):
        with self._connection() as con:
            return con.execute(
                "SELECT * FROM site_imports ORDER BY source"
            ).fetchdf()

    def caches(self):
        """List every advertised cache, including caches with no datasets."""
        with self._connection() as con:
            return con.execute("""SELECT c.*,
                coalesce(a.alias,c.site_id || '_' || c.cache_id) AS alias
                FROM caches c
                LEFT JOIN cache_aliases a USING(site_id,cache_id)
                ORDER BY c.site_id,c.cache_id""").fetchdf()

    def search(self, text=""):
        """Search offline by literal name, description or tag across all sites."""
        with self._connection() as con:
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
        with self._connection() as con:
            matches = con.execute(
                """SELECT c.site_id,c.cache_id FROM caches c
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
                return self._register(
                    con, registry, *matches[0], alias, None, {}, save=False
                )

    def register(
        self, registry, site_id, cache_id, *, alias=None, root=None, **auth
    ):
        """Bind one advertised cache to an explicit-only alias in this registry."""
        with self._connection(write=True) as con:
            return self._register(
                con, registry, site_id, cache_id, alias, root, auth, save=True
            )

    def _register(
        self, con, registry, site_id, cache_id, alias, root, auth, *, save
    ):
        key = [site_id, cache_id]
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
        if saved and old_root is None and root is None:
            raise ValidationError(
                "Cache root changed. Supply an explicit root for approval."
            )
        if root is None and old_root is not None:
            location = old_root
        else:
            location = _root(source, advertised, root)
        if (
            root is None
            and not auth
            and location == _default_root(source, advertised)
        ):
            auth = self._clients.get((source, site_id), {})
        listings = con.execute(
            "SELECT name, kind FROM datasets WHERE site_id=? AND cache_id=?",
            key,
        ).fetchall()
        registry._register_site(
            alias, location, (self.path, site_id, cache_id), listings, auth
        )
        if not save:
            return alias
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
                registry._forget_site(saved, (self.path, site_id, cache_id))
        return alias
