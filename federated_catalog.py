"""Offline DuckDB search and explicit registration of trusted site catalogs."""

from __future__ import annotations

import errno
import os
import shutil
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


def _lock_windows(lock):
    import msvcrt

    # LK_LOCK gives up after ten tries. Wait for contention only.
    lock.seek(0)
    while True:
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            return
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            time.sleep(0.1)


@contextmanager
def _writer_lock(path):
    """Lock a stable sibling, since each publication replaces the database inode."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # Keep this file across releases of the lock. Unlinking it could leave
    # waiters on one inode while a second writer locks a newly created one.
    with path.with_name(f".{path.name}.lock").open("a+b") as lock:
        if os.name == "nt":
            _lock_windows(lock)
        else:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX)
        # Closing the file also releases the OS lock after errors or exit.
        yield


def _replace_catalog(staged, path):
    # On Windows another process may still have the old file open.
    for attempt in range(6):
        try:
            os.replace(staged, path)
            return
        except PermissionError:
            if attempt == 5:
                raise
            time.sleep(0.025 * (2**attempt))


def _require_standalone(path):
    if Path(f"{path}.wal").exists():
        raise ValidationError(
            f"Catalog {path} has a write-ahead log. Close other writers "
            "and checkpoint the database before refreshing."
        )


class FederatedCatalog:
    """Combine complete site exports in a user-owned DuckDB database."""

    def __init__(self, path=None):
        self.path = catalog_path(path)
        if self.path is None:
            raise ConfigurationError(
                "Specify a catalog path or set IBU_PARQUET_CATALOG"
            )
        self._clients = {}

    @staticmethod
    def _check_tables(con):
        tables = {r[0] for r in con.execute("SHOW TABLES").fetchall()}
        if not {"site_imports", "cache_aliases", *_TABLE_NAMES} <= tables:
            raise ValidationError("Expected a local federation database")

    @contextmanager
    def _connection(self):
        """A search on an uninitialized catalog leaves the filesystem untouched."""
        with _LOCK:
            empty = not self.path.exists()
            with _connect(self.path, False, empty) as con:
                if empty:
                    self._initialize(con)
                else:
                    self._check_tables(con)
                yield con

    def _write(self, update):
        """Serialize writers across processes. Readers only see closed copies.

        The update can return an action to apply to in-memory state once
        the new database is visible.
        """
        path = self.path.resolve()
        with _writer_lock(path), TemporaryDirectory(dir=path.parent) as tmp:
            staged = Path(tmp) / "combined.duckdb"
            _require_standalone(path)
            existing = path.exists()
            if existing:
                shutil.copy(path, staged)
            with _connect(staged, True, False) as con:
                if existing:
                    self._check_tables(con)
                else:
                    self._initialize(con)
                published = update(con)
                con.execute("CHECKPOINT")
            _require_standalone(staged)
            with _connect(staged, False, False) as check:
                self._check_tables(check)

            # The existing process-local reader lock is needed only for
            # the swap and the associated registry/client changes.
            with _LOCK:
                _replace_catalog(staged, path)
                if published is not None:
                    return published()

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
        rows = None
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

            def update(con):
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
                return remember_client

            def remember_client():
                if relocate is not None:
                    self._clients.pop((original[0], site), None)
                self._clients[source, site] = dict(
                    get_client=get_client,
                    filesystem=filesystem,
                    anonymous=anonymous,
                )

            self._write(update)
            return site
        except Exception as exc:
            # Persist only the exception type, never credentials. Do not
            # attempt another publication after a local storage failure.
            if rows is not None and not isinstance(exc, ValidationError):
                raise
            error = type(exc).__name__

            def record_failure(con):
                if before is None:
                    con.execute(
                        """INSERT INTO site_imports(source, last_error)
                        VALUES (?, ?) ON CONFLICT DO NOTHING""",
                        [source, error],
                    )
                else:
                    con.execute(
                        """UPDATE site_imports SET last_error=? WHERE source=?
                        AND epoch_us(refreshed_at) IS NOT DISTINCT FROM ?""",
                        [error, source, before[1]],
                    )

            self._write(record_failure)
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
                bind = self._register(
                    con, registry, *matches[0], alias, None, {}, save=False
                )
                return bind()

    def register(
        self, registry, site_id, cache_id, *, alias=None, root=None, **auth
    ):
        """Bind one advertised cache to an explicit-only alias in this registry."""

        def update(con):
            return self._register(
                con, registry, site_id, cache_id, alias, root, auth, save=True
            )

        return self._write(update)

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
        identity = (self.path, site_id, cache_id)
        settings = registry._prepare_site(alias, location, identity, auth)

        def bind():
            registry._register_site(alias, identity, listings, settings)
            if save and saved and alias != saved:
                registry._forget_site(saved, identity)
            return alias

        if not save:
            return bind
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
        return bind
