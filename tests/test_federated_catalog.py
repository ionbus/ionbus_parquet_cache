"""Site discovery, offline search, alias binding and direct hosted access."""

import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import pytest
from pyarrow import fs

from ionbus_parquet_cache import (
    CacheRegistry,
    DatasetType,
    FederatedCatalog,
    NonDatedParquetDataset,
    ValidationError,
    federated_catalog,
)
from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.site_catalog import publish_catalog, read_catalog


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    monkeypatch.delenv("IBU_PARQUET_CACHE", raising=False)
    monkeypatch.delenv("IBU_PARQUET_CATALOG", raising=False)


def export(path, site_id="example", root="market", empty=False):
    rows = read_catalog(path)
    for table in ("sites", "caches", "datasets"):
        for row in rows[table]:
            row["site_id"] = site_id
    rows["caches"][0]["root_uri"] = root
    return publish_catalog(
        path,
        site=rows["sites"][0],
        caches=rows["caches"],
        datasets=[] if empty else rows["datasets"],
    )


def test_offline_search_and_alias(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    for site in (a, b):
        build_reference_cache(site)
    export(b / "catalog.duckdb", "second")
    db = tmp_path / "local.duckdb"
    catalog = FederatedCatalog(db)
    for site in (a, b):
        catalog.refresh(site / "catalog.duckdb")
    catalog = FederatedCatalog(db)
    assert list(catalog.search("PRIces").site_id) == ["example", "second"]
    assert len(catalog.search("reference")) == 6
    assert catalog.search("%").empty
    registry = CacheRegistry()
    registry.add_cache("existing", a / "market")
    with pytest.raises(ValidationError, match="Alias"):
        catalog.register(registry, "example", "market", alias="existing")
    registry = CacheRegistry()
    assert catalog.register(registry, "example", "market", alias="us") == "us"
    assert registry.get_dataset("Daily_prices") is None
    assert registry.get_dataset("us:missing") is None
    assert registry.read_data("us:calendar").Exchange.tolist() == ["Example"]
    with pytest.raises(ValidationError, match="Alias"):
        catalog.register(registry, "second", "market", alias="us")
    assert catalog.register(registry, "second", "market") == "second_market"
    assert list(catalog.search("Daily").alias) == ["us", "second_market"]
    assert (
        FederatedCatalog(db).register(CacheRegistry(), "example", "market")
        == "us"
    )


def test_failed_refresh_and_removal(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    path = site / "catalog.duckdb"
    catalog = FederatedCatalog(tmp_path / "local.duckdb")
    catalog.refresh(path)
    registry = CacheRegistry()
    catalog.register(registry, "example", "market")
    initial = catalog.status().iloc[0].export_id
    export(path, "changed")
    with pytest.raises(ValidationError, match="Site ID changed"):
        catalog.refresh(path)
    assert len(catalog.search()) == 3
    assert catalog.status().iloc[0].export_id == initial
    assert catalog.status().iloc[0].last_error == "ValidationError"
    export(path, empty=True)
    catalog.refresh(path)
    assert catalog.search().empty
    assert catalog.status().iloc[0].last_error is None
    catalog.register(registry, "example", "market")
    assert registry.get_dataset("example_market:Quotes") is None


def test_http_catalog(object_server, tmp_path):
    pytest.importorskip("aiohttp")
    pytest.importorskip("fsspec")
    url, root, requests, errors = object_server
    source = url.rsplit("/", 1)[0] + "/catalog.duckdb"
    db = tmp_path / "local.duckdb"
    catalog = FederatedCatalog(db)
    assert catalog.refresh(source) == "example"
    assert requests == [("/catalog.duckdb", None, "no-cache")]
    registry = CacheRegistry()
    catalog.register(registry, "example", "market", alias="web")
    assert registry.get_dataset("calendar") is None
    assert registry.get_dataset("web:unknown") is None
    assert len(requests) == 1
    requests.clear()
    assert registry.to_table("web:calendar").num_rows == 1
    registry.pull("web:calendar", tmp_path / "copy")
    assert (
        NonDatedParquetDataset.open(tmp_path / "copy", "calendar")
        .to_table()
        .num_rows
        == 1
    )
    assert all("/non-dated/calendar/" in path for path, *_ in requests)
    errors["/catalog.duckdb"] = 302
    with pytest.raises(ValidationError, match="302"):
        catalog.refresh(source)
    assert len(FederatedCatalog(db).search()) == 3
    del errors["/catalog.duckdb"]
    with pytest.raises(ValidationError):
        catalog.refresh(source, max_bytes=10)
    export(
        root.parent / "catalog.duckdb", root="https://elsewhere.example/cache"
    )
    catalog.refresh(source)
    with pytest.raises(ValidationError, match="explicit root"):
        catalog.register(registry, "example", "market")
    assert registry.get_cache_path("web") == url


def test_s3_catalog(tmp_path):
    build_reference_cache(tmp_path / "bucket")
    client = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    catalog = FederatedCatalog(tmp_path / "local.duckdb")
    catalog.refresh("s3://bucket/catalog.duckdb", filesystem=client)
    registry = CacheRegistry()
    catalog.register(registry, "example", "market")
    assert (
        registry.read_data(
            "example_market:Daily_prices", dataset_type=DatasetType.DATED
        ).shape[0]
        == 2
    )
    with pytest.raises(ValidationError, match="another location"):
        catalog.refresh(tmp_path / "bucket" / "catalog.duckdb")
    assert len(catalog.search()) == 3


def test_slow_refresh_cannot_overwrite_newer_export(tmp_path, monkeypatch):
    from ionbus_parquet_cache import federated_catalog

    site = tmp_path / "site"
    build_reference_cache(site)
    source = site / "catalog.duckdb"
    catalog = FederatedCatalog(tmp_path / "offline.duckdb")
    catalog.refresh(source)
    fetch = federated_catalog._fetch

    def delayed(*args):
        older = fetch(*args)
        monkeypatch.setattr(federated_catalog, "_fetch", fetch)
        assert len(catalog.search()) == 3
        export(source, empty=True)
        catalog.refresh(source)
        return older

    monkeypatch.setattr(federated_catalog, "_fetch", delayed)
    with pytest.raises(ValidationError, match="Concurrent refresh"):
        catalog.refresh(source)
    assert catalog.search().empty
    assert list(catalog.caches().cache_id) == ["market"]
    assert catalog.status().iloc[0].last_error is None


def test_root_change_requires_approval(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    source = site / "catalog.duckdb"
    catalog = FederatedCatalog(tmp_path / "local.duckdb")
    registry = CacheRegistry()
    catalog.refresh(source)
    catalog.register(registry, "example", "market")
    before = registry.get_dataset("example_market:Daily_prices")
    (site / "market").rename(site / "new")
    export(source, root="new")
    catalog.refresh(source)
    with pytest.raises(ValidationError, match="root changed"):
        catalog.register(registry, "example", "market")
    catalog.register(registry, "example", "market", root=site / "new")
    assert registry.get_dataset("example_market:Daily_prices") is not before


@pytest.mark.skipif(not hasattr(fs, "S3FileSystem"), reason="No S3 client")
def test_native_s3_catalog(object_server, tmp_path):
    url, root, requests, errors = object_server
    path = root / "catalog.duckdb"
    path.write_bytes((root.parent / path.name).read_bytes())
    export(path, root=".")
    client = fs.S3FileSystem(
        anonymous=True,
        endpoint_override=url.split("/")[2],
        scheme="http",
        region="us-east-1",
    )
    catalog = FederatedCatalog(tmp_path / "offline.duckdb")
    catalog.refresh("s3://market/catalog.duckdb", filesystem=client)
    assert [method for _, method, _ in requests if method != "HEAD"] == [
        f"bytes=0-{path.stat().st_size-1}"
    ]
    registry = CacheRegistry()
    catalog.register(registry, "example", "market")
    assert registry.to_table("example_market:Daily_prices").num_rows == 2


def test_same_identity_from_another_database_cannot_redirect_alias(tmp_path):
    registry = CacheRegistry()
    for name in ("first", "second"):
        site = tmp_path / name
        build_reference_cache(site)
        catalog = FederatedCatalog(tmp_path / f"{name}.duckdb")
        catalog.refresh(site / "catalog.duckdb")
        if name == "first":
            catalog.register(registry, "example", "market")
        else:
            with pytest.raises(ValidationError, match="Alias"):
                catalog.register(registry, "example", "market")
    assert (
        registry.get_cache_path("example_market")
        == tmp_path / "first" / "market"
    )


def test_env_registry_and_alias_override(tmp_path, monkeypatch):
    from ionbus_parquet_cache import ConfigurationError

    CacheRegistry.reset()
    monkeypatch.delenv("IBU_PARQUET_CATALOG", raising=False)
    with pytest.raises(ConfigurationError):
        CacheRegistry().search()
    site = tmp_path / "site"
    build_reference_cache(site)
    monkeypatch.setenv(
        "IBU_PARQUET_CATALOG", str(tmp_path / "combined.duckdb")
    )
    catalog = FederatedCatalog()
    catalog.refresh(site / "catalog.duckdb")
    try:
        registry = CacheRegistry.instance()
        assert registry.search("price").alias.tolist() == ["example_market"]
        assert registry.get_dataset("Daily_prices") is None
        assert registry.read_data(
            "calendar", cache_name="example_market"
        ).Exchange.tolist() == ["Example"]
        assert registry.get_dataset("calendar") is None
        registry.catalog.register(
            registry, "example", "market", alias="short"
        )
        assert registry.get_cache_path("example_market") is None
        assert CacheRegistry().to_table("short:Daily_prices").num_rows == 2
        registry.add_cache("independent", site / "market")
        other = tmp_path / "other.duckdb"
        assert CacheRegistry(catalog=other).search().empty
        assert (
            CacheRegistry.instance(catalog=other).get_cache_path("short")
            is None
        )
        assert CacheRegistry.instance().search().empty
        assert registry.get_cache_path("independent") == site / "market"
    finally:
        CacheRegistry.reset()


def test_automatic_hosted_alias(object_server, tmp_path, monkeypatch):
    pytest.importorskip("aiohttp")
    pytest.importorskip("fsspec")
    url, root, requests, errors = object_server
    db = tmp_path / "sites.duckdb"
    FederatedCatalog(db).refresh(url.rsplit("/", 1)[0] + "/catalog.duckdb")
    requests.clear()
    monkeypatch.setenv("IBU_PARQUET_CATALOG", str(db))
    reg = CacheRegistry()
    assert len(reg.search()) == 3
    assert reg.get_dataset("Daily_prices") is None
    assert reg.get_dataset("example_market:unknown") is None
    assert not requests
    reg.pull("example_market:calendar", tmp_path / "copy")
    assert all("/non-dated/calendar/" in path for path, *_ in requests)
    assert reg.to_table("example_market:Daily_prices").num_rows == 2


def test_cli(tmp_path, monkeypatch, capsys):

    site = tmp_path / "site"
    build_reference_cache(site)
    source = site / "catalog.duckdb"
    monkeypatch.setenv(
        "IBU_PARQUET_CATALOG", str(tmp_path / "catalog.duckdb")
    )

    def run(*args):
        monkeypatch.setattr("sys.argv", ["ionbus-cache", "catalog", *args])
        main()
        return capsys.readouterr().out

    assert "example" in run("refresh", str(source))
    assert "example_market" in run("list")
    assert "Daily_prices" in run("search", "price")
    assert "Daily_prices" not in run(
        "--catalog", str(tmp_path / "empty.duckdb"), "search", "price"
    )
    export(source, empty=True)
    assert "example" in run("refresh", "--all")
    assert FederatedCatalog().search().empty
    source.unlink()
    with pytest.raises(SystemExit, match="1"):
        run("refresh", "--all")
    assert "example_market" in run("list")


def test_automatic_alias_tracks_listing_changes(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    source = site / "catalog.duckdb"
    db = tmp_path / "db.duckdb"
    catalog = FederatedCatalog(db)
    catalog.refresh(source)
    registry = CacheRegistry(catalog=db)
    prices = registry.get_dataset("example_market:Daily_prices")
    assert prices is not None
    catalog.refresh(source)
    assert registry.get_dataset("example_market:Daily_prices") is prices
    stamp = db.stat().st_mtime_ns
    export(source, empty=True)
    catalog.refresh(source)
    os.utime(db, ns=(stamp, stamp))
    assert registry.get_dataset("example_market:Daily_prices") is None


def test_ambiguous_generated_alias(tmp_path):
    db = tmp_path / "combined.duckdb"
    catalog = FederatedCatalog(db)
    for site, cache in [("a_b", "c"), ("a", "b_c")]:
        source = tmp_path / f"{site}.duckdb"
        publish_catalog(
            source,
            site=dict(site_id=site, name=site, catalog_uri=source.name),
            caches=[
                dict(
                    site_id=site,
                    cache_id=cache,
                    name=cache,
                    root_uri="market",
                )
            ],
            datasets=[],
        )
        catalog.refresh(source)
    registry = CacheRegistry(catalog=db)
    with pytest.raises(ValidationError, match="Ambiguous"):
        registry.get_cache_path("a_b_c")
    catalog.register(registry, "a", "b_c", alias="short")
    assert registry.get_cache_path("a_b_c") == tmp_path / "market"


def test_local_lookup_never_opens_catalog(tmp_path, monkeypatch):
    site = tmp_path / "site"
    build_reference_cache(site)
    db = tmp_path / "missing" / "catalog.duckdb"
    monkeypatch.setenv("IBU_PARQUET_CATALOG", str(db))
    monkeypatch.setenv("IBU_PARQUET_CACHE", f"local|{site / 'market'}")

    def unexpected(*args, **kwargs):
        pytest.fail("Local lookup connected to DuckDB")

    with monkeypatch.context() as patch:
        patch.setattr(duckdb, "connect", unexpected)
        registry = CacheRegistry()
        assert registry.to_table("Daily_prices").num_rows == 2
        assert registry.to_table("local:calendar").num_rows == 1
    assert registry.search().empty
    assert not db.parent.exists()


def test_parallel_catalog_readers(tmp_path, monkeypatch):
    site = tmp_path / "site"
    build_reference_cache(site)
    db = tmp_path / "shared.duckdb"
    catalog = FederatedCatalog(db)
    catalog.refresh(site / "catalog.duckdb")
    monkeypatch.setenv("IBU_PARQUET_CATALOG", str(db))
    monkeypatch.setenv("IBU_PARQUET_CACHE", f"local|{site / 'market'}")
    # Import the checkout in every worker, even with a release installed.
    parent = str(Path(__file__).resolve().parents[2])
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([parent, os.environ.get("PYTHONPATH", "")]),
    )
    code = """
from ionbus_parquet_cache import CacheRegistry
reg = CacheRegistry()
assert reg.to_table("Daily_prices").num_rows == 2
assert reg.search("calendar").alias.tolist() == ["example_market"]
assert reg.to_table("example_market:calendar").num_rows == 1
"""

    def worker(_):
        return subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            timeout=60,
        )

    mode = db.stat().st_mode
    db.chmod(0o444)
    try:
        # Hold a shared lock throughout so the test also catches writers
        # when the OS does not enforce read-only permissions for this user.
        with duckdb.connect(str(db), read_only=True) as con:
            with ThreadPoolExecutor(max_workers=8) as pool:
                for result in pool.map(worker, range(8)):
                    assert result.returncode == 0, result.stderr
            assert con.execute("SELECT * FROM cache_aliases").fetchall() == []
    finally:
        db.chmod(mode)


def test_retry_after_failed_first_refresh_and_rename(tmp_path):
    site = tmp_path / "site"
    catalog = FederatedCatalog(tmp_path / "offline.duckdb")
    source = site / "catalog.duckdb"
    with pytest.raises(FileNotFoundError):
        catalog.refresh(source)
    build_reference_cache(site)
    assert catalog.refresh(source) == "example"
    assert catalog.status().iloc[0].last_error is None
    registry = CacheRegistry()
    catalog.register(registry, "example", "market", alias="first")
    catalog.register(registry, "example", "market", alias="second")
    assert catalog.caches().alias.tolist() == ["second"]


def test_catalog_retries_transient_lock(tmp_path, monkeypatch):
    site = tmp_path / "site"
    build_reference_cache(site)
    catalog = FederatedCatalog(tmp_path / "db.duckdb")
    catalog.refresh(site / "catalog.duckdb")
    connect = duckdb.connect
    attempts = []

    def busy(*args, **kwargs):
        attempts.append(kwargs["read_only"])
        if len(attempts) == 1:
            raise duckdb.IOException("Could not set lock on file")
        return connect(*args, **kwargs)

    monkeypatch.setattr(duckdb, "connect", busy)
    assert len(catalog.search()) == 3
    assert attempts == [True, True]


def test_site_relocation_preserves_alias_and_rebinds(tmp_path, monkeypatch):

    old = tmp_path / "old"
    new = tmp_path / "new"
    build_reference_cache(old)
    build_reference_cache(new)
    db = tmp_path / "offline.duckdb"
    catalog = FederatedCatalog(db)
    source = old / "catalog.duckdb"
    target = new / "catalog.duckdb"
    catalog.refresh(source)
    catalog.register(CacheRegistry(), "example", "market", alias="us")
    registry = CacheRegistry(catalog=db)
    before = registry.get_dataset("us:Daily_prices")
    with pytest.raises(ValidationError, match="another location"):
        catalog.refresh(target)
    export(target, site_id="wrong")
    with pytest.raises(ValidationError, match="does not match"):
        catalog.refresh(target, relocate="example")
    assert registry.get_dataset("us:Daily_prices") is before
    export(target)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ionbus-cache",
            "catalog",
            "--catalog",
            str(db),
            "refresh",
            str(target),
            "--relocate",
            "example",
        ],
    )
    main()
    assert catalog.status().source.tolist() == [str(target.resolve())]
    assert catalog.caches().alias.tolist() == ["us"]
    moved = registry.get_dataset("us:Daily_prices")
    assert moved is not before
    assert moved.cache_dir == (new / "market").resolve()
    assert CacheRegistry(catalog=db).to_table("us:Daily_prices").num_rows == 2
    with pytest.raises(ValidationError, match="another location"):
        catalog.refresh(source)


def test_saved_override_requires_unchanged_listing(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    path = site / "catalog.duckdb"
    external = "https://example.org/shared"
    export(path, root=external)
    db = tmp_path / "offline.duckdb"
    catalog = FederatedCatalog(db)
    catalog.refresh(path)
    catalog.register(
        CacheRegistry(), "example", "market", alias="us", root=site / "market"
    )
    export(path, root=external)
    catalog.refresh(path)
    registry = CacheRegistry(catalog=db)
    assert registry.to_table("us:Daily_prices").num_rows == 2
    export(path, root="different")
    catalog.refresh(path)
    with pytest.raises(ValidationError, match="root changed"):
        registry.get_cache_path("us")
    catalog.register(registry, "example", "market", root=site / "market")
    assert CacheRegistry(catalog=db).to_table("us:calendar").num_rows == 1


def test_local_pull_respects_catalog_kind(tmp_path):
    from ionbus_parquet_cache import SnapshotNotFoundError

    site = tmp_path / "site"
    build_reference_cache(site)
    path = site / "catalog.duckdb"
    root = site / "market"
    name = "Daily_prices"
    calendar = NonDatedParquetDataset(cache_dir=root, name=name)
    calendar.import_snapshot(
        next((root / "non-dated/calendar").rglob("data.parquet"))
    )
    rows = read_catalog(path)
    rows["datasets"].append(
        dict(
            site_id="example",
            cache_id="market",
            name=name,
            kind="non-dated",
            relative_path=f"non-dated/{name}",
        )
    )
    publish_catalog(
        path,
        site=rows["sites"][0],
        caches=rows["caches"],
        datasets=rows["datasets"],
    )
    catalog = FederatedCatalog(tmp_path / "offline.duckdb")
    catalog.refresh(path)
    registry = CacheRegistry(catalog=catalog)
    dst = tmp_path / "copy"
    ref = "example_market:Daily_prices"
    registry.pull(ref, dst, dry_run=True)
    assert not dst.exists()
    registry.pull(ref, dst)
    assert (dst / name / "latest").is_file()
    assert not (dst / "non-dated").exists()
    assert len(list((dst / name / "_meta_data").glob("*.parquet"))) == 1
    only_calendar = tmp_path / "non_dated_copy"
    registry.pull(ref, only_calendar, dataset_type=DatasetType.NON_DATED)
    assert not (only_calendar / name).exists()
    assert NonDatedParquetDataset.open(
        only_calendar, name
    ).read_data().Exchange.tolist() == ["Example"]
    with pytest.raises(SnapshotNotFoundError, match="not listed"):
        registry.pull("example_market:missing", dst)


def test_saved_override_does_not_inherit_site_client(tmp_path):
    build_reference_cache(tmp_path / "bucket")
    client = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    db = tmp_path / "offline.duckdb"
    catalog = FederatedCatalog(db)
    source = "s3://bucket/catalog.duckdb"
    catalog.refresh(source, filesystem=client)
    catalog.register(
        CacheRegistry(),
        "example",
        "market",
        alias="us",
        root="s3://other/market",
    )
    reopened = FederatedCatalog(db)
    reopened.refresh(source, filesystem=client)
    registry = CacheRegistry(catalog=reopened)
    assert registry.get_cache_path("us") == "s3://other/market"
    assert registry._remotes["us"][1]["filesystem"] is None


def test_search_and_registration_during_refresh(tmp_path, monkeypatch):
    site = tmp_path / "site"
    build_reference_cache(site)
    source = site / "catalog.duckdb"
    db = tmp_path / "db.duckdb"
    catalog = FederatedCatalog(db)
    catalog.refresh(source)
    export(source, empty=True)
    marker = tmp_path / "registering"
    parent = str(Path(__file__).resolve().parents[2])
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([parent, os.environ.get("PYTHONPATH", "")]),
    )
    code = """
import sys
from pathlib import Path
from ionbus_parquet_cache import FederatedCatalog, CacheRegistry
catalog = FederatedCatalog(sys.argv[1])
assert len(catalog.search()) == 3
Path(sys.argv[2]).touch()
catalog.register(CacheRegistry(), "example", "market", alias="us")
"""
    update = federated_catalog._update_approvals
    workers = []

    def during_transaction(*args):
        update(*args)
        worker = subprocess.Popen([sys.executable, "-c", code, db, marker])
        workers.append(worker)
        deadline = time.monotonic() + 20
        while not marker.exists():
            assert worker.poll() is None and time.monotonic() < deadline
            time.sleep(0.02)
        # The search finished, but the alias must wait for publication.
        with pytest.raises(subprocess.TimeoutExpired):
            worker.wait(timeout=0.3)

    monkeypatch.setattr(
        federated_catalog, "_update_approvals", during_transaction
    )
    try:
        catalog.refresh(source)
        assert workers[0].wait(timeout=20) == 0
    finally:
        for worker in workers:
            if worker.poll() is None:
                worker.kill()
                worker.wait()
    assert catalog.search().empty
    assert catalog.caches().alias.tolist() == ["us"]


def test_catalog_publication_failure_and_retry(tmp_path, monkeypatch):
    site = tmp_path / "site"
    build_reference_cache(site)
    source = site / "catalog.duckdb"
    db = tmp_path / "db.duckdb"
    catalog = FederatedCatalog(db)
    catalog.refresh(source)
    registry = CacheRegistry()
    catalog.register(registry, "example", "market", alias="first")
    export(source, empty=True)
    initial = db.read_bytes()
    files = set(tmp_path.iterdir())
    replace = os.replace
    attempts = []

    def busy(src, dst):
        attempts.append(dst)
        if len(attempts) <= 2:
            raise OSError("cannot publish")
        if len(attempts) == 3:
            raise PermissionError("busy")
        replace(src, dst)

    monkeypatch.setattr(os, "replace", busy)
    with pytest.raises(OSError, match="cannot publish"):
        catalog.refresh(source)
    with pytest.raises(OSError, match="cannot publish"):
        catalog.register(registry, "example", "market", alias="second")
    assert set(tmp_path.iterdir()) == files
    assert db.read_bytes() == initial
    assert len(catalog.search()) == 3
    assert registry.get_cache_path("first") == site / "market"
    assert "second" not in registry._sites
    catalog.refresh(source)
    assert attempts == [db] * 4
    assert catalog.search().empty


def test_windows_writer_waits_only_for_contention(tmp_path, monkeypatch):
    import errno
    from types import SimpleNamespace

    attempts = []

    def locking(fd, mode, size):
        attempts.append((fd, mode, size))
        if len(attempts) <= 12:
            raise PermissionError(errno.EACCES, "busy")
        if len(attempts) > 13:
            raise OSError(errno.EBADF, "bad descriptor")

    monkeypatch.setitem(
        sys.modules, "msvcrt", SimpleNamespace(locking=locking, LK_NBLCK=2)
    )
    monkeypatch.setattr(federated_catalog.time, "sleep", lambda _: None)
    with (tmp_path / "writer.lock").open("a+b") as lock:
        federated_catalog._lock_windows(lock)
        assert attempts == [(lock.fileno(), 2, 1)] * 13
        with pytest.raises(OSError, match="bad descriptor"):
            federated_catalog._lock_windows(lock)
