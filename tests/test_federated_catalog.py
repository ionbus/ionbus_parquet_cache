"""Site discovery, offline search, alias binding and direct hosted access."""

import pytest
from pyarrow import fs

from ionbus_parquet_cache import (
    CacheRegistry,
    DatasetType,
    FederatedCatalog,
    NonDatedParquetDataset,
    ValidationError,
)
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.site_catalog import publish_catalog, read_catalog


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    monkeypatch.delenv("IBU_PARQUET_CACHE", raising=False)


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
