"""Read the reference site over HTTP without HEAD or directory access."""

import sys

import pytest

from ionbus_parquet_cache.exceptions import (
    ConfigurationError,
    SnapshotNotFoundError,
    ValidationError,
)
from ionbus_parquet_cache.http_snapshots import HttpSnapshots

NAME = "Daily_prices"
FIRST = "0T4DW00"


@pytest.fixture
def web(request):
    pytest.importorskip("aiohttp")
    pytest.importorskip("fsspec")
    return request.getfixturevalue("object_server")


def test_http_reader(web):
    url, root, requests, _ = web
    store = HttpSnapshots(url, NAME, "dated")
    current = store.open()
    assert requests == [
        ("/market/Daily_prices/latest", None, "no-cache"),
        ("/market/Daily_prices/_meta_data/0T4DW01.parquet", None, None),
    ]
    (root / NAME / "latest").write_text(FIRST)
    assert sorted(store.read_data(current).Close) == [100, 101]
    assert store.read_provenance(current)["source"] == "example"
    assert store.read_data(current, columns=["Close"]).shape == (2, 1)
    assert sum(path.endswith("/latest") for path, _, _ in requests) == 1
    assert any(requested for _, requested, _ in requests)
    assert store.open().header["suffix"] == FIRST
    calendar = HttpSnapshots(url, "calendar", "non-dated")
    assert calendar.read_data(calendar.open()).Exchange.tolist() == [
        "Example"
    ]


def test_http_recovery(web):
    url, root, requests, errors = web
    store = HttpSnapshots(url, NAME, "dated")
    pointer = root / NAME / "latest"
    pointer.write_text("bad")
    with pytest.raises(ValidationError, match="Invalid latest"):
        store.open()
    pointer.unlink()
    with pytest.raises(SnapshotNotFoundError, match="Missing latest"):
        store.open()
    with pytest.raises(ValidationError, match="listing"):
        store.open(ignore_latest=True)
    errors["/market/Daily_prices/latest"] = 403
    with pytest.raises(PermissionError):
        store.open()
    requests.clear()
    assert store.open(FIRST).header["suffix"] == FIRST
    assert len(requests) == 1
    errors["/market/Daily_prices/latest"] = 302
    with pytest.raises(ValidationError, match="302"):
        store.open()
    assert requests[-1][0].endswith("/latest")


def test_http_without_extras(monkeypatch):
    monkeypatch.setitem(sys.modules, "fsspec.implementations.http", None)
    with pytest.raises(ConfigurationError, match="fsspec"):
        HttpSnapshots("https://example.org", NAME, "dated")
    with pytest.raises(ValidationError, match="HTTPS"):
        HttpSnapshots(
            "http://example.org", NAME, "dated", get_client=object()
        )
    for url in [
        "https://user:pass@example.org",
        "https://example.org/?key=secret",
        "file:///tmp",
    ]:
        with pytest.raises(ValidationError):
            HttpSnapshots(url, NAME, "dated")


def test_http_rejects_ignored_range(web):
    url, _, requests, errors = web
    store = HttpSnapshots(url, NAME, "dated")
    manifest = store.open(FIRST)
    path = f"/market/{NAME}/" + manifest.inventory["path"][0].as_py()
    errors[path] = 200
    with pytest.raises((ValidationError, OSError, ValueError), match="206"):
        store.read_data(manifest)
    assert requests[-1][0] == path
    assert requests[-1][1].startswith("bytes=")


def test_http_checks_provenance_and_missing_manifest(web):
    url, root, _, _ = web
    store = HttpSnapshots(url, NAME, "dated")
    manifest = store.open(FIRST)
    sidecar = root / NAME / manifest.header["provenance"]["path"]
    raw = sidecar.read_bytes()
    sidecar.write_bytes(raw.replace(b"example", b"damaged"))
    with pytest.raises(ValidationError, match="checksum"):
        store.read_provenance(manifest)
    with pytest.raises(SnapshotNotFoundError, match="Missing manifest"):
        store.open("0000000")


def test_http_partition_pruning_and_escaped_name(web):
    import datetime as dt

    import pyarrow.dataset as ds

    url, root, requests, _ = web
    alias = "daily #1?"
    (root / NAME).rename(root / alias)
    store = HttpSnapshots(url, alias, "dated")
    current = store.open()
    prices = store.read_data(
        current, filter=ds.field("Date") == dt.date(2024, 1, 3)
    )
    assert prices.Close.tolist() == [101]
    assert all("2024-01-02" not in path for path, _, _ in requests)


def test_registry_http(web, monkeypatch):
    from ionbus_parquet_cache import CacheRegistry

    url, root, requests, errors = web
    monkeypatch.setenv("IBU_PARQUET_CACHE", f"host|{url}")
    registry = CacheRegistry()
    assert registry.get_cache_path("host") == url
    assert registry.get_dataset(NAME) is None
    assert not requests
    pointer = "/market/Daily_prices/latest"
    errors[pointer] = 403
    with pytest.raises(PermissionError):
        registry.get_dataset("host:Daily_prices")
    requests.clear()
    assert registry.read_data(
        "host:Daily_prices", snapshot=FIRST
    ).Close.tolist() == [100]
    assert all(not path.endswith("latest") for path, *_ in requests)
    del errors[pointer]
    (root / NAME / "latest").write_text("0000000")
    with pytest.raises(SnapshotNotFoundError, match="Missing manifest"):
        registry.get_dataset("host:Daily_prices")
    (root / NAME / "latest").write_text("0T4DW01")
    assert registry.get_latest_snapshot("host:Daily_prices") == "0T4DW01"
    assert registry.get_dataset("host:missing") is None
    assert registry.read_data("host:calendar").Exchange.tolist() == [
        "Example"
    ]
    requests.clear()
    assert registry.get_dataset("host:calendar").summary()["current_suffix"]
    assert registry.get_dataset(NAME, cache_name="host").get_annotations()
    assert not requests


def test_registry_rejects_invalid_options():
    from ionbus_parquet_cache import CacheRegistry

    registry = CacheRegistry()
    for url, options in [
        ("https://user:secret@example.org", {}),
        ("s3://bucket?secret=1", {}),
        ("http://example.org", {"get_client": object()}),
        ("https://example.org", {"anonymous": True}),
        ("s3://bucket", {"get_client": object()}),
        (".", {"anonymous": True}),
    ]:
        with pytest.raises(ValidationError):
            registry.add_cache("invalid", url, **options)
    assert registry.get_cache_path("invalid") is None
