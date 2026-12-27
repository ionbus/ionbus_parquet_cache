"""S3 snapshot behavior with both injected storage and the native S3 client."""

import pytest
from pyarrow import fs

from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    ValidationError,
)
from ionbus_parquet_cache.s3_snapshots import S3Snapshots

NAME = "Daily_prices"
FIRST = "0T4DW00"
LAST = "0T4DW01"


def test_s3_recovery_and_prefix(tmp_path):
    site = tmp_path / "bucket" / "site A"
    build_reference_cache(site)
    filesystem = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    store = S3Snapshots(
        "s3://bucket/site%20A/market/", NAME, "dated", filesystem=filesystem
    )
    pointer = site / "market" / NAME / "latest"
    pointer.write_text("invalid")
    with pytest.raises(ValidationError, match="Invalid latest"):
        store.open()
    pointer.unlink()
    with pytest.raises(SnapshotNotFoundError, match="Missing latest"):
        store.open()
    with pytest.raises(SnapshotNotFoundError, match="Missing manifest"):
        store.open("0000000")
    for name in (
        "ZZZZZZZ.tmp",
        "old_ZZZZZZZ.parquet",
        "ZZZZZZZ_trimmed.parquet",
    ):
        (pointer.parent / "_meta_data" / name).touch()
    assert store.open(ignore_latest=True).header["suffix"] == LAST
    assert not pointer.exists()
    assert store.read_data(store.open(FIRST)).Close.tolist() == [100]
    calendar = S3Snapshots(
        "s3://bucket/site%20A/market",
        "calendar",
        "non-dated",
        filesystem=filesystem,
    )
    assert calendar.read_data(calendar.open()).Exchange.tolist() == [
        "Example"
    ]


def test_s3_access_options(monkeypatch):
    calls = []

    def factory(**kwargs):
        calls.append(kwargs)
        return fs.LocalFileSystem()

    monkeypatch.setattr(fs, "S3FileSystem", factory, raising=False)
    for key in (
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(
        fs, "resolve_s3_region", lambda bucket: "us-west-2", raising=False
    )
    S3Snapshots("s3://market", NAME, "dated")
    store = S3Snapshots("s3://market", NAME, "dated", anonymous=True)
    assert calls == [
        {"anonymous": flag, "region": "us-west-2"} for flag in (False, True)
    ]
    with pytest.raises(ValidationError, match="supplied filesystem"):
        S3Snapshots(
            "s3://market",
            NAME,
            "dated",
            filesystem=store.filesystem,
            anonymous=True,
        )
    for url in [
        "https://market",
        "s3://user:secret@market",
        "s3://market?token=secret",
        "s3://market/%2e%2e/bad",
        "s3://market:9000/test",
    ]:
        with pytest.raises(ValidationError) as error:
            S3Snapshots(url, NAME, "dated")
        assert "secret" not in str(error.value)
    assert len(calls) == 2


@pytest.mark.skipif(
    not hasattr(fs, "S3FileSystem"), reason="PyArrow built without S3"
)
def test_native_s3_without_listing(object_server, monkeypatch):
    from ionbus_parquet_cache import CacheRegistry, DatasetType

    monkeypatch.delenv("IBU_PARQUET_CACHE", raising=False)
    url, _, requests, errors = object_server
    client = fs.S3FileSystem(
        anonymous=True,
        endpoint_override=url.split("/")[2],
        scheme="http",
        region="us-east-1",
    )
    store = S3Snapshots("s3://market", NAME, "dated", filesystem=client)
    selected = store.open()
    pointer = f"/market/{NAME}/latest"
    assert {path for path, _, _ in requests} == {
        pointer,
        f"/market/{NAME}/_meta_data/{LAST}.parquet",
    }
    requests.clear()
    errors[pointer] = 403
    assert sorted(store.read_data(selected).Close) == [100, 101]
    assert store.read_provenance(selected)["source"] == "example"
    assert all(path != pointer for path, _, _ in requests)
    assert any(
        value and value.startswith("bytes=") for _, value, _ in requests
    )
    requests.clear()
    with pytest.raises(PermissionError, match="may also be missing"):
        store.open()
    assert {path for path, _, _ in requests} == {pointer}
    assert store.open(FIRST).header["suffix"] == FIRST
    with pytest.raises(OSError, match="listing access"):
        store.open(ignore_latest=True)

    registry = CacheRegistry()
    registry.add_cache("site", "s3://market", filesystem=client)
    assert (
        registry.to_table("site:Daily_prices", snapshot=FIRST).num_rows == 1
    )
    errors["/market/calendar/latest"] = 403
    calendar = registry.get_dataset(
        "site:calendar", dataset_type=DatasetType.NON_DATED
    )
    assert calendar.to_table().num_rows == 1
    with pytest.raises(PermissionError):
        registry.get_dataset("site:calendar")


def test_registry_s3(tmp_path, monkeypatch):
    from ionbus_parquet_cache import CacheRegistry, DatasetType

    monkeypatch.delenv("IBU_PARQUET_CACHE", raising=False)
    build_reference_cache(tmp_path / "bucket")
    filesystem = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    registry = CacheRegistry()
    registry.add_cache("site", "s3://bucket/market", filesystem=filesystem)
    assert registry.get_dataset(NAME) is None
    assert registry.discover_all_dpds() == {}
    assert registry.discover_all_npds() == {}
    assert registry.data_summary().empty
    pointer = tmp_path / "bucket" / "market" / NAME / "latest"
    pointer.write_text(FIRST)
    prices = registry.get_dataset("site:Daily_prices")
    assert (
        prices.summary()["dataset_dir"] == "s3://bucket/market/Daily_prices"
    )
    assert not prices.is_gcs
    pointer.write_text(LAST)
    assert registry.get_dataset(NAME, cache_name="site") is prices
    assert prices.is_update_available()
    assert registry.read_data("site:Daily_prices").Close.tolist() == [100]
    assert registry.refresh_all()
    assert registry.to_table("site:Daily_prices").num_rows == 2
    assert (
        registry.read_data_pl("site:Daily_prices", snapshot=FIRST).height == 1
    )
    assert registry.get_latest_snapshot("site:Daily_prices") == LAST
    assert (
        registry.read_provenance("site:Daily_prices")["source"] == "example"
    )
    assert registry.get_dataset("site:Quotes").to_table().num_rows
    calendar = registry.get_dataset(
        "site:calendar", dataset_type=DatasetType.NON_DATED
    )
    assert calendar.summary()["snapshot_count"] is None
    assert calendar.read_data().Exchange.tolist() == ["Example"]
    for action in (
        lambda: prices.update(None),
        prices.clear_update_lock,
        prices.create_source_from_metadata,
        prices.create_cleaner_from_metadata,
        lambda: calendar.import_snapshot(tmp_path),
    ):
        with pytest.raises(ValidationError, match="read-only"):
            action()
    registry.add_cache("site", "s3://bucket/market", filesystem=filesystem)
    assert registry.get_dataset("site:Daily_prices") is prices
    other = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    registry.add_cache("site", "s3://bucket/market", filesystem=other)
    assert registry.get_dataset("site:Daily_prices") is not prices
    registry.add_cache("site", pointer.parent.parent)
    assert registry.get_dataset(NAME) is not prices
    assert registry.get_dataset(NAME).current_suffix == LAST
    registry.add_cache("site", "s3://bucket/market", filesystem=filesystem)
    assert registry.get_dataset(NAME) is None
    assert (
        registry.get_dataset("site:Daily_prices").cache_dir
        == "s3://bucket/market"
    )
