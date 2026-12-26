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
    S3Snapshots("s3://market", NAME, "dated")
    store = S3Snapshots("s3://market", NAME, "dated", anonymous=True)
    assert calls == [{"anonymous": False}, {"anonymous": True}]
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
def test_native_s3_without_listing(object_server):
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
