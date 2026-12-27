"""Hosted pulls produce standalone local caches without remote listings."""

import sys

import pytest
from pyarrow import fs

from ionbus_parquet_cache import DatedParquetDataset, NonDatedParquetDataset
from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import SyncError
from ionbus_parquet_cache.local_sync import sync_local

NAME = "Daily_prices"
FIRST = "0T4DW00"
LAST = "0T4DW01"


@pytest.fixture
def web(request):
    pytest.importorskip("aiohttp")
    pytest.importorskip("fsspec")
    return request.getfixturevalue("object_server")


def test_http_incremental(web, tmp_path):
    url, root, requests, errors = web
    dest = tmp_path / "copy"
    pointer = f"/market/{NAME}/latest"
    errors[pointer] = 403
    sync_local(url, dest, datasets=[NAME], snapshots=[FIRST])
    assert all(path != pointer for path, *_ in requests)
    del errors[pointer]
    old = f"/market/{NAME}/_meta_data/{FIRST}.parquet"
    errors[old] = 403
    requests.clear()
    sync_local(url, dest, datasets=[NAME])
    assert all(path != old for path, *_ in requests)
    assert sum(path == pointer for path, *_ in requests) == 1
    assert all("Date=2024-01-02" not in path for path, *_ in requests)
    assert all(method != "HEAD" for _, method, _ in requests)
    manifest = f"{NAME}/_meta_data/{LAST}.parquet"
    assert (dest / manifest).read_bytes() == (root / manifest).read_bytes()
    prices = DatedParquetDataset.open(dest, NAME)
    assert sorted(prices.read_data().Close) == [100, 101]
    assert prices.read_provenance()["source"] == "example"
    requests.clear()
    assert sync_local(url, dest, datasets=[NAME]) == []
    assert [path for path, *_ in requests] == [pointer, f"/market/{manifest}"]
    with pytest.raises(SyncError, match="403"):
        sync_local(url, dest, datasets=[NAME], snapshots=[FIRST], force=True)
    del errors[old]
    requests.clear()
    assert sync_local(url, dest, datasets=[NAME], snapshots=[FIRST]) == []
    assert [path for path, *_ in requests] == [old]
    assert not prices.refresh()
    data = next((dest / NAME).glob("Date=*/*.parquet"))
    data.write_bytes(b"x" * data.stat().st_size)
    assert sync_local(url, dest, datasets=[NAME]) == []
    with pytest.raises(SyncError, match="checksum"):
        sync_local(url, dest, datasets=[NAME], verify=True)
    sync_local(url, dest, datasets=[NAME], verify=True, force=True)
    assert data.read_bytes() == (root / data.relative_to(dest)).read_bytes()
    (dest / manifest).write_bytes(b"x" * (dest / manifest).stat().st_size)
    with pytest.raises(SyncError):
        sync_local(url, dest, datasets=[NAME], force=True)


def test_http_preflight(web, tmp_path, capsys):
    url, root, requests, errors = web
    dest = tmp_path / "dest"
    assert sync_local(url, dest, datasets=[NAME], dry_run=True)
    assert "WRITE Daily_prices/latest" in capsys.readouterr().out
    assert not dest.exists()
    assert not any("Date=" in path for path, *_ in requests)
    sync_local(url, dest, datasets=[NAME], snapshots=[FIRST])
    file = root / NAME / "Date=2024-01-03" / f"{LAST}.parquet"
    file.write_bytes(b"x" * file.stat().st_size)
    with pytest.raises(SyncError, match="checksum"):
        sync_local(url, dest, datasets=["calendar", NAME])
    assert not (dest / "non-dated").exists()
    assert DatedParquetDataset.open(dest, NAME).current_suffix == FIRST
    assert not (dest / NAME / "_meta_data" / f"{LAST}.parquet").exists()
    errors[f"/market/{NAME}/latest"] = 503
    with pytest.raises(SyncError, match="503"):
        sync_local(url, dest, datasets=[NAME])
    errors[f"/market/{NAME}/latest"] = 403
    with pytest.raises(SyncError, match="403"):
        sync_local(url, dest, datasets=[NAME])
    with pytest.raises(SyncError, match="listing"):
        sync_local(url, dest, datasets=["Quotes"], all_snapshots=True)


def test_http_config(web, tmp_path, monkeypatch):
    url, root, requests, errors = web
    errors["/market/calendar/latest"] = 403
    config = tmp_path / "pull.yaml"
    config.write_text(
        f"source_cache: {url}\ndest_cache: copy\ndatasets:\n  calendar:\n    dest_name: trading\n"
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ionbus-cache",
            "sync",
            "pull",
            "--config",
            str(config),
            "--kind",
            "non-dated",
        ],
    )
    main()
    calendar = NonDatedParquetDataset.open(tmp_path / "copy", "trading")
    assert calendar.read_data().Exchange.tolist() == ["Example"]
    assert all("/non-dated/" in path for path, *_ in requests)


def test_s3_history(tmp_path):
    build_reference_cache(tmp_path / "bucket")
    dest = tmp_path / "copy"
    filesystem = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    url = "s3://bucket/market"
    sync_local(
        url,
        dest,
        datasets={NAME: "prices"},
        filesystem=filesystem,
        all_snapshots=True,
    )
    prices = DatedParquetDataset.open(dest, "prices")
    assert prices.current_suffix == LAST
    assert prices.read_data(snapshot=FIRST).Close.tolist() == [100]
    assert (
        sync_local(
            url,
            dest,
            datasets={NAME: "prices"},
            filesystem=filesystem,
            verify=True,
        )
        == []
    )
    old = (
        tmp_path
        / "bucket"
        / "market"
        / NAME
        / "_meta_data"
        / f"{FIRST}.parquet"
    )
    old.write_bytes(b"x" * old.stat().st_size)
    with pytest.raises(SyncError, match="Conflicting manifest"):
        sync_local(
            url,
            dest,
            datasets={NAME: "prices"},
            filesystem=filesystem,
            all_snapshots=True,
            force=True,
        )


@pytest.mark.skipif(not hasattr(fs, "S3FileSystem"), reason="No S3 client")
def test_s3_no_listing(object_server, tmp_path):
    url, root, requests, errors = object_server
    client = fs.S3FileSystem(
        anonymous=True,
        endpoint_override=url.split("/")[2],
        scheme="http",
        region="us-east-1",
    )
    dest = tmp_path / "copy"
    pointer = root / NAME / "latest"
    pointer.write_text(FIRST)
    sync_local("s3://market", dest, datasets=[NAME], filesystem=client)
    pointer.write_text(LAST)
    old = f"/market/{NAME}/_meta_data/{FIRST}.parquet"
    (root / NAME / "_meta_data" / f"{FIRST}.parquet").unlink()
    errors[old] = 403
    requests.clear()
    sync_local("s3://market", dest, datasets=[NAME], filesystem=client)
    assert all(path != old for path, *_ in requests)
    prices = DatedParquetDataset.open(dest, NAME)
    assert prices.to_table().num_rows == 2
    assert prices.to_table(snapshot=FIRST).num_rows == 1
    with pytest.raises(SyncError, match="listing"):
        sync_local(
            "s3://market",
            dest,
            datasets=[NAME],
            filesystem=client,
            all_snapshots=True,
        )


@pytest.mark.parametrize(
    "extra_update,all_snapshots,warn",
    [(False, False, True), (True, False, False), (True, True, True)],
)
def test_hosted_pull_warns_only_for_proven_divergence(
    tmp_path, monkeypatch, caplog, extra_update, all_snapshots, warn
):
    from ionbus_parquet_cache import local_restore
    from ionbus_parquet_cache.local_snapshots import _store

    build_reference_cache(tmp_path / "bucket")
    client = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    dest = tmp_path / "copy"
    url = "s3://bucket/market"
    sync_local(
        url, dest, datasets=[NAME], filesystem=client, all_snapshots=True
    )
    local = _store(dest, NAME, "dated")
    source = _store(tmp_path / "bucket" / "market", NAME, "dated")
    ids = iter(["0T4DW02", "0T4DW03", "0T4DW04"])
    monkeypatch.setattr(
        local_restore, "generate_snapshot_suffix", lambda: next(ids)
    )
    for store in (local, source):
        local_restore.republish(store, "rollback", snapshot=FIRST, apply=True)
    # Only 03 proves the source skipped 02. A latest-only pull of 04
    # must never fetch 03 to fill in the missing history.
    if extra_update:
        local_restore.republish(
            source, "rollback", snapshot=FIRST, apply=True
        )
    tip = source.latest()
    for preview in (True, False):
        caplog.clear()
        sync_local(
            url,
            dest,
            datasets=[NAME],
            filesystem=client,
            all_snapshots=all_snapshots,
            dry_run=preview,
        )
        assert ("local corrections" in caplog.text) == warn
        assert local.latest() == ("0T4DW02" if preview else tip)
        assert local.open("0T4DW02").header["suffix"] == "0T4DW02"


def test_remote_rollback_protection(web, tmp_path):
    url, root, requests, errors = web
    dest = tmp_path / "copy"
    sync_local(url, dest, datasets=[NAME])
    (root / NAME / "latest").write_text(FIRST)
    requests.clear()
    with pytest.raises(SyncError, match="newer"):
        sync_local(url, dest, datasets=[NAME])
    sync_local(url, dest, datasets=[NAME], force=True)
    assert all(LAST not in path for path, *_ in requests)
    assert DatedParquetDataset.open(dest, NAME).current_suffix == LAST


def test_hosted_scope(tmp_path):
    for options in (
        {},
        {"mode": "push", "datasets": [NAME]},
        {
            "datasets": [NAME],
            "delete": True,
            "all_snapshots": True,
            "grace_seconds": 0,
        },
    ):
        with pytest.raises(SyncError):
            sync_local("https://example.org", tmp_path, **options)
