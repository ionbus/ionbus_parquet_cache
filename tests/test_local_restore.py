"""Restore local v2 contents with a new, sync-visible publication."""

import datetime as dt
import sys
import time
from dataclasses import replace

import pyarrow as pa
import pytest

import ionbus_parquet_cache as ipc
from ionbus_parquet_cache import local_restore
from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    _save,
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    SnapshotPublishError,
    ValidationError,
)
from ionbus_parquet_cache.local_cleanup import cleanup
from ionbus_parquet_cache.local_restore import republish
from ionbus_parquet_cache.local_snapshots import _store
from ionbus_parquet_cache.local_sync import sync_local

FIRST = "0T4DW00"
BASE = "0T4DW01"
TRIM = "0T4DW02"
UNDO = "0T4DW03"
CUTOFF = dt.date(2024, 1, 3)


@pytest.fixture
def prices(tmp_path, monkeypatch):
    site = tmp_path / "site"
    build_reference_cache(site)
    ids = iter([TRIM, UNDO, "0T4DW04"])
    monkeypatch.setattr(
        local_restore, "generate_snapshot_suffix", lambda: next(ids)
    )
    return _store(site / "market", "Daily_prices", "dated")


def files(root):
    return {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_trim_undo_and_sync(prices, tmp_path):
    original = files(prices.root)
    original.pop(prices.root / "latest")
    old = prices.open()
    trimmed = republish(prices, "trim", before=CUTOFF, apply=True)
    assert prices.latest() == TRIM
    assert trimmed.header["cache_start_date"] == CUTOFF.isoformat()
    assert prices.read_data(trimmed).Close.tolist() == [101]
    assert prices.read_data(old).Close.tolist() == [100, 101]
    dest = tmp_path / "dest"
    sync_local(prices.root.parent, dest, datasets=[prices.name])
    dataset = ipc.DatedParquetDataset.open(dest, prices.name)
    assert dataset.current_suffix == TRIM
    restored = republish(prices, "undo-trim", snapshot=TRIM, apply=True)
    assert prices.latest() == UNDO
    assert restored.inventory.equals(old.inventory)
    assert restored.header["annotations"] == old.header["annotations"]
    for manifest in [trimmed, restored]:
        assert (
            manifest.header["provenance"]["path"]
            == f"_provenance/{manifest.header['suffix']}.json"
        )
        assert prices.read_provenance(manifest) == prices.read_provenance(old)
    assert all(p.read_bytes() == data for p, data in original.items())
    history = ipc.DatedParquetDataset.open(
        prices.root.parent, prices.name
    ).cache_history()
    assert [
        (e.operation, e.base_snapshot, e.source_snapshot) for e in history[:2]
    ] == [("undo-trim", TRIM, BASE), ("trim", BASE, BASE)]
    sync_local(prices.root.parent, dest, datasets=[prices.name])
    assert dataset.refresh()
    assert dataset.read_data().Close.tolist() == [100, 101]
    cleanup(prices, keep_last=1, grace_seconds=0, apply=True)
    assert prices.read_provenance(prices.open())["source"] == "example"
    assert prices.read_data(prices.open()).Close.tolist() == [100, 101]


def test_rollback_after_rename(prices):
    path = prices.root.rename(prices.root.with_name("renamed"))
    store = replace(prices, root=path, name=path.name)
    result = republish(store, "rollback", snapshot=FIRST, apply=True)
    assert result.header["name"] == "renamed"
    assert store.open(FIRST).header["name"] == prices.name
    assert store.read_data(result).Close.tolist() == [100]
    assert result.header["lineage"]["base_snapshot"] == BASE
    assert result.header["lineage"]["source_snapshot"] == FIRST
    assert store.read_provenance(result) == store.read_provenance(
        store.open(FIRST)
    )


def test_reject_undo_after_later_publication(prices):
    republish(prices, "trim", before=CUTOFF, apply=True)
    republish(prices, "rollback", snapshot=FIRST, apply=True)
    with pytest.raises(ValidationError, match="current trim"):
        republish(prices, "undo-trim", snapshot=TRIM, apply=True)
    assert prices.latest() == UNDO


def test_expired_undo_source(prices):
    republish(prices, "trim", before=CUTOFF, apply=True)
    cleanup(prices, keep_last=1, grace_seconds=0, apply=True)
    with pytest.raises(SnapshotNotFoundError):
        republish(prices, "undo-trim", snapshot=TRIM, apply=True)
    assert prices.latest() == TRIM


@pytest.mark.parametrize("provenance", [False, True])
def test_corrupt_restore_input(prices, provenance):
    old = prices.open(FIRST)
    ref = old.header["provenance"] if provenance else next(old.references())
    path = prices.root / ref["path"]
    path.write_bytes(b"x" * path.stat().st_size)
    before = files(prices.root)
    with pytest.raises(ValidationError, match="checksum"):
        republish(prices, "rollback", snapshot=FIRST, apply=True)
    assert files(prices.root) == before


def test_noop_empty_and_duplicate_id(prices, monkeypatch):
    original = files(prices.root)
    assert (
        republish(prices, "trim", before=dt.date(2024, 1, 2), apply=True)
        is None
    )
    with pytest.raises(ValidationError, match="every partition"):
        republish(prices, "trim", before=dt.date(2024, 1, 4), apply=True)
    monkeypatch.setattr(
        local_restore, "generate_snapshot_suffix", lambda: BASE
    )
    with pytest.raises(SnapshotPublishError):
        republish(prices, "trim", before=CUTOFF, apply=True)
    assert files(prices.root) == original


def test_month_preserves_overlap_and_buckets(prices):
    store = _store(prices.root.parent, "Quotes", "dated")
    old = store.open()
    rows = old.inventory.to_pylist()
    for i, row in enumerate(list(rows)):
        values = dict(row["partition_values"], month="M2024-02")
        table = pa.table(
            {
                "Date": [dt.date(2024, 2, 5 - i)],
                "Ticker": ["ES", "NQ"][i : i + 1],
                "Bid": [103.0],
            }
        )
        rows.append(_save(store, f"feb/{i}.parquet", table, **values))
    store.publish(
        replace(
            old,
            header=dict(old.header, suffix=BASE, cache_end_date="2024-02-05"),
            inventory=pa.Table.from_pylist(rows, schema=old.inventory.schema),
        )
    )
    result = republish(store, "trim", before=dt.date(2024, 2, 15), apply=True)
    assert result.header["cache_start_date"] == "2024-02-04"
    assert sorted(store.read_data(result).Ticker.tolist()) == ["ES", "NQ"]
    assert not store.read_provenance(result)


def test_non_dated_rollback(prices, monkeypatch):
    store = _store(prices.root.parent, "calendar", "non-dated")
    old = store.open()
    store.publish(
        replace(old, header=dict(old.header, suffix=UNDO)),
        provenance={"new": True},
    )
    monkeypatch.setattr(
        local_restore, "generate_snapshot_suffix", lambda: "0T4DW04"
    )
    result = republish(store, "rollback", snapshot=TRIM, apply=True)
    assert result.inventory.equals(old.inventory)
    assert not store.read_provenance(result)
    assert store.read_data(result).Exchange.tolist() == ["Example"]


def test_preview_cli(prices, monkeypatch, capsys):
    before = files(prices.root)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ionbus-cache",
            "restore",
            "trim",
            str(prices.root.parent),
            prices.name,
            "--before",
            CUTOFF.isoformat(),
        ],
    )
    main()
    assert "Would publish" in capsys.readouterr().out
    assert files(prices.root) == before


def test_reference_restore_commands_with_real_clock(
    tmp_path, monkeypatch, capsys
):
    site = tmp_path / "site"
    build_reference_cache(site)
    root = site / "market"
    store = _store(root, "Daily_prices", "dated")

    def run(action, *args):
        previous = store.latest()
        argv = [
            "ionbus-cache",
            "restore",
            action,
            str(root),
            store.name,
            *args,
        ]
        monkeypatch.setattr(sys, "argv", argv)
        main()
        assert "Would publish" in capsys.readouterr().out
        assert store.latest() == previous
        argv.append("--apply")
        main()
        assert "Published" in capsys.readouterr().out
        assert store.latest() > previous
        return sorted(store.read_data(store.open()).Close.tolist())

    assert run("trim", "--before", "2024-01-03") == [101]
    # Snapshot IDs have one-second resolution.
    time.sleep(1)
    assert run("undo-trim", store.latest()) == [100, 101]
    time.sleep(1)
    assert run("rollback", FIRST) == [100]
