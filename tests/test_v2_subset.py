"""Local v2 subsets use manifest reads and the ordinary v2 publisher."""

import pickle
import sys
from importlib import import_module

import pyarrow as pa
import pytest

import ionbus_parquet_cache as ipc
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.local_snapshots import LocalSnapshots, _store
from ionbus_parquet_cache.local_subset import local_subset_main
from ionbus_parquet_cache.local_sync import sync_local

FIRST = "0T4DW00"
LAST = "0T4DW01"


@pytest.fixture
def spec(tmp_path, monkeypatch):
    build_reference_cache(tmp_path / "site")
    path = tmp_path / "subset.yaml"
    path.write_text("""source_cache: site/market
dest_cache: local
datasets:
  Daily_prices:
    dest_name: ES
    instruments: [ES]
    columns: [Date, Ticker, Close]
    filters: [[Close, '>=', 100]]
    notes: Derived prices
  Quotes:
    dest_name: bids
    instruments: [NQ]
""")
    ids = iter([FIRST, LAST, "0T4DW02", "0T4DW03"])
    monkeypatch.setattr(
        import_module("ionbus_parquet_cache.local_subset"),
        "generate_snapshot_suffix",
        lambda: next(ids),
    )

    def forbidden(*args, **kwargs):
        pytest.fail("pickle access")

    for key in ("load", "loads", "dump", "dumps"):
        monkeypatch.setattr(pickle, key, forbidden)
    return path


def test_preview_publish_skip_and_sync(spec, capsys):
    dest = spec.parent / "local"
    preview = ipc.local_subset(spec, dry_run=True, count=True)
    assert [(r.status, r.rows) for r in preview] == [
        ("publish", 2),
        ("publish", 1),
    ]
    assert not dest.exists()
    results = ipc.local_subset(spec)
    assert [r.status for r in results] == ["published", "published"], results
    prices = ipc.DatedParquetDataset.open(dest, "ES")
    assert prices.read_data().Close.tolist() == [100, 101]
    assert prices.schema.field("Date").type == pa.date32()
    assert prices.get_notes() == "Derived prices"
    assert prices.get_annotations()["flags"][1] == "active"
    assert prices.read_provenance()["source_snapshot"] == LAST
    assert (dest / "ES" / "_provenance" / f"{FIRST}.json").is_file()
    assert len(list((dest / "ES").rglob(f"Date=*/{FIRST}.parquet"))) == 2
    assert not list(dest.rglob("*.pkl.gz"))
    bids = ipc.DatedParquetDataset.open(dest, "bids")
    assert bids.read_data().Ticker.tolist() == ["NQ"]
    assert bids.num_instrument_buckets == 16
    assert [r.status for r in ipc.local_subset(spec)] == [
        "skipped",
        "skipped",
    ]
    sync_local(dest, spec.parent / "copy", dry_run=True)
    preview = capsys.readouterr().out
    for key in ("source_cache", "dest_cache", "subset_spec_path"):
        assert f"Review local path in provenance.{key}" in preview


def test_pinned_source_and_local_lineage(spec):
    (spec.parent / "site/market/Daily_prices/latest").unlink()
    options = {"dataset": "Daily_prices", "source_snapshot": FIRST}
    for _ in range(2):
        (result,) = ipc.local_subset(spec, force=True, **options)
        assert result.status == "published", result
        assert result.rows == 1
    dest = ipc.DatedParquetDataset.open(spec.parent / "local", "ES")
    assert dest.read_data().Close.tolist() == [100]
    history = dest.cache_history()
    assert [
        (e.snapshot, e.base_snapshot, e.source_snapshot) for e in history
    ] == [(LAST, FIRST, FIRST), (FIRST, None, FIRST)]
    assert all(e.first_snapshot_id == FIRST for e in history)


def test_pointer_failure_preserves_published_inventory(spec, monkeypatch):
    def interrupt(*args):
        raise OSError("pointer interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(LocalSnapshots, "_set_latest", interrupt)
        (result,) = ipc.local_subset(spec, dataset="Daily_prices")
        assert (
            result.status == "error"
            and "pointer interrupted" in result.message
        )
    store = _store(spec.parent / "local", "ES", "dated")
    assert store.repair_latest() == FIRST
    assert store.read_data(store.open()).Close.tolist() == [100, 101]
    assert store.read_provenance(store.open())["source_snapshot"] == LAST


def test_existing_partition_is_never_overwritten(spec):
    root = spec.parent / "local/ES"
    target = root / f"2024/01/Date=2024-01-03/{FIRST}.parquet"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"existing")
    (result,) = ipc.local_subset(spec, dataset="Daily_prices")
    assert (
        result.status == "error" and "Refusing to replace" in result.message
    )
    assert target.read_bytes() == b"existing"
    assert list(root.rglob("*.parquet")) == [target]


def test_legacy_destination_rejected(spec):
    metadata = spec.parent / "local/ES/_meta_data"
    metadata.mkdir(parents=True)
    (metadata / f"ES_{FIRST}.pkl.gz").touch()
    (result,) = ipc.local_subset(spec, dataset="Daily_prices")
    assert result.status == "error" and "1.x" in result.message
    assert not list(metadata.parent.rglob("*.parquet"))


@pytest.mark.parametrize(
    "root", ["gs://bucket/cache", "https://example.com/cache", "s3://bucket"]
)
def test_remote_rejected(spec, root):
    spec.write_text(spec.read_text().replace("site/market", root))
    with pytest.raises(ValidationError, match="local"):
        ipc.local_subset(spec)


def test_cli_date_filter(spec, monkeypatch):
    spec.write_text(
        spec.read_text().replace(
            "dest_name: ES", "dest_name: ES\n    start_date: 2024-01-03"
        )
    )
    monkeypatch.setattr(
        sys, "argv", ["subset-cache", str(spec), "--dataset", "Daily_prices"]
    )
    assert local_subset_main() == 0
    prices = ipc.DatedParquetDataset.open(spec.parent / "local", "ES")
    assert prices.read_data().Close.tolist() == [101]


def test_trimmed_subset_requires_rebuild(spec, monkeypatch):
    import datetime as dt

    from ionbus_parquet_cache.local_restore import republish

    options = {"dataset": "Daily_prices"}
    assert ipc.local_subset(spec, **options)[0].status == "published"
    store = _store(spec.parent / "local", "ES", "dated")
    monkeypatch.setattr(
        "ionbus_parquet_cache.local_restore.generate_snapshot_suffix",
        lambda: LAST,
    )
    republish(store, "trim", before=dt.date(2024, 1, 3), apply=True)
    assert (
        ipc.local_subset(spec, dry_run=True, **options)[0].status == "publish"
    )


def test_reject_nested_destination(spec):
    spec.write_text(
        spec.read_text().replace(
            "dest_cache: local", "dest_cache: site/market/Daily_prices"
        )
    )
    (result,) = ipc.local_subset(spec, dataset="Daily_prices")
    assert result.status == "error" and "overlapping" in result.message
    assert not (spec.parent / "site/market/Daily_prices/ES").exists()
