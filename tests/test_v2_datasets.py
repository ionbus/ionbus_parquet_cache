"""End-to-end local RC1 APIs, independent of 1.x pickle readers."""

from __future__ import annotations

import datetime as dt
import pickle

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ionbus_parquet_cache import (
    CacheRegistry,
    DatedParquetDataset,
    NonDatedParquetDataset,
)
from ionbus_parquet_cache.data_source import DataSource
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    SnapshotPublishError,
    ValidationError,
)
from ionbus_parquet_cache.local_rename import rename_dataset


class Prices(DataSource):
    value = 1

    def available_dates(self):
        return dt.date(2024, 1, 1), dt.date(2024, 1, 3)

    def get_data(self, spec):
        dates = pd.date_range(spec.start_date, spec.end_date)
        return pd.DataFrame(
            {"Date": dates, "price": self.value, "Other": dates.date}
        )

    def get_provenance(self, suffix, previous_suffix):
        return {"prev": previous_suffix, "as_of": dt.date(2024, 1, 2)}


@pytest.fixture(autouse=True)
def local_only(monkeypatch):
    monkeypatch.delenv("IBU_PARQUET_CACHE", raising=False)
    ids = iter(["1AAAAAA", "1AAAAAB", "1AAAAAC", "1AAAAAD"])
    monkeypatch.setattr(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    monkeypatch.setattr(
        "ionbus_parquet_cache.non_dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )

    def forbidden(*args, **kwargs):
        pytest.fail("legacy pickle access")

    for obj, name in [
        (pd, "read_pickle"),
        (pd, "to_pickle"),
        (pickle, "load"),
        (pickle, "dump"),
    ]:
        monkeypatch.setattr(obj, name, forbidden)


@pytest.mark.parametrize("grain", ["day", "week", "month", "quarter", "year"])
def test_incremental_update_history_and_pinning(tmp_path, grain):
    dataset = DatedParquetDataset(
        cache_dir=tmp_path, name="prices", date_partition=grain
    )
    first = dataset.update(
        Prices(dataset), yaml_config={"annotations": {"flags": {1: "a"}}}
    )
    assert not list(tmp_path.rglob("*.pkl.gz"))
    registry = CacheRegistry()
    registry.add_cache("market", tmp_path)
    pinned = registry.get_dataset("market:prices")
    assert pinned is registry.get_dataset("prices")
    assert pinned.schema.field("Date").type == pa.date32()
    assert pinned.get_annotations() == {"flags": {1: "a"}}
    assert pinned.read_data().Date.dt.day.tolist() == [1, 2, 3]
    assert pinned.read_data().Other.dtype == pinned.read_data().Date.dtype
    dates = registry.read_data("market:prices", date_mode="python")
    assert type(dates.Date.iloc[0]) is type(dates.Other.iloc[0]) is dt.date
    assert pinned.read_data(date_mode="datetime").Other.dt.tz is None
    assert pinned.read_data(columns=["price"]).columns.tolist() == ["price"]
    assert pinned.read_data_pl().height == 3
    if grain == "day":
        assert pinned.get_partition_values("Date")[0] == "2024-01-01"
    writer = DatedParquetDataset.open(tmp_path, "prices")
    source = Prices(writer)
    source.value = 9
    second = writer.update(
        source, start_date="2024-01-02", end_date="2024-01-02", restate=True
    )
    assert pinned.is_update_available()
    assert registry.get_latest_snapshot("prices") == first
    assert registry.read_data("prices").price.tolist() == [1, 1, 1]
    with pytest.raises(SnapshotPublishError, match="Stale"):
        pinned.update(Prices(pinned))
    assert registry.refresh_all()
    assert not registry.refresh_all()
    assert pinned.read_data().sort_values("Date").price.tolist() == [1, 9, 1]
    assert pinned.read_data(
        start_date="2024-01-02", end_date="2024-01-02"
    ).price.tolist() == [9]
    assert pinned.read_data(snapshot=first).price.tolist() == [1, 1, 1]
    assert pinned.read_provenance()["prev"] == first
    assert pinned.read_provenance(first)["prev"] is None
    assert [e.snapshot for e in pinned.cache_history()] == [second, first]
    assert pinned.cache_history()[
        0
    ].requested_date_range.start_date == dt.date(2024, 1, 2)
    assert pinned.get_annotations() == {"flags": {1: "a"}}


def test_existing_bucket_and_direct_non_dated(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    reg = CacheRegistry()
    reg.add_cache("site", site / "market")
    assert reg.read_data(
        "site:Quotes", instruments=["NQ"]
    ).Ticker.tolist() == ["NQ"]
    assert reg.read_data("site:calendar").Exchange.tolist() == ["Example"]
    assert reg.read_data(
        "site:Daily_prices", snapshot="0T4DW00"
    ).Close.tolist() == [100]
    assert (
        reg.get_dataset("Daily_prices").get_annotations()["flags"][1]
        == "active"
    )


def test_lookup_misses_versus_broken_caches(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    reg = CacheRegistry()
    reg.add_cache("first", tmp_path / "local")
    reg.add_cache("second", site / "market")
    with pytest.raises(ValidationError, match="first.*unavailable.*local"):
        reg.get_dataset("Daily_prices")
    with pytest.raises(ValidationError, match="first.*unavailable"):
        reg.get_dataset("first:calendar")
    assert reg.get_dataset("second:Daily_prices") is not None
    (tmp_path / "local").mkdir()
    assert reg.get_dataset("Daily_prices").current_suffix == "0T4DW01"
    assert reg.get_dataset("first:Daily_prices") is None
    with pytest.raises(ValidationError):
        reg.get_dataset("missing:Daily_prices")
    with pytest.raises(ValidationError):
        reg.get_dataset("first:Daily_prices", cache_name="second")
    (tmp_path / "local/Daily_prices").mkdir(parents=True)
    with pytest.raises(SnapshotNotFoundError, match="1.x"):
        reg.get_dataset("Daily_prices")
    assert reg.get_dataset("second:Daily_prices") is not None
    (site / "market").rename(site / "offline")
    with pytest.raises(ValidationError, match="second.*unavailable"):
        reg.get_dataset("second:Daily_prices")


@pytest.mark.parametrize("layout", ["file", "directory", "hive"])
def test_import_and_reload(tmp_path, layout):
    src = tmp_path / "input"
    target = src / (
        "year=2024/file.parquet" if layout == "hive" else "file.parquet"
    )
    target.parent.mkdir(parents=True)
    pq.write_table(pa.table({"x": [1]}), target)
    if layout == "file":
        src = target
    d = NonDatedParquetDataset(cache_dir=tmp_path, name="cal")
    first = d.import_snapshot(
        src, info={"notes": "hello"}, provenance={"test": 1}
    )
    assert d.read_provenance() == {"test": 1}
    pq.write_table(pa.table({"x": [2]}), target)
    second = d.import_snapshot(src)
    loaded = NonDatedParquetDataset.open(tmp_path, "cal")
    assert loaded.current_suffix == second
    assert loaded.read_data().x.tolist() == [2]
    if layout == "hive":
        assert loaded.read_data().year.tolist() == [2024]
    assert loaded.get_notes() == "hello"
    assert loaded.read_data(snapshot=first).x.tolist() == [1]
    assert loaded.read_provenance() == {}
    assert loaded.read_provenance(first) == {"test": 1}
    assert loaded.summary()["snapshot_count"] == 2
    assert not list(tmp_path.rglob("*.pkl.gz"))


def test_legacy_is_never_loaded_or_overwritten(tmp_path):
    d = DatedParquetDataset(cache_dir=tmp_path, name="prices")
    d.meta_dir.mkdir(parents=True)
    (d.meta_dir / "prices_0T4DW00.pkl.gz").write_bytes(b"legacy")
    with pytest.raises(SnapshotPublishError, match="Convert"):
        d.update(Prices(d))
    n = NonDatedParquetDataset(cache_dir=tmp_path, name="cal")
    n.npd_dir.mkdir(parents=True)
    old = n.npd_dir / "cal_0T4DW00.parquet"
    old.touch()
    with pytest.raises(SnapshotPublishError, match="Convert"):
        n.import_snapshot(old)
    assert not list(tmp_path.rglob("latest"))


def test_reject_non_midnight(tmp_path):
    class Bad(Prices):
        def get_data(self, spec):
            table = super().get_data(spec)
            table["Date"] += pd.Timedelta(hours=1)
            return table

    dataset = DatedParquetDataset(cache_dir=tmp_path, name="prices")
    with pytest.raises(ValidationError, match="midnight"):
        dataset.update(Bad(dataset))
    assert not list(tmp_path.rglob("latest"))


def test_failed_refresh_keeps_previous_data(tmp_path):
    d = DatedParquetDataset(cache_dir=tmp_path, name="prices")
    first = d.update(Prices(d))
    pointer = d.dataset_dir / "latest"
    pointer.write_text("0T4DW09")
    with pytest.raises(SnapshotNotFoundError):
        d.refresh()
    assert d.current_suffix == first
    assert len(d.read_data()) == 3
    assert (
        DatedParquetDataset.open(
            tmp_path, "prices", ignore_latest=True
        ).current_suffix
        == first
    )
    assert pointer.read_text() == "0T4DW09"


def test_same_second_update_and_import(tmp_path, monkeypatch):
    prices = DatedParquetDataset(cache_dir=tmp_path, name="prices")
    first = prices.update(Prices(prices), end_date="2024-01-02")
    monkeypatch.setattr(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        lambda: first,
    )
    with pytest.raises(SnapshotPublishError, match=f"{first}.*same second"):
        prices.update(Prices(prices))
    assert prices.read_data().Date.dt.day.tolist() == [1, 2]

    src = tmp_path / "input.parquet"
    pq.write_table(pa.table({"x": [1]}), src)
    calendar = NonDatedParquetDataset(cache_dir=tmp_path, name="calendar")
    monkeypatch.setattr(
        "ionbus_parquet_cache.non_dated_dataset.generate_snapshot_suffix",
        lambda: first,
    )
    calendar.import_snapshot(src)
    with pytest.raises(SnapshotPublishError, match=f"{first}.*same second"):
        calendar.import_snapshot(src)
    assert calendar.read_data().x.tolist() == [1]


@pytest.mark.parametrize("dated", [True, False])
def test_rename_preserves_creation_names_and_snapshot_bytes(tmp_path, dated):
    original, renamed = "prices", "US_prices"
    cls = DatedParquetDataset if dated else NonDatedParquetDataset
    dataset = cls(cache_dir=tmp_path, name=original)
    src = tmp_path / "external.parquet"
    if dated:
        first = dataset.update(Prices(dataset), end_date="2024-01-02")
    else:
        pq.write_table(pa.table({"price": [1, 2]}), src)
        first = dataset.import_snapshot(src, provenance={"origin": "test"})
    root = dataset._store.root
    before = {
        path.relative_to(root): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    }
    assert (root / "_meta_data" / f"{first}.parquet").is_file()
    assert (root / "_provenance" / f"{first}.json").is_file()
    if dated:
        assert len(list(root.rglob(f"Date=*/{first}.parquet"))) == 2
    else:
        assert (root / "_data" / first / "data.parquet").is_file()
    provenance = dataset.read_provenance()
    moved = rename_dataset(
        tmp_path, original, renamed, kind=dataset._store.kind, apply=True
    )
    assert not root.exists()
    assert (moved / "latest").read_text() == first
    registry = CacheRegistry()
    registry.add_cache("local", tmp_path)
    local = registry.get_dataset(f"local:{renamed}")
    assert local.name == renamed
    assert local._store.open().header["name"] == original
    assert local.read_provenance() == provenance
    assert len(local.read_data()) == 2
    if dated:
        second = local.update(Prices(local))
        assert len(local.read_data()) == 3
    else:
        second = local.import_snapshot(src)
    assert local._store.open(second).header["name"] == renamed
    assert local._store.open(first).header["name"] == original
    assert len(local.read_data(snapshot=first)) == 2
    assert local.read_provenance(first) == provenance
    for path, data in before.items():
        if path.name != "latest":
            assert (moved / path).read_bytes() == data


def test_public_imports_use_manifest_api():
    import ionbus_parquet_cache as ipc
    from ionbus_parquet_cache import (
        cache_registry,
        dated_dataset,
        non_dated_dataset,
    )
    from ionbus_parquet_cache.local_subset import local_subset
    from ionbus_parquet_cache.snapshot_metadata import SnapshotMetadata

    assert ipc.DatedParquetDataset is dated_dataset.DatedParquetDataset
    assert (
        ipc.NonDatedParquetDataset is non_dated_dataset.NonDatedParquetDataset
    )
    assert ipc.CacheRegistry is cache_registry.CacheRegistry
    assert ipc.local_subset is local_subset
    assert ipc.SnapshotMetadata is SnapshotMetadata
    assert not hasattr(SnapshotMetadata, "from_pickle")
    assert not hasattr(SnapshotMetadata, "to_pickle")
