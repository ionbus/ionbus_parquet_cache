"""Conversion tests use only locally generated trusted legacy fixtures."""

import datetime as dt
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ionbus_parquet_cache import v2
from ionbus_parquet_cache.convert_cache import convert_trusted_cache
from ionbus_parquet_cache.dated_dataset import DatedParquetDataset
from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.non_dated_dataset import NonDatedParquetDataset
from ionbus_parquet_cache.tests.test_v2_datasets import Prices


def contents(root: Path):
    return {
        p.relative_to(root): p.read_bytes()
        for p in root.rglob("*")
        if p.is_file()
    }


@pytest.mark.parametrize("grain", ["day", "month"])
@pytest.mark.parametrize("history", [True, False])
def test_convert_and_continue(tmp_path, monkeypatch, grain, history):
    ids = iter(["1AAAAAA", "1AAAAAB", "1AAAAAC", "1AAAAAD"])
    monkeypatch.setattr(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    old = tmp_path / "source"
    new = tmp_path / "dest"
    d = DatedParquetDataset(cache_dir=old, name="prices", date_partition=grain)
    source = Prices(d)
    first = d.update(
        source,
        end_date="2024-01-02",
        yaml_config={"annotations": {"key": {1: "value"}}},
    )
    second = d.update(source)
    before = contents(old)
    assert convert_trusted_cache(old, new, all_snapshots=history) == 1 + int(
        history
    )
    assert contents(old) == before
    assert not list(new.rglob("*.pkl.gz"))
    converted = v2.DatedParquetDataset.open(new, "prices")
    assert converted.current_suffix == second
    assert converted.read_provenance()["prev"] == first
    assert converted.get_annotations() == {"key": {1: "value"}}
    assert converted.to_table()["Date"].type == pa.date32()
    assert sorted(converted.read_data().Date.dt.day.tolist()) == [1, 2, 3]
    assert converted.cache_history()[0].base_snapshot == first
    if history:
        assert len(converted.read_data(snapshot=first)) == 2
        if grain == "day":
            assert len(list((new / "prices").rglob("Date=*.parquet"))) == 3
    for value in (9, 11):
        source = Prices(converted)
        source.value = value
        converted.update(
            source, start_date="2024-01-02", end_date="2024-01-02"
        )
        assert converted.read_data().sort_values("Date").price.tolist() == [
            1,
            value,
            1,
        ]


def test_convert_non_dated_and_preview(tmp_path, monkeypatch, capsys):
    src = tmp_path / "calendar.parquet"
    pq.write_table(pa.table({"date": [dt.date(2024, 1, 1)]}), src)
    old = tmp_path / "old"
    new = tmp_path / "new"
    ids = iter(["1AAAAAA", "1AAAAAB"])
    monkeypatch.setattr(
        "ionbus_parquet_cache.non_dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    n = NonDatedParquetDataset(cache_dir=old, name="calendar")
    first = n.import_snapshot(src)
    second = n.import_snapshot(
        src, info={"notes": "Test calendar"}, provenance={"year": 2024}
    )
    (old / "code").mkdir()
    (old / "code" / "demo.py").write_text("raise Exception()")
    assert convert_trusted_cache(old, new, dry_run=True) == 1
    assert "Test calendar" in capsys.readouterr().out
    assert not new.exists()
    assert convert_trusted_cache(old, new, all_snapshots=True) == 2
    n = v2.NonDatedParquetDataset.open(new, "calendar")
    assert n.current_suffix == second
    assert n.get_notes(first) is None
    assert n.get_notes() == "Test calendar"
    assert n.read_provenance() == {"year": 2024}
    assert (new / "code" / "demo.py").is_file()
    with pytest.raises(FileExistsError):
        convert_trusted_cache(old, new)


def test_bad_legacy_file_aborts_entire_conversion(tmp_path):
    old = tmp_path / "old"
    new = tmp_path / "new"
    d = DatedParquetDataset(cache_dir=old, name="prices")
    d.update(Prices(d))
    next(old.rglob("*.parquet")).write_bytes(b"wrong")
    with pytest.raises(ValidationError, match="integrity"):
        convert_trusted_cache(old, new)
    assert not new.exists()
    with pytest.raises(ValidationError, match="outside"):
        convert_trusted_cache(old, old / "new")


def test_bucketed_conversion_and_update(tmp_path, monkeypatch):
    from ionbus_parquet_cache.tests.test_instrument_bucketing import (
        MockBucketedDataSource,
    )

    ids = iter(["1AAAAAA", "1AAAAAB"])
    monkeypatch.setattr(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    old = tmp_path / "old"
    new = tmp_path / "new"
    d = DatedParquetDataset(
        cache_dir=old,
        name="stocks",
        date_col="date",
        date_partition="year",
        instrument_column="ticker",
        num_instrument_buckets=4,
    )
    d.update(MockBucketedDataSource(d, ["AAPL", "MSFT"], [2022]))
    convert_trusted_cache(old, new)
    converted = v2.DatedParquetDataset.open(new, "stocks")
    assert (
        converted.read_data(instruments=["AAPL"]).ticker.tolist()
        == ["AAPL"] * 3
    )
    converted.update(
        MockBucketedDataSource(converted, ["AAPL", "MSFT"], [2023])
    )
    assert converted.read_data().ticker.value_counts().to_dict() == {
        "AAPL": 6,
        "MSFT": 6,
    }
