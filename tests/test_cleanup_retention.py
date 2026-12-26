"""Regression tests for shared Parquet files across incremental snapshots."""

import datetime as dt
from pathlib import Path

import pandas as pd
import pytest

from ionbus_parquet_cache.cleanup_cache import cleanup_cache_main
from ionbus_parquet_cache.data_source import DataSource
from ionbus_parquet_cache.dated_dataset import DatedParquetDataset
from ionbus_parquet_cache.exceptions import SnapshotNotFoundError
from ionbus_parquet_cache.partition import PartitionSpec
from ionbus_parquet_cache.sync_cache import sync_cache_main


class DailySource(DataSource):
    def available_dates(self) -> tuple[dt.date, dt.date]:
        return dt.date(2024, 1, 1), dt.date(2024, 1, 3)

    def get_data(self, partition_spec: PartitionSpec) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "Date": pd.date_range(
                    partition_spec.start_date, partition_spec.end_date
                ),
                "value": 1,
            }
        )


def prices(root: Path) -> DatedParquetDataset:
    return DatedParquetDataset(
        cache_dir=root, name="prices", date_col="Date", date_partition="day"
    )


@pytest.fixture
def cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    ids = iter(["1AAAAAA", "1AAAAAB", "1AAAAAC"])
    monkeypatch.setattr(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    root = tmp_path / "cache"
    dataset = prices(root)
    source = DailySource(dataset)
    first, last = source.available_dates()
    dataset.update(source, start_date=first, end_date=dt.date(2024, 1, 2))
    dataset.update(source, start_date=last, end_date=last)
    return root


def test_incremental_sync_and_cleanup(cache: Path, tmp_path: Path) -> None:
    dest = tmp_path / "dest"
    assert sync_cache_main(["push", str(cache), str(dest)]) == 0
    assert len(prices(dest).read_data()) == 3
    assert cleanup_cache_main([str(cache), "--keep-last", "1"]) == 0
    script = next(cache.glob("_cleanup_*")).read_text()
    assert "prices_1AAAAAA.pkl.gz" in script
    assert ".parquet" not in script
    assert "prices_1AAAAAB.pkl.gz" not in script


@pytest.mark.parametrize("keep", [1, 2])
def test_shared_file_retained_by_noncurrent_snapshot(
    cache: Path, keep: int
) -> None:
    dataset = prices(cache)
    first = dt.date(2024, 1, 1)
    dataset.update(
        DailySource(dataset), start_date=first, end_date=first, restate=True
    )
    # A and B share the original first day. C replaced it but still uses day two.
    assert cleanup_cache_main([str(cache), "--keep-last", str(keep)]) == 0
    script = next(cache.glob("_cleanup_*")).read_text()
    assert script.count("2024-01-01_1AAAAAA.parquet") == (
        1 if keep == 1 else 0
    )
    assert script.count(".parquet") == (1 if keep == 1 else 0)


def test_unreadable_retained_metadata_stops_cleanup(cache: Path) -> None:
    (cache / "prices/_meta_data/prices_1AAAAAB.pkl.gz").write_bytes(b"broken")
    assert cleanup_cache_main([str(cache), "--keep-last", "1"]) != 0
    assert not list(cache.glob("_cleanup_*"))


def test_filtered_orphans_ignore_other_datasets(cache: Path) -> None:
    (cache / "other").mkdir()
    (cache / "other/orphan.parquet").touch()
    assert (
        cleanup_cache_main(
            [str(cache), "--dataset", "other", "--find-orphans"]
        )
        == 0
    )
    script = next(cache.glob("_cleanup_*")).read_text()
    assert "orphan.parquet" in script
    assert "prices" not in script


def test_missing_shared_file_fails_read(cache: Path) -> None:
    next(cache.rglob("*_1AAAAAA.parquet")).rename(cache / "missing")
    with pytest.raises(SnapshotNotFoundError, match="1AAAAAB"):
        prices(cache).read_data()
