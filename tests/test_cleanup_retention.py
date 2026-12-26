"""Regression tests for shared Parquet files across incremental snapshots."""

import datetime as dt
from pathlib import Path

import pandas as pd
import pytest

from ionbus_parquet_cache.cleanup_cache import cleanup_cache_main
from ionbus_parquet_cache.data_source import DataSource
from ionbus_parquet_cache.dated_dataset import (
    _LegacyDatedParquetDataset as DatedParquetDataset,
)
from ionbus_parquet_cache.exceptions import SnapshotNotFoundError
from ionbus_parquet_cache.partition import PartitionSpec
from ionbus_parquet_cache.sync_cache import sync_cache_main

pytestmark = pytest.mark.usefixtures("legacy_pickle_reads")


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


def test_leftover_metadata_ignored(cache: Path, tmp_path: Path) -> None:
    from ionbus_parquet_cache.cache_registry import (
        _LegacyCacheRegistry as CacheRegistry,
    )
    from ionbus_parquet_cache.update_datasets import (
        _discover_datasets_from_disk,
    )

    meta = cache / "prices/_meta_data"
    (meta / "prices_1ZZZZZZ.tmp.pkl.gz").touch()
    (meta / ".prices.tmp-1ZZZZZZ.gz").touch()
    assert prices(cache)._discover_current_suffix() == "1AAAAAB"
    registry = CacheRegistry()
    registry.add_cache("test", cache)
    assert registry.get_latest_snapshot("prices", "test") == "1AAAAAB"
    assert (
        _discover_datasets_from_disk(cache)["prices"].current_suffix
        == "1AAAAAB"
    )
    assert cleanup_cache_main([str(cache), "--keep-last", "1"]) == 0
    script = next(cache.glob("_cleanup_*")).read_text()
    assert "1ZZZZZZ" not in script and "1AAAAAB" not in script
    dest = tmp_path / "dest"
    assert sync_cache_main(["push", str(cache), str(dest)]) == 0
    assert len(prices(dest).read_data()) == 3
    assert not list(dest.rglob("*1ZZZZZZ*"))


def test_staging_invisible_during_update(
    cache: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ionbus_parquet_cache.dated_dataset import SnapshotMetadata

    original = SnapshotMetadata.to_pickle
    staged = []

    def inspect_staging(metadata: SnapshotMetadata, path: Path) -> None:
        original(metadata, path)
        staged.append(path)
        assert not path.name.endswith(".pkl.gz")
        assert prices(cache)._discover_current_suffix() == "1AAAAAB"

    monkeypatch.setattr(SnapshotMetadata, "to_pickle", inspect_staging)
    dataset = prices(cache)

    class ExtendedSource(DailySource):
        def available_dates(self) -> tuple[dt.date, dt.date]:
            return dt.date(2024, 1, 1), dt.date(2024, 1, 4)

    day = dt.date(2024, 1, 4)
    dataset.update(ExtendedSource(dataset), start_date=day, end_date=day)
    assert len(staged) == 1 and not staged[0].exists()
    assert prices(cache)._discover_current_suffix() == "1AAAAAC"
    assert len(prices(cache).read_data()) == 4


@pytest.mark.parametrize("mode", ["latest", "all", "missing"])
def test_gcs_incremental_sync(
    cache: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Use a filesystem stand-in with real metadata and Parquet bytes."""
    import shutil

    from ionbus_parquet_cache import gcs_utils

    (cache / "prices/_meta_data/prices_1ZZZZZZ.tmp.pkl.gz").touch()
    (cache / "prices/unrelated_1AAAAAB.parquet").touch()
    root = "gs://bucket/cache"
    blobs = {
        f"{root}/{path.relative_to(cache).as_posix()}": path
        for path in cache.rglob("*")
        if path.is_file()
    }
    if mode == "missing":
        del blobs[
            next(url for url in blobs if url.endswith("_1AAAAAA.parquet"))
        ]

    downloads = []

    def download(url: str, target: Path) -> None:
        downloads.append(url)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(blobs[url], target)

    monkeypatch.setattr(gcs_utils, "gcs_find", lambda _: list(blobs))
    monkeypatch.setattr(
        gcs_utils, "gcs_open", lambda url: blobs[url].open("rb")
    )
    monkeypatch.setattr(
        gcs_utils, "gcs_size", lambda url: blobs[url].stat().st_size
    )
    monkeypatch.setattr(gcs_utils, "gcs_download", download)
    dest = tmp_path / "dest"
    args = ["pull", root, str(dest)]
    if mode == "all":
        args.append("--all-snapshots")
    result = sync_cache_main(args)
    if mode == "missing":
        assert result != 0
        assert not downloads
        return
    assert result == 0
    assert len(downloads) == len(set(downloads))
    assert len(list(dest.rglob("*.parquet"))) == 3
    assert len(prices(dest).read_data()) == 3
    assert len(list(dest.rglob("*.pkl.gz"))) == (2 if mode == "all" else 1)
    if mode == "all":
        assert len(prices(dest).read_data(snapshot="1AAAAAA")) == 2
