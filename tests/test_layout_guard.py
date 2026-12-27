"""The 1.x entry points must leave local v2 roots untouched."""

import pytest

from ionbus_parquet_cache import gcs_utils
from ionbus_parquet_cache.cleanup_cache import cleanup_cache_main
from ionbus_parquet_cache.dated_dataset import DatedParquetDataset
from ionbus_parquet_cache.exceptions import SnapshotPublishError
from ionbus_parquet_cache.import_npd import import_npd_main
from ionbus_parquet_cache.local_subset import local_subset
from ionbus_parquet_cache.non_dated_dataset import NonDatedParquetDataset
from ionbus_parquet_cache.rename_cache import rename_cache
from ionbus_parquet_cache.sync_cache import sync_cache_main
from ionbus_parquet_cache.update_datasets import update_cache_main
from ionbus_parquet_cache.yaml_create_datasets import create_cache_main


def _contents(root):
    return {
        p.relative_to(root): p.read_bytes() if p.is_file() else None
        for p in root.rglob("*")
    }


def test_legacy_commands_never_modify_v2(tmp_path):
    site = tmp_path / "site"
    cache = site / "market"
    old = tmp_path / "old"
    old.mkdir()
    config = tmp_path / "config.yaml"
    config.write_text(f"cache_dir: {cache}\ndatasets: {{}}")
    subset = tmp_path / "subset.yaml"
    subset.write_text(
        f"source_cache: {old}\ndest_cache: {cache}\ndatasets:\n  p: {{dest_name: Daily_prices}}\n"
    )
    # Only marker names matter. Never load a manifest or execute a source.
    for dataset in (cache / "Daily_prices", cache / "non-dated/calendar"):
        meta = dataset / "_meta_data"
        meta.mkdir(parents=True)
        (meta / f"{dataset.name}_1AAAAAA.parquet").touch()
        (dataset / "latest").write_text("1AAAAAA")
    raw = tmp_path / "calendar.parquet"
    raw.touch()
    (cache / "Daily_prices/live.parquet").write_bytes(b"live data")
    before = _contents(tmp_path)
    assert cleanup_cache_main([str(cache), "--find-orphans"]) == 1
    assert cleanup_cache_main([str(cache), "--keep-days", "1"]) == 1
    assert update_cache_main([str(cache)]) == 1
    assert import_npd_main([str(cache), "calendar", str(raw)]) == 1
    assert create_cache_main([str(config)]) == 1
    for src, dst in [(old, cache), (cache, old)]:
        for mode in ["push", "pull"]:
            assert (
                sync_cache_main([mode, str(src), str(dst), "--delete"]) == 1
            )
    with pytest.raises(SnapshotPublishError, match="1.x operation"):
        rename_cache(cache, "Daily_prices", "other")
    with pytest.raises(SnapshotPublishError, match="1.x operation"):
        local_subset(subset)
    with pytest.raises(SnapshotPublishError, match="1.x operation"):
        NonDatedParquetDataset(
            cache_dir=cache, name="calendar"
        ).import_snapshot(raw)
    assert _contents(tmp_path) == before


@pytest.mark.parametrize(
    "marker",
    [
        "latest",
        "_meta_data/p_1AAAAAA.parquet",
        "_meta_data/1AAAAAA.parquet",
        "_upstream.json",
    ],
)
def test_legacy_writer_stops_before_lock_and_source(tmp_path, marker):
    path = tmp_path / "p" / marker
    path.parent.mkdir(parents=True)
    path.touch()
    dataset = DatedParquetDataset(
        cache_dir=tmp_path, name="p", use_update_lock=True
    )
    before = _contents(tmp_path)
    with pytest.raises(SnapshotPublishError, match="1.x operation"):
        dataset.update(None)
    assert cleanup_cache_main([str(tmp_path), "--find-orphans"]) == 1
    assert _contents(tmp_path) == before


def test_mixed_layout_reports_recovery(tmp_path):
    meta = tmp_path / "p" / "_meta_data"
    meta.mkdir(parents=True)
    (meta / "p_1AAAAAA.parquet").touch()
    (meta / "p_1AAAAAB.pkl.gz").touch()
    dataset = DatedParquetDataset(cache_dir=tmp_path, name="p")
    with pytest.raises(SnapshotPublishError, match="Mixed.*back up"):
        dataset.update(None)


@pytest.mark.parametrize("mode", ["push", "pull"])
@pytest.mark.parametrize("prefix", ["", "calendar_"])
def test_gcs_layout_guard(tmp_path, monkeypatch, mode, prefix):
    root = "gs://bucket/cache"
    monkeypatch.setattr(
        gcs_utils,
        "gcs_find",
        lambda _: [
            f"{root}/non-dated/calendar/_meta_data/{prefix}1AAAAAA.parquet"
        ],
    )
    paths = [str(tmp_path), root]
    if mode == "pull":
        paths.reverse()
    assert sync_cache_main([mode, *paths]) == 1


@pytest.mark.parametrize("non_dated", [False, True])
@pytest.mark.parametrize("prefix", ["", "prices_", "previous_name_"])
def test_cleanup_without_latest_never_writes_scripts(
    tmp_path, non_dated, prefix
):
    root = tmp_path / "non-dated" if non_dated else tmp_path
    dataset = root / "prices"
    meta = dataset / "_meta_data"
    meta.mkdir(parents=True)
    (meta / f"{prefix}1AAAAAA.parquet").touch()
    folder = "_data/1AAAAAA" if non_dated else "year=Y2024"
    data = dataset / folder / "data.parquet"
    data.parent.mkdir(parents=True)
    data.write_bytes(b"live data")
    before = _contents(tmp_path)
    assert cleanup_cache_main([str(tmp_path), "--find-orphans"]) == 1
    assert cleanup_cache_main([str(tmp_path), "--keep-days", "1"]) == 1
    assert _contents(tmp_path) == before
