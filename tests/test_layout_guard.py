"""The 1.x entry points must leave local v2 roots untouched."""

import os
import stat

import pytest

from ionbus_parquet_cache import gcs_utils, v2
from ionbus_parquet_cache.cleanup_cache import cleanup_cache_main
from ionbus_parquet_cache.convert_cache import convert_trusted_cache
from ionbus_parquet_cache.dated_dataset import DatedParquetDataset
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import SnapshotPublishError
from ionbus_parquet_cache.import_npd import import_npd_main
from ionbus_parquet_cache.local_subset import local_subset
from ionbus_parquet_cache.local_sync import sync_local
from ionbus_parquet_cache.non_dated_dataset import NonDatedParquetDataset
from ionbus_parquet_cache.rename_cache import rename_cache
from ionbus_parquet_cache.sync_cache import sync_cache_main
from ionbus_parquet_cache.tests.test_v2_datasets import Prices
from ionbus_parquet_cache.update_datasets import update_cache_main
from ionbus_parquet_cache.yaml_create_datasets import create_cache_main


def _contents(root):
    return {
        p.relative_to(root): p.read_bytes() if p.is_file() else None
        for p in root.rglob("*")
    }


def test_legacy_commands_never_modify_v2(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    cache = site / "market"
    old = tmp_path / "old"
    old.mkdir()
    config = tmp_path / "config.yaml"
    config.write_text(f"cache_dir: {cache}\ndatasets: {{}}")
    subset = tmp_path / "subset.yaml"
    subset.write_text(
        f"source_cache: {old}\ndest_cache: {cache}\ndatasets:\n  p: {{dest_name: Daily_prices}}\n"
    )
    raw = next(cache.rglob("data.parquet"))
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
        dataset.update(Prices(dataset))
    assert cleanup_cache_main([str(tmp_path), "--find-orphans"]) == 1
    assert _contents(tmp_path) == before


@pytest.mark.parametrize(
    "dataset_type", [DatedParquetDataset, v2.DatedParquetDataset]
)
def test_mixed_layout_reports_recovery(tmp_path, dataset_type):
    meta = tmp_path / "p" / "_meta_data"
    meta.mkdir(parents=True)
    (meta / "p_1AAAAAA.parquet").touch()
    (meta / "p_1AAAAAB.pkl.gz").touch()
    dataset = dataset_type(cache_dir=tmp_path, name="p")
    with pytest.raises(SnapshotPublishError, match="Mixed.*back up"):
        dataset.update(Prices(dataset))


@pytest.mark.parametrize("mode", ["push", "pull"])
def test_gcs_layout_guard(tmp_path, monkeypatch, mode):
    root = "gs://bucket/cache"
    monkeypatch.setattr(
        gcs_utils,
        "gcs_find",
        lambda _: [f"{root}/non-dated/calendar/_meta_data/1AAAAAA.parquet"],
    )
    paths = [str(tmp_path), root]
    if mode == "pull":
        paths.reverse()
    assert sync_cache_main([mode, *paths]) == 1


@pytest.mark.skipif(
    os.name != "posix", reason="POSIX file creation permissions"
)
@pytest.mark.parametrize("mask", [0o022, 0o027, 0o077])
def test_shared_permissions_update_pull_and_conversion(tmp_path, mask):
    saved = os.umask(mask)
    try:
        old = tmp_path / "old"
        src = tmp_path / "src"
        dst = tmp_path / "dst"
        converted = tmp_path / "converted"
        for root, cls in [
            (old, DatedParquetDataset),
            (src, v2.DatedParquetDataset),
        ]:
            d = cls(cache_dir=root, name="p")
            d.update(Prices(d))
        sync_local(src, dst)
        convert_trusted_cache(old, converted)
        for root in [src, dst, converted]:
            for file in root.rglob("*"):
                if file.is_file() and file.name != "_upstream.json":
                    assert stat.S_IMODE(file.stat().st_mode) == (
                        0o666 & ~mask
                    ), file
    finally:
        os.umask(saved)


def test_legacy_cleanup_rejects_non_dated_id_only_manifest(tmp_path):
    dataset = tmp_path / "non-dated/calendar"
    meta = dataset / "_meta_data"
    meta.mkdir(parents=True)
    (meta / "1AAAAAA.parquet").touch()
    data = dataset / "_data/1AAAAAA/data.parquet"
    data.parent.mkdir(parents=True)
    data.touch()
    before = _contents(tmp_path)
    assert cleanup_cache_main([str(tmp_path), "--find-orphans"]) == 1
    assert _contents(tmp_path) == before
