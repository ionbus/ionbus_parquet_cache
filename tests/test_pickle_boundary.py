"""Check trusted conversion with the normal package defaults."""

import pickle

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ionbus_parquet_cache as ipc
from ionbus_parquet_cache.convert_cache import convert_trusted_cache
from ionbus_parquet_cache.dated_dataset import (
    SnapshotMetadata,
    _LegacyDatedParquetDataset,
)
from ionbus_parquet_cache.non_dated_dataset import (
    _LegacyNonDatedParquetDataset,
)
from ionbus_parquet_cache.tests.test_v2_datasets import Prices


def test_only_conversion_reads_legacy_snapshots(tmp_path, monkeypatch):
    root = tmp_path / "old"
    dest = tmp_path / "converted"
    prices = _LegacyDatedParquetDataset(cache_dir=root, name="prices")
    prices.update(Prices(prices))
    metadata = next((root / "prices/_meta_data").glob("*.pkl.gz"))
    source = tmp_path / "source.parquet"
    pq.write_table(pa.table({"x": [1]}), source)
    lookup = _LegacyNonDatedParquetDataset(cache_dir=root, name="lookup")
    suffix = lookup.import_snapshot(
        source, info={"notes": "test"}, provenance={"source": "local"}
    )
    ref = prices._write_provenance_sidecar("1AAAAAA", {"test": True})

    def forbidden(*args, **kwargs):
        pytest.fail("unexpected pickle access")

    def check_blocked():
        with monkeypatch.context() as patch:
            patch.setattr(pd, "read_pickle", forbidden)
            patch.setattr(pickle, "load", forbidden)
            for read in (
                lambda: SnapshotMetadata.from_pickle(metadata),
                lambda: lookup._load_info_sidecar_payload(suffix),
                lambda: prices._read_provenance(ref),
            ):
                with pytest.raises(
                    ipc.ValidationError, match="ionbus-cache convert"
                ):
                    read()

    check_blocked()
    assert convert_trusted_cache(root, dest) == 2
    check_blocked()
    assert (
        ipc.DatedParquetDataset.open(dest, "prices").read_provenance()["prev"]
        is None
    )
    converted = ipc.NonDatedParquetDataset.open(dest, "lookup")
    assert converted.get_notes() == "test"
    assert converted.read_provenance() == {"source": "local"}


def test_conversion_rejects_sidecar_link_outside_source(tmp_path):
    root = tmp_path / "old"
    source = tmp_path / "source.parquet"
    pq.write_table(pa.table({"x": [1]}), source)
    lookup = _LegacyNonDatedParquetDataset(cache_dir=root, name="lookup")
    suffix = lookup.import_snapshot(source, info={"notes": "test"})
    sidecar = lookup._info_sidecar_path(suffix)
    outside = sidecar.rename(tmp_path / "outside.pkl.gz")
    sidecar.symlink_to(outside)
    dest = tmp_path / "converted"
    with pytest.raises(ipc.ValidationError, match="local sidecar"):
        convert_trusted_cache(root, dest)
    assert not dest.exists()
