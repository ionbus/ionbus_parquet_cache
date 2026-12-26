"""Explicit support for regression tests that operate on 1.x fixtures."""

import gzip
import pickle

import pytest

from ionbus_parquet_cache.dated_dataset import SnapshotMetadata
from ionbus_parquet_cache.parquet_dataset_base import ParquetDataset


@pytest.fixture
def legacy_pickle_reads(monkeypatch):
    """Re-enable reads solely for locally generated 1.x regression data."""

    def read_fixture(path):
        with gzip.open(path, "rb") as stream:
            return pickle.load(stream)

    def read_metadata(path):
        metadata = read_fixture(path)
        if isinstance(metadata, SnapshotMetadata):
            metadata._normalize_legacy_state()
        return metadata

    monkeypatch.setattr(
        SnapshotMetadata, "from_pickle", staticmethod(read_metadata)
    )
    monkeypatch.setattr(
        ParquetDataset, "_read_legacy_pickle", staticmethod(read_fixture)
    )
