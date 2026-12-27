"""Exercise GCS reads and sync without credentials or a live bucket."""

import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path

import pytest
from pyarrow import fs

from ionbus_parquet_cache.cache_registry import CacheRegistry
from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.federated_catalog import FederatedCatalog
from ionbus_parquet_cache.gcs_snapshots import GCSSnapshots
from ionbus_parquet_cache.local_sync import sync_local

ROOT = "gs://test_bucket/market"
NAME = "Daily_prices"


@pytest.mark.skipif(not hasattr(fs, "GcsFileSystem"), reason="No GCS client")
def test_native_gcs(object_server, tmp_path):
    url, root, requests, errors = object_server
    # Arrow can hold the GIL during GCS requests. Serve them from another process.
    errors["/market/denied/latest"] = 403
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(
        filter(
            None,
            [str(Path(__file__).resolve().parents[2]), env.get("PYTHONPATH")],
        )
    )
    subprocess.run(
        [sys.executable, __file__, url, str(tmp_path)],
        env=env,
        check=True,
        timeout=30,
    )
    assert all(
        "/_meta_data/0T4DW00" not in path
        and path.startswith(("/market/", "/catalog.duckdb"))
        for path, _, _ in requests
    )


def check_client(url, tmp_path):
    client = fs.GcsFileSystem(
        anonymous=True,
        endpoint_override=url.split("/")[2],
        scheme="http",
        retry_time_limit=timedelta(seconds=1),
    )
    store = GCSSnapshots(ROOT, NAME, "dated", filesystem=client)
    assert store.read_data(store.open()).Close.tolist() == [100, 101]
    catalog = FederatedCatalog(tmp_path / "offline.duckdb")
    catalog.refresh("gs://test_bucket/catalog.duckdb", filesystem=client)
    registry = CacheRegistry()
    catalog.register(registry, "example", "market")
    assert registry.to_table("example_market:Daily_prices").num_rows == 2
    assert registry.to_table("example_market:calendar").num_rows == 1
    dest = tmp_path / "copy"
    sync_local(ROOT, dest, datasets=[NAME], filesystem=client)
    assert (dest / NAME / "latest").read_text().strip() == "0T4DW01"
    with pytest.raises(PermissionError):
        GCSSnapshots(ROOT, "denied", "dated", filesystem=client).open()
    assert store.open("0T4DW01").header["suffix"] == "0T4DW01"


if __name__ == "__main__":
    check_client(sys.argv[1], Path(sys.argv[2]))


def test_gcs_credentials_and_validation(monkeypatch):
    calls = []

    def factory(**kwargs):
        calls.append(kwargs)
        return fs.LocalFileSystem()

    monkeypatch.setattr(fs, "GcsFileSystem", factory, raising=False)
    registry = CacheRegistry()
    registry.add_cache("bucket", ROOT)
    for url in (
        "s3://bucket",
        "gs://user:secret@bucket",
        "gs://bucket?token=secret",
        "gs://bucket/%2e%2e",
    ):
        with pytest.raises(ValidationError) as error:
            GCSSnapshots(url, NAME, "dated")
        assert "secret" not in str(error.value)
    assert not calls
    GCSSnapshots(ROOT, NAME, "dated")
    GCSSnapshots(ROOT, NAME, "dated", anonymous=True)
    assert calls == [
        {"anonymous": flag, "retry_time_limit": timedelta(seconds=30)}
        for flag in (False, True)
    ]


def test_gcs_history(tmp_path):
    from ionbus_parquet_cache.docs.design.build_reference_cache import (
        build_reference_cache,
    )

    build_reference_cache(tmp_path / "test_bucket")
    client = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    dest = tmp_path / "copy"
    sync_local(
        ROOT, dest, datasets=[NAME], filesystem=client, all_snapshots=True
    )
    assert sorted(
        p.stem for p in (dest / NAME / "_meta_data").glob("*.parquet")
    ) == ["0T4DW00", "0T4DW01"]
