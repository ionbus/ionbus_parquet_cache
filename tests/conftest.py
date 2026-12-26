"""Shared fixtures for local snapshots and remote storage tests."""

import gzip
import json
import pickle
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote

import pytest

from ionbus_parquet_cache.dated_dataset import SnapshotMetadata
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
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


@pytest.fixture
def object_server(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    requests = []
    errors = {}

    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            path = unquote(self.path.split("?", 1)[0])
            requests.append((path, "HEAD", None))
            file = site / path.lstrip("/")
            if (
                ".." in Path(path).parts
                or path in errors
                or not file.is_file()
            ):
                self.send_error(errors.get(path, 403))
                return
            self.send_response(200)
            self.send_header("Content-Length", str(file.stat().st_size))
            self.send_header("ETag", '"test"')
            self.end_headers()

        def do_GET(self):
            path = unquote(self.path.split("?", 1)[0])
            # GCS JSON API object metadata and ranged media downloads.
            gcs = re.fullmatch(
                r"(?:/download)?/storage/v1/b/test_bucket/o/(.+)", path
            )
            if gcs:
                path = "/" + gcs[1]
            requested = self.headers.get("Range")
            requests.append(
                (path, requested, self.headers.get("Cache-Control"))
            )
            file = site / path.lstrip("/")
            if ".." in Path(path).parts:
                self.send_error(403)
                return
            if path in errors and errors[path] != 200:
                self.send_response(errors[path])
                self.send_header("Location", "/unexpected")
                self.end_headers()
                return
            if not file.is_file():
                self.send_error(403 if file.is_dir() else 404)
                return
            data = file.read_bytes()
            if (
                gcs
                and "alt=media" not in self.path
                and not self.path.startswith("/download/")
            ):
                data = json.dumps(
                    dict(
                        bucket="test_bucket",
                        name=gcs[1],
                        size=str(len(data)),
                        generation="1",
                    )
                ).encode()
            if requested and path not in errors:
                start, end = map(
                    int,
                    re.fullmatch(r"bytes=(\d+)-(\d+)", requested).groups(),
                )
                end = min(end, len(data) - 1)
                self.send_response(206)
                self.send_header(
                    "Content-Range", f"bytes {start}-{end}/{len(data)}"
                )
                data = data[start : end + 1]
            else:
                self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.01}
        )
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}/market"
            yield url, site / "market", requests, errors
        finally:
            server.shutdown()
            thread.join()
