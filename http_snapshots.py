"""Read-only HTTP(S) snapshots. Import optional clients only on first use."""

from __future__ import annotations

from functools import partial
from urllib.parse import quote, urlsplit

import pyarrow as pa
from pyarrow import fs

from ionbus_parquet_cache.exceptions import (
    ConfigurationError,
    SnapshotNotFoundError,
    ValidationError,
)
from ionbus_parquet_cache.snapshot_manifest import (
    relative_path,
    validate_dataset,
)
from ionbus_parquet_cache.snapshot_reader import SnapshotReader


async def _check_response(response, *, size=None):
    """Reject redirects and servers returning the wrong bytes for a range."""
    if response.status == 404:
        raise FileNotFoundError(response.url.path)
    if response.status in (401, 403):
        raise PermissionError(
            f"HTTP {response.status} for {response.url.path}"
        )
    if response.status >= 400:
        raise OSError(f"HTTP {response.status} for {response.url.path}")
    if response.headers.get("Content-Encoding", "identity") != "identity":
        raise ValidationError("HTTP cache objects require identity encoding")
    requested = response.request_info.headers.get("Range")
    if requested:
        expected = f"bytes {requested.removeprefix('bytes=')}/{size}"
        start, end = requested.removeprefix("bytes=").split("-")
        if (
            response.status != 206
            or response.headers.get("Content-Range") != expected
            or (
                response.content_length is not None
                and response.content_length != int(end) - int(start) + 1
            )
        ):
            raise ValidationError(
                f"Expected HTTP 206 with Content-Range {expected}"
            )
    elif response.status != 200:
        raise ValidationError(f"Unexpected HTTP status {response.status}")
    elif size is not None and response.content_length not in (None, size):
        raise ValidationError("HTTP object size differs from the manifest")


class _ManifestFiles(fs.FSSpecHandler):
    """Use manifest sizes instead of issuing HEAD or directory requests."""

    def __init__(self, client, sizes):
        super().__init__(client)
        self.sizes = sizes

    def open_input_file(self, path):
        size = self.sizes[path]
        stream = self.fs.open(
            path,
            "rb",
            size=size,
            raise_for_status=partial(_check_response, size=size),
        )
        return pa.PythonFile(stream, mode="r")

    open_input_stream = open_input_file


def _validate_http_cache(cache_url: str, get_client=None):
    parts = urlsplit(cache_url)
    if (
        parts.scheme not in ("http", "https")
        or not parts.hostname
        or parts.username is not None
        or parts.query
        or parts.fragment
        or any(c in cache_url for c in "\\?#\r\n\t")
    ):
        raise ValidationError(
            "Expected an HTTP(S) cache URL without credentials, query or fragment"
        )
    if get_client is not None and parts.scheme != "https":
        raise ValidationError("A custom client requires HTTPS")


class _HttpObjects:
    """Bounded, redirect-free GETs for cache objects and site exports."""

    def __init__(self, cache_url, get_client=None):
        self.root = cache_url
        _validate_http_cache(cache_url, get_client)
        try:
            from fsspec.implementations.http import HTTPFileSystem
        except ImportError as exc:
            raise ConfigurationError(
                "HTTP reads require fsspec and aiohttp. Install "
                "ionbus-parquet-cache[all] with pip or ionbus-parquet-cache-all with Conda."
            ) from exc

        options = {} if get_client is None else {"get_client": get_client}
        self._client = HTTPFileSystem(
            skip_instance_cache=True,
            allow_redirects=False,
            headers={"Accept-Encoding": "identity"},
            **options,
        )

    def _url(self, path):
        return self.root + "/" + quote(relative_path(path))

    async def _get(self, path, limit, output=None):
        session = await self._client.set_session()
        headers = {"Accept-Encoding": "identity"}
        if path in (None, "latest"):
            headers["Cache-Control"] = "no-cache"
        async with session.get(
            self.root if path is None else self._url(path),
            headers=headers,
            allow_redirects=False,
            raise_for_status=_check_response,
        ) as response:
            if output is not None:
                remaining = limit
                async for chunk in response.content.iter_chunked(1 << 20):
                    remaining -= len(chunk)
                    if remaining < 0:
                        raise ValidationError(
                            f"Object larger than expected: {path}"
                        )
                    output.write(chunk)
                return
            if limit is None:
                return await response.read()
            result = bytearray()
            while len(result) < limit:
                chunk = await response.content.read(limit - len(result))
                if not chunk:
                    break
                result.extend(chunk)
            return bytes(result)

    def _request(self, path, limit, output=None):
        from aiohttp import ClientError
        from fsspec.asyn import sync

        try:
            return sync(self._client.loop, self._get, path, limit, output)
        except ClientError as exc:
            raise OSError(f"HTTP transfer failed for {path}") from exc

    def download_catalog(self, output, limit):
        self._request(None, limit, output)


class HttpSnapshots(_HttpObjects, SnapshotReader):
    """Read one dataset under a cache URL, using an optional HTTPS session factory."""

    def __init__(
        self, cache_url: str, name: str, kind: str, *, get_client=None
    ):
        validate_dataset(name, kind)
        super().__init__(cache_url, get_client)
        self.name = name
        self.kind = kind
        directory = name if kind == "dated" else f"non-dated/{name}"
        self.root = cache_url.rstrip("/") + "/" + quote(directory)

    def _download(self, path, output, size):
        self._request(path, size, output)

    def _read_bytes(self, path: str, *, limit: int | None = None) -> bytes:
        return self._request(path, limit)

    def _manifest_source(self, suffix: str) -> pa.NativeFile:
        try:
            return pa.BufferReader(
                self._read_bytes(f"_meta_data/{suffix}.parquet")
            )
        except FileNotFoundError as exc:
            raise SnapshotNotFoundError(
                f"Missing manifest for {self.name} at {suffix}"
            ) from exc

    def _data_files(self, rows):
        sizes = {self._url(row["path"]): row["size_bytes"] for row in rows}
        return fs.PyFileSystem(_ManifestFiles(self._client, sizes)), list(
            sizes
        )
