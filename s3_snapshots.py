"""Read-only S3 snapshots using PyArrow's native filesystem."""

from __future__ import annotations

import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from urllib.parse import unquote, urlsplit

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


def _cache_path(url: str) -> str:
    """Convert an S3 cache URI to a bucket/key path without client options."""
    try:
        parts = urlsplit(url)
        if (
            parts.scheme != "s3"
            or not re.fullmatch(r"[a-z0-9][a-z0-9.-]*[a-z0-9]", parts.netloc)
            or any(c in url for c in "?#\\")
            or any(ord(c) < 32 for c in url)
        ):
            raise ValueError
        prefix = (
            unquote(parts.path, errors="strict")
            .removeprefix("/")
            .removesuffix("/")
        )
        return parts.netloc + ("/" + relative_path(prefix) if prefix else "")
    except (ValueError, ValidationError):
        raise ValidationError(
            "Expected s3://bucket/prefix without credentials or options"
        ) from None


@contextmanager
def _access(path: str):
    try:
        yield
    except OSError as exc:
        if isinstance(exc, PermissionError) or re.search(
            r"access_?denied|\b403\b", str(exc), re.IGNORECASE
        ):
            raise PermissionError(
                f"S3 denied access to {path}. The object may also be missing "
                "if bucket listing is denied."
            ) from exc
        raise


def _s3_filesystem(filesystem, anonymous):
    if filesystem is not None and anonymous:
        raise ValidationError(
            "Configure anonymous access on the supplied filesystem"
        )
    if filesystem is None:
        try:
            factory = fs.S3FileSystem
        except AttributeError as exc:
            raise ConfigurationError(
                "Install a PyArrow build with S3 support"
            ) from exc
        filesystem = factory(anonymous=anonymous)
    return filesystem


class S3Snapshots(SnapshotReader):
    """Read a dataset with AWS credential discovery or an injected filesystem."""

    def __init__(
        self,
        cache_url: str,
        name: str,
        kind: str,
        *,
        filesystem: fs.FileSystem | None = None,
        anonymous: bool = False,
    ):
        validate_dataset(name, kind)
        cache = _cache_path(cache_url)
        filesystem = _s3_filesystem(filesystem, anonymous)
        self.name = name
        self.kind = kind
        self.filesystem = filesystem
        directory = name if kind == "dated" else f"non-dated/{name}"
        self.root = f"{cache}/{directory}"

    def _path(self, path: str) -> str:
        return f"{self.root}/{relative_path(path)}"

    def _download(self, path, output, size):
        key = self._path(path)
        with _access(key), self.filesystem.open_input_file(key) as stream:
            if stream.size() != size:
                raise ValidationError(f"Unexpected object size: {key}")
            shutil.copyfileobj(stream, output, length=1 << 20)

    def _read_bytes(self, path: str, *, limit: int) -> bytes:
        key = self._path(path)
        with _access(key), self.filesystem.open_input_file(key) as stream:
            return stream.read(limit)

    @contextmanager
    def _manifest_source(self, suffix: str) -> Iterator[pa.NativeFile]:
        key = self._path(f"_meta_data/{suffix}.parquet")
        try:
            with _access(key), self.filesystem.open_input_file(key) as stream:
                yield stream
        except FileNotFoundError as exc:
            raise SnapshotNotFoundError(
                f"Missing manifest for {self.name} at {suffix}"
            ) from exc

    def _data_files(
        self, rows: list[dict]
    ) -> tuple[fs.FileSystem, list[str]]:
        return self.filesystem, [self._path(row["path"]) for row in rows]

    def _ids(self) -> Iterator[str]:
        folder = self._path("_meta_data")
        try:
            entries = self.filesystem.get_file_info(
                fs.FileSelector(folder, allow_not_found=True)
            )
        except OSError as exc:
            raise OSError(
                "S3 recovery requires listing access. Supply a snapshot ID."
            ) from exc
        for entry in entries:
            match = re.fullmatch(r"([0-9A-Z]{7})\.parquet", entry.base_name)
            if entry.is_file and match:
                yield match[1]
