"""Read-only object storage snapshots using PyArrow's native filesystems."""

from __future__ import annotations

import os
import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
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

OBJECT_PREFIXES = ("s3://", "gs://")


def cache_path(url: str) -> str:
    """Convert a cloud cache URI to a bucket/key path without client options."""
    try:
        parts = urlsplit(url)
        if (
            parts.scheme not in ("s3", "gs")
            or not re.fullmatch(r"[a-z0-9][a-z0-9._-]*[a-z0-9]", parts.netloc)
            or (parts.scheme == "s3" and "_" in parts.netloc)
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
            f"Expected {url.split(':')[0]}://bucket/prefix without credentials or options"
        ) from None


@contextmanager
def _access(provider: str, path: str):
    try:
        yield
    except FileNotFoundError:
        raise
    except OSError as exc:
        if provider == "S3" and re.search(
            r"\b301\b|PermanentRedirect", str(exc)
        ):
            raise OSError(
                f"S3 redirected {path}. Set AWS_REGION to the bucket region "
                "or supply a filesystem configured for that endpoint."
            ) from exc
        if provider == "GCS" and re.search(
            r"token|credential|unauthenticated|\b401\b",
            str(exc),
            re.IGNORECASE,
        ):
            raise PermissionError(
                "Google authentication failed. Run gcloud auth application-default "
                "login or use anonymous=True for public reads."
            ) from exc
        if isinstance(exc, PermissionError) or re.search(
            r"access_?denied|permission_?denied|\b403\b",
            str(exc),
            re.IGNORECASE,
        ):
            if provider == "GCS":
                raise PermissionError(f"GCS denied access to {path}") from exc
            raise PermissionError(
                f"S3 denied access to {path}. The object may also be missing "
                "if bucket listing is denied."
            ) from exc
        raise


def object_filesystem(url, filesystem, anonymous):
    if filesystem is not None and anonymous:
        raise ValidationError(
            "Configure anonymous access on the supplied filesystem"
        )
    if filesystem is None:
        try:
            factory = (
                fs.S3FileSystem
                if url.startswith("s3://")
                else fs.GcsFileSystem
            )
        except AttributeError as exc:
            raise ConfigurationError(
                f"Install a PyArrow build with {object_reader(url).provider} support"
            ) from exc
        options = {"anonymous": anonymous}
        if url.startswith("gs://"):
            options["retry_time_limit"] = timedelta(seconds=30)
        else:
            region = os.getenv("AWS_REGION") or os.getenv(
                "AWS_DEFAULT_REGION"
            )
            if not region and not (
                os.getenv("AWS_ENDPOINT_URL")
                or os.getenv("AWS_ENDPOINT_URL_S3")
            ):
                try:
                    region = fs.resolve_s3_region(urlsplit(url).netloc)
                except (AttributeError, OSError, ValueError):
                    # Restricted buckets can deny region discovery.
                    pass
            if region:
                options["region"] = region
        with _access(object_reader(url).provider, cache_path(url)):
            filesystem = factory(**options)
    return filesystem


class ObjectSnapshots(SnapshotReader):
    scheme: str
    provider: str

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
        if not cache_url.startswith(self.scheme + "://"):
            raise ValidationError(f"Expected {self.scheme}://bucket/prefix")
        cache = cache_path(cache_url)
        filesystem = object_filesystem(cache_url, filesystem, anonymous)
        self.name = name
        self.kind = kind
        self.filesystem = filesystem
        directory = name if kind == "dated" else f"non-dated/{name}"
        self.root = f"{cache}/{directory}"

    def _path(self, path: str) -> str:
        return f"{self.root}/{relative_path(path)}"

    def _download(self, path, output, size):
        key = self._path(path)
        with (
            _access(self.provider, key),
            self.filesystem.open_input_file(key) as stream,
        ):
            if stream.size() != size:
                raise ValidationError(f"Unexpected object size: {key}")
            shutil.copyfileobj(stream, output, length=1 << 20)

    def _read_bytes(self, path: str, *, limit: int) -> bytes:
        key = self._path(path)
        with (
            _access(self.provider, key),
            self.filesystem.open_input_file(key) as stream,
        ):
            return stream.read(limit)

    @contextmanager
    def _manifest_source(self, suffix: str) -> Iterator[pa.NativeFile]:
        key = self._path(f"_meta_data/{suffix}.parquet")
        try:
            with (
                _access(self.provider, key),
                self.filesystem.open_input_file(key) as stream,
            ):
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
                f"{self.provider} recovery requires listing access. Supply a snapshot ID."
            ) from exc
        for entry in entries:
            match = re.fullmatch(r"([0-9A-Z]{7})\.parquet", entry.base_name)
            if entry.is_file and match:
                yield match[1]


class S3Snapshots(ObjectSnapshots):
    """Read a dataset with AWS credential discovery or an injected filesystem."""

    scheme = "s3"
    provider = "S3"


class GCSSnapshots(ObjectSnapshots):
    """Read a dataset with Google default credentials or an injected filesystem."""

    scheme = "gs"
    provider = "GCS"


def object_reader(url):
    if url.startswith("gs://"):
        return GCSSnapshots
    if url.startswith("s3://"):
        return S3Snapshots
    raise ValidationError("Expected an S3 or GCS URI")
