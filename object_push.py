"""Publish local snapshots to S3 or GCS under the single-writer rule."""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, replace
from itertools import chain
from pathlib import Path
from uuid import uuid4

from ionbus_utils.file_utils import get_file_hash
from pyarrow import fs

from ionbus_parquet_cache.exceptions import SyncError
from ionbus_parquet_cache.layout_guard import _version
from ionbus_parquet_cache.object_snapshots import (
    _access,
    cache_path,
    object_filesystem,
    object_reader,
)
from ionbus_parquet_cache.snapshot_manifest import local_path, relative_path

_LOG = logging.getLogger(__name__)
_S3_COPY_LIMIT = 5 * 1024**3


@dataclass(frozen=True)
class _Upload:
    key: str
    source: Path | bytes
    size: int
    checksum: str


def _digest(client, key):
    digest = hashlib.blake2b()
    with client.open_input_file(key) as stream:
        while block := stream.read(1 << 20):
            digest.update(block)
    return digest.hexdigest()


def _size(client, key):
    info = client.get_file_info(key)
    if info.type == fs.FileType.NotFound:
        return None
    if not info.is_file:
        raise SyncError(f"Expected an object at {key}")
    return info.size


def _upload(client, item, verify):
    # Closing a failed Arrow stream can commit partial bytes. The final key
    # must only ever receive a complete object, even when replacing latest.
    staged = replace(item, key=f"{item.key}.upload-{uuid4().hex}")
    try:
        _write_staged(client, staged, verify)
        client.copy_file(staged.key, item.key)
    finally:
        try:
            client.delete_file(staged.key)
        except FileNotFoundError:
            pass
        except OSError as exc:
            _LOG.warning(
                "Could not remove temporary object %s: %s", staged.key, exc
            )


def _write_staged(client, item, verify):
    # Object stores infer directories from keys.
    base = getattr(client, "base_fs", client)
    if isinstance(base, fs.LocalFileSystem):
        client.create_dir(item.key.rsplit("/", 1)[0], recursive=True)
    with client.open_output_stream(item.key, compression=None) as output:
        if isinstance(item.source, bytes):
            output.write(item.source)
        else:
            with item.source.open("rb") as stream:
                digest = hashlib.blake2b()
                while block := stream.read(1 << 20):
                    digest.update(block)
                    output.write(block)
                if digest.hexdigest() != item.checksum:
                    raise SyncError(
                        f"Source changed during push: {item.source}"
                    )
    if _size(client, item.key) != item.size or (
        (verify or isinstance(item.source, bytes))
        and _digest(client, item.key) != item.checksum
    ):
        raise SyncError(f"Upload verification failed: {item.key}")


def _inventory(reader):
    """List a dataset once for size checks, layout detection and repair."""
    sizes = {}
    ids = set()
    selector = fs.FileSelector(
        reader.root, recursive=True, allow_not_found=True
    )
    for entry in reader.filesystem.get_file_info(selector):
        parts = tuple(entry.path.removeprefix(reader.root + "/").split("/"))
        version = _version(reader.name, parts, reader.kind == "non-dated")
        if version == 1:
            raise SyncError(f"Convert 1.x dataset {reader.root} first")
        if not entry.is_file:
            sizes[entry.path] = None
            continue
        sizes[entry.path] = entry.size
        if version == 2 and parts[0] == "_meta_data":
            suffix = entry.base_name.removesuffix(".parquet")
            if len(suffix) != 7:
                raise SyncError(f"Unrecognized manifest: {entry.path}")
            ids.add(suffix)
    return sizes, ids


def _listed_size(sizes, key):
    if key in sizes and sizes[key] is None:
        raise SyncError(f"Expected an object at {key}")
    return sizes.get(key)


class ObjectPush:
    """Preflight every dataset and shared source file before the first write."""

    def __init__(self, url, filesystem, *, verify, force):
        self.url = url.rstrip("/")
        self.root = cache_path(url)
        self.factory = object_reader(url)
        self.client = object_filesystem(url, filesystem, False)
        self.verify = verify
        self.force = force
        self.files = {}
        self.manifests = []
        self.pointers = []

    def extra(self, path, relative):
        key = f"{self.root}/{relative_path(relative)}"
        item = _Upload(key, path, path.stat().st_size, get_file_hash(path))
        size = _size(self.client, key)
        if size is not None:
            if (
                size == item.size
                and _digest(self.client, key) == item.checksum
            ):
                return
            if not self.force:
                raise SyncError(f"Different code or YAML file: {key}")
        self.files[key] = item

    def dataset(self, source, name, ids, *, history):
        reader = self.factory(
            self.url, name, source.kind, filesystem=self.client
        )
        sizes, retained = _inventory(reader)
        pinned = reader.latest() if reader._path("latest") in sizes else None
        newest = max(retained, default=None)
        incoming = max(ids)
        if newest and newest > incoming and pinned != newest:
            raise SyncError(
                f"Missing latest or stale pointer at {reader.root}. Retry with {newest} or newer"
            )
        if pinned and pinned > incoming and not (history or self.force):
            raise SyncError(
                f"Destination {name} is newer ({pinned} > {incoming})"
            )
        if pinned and pinned not in ids:
            existing = source._manifest_path(pinned)
            if existing.is_file():
                if _digest(
                    self.client, reader._path(f"_meta_data/{pinned}.parquet")
                ) != get_file_hash(existing):
                    raise SyncError(
                        f"Conflicting manifest for {name} at {pinned}"
                    )
            else:
                reader.open(pinned)
                if incoming > pinned:
                    _LOG.warning(
                        "%s: advancing from %s to %s may supersede local corrections",
                        name,
                        pinned,
                        incoming,
                    )
        refs = {}
        for suffix in ids:
            manifest = source.open(suffix)
            path = source._manifest_path(suffix)
            key = reader._path(f"_meta_data/{suffix}.parquet")
            item = _Upload(
                key, path, path.stat().st_size, get_file_hash(path)
            )
            if _listed_size(sizes, key) is None:
                self.manifests.append(item)
            elif _digest(self.client, key) != item.checksum:
                raise SyncError(
                    f"Conflicting manifest for {name} at {suffix}: {key}"
                )
            for ref in manifest.references():
                relative = ref["path"]
                item = _Upload(
                    reader._path(relative),
                    local_path(source.root, relative),
                    ref["size_bytes"],
                    ref["checksum"],
                )
                if refs.setdefault(relative, item) != item:
                    raise SyncError(
                        f"Conflicting snapshot references to {relative}"
                    )
        repairs = {}
        for relative, item in refs.items():
            size = _listed_size(sizes, item.key)
            if (
                not item.source.is_file()
                or item.source.stat().st_size != item.size
                or (
                    (self.verify or size is None)
                    and get_file_hash(item.source) != item.checksum
                )
            ):
                raise SyncError(f"Size or checksum mismatch: {item.source}")
            if size is not None:
                if size == item.size and (
                    not self.verify
                    or _digest(self.client, item.key) == item.checksum
                ):
                    continue
                if (
                    not self.force
                    or get_file_hash(item.source) != item.checksum
                ):
                    raise SyncError(f"Size or checksum mismatch: {item.key}")
                repairs[relative] = item
            self.files[item.key] = item
        if repairs:
            for suffix in retained:
                for ref in reader.open(suffix).references():
                    item = repairs.get(ref["path"])
                    if item and (item.size, item.checksum) != (
                        ref["size_bytes"],
                        ref["checksum"],
                    ):
                        raise SyncError(
                            f"Replacing {item.key} would invalidate retained snapshot {suffix}"
                        )
        if pinned is None or incoming > pinned:
            data = incoming.encode("ascii")
            self.pointers.append(
                _Upload(
                    reader._path("latest"),
                    data,
                    len(data),
                    hashlib.blake2b(data).hexdigest(),
                )
            )

    def finish(self, dry_run):
        # Publication uses a single CopyObject after staging. Check the
        # entire plan before uploading anything, including on a dry run.
        if self.factory.provider == "S3":
            for item in chain(
                self.files.values(), self.manifests, self.pointers
            ):
                if item.size > _S3_COPY_LIMIT:
                    raise SyncError(
                        f"{item.key} ({item.size} bytes) exceeds the S3 "
                        "single-copy limit of 5 GiB. Use smaller files."
                    )
        selected = []
        for items, verify in (
            (self.files.values(), self.verify),
            (self.manifests, True),
            (self.pointers, True),
        ):
            for item in items:
                relative = item.key[len(self.root) + 1 :]
                selected.append(f"{self.url}/{relative}")
                if dry_run:
                    print(f"WRITE {relative}")
                else:
                    with _access(self.factory.provider, item.key):
                        _upload(self.client, item, verify)
        return selected
