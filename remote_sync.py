"""Stage hosted snapshot objects for the local sync planner."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

from ionbus_parquet_cache.exceptions import SnapshotNotFoundError, SyncError
from ionbus_parquet_cache.http_snapshots import HttpSnapshots
from ionbus_parquet_cache.local_snapshots import LocalSnapshots, _store
from ionbus_parquet_cache.object_snapshots import (
    OBJECT_PREFIXES,
    ObjectSnapshots,
    object_reader,
)


def hosted(source) -> bool:
    return isinstance(source, str) and source.startswith(
        ("http://", "https://", *OBJECT_PREFIXES)
    )


@dataclass
class RemoteSource:
    reader: HttpSnapshots | ObjectSnapshots
    staged: LocalSnapshots

    def manifest(self, suffix: str) -> Path:
        """Keep the original bytes for comparison and publication."""
        path = self.staged._manifest_path(suffix)
        if not path.exists():
            with self.reader._manifest_source(suffix) as stream:
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("xb") as output:
                    shutil.copyfileobj(stream, output, length=1 << 20)
        return path

    def download(self, relative: str, path: Path, size: int) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as output:
            self.reader._download(relative, output, size)


def prepare_remote(
    source,
    staging,
    name,
    *,
    kind,
    snapshots,
    all_snapshots,
    get_client,
    filesystem,
    anonymous,
):
    """Probe only the requested pointer or ID. Never interpret denial as absence."""
    if source.startswith(OBJECT_PREFIXES):
        factory = object_reader(source)
        options = dict(filesystem=filesystem, anonymous=anonymous)
    else:
        factory = HttpSnapshots
        options = dict(get_client=get_client)
    for candidate in ([kind] if kind else ["dated", "non-dated"]):
        reader = factory(source, name, candidate, **options)
        remote = RemoteSource(reader, _store(staging, name, candidate))
        try:
            if snapshots:
                ids = sorted(set(snapshots))
                remote.manifest(ids[0])
            else:
                ids = [reader.latest()]
        except SnapshotNotFoundError:
            if not kind and candidate == "dated":
                continue
            raise
        if all_snapshots:
            ids = sorted(set(ids).union(reader._ids()))
        for suffix in ids:
            remote.manifest(suffix)
        return remote, ids
    raise SyncError(f"No remote dataset selected for {name}")
