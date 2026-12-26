"""Local replica ownership and snapshot transfer tests."""

import shutil
from pathlib import Path

import pytest

from ionbus_parquet_cache import local_sync, v2
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import (
    SnapshotPublishError,
    SyncError,
    ValidationError,
)
from ionbus_parquet_cache.local_sync import sync_local, take_ownership

NAME = "Daily_prices"
FIRST = "1H4DW00"
LAST = "1H4DW01"


@pytest.fixture
def source(tmp_path):
    site = tmp_path / "site"
    build_reference_cache(site)
    cache = site / "market"
    for directory in ("yaml", "code"):
        (cache / directory).mkdir()
    (cache / "code/source.py").write_text(
        "raise RuntimeError('must never run')"
    )
    (cache / "yaml/source.yaml").write_text("test: true")
    return cache


def test_pull_and_takeover(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest)
    prices = v2.DatedParquetDataset.open(dest, NAME)
    assert prices.read_data().Close.tolist() == [100, 101]
    assert prices.read_provenance()["source"] == "example"
    assert v2.NonDatedParquetDataset.open(
        dest, "calendar"
    ).read_data().Exchange.tolist() == ["Example"]
    assert (dest / "code/source.py").exists() and (
        dest / "yaml/source.yaml"
    ).exists()
    manifest = f"{NAME}/_meta_data/{NAME}_{LAST}.parquet"
    assert (dest / manifest).read_bytes() == (source / manifest).read_bytes()
    assert not (dest / manifest.replace(LAST, FIRST)).exists()
    with pytest.raises(SnapshotPublishError):
        prices.create_source_from_metadata()
    with pytest.raises(SnapshotPublishError):
        prices.update(None)
    assert sync_local(source, dest) == []
    other = tmp_path / "other"
    shutil.copytree(source, other)
    with pytest.raises(SyncError):
        sync_local(other, dest)
    with pytest.raises(SyncError):
        sync_local(source, dest, mode="push")
    take_ownership(dest, NAME)
    assert not (dest / NAME / "_upstream.json").exists()
    with pytest.raises(SyncError, match="locally owned"):
        sync_local(source, dest)
    assert (dest / "Quotes/_upstream.json").exists()


def test_push_does_not_propagate_ownership(source, tmp_path):
    replica = tmp_path / "replica"
    dest = tmp_path / "independent"
    sync_local(source, replica, all_snapshots=True)
    sync_local(replica, dest, mode="push", all_snapshots=True)
    assert not list(dest.rglob("_upstream.json"))
    assert v2.DatedParquetDataset.open(
        dest, NAME, snapshot=FIRST
    ).read_data().Close.tolist() == [100]


def test_history_never_rolls_pointer_back(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    dataset = v2.DatedParquetDataset.open(dest, NAME)
    assert dataset.current_suffix == FIRST
    sync_local(source, dest, datasets=[NAME])
    assert dataset.refresh()
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    assert not dataset.refresh()
    assert dataset.current_suffix == LAST
    assert not (dest / "Quotes").exists()


def test_independent_and_opt_out(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(
        source, dest, independent=True, include_code=False, include_yaml=False
    )
    assert not list(dest.rglob("_upstream.json"))
    assert not (dest / "yaml").exists()
    assert not (dest / "code").exists()
    with pytest.raises(SyncError):
        sync_local(source, dest, independent=True)


def test_dry_run_and_conflict(source, tmp_path, capsys, caplog):
    dest = tmp_path / "dest"
    sync_local(source, dest, dry_run=True)
    assert not dest.exists()
    preview = capsys.readouterr().out
    assert (
        "annotations" in preview
        and "as_of" in preview
        and "source.py" in preview
    )
    (dest / "code").mkdir(parents=True)
    local = dest / "code/source.py"
    local.write_text("local")
    sync_local(source, dest)
    assert local.read_text() == "local"
    assert "source.py" in caplog.text
    assert (dest / NAME / "latest").exists()


def test_bad_owner_fails_closed(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest)
    path = dest / NAME / "_upstream.json"
    path.write_text("{")
    with pytest.raises(ValidationError):
        sync_local(source, dest)
    with pytest.raises(ValidationError):
        take_ownership(dest, NAME)
    assert path.exists()


def test_interrupt_and_retry(source, tmp_path, monkeypatch):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    copy = shutil.copyfile

    def interrupt(src, target):
        if src.parent.name == "_meta_data":
            raise OSError("interrupted")
        return copy(src, target)

    with monkeypatch.context() as patch:
        patch.setattr(shutil, "copyfile", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            sync_local(source, dest, datasets=[NAME])
    assert v2.DatedParquetDataset.open(dest, NAME).current_suffix == FIRST
    assert not list(dest.rglob("*.tmp"))
    sync_local(source, dest, datasets=[NAME])
    assert v2.DatedParquetDataset.open(dest, NAME).current_suffix == LAST


def test_corrupt_data_and_overlapping_roots(source, tmp_path):
    dest = tmp_path / "dest"
    with pytest.raises(SyncError):
        sync_local(source, source / "subcache")
    file = next((source / NAME).glob("Date=*/*.parquet"))
    file.write_bytes(b"x" * file.stat().st_size)
    with pytest.raises(SyncError, match="checksum"):
        sync_local(source, dest)
    assert not dest.exists()


@pytest.mark.parametrize("relative", ["yaml/source.yaml", "code/source.py"])
@pytest.mark.parametrize("edited", [True, False])
def test_sync_source_changes(source, tmp_path, caplog, relative, edited):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    local = dest / relative
    if edited:
        local.write_text("mine")
    original = local.read_bytes()
    (source / relative).write_text("upstream")
    record = dest / "_sync_sources.json"
    before = record.read_bytes()
    preview = sync_local(source, dest, datasets=[NAME], dry_run=True)
    assert (local in preview) == (not edited)
    assert local.read_bytes() == original
    assert record.read_bytes() == before
    caplog.clear()
    assert sync_local(source, dest, datasets=[NAME]) == preview
    assert v2.DatedParquetDataset.open(dest, NAME).current_suffix == LAST
    assert (relative in caplog.text) == edited
    assert local.read_text() == ("mine" if edited else "upstream")
    assert sync_local(source, dest, datasets=[NAME]) == []


def test_source_opt_out_preserves_tracking(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest)
    (source / "yaml/source.yaml").write_text("changed")
    assert sync_local(source, dest, include_yaml=False) == []
    sync_local(source, dest)
    assert (dest / "yaml/source.yaml").read_text() == "changed"


@pytest.mark.parametrize("corrupt_source", [True, False])
def test_identical_manifest_skips_data_hashes(
    source, tmp_path, monkeypatch, corrupt_source
):
    dest = tmp_path / "dest"
    sync_local(source, dest, all_snapshots=True)
    hashed = []
    original = local_sync.get_file_hash

    def observe(path):
        if path.suffix == ".parquet" and path.parent.name != "_meta_data":
            hashed.append(path)
        return original(path)

    monkeypatch.setattr(local_sync, "get_file_hash", observe)
    assert sync_local(source, dest, all_snapshots=True) == []
    assert hashed == []
    assert sync_local(source, dest, all_snapshots=True, verify=True) == []
    data = next((source / NAME).glob("Date=*/*.parquet"))
    copy = dest / data.relative_to(source)
    assert data in hashed and copy in hashed
    bad = data if corrupt_source else copy
    bad.write_bytes(b"x" * bad.stat().st_size)
    assert sync_local(source, dest, all_snapshots=True) == []
    with pytest.raises(SyncError, match="checksum"):
        sync_local(source, dest, all_snapshots=True, verify=True)
    bad.write_bytes(b"short")
    with pytest.raises(SyncError, match="Size"):
        sync_local(source, dest, all_snapshots=True)


def test_missing_data_with_identical_manifest(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest)
    missing = next((dest / NAME).glob("Date=*/*.parquet"))
    expected = missing.read_bytes()
    missing.unlink()
    assert sync_local(source, dest) == [missing]
    assert missing.read_bytes() == expected


def _files(root):
    return {
        p.relative_to(root): p.read_bytes()
        for p in root.rglob("*")
        if p.is_file()
    }


def test_relocate_cache_and_sources(
    source, tmp_path, monkeypatch, capsys, caplog
):
    dest = tmp_path / "replica"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    sync_local(source, dest, datasets=["calendar"])
    (dest / "code/source.py").write_text("local edit")
    moved = source.rename(tmp_path / "moved")
    (moved / "yaml/source.yaml").write_text("new yaml")
    (moved / "code/source.py").write_text("upstream edit")
    before = _files(dest)
    with pytest.raises(SyncError, match="another source"):
        sync_local(moved, dest, datasets=[NAME])
    argv = [
        "local_sync",
        "relocate-source",
        str(dest),
        str(source),
        str(moved),
    ]
    monkeypatch.setattr("sys.argv", argv + ["--dry-run"])
    local_sync.main()
    output = capsys.readouterr().out
    assert FIRST in output and "calendar" in output
    assert _files(dest) == before
    monkeypatch.setattr("sys.argv", argv)
    local_sync.main()
    after = _files(dest)
    assert after.keys() == before.keys()
    assert {str(p) for p in before if before[p] != after[p]} == {
        "_sync_sources.json",
        f"{NAME}/_upstream.json",
        "non-dated/calendar/_upstream.json",
    }
    prices = v2.DatedParquetDataset.open(dest, NAME)
    assert prices.current_suffix == FIRST
    with pytest.raises(SnapshotPublishError, match="replica"):
        prices.update(None)
    sync_local(moved, dest, datasets=[NAME, "calendar"])
    assert prices.refresh() and prices.current_suffix == LAST
    assert (dest / "yaml/source.yaml").read_text() == "new yaml"
    assert (dest / "code/source.py").read_text() == "local edit"
    assert "source.py" in caplog.text


@pytest.mark.parametrize(
    "reason", ["missing", "disjoint", "conflict", "invalid_record"]
)
def test_relocation_validates_before_writing(source, tmp_path, reason):
    dest = tmp_path / "replica"
    sync_local(source, dest, all_snapshots=True)
    new = tmp_path / "new"
    shutil.copytree(source, new)
    if reason == "missing":
        (new / "non-dated/calendar").rename(new / "other")
    elif reason == "disjoint":
        (dest / NAME / "_meta_data" / f"{NAME}_{FIRST}.parquet").unlink()
        (new / NAME / "_meta_data" / f"{NAME}_{LAST}.parquet").unlink()
        (new / NAME / "latest").write_text(FIRST)
    elif reason == "conflict":
        # The latest snapshot still matches, but an older shared ID diverged.
        (new / NAME / "_meta_data" / f"{NAME}_{FIRST}.parquet").write_bytes(
            b"changed"
        )
    else:
        (dest / "_sync_sources.json").write_text("{")
    before = _files(dest)
    with pytest.raises(SyncError):
        local_sync.relocate_source(dest, source, new)
    assert _files(dest) == before


def test_relocation_only_changes_matching_replicas(source, tmp_path):
    dest = tmp_path / "replica"
    other = tmp_path / "other"
    shutil.copytree(source, other)
    sync_local(source, dest, datasets=[NAME], include_code=False)
    sync_local(other, dest, datasets=["Quotes"], include_yaml=False)
    sync_local(other, dest, datasets=["calendar"], independent=True)
    before = _files(dest)
    moved = source.rename(tmp_path / "moved")
    paths = local_sync.relocate_source(dest, source, moved)
    assert set(paths) == {
        dest / NAME / "_upstream.json",
        dest / "_sync_sources.json",
    }
    assert (
        _files(dest)[Path("Quotes/_upstream.json")]
        == before[Path("Quotes/_upstream.json")]
    )
    assert not (dest / "non-dated/calendar/_upstream.json").exists()
    (other / "code/source.py").write_text("from other")
    sync_local(other, dest, datasets=["Quotes"], include_yaml=False)
    assert (dest / "code/source.py").read_text() == "from other"
    with pytest.raises(SyncError, match="No replicas"):
        local_sync.relocate_source(dest, source, moved)


def test_relocation_rejects_overlap_and_cycle(source, tmp_path):
    dest = tmp_path / "replica"
    child = tmp_path / "child"
    sync_local(source, dest)
    sync_local(dest, child)
    before = _files(dest)
    for new in [dest, dest / NAME, source, child]:
        with pytest.raises(SyncError):
            local_sync.relocate_source(dest, source, new)
    assert _files(dest) == before


def test_interrupted_relocation_resumes(source, tmp_path, monkeypatch):
    dest = tmp_path / "replica"
    sync_local(source, dest)
    moved = source.rename(tmp_path / "moved")
    replace = local_sync.os.replace

    def interrupt(path, target):
        if target == dest / "non-dated/calendar/_upstream.json":
            raise OSError("interrupted")
        replace(path, target)

    with monkeypatch.context() as patch:
        patch.setattr(local_sync.os, "replace", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            local_sync.relocate_source(dest, source, moved)
    assert not list(dest.rglob("*.tmp"))
    assert local_sync.relocate_source(dest, source, moved) == [
        dest / "non-dated/calendar/_upstream.json"
    ]
    assert sync_local(moved, dest) == []
