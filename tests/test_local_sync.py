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
        sync_local(source, dest, datasets=[NAME])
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
    sync_local(
        other, dest, datasets=["Quotes"], include_yaml=False, update_code=True
    )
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


@pytest.mark.parametrize("mode", ["pull", "push"])
def test_daily_sync_only_hashes_new_files(tmp_path, monkeypatch, mode):
    import datetime as dt

    from ionbus_parquet_cache.tests.test_v2_datasets import Prices

    class Daily(Prices):
        def available_dates(self):
            return dt.date(2024, 1, 1), dt.date(2024, 1, 21)

    ids = iter([FIRST, LAST])
    monkeypatch.setattr(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    src, dest = tmp_path / "source", tmp_path / "dest"
    prices = v2.DatedParquetDataset(
        cache_dir=src, name=NAME, date_partition="day"
    )
    prices.update(Daily(prices), end_date="2024-01-20")
    sync_local(src, dest, mode=mode)
    existing = {src / NAME / f.path for f in prices._metadata.files}
    assert len(existing) == 20
    prices.update(Daily(prices))
    (new,) = {src / NAME / f.path for f in prices._metadata.files} - existing
    hashed = []
    original = local_sync.get_file_hash

    def observe(path):
        hashed.append(path)
        return original(path)

    monkeypatch.setattr(local_sync, "get_file_hash", observe)
    sync_local(src, dest, mode=mode)
    copies = {dest / path.relative_to(src) for path in existing}
    assert not (existing | copies).intersection(hashed)
    assert new in hashed
    assert len(v2.DatedParquetDataset.open(dest, NAME).read_data()) == 21
    hashed.clear()
    assert sync_local(src, dest, mode=mode) == []
    assert hashed == []
    assert sync_local(src, dest, mode=mode, verify=True) == []
    assert (existing | copies).issubset(hashed)


def test_sync_trusts_matching_file_without_prior_manifest(source, tmp_path):
    dest = tmp_path / "dest"
    data = next((source / NAME).glob("Date=*/*.parquet"))
    local = dest / data.relative_to(source)
    local.parent.mkdir(parents=True)
    local.write_bytes(b"x" * data.stat().st_size)
    assert local not in sync_local(source, dest, mode="push", datasets=[NAME])
    with pytest.raises(SyncError, match="checksum"):
        sync_local(source, dest, mode="push", datasets=[NAME], verify=True)


@pytest.mark.parametrize("independent", [False, True])
def test_protect_shared_source_files(
    source, tmp_path, caplog, monkeypatch, independent
):
    dest = tmp_path / "replica"
    if independent:
        sync_local(source, dest, datasets=["calendar"], independent=True)
    else:
        sync_local(source, dest, datasets=["Quotes"])
        take_ownership(dest, "Quotes")
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    shared = ["code/source.py", "yaml/source.yaml"]
    old = {path: (dest / path).read_bytes() for path in shared}
    for path in shared:
        (source / path).write_text("upstream")
    tracking = dest / "_sync_sources.json"
    before = tracking.read_bytes()
    sync_local(source, dest, datasets=[NAME])
    assert v2.DatedParquetDataset.open(dest, NAME).current_suffix == LAST
    assert tracking.read_bytes() == before
    for path in shared:
        assert (dest / path).read_bytes() == old[path]
        assert path in caplog.text
    assert "--update-code" in caplog.text
    preview = sync_local(
        source, dest, datasets=[NAME], update_code=True, dry_run=True
    )
    assert all(dest / path in preview for path in shared)
    assert tracking.read_bytes() == before
    monkeypatch.setattr(
        "sys.argv",
        [
            "local_sync",
            "pull",
            str(source),
            str(dest),
            "--dataset",
            NAME,
            "--update-code",
        ],
    )
    local_sync.main()
    for path in shared:
        assert (dest / path).read_text() == "upstream"
    (dest / shared[0]).write_text("local edit")
    for path in shared:
        (source / path).write_text("next upstream")
    sync_local(
        source, dest, datasets=[NAME], update_code=True, include_yaml=False
    )
    assert (dest / shared[0]).read_text() == "local edit"
    assert (dest / shared[1]).read_text() == "upstream"


@pytest.mark.parametrize("first_pull", [True, False])
def test_retry_after_interrupted_pointer_and_new_snapshot(
    tmp_path, monkeypatch, first_pull
):
    from ionbus_parquet_cache.tests.test_local_snapshots import daily

    source = tmp_path / "source"
    dest = tmp_path / "dest"
    upstream = v2._store(source, NAME, "dated")
    replica = v2._store(dest, NAME, "dated")
    if not first_pull:
        upstream.publish(daily(upstream, FIRST))
        sync_local(source, dest)
    upstream.publish(daily(upstream, LAST))

    def interrupt(store, suffix):
        raise OSError("interrupted before latest")

    with monkeypatch.context() as patch:
        patch.setattr(local_sync.LocalSnapshots, "_set_latest", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            sync_local(source, dest)
    assert replica._manifest_path(LAST).exists()
    pointer = replica.root / "latest"
    if first_pull:
        assert not pointer.exists()
    else:
        assert replica.latest() == FIRST
    next_id = "1H4DW02"
    upstream.publish(daily(upstream, next_id))
    other = tmp_path / "other"
    shutil.copytree(source, other)
    before = _files(dest)
    with pytest.raises(SyncError, match="another source"):
        sync_local(other, dest)
    assert pointer in sync_local(source, dest, dry_run=True)
    assert _files(dest) == before
    sync_local(source, dest)
    assert replica.latest() == next_id
    assert replica.upstream()["root"] == str(source.resolve())
    assert sync_local(source, dest) == []


def test_replica_repair_preserves_ownership_and_checks_integrity(
    source, tmp_path
):
    dest = tmp_path / "replica"
    sync_local(source, dest, datasets=[NAME], all_snapshots=True)
    replica = v2._store(dest, NAME, "dated")
    owner = replica.root / "_upstream.json"
    original = owner.read_bytes()
    pointer = replica.root / "latest"
    pointer.unlink()
    owner.write_text("{")
    with pytest.raises(ValidationError):
        replica.repair_latest()
    assert not pointer.exists()
    owner.write_bytes(original)
    assert replica.repair_latest() == LAST
    assert owner.read_bytes() == original
    with pytest.raises(SnapshotPublishError, match="replica"):
        replica.check_writer()
    pointer.write_text(FIRST)
    data = replica.root / replica.open(LAST).inventory["path"][0].as_py()
    data.write_bytes(b"x" * data.stat().st_size)
    with pytest.raises(ValidationError, match="checksum"):
        replica.repair_latest()
    assert replica.latest() == FIRST
    assert owner.read_bytes() == original


def test_whole_pull_skips_owned_datasets(source, tmp_path, caplog):
    dest = tmp_path / "replica"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    sync_local(source, dest, datasets=["calendar", "Quotes"])
    take_ownership(dest, "calendar", "non-dated")
    take_ownership(dest, "Quotes")
    before = _files(dest)
    preview = sync_local(source, dest, dry_run=True)
    assert _files(dest) == before
    assert "locally owned" in caplog.text
    assert "calendar" in caplog.text and "Quotes" in caplog.text
    assert sync_local(source, dest) == preview
    assert v2.DatedParquetDataset.open(dest, NAME).current_suffix == LAST
    after = _files(dest)
    assert {p: data for p, data in after.items() if p.parts[0] != NAME} == {
        p: data for p, data in before.items() if p.parts[0] != NAME
    }
    with pytest.raises(SyncError, match="locally owned"):
        sync_local(source, dest, datasets=["calendar"])
    take_ownership(dest, NAME)
    (source / "code/new.py").write_text("new")
    assert sync_local(source, dest) == []
    assert not (dest / "code/new.py").exists()


@pytest.mark.parametrize(
    "name,kind", [(NAME, "dated"), ("calendar", "non-dated")]
)
def test_downstream_skips_incomplete_pull(
    source, tmp_path, caplog, name, kind
):
    middle = tmp_path / "middle"
    dest = tmp_path / "dest"
    sync_local(source, middle, datasets=["Quotes"])
    store = v2._store(middle, name, kind)
    store.root.mkdir(parents=True)
    (store.root / "_upstream.json").write_bytes(
        local_sync.snapshot_json.dumps(
            {"root": str(source.resolve()), "name": name, "kind": kind}
        )
    )
    sync_local(middle, dest)
    assert "incomplete pull" in caplog.text.lower()
    assert name in caplog.text
    assert not v2._store(dest, name, kind).root.exists()
    assert v2.DatedParquetDataset.open(dest, "Quotes").current_suffix == FIRST
    before = _files(dest)
    with pytest.raises(SyncError, match=f"Incomplete pull.*{name}"):
        sync_local(middle, dest, datasets=[name])
    assert _files(dest) == before
    sync_local(source, middle, datasets=[name])
    sync_local(middle, dest)
    assert v2._store(dest, name, kind).latest() == store.latest()


def test_selective_relocation_reports_all_blockers(
    source, tmp_path, monkeypatch
):
    dest = tmp_path / "replica"
    sync_local(source, dest)
    moved = source.rename(tmp_path / "moved")
    (moved / "non-dated/calendar").rename(tmp_path / "retired")
    (moved / "Quotes/latest").write_text("invalid")
    before = _files(dest)
    with pytest.raises(SyncError) as caught:
        local_sync.relocate_source(dest, source, moved)
    assert "calendar" in str(caught.value) and "Quotes" in str(caught.value)
    assert before == _files(dest)
    with pytest.raises(SyncError, match="typo"):
        local_sync.relocate_source(
            dest, source, moved, datasets=[NAME, "typo"]
        )
    assert before == _files(dest)
    paths = local_sync.relocate_source(
        dest, source, moved, datasets=[NAME], dry_run=True
    )
    assert before == _files(dest)
    monkeypatch.setattr(
        "sys.argv",
        [
            "local_sync",
            "relocate-source",
            str(dest),
            str(source),
            str(moved),
            "--dataset",
            NAME,
        ],
    )
    local_sync.main()
    after = _files(dest)
    assert {dest / p for p in before if before[p] != after[p]} == set(paths)
    assert v2._store(dest, NAME, "dated").upstream()["root"] == str(
        moved.resolve()
    )
    for name, kind in [("calendar", "non-dated"), ("Quotes", "dated")]:
        assert v2._store(dest, name, kind).upstream()["root"] == str(
            source.resolve()
        )
    assert sync_local(moved, dest, datasets=[NAME]) == []
