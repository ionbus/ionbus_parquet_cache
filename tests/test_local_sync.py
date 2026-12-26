"""Independent local snapshot transfers and conflict preflight."""

import shutil

import pytest

import ionbus_parquet_cache as ipc
from ionbus_parquet_cache import local_sync
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import SyncError
from ionbus_parquet_cache.local_snapshots import _store
from ionbus_parquet_cache.local_sync import sync_local

NAME = "Daily_prices"
FIRST = "0T4DW00"
LAST = "0T4DW01"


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


def test_pull_and_move_source(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest)
    prices = ipc.DatedParquetDataset.open(dest, NAME)
    assert prices.read_data().Close.tolist() == [100, 101]
    assert prices.read_provenance()["source"] == "example"
    assert ipc.NonDatedParquetDataset.open(
        dest, "calendar"
    ).read_data().Exchange.tolist() == ["Example"]
    assert (dest / "code/source.py").exists() and (
        dest / "yaml/source.yaml"
    ).exists()
    manifest = f"{NAME}/_meta_data/{LAST}.parquet"
    assert (dest / manifest).read_bytes() == (source / manifest).read_bytes()
    assert not (dest / manifest.replace(LAST, FIRST)).exists()
    assert not list(dest.rglob("_upstream.json"))
    assert not (dest / "_sync_sources.json").exists()
    assert sync_local(source, dest) == []
    moved = source.rename(tmp_path / "moved")
    assert sync_local(moved, dest) == []
    assert sync_local(moved, dest, mode="push") == []


def test_push_all_snapshots(source, tmp_path):
    replica = tmp_path / "replica"
    dest = tmp_path / "independent"
    sync_local(source, replica, all_snapshots=True)
    sync_local(replica, dest, mode="push", all_snapshots=True)
    assert not list(dest.rglob("_upstream.json"))
    assert ipc.DatedParquetDataset.open(
        dest, NAME, snapshot=FIRST
    ).read_data().Close.tolist() == [100]


def test_history_never_rolls_pointer_back(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    dataset = ipc.DatedParquetDataset.open(dest, NAME)
    assert dataset.current_suffix == FIRST
    sync_local(source, dest, datasets=[NAME])
    assert dataset.refresh()
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    assert not dataset.refresh()
    assert dataset.current_suffix == LAST
    assert not (dest / "Quotes").exists()


def test_source_file_opt_out(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest, include_code=False, include_yaml=False)
    assert not list(dest.rglob("_upstream.json"))
    assert not (dest / "yaml").exists()
    assert not (dest / "code").exists()


def test_dry_run_and_conflict(source, tmp_path, capsys):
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
    with pytest.raises(SyncError, match="source.py"):
        sync_local(source, dest)
    assert local.read_text() == "local"
    assert not (dest / NAME).exists()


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
    assert ipc.DatedParquetDataset.open(dest, NAME).current_suffix == FIRST
    assert not list(dest.rglob("*.tmp"))
    sync_local(source, dest, datasets=[NAME])
    assert ipc.DatedParquetDataset.open(dest, NAME).current_suffix == LAST


def test_corrupt_data_and_overlapping_roots(source, tmp_path):
    dest = tmp_path / "dest"
    with pytest.raises(SyncError):
        sync_local(source, source / "subcache")
    file = next((source / NAME).glob("Date=*/*.parquet"))
    file.write_bytes(b"x" * file.stat().st_size)
    with pytest.raises(SyncError, match="checksum"):
        sync_local(source, dest)
    assert not dest.exists()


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
    prices = ipc.DatedParquetDataset(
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
    assert len(ipc.DatedParquetDataset.open(dest, NAME).read_data()) == 21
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


@pytest.mark.parametrize("first_pull", [True, False])
def test_retry_after_interrupted_pointer_and_new_snapshot(
    tmp_path, monkeypatch, first_pull
):
    from ionbus_parquet_cache.tests.test_local_snapshots import daily

    source = tmp_path / "source"
    dest = tmp_path / "dest"
    upstream = _store(source, NAME, "dated")
    replica = _store(dest, NAME, "dated")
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
    next_id = "0T4DW02"
    upstream.publish(daily(upstream, next_id))
    before = _files(dest)
    assert pointer in sync_local(source, dest, dry_run=True)
    assert _files(dest) == before
    sync_local(source, dest)
    assert replica.latest() == next_id
    assert sync_local(source, dest) == []


@pytest.mark.parametrize("mode", ["push", "pull"])
def test_yaml_renames_and_local_writes(source, tmp_path, monkeypatch, mode):
    config = tmp_path / "sync.yaml"
    config.write_text("""source_cache: site/market
dest_cache: local
datasets:
  Daily_prices: {dest_name: US_prices}
  calendar: {dest_name: US_calendar}
include_code: false
""")
    dest = tmp_path / "local"
    argv = [
        "local_sync",
        mode,
        "--config",
        str(config),
        "--all-snapshots",
        "--no-yaml",
    ]
    monkeypatch.setattr("sys.argv", argv + ["--dry-run"])
    local_sync.main()
    assert not dest.exists()
    monkeypatch.setattr("sys.argv", argv)
    local_sync.main()
    local_sync.main()
    assert {p.name for p in dest.iterdir()} == {"US_prices", "non-dated"}
    for old, new in [
        (NAME, "US_prices"),
        ("non-dated/calendar", "non-dated/US_calendar"),
    ]:
        assert _files(source / old) == _files(dest / new)
    prices = ipc.DatedParquetDataset.open(dest, "US_prices")
    assert prices.read_data(snapshot=FIRST).Close.tolist() == [100]
    assert prices.read_provenance()["source"] == "example"
    calendar = ipc.NonDatedParquetDataset.open(dest, "US_calendar")
    before = _files(source)
    monkeypatch.setattr(
        "ionbus_parquet_cache.non_dated_dataset.generate_snapshot_suffix",
        lambda: "0T4DW03",
    )
    calendar.import_snapshot(
        next((source / "non-dated").rglob("data.parquet"))
    )
    assert calendar._store.open().header["name"] == "US_calendar"
    assert _files(source) == before


@pytest.mark.parametrize(
    "setting",
    [
        "force: true",
        "delete: true",
        "include_code: 1",
        "datasets: {}",
        "datasets: {prices: {typo: name}}",
    ],
)
def test_yaml_rejects_unsafe_or_ambiguous_settings(tmp_path, setting):
    config = tmp_path / "sync.yaml"
    config.write_text(f"source_cache: src\ndest_cache: dest\n{setting}\n")
    with pytest.raises(SyncError):
        local_sync.load_sync_config(config)


@pytest.mark.parametrize(
    "name", ["other", "../escape", "code", "non-dated", "yaml"]
)
def test_invalid_or_duplicate_destination(source, tmp_path, name):
    dest = tmp_path / "dest"
    with pytest.raises(SyncError):
        sync_local(source, dest, datasets={NAME: "other", "Quotes": name})
    assert not dest.exists()


@pytest.mark.parametrize("mode", ["pull", "push"])
def test_shared_source_conflicts_atomic_preflight(source, tmp_path, mode):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST], mode=mode)
    (source / "code/source.py").write_text("raise Exception('new')")
    (dest / "yaml/source.yaml").write_text("test: edit")
    before = _files(dest)
    with pytest.raises(SyncError) as caught:
        sync_local(source, dest, mode=mode)
    assert "source.yaml" in str(caught.value) and "source.py" in str(
        caught.value
    )
    assert _files(dest) == before
    preview = sync_local(source, dest, mode=mode, force=True, dry_run=True)
    assert _files(dest) == before
    assert sync_local(source, dest, mode=mode, force=True) == preview
    assert (dest / "yaml/source.yaml").read_text() == "test: true"
    assert _files(source / "code") == _files(dest / "code")
    assert ipc.DatedParquetDataset.open(dest, NAME).current_suffix == LAST


@pytest.mark.parametrize("incremental", [True, False])
def test_same_size_manifest_conflict_never_overwritten(
    source, tmp_path, incremental
):
    dest = tmp_path / "dest"
    suffix = FIRST if incremental else LAST
    sync_local(source, dest, datasets=[NAME], snapshots=[suffix])
    path = source / NAME / "_meta_data" / f"{suffix}.parquet"
    data = path.read_bytes()
    path.write_bytes(data[:-1] + b"!")
    before = _files(dest)
    for force in [False, True]:
        with pytest.raises(SyncError, match="Conflicting manifest"):
            sync_local(source, dest, force=force)
        assert _files(dest) == before


def test_newer_destination_requires_force_or_history(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME])
    (source / NAME / "latest").write_text(FIRST)
    before = _files(dest)
    with pytest.raises(SyncError, match="newer"):
        sync_local(source, dest)
    assert _files(dest) == before
    sync_local(source, dest, datasets=[NAME], force=True)
    assert (dest / NAME / "latest").read_text() == LAST
    assert (dest / NAME / "_meta_data" / f"{FIRST}.parquet").exists()


def test_force_can_restore_corrupt_shared_file(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest, all_snapshots=True)
    old_file = next((dest / NAME).glob(f"Date=*/{FIRST}.parquet"))
    expected = old_file.read_bytes()
    old_file.write_bytes(b"x" * len(expected))
    assert sync_local(source, dest, force=True) == []
    assert sync_local(source, dest, force=True, verify=True) == [old_file]
    assert old_file.read_bytes() == expected
    assert sync_local(source, dest, all_snapshots=True, verify=True) == []


def test_force_cannot_break_retained_history(source, tmp_path):
    from dataclasses import replace

    import pyarrow as pa

    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    # Simulate a different upstream history reusing a retained path.
    store = _store(source, NAME, "dated")
    store._manifest_path(FIRST).unlink()
    manifest = store.open()
    rows = manifest.inventory.to_pylist()
    path = store.root / rows[0]["path"]
    path.write_bytes(path.read_bytes() + b"changed")
    rows[0].update(
        size_bytes=path.stat().st_size,
        checksum=local_sync.get_file_hash(path),
    )
    replace(
        manifest,
        inventory=pa.Table.from_pylist(
            rows, schema=manifest.inventory.schema
        ),
    ).write(store._manifest_path(LAST))
    before = _files(dest)
    with pytest.raises(SyncError, match="invalidate retained snapshot"):
        sync_local(source, dest, force=True)
    assert _files(dest) == before


def test_missing_source_pointer_stops_whole_sync(source, tmp_path):
    dest = tmp_path / "dest"
    (source / NAME / "latest").unlink()
    with pytest.raises(SyncError, match="Missing latest"):
        sync_local(source, dest)
    assert not dest.exists()
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    assert (dest / NAME / "latest").read_text() == FIRST


def test_force_rejects_redirected_code_writes(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest, include_code=False)
    (dest / "code").symlink_to(dest / NAME, target_is_directory=True)
    before = _files(dest)
    with pytest.raises(SyncError, match="destination directory"):
        sync_local(source, dest, force=True)
    assert _files(dest) == before


DELETE = {"delete": True, "all_snapshots": True, "grace_seconds": 0}


@pytest.mark.parametrize("mode", ["push", "pull"])
def test_delete_after_publication(source, tmp_path, mode, capsys):
    dest = tmp_path / "dest"
    mapping = {NAME: "renamed"}
    sync_local(source, dest, datasets=mapping, snapshots=[FIRST])
    store = _store(source, NAME, "dated")
    store._manifest_path(FIRST).unlink()
    target = _store(dest, "renamed", "dated")
    sidecar = target.root / f"_provenance/{FIRST}.json"
    assert sidecar.is_file()
    for folder in ("code", "yaml", "other_dataset"):
        path = dest / folder / "local"
        path.parent.mkdir(exist_ok=True)
        path.write_text("keep")
    before = _files(dest)
    options = dict(DELETE, datasets=mapping, mode=mode)
    sync_local(source, dest, dry_run=True, **options)
    assert _files(dest) == before
    output = capsys.readouterr().out
    assert f"DELETE renamed/_meta_data/{FIRST}.parquet" in output
    assert f"DELETE renamed/_provenance/{FIRST}.json" in output
    sync_local(source, dest, **options)
    assert set(target._ids()) == {LAST}
    assert not sidecar.exists()
    assert target.read_data(target.open()).Close.tolist() == [100, 101]
    for folder in ("code", "yaml", "other_dataset"):
        assert (dest / folder / "local").read_text() == "keep"


def test_delete_waits_for_grace_after_switch(source, tmp_path, capsys):
    import os

    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    target = _store(dest, NAME, "dated")
    _store(source, NAME, "dated")._manifest_path(FIRST).unlink()
    pointer = target.root / "latest"
    os.utime(pointer, (1, 1))
    options = dict(DELETE, grace_seconds=3600, datasets=[NAME])
    sync_local(source, dest, dry_run=True, **options)
    assert f"DEFER {NAME} {FIRST}" in capsys.readouterr().out
    sync_local(source, dest, **options)
    assert target.latest() == LAST
    assert set(target._ids()) == {FIRST, LAST}
    os.utime(pointer, (1, 1))
    sync_local(source, dest, **options)
    assert set(target._ids()) == {LAST}


@pytest.mark.parametrize("broken", ["source", "dest"])
def test_delete_preflights_all_history(source, tmp_path, broken):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], all_snapshots=True)
    if broken == "dest":
        _store(source, NAME, "dated")._manifest_path(FIRST).unlink()
    root = source if broken == "source" else dest
    _store(root, NAME, "dated")._manifest_path(FIRST).write_bytes(b"bad")
    before = _files(dest)
    with pytest.raises(SyncError):
        sync_local(
            source, dest, datasets=["Quotes", NAME], force=True, **DELETE
        )
    assert _files(dest) == before


def test_delete_waits_for_all_writes(source, tmp_path, monkeypatch):
    dest = tmp_path / "dest"
    sync_local(source, dest, datasets=[NAME], all_snapshots=True)
    _store(source, NAME, "dated")._manifest_path(FIRST).unlink()
    before = _files(dest)

    def fail(item):
        raise OSError("interrupted")

    monkeypatch.setattr(local_sync._Copy, "copy", fail)
    with pytest.raises(OSError, match="interrupted"):
        sync_local(source, dest, datasets=[NAME, "Quotes"], **DELETE)
    assert _files(dest) == before


@pytest.mark.parametrize(
    "options",
    [
        {"delete": True, "grace_seconds": 0},
        {"delete": True, "snapshots": [FIRST], "grace_seconds": 0},
        {"delete": True, "all_snapshots": True},
        dict(DELETE, grace_seconds=-1),
        {"grace_seconds": 0},
    ],
)
def test_delete_requires_complete_history_and_grace(
    source, tmp_path, options
):
    dest = tmp_path / "dest"
    with pytest.raises(SyncError):
        sync_local(source, dest, **options)
    assert not dest.exists()


def test_delete_unique_data_and_preserve_later_history(tmp_path):
    from ionbus_parquet_cache.tests.test_local_snapshots import daily

    source = tmp_path / "source"
    dest = tmp_path / "dest"
    upstream = _store(source, NAME, "dated")
    replica = _store(dest, NAME, "dated")
    upstream.publish(daily(upstream, LAST))
    replica.publish(daily(replica, FIRST))
    expired = replica.root / next(replica.open().references())["path"]
    for suffix in ("0T4DW02", "0T4DW03"):
        replica.publish(daily(replica, suffix))
    with pytest.raises(SyncError, match="newer"):
        sync_local(source, dest, **DELETE)
    sync_local(source, dest, force=True)
    assert expired.exists()
    sync_local(source, dest, force=True, **DELETE)
    assert not expired.exists()
    assert set(replica._ids()) == {LAST, "0T4DW02", "0T4DW03"}
    assert replica.latest() == "0T4DW03"


def test_delete_rejects_incomplete_listing(source, tmp_path):
    dest = tmp_path / "dest"
    sync_local(source, dest, **DELETE)
    upstream = _store(source, NAME, "dated")
    manifest = upstream._manifest_path(FIRST)
    manifest.rename(manifest.with_name("legacy_" + manifest.name))
    before = _files(dest)
    with pytest.raises(SyncError, match="Unrecognized manifest"):
        sync_local(source, dest, **DELETE)
    assert _files(dest) == before


@pytest.mark.parametrize("mode", ["push", "pull"])
def test_warn_when_advancing_past_local_change(
    source, tmp_path, monkeypatch, caplog, mode
):
    from ionbus_parquet_cache import local_restore

    dest = tmp_path / "dest"
    sync_local(source, dest, all_snapshots=True)
    replica = _store(dest, NAME, "dated")
    upstream = _store(source, NAME, "dated")
    local_id, incoming = "0T4DW02", "0T4DW03"
    ids = iter([local_id, incoming])
    monkeypatch.setattr(
        local_restore, "generate_snapshot_suffix", lambda: next(ids)
    )
    local_restore.republish(replica, "rollback", snapshot=FIRST, apply=True)
    local_restore.republish(upstream, "rollback", snapshot=FIRST, apply=True)
    assert not caplog.records

    for preview in (True, False):
        caplog.clear()
        sync_local(source, dest, mode=mode, dry_run=preview)
        assert len(caplog.records) == 1
        assert all(
            text in caplog.text
            for text in (NAME, local_id, incoming, "local corrections")
        )
        assert replica.latest() == (local_id if preview else incoming)
        assert replica.open(local_id).header["suffix"] == local_id

    caplog.clear()
    assert sync_local(source, dest, mode=mode) == []
    sync_local(source, dest, datasets=[NAME], snapshots=[FIRST])
    assert not caplog.records
