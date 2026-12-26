"""Local retention is determined by complete manifests, not filenames."""

import os
import sys
import time
from dataclasses import replace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.exceptions import (
    SnapshotPublishError,
    ValidationError,
)
from ionbus_parquet_cache.local_cleanup import cleanup, plan_retention
from ionbus_parquet_cache.local_snapshots import LocalSnapshots
from ionbus_parquet_cache.snapshot_manifest import Manifest, file_reference
from ionbus_parquet_cache.tests.test_local_snapshots import (
    FIRST,
    SECOND,
    daily,
)

THIRD = "1H4DW02"


@pytest.fixture
def store(tmp_path):
    store = LocalSnapshots(tmp_path / "prices", "prices", "dated")
    first = daily(store, FIRST)
    store.publish(first, provenance={"source": "first"})
    store.publish(daily(store, SECOND), provenance={"source": "second"})
    store.publish(replace(first, header=dict(first.header, suffix=THIRD)))
    return store


def test_preview_then_apply(store):
    root = store.root
    extra = root / "notes"
    extra.write_text("operator file")
    plan = cleanup(store, keep_last=1, grace_seconds=0)
    assert set(store._ids()) == {FIRST, SECOND, THIRD}
    assert root / "latest" in plan.protected
    assert store._manifest_path(THIRD) in plan.protected
    shared = root / next(store.open(FIRST).references())["path"]
    assert shared in plan.protected
    assert set(plan.removals) == {
        store._manifest_path(FIRST),
        store._manifest_path(SECOND),
        *(root / ref["path"] for ref in store.open(SECOND).references()),
        root / f"_provenance/{FIRST}.json",
    }
    assert cleanup(store, keep_last=1, grace_seconds=0, apply=True) == plan
    assert all(not p.exists() for p in plan.removals)
    assert extra.read_text() == "operator file"
    assert store.latest() == THIRD
    assert store.read_data(store.open()).value.tolist() == [17]


def test_retain_middle_snapshot_and_provenance(store):
    plan = cleanup(store, snapshot=FIRST, grace_seconds=0, apply=True)
    assert store.root / f"_provenance/{SECOND}.json" in plan.protected
    assert store.read_provenance(store.open(SECOND)) == {"source": "second"}
    assert set(store._ids()) == {SECOND, THIRD}


def test_reader_grace_uses_pointer_switch(store):
    old = time.time() - 7200
    os.utime(store._manifest_path(FIRST), (old, old))
    plan = cleanup(store, keep_last=1, grace_seconds=3600, apply=True)
    assert plan.deferred == {FIRST, SECOND}
    assert not plan.removals
    os.utime(store.root / "latest", (old, old))
    assert cleanup(store, keep_last=1, grace_seconds=3600).removals


@pytest.mark.parametrize("suffix", [FIRST, SECOND, THIRD])
def test_corrupt_manifest_aborts_before_removing_anything(store, suffix):
    store._manifest_path(suffix).write_bytes(b"broken")
    with pytest.raises(pa.ArrowInvalid):
        cleanup(store, keep_last=1, grace_seconds=0, apply=True)
    assert set(store._ids()) == {FIRST, SECOND, THIRD}


@pytest.mark.parametrize(
    "selection",
    [{"snapshot": THIRD}, {"snapshot": "1H4DW03"}, {"keep_last": 0}],
)
def test_bad_selection(store, selection):
    with pytest.raises(ValidationError):
        cleanup(store, **selection, grace_seconds=0, apply=True)


def test_stale_pointer(store):
    (store.root / "latest").write_text(FIRST)
    with pytest.raises(SnapshotPublishError):
        cleanup(store, keep_last=1, grace_seconds=0, apply=True)


def test_link_in_retained_path(store):
    path = store.root / next(store.open().references())["path"]
    moved = path.parent.with_name("other")
    path.parent.rename(moved)
    path.parent.symlink_to(moved)
    with pytest.raises(ValidationError, match="Link"):
        plan_retention(store, {SECOND}, grace_seconds=0)


def test_non_dated_shared_file(tmp_path):
    store = LocalSnapshots(tmp_path / "calendar", "calendar", "non-dated")
    table = pa.table({"holiday": [1]})
    store.root.mkdir()
    pq.write_table(table, store.root / "import.parquet")
    for suffix in (FIRST, SECOND, THIRD):
        store.publish(
            Manifest.build(
                name=store.name,
                kind=store.kind,
                suffix=suffix,
                schema=table.schema,
                partitions=pa.schema([]),
                files=[file_reference(store.root, "import.parquet")],
            )
        )
    cleanup(store, snapshot=SECOND, grace_seconds=0, apply=True)
    for suffix in (FIRST, THIRD):
        assert store.dataset(store.open(suffix)).to_table().equals(table)


def test_cli_previews_one_dataset(store, monkeypatch, capsys):
    args = [
        "ionbus-cache",
        "cleanup",
        str(store.root.parent),
        store.name,
        "--snapshot",
        SECOND,
        "--grace-seconds",
        "0",
    ]
    monkeypatch.setattr(sys, "argv", args)
    main()
    assert "Would delete" in capsys.readouterr().out
    assert store._manifest_path(SECOND).exists()
    args.append("--apply")
    main()
    assert not store._manifest_path(SECOND).exists()


def test_cleanup_unknown_dataset(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ionbus-cache",
            "cleanup",
            str(tmp_path),
            "Typo",
            "--keep-last",
            "1",
            "--grace-seconds",
            "0",
            "--apply",
        ],
    )
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    message = capsys.readouterr().err
    assert "Typo" in message and "No current snapshot" in message
    assert "Traceback" not in message
    assert not (tmp_path / "Typo").exists()
