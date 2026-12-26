"""Exercise the v2 directory move and its preflight checks."""

import sys

import pyarrow as pa
import pytest

from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.exceptions import (
    SnapshotPublishError,
    ValidationError,
)
from ionbus_parquet_cache.local_rename import rename_dataset
from ionbus_parquet_cache.local_snapshots import LocalSnapshots
from ionbus_parquet_cache.tests.test_local_snapshots import (
    FIRST,
    SECOND,
    daily,
)


@pytest.fixture
def store(tmp_path):
    dataset = LocalSnapshots(tmp_path / "prices", "prices", "dated")
    for suffix in (FIRST, SECOND):
        dataset.publish(daily(dataset, suffix), provenance={"id": suffix})
    return dataset


def test_preview_and_apply(store, monkeypatch, capsys):
    root = store.root
    (root / "notes").write_text("operator")
    original = {
        p.relative_to(root): p.read_bytes()
        for p in root.rglob("*")
        if p.is_file()
    }
    args = ["ionbus-cache", "rename", str(root.parent), store.name, "new"]
    monkeypatch.setattr(sys, "argv", args)
    main()
    assert "Would rename" in capsys.readouterr().out
    dest = root.parent / "new"
    assert not dest.exists()
    args.append("--apply")
    main()
    assert not root.exists()
    assert {
        p.relative_to(dest): p.read_bytes()
        for p in dest.rglob("*")
        if p.is_file()
    } == original


@pytest.mark.parametrize(
    "name",
    ["../escape", "a/b", "cache:prices", "non-dated", "CODE", "yaml", ""],
)
def test_invalid_names(store, name):
    with pytest.raises(ValidationError):
        rename_dataset(store.root.parent, store.name, name, apply=True)
    assert store.latest() == SECOND


@pytest.mark.parametrize("kind", ["empty", "broken-link", "file"])
def test_never_replace_destination(store, kind):
    dst = store.root.parent / "new"
    if kind == "empty":
        dst.mkdir()
    elif kind == "file":
        dst.touch()
    else:
        dst.symlink_to("absent")
    with pytest.raises(FileExistsError):
        rename_dataset(store.root.parent, store.name, "new", apply=True)
    assert store.latest() == SECOND


def test_unreadable_historical_manifest(store):
    store._manifest_path(FIRST).write_bytes(b"broken")
    with pytest.raises(pa.ArrowInvalid):
        rename_dataset(store.root.parent, store.name, "new", apply=True)
    assert store.latest() == SECOND


def test_missing_historical_data(store):
    (store.root / next(store.open(FIRST).references())["path"]).unlink()
    with pytest.raises(ValidationError, match="Missing file"):
        rename_dataset(store.root.parent, store.name, "new", apply=True)
    assert store.latest() == SECOND


def test_stale_pointer(store):
    (store.root / "latest").write_text(FIRST)
    with pytest.raises(SnapshotPublishError, match="Repair latest"):
        rename_dataset(store.root.parent, store.name, "new", apply=True)
    assert store.latest() == FIRST


def test_legacy_dataset(tmp_path):
    metadata = tmp_path / "prices" / "_meta_data"
    metadata.mkdir(parents=True)
    (metadata / f"prices_{FIRST}.pkl.gz").write_bytes(b"legacy")
    with pytest.raises(SnapshotPublishError, match="1.x"):
        rename_dataset(tmp_path, "prices", "new", apply=True)
    assert metadata.exists()
