"""Local RC1 import and pointer recovery commands."""

import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ionbus_parquet_cache as ipc
from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.local_snapshots import _store
from ionbus_parquet_cache.tests.test_local_snapshots import (
    FIRST,
    SECOND,
    daily,
)


@pytest.fixture
def cache(tmp_path, monkeypatch):
    root = tmp_path / "cache"
    root.mkdir()
    ids = iter([FIRST, SECOND, "1H4DW02"])
    monkeypatch.setattr(
        "ionbus_parquet_cache.non_dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    return root


def run_import(monkeypatch, cache, source, *args):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ionbus-cache",
            "import",
            str(cache),
            "calendar",
            str(source),
            *args,
        ],
    )
    return main()


def run_repair(monkeypatch, cache, *args):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ionbus-cache",
            "repair",
            str(cache),
            "calendar",
            "--rebuild-latest",
            *args,
        ],
    )
    main()


@pytest.mark.parametrize("directory", [False, True])
def test_import_preview_and_publish(cache, monkeypatch, directory):
    root = cache.parent
    data = root / (
        "input/year=2024/sample.parquet" if directory else "sample.parquet"
    )
    data.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"x": [1, 2]}), data)
    source = root / "input" if directory else data
    info = root / "info.yaml"
    info.write_text("notes: Calendar\nannotations: {origin: exchange}\n")
    provenance = root / "provenance.yaml"
    provenance.write_text('flags: {1: numeric, "1": string}\n')
    args = ["--info-file", str(info), "--provenance-file", str(provenance)]
    assert run_import(monkeypatch, cache, source, "--dry-run", *args) == 0
    assert not list(cache.iterdir())
    assert run_import(monkeypatch, cache, source, *args) == 0
    d = ipc.NonDatedParquetDataset.open(cache, "calendar")
    assert d.current_suffix == SECOND
    assert d.get_notes() == "Calendar"
    assert d.read_provenance()["flags"] == {1: "numeric", "1": "string"}
    assert d.read_data().x.tolist() == [1, 2]
    if directory:
        assert d.read_data().year.tolist() == [2024, 2024]
    assert run_import(monkeypatch, cache, source) == 0
    assert d.refresh()
    assert d.get_annotations() == {"origin": "exchange"}
    assert d.read_provenance() == {}
    assert not list(cache.rglob("*.pkl.gz"))


def test_import_checks_every_footer(cache, monkeypatch):
    source = cache.parent / "input"
    source.mkdir()
    pq.write_table(pa.table({"x": [1]}), source / "a.parquet")
    (source / "z.parquet").write_bytes(b"broken")
    assert run_import(monkeypatch, cache, source, "--dry-run") == 1
    assert not list(cache.iterdir())
    assert run_import(monkeypatch, cache, source) == 1
    assert not list(cache.rglob("latest"))


def test_manifest_is_never_import_data(cache, monkeypatch):
    source = cache.parent / "input"
    metadata = source / "_meta_data"
    metadata.mkdir(parents=True)
    path = metadata / f"{FIRST}.parquet"
    pq.write_table(pa.table({"x": [1]}), path)
    assert run_import(monkeypatch, cache, path) == 1
    assert run_import(monkeypatch, cache, metadata) == 1
    pq.write_table(pa.table({"x": [2]}), source / "data.parquet")
    assert run_import(monkeypatch, cache, source) == 0
    assert ipc.NonDatedParquetDataset.open(
        cache, "calendar"
    ).read_data().x.tolist() == [2]


def test_legacy_non_dated_guard(cache, monkeypatch):
    folder = cache / "non-dated/calendar"
    folder.mkdir(parents=True)
    path = folder / f"calendar_{FIRST}.parquet"
    pq.write_table(pa.table({"x": [1]}), path)
    assert run_import(monkeypatch, cache, path) == 1
    with pytest.raises(SystemExit) as exc:
        run_repair(monkeypatch, cache, "--non-dated")
    assert exc.value.code == 2
    assert list(folder.iterdir()) == [path]


@pytest.mark.parametrize("damage", ["missing", "malformed", "stale"])
def test_repair_dated(cache, monkeypatch, damage):
    store = _store(cache, "calendar", "dated")
    store.publish(daily(store, FIRST))
    store.publish(daily(store, SECOND), provenance={"id": SECOND})
    pointer = store.root / "latest"
    if damage == "missing":
        pointer.unlink()
    else:
        pointer.write_text("broken" if damage == "malformed" else FIRST)
    before = pointer.read_bytes() if pointer.exists() else None
    run_repair(monkeypatch, cache, "--dry-run")
    assert (pointer.read_bytes() if pointer.exists() else None) == before
    run_repair(monkeypatch, cache)
    assert store.latest() == SECOND

    def fail(*args):
        pytest.fail("healthy pointer should not be replaced")

    monkeypatch.setattr(type(store), "_set_latest", fail)
    run_repair(monkeypatch, cache)


@pytest.mark.parametrize("part", ["data", "provenance", "manifest"])
def test_bad_newest_snapshot_never_falls_back(cache, monkeypatch, part):
    store = _store(cache, "calendar", "dated")
    store.publish(daily(store, FIRST))
    newest = store.publish(daily(store, SECOND), provenance={"id": SECOND})
    pointer = store.root / "latest"
    pointer.write_text(FIRST)
    target = {
        "data": store.root / next(newest.references())["path"],
        "provenance": store.root / newest.header["provenance"]["path"],
        "manifest": store._manifest_path(SECOND),
    }[part]
    target.write_bytes(b"x" * target.stat().st_size)
    with pytest.raises(SystemExit) as exc:
        run_repair(monkeypatch, cache)
    assert exc.value.code == 2
    assert store.latest() == FIRST


def test_non_dated_repair_allows_next_import(cache, monkeypatch):
    source = cache.parent / "sample.parquet"
    pq.write_table(pa.table({"x": [1]}), source)
    assert run_import(monkeypatch, cache, source) == 0
    pointer = cache / "non-dated/calendar/latest"
    pointer.unlink()
    assert run_import(monkeypatch, cache, source) == 1
    run_repair(monkeypatch, cache, "--non-dated")
    assert pointer.read_text() == FIRST
    assert run_import(monkeypatch, cache, source) == 0
    assert pointer.read_text() == SECOND


def test_invalid_yaml_returns_error_without_writing(cache, monkeypatch):
    source = cache.parent / "sample.parquet"
    pq.write_table(pa.table({"x": [1]}), source)
    info = cache.parent / "info.yaml"
    info.write_text("notes: [")
    assert (
        run_import(monkeypatch, cache, source, "--info-file", str(info)) == 1
    )
    assert not list(cache.iterdir())
