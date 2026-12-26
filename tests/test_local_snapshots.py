"""RC1 format, local publication, and interrupted-write recovery."""

import datetime as dt
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ionbus_parquet_cache import snapshot_json
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    SnapshotPublishError,
    ValidationError,
)
from ionbus_parquet_cache.local_snapshots import LocalSnapshots
from ionbus_parquet_cache.snapshot_manifest import (
    Manifest,
    file_reference,
    normalize_date,
    relative_path,
)

DAY = dt.date(2024, 1, 2)
FIRST = "1H4DW00"
SECOND = "1H4DW01"


def test_json_round_trip():
    obj = {
        1: "int",
        "1": "str",
        "$date": "literal",
        "when": [
            DAY,
            dt.datetime(2024, 1, 2),
            dt.datetime.now(dt.timezone.utc),
            None,
            True,
        ],
    }
    assert snapshot_json.loads(snapshot_json.dumps(obj)) == obj
    assert snapshot_json.dumps({"d": DAY}) == b'{"d":{"$date":"2024-01-02"}}'


@pytest.mark.parametrize(
    "value",
    [set(), (1,), b"bytes", float("nan"), {True: 2}, {None: 3}, {DAY: False}],
)
def test_unsupported_json_value(value):
    with pytest.raises(ValidationError, match="notes"):
        snapshot_json.dumps({"notes": value})


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a":1,"a":2}',
        b'{"$other":6}',
        b'{"$map":[[true,1]]}',
        b'{"$map":[[1,2],[1,3]]}',
        b'{"$date":"xyz"}',
        b'{"$datetime":"2020-01-01"}',
        b'{"$date":"2024-01-01","other":2}',
        b"1e400",
        b"NaN",
        b"Infinity",
    ],
)
def test_invalid_json(raw):
    with pytest.raises(ValidationError):
        snapshot_json.loads(raw)


@pytest.mark.parametrize(
    "path",
    [
        "",
        "../a",
        "./a",
        "a//b",
        "/root",
        "C:/a",
        "x/D:foo",
        "a\\b",
        "https://site",
    ],
)
def test_invalid_path(path):
    with pytest.raises(ValidationError):
        relative_path(path)


@pytest.fixture
def store(tmp_path):
    return LocalSnapshots(
        tmp_path / "market=US" / "prices", "prices", "dated"
    )


def daily(store, suffix=FIRST, **kwargs):
    path = f"Date={DAY}/{suffix}.parquet"
    target = store.root / path
    target.parent.mkdir(exist_ok=True, parents=True)
    table = pa.table({"Date": [DAY], "settle": [DAY], "value": [17]})
    table = table.replace_schema_metadata({b"arbitrary": b"\xff"})
    pq.write_table(table.drop(["Date"]), target)
    row = dict(
        file_reference(store.root, path),
        partition_values={"Date": DAY.isoformat()},
    )
    return Manifest.build(
        kind="dated",
        name=store.name,
        suffix=suffix,
        schema=table.schema,
        partitions=pa.schema([("Date", pa.string())]),
        files=[row],
        date_col="Date",
        date_partition="day",
        cache_start_date=DAY,
        cache_end_date=DAY,
        **kwargs,
    )


def test_read_without_listing_and_lazy_provenance(store, monkeypatch):
    original = daily(store, yaml_config={"flags": {1: "exchange"}})
    provenance = {"as_of": DAY, "nested": {"$map": [1, "A"]}}
    store.publish(original, provenance=provenance)
    monkeypatch.setattr(
        Path, "iterdir", lambda _: pytest.fail("directory listing")
    )
    loaded = store.open()
    assert loaded.schema.equals(original.schema, check_metadata=True)
    assert loaded.header["yaml_config"]["flags"] == {1: "exchange"}
    assert loaded.inventory.equals(original.inventory)
    assert store.read_provenance(loaded) == provenance
    (store.root / loaded.header["provenance"]["path"]).write_bytes(b"{}")
    assert store.dataset(loaded).to_table()["Date"].to_pylist() == [DAY]
    frame = store.read_data(loaded)
    assert frame.Date.dt.day.tolist() == [2]
    assert frame.settle.dtype == frame.Date.dtype
    assert (
        type(store.read_data(loaded, date_mode="python").settle.iloc[0])
        is dt.date
    )
    with pytest.raises(ValidationError, match="checksum"):
        store.read_provenance(loaded)


def test_interrupted_publish_and_recovery(store, monkeypatch):
    store.publish(daily(store))
    second = daily(store, SECOND)
    with monkeypatch.context() as patch:

        def crash(*args):
            raise OSError("pointer unavailable")

        patch.setattr(LocalSnapshots, "_set_latest", crash)
        with pytest.raises(OSError):
            store.publish(second)
    assert store.open().header["suffix"] == FIRST
    assert store.open(ignore_latest=True).header["suffix"] == SECOND
    assert store.latest() == FIRST
    assert store.repair_latest() == SECOND
    assert store.open().header["suffix"] == SECOND
    with pytest.raises(SnapshotPublishError):
        store.publish(second)
    assert store.open(FIRST).header["suffix"] == FIRST


@pytest.mark.parametrize(
    "raw", [None, b"", b"bad", b"1H4DW00\n\n", b"1H4DW09"]
)
def test_recovery_is_explicit(store, raw):
    store.publish(daily(store))
    pointer = store.root / "latest"
    if raw is None:
        pointer.unlink()
    else:
        pointer.write_bytes(raw)
    with pytest.raises((SnapshotNotFoundError, ValidationError)):
        store.open()
    assert store.open(FIRST).header["suffix"] == FIRST
    assert store.open(ignore_latest=True).header["suffix"] == FIRST
    assert (
        not pointer.exists() if raw is None else pointer.read_bytes() == raw
    )
    store.repair_latest()
    assert store.latest() == FIRST


def test_failure_before_manifest(store):
    store.publish(daily(store))
    with pytest.raises(ValidationError, match="config"):
        store.publish(daily(store, SECOND, config={"x": b"data"}))
    assert store.latest() == FIRST
    assert store.open(ignore_latest=True).header["suffix"] == FIRST
    assert not list(store.root.rglob("*.tmp"))


def test_reject_pickle(store):
    original = daily(store)
    path = store.root / "_meta_data/prices_1H4DW08.pkl.gz"
    path.parent.mkdir(exist_ok=True)
    path.write_text("bad")
    with pytest.raises(SnapshotPublishError):
        store.publish(original)
    assert not (store.root / "latest").exists()


@pytest.mark.parametrize(
    "time",
    [
        dt.datetime(2024, 1, 1, 1),
        dt.datetime(2024, 1, 1, tzinfo=dt.timezone.utc),
    ],
)
def test_date_rejects_loss(time):
    with pytest.raises(ValidationError, match="TradeDate"):
        normalize_date(pa.table({"TradeDate": [time]}), "TradeDate")


def test_month_date_and_null():
    table = pa.table(
        {"Date": [dt.datetime(2024, 1, 1), None], "other": [1, 2]}
    )
    result = normalize_date(table, "Date")
    assert result["Date"].type == pa.date32()
    assert result["Date"].to_pylist() == [dt.date(2024, 1, 1), None]
    assert result["other"].equals(table["other"])


def test_non_dated(store):
    store = LocalSnapshots(store.root, store.name, "non-dated")
    path = f"_data/{FIRST}/data.parquet"
    target = store.root / path
    target.parent.mkdir(parents=True)
    table = pa.table({"key": [1, 2]})
    pq.write_table(table, target)
    manifest = Manifest.build(
        kind=store.kind,
        name=store.name,
        suffix=FIRST,
        schema=table.schema,
        partitions=pa.schema([]),
        files=[file_reference(store.root, path)],
    )
    legacy = store.root / "prices_1H4DW02.parquet"
    legacy.touch()
    with pytest.raises(SnapshotPublishError, match="1.x"):
        store.publish(manifest)
    legacy.unlink()
    store.publish(manifest)
    assert store.dataset(store.open()).to_table().equals(table)


@pytest.mark.parametrize(
    "change",
    [
        {"format_version": "2.0"},
        {"kind": "non-dated"},
        {"suffix": SECOND},
        {"name": "../other"},
        {"partition_columns": []},
        {"schema_ipc_base64": "?"},
        {"num_instrument_buckets": 1},
        {"cache_start_date": "2025-01-01"},
    ],
)
def test_reject_mismatched_footer(store, change):
    manifest = daily(store)
    store.publish(manifest)
    path = store.root / "_meta_data" / f"{FIRST}.parquet"
    table = manifest.inventory.replace_schema_metadata(
        {b"snapshot": snapshot_json.dumps({**manifest.header, **change})}
    )
    pq.write_table(table, path)
    with pytest.raises(ValidationError):
        store.open()


def test_check_partition_keys_and_paths(store):
    original = daily(store)
    row = original.inventory.to_pylist()[0]
    for rows in (
        [row, row],
        [dict(row, partition_values={})],
        [dict(row, partition_values={"Date": "bad"})],
        [dict(row, path="_meta_data/fake.parquet")],
    ):
        with pytest.raises(ValidationError):
            Manifest.build(
                kind="dated",
                name=store.name,
                suffix=FIRST,
                schema=original.schema,
                files=rows,
                partitions=pa.schema([("Date", pa.string())]),
                date_col="Date",
                date_partition="day",
            )


def test_missing_and_damaged_files_prevent_repair(store):
    original = daily(store)
    store.publish(original)
    target = store.root / original.inventory["path"][0].as_py()
    target.write_bytes(b"x" * target.stat().st_size)
    (store.root / "latest").write_text("bad")
    with pytest.raises(ValidationError, match="checksum"):
        store.repair_latest()
    assert (store.root / "latest").read_text() == "bad"
    target.unlink()
    with pytest.raises(SnapshotNotFoundError):
        store.dataset(store.open(FIRST))


def test_empty_inventory_retains_types(store):
    schema = pa.schema(
        [
            pa.field(
                "nested",
                pa.list_(pa.decimal128(12, 2)),
                metadata={b"key": b"val"},
            ),
            pa.field("Date", pa.date32(), nullable=False),
            ("event", pa.timestamp("us", tz="America/New_York")),
            ("symbol", pa.dictionary(pa.int32(), pa.string())),
        ]
    )
    manifest = Manifest.build(
        kind="dated",
        name=store.name,
        suffix=FIRST,
        schema=schema,
        files=[],
        partitions=pa.schema([("Date", pa.string())]),
        date_col="Date",
        date_partition="day",
    )
    store.publish(manifest)
    loaded = store.open()
    assert loaded.schema.equals(schema, check_metadata=True)
    assert loaded.inventory.schema == manifest.inventory.schema
    assert store.dataset(loaded).to_table().num_rows == 0


def test_non_dated_hive_import(tmp_path):
    import pyarrow.dataset as ds

    store = LocalSnapshots(tmp_path / "calendar", "calendar", "non-dated")
    base = store.root / "_data" / FIRST
    files = []
    for year in [2022, 2024]:
        path = base / f"year={year}" / "file.parquet"
        path.parent.mkdir(parents=True)
        pq.write_table(pa.table({"value": [year]}), path)
        ref = file_reference(
            store.root, path.relative_to(store.root).as_posix()
        )
        files.append(dict(ref, partition_values={"year": year}))
    direct = ds.dataset(base, format="parquet", partitioning="hive")
    store.publish(
        Manifest.build(
            kind="non-dated",
            name=store.name,
            suffix=FIRST,
            files=files,
            schema=direct.schema,
            partitions=pa.schema([direct.schema.field("year")]),
        )
    )
    assert store.dataset(store.open()).to_table().equals(direct.to_table())


def test_yaml_rejects_keys_before_collision():
    assert snapshot_json.load_yaml_metadata('flags: {1: yes, "1": no}') == {
        "flags": {1: True, "1": False}
    }
    for key in ("true", "false", "null", "2024-01-02"):
        with pytest.raises(ValidationError, match="Unsupported YAML key"):
            snapshot_json.load_yaml_metadata(
                f"flags: {{1: active, {key}: stale}}"
            )


def test_snapshot_order_diagnostics(store):
    current = daily(store, SECOND)
    store.publish(current)
    with pytest.raises(SnapshotPublishError, match=f"{SECOND}.*same second"):
        store.publish(current)
    with pytest.raises(
        SnapshotPublishError, match=f"{FIRST}.*older.*{SECOND}"
    ):
        store.publish(daily(store, FIRST))
    assert store.latest() == SECOND


def test_recovery_only_considers_id_only_manifests(store):
    store.publish(daily(store))
    (store.root / "latest").unlink()
    for name in (
        f"prices_{SECOND}.parquet",
        f"{SECOND}_trimmed.parquet",
        f"{SECOND}.parquet.tmp",
        f"{SECOND.lower()}.parquet",
    ):
        (store.root / "_meta_data" / name).touch()
    assert list(store._ids()) == [FIRST]
    assert store.repair_latest() == FIRST
