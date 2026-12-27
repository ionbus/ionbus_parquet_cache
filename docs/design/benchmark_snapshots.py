"""Local experiment only. Run from the repository with its parent on PYTHONPATH."""

import base64
import csv
import datetime as dt
import gc
import gzip
import hashlib
import json
import pickle
import platform
import statistics
import sys
import tempfile
import time
import tracemalloc
from dataclasses import is_dataclass
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from ionbus_parquet_cache.dated_dataset import FileMetadata, SnapshotMetadata
from ionbus_parquet_cache.snapshot_history import (
    DateRange,
    SnapshotLineage,
    SnapshotProvenanceRef,
)

# Closed set of tags for the benchmark fixtures, not a general JSON codec.
TYPES = (
    SnapshotMetadata,
    FileMetadata,
    DateRange,
    SnapshotLineage,
    SnapshotProvenanceRef,
)
TAG = "$type"


def encode(value):
    if type(value) in TYPES:
        return {TAG: type(value).__name__, **vars(value)}
    if isinstance(value, pa.Schema):
        return {
            TAG: "schema",
            "ipc": base64.b64encode(value.serialize()).decode(),
        }
    if type(value) in (dt.date, dt.datetime, Decimal):
        return {TAG: type(value).__name__, "value": str(value)}
    if isinstance(value, Path):
        return {TAG: "path", "value": str(value)}
    if isinstance(value, bytes):
        return {TAG: "bytes", "value": base64.b64encode(value).decode()}
    raise TypeError(type(value))


def decode(obj):
    tag = obj.pop(TAG, None)
    if tag is None:
        return obj
    if tag == "schema":
        return pa.ipc.read_schema(
            pa.BufferReader(base64.b64decode(obj["ipc"]))
        )
    for cls in TYPES:
        if cls.__name__ == tag:
            return cls(**obj)
    return {
        "date": dt.date.fromisoformat,
        "datetime": dt.datetime.fromisoformat,
        "Decimal": Decimal,
        "path": Path,
        "bytes": base64.b64decode,
    }[tag](obj["value"])


def dumps(obj):
    return json.dumps(
        obj,
        default=encode,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode()


def loads(data):
    return json.loads(data, object_hook=decode)


def check(a, b):
    assert type(a) is type(b), (type(a), type(b))
    if isinstance(a, pa.Schema):
        assert a.equals(b, check_metadata=True)
    elif is_dataclass(a):
        check(vars(a), vars(b))
    elif isinstance(a, dict):
        assert a.keys() == b.keys()
        for key in a:
            check(a[key], b[key])
    elif isinstance(a, (list, tuple)):
        assert len(a) == len(b)
        for x, y in zip(a, b):
            check(x, y)
    else:
        assert a == b, (a, b)


def example(n):
    start = dt.date(2010, 1, 1)
    days = [start + dt.timedelta(days=i) for i in range((n + 9) // 10)]
    files = []
    for i in range(n):
        day, bucket = days[i // 10], i % 10
        files.append(
            FileMetadata(
                f"{day:%Y/%m}/Date={day}/__instrument_bucket__={bucket}/prices_{i:06d}_1H4DW01.parquet",
                {"Date": day, "__instrument_bucket__": bucket},
                hashlib.blake2b(str(i).encode()).hexdigest(),
                1000000 + i * 17,
            )
        )
    schema = pa.schema(
        [
            pa.field(
                "time",
                pa.timestamp("ns", tz="America/New_York"),
                nullable=False,
            ),
            pa.field(
                "price", pa.decimal128(18, 6), metadata={b"units": b"USD"}
            ),
            pa.field("ticker", pa.dictionary(pa.int32(), pa.string())),
            pa.field("levels", pa.list_(pa.struct([("size", pa.int64())]))),
            *[pa.field(f"factor_{i}", pa.float64()) for i in range(36)],
        ],
        metadata={b"binary": b"\xff\x00"},
    )
    span = DateRange(start, days[-1])
    return SnapshotMetadata(
        "prices",
        "1H4DW01",
        schema,
        files,
        {
            "date_col": "Date",
            "date_partition": "day",
            "num_instrument_buckets": 10,
            "annotations": {
                "currency": "€",
                "checked": True,
                "optional": None,
            },
            "source_init_args": {
                "rate": Decimal("1.250"),
                "path": Path("data/input"),
                "at": dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
            },
        },
        start,
        days[-1],
        {"Date": days, "__instrument_bucket__": list(range(min(n, 10)))},
        SnapshotLineage("1H4DW00", "1H4DVZZ", "update", span, [span]),
        SnapshotProvenanceRef(
            "_provenance/prices_1H4DW01.provenance.pkl.gz", "a" * 128, 850
        ),
    )


def write(path, obj, fmt):
    if fmt == "pickle":
        obj.to_pickle(path)
    elif fmt == "pickle1":
        with gzip.open(path, "wb", compresslevel=1) as out:
            pickle.dump(obj, out, protocol=4)
    elif fmt.startswith("json"):
        with gzip.open(path, "wb", compresslevel=int(fmt[-1])) as out:
            out.write(dumps(obj))
    else:
        header = {k: v for k, v in vars(obj).items() if k != "files"}
        table = pa.table(
            {
                "path": [f.path for f in obj.files],
                "partition_values": [f.partition_values for f in obj.files],
                "checksum": [f.checksum for f in obj.files],
                "size_bytes": [f.size_bytes for f in obj.files],
            }
        ).replace_schema_metadata({b"snapshot": dumps(header)})
        pq.write_table(table, path, compression="zstd", use_dictionary=False)


def read(path, fmt):
    if fmt.startswith("pickle"):
        return SnapshotMetadata.from_pickle(path)
    if fmt.startswith("json"):
        with gzip.open(path, "rb") as src:
            return loads(src.read())
    table = pq.ParquetFile(path).read()
    header = loads(table.schema.metadata[b"snapshot"])
    return SnapshotMetadata(
        **header, files=[FileMetadata(**row) for row in table.to_pylist()]
    )


def measure(fn):
    samples = []
    for _ in range(7):
        gc.collect()
        t = time.perf_counter_ns()
        result = fn()
        samples.append((time.perf_counter_ns() - t) / 1e6)
        del result
    gc.collect()
    tracemalloc.start()
    _result = fn()
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    return round(statistics.median(samples), 3), peak


def run(root):
    print(
        platform.platform(),
        platform.python_version(),
        pa.__version__,
        pd.__version__,
        file=sys.stderr,
    )
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(
        [
            "files",
            "format",
            "bytes",
            "write_ms",
            "read_ms",
            "write_python_peak_bytes",
            "read_python_peak_bytes",
        ]
    )
    for n in (10, 1000, 10000, 50000):
        obj = example(n)
        for fmt in ("pickle", "json9", "pickle1", "json1", "parquet"):
            path = root / (fmt + (".parquet" if fmt == "parquet" else ".gz"))
            write(path, obj, fmt)
            check(obj, read(path, fmt))
            w, wp = measure(
                lambda path=path, obj=obj, fmt=fmt: write(path, obj, fmt)
            )
            r, rp = measure(lambda path=path, fmt=fmt: read(path, fmt))
            out.writerow([n, fmt, path.stat().st_size, w, r, wp, rp])
            sys.stdout.flush()


def verify_updates(root):
    from ionbus_parquet_cache.data_source import DataSource
    from ionbus_parquet_cache.dated_dataset import DatedParquetDataset
    from ionbus_parquet_cache.non_dated_dataset import NonDatedParquetDataset

    first, last = dt.date(2024, 1, 1), dt.date(2024, 1, 3)
    info = {
        "notes": "prices €",
        "annotations": {"source": "test"},
        "column_descriptions": {"value": "Closing price"},
    }
    provenance = {
        "date": first,
        "params": [Decimal("0.50"), b"\x00\xff", None],
    }

    class Source(DataSource):
        def available_dates(self):
            return first, last

        def get_data(self, partition_spec):
            return pd.DataFrame(
                {
                    "Date": pd.date_range(
                        partition_spec.start_date, partition_spec.end_date
                    ),
                    "value": 123,
                }
            )

        def get_provenance(self, suffix, previous_suffix):
            return provenance

    d = DatedParquetDataset(
        cache_dir=root, name="prices", date_col="Date", date_partition="day"
    )
    source = Source(d)
    for start, end in ((first, dt.date(2024, 1, 2)), (last, last)):
        suffix = d.update(
            source, start_date=start, end_date=end, yaml_config=info
        )
        obj = d._load_metadata_for_snapshot(suffix)
        original = d._build_dataset_from_metadata(obj, suffix).to_table()
        assert original.num_rows == end.day
        for fmt in ("json9", "parquet"):
            path = root / (
                "test.json.gz" if fmt == "json9" else "test.parquet"
            )
            write(path, obj, fmt)
            copy = read(path, fmt)
            check(obj, copy)
            assert original.equals(
                d._build_dataset_from_metadata(copy, suffix).to_table(),
                check_metadata=True,
            )
        payload = d.read_provenance(suffix)
        check(provenance, payload)
        check(payload, loads(gzip.decompress(gzip.compress(dumps(payload)))))
        if start == first:
            time.sleep(1.1)

    src = root / "input.parquet"
    pd.DataFrame({"value": [1, 2]}).to_parquet(src)
    ref = NonDatedParquetDataset(cache_dir=root, name="reference")
    suffix = ref.import_snapshot(src, info=info, provenance=provenance)
    for payload in (
        ref._load_info_sidecar_payload(suffix),
        ref.read_provenance(suffix),
    ):
        check(payload, loads(gzip.decompress(gzip.compress(dumps(payload)))))
    print(
        "DPD updates, table equality, NPD info and provenance passed",
        file=sys.stderr,
    )

    for name, value in [
        ("tuple", (1, 2)),
        ("integer key", {1: 2}),
        ("set", {1, 2}),
        ("tag collision", {TAG: "custom"}),
        ("NaN", float("nan")),
    ]:
        try:
            check(value, loads(dumps(value)))
        except (TypeError, ValueError, AssertionError, KeyError) as e:
            print(name, type(e).__name__, file=sys.stderr)
        else:
            raise AssertionError(f"Update the known limitation for {name}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        if "--verify" in sys.argv:
            verify_updates(Path(tmp))
        else:
            run(Path(tmp))
