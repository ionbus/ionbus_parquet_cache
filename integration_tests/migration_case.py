"""Isolated worker for check_migration.py. Run through that driver."""

from __future__ import annotations

import datetime as dt
import runpy
import sys
from pathlib import Path
from unittest.mock import patch


def offline(event, args):
    if event == "socket.connect":
        raise RuntimeError("Migration must work offline")


if __name__ != "__main__":
    raise ImportError("Use check_migration.py to launch this isolated worker")

sys.addaudithook(offline)
package = Path(sys.argv[1])
sys.path.insert(0, str(package))
for optional in (
    "google.cloud.storage",
    "gcsfs",
    "boto3",
    "botocore",
    "s3fs",
):
    sys.modules[optional] = None

import ionbus_parquet_cache as ipc
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

assert Path(ipc.__file__).resolve().is_relative_to(package.resolve())
old = Path("old")
first, second = "1AAAAAA", "1AAAAAB"


class Prices(ipc.DataSource):
    def available_dates(self):
        return dt.date(2024, 1, 1), dt.date(2024, 1, 4)

    def get_data(self, spec):
        dates = pd.date_range(spec.start_date, spec.end_date)
        return pd.DataFrame({"Date": dates, "price": dates.day * 10})

    def get_provenance(self, suffix, previous_suffix):
        return {"previous": previous_suffix}


def create():
    prices = ipc.DatedParquetDataset(
        cache_dir=old, name="prices", date_partition="day"
    )
    with patch(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        side_effect=[first, second],
    ):
        prices.update(Prices(prices), end_date="2024-01-01")
        prices.update(Prices(prices), end_date="2024-01-02")
    pq.write_table(pa.table({"ticker": ["ES"]}), "symbols.parquet")
    symbols = ipc.NonDatedParquetDataset(cache_dir=old, name="symbols")
    symbols.import_snapshot(
        Path("symbols.parquet"),
        info={"notes": "test"},
        provenance={"source": "fixture"},
    )


def rows(prices, days):
    data = prices.read_data().sort_values("Date")
    assert data.Date.dt.day.tolist() == list(range(1, days + 1))
    assert data.price.tolist() == [10 * day for day in range(1, days + 1)]


def verify():
    for root in (Path("current"), Path("new")):
        assert not list(root.rglob("*.pkl.gz"))
        prices = ipc.DatedParquetDataset.open(root, "prices")
        assert prices.current_suffix == second
        assert prices.to_table()["Date"].type == pa.date32()
        assert prices.read_provenance() == {"previous": first}
        rows(prices, 2)
        symbols = ipc.NonDatedParquetDataset.open(root, "symbols")
        assert symbols.read_data().ticker.tolist() == ["ES"]
        assert symbols.get_notes() == "test"
        assert symbols.read_provenance() == {"source": "fixture"}
    assert not (
        Path("current/prices/_meta_data") / f"{first}.parquet"
    ).exists()
    rows(ipc.DatedParquetDataset.open("new", "prices", snapshot=first), 1)
    prices = ipc.DatedParquetDataset.open("new", "prices")
    with patch(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        side_effect=["1AAAAAC", "1AAAAAD"],
    ):
        for day in (3, 4):
            prices.update(Prices(prices), end_date=dt.date(2024, 1, day))
            rows(ipc.DatedParquetDataset.open("new", "prices"), day)
    rows(ipc.DatedParquetDataset.open("new", "prices", snapshot=second), 2)


def rollback():
    prices = ipc.DatedParquetDataset(
        cache_dir=old, name="prices", date_partition="day"
    )
    rows(prices, 2)
    assert prices.current_suffix == second
    rows_at_first = prices.read_data(snapshot=first)
    assert rows_at_first.price.tolist() == [10]
    assert prices.read_provenance() == {"previous": first}
    symbols = ipc.NonDatedParquetDataset(cache_dir=old, name="symbols")
    assert symbols.read_data().ticker.tolist() == ["ES"]


if sys.argv[2] == "convert":
    sys.argv = ["convert-cache", *sys.argv[3:]]
    runpy.run_module(
        "ionbus_parquet_cache.convert_cache", run_name="__main__"
    )
else:
    {"create": create, "verify": verify, "rollback": rollback}[sys.argv[2]]()
