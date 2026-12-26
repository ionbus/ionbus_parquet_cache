"""Generate a small, standalone local v2 site in a new directory."""

from __future__ import annotations

import argparse
import datetime as dt
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from ionbus_parquet_cache.bucketing import (
    INSTRUMENT_BUCKET_COL,
    instrument_bucket,
)
from ionbus_parquet_cache.local_snapshots import LocalSnapshots
from ionbus_parquet_cache.publish_catalog import publish_from_yaml
from ionbus_parquet_cache.snapshot_manifest import (
    Manifest,
    file_reference,
    normalize_date,
)


def _save(
    store: LocalSnapshots, path: str, table: pa.Table, **values
) -> dict:
    target = store.root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        table.drop([key for key in values if key in table.column_names]),
        target,
    )
    return dict(
        file_reference(store.root, path), partition_values=values or None
    )


def build_reference_cache(site: Path) -> None:
    """Refuse to overwrite existing examples or a working cache."""
    site.mkdir(parents=True, exist_ok=False)
    cache = site / "market"
    prices = LocalSnapshots(cache / "Daily_prices", "Daily_prices", "dated")
    quotes = LocalSnapshots(cache / "Quotes", "Quotes", "dated")
    calendar = LocalSnapshots(
        cache / "non-dated/calendar", "calendar", "non-dated"
    )

    files = []
    start = dt.date(2024, 1, 2)
    for i, suffix in enumerate(["1H4DW00", "1H4DW01"]):
        date = start + dt.timedelta(days=i)
        table = pa.table(
            {"Date": [date], "Ticker": ["ES"], "Close": [100 + i]}
        )
        files.append(
            _save(
                prices,
                f"Date={date}/{suffix}.parquet",
                table,
                Date=date.isoformat(),
            )
        )
        prices.publish(
            Manifest.build(
                name=prices.name,
                kind=prices.kind,
                suffix=suffix,
                schema=table.schema,
                partitions=pa.schema([("Date", pa.string())]),
                files=files,
                date_col="Date",
                date_partition="day",
                instrument_column="Ticker",
                cache_start_date=start,
                cache_end_date=date,
                annotations={"flags": {1: "active", "1": "literal"}},
            ),
            provenance={"as_of": date, "source": "example"},
        )

    files = []
    for ticker in ["ES", "NQ"]:
        bucket = instrument_bucket(ticker, 16)
        table = normalize_date(
            pa.table(
                {
                    "Date": [dt.datetime(2024, 1, 2)],
                    "Ticker": [ticker],
                    "Bid": [100.5],
                }
            ),
            "Date",
        )
        files.append(
            _save(
                quotes,
                f"{INSTRUMENT_BUCKET_COL}={bucket}/month=M2024-01/1H4DW00.parquet",
                table,
                **{INSTRUMENT_BUCKET_COL: bucket, "month": "M2024-01"},
            )
        )
    quotes.publish(
        Manifest.build(
            name=quotes.name,
            kind=quotes.kind,
            suffix="1H4DW00",
            schema=table.schema,
            partitions=pa.schema(
                [(INSTRUMENT_BUCKET_COL, pa.string()), ("month", pa.string())]
            ),
            files=files,
            date_col="Date",
            date_partition="month",
            instrument_column="Ticker",
            num_instrument_buckets=16,
            cache_start_date=start,
            cache_end_date=start,
        )
    )

    table = pa.table({"TradingDay": [start], "Exchange": ["Example"]})
    calendar.publish(
        Manifest.build(
            name=calendar.name,
            kind=calendar.kind,
            suffix="1H4DW02",
            schema=table.schema,
            partitions=pa.schema([]),
            files=[_save(calendar, "_data/1H4DW02/data.parquet", table)],
        )
    )

    (site / "site.yaml").write_text(
        """site_id: example
name: Example
catalog_uri: catalog.duckdb
caches:
  market:
    name: Market
    root_uri: market
    local_root: market
    listing: market.yaml
""",
        encoding="utf-8",
    )
    (site / "market.yaml").write_text(
        """dated:
  Daily_prices:
    tags: [reference]
    expected_frequency: daily
    expected_coverage: Previous trading day
  Quotes:
    tags: [reference]
non-dated:
  calendar:
    tags: [reference]
""",
        encoding="utf-8",
    )
    publish_from_yaml(site / "site.yaml", site / "catalog.duckdb")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "site", type=Path, help="New directory for the reference site"
    )
    build_reference_cache(parser.parse_args().site)
