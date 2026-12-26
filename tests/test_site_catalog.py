from pathlib import Path

import duckdb
import pytest

from ionbus_parquet_cache.exceptions import ValidationError
from ionbus_parquet_cache.site_catalog import publish_catalog, read_catalog


def export(path: Path, relative_path="prices"):
    return publish_catalog(
        path,
        site={"site_id": "a", "name": "A", "catalog_uri": "catalog.duckdb"},
        caches=[
            {
                "site_id": "a",
                "cache_id": "us",
                "name": "US",
                "root_uri": "market",
            }
        ],
        datasets=[
            {
                "site_id": "a",
                "cache_id": "us",
                "kind": "dated",
                "name": "prices",
                "relative_path": relative_path,
                "tags": ["energy"],
                "schema_summary": [{"name": "Date", "type": "date32"}],
            }
        ],
    )


def test_catalog_roundtrip(tmp_path):
    path = tmp_path / "it's local" / "catalog.duckdb"
    first = export(path)
    result = read_catalog(path)
    assert result["export_info"][0]["export_id"] == first
    row = result["datasets"][0]
    assert row["schema_summary"] == [{"name": "Date", "type": "date32"}]
    assert row["tags"] == ["energy"]
    with pytest.raises(ValidationError):
        export(path, "../outside")
    assert read_catalog(path) == result
    assert export(path) != first
    with pytest.raises(ValidationError, match="row limit"):
        read_catalog(path, max_rows=2)
    with pytest.raises(ValidationError, match="size limit"):
        read_catalog(path, max_bytes=10)


def test_catalog_rejects_view_and_ignores_extensions(tmp_path):
    path = tmp_path / "catalog.duckdb"
    export(path)
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE TABLE extra (id BIGINT)")
        con.execute("ALTER TABLE datasets ADD extra BOOLEAN")
    assert "extra" not in read_catalog(path)["datasets"][0]
    with duckdb.connect(str(path)) as con:
        con.execute("ALTER TABLE datasets RENAME TO origin")
        con.execute("CREATE VIEW datasets AS SELECT * FROM origin")
    with pytest.raises(ValidationError, match="base table named datasets"):
        read_catalog(path)


def test_reference_site(tmp_path):
    import pyarrow.dataset as ds

    from ionbus_parquet_cache.bucketing import (
        INSTRUMENT_BUCKET_COL,
        instrument_bucket,
    )
    from ionbus_parquet_cache.docs.design.build_reference_cache import (
        build_reference_cache,
    )
    from ionbus_parquet_cache.local_snapshots import LocalSnapshots

    site = tmp_path / "site"
    build_reference_cache(site)
    catalog = read_catalog(site / "catalog.duckdb")
    stores = {
        row["name"]: LocalSnapshots(
            site / "market" / row["relative_path"], row["name"], row["kind"]
        )
        for row in catalog["datasets"]
    }
    prices = stores["Daily_prices"]
    assert prices.read_data(prices.open("1H4DW00")).Close.tolist() == [100]
    assert prices.read_data(prices.open()).Close.tolist() == [100, 101]
    quotes = stores["Quotes"]
    row = quotes.read_data(
        quotes.open(),
        filter=ds.field(INSTRUMENT_BUCKET_COL) == instrument_bucket("ES", 16),
    )
    assert row.Ticker.tolist() == ["ES"]
    assert row.Date.dt.day.tolist() == [2]
    calendar = stores["calendar"]
    assert calendar.read_data(calendar.open()).Exchange.tolist() == ["Example"]
    with pytest.raises(FileExistsError):
        build_reference_cache(site)
