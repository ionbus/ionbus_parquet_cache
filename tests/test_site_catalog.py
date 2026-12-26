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
    assert calendar.read_data(calendar.open()).Exchange.tolist() == [
        "Example"
    ]
    with pytest.raises(FileExistsError):
        build_reference_cache(site)


def _republish(path, rows):
    return publish_catalog(
        path,
        site=rows["sites"][0],
        caches=rows["caches"],
        datasets=rows["datasets"],
    )


@pytest.mark.parametrize(
    "table,field,value",
    [
        ("sites", "catalog_uri", "https://user:secret@host/catalog.duckdb"),
        ("sites", "catalog_uri", "https://host/catalog?token=secret"),
        ("caches", "root_uri", "s3://bucket/cache?X-Amz-Signature=secret"),
        ("caches", "root_uri", "//secret@host/cache"),
        ("caches", "root_uri", "https://host/cache#secret"),
        ("caches", "root_uri", "https://[secret"),
        ("datasets", "name", "../evil"),
        ("datasets", "name", "dir/prices"),
        ("datasets", "relative_path", "other"),
        ("datasets", "kind", "non-dated"),
    ],
)
def test_invalid_catalog_values_on_publish_and_read(
    tmp_path, table, field, value
):
    path = tmp_path / "catalog.duckdb"
    original_id = export(path)
    rows = read_catalog(path)
    rows[table][0][field] = value
    with pytest.raises(ValidationError) as error:
        _republish(path, rows)
    assert "secret" not in str(error.value)
    assert read_catalog(path)["export_info"][0]["export_id"] == original_id
    with duckdb.connect(str(path)) as con:
        con.execute(f'UPDATE {table} SET "{field}" = ?', [value])
    with pytest.raises(ValidationError) as error:
        read_catalog(path)
    assert "secret" not in str(error.value)


def test_reject_misspelled_fields_before_publication(tmp_path):
    path = tmp_path / "catalog.duckdb"
    export(path)
    rows = read_catalog(path)
    for table in ("sites", "caches", "datasets"):
        rows[table][0]["descripton"] = "typo"
        with pytest.raises(ValidationError, match="descripton"):
            _republish(path, rows)
        del rows[table][0]["descripton"]
    rows["datasets"][0]["schema_summary"][0]["typo"] = "bad"
    with pytest.raises(ValidationError, match="schema_summary"):
        _republish(path, rows)


def test_catalog_public_addresses_and_non_dated_path(tmp_path):
    path = tmp_path / "catalog.duckdb"
    export(path)
    rows = read_catalog(path)
    rows["sites"][0]["catalog_uri"] = "https://example.org/catalog.duckdb"
    rows["caches"][0]["root_uri"] = "s3://bucket/market"
    rows["datasets"][0].update(
        kind="non-dated", relative_path="non-dated/prices"
    )
    _republish(path, rows)
    assert read_catalog(path)["datasets"] == rows["datasets"]


def test_bound_decompressed_catalog_values(tmp_path):
    path = tmp_path / "catalog.duckdb"
    export(path)
    rows = read_catalog(path)
    rows["datasets"][0]["description"] = "x" * ((1 << 20) + 1)
    with pytest.raises(ValidationError, match="value exceeds"):
        _republish(path, rows)
    with duckdb.connect(str(path)) as con:
        con.execute(
            "UPDATE datasets SET tags = [repeat('é', 40), repeat('é', 40)]"
        )
    with pytest.raises(ValidationError, match="value exceeds"):
        read_catalog(path, max_value_bytes=128)
