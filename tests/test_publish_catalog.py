"""Publish only configured local v2 listings to a single portable catalog."""

import json
import sys

import pytest

from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.exceptions import (
    SnapshotNotFoundError,
    ValidationError,
)
from ionbus_parquet_cache.local_snapshots import LocalSnapshots
from ionbus_parquet_cache.publish_catalog import publish_from_yaml
from ionbus_parquet_cache.site_catalog import read_catalog
from ionbus_parquet_cache.tests.test_local_snapshots import (
    FIRST,
    SECOND,
    daily,
)


@pytest.fixture
def site(tmp_path):
    config = tmp_path / "site.yaml"
    config.write_text("""site_id: ny
name: New York
catalog_uri: https://example.org/catalog.duckdb
caches:
  market:
    name: Market
    root_uri: https://example.org/prices
    local_root: private/market
    listing: market.yaml
  reference:
    name: Reference
    root_uri: s3://example/reference
    local_root: private/ref
    listing: ref.yaml
""")
    for folder in ("market", "ref"):
        store = LocalSnapshots(
            tmp_path / "private" / folder / "Prices", "Prices", "dated"
        )
        store.publish(
            daily(
                store,
                yaml_config={
                    "description": "Daily prices",
                    "source_location": "not-public.py",
                    "notes": "private note",
                },
            ),
            provenance={"path": "not-public.json"},
        )
    (tmp_path / "market.yaml").write_text("""dated:
  Prices:
    tags: [trading]
    expected_frequency: daily
    expected_coverage: Previous day
""")
    (tmp_path / "ref.yaml").write_text("""dated:
  Prices:
    description: Reference prices
    include_schema: false
""")
    return config


def test_multi_cache_cli_and_preview(site, tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path.parent)
    output = tmp_path / "export/catalog.duckdb"
    args = ["ionbus-cache", "publish", str(site), str(output)]
    monkeypatch.setattr(sys, "argv", args + ["--dry-run"])
    main()
    assert not output.parent.exists()
    text = capsys.readouterr().out
    for value in ("private", FIRST, "not-public", "2024-01-02"):
        assert value not in text
    preview = json.loads(text)
    monkeypatch.setattr(sys, "argv", args)
    main()
    rows = read_catalog(output)
    del rows["export_info"]
    assert rows == preview
    assert len(rows["caches"]) == 2
    by_cache = {r["cache_id"]: r for r in rows["datasets"]}
    assert by_cache["market"]["description"] == "Daily prices"
    assert by_cache["market"]["tags"] == ["trading"]
    assert by_cache["market"]["expected_coverage"] == "Previous day"
    assert by_cache["market"]["expected_frequency"] == "daily"
    assert by_cache["market"]["schema_summary"][0] == {
        "name": "Date",
        "type": "date32[day]",
    }
    assert by_cache["reference"]["description"] == "Reference prices"
    assert by_cache["reference"]["schema_summary"] is None


def test_snapshot_changes_do_not_republish_and_unlisted_data_is_ignored(
    site, tmp_path
):
    output = tmp_path / "catalog.duckdb"
    original = publish_from_yaml(site, output)
    root = tmp_path / "private/market"
    store = LocalSnapshots(root / "Prices", "Prices", "dated")
    store.publish(daily(store, SECOND, description="Updated"))
    assert read_catalog(output)["export_info"][0]["export_id"] == original
    (root / "broken").mkdir()
    (root / "broken/latest").write_text("bad")
    renamed = root / "Renamed"
    store.root.rename(renamed)
    with pytest.raises(SnapshotNotFoundError):
        publish_from_yaml(site, output)
    assert read_catalog(output)["export_info"][0]["export_id"] == original
    (tmp_path / "market.yaml").write_text("dated: {Renamed: {}}")
    assert publish_from_yaml(site, output) != original
    row = next(
        r
        for r in read_catalog(output)["datasets"]
        if r["cache_id"] == "market"
    )
    assert row["relative_path"] == row["name"] == "Renamed"
    assert row["description"] == "Updated"


@pytest.mark.parametrize(
    "listing",
    [
        "dated: {Prices: {descripton: typo}}",
        "dated: {Prices: {tags: text}}",
        "dated: {Prices: {include_schema: 0}}",
        "dated: {Prices: {expected_frequency: 42}}",
        "dated: {Prices: {}, Prices: {}}",
        "dated: {../escape: {}}",
        "non_dated: {}",
    ],
)
def test_bad_listing_preserves_export(site, tmp_path, listing):
    output = tmp_path / "catalog.duckdb"
    publish_from_yaml(site, output)
    before = output.read_bytes()
    (tmp_path / "market.yaml").write_text(listing)
    with pytest.raises(ValidationError):
        publish_from_yaml(site, output)
    assert output.read_bytes() == before


def test_preview_rejects_credentials_before_printing(site, tmp_path, capsys):
    site.write_text(
        site.read_text().replace("s3://example", "s3://user:secret@example")
    )
    with pytest.raises(ValidationError) as exc:
        publish_from_yaml(site, tmp_path / "catalog.duckdb", dry_run=True)
    assert "secret" not in str(exc.value)
    assert capsys.readouterr().out == ""


def test_wrong_site_preserves_export(site, tmp_path):
    output = tmp_path / "catalog.duckdb"
    first = publish_from_yaml(site, output)
    site.write_text(site.read_text().replace("site_id: ny", "site_id: other"))
    with pytest.raises(ValidationError, match="another site"):
        publish_from_yaml(site, output)
    assert read_catalog(output)["export_info"][0]["export_id"] == first
