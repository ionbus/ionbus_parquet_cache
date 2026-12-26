"""Trusted YAML creation and updates from captured local v2 configuration."""

import sys

import pyarrow as pa
import pytest

import ionbus_parquet_cache as ipc
from ionbus_parquet_cache import update_datasets, yaml_create_datasets
from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.dated_dataset import SnapshotMetadata
from ionbus_parquet_cache.yaml_config import load_yaml_file


@pytest.fixture
def config(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("legacy metadata access")

    monkeypatch.setattr(SnapshotMetadata, "from_pickle", forbidden)
    monkeypatch.setattr(SnapshotMetadata, "to_pickle", forbidden)
    monkeypatch.delenv("IBU_PARQUET_CACHE", raising=False)
    monkeypatch.setattr(ipc.CacheRegistry, "_instance", None)
    ids = iter(["1H4DW00", "1H4DW01", "1H4DW02", "1H4DW03"])
    monkeypatch.setattr(
        "ionbus_parquet_cache.dated_dataset.generate_snapshot_suffix",
        lambda: next(ids),
    )
    (tmp_path / "code").mkdir()
    (tmp_path / "yaml").mkdir()
    (tmp_path / "code/prices.py").write_text("""
import datetime as dt
import pandas as pd
from ionbus_parquet_cache.data_source import DataSource
from ionbus_parquet_cache import DatedParquetDataset

class Prices(DataSource):
    def __init__(self, dataset, scale):
        assert isinstance(dataset, DatedParquetDataset)
        super().__init__(dataset)
        self.scale = scale

    def available_dates(self):
        return dt.date(2024,1,1), dt.date(2024,1,4)

    def get_data(self, spec):
        dates = pd.date_range(spec.start_date, spec.end_date)
        return pd.DataFrame({"Date": dates, "price": dates.day * self.scale})

    def get_provenance(self, suffix, previous_suffix):
        return {"previous": previous_suffix, "scale": self.scale}
""")
    path = tmp_path / "yaml/prices.yaml"
    path.write_text("""cache_dir: ..
datasets:
  prices:
    source_location: code/prices.py
    source_class_name: Prices
    source_init_args: {scale: 10}
    date_partition: month
    columns_to_rename: {price: Close}
    notes: Closing prices
    lock_dir: locks
    row_group_size: 5
""")
    return path


def create(config, *args):
    return yaml_create_datasets.create_cache_main(
        [str(config), *args], dataset_cls=ipc.DatedParquetDataset
    )


def update(root, *args):
    return update_datasets.update_cache_main(
        [str(root), *args], dataset_cls=ipc.DatedParquetDataset
    )


def test_yaml_and_saved_updates(config, tmp_path, monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "ionbus-cache",
            "create",
            str(config),
            "prices",
            "--end-date",
            "2024-01-02",
        ],
    )
    assert main() == 0
    prices = ipc.DatedParquetDataset.open(tmp_path, "prices")
    assert prices.schema.field("Date").type == pa.date32()
    assert prices.read_data().Close.tolist() == [10, 20]
    assert prices.get_notes() == "Closing prices"
    assert prices.lock_dir == tmp_path / "locks"
    assert prices.row_group_size == 5
    assert prices._store.open().header["yaml_config"]["lock_dir"] == "locks"
    assert create(config, "--end-date", "2024-01-03") == 0
    config.unlink()
    monkeypatch.setattr(
        sys, "argv", ["ionbus-cache", "update", str(tmp_path)]
    )
    assert main() == 0
    assert prices.refresh()
    assert prices.read_data().Close.tolist() == [10, 20, 30, 40]
    assert prices.read_provenance() == {"previous": "1H4DW01", "scale": 10}
    assert len(prices.cache_history()) == 3
    assert not list(tmp_path.rglob("*.pkl.gz"))
    assert (tmp_path / "prices/_provenance/1H4DW02.json").is_file()


def test_config_preservation(config, tmp_path):
    assert create(config, "--end-date", "2024-01-02") == 0
    config.write_text(config.read_text().replace("month", "day"))
    assert create(config) == 1
    assert create(config, "--preserve-config") == 0
    prices = ipc.DatedParquetDataset.open(tmp_path, "prices")
    assert prices.date_partition == "month"
    assert prices.read_data().Close.tolist() == [10, 20, 30, 40]


@pytest.mark.parametrize("alias", [True, False])
def test_builtin_dpd_source(config, tmp_path, alias):
    assert create(config) == 0
    options = "dpd_name: prices"
    if alias:
        ipc.CacheRegistry.instance(market=tmp_path)
        options += ", dpd_cache_name: market"
    config.write_text(f"""datasets:
  replica:
    source_class_name: DPDSource
    source_init_args: {{{options}}}
    date_partition: month
""")
    assert create(config, "--end-date", "2024-01-02") == 0
    config.unlink()
    assert update(tmp_path, "replica") == 0
    replica = ipc.DatedParquetDataset.open(tmp_path, "replica")
    assert replica.read_data().Close.tolist() == [10, 20, 30, 40]


@pytest.mark.parametrize("damage", ["missing", "corrupt", "stale", "legacy"])
def test_broken_target_fails_before_loading_source(
    config, tmp_path, damage, monkeypatch
):
    assert create(config, "--end-date", "2024-01-01") == 0
    assert create(config, "--end-date", "2024-01-02") == 0
    pointer = tmp_path / "prices/latest"
    if damage == "missing":
        pointer.unlink()
    elif damage == "legacy":
        (pointer.parent / "_meta_data/prices_1H4DW00.pkl.gz").touch()
    else:
        pointer.write_text("1H4DW00" if damage == "stale" else "bad")

    def forbidden(*args, **kwargs):
        pytest.fail("source loaded before validating target")

    monkeypatch.setattr(
        "ionbus_parquet_cache.yaml_config._resolve_source_class", forbidden
    )
    assert create(config) == 1
    assert update(tmp_path, "prices") == 1


def test_dry_run_and_factory(config, tmp_path):
    cfg = load_yaml_file(config, tmp_path)["prices"]
    assert isinstance(cfg.to_dpd(), ipc.DatedParquetDataset)
    assert create(config, "--dry-run") == 0
    assert not (tmp_path / "prices").exists()
    assert create(config, "--preserve-config") == 1
    assert create(config, "--end-date", "2024-01-02") == 0
    assert update(tmp_path, "--dry-run") == 0
    assert (tmp_path / "prices/latest").read_text() == "1H4DW01"


def test_dry_run_leaves_staging_alone(config, tmp_path):
    path = tmp_path / "prices/_tmp_1H4DW00/keep"
    path.parent.mkdir(parents=True)
    path.write_text("other operation")
    assert create(config, "--dry-run") == 0
    assert path.read_text() == "other operation"


def test_saved_cleaner_and_restatement(config, tmp_path):
    code = tmp_path / "code/prices.py"
    with code.open("a") as f:
        f.write("""
from ionbus_parquet_cache.data_cleaner import DataCleaner

class Adjust(DataCleaner):
    def __call__(self, rel):
        return rel.project("Date, Close + 1 as Close")
""")
    with config.open("a") as f:
        f.write("""    cleaning_class_location: code/prices.py
    cleaning_class_name: Adjust
""")
    assert create(config, "--end-date", "2024-01-02") == 0
    config.unlink()
    assert update(tmp_path, "prices") == 0
    assert (
        update(
            tmp_path,
            "prices",
            "--restate",
            "--start-date",
            "2024-01-02",
            "--end-date",
            "2024-01-03",
        )
        == 0
    )
    prices = ipc.DatedParquetDataset.open(tmp_path, "prices")
    assert prices.read_data().sort_values("Date").Close.tolist() == [
        11,
        21,
        31,
        41,
    ]
    assert prices.cache_history()[0].operation == "restate"


def test_only_selected_dataset_is_opened(config, tmp_path):
    assert create(config, "--end-date", "2024-01-02") == 0
    (tmp_path / "broken").mkdir()
    (tmp_path / "broken/latest").write_text("invalid")
    assert update(tmp_path, "prices") == 0
    assert update(tmp_path) == 1


def test_v2_rejects_legacy_source(config, tmp_path):
    meta = tmp_path / "legacy/_meta_data"
    meta.mkdir(parents=True)
    (meta / "legacy_1H4DW00.pkl.gz").touch()
    config.write_text("""datasets:
  replica:
    source_class_name: DPDSource
    source_init_args: {dpd_name: legacy}
""")
    assert create(config) == 1
    assert not (tmp_path / "replica/latest").exists()
