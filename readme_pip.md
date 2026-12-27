# IonBus Parquet Cache

Open versioned Parquet snapshots as PyArrow datasets and query them
with Polars or DuckDB. Search across sites with federated
DuckDB catalogs and pull selected snapshots for offline use. Parquet
manifests and Arrow schemas make it possible to build readers in other
languages.

Version 2 supports Python 3.9 or newer. Run `ionbus-cache --help` to list
commands for managing datasets and site catalogs.
Each dataset publishes its own Parquet manifest and a small `latest`
pointer. Readers stay on their selected snapshot until refreshed. Assign
one writer to each dataset.

## Installation

```bash
python -m pip install ionbus-parquet-cache
```

For HTTP and HTTPS reads and pulls, use
`python -m pip install "ionbus-parquet-cache[all]"`.
S3 and Google Cloud Storage use PyArrow builds with the corresponding
native clients. Update locally and publish to either service with `ionbus-cache sync push`.

## Read an existing cache

```python
import polars as pl
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry()
registry.add_cache("market", "/data/market")
prices = registry.pyarrow_dataset("market:Daily_prices", start_date="2024-01-01")
frame = pl.scan_pyarrow_dataset(prices).select("Date", "Ticker", "Close").collect()
```

Pass the same dataset to `con.register("prices", prices)` on a DuckDB
connection to query it with SQL. Use `read_data()` for pandas, `read_data_pl()` for Polars and `to_table()`
for Arrow. The package also includes YAML-driven updates, non-dated
imports, local subsets, retention tools and DuckDB site catalogs.

See the [quick start](https://github.com/ionbus/ionbus_parquet_cache#quick-start)
for reading and updating a cache, or the
[local guide](https://github.com/ionbus/ionbus_parquet_cache/blob/main/docs/design/local_reference.md)
for command examples.

## License

MIT License
