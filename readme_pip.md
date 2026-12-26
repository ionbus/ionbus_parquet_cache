# IonBus Parquet Cache

Keep dated and reference datasets in local Parquet files. Update a date
range, read a retained snapshot by ID, or synchronize a selection of
datasets between caches.

Version 2 supports Python 3.9 or newer. Run `ionbus-cache --help` to list
commands for managing datasets and site catalogs.
Each dataset publishes its own Parquet manifest and a small `latest`
pointer. Readers stay on their selected snapshot until refreshed. Assign
one writer to each dataset.

## Read an existing cache

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry()
registry.add_cache("market", "/data/market")
prices = registry.read_data("market:Daily_prices", start_date="2024-01-01")
```

Use `read_data()` for pandas, `read_data_pl()` for Polars and `to_table()`
for Arrow. The package also includes YAML-driven updates, non-dated
imports, local subsets, retention tools and DuckDB site catalogs.

See the [quick start](https://github.com/ionbus/ionbus_parquet_cache#quick-start)
for a runnable example that creates its own data, or the
[local guide](https://github.com/ionbus/ionbus_parquet_cache/blob/main/docs/design/local_reference.md)
for command examples.

## License

MIT License
