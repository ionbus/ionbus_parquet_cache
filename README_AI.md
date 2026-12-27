# IonBus Parquet Cache API reference for coding assistants

Use the public `ionbus_parquet_cache` package. Use local or mounted paths
for updates, then publish with `ionbus-cache sync push` to S3 or GCS. Read and pull HTTP(S), S3 and GCS datasets by explicit alias.
See [hosted caches](README.md#hosted-caches) and
[federated catalogs](README.md#federated-catalogs). See the [Quick Start](README.md#quick-start) and
[local command guide](docs/design/local_reference.md).

## Read a dataset

```python
from ionbus_parquet_cache import CacheRegistry, DatedParquetDataset

registry = CacheRegistry()
registry.add_cache("market", "/data/market")
daily = registry.get_dataset("market:Daily_prices")
if daily is None:
    raise LookupError("Daily_prices")
df = daily.read_data(start_date="2024-01-01", columns=["Date", "Close"])
snapshot = daily.current_suffix
pinned = DatedParquetDataset.open("/data/market", "Daily_prices", snapshot=snapshot)
```

- Register each local cache under an alias. Use `alias:name` or pass
  `cache_name=` with an unqualified name. Without an alias the first
  matching cache wins. Within a cache, dated datasets take precedence.
  Use `DatasetType.NON_DATED` to select a reference table explicitly.
- Use `CacheRegistry.instance()` for process-wide registration or a new
  `CacheRegistry()` for independent state. Both read `IBU_PARQUET_CACHE`
  on initialization. Its format is `market|/data/market,team|/data/team`.
- Use `read_data()` for pandas, `read_data_pl()` for Polars, `to_table()`
  for Arrow or `pyarrow_dataset()` for a dataset. Apply [filters](filtering.md)
  before materializing large results. Sort explicitly if order matters.
- `read_data(date_mode=None)` reads `IBU_PARQUET_DATE_MODE` at
  call time. Choose `arrow`, `datetime` or `python` explicitly to override it.
  The default is `arrow` with pandas 2+ and `datetime` with pandas 1.x.
  See [pandas calendar dates](README.md#pandas-calendar-dates).
- Dated data uses Arrow calendar dates. Pass ISO date strings for bounds.
  Use `instruments=` when the dataset has an instrument column.
- Open datasets stay pinned. Check `is_update_available()` and call
  `refresh()` when ready. `registry.refresh_all()` changes shared instances.
  To reproduce a read, keep the snapshot ID and ensure it is retained.
- Use `get_annotations()`, `get_notes()`, `get_column_descriptions()`
  and `read_provenance()` for metadata. Dated datasets expose
  `cache_history()` for snapshot lineage.
- A normal open reads `latest` and the corresponding manifest. To inspect
  a broken pointer, pass a known `snapshot=` or use `ignore_latest=True`
  for a read-only scan. Preview `ionbus-cache repair ROOT NAME --rebuild-latest
  --dry-run` before changing the pointer.

## Publish and maintain

Assign **one writer per dataset**, including maintenance and inbound sync.
Independent datasets may update concurrently. Readers can hold older
snapshots, so allow enough grace before retiring history.

| Operation | API or command |
|---|---|
| Create a dated dataset | Construct `DatedParquetDataset(cache_dir=root, name=name)` and call `update(source)` |
| Update an existing dataset | Use `DatedParquetDataset.open(root, name)` or `ionbus-cache update ROOT NAME` |
| Apply trusted YAML settings | `ionbus-cache create FILE NAME` |
| Import a complete reference table | `NonDatedParquetDataset.import_snapshot(path)` on an instance or `ionbus-cache import ROOT NAME PATH` |
| Create a dated subset | `from ionbus_parquet_cache import local_subset` then `local_subset(spec_path)`, or `ionbus-cache subset FILE` |
| Copy selected snapshots | `ionbus-cache sync pull SOURCE DEST --dataset NAME --dry-run` |
| Retire history | `ionbus-cache cleanup ROOT NAME --keep-last 5 --grace-seconds 3600` |
| Publish a trim, undo or rollback | `ionbus-cache restore` |
| Rename a dataset | `ionbus-cache rename ROOT OLD NEW` |
| Advertise selected datasets | `ionbus-cache publish SITE_YAML OUTPUT` |

Cleanup, restore and rename preview by default and require `--apply` to
write. Sync uses source first for both directions. It copies YAML and code
unless excluded with `--no-yaml` or `--no-code`. Use `--verify` to checksum
existing files. Investigate conflicts before considering `--force`.

## Extend the package

Implement [DataSource](README.md#writing-a-datasource) for new providers
and [DataCleaner](README.md#data-cleaning) for transformations. Capture
settings in [dataset YAML](README.md#yaml-configuration). Review configured
code before running an update, including previews. Resolve credentials
outside the cache. Saved configuration, notes, annotations and JSON
provenance can travel with a snapshot.

A site publishes one DuckDB catalog for its caches. Read it with
`ionbus_parquet_cache.site_catalog.read_catalog(path)`. Resolve current
snapshots at the dataset level. A routine data update leaves the catalog
unchanged.
