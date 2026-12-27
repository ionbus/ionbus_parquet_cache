# IonBus Parquet Cache API reference for coding assistants

Use the public `ionbus_parquet_cache` API. Start with a PyArrow Dataset
for Polars or DuckDB queries. Use a DataFrame method when the caller wants
the selected rows in memory. See the [Quick Start](README.md#quick-start)
and [local command guide](docs/design/local_reference.md).

## Open one snapshot for Polars and DuckDB

```python
import duckdb
import polars as pl
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry()
registry.add_cache("market", "/data/market")
daily = registry.get_dataset("market:Daily_prices")
if daily is None:
    raise LookupError("Daily_prices")

snapshot = daily.current_suffix
prices = daily.pyarrow_dataset(
    snapshot=snapshot,
    start_date="2024-01-01",
    end_date="2024-01-31",
    filters=[("Ticker", "in", ["ES", "NQ"])],
)

# Polars builds a lazy plan. Collect only the final result.
query = pl.scan_pyarrow_dataset(prices).select("Date", "Ticker", "Close")
frame = query.sort(["Date", "Ticker"]).collect()

# DuckDB can query the same Arrow dataset directly.
with duckdb.connect() as con:
    con.register("prices", prices)
    rows = con.execute("""
        SELECT Ticker, AVG(Close)
        FROM prices GROUP BY Ticker ORDER BY Ticker
    """).fetchall()
```

- For a single call, use `registry.pyarrow_dataset("market:Daily_prices", ...)`.
  Apply inclusive date bounds and [filters](filtering.md) there. Project
  columns in Polars, SQL or `prices.scanner(columns=[...])`. Iterate
  `scanner.to_batches()` for bounded batches. Each query can rescan the files.
- Avoid recursive Parquet globs. The manifest selects the files for one
  snapshot and supplies partition values missing from the stored rows.
  A directory scan can combine several versions of the same data.
- For eager reads, use `registry.to_table()` for Arrow, `registry.read_data_pl()`
  for Polars or `registry.read_data()` for pandas. All three take the
  dataset name and optional `columns=`. The two DataFrame methods also
  accept `instruments=` on dated datasets with an instrument column.

## Lookup, dates and refresh

- Register each local cache under an alias. Use `alias:name` or pass
  `cache_name=` with an unqualified name. Without an alias the first
  matching local cache wins. Within a cache, dated datasets take precedence.
  Use `DatasetType.NON_DATED` to select a reference table explicitly.
- Use `CacheRegistry.instance()` for process-wide registration or a new
  `CacheRegistry()` for independent state. Both read `IBU_PARQUET_CACHE`
  on initialization. Its format is `market|/data/market,team|/data/team`.
- `read_data(date_mode=None)` reads `IBU_PARQUET_DATE_MODE` at
  call time. Choose `arrow`, `datetime` or `python` explicitly to override it.
  The default is `arrow` with pandas 2+ and `datetime` with pandas 1.x.
  Use ISO strings for cache bounds. For equality filters in pandas,
  compare Arrow dates with Python `datetime.date`. Comparisons with
  strings or `pd.Timestamp` can silently return no matches. Choose
  `date_mode="datetime"` for timestamp joins. This setting affects only
  [pandas output](README.md#pandas-calendar-dates).
- Open datasets stay pinned. Check `is_update_available()` and call
  `refresh()` when ready. `registry.refresh_all()` changes shared instances.
  After refreshing, request a new Arrow dataset and rebuild lazy queries
  or re-register DuckDB views. To reproduce a read, keep the snapshot ID
  and ensure the corresponding files are retained.
- Use `get_annotations()`, `get_notes()`, `get_column_descriptions()`
  and `read_provenance()` for metadata. Dated datasets expose
  `cache_history()` for snapshot lineage.
- A normal open reads `latest` and the corresponding manifest. To inspect
  a broken pointer, pass a known `snapshot=` or use `ignore_latest=True`
  for a read-only scan. Preview `ionbus-cache repair ROOT NAME --rebuild-latest
  --dry-run` before changing the pointer.

## Hosted caches and federation

- Register an HTTP(S), `s3://` or `gs://` root with `registry.add_cache()`.
  Use an explicit alias for hosted reads. HTTP needs the `[all]` extra or
  `fsspec` and `aiohttp`. S3 and GCS use native PyArrow clients. Pass a
  configured `filesystem=` for a custom endpoint. Keep secrets out of URLs.
- For [federated search](README.md#federated-catalogs), set
  `IBU_PARQUET_CATALOG` to a local DuckDB file. Refresh site listings with
  `ionbus-cache catalog refresh SOURCE`, then use `registry.search("prices")`.
  Use the returned alias in `registry.pyarrow_dataset("example_market:Daily_prices")`.
  Catalog refresh and dataset refresh are independent. Searches can continue
  during a refresh. Local catalog writers share a lock and atomically
  replace the database after validating a temporary copy.
- Use `registry.pull("example_market:Daily_prices", "/data/copy")`
  for offline use. Hosted pulls require named datasets and fetch only
  snapshot references. Latest and explicit ID reads require no listing.
  Full history requires listing access.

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
| Publish local snapshots to S3 or GCS | `ionbus-cache sync push ROOT BUCKET_URI --dataset NAME --dry-run` |
| Retire history | `ionbus-cache cleanup ROOT NAME --keep-last 5 --grace-seconds 3600` |
| Publish a trim, undo or rollback | `ionbus-cache restore` |
| Rename a dataset | `ionbus-cache rename ROOT OLD NEW` |
| Advertise selected datasets | `ionbus-cache publish SITE_YAML OUTPUT` |

Cleanup, restore and rename preview by default and require `--apply` to
write. Update on local or mounted storage. Sync takes the source first,
defaults to the current snapshot and writes unless given `--dry-run`.
Use `--snapshot ID` or `--all-snapshots` for history. Local sync and
[cloud pushes](README.md#push-snapshots-to-s3-or-gcs) include cache-wide
YAML and code unless excluded with `--no-yaml` or `--no-code`. Hosted
pulls omit those directories. Use `--verify` to checksum existing files.
Investigate conflicts before considering `--force`. Cloud pushes list the dataset prefix, stage uploads under unique keys
and publish `latest` last. Allow server-side copies and deletion of temporary
objects. After pushing new or relisted datasets, upload the site catalog
separately. Routine snapshot changes need no catalog update. HTTP(S) is
read-only.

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
