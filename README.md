# IonBus Parquet Cache

![IonBus Parquet Cache](ionbus_parquet_cache.png)

IonBus Parquet Cache manages versioned Parquet datasets in Python. Open a
snapshot as a **PyArrow Dataset**, narrow it to the dates and rows you need,
then [query it with Polars or DuckDB](#quick-start). You can work with
large datasets without loading the full table into a pandas DataFrame.

- **Update data incrementally.** Add a day of prices or correct a date range
  without rewriting the entire dataset.
- **Reproduce an analysis.** Read the same [snapshot](#reading-from-historical-snapshots)
  again, even after someone publishes an update.
- **Search across sites.** [Federated catalogs](#federated-catalogs) let you
  search independent caches offline, then read a dataset from the site you
  choose or [copy it locally](#pull-hosted-snapshots-for-offline-use).
- **Build readers in other languages.** Each snapshot lists its files in a
  Parquet manifest and describes its columns with an Arrow schema. That gives
  [an R or C++ reader](#reading-a-snapshot-without-python) the information
  it needs to open the snapshot without Python.

[Installation](#installation) · [Quick Start](#quick-start) · [Reading Data](#reading-data) · [Updating Data](#updating-data) · [CLI Tools](#cli-tools)

<details>
<summary><strong>Full table of contents</strong></summary>

- [Installation](#installation)
- [Key Concepts](#key-concepts)
- [Quick Start](#quick-start)
  - [Reading an existing dataset](#reading-an-existing-dataset)
  - [Analyze with Polars](#analyze-with-polars)
  - [Query with DuckDB](#query-with-duckdb)
  - [Read into pandas](#read-into-pandas)
  - [Creating and updating datasets](#creating-and-updating-datasets)
- [Reading Data](#reading-data)
  - [Basic reading](#basic-reading)
  - [Two workflows with CacheRegistry](#two-workflows-with-cacheregistry)
  - [Filtering data](#filtering-data)
  - [Scanning Arrow batches](#scanning-arrow-batches)
  - [Pandas calendar dates](#pandas-calendar-dates)
  - [Checking for updates](#checking-for-updates)
  - [Cache invalidation](#cache-invalidation)
  - [Reading from historical snapshots](#reading-from-historical-snapshots)
  - [Snapshot history and provenance](#snapshot-history-and-provenance)
  - [Reading non-dated (reference) data](#reading-non-dated-reference-data)
- [Dataset Types](#dataset-types)
  - [DatedParquetDataset (DPD)](#datedparquetdataset-dpd)
  - [NonDatedParquetDataset (NPD)](#nondatedparquetdataset-npd)
  - [Search order and naming conventions](#search-order-and-naming-conventions)
  - [Specifying dataset type](#specifying-dataset-type)
- [Using Multiple Caches](#using-multiple-caches)
  - [Auto-loading caches from an environment variable](#auto-loading-caches-from-an-environment-variable)
  - [Hosted caches and site catalogs](#hosted-caches-and-site-catalogs)
- [Updating Data](#updating-data)
  - [Creating a new dataset (from YAML)](#creating-a-new-dataset-from-yaml)
  - [Routine updates (from metadata)](#routine-updates-from-metadata)
  - [Backfill (add historical data)](#backfill-add-historical-data)
  - [Restate (fix bad data)](#restate-fix-bad-data)
- [Writing a DataSource](#writing-a-datasource)
  - [Minimal example](#minimal-example)
  - [With chunking for large datasets](#with-chunking-for-large-datasets)
  - [Post-update bookkeeping](#post-update-bookkeeping)
  - [Snapshot provenance](#snapshot-provenance)
  - [Built-in sources](#built-in-sources)
  - [Packaging DataSources in installed modules](#packaging-datasources-in-installed-modules)
- [Credentials and Secrets](#credentials-and-secrets)
- [YAML Configuration](#yaml-configuration)
  - [Basic example](#basic-example)
  - [With data transformations](#with-data-transformations)
  - [Annotations](#annotations)
  - [Notes](#notes)
  - [Column descriptions](#column-descriptions)
  - [Configuration reference](#configuration-reference)
- [Data Cleaning](#data-cleaning)
- [Instrument Hash Bucketing](#instrument-hash-bucketing)
  - [What is it and when to use it?](#what-is-it-and-when-to-use-it)
  - [Configuration](#configuration)
  - [Reading with an instrument filter](#reading-with-an-instrument-filter)
  - [Incremental updates and bucketed datasets](#incremental-updates-and-bucketed-datasets)
  - [DataSource.get_data() returning None](#datasourceget_data-returning-none)
- [Update Operations](#update-operations)
  - [Snapshots and writers](#snapshots-and-writers)
  - [Reading a snapshot without Python](#reading-a-snapshot-without-python)
  - [Temp directory](#temp-directory)
  - [Update lock](#update-lock)
- [CLI Tools](#cli-tools)
  - [ionbus-cache create](#ionbus-cache-create)
  - [ionbus-cache update](#ionbus-cache-update)
  - [ionbus-cache subset](#ionbus-cache-subset)
  - [ionbus-cache import](#ionbus-cache-import)
  - [ionbus-cache cleanup](#ionbus-cache-cleanup)
  - [ionbus-cache sync](#ionbus-cache-sync)
  - [Sync Functions](#sync-functions)
  - [ionbus-cache repair](#ionbus-cache-repair)
  - [ionbus-cache restore](#ionbus-cache-restore)
  - [ionbus-cache rename](#ionbus-cache-rename)
  - [ionbus-cache publish and catalog](#ionbus-cache-publish-and-catalog)
- [Common Patterns](#common-patterns)
  - [Detecting new data](#detecting-new-data)
    - [Refreshing a single dataset](#refreshing-a-single-dataset)
    - [Refreshing all datasets](#refreshing-all-datasets)
    - [Polling for updates in a loop](#polling-for-updates-in-a-loop)
  - [Setting up a daily update job](#setting-up-a-daily-update-job)
  - [Reading across multiple caches](#reading-across-multiple-caches)
  - [Discovering available datasets](#discovering-available-datasets)
- [Hosted Caches](#hosted-caches)
  - [Performance considerations](#performance-considerations)
  - [Registering a hosted cache](#registering-a-hosted-cache)
  - [HTTP and HTTPS](#http-and-https)
  - [S3](#s3)
  - [Google Cloud Storage](#google-cloud-storage)
  - [Pull hosted snapshots for offline use](#pull-hosted-snapshots-for-offline-use)
  - [Push snapshots to S3 or GCS](#push-snapshots-to-s3-or-gcs)
- [Federated Catalogs](#federated-catalogs)
  - [Search site catalogs offline](#search-site-catalogs-offline)
  - [Optional aliases and authentication](#optional-aliases-and-authentication)

</details>

## Installation

IonBus Parquet Cache requires Python 3.9 or newer. Choose one install
for your environment.

| Installation | PyPI | Conda |
|---|---|---|
| Base | `python -m pip install ionbus-parquet-cache` | `conda install -c conda-forge -c ionbus ionbus-parquet-cache` |
| All, including HTTP and HTTPS | `python -m pip install "ionbus-parquet-cache[all]"` | `conda install -c conda-forge -c ionbus ionbus-parquet-cache-all` |

The base package supports local caches and federated catalog search.
S3 and GCS reads use the native clients in your PyArrow build. To add
HTTP support to an existing installation, install `fsspec` and `aiohttp`.

Import the package in Python.

```python
import ionbus_parquet_cache
```

[Upgrading an existing 1.x cache](UPGRADING.md) · [Release instructions](RELEASING.md)

## Key Concepts

| Concept | What it means |
|---------|---------------|
| **Snapshot** | A versioned view of your dataset at a point in time |
| **Date partition** | Data is organized by year, quarter, month, week, or day |
| **DataSource** | A class you write to fetch data from your source (API, database, files) |
| **Cache** | A directory containing datasets and their metadata |
| **Site** | A collection of independent caches described by a shared catalog |

## Quick Start

### Reading an existing dataset

Suppose you want the average closing price for each ticker in January.
Start with a cache containing `Daily_prices` and columns `Date`, `Ticker`
and `Close`. Replace `/data/market` with your cache root. The
[reference cache](docs/design/local_reference.md) uses this layout.

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry()
registry.add_cache("market", "/data/market")

prices = registry.pyarrow_dataset(
    "market:Daily_prices",
    start_date="2024-01-01",
    end_date="2024-01-31",
    filters=[("Ticker", "in", ["ES", "NQ"])],
)
print(prices.schema)
```

The cache uses the snapshot manifest to select the right files and
reconstruct partition columns such as `Date`. Scanning every Parquet file
under the directory can mix historical versions and duplicate rows.
The date bounds are inclusive. Arrow can skip partitions outside the range
before reading rows.

Choose either example below. Both use the same `prices` dataset and return
one row per matching ticker.

### Analyze with Polars

Build a lazy query and call `collect()` when you want the result.

```python
import polars as pl

averages = (
    pl.scan_pyarrow_dataset(prices)
    .group_by("Ticker")
    .agg(pl.col("Close").mean().alias("avg_close"))
    .sort("Ticker")
    .collect()
)
print(averages)
```

### Query with DuckDB

Register the Arrow dataset as a view on a DuckDB connection. You can run
SQL directly against it without importing the prices into a database.

```python
import duckdb

with duckdb.connect() as con:
    con.register("january_prices", prices)
    averages = con.execute("""
        SELECT Ticker, AVG(Close) AS avg_close
        FROM january_prices
        GROUP BY Ticker
        ORDER BY Ticker
    """).fetchall()
print(averages)
```

### Read into pandas

For a DataFrame, pass the selection and desired columns to `read_data()`.

```python
df = registry.read_data(
    "market:Daily_prices",
    start_date="2024-01-01",
    end_date="2024-01-31",
    filters=[("Ticker", "in", ["ES", "NQ"])],
    columns=["Date", "Ticker", "Close"],
)
```

> [!WARNING]
> **Pandas date comparisons can silently return no matches.** ISO strings
> work for `start_date` and `end_date` above. In the returned DataFrame,
> pandas 2+ defaults to Arrow dates. Comparing them with a string or
> `pd.Timestamp` can return an empty DataFrame even when the day is present.
> Use `df[df["Date"] == datetime.date(2024, 1, 3)]` after `import datetime`.
> To use `pd.Timestamp` instead, pass `date_mode="datetime"` to `read_data()`
> or set `IBU_PARQUET_DATE_MODE=datetime` for all reads. This is the default
> on pandas 1.x. See [Pandas calendar dates](#pandas-calendar-dates).

### Creating and updating datasets

Save a [DataSource](#writing-a-datasource) in the cache’s `code/` directory and describe it in a [YAML configuration](#yaml-configuration).

```bash
# Create the dataset
ionbus-cache create /path/to/cache/yaml/my_dataset.yaml my_dataset

# Update it using the saved configuration
ionbus-cache update /path/to/cache my_dataset
```

## Reading Data

The following examples assume an existing cache with a dated
`md.futures_daily` dataset and a non-dated `ref.instrument_master` dataset.

### Basic reading

| What you want | Method |
|---|---|
| A lazy scan for Polars, DuckDB or PyArrow | `registry.pyarrow_dataset(name, ...)` |
| An in-memory Arrow table | `registry.to_table(name, columns=...)` |
| A Polars DataFrame | `registry.read_data_pl(name, columns=...)` |
| A pandas DataFrame | `registry.read_data(name, columns=...)` |

Pass date bounds, filters and an optional `snapshot=` to the cache. With
`pyarrow_dataset()`, select columns in the consumer. For example, the
following query reads two columns into an Arrow table.

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance(cache="/path/to/cache")
futures = registry.pyarrow_dataset("md.futures_daily", start_date="2024-01-01")
table = futures.to_table(columns=["Date", "Close"])
```

For pandas, these examples show how to limit rows and columns.

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance(cache="/path/to/cache")

# Read all data from a dataset
df = registry.read_data("md.futures_daily")

# Read with date range
df = registry.read_data(
    "md.futures_daily",
    start_date="2024-01-01",
    end_date="2024-03-31",
)

# Read specific columns only
df = registry.read_data(
    "md.futures_daily",
    start_date="2024-01-01",
    columns=["Date", "Symbol", "Close", "Volume"],
)
```

### Two workflows with CacheRegistry

**Workflow 1: Read via registry (convenience)**

Use `registry.read_data()` for straightforward single reads:

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance(cache="/path/to/cache")

# Read data, one call at a time
df1 = registry.read_data("md.futures_daily", start_date="2024-01-01")
df2 = registry.read_data("md.futures_daily", start_date="2024-02-01")
df3 = registry.read_data("different_dataset")

# Refresh all when needed
if registry.refresh_all():
    print("New data available")
```

**Workflow 2: Grab a dataset instance for repeated use**

Get a dataset instance from the registry when you plan to use it repeatedly
or compare different snapshots:

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance(cache="/path/to/cache")

# Grab a dataset instance
dpd = registry.get_dataset("md.futures_daily")

# Use it repeatedly
df_jan = dpd.read_data(start_date="2024-01-01", end_date="2024-01-31")
df_feb = dpd.read_data(start_date="2024-02-01", end_date="2024-02-28")

# Control refresh behavior for this instance
if dpd.is_update_available():
    dpd.refresh()
```

**Comparing different snapshots or caches**

Register multiple caches and read from each:

```python
from ionbus_parquet_cache import CacheRegistry

# Register both caches in the singleton registry
registry = CacheRegistry.instance(
    prod="/prod/cache",
    archive="/archive/cache"
)

# Get current version from prod cache
current_dpd = registry.get_dataset("md.futures_daily", cache_name="prod")
df_current = current_dpd.read_data(start_date="2024-01-01")

# Get old version from archive cache (can specify snapshot)
archive_dpd = registry.get_dataset("md.futures_daily", cache_name="archive")
df_old = archive_dpd.read_data(
    snapshot="0T4DW00",  # specific old snapshot
    start_date="2024-01-01"
)

# Compare the two
print(f"Current rows: {len(df_current)}")
print(f"Old rows: {len(df_old)}")
```

### Filtering data

Use the `filters` parameter to filter rows. Filters use tuple syntax: `(column, operator, value)`.

```python
# Filter on any column
futures = registry.pyarrow_dataset(
    "md.futures_daily",
    start_date="2024-01-01",
    filters=[("FutureRoot", "in", ["ES", "NQ"])],
)

# Multiple filters (ANDed together)
futures = registry.pyarrow_dataset(
    "md.futures_daily",
    start_date="2024-01-01",
    filters=[
        ("FutureRoot", "=", "ES"),
        ("Volume", ">", 1000000),
    ],
)
```

Supported operators: `=`, `==`, `!=`, `>`, `>=`, `<`, `<=`, `in`, `not in`

For complex filtering with AND/OR combinations, see [filtering.md](filtering.md).

### Scanning Arrow batches

For a calculation that can run a batch at a time, project only the columns
you need. Here the filter uses `FutureRoot`, but the batches contain only
`Date` and `Close`.

```python
futures = registry.pyarrow_dataset(
    "md.futures_daily",
    start_date="2024-01-01",
    end_date="2024-03-31",
    filters=[("FutureRoot", "in", ["ES", "NQ"])],
)
scanner = futures.scanner(columns=["Date", "Close"], batch_size=65_536)
missing_closes = sum(batch.column("Close").null_count for batch in scanner.to_batches())
```

Set date bounds and known filters on the cache before handing the dataset
to [Polars](#analyze-with-polars) or [DuckDB](#query-with-duckdb).
This lets Arrow prune partitions even when the downstream engine cannot
push a particular predicate into the scan. Each scan can read the files
again. If a small selection fits in memory and you plan to reuse it,
materialize it once with `to_table()`.

### Pandas calendar dates

A dataset date represents a calendar day. January 3 has no time of day
or time zone. On pandas 2 and newer we default to Arrow dates to preserve
that meaning and support `.dt` operations. Use Python `datetime.date` values
for comparisons. If your workflow relies on pandas timestamps for joins,
comparisons or resampling, choose `datetime` for timezone-free midnight
timestamps.

`read_data(date_mode=None)` checks
`IBU_PARQUET_DATE_MODE` on every read. An explicit argument takes priority.
An empty or whitespace-only environment variable counts as unset.
The default is `arrow` on pandas 2.0 and newer and `datetime` on pandas 1.x.
The setting applies to every Arrow calendar date column in
dated and non-dated datasets. Timestamp columns keep their usual types.

| Mode | pandas representation | When to use it |
|---|---|---|
| `arrow` | Arrow-backed dates with `.dt` access and Python date scalars | Calendar arithmetic on pandas 2.0 or newer |
| `datetime` | Timezone-naive `datetime64` at midnight | Comparisons with pandas timestamps |
| `python` | Python `datetime.date` objects | Code expecting object columns |

**Match the comparison value to the column type.** Comparing an Arrow date
to a `pd.Timestamp` or an ISO date string can silently return no matches.
Comparing a pandas datetime column to a Python `date` can do the same.

```python
from datetime import date
import pandas as pd

# Arrow dates on pandas 2+ and Python dates both compare with date objects.
prices = registry.read_data("md.futures_daily", date_mode="arrow")
selected = prices[prices.Date == date(2024, 1, 3)]

# Use datetime for timestamp comparisons, joins with datetime columns or resampling.
prices = registry.read_data("md.futures_daily", date_mode="datetime")
selected = prices[prices.Date == pd.Timestamp("2024-01-03")]
```

For a single day, you can also filter during the read with
`start_date="2024-01-03", end_date="2024-01-03"` in any mode.
To use pandas datetimes by default, set this in your shell.

```bash
export IBU_PARQUET_DATE_MODE=datetime
```

An unsupported value raises a validation error. This choice changes only
pandas output. It leaves stored files, Arrow tables and Polars reads unchanged.

### Checking for updates

```python
# Get a dataset reference
dpd = registry.get_dataset("md.futures_daily")

# Check for and load new data in one call
if dpd.refresh():
    print("New data loaded!")

# Or refresh all datasets at once (useful in long-running notebooks)
if registry.refresh_all():
    print("Some datasets were updated!")

# Get dataset info
summary = dpd.summary()
print(f"Date range: {summary['cache_start_date']} to {summary['cache_end_date']}")
print(f"Files: {summary['file_count']}")
```

### Cache invalidation

When `refresh()` detects new data, it automatically clears the internal read cache
to ensure subsequent reads use fresh data. You can also manually invalidate the cache:

```python
dpd = registry.get_dataset("my_dataset")

# Manual cache invalidation (next read will reload from disk)
dpd.invalidate_read_cache()

# View dataset summary with fresh snapshots discovered
# WARNING: This mutates cached DPD instances!
df = registry.data_summary(refresh_and_possibly_change_loaded_caches=True)
```

**Important:** The `refresh_and_possibly_change_loaded_caches` parameter in
`data_summary()` discovers new snapshots and reloads metadata, which changes
the behavior of cached DPD instances. Only use this if you have no active
references to DPD instances and understand that existing reads will now return
different data.

### Reading from historical snapshots

Each published snapshot has a seven-character ID, such as `0T4DW00`.
Record that ID alongside an analysis so you can reopen the same files
while the snapshot is retained. `get_latest_snapshot()` returns the
registry's current selection, which stays pinned until refreshed.

```python
suffix = registry.get_latest_snapshot("md.futures_daily")
current = registry.pyarrow_dataset("md.futures_daily", snapshot=suffix)
older = registry.pyarrow_dataset("md.futures_daily", snapshot="0T4DW00")
print(current.count_rows(), older.count_rows())

# The same historical selection works with eager reads.
table = registry.to_table("md.futures_daily", snapshot="0T4DW00")
df_pl = registry.read_data_pl("md.futures_daily", snapshot="0T4DW00")
df = registry.read_data("md.futures_daily", snapshot="0T4DW00")
```

After a refresh, request a new Arrow dataset for the latest snapshot.
Existing Polars plans and DuckDB views still refer to the dataset you
gave them. Rebuild the plan or register the new dataset before querying it.

### Snapshot history and provenance

DPD snapshots include lineage metadata describing how each snapshot was
produced. Use `cache_history()` to walk backward from the current snapshot, or
from a specific snapshot, through each snapshot's `base_snapshot` link.

```python
dpd = registry.get_dataset("md.futures_daily")

# Newest to oldest lineage entries for the current snapshot
history = dpd.cache_history()

for entry in history:
    print(entry.snapshot, entry.operation, entry.base_snapshot)

# The registry exposes the same API
history = registry.cache_history("md.futures_daily", snapshot="0T4DW01")
```

Lineage records include the operation (`initial`, `update`, `backfill`,
`restate`, or `unknown`), the base snapshot, the first snapshot in the cache
lineage, requested/added/rewritten date ranges, and optional instrument scope.
Snapshots without lineage return a history entry with
`status="missing_lineage"` instead of failing.

If a DPD DataSource stores external snapshot provenance, or an NPD import
supplies a provenance file, normal data reads and metadata loads do not load
that payload. Load it explicitly when needed:

```python
provenance = dpd.read_provenance()
npd = registry.get_dataset("ref.instrument_master")
provenance = npd.read_provenance()
provenance = registry.read_provenance("md.futures_daily", snapshot="0T4DW01")
```

If a snapshot has no external provenance sidecar, `read_provenance()` returns
an empty dictionary.

### Reading non-dated (reference) data

```python
# Get reference data (no date filtering)
npd = registry.get_dataset("ref.instrument_master")
df = npd.read_data()

# Or directly through registry
df = registry.read_data("ref.instrument_master")

# Read from a specific historical snapshot
df = registry.read_data("ref.instrument_master", snapshot="0T4DW00")
```

## Dataset Types

### DatedParquetDataset (DPD)

For time-series data that grows over time. Data is partitioned by date (year, quarter, month, week, or day) and optionally by additional columns.

Examples include daily prices, minute bars, trade logs and sensor readings.

```python
# Reading a DPD
dpd = registry.get_dataset("md.futures_daily")
df = dpd.read_data(start_date="2024-01-01", end_date="2024-03-31")
```

### NonDatedParquetDataset (NPD)

For reference/static data that is replaced entirely on each update. No date partitioning.

Examples include an instrument master, exchange calendars and lookup tables.

```python
# Reading an NPD
npd = registry.get_dataset("ref.instrument_master")
df = npd.read_data()
```

Import externally produced NPD snapshots from a parquet file or directory:

```bash
ionbus-cache import \
    /path/to/cache ref.instrument_master /source/instruments.parquet
```

Attach optional notes, annotations, column descriptions, and explicit
provenance when importing:

```bash
ionbus-cache import \
    /path/to/cache ref.instrument_master /source/instruments.parquet \
    --info-file /source/instruments.info.yaml \
    --provenance-file /source/instruments.provenance.yaml
```

### Search order and naming conventions

For an unqualified name like `md.futures_daily`, the registry checks local
caches in registration order. Within each cache it tries the dated dataset
first, then the non-dated dataset. A non-dated match in the first cache
therefore wins over a dated match in the second. An unavailable local root
raises an error. Use an explicit alias for a hosted cache.

A prefix can help distinguish datasets with similar names.

| Prefix | Description | Example |
|--------|-------------|---------|
| `md.` | Market data | `md.futures_daily`, `md.equity_prices` |
| `ref.` | Reference/static data | `ref.instrument_master`, `ref.exchange_calendar` |
| `der.` | Derived/computed data | `der.volatility_surface`, `der.risk_factors` |
| `alt.` | Alternative data | `alt.sentiment_scores`, `alt.weather` |

### Specifying dataset type

Pass `dataset_type` to `get_dataset()` to restrict the search to one type.
Then read from the returned dataset.

```python
from ionbus_parquet_cache import CacheRegistry, DatasetType

registry = CacheRegistry.instance(cache="/path/to/cache")

# Only search for dated datasets
dpd = registry.get_dataset("md.prices", dataset_type=DatasetType.DATED)

# Only search for non-dated datasets
npd = registry.get_dataset("ref.instruments", dataset_type=DatasetType.NON_DATED)

# Then read from the specific dataset
df = dpd.read_data(start_date="2024-01-01")
```

## Using Multiple Caches

Register local directories in priority order. To read from a particular
cache, qualify the name with its alias or pass `cache_name=`.

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance(
    local="/data/cache",
    team="/mnt/team/cache",
    firm="gs://my-bucket/parquet-cache",
)

# First local match
df = registry.read_data("md.futures_daily", start_date="2024-01-01")

# Summary of datasets in local caches
print(registry.data_summary())

# Choose a cache explicitly
team_prices = registry.read_data("team:md.futures_daily")
firm_prices = registry.read_data("md.futures_daily", cache_name="firm")
```

### Auto-loading caches from an environment variable

Set `IBU_PARQUET_CACHE` to pre-register caches without any code change. The
registry reads this variable on first instantiation.

Format: `name|location,name|location`

```bash
# Local paths
export IBU_PARQUET_CACHE="local|/data/cache,team|/mnt/team/cache"

# Mix of local and GCS
export IBU_PARQUET_CACHE="local|/data/cache,prod|gs://my-bucket/parquet-cache"
```

```python
# No arguments needed — caches loaded from IBU_PARQUET_CACHE automatically
registry = CacheRegistry.instance()
df = registry.read_data("md.futures_daily")
```

### Hosted caches and site catalogs

Use [Hosted Caches](#hosted-caches) to read from HTTP, HTTPS, S3 or GCS
when you know the cache root. If a site publishes a catalog, see
[Federated Catalogs](#federated-catalogs) to search for datasets offline
and register caches by site and name.

See [Performance considerations](#performance-considerations) for help
choosing between remote reads and a local copy.

## Updating Data

**Assign one writer per dataset.** Different datasets can update concurrently.
Serialize updates, imports, incoming syncs, repair, cleanup, restore and
rename for the same dataset. An optional update lock does not coordinate
all these operations. Allow readers time to finish before retiring history.

Use `ionbus-cache create` to configure a dated dataset, `ionbus-cache update`
to refresh it, and [`ionbus-cache import`](#ionbus-cache-import) to replace a
reference table. Run updates locally. Review source and cleaner code before
running a YAML creation or update, even with `--dry-run`.

### Creating a new dataset (from YAML)

```bash
# Create a specific dataset defined in YAML
ionbus-cache create /path/to/config.yaml md.futures_daily

# Create all datasets defined in the YAML file
ionbus-cache create /path/to/config.yaml
```

### Routine updates (from metadata)

After creation, the snapshot stores the configuration for routine updates.

```bash
# Update all existing datasets
ionbus-cache update /path/to/cache

# Update specific dataset
ionbus-cache update /path/to/cache md.futures_daily

# Preview without making changes
ionbus-cache update /path/to/cache --dry-run --verbose
```

### Backfill (add historical data)

```bash
# Fetch data back to 2020 (preserves existing data)
ionbus-cache update /path/to/cache md.futures_daily \
    --backfill --start-date 2020-01-01
```

### Restate (fix bad data)

```bash
# Replace data for a date range
ionbus-cache update /path/to/cache md.futures_daily \
    --restate --start-date 2024-01-15 --end-date 2024-01-20
```

## Writing a DataSource

A `DataSource` tells the library how to fetch data from your source (API, database, files). Save it in `cache/code/`.

### Minimal example

```python
# code/my_source.py
from ionbus_parquet_cache import DataSource, PartitionSpec
import datetime as dt
import pandas as pd

class MySource(DataSource):
    def available_dates(self) -> tuple[dt.date, dt.date]:
        """What date range can this source provide?"""
        return (dt.date(2020, 1, 1), dt.date.today() - dt.timedelta(days=1))

    # prepare() is optional - base class sets start_date, end_date, instruments

    def get_data(self, partition_spec: PartitionSpec) -> pd.DataFrame:
        """Fetch data for one partition."""
        # partition_spec contains:
        #   - start_date, end_date: the date range to fetch
        #   - partition_values: e.g., {"FutureRoot": "ES", "month": "M2024-01"}

        return fetch_from_my_api(
            start=partition_spec.start_date,
            end=partition_spec.end_date,
        )
```

### With chunking for large datasets

```python
class MySource(DataSource):
    # Fetch 30 business days (~6 weeks) at a time to limit memory usage
    chunk_days: int = 30

    def __init__(self, dataset, **kwargs):
        # Known values for partition columns (set in __init__, not class level)
        self.partition_values = {"Exchange": ["NYSE", "CME", "ICE"]}
        super().__init__(dataset, **kwargs)

    def available_dates(self):
        return (dt.date(2020, 1, 1), dt.date.today() - dt.timedelta(days=1))

    # prepare() is optional - base class sets start_date, end_date, instruments

    def get_data(self, partition_spec):
        # Called once per chunk (30 days max)
        return fetch_data(
            partition_spec.start_date,
            partition_spec.end_date,
            partition_spec.partition_values.get("Exchange"),
        )
```

### Post-update bookkeeping

Override `on_update_complete(suffix, previous_suffix)` to run any bookkeeping after all partitions
have been written and the snapshot is published. `suffix` is the new snapshot key, and
`previous_suffix` is the prior snapshot (or None on first update). `self.start_date`,
`self.end_date`, and `self.instruments` are still set from `prepare()` at this
point, so you have full context about what was just run.

```python
class MySource(DataSource):
    def available_dates(self):
        return (dt.date(2020, 1, 1), dt.date.today() - dt.timedelta(days=1))

    def get_data(self, partition_spec):
        return fetch_from_my_api(
            start=partition_spec.start_date,
            end=partition_spec.end_date,
        )

    def on_update_complete(self, suffix: str, previous_suffix: str | None) -> None:
        # previous_suffix is None on the first update of a cache
        write_audit_record(
            snapshot=suffix,
            previous_snapshot=previous_suffix,
            start=self.start_date,
            end=self.end_date,
            source="my_api",
        )
```

Common uses: writing audit trails, recording API call counts or checksums,
updating a separate provenance table, sending a completion notification.

### Snapshot provenance

Use `get_provenance(suffix, previous_suffix)` when you want opaque,
cache-local provenance to travel with a snapshot without being loaded during
normal reads. The default implementation returns `{}`. If your DataSource
returns a non-empty dictionary, the cache writes it as a JSON
sidecar under `_provenance/` and stores only a small reference in snapshot
metadata.

```python
class MySource(DataSource):
    def available_dates(self):
        return (dt.date(2020, 1, 1), dt.date.today() - dt.timedelta(days=1))

    def get_data(self, partition_spec):
        return fetch_from_my_api(
            start=partition_spec.start_date,
            end=partition_spec.end_date,
        )

    def get_provenance(
        self,
        suffix: str,
        previous_suffix: str | None,
    ) -> dict:
        return {
            "api_endpoint": "daily_prices",
            "request_start": self.start_date,
            "request_end": self.end_date,
            "previous_snapshot": previous_suffix,
        }
```

Return `{}` to skip writing a sidecar. The hook must return a dictionary.
Use JSON values, finite numbers, dates and datetimes. Dictionary keys may
be strings or integers. Convert tuples, sets and custom objects to supported
values before publication.

### Built-in sources

For common cases, you don't need to write a DataSource:

**HiveParquetSource** - Read from existing Hive-partitioned Parquet files:

```yaml
# In your YAML config
source_class_name: HiveParquetSource
source_init_args:
  path: "/data/existing_parquet_files"
  glob_pattern: "**/*.parquet"  # Optional, default
```

Features:
- Auto-discovers partition values from directory structure (`col=value/`)
- Handles string dates, timestamps, and native date types
- Normalizes partition column types automatically

**DPDSource** - Read from another DatedParquetDataset:

```yaml
source_class_name: DPDSource
source_init_args:
  dpd_name: "md.raw_futures"
  dpd_cache_path: "/path/to/source/cache"  # Optional, defaults to target cache
```

Parameters:
- `dpd_name`: Name of the source dataset (required)
- `dpd_cache_path`: Path to the source cache directory. Defaults to the target dataset's cache directory. Only required when the source DPD is in a different cache.
- `dpd_cache_name`: Cache name as used in `CacheRegistry.instance(local=..., team=..., firm=...)`. Only works in programmatic use where the cache was already registered. Not available in CLI tools.

### Packaging DataSources in installed modules

You can package custom DataSources in Python libraries and reference them via the `module://` prefix. This is useful for sharing sources across multiple caches.

```yaml
# In your YAML config
source_location: module://my_library.data_sources
source_class_name: MyDataSource
source_init_args:
  endpoint: "https://api.example.com"
```

To do this:

1. Create a Python package with your DataSource class:
   ```
   my_library/
     __init__.py
     data_sources.py    # Contains MyDataSource class
   ```

2. Install the package:
   ```bash
   pip install my_library
   ```

3. Use the `module://` prefix in your YAML config to reference the class by its importable path.

The `source_location` must use the importable module path (e.g., `module://my_library.data_sources`), not the distribution name on PyPI (which might use hyphens, like `my-library`).

See [Credentials and Secrets](#credentials-and-secrets) for how to pass
secrets safely to packaged DataSources.

## Credentials and Secrets

Do not store credentials, API keys, passwords, tokens, or private key material
in YAML files. YAML configuration is saved into snapshot metadata and may be
copied when caches are synced.

Treat `source_init_args`, `cleaning_init_args`,
`notes`, and `column_descriptions` as non-secret
configuration only: endpoint URLs, timeouts, project names, table names,
dataset notes, column blurbs, and other values that are safe to keep in
metadata.
DataSources and DataCleaners that need secrets should read
them from environment variables or an external credential provider and fail
clearly if a required value is missing.

Treat `annotations` and snapshot provenance sidecars as non-secret cache
artifacts too. They are copied with snapshots and may be readable anywhere the
cache is synced.

```python
import os

from ionbus_parquet_cache import DataSource


class MyDataSource(DataSource):
    def __init__(self, dataset, endpoint: str):
        super().__init__(dataset)
        self.endpoint = endpoint
        self.api_key = os.environ.get("MY_API_KEY")
        if not self.api_key:
            raise ValueError("MY_API_KEY environment variable is not set")
```

## YAML Configuration

Datasets are defined in YAML files under `cache/yaml/`. This separates configuration from code.

### Basic example

```yaml
# yaml/futures.yaml

cache_dir: ".."  # Parent of yaml directory (default)

datasets:
  md.futures_daily:
    description: Daily futures prices
    date_col: Date
    date_partition: month
    partition_columns:
      - FutureRoot
      - month
    sort_columns:
      - Date
      - Symbol

    # Optional editable notes stored with snapshot metadata
    notes: Daily futures data used by risk and research dashboards.

    # Small user-owned structured metadata stored with snapshot metadata
    annotations:
      bitmask_columns:
        StatusFlags:
          1: active
          2: stale
          4: manually_verified

    # Optional human-readable column blurbs stored with snapshot metadata
    column_descriptions:
      Date: Trading date.
      FutureRoot: Futures root symbol.
      StatusFlags: Bitmask of quote state flags.

    # Where to get data
    source_location: code/futures_source.py
    source_class_name: FuturesAPISource
    source_init_args:
      api_url: "https://api.example.com/futures"
```

### With data transformations

```yaml
datasets:
  md.equity_daily:
    description: Daily equity prices (cleaned)
    date_col: PricingDate
    date_partition: month

    source_location: code/equity_source.py
    source_class_name: EquitySource

    # Rename columns from source
    columns_to_rename:
      price_open: Open
      price_close: Close

    # Remove unwanted columns
    columns_to_drop:
      - internal_id
      - load_timestamp

    # Drop rows with null values in these columns
    dropna_columns:
      - Close
      - Volume

    # Remove duplicates
    dedup_columns:
      - PricingDate
      - Symbol
    dedup_keep: last  # keep last occurrence
```

### Annotations

Use `annotations` for small, user-owned information that should be stored with
the cache's captured YAML configuration, such as bitmask definitions, enum
labels, units, or column notes. The parquet cache stores, carries forward, and
checks annotations, but will not use annotations for anything.

Annotations are append-only across a cache lineage. Later snapshots may add
new keys, including nested keys, but may not remove existing keys or change
existing values. For an existing cache, omitting `annotations` carries forward
the previous snapshot's dictionary. Supplying `annotations: {}` is allowed only
when the previous snapshot also has no annotations.

Keep annotations small. Large audit records, source manifests, request logs, or
process graphs belong in snapshot provenance via `DataSource.get_provenance()`.

Read stored annotations from snapshot metadata:

```python
annotations = ds.get_annotations()
old_annotations = ds.get_annotations(snapshot="0T4DW00")
```

The method returns a copy of the current or requested snapshot dictionary, or
`{}` when missing. DPDs store annotations in captured YAML snapshot metadata.
NPDs store them in the manifest using `--info-file` or
`import_snapshot(info=...)`.

### Notes

Use optional `notes` for a short free-form string that should travel with the
dataset's captured YAML configuration. Notes are meant for human context that
is not naturally per-column and does not need the append-only rules of
`annotations`.

```yaml
datasets:
  ref.vendor_instruments:
    notes: Vendor reference file normalized to Quiet symbology identifiers.
```

Notes are optional. If omitted on a later snapshot, the previous string is
carried forward. Explicit updates may replace the string at any time,
including with `notes: ""` to clear visible text. `notes: null` is rejected
because notes cannot be deleted once present.

Read stored notes from snapshot metadata:

```python
notes = ds.get_notes()
old_notes = ds.get_notes(snapshot="0T4DW00")
```

The method returns `str | None`. DPDs store notes in captured YAML snapshot
metadata. NPDs store notes in the manifest. Missing notes
return `None`; an explicit empty string is returned as `""`.

### Column descriptions

Use optional `column_descriptions` for short human-readable blurbs keyed by
public column name. They are stored in the captured YAML configuration inside
snapshot metadata so downstream users can inspect what columns mean.

```yaml
datasets:
  ref.vendor_instruments:
    column_descriptions:
      instrument_id: Quiet symbology_v2 listing-level UUID.
      vendor_instrument_id: Vendor-native instrument identifier.
      vendor_symbol: Vendor ticker-like symbol.
```

Column descriptions are optional and may be partial. If omitted on a later
snapshot, the previous dictionary is carried forward. Explicit updates may add
new column descriptions and may change existing text. Text is only validated as
a string; shortening, rewording, or correcting a description is allowed.
Existing description keys may not be removed within the same cache lineage.
The removal rule is per key: `column_descriptions: {}` is allowed only when the
previous dictionary was empty, because otherwise it removes every existing key.

Read stored column descriptions from snapshot metadata:

```python
descriptions = ds.get_column_descriptions()
old_descriptions = ds.get_column_descriptions(snapshot="0T4DW00")
```

The method returns a copy of the current or requested snapshot dictionary, or
`{}` when missing. DPDs store descriptions in captured YAML snapshot metadata.
NPDs store them in the manifest.

### Configuration reference

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | `str` | (from YAML key) | Dataset name (used as the YAML key under `datasets:`) |
| `description` | `str` | `""` | Human-readable description of the dataset |
| `date_col` | `str` | `"Date"` | Name of the date column in the data |
| `date_partition` | `str` | `"day"` | Partition granularity: `day`, `week`, `month`, `quarter`, `year` |
| `partition_columns` | `list[str]` | `[]` | Columns to partition by (in directory order) |
| `sort_columns` | `list[str]` | `[date_col]` | Sort order within partition files; defaults to `[date_col]` if not provided |
| `repull_n_days` | `int` | `0` | Re-fetch this many recent business days on each update |
| `row_group_size` | `int` | `None` (PyArrow default: 1,048,576 rows) | Maximum rows per Parquet row group. Smaller values enable row-group-level predicate pushdown at the cost of more file metadata. |
| `annotations` | `dict` | `None` | Small user-owned metadata stored in the captured YAML configuration. Append-only across snapshots: additions are allowed, removals and changes are rejected. |
| `notes` | `str` | `None` | Optional free-form dataset notes. Omitted values carry forward; explicit string updates are allowed, including `""`, but `null` is rejected. |
| `column_descriptions` | `dict[str, str]` | `None` | Optional human-readable descriptions keyed by column name. Omitted values carry forward; explicit updates may add or change text but may not remove existing keys. |
| `instrument_column` | `str` | `None` | Column name holding instrument identifiers (e.g., `"ticker"`). Required when `num_instrument_buckets` is set. |
| `num_instrument_buckets` | `int` | `None` | Enable hash bucketing: group tickers into this many bucket directories instead of one directory per ticker. Must be set together with `instrument_column`. |
| `instruments` | `list[str]` | `None` | List of instruments to filter on (uses `instrument_column`) |
| `start_date_str` | `str` | `None` | Override start date (debugging only, format: `"YYYY-MM-DD"`) |
| `end_date_str` | `str` | `None` | Override end date (debugging only, format: `"YYYY-MM-DD"`) |
| `source_location` | `str` | `""` | Location of DataSource class: empty for built-in sources, `code/file.py` for cache-local file, `module://pkg.mod` for installed package |
| `source_class_name` | `str` | required | Name of the DataSource class |
| `source_init_args` | `dict` | `{}` | Non-secret arguments passed to DataSource constructor |
| `use_update_lock` | `bool` | `False` | Set to `True` to opt into local update locking. This does not provide a global lock across VMs or sync jobs. |
| `lock_dir` | `str` | `None` | Optional writable directory for local update lock files. Relative paths are resolved from the cache root. |
| `columns_to_drop` | `list[str]` | `[]` | Columns to remove from the data |
| `columns_to_rename` | `dict[str, str]` | `{}` | Mapping of old column names to new names |
| `dropna_columns` | `list[str]` | `[]` | Drop rows where any of these columns are null |
| `dedup_columns` | `list[str]` | `[]` | Columns to deduplicate on |
| `dedup_keep` | `str` | `"last"` | Which duplicate to keep: `"first"` or `"last"` |
| `cleaning_class_location` | `str` | `None` | Location of DataCleaner class: `code/file.py` for cache-local file or `module://pkg.mod` for installed package. Required when `cleaning_class_name` is set; blank does not resolve to a built-in cleaner. |
| `cleaning_class_name` | `str` | `None` | Name of the DataCleaner class; must inherit from `DataCleaner` |
| `cleaning_init_args` | `dict` | `{}` | Non-secret arguments passed to DataCleaner constructor |

Dataset YAML entries are strict. Unknown dataset keys are configuration errors
instead of being silently ignored.

## Data Cleaning

For complex transformations beyond what YAML provides, create a `DataCleaner` class:

```python
# code/my_cleaner.py
from ionbus_parquet_cache import DataCleaner
import duckdb

class PriceDataCleaner(DataCleaner):
    def __init__(self, dataset, min_price: float = 1.0):
        super().__init__(dataset)
        self.min_price = min_price

    def __call__(self, rel: duckdb.DuckDBPyRelation) -> duckdb.DuckDBPyRelation:
        # Filter out penny stocks
        return rel.filter(f"Close >= {self.min_price}")
```

Reference it in your YAML:

```yaml
datasets:
  md.equity_daily:
    # ... other config ...
    cleaning_class_location: code/my_cleaner.py
    cleaning_class_name: PriceDataCleaner
    cleaning_init_args:
      min_price: 1.0
```

You can also package cleaners in installed modules and reference them with
`module://`:

```yaml
datasets:
  md.equity_daily:
    # ... other config ...
    cleaning_class_location: module://my_library.cleaners
    cleaning_class_name: PriceDataCleaner
    cleaning_init_args:
      min_price: 1.0
```

Use the importable module path, not the package distribution name.

## Instrument Hash Bucketing

### What is it and when to use it?

By default, when a DataSource returns one PartitionSpec per ticker per year, the
cache creates one directory per ticker:

```
eod_prices/
    ticker=AAPL/year=Y2024/...
    ticker=MSFT/year=Y2024/...
    ...  (32,000 directories)
```

With 32,000 tickers this creates a filesystem metadata problem — listing or
opening the dataset directory is slow and inode-hungry.

**Instrument hash bucketing** groups tickers into a fixed number of bucket
directories.  Each ticker is assigned to a bucket by hashing:

```python
bucket = zlib.crc32(ticker.encode()) % num_instrument_buckets
```

The resulting layout is:

```
eod_prices_bucketed/
    __instrument_bucket__=02K/year=Y2024/...  # ~125 tickers per bucket
    __instrument_bucket__=073/year=Y2024/...
    ...  (256 directories, not 32,000)
```

Use bucketing when:
- You have hundreds or thousands of instruments
- Per-ticker directories are causing filesystem performance problems

### Configuration

Set both fields together in YAML:

```yaml
datasets:
  eod_prices_bucketed:
    description: "EOD historical prices, hash-bucketed"
    date_col: date
    date_partition: year
    partition_columns: []      # Do NOT include ticker here
    sort_columns:
      - ticker
      - date
    instrument_column: ticker  # Column holding the ticker identifier
    num_instrument_buckets: 256

    source_location: "code/my_source.py"
    source_class_name: MySource
```

Or in Python:

```python
from ionbus_parquet_cache.dated_dataset import DatedParquetDataset

dpd = DatedParquetDataset(
    cache_dir=Path("/path/to/cache"),
    name="eod_prices_bucketed",
    date_col="date",
    date_partition="year",
    partition_columns=[],      # Do NOT include ticker here
    instrument_column="ticker",
    num_instrument_buckets=256,
)
```

**Constraints:**
- `instrument_column` must NOT appear in `partition_columns` — the library
  manages it internally via `__instrument_bucket__`
- `__instrument_bucket__` is a reserved column name; you cannot use it in
  `partition_columns` or `sort_columns`
- `num_instrument_buckets` is a breaking change: once a dataset is built with
  N buckets, re-opening it with a different count raises `ValidationError`

**Your DataSource subclasses `BucketedDataSource`.** You implement two methods
and the base class handles all bucketing logic transparently:

```python
from ionbus_parquet_cache.data_source import BucketedDataSource

class MySource(BucketedDataSource):
    def get_instruments_for_time_period(
        self, start_date: dt.date, end_date: dt.date
    ) -> list:
        # Return all instruments available for this period.
        # Called once per date partition (e.g. once per year) and cached.
        return self._all_instruments

    def get_data_for_bucket(
        self,
        instruments: list,
        start_date: dt.date,
        end_date: dt.date,
    ) -> pa.Table | None:
        # Fetch and return data for this subset of instruments.
        # Return None if there is no data for this bucket/period.
        ...
```

The base class:
1. Generates `num_buckets × num_date_partitions` specs with zero I/O
2. On first `get_data()` call for a period, calls `get_instruments_for_time_period()`,
   hashes the results into buckets, and caches the mapping for that period
3. Short-circuits empty buckets (returns `None` immediately without calling
   `get_data_for_bucket()`)

### Reading with an instrument filter

When `instrument_column` is configured, use the `instruments` parameter on
`read_data()` or `read_data_pl()` to filter by instrument:

```python
# Single ticker
df = dpd.read_data(instruments="AAPL")

# Multiple tickers (list or set)
df = dpd.read_data(instruments=["AAPL", "MSFT", "GOOGL"])

# Combined with date range
df = dpd.read_data(
    start_date="2023-01-01",
    end_date="2023-12-31",
    instruments=["AAPL", "MSFT"],
)

# Also works with read_data_pl
df_pl = dpd.read_data_pl(instruments="TSLA")
```

The `instruments` filter always applies an exact row-level filter on
`instrument_column`. The column does not need to be part of
`partition_columns` for read-time filtering; it can be a normal physical
column in the Parquet payload.

When bucketing is active, the filter also computes which bucket(s) contain
the requested tickers and prunes to those `__instrument_bucket__` partitions
before applying the exact row-level filter.

Without the `instruments` filter, `read_data()` returns all tickers as normal.

### Incremental updates and bucketed datasets

> **Current limitation:** `update(..., instruments=[...])` raises `ValidationError`
> on bucketed datasets. Writing only a subset of instruments to a bucket file
> would silently overwrite the other instruments already stored in that file.
> Full-universe updates (no `instruments` argument) work correctly. Support for
> partial-instrument updates requires a read-merge path that is not yet
> implemented.

### DataSource.get_data() returning None

A DataSource's `get_data()` may return `None` to skip a request. The cache
keeps the existing file for a skipped partition, even during a restatement.
If a month is fetched in separate date chunks and only the middle chunk
returns `None`, the cached rows for those dates survive. If every request
returns `None`, `update()` returns `None` without publishing a snapshot.

When replacing data in an existing partition, chunks covering the same
date must either all return data or all return `None`. For example, if
ticker A returns data and ticker B skips the same day, the cache cannot
tell which old rows belong to B. The update raises `ValidationError` and
keeps the previous snapshot. This also applies to restatements.

This behavior applies both in non-bucketed and bucketed datasets. In bucketed
mode, the base class short-circuits immediately when a bucket has no instruments
for a period — `get_data_for_bucket()` is never called.

## Update Operations

### Snapshots and writers

A dataset's `latest` file selects an immutable manifest at
`_meta_data/<ID>.parquet`. The manifest lists every data file needed by
that snapshot. Several snapshots can share a file. Optional provenance
lives at `_provenance/<ID>.json`. Normal opens read the pointer and manifest
without listing the history.

An open dataset stays pinned. Check `is_update_available()` or call
`refresh()` to advance it. If `latest` is missing or corrupt, open a known
ID with `snapshot=...` or request a read-only scan with
`ignore_latest=True`. Review the [repair procedure](docs/design/local_reference.md#low-level-storage)
before rebuilding the pointer.

### Reading a snapshot without Python

For example, an R or C++ reader with Parquet and Arrow support can open
`Daily_prices` directly from the cache root.

1. Read the text in `Daily_prices/latest` once. If it says `0T4DW01`,
   open `Daily_prices/_meta_data/0T4DW01.parquet`. For a historical read,
   use the chosen ID directly.
2. Read the manifest's `path` column. Resolve each path relative to
   `Daily_prices/` and read only those files. Scanning the whole directory
   can mix partitions from different snapshots and duplicate rows.
3. To recover the logical schema, read the JSON value under `snapshot`
   in the manifest's Parquet footer metadata. Decode `schema_ipc_base64`
   from Base64, then read the result as a serialized Arrow IPC schema.
4. If a partition column is absent from a data file, use that file's
   `partition_values` from the manifest and apply the logical column type.
   For example, the reference snapshot includes a file under
   `Date=2024-01-02/` whose `Date` value is an Arrow calendar date.

The [manifest implementation](snapshot_manifest.py) defines the inventory
columns and header. The [reference cache](docs/design/local_reference.md)
provides small snapshots for testing a reader. This package supplies the
Python implementation.

### Temp directory

A dated update stages partition files under `<dataset>/_tmp_<suffix>/`.
You can monitor progress there. The writer moves the files into place on
the same filesystem before publishing the manifest and replacing `latest`.
The temporary directory is normally removed on success or failure. After an
interruption, confirm the writer has stopped before removing its staging
directory.

### Update lock

With `use_update_lock=True`, `update()` writes a `<name>_update.lock` file and
removes it on completion. If a second process tries to update the same dataset
while a lock exists, it raises `UpdateLockedError` immediately with the locking
host, PID, age, and instructions for clearing it:

```
UpdateLockedError: Dataset 'eod_prices_bucketed' is locked for update.
  Lock file : /path/to/cache/eod_prices_bucketed/eod_prices_bucketed_update.lock
  Locked by : my-host.local (PID 12345)
  Started   : 2026-04-19T10:30:00 (2.3 minutes ago)

  To remove the lock and allow new updates:
    Shell : rm /path/to/.../eod_prices_bucketed_update.lock
    Python: dpd.clear_update_lock(force=True)
```

Confirm that the writer has stopped before clearing a stale lock.

```python
dpd.clear_update_lock()          # checks PID is dead first (same host only)
dpd.clear_update_lock(force=True)  # unconditional
```

**Configuration options:**

| Parameter | Default | Description |
|-----------|---------|-------------|
| `lock_dir` | `None` (dataset dir) | Override local lock file location. Useful when the local dataset directory is read-only. Lock filename is `<name>_update.lock` within this directory. `gs://` lock dirs are rejected until GCS-backed locking exists. |
| `use_update_lock` | `False` | Set to `True` to opt into local update locking. Local locks coordinate only processes sharing the same lock directory; they do not provide a global lock across VMs or GCS sync jobs. |

## CLI Tools

Run `ionbus-cache --help` to list commands and `ionbus-cache sync --help`
for help with a particular command. From a source checkout, run
`python -m ionbus_parquet_cache` from the parent directory in place of
`ionbus-cache`.

The [local guide](docs/design/local_reference.md) includes a reproducible
example site and complete command sequences.

| Task | Command | Behavior |
|---|---|---|
| Convert a trusted 1.x cache | `ionbus-cache convert` | Writes a separate 2.0 cache |
| Create or reconfigure | `ionbus-cache create` | Reads a trusted YAML file |
| Update | `ionbus-cache update` | Uses saved configuration |
| Import reference data | `ionbus-cache import` | Publishes a complete snapshot |
| Copy between roots | `ionbus-cache sync` | Takes source first for both push and pull |
| Materialize a dated subset | `ionbus-cache subset` | Uses a YAML selection |
| Recover a pointer | `ionbus-cache repair` | Verifies the newest manifest with `--rebuild-latest` |
| Retire history | `ionbus-cache cleanup` | Previews unless given `--apply` |
| Trim, undo a trim or roll back | `ionbus-cache restore` | Previews a new snapshot unless given `--apply` |
| Rename | `ionbus-cache rename` | Previews unless given `--apply` |
| Import and search site listings | `ionbus-cache catalog` | Uses the local combined catalog |
| Publish listings | `ionbus-cache publish` | Builds a DuckDB file from site and listing YAML |

### ionbus-cache create

Create new datasets or update existing ones using YAML configuration.

The first argument is the path to the YAML file. The second optional argument
is the dataset name. The cache directory is determined from the YAML file
(via `cache_dir` key) or defaults to one directory up from the YAML file.

```bash
# Create/update all datasets defined in YAML
ionbus-cache create /path/to/config.yaml

# Create/update a specific dataset
ionbus-cache create /path/to/config.yaml md.futures_daily

# Specify date range for initial load
ionbus-cache create /path/to/config.yaml \
    --start-date 2024-01-01 --end-date 2024-03-31

# Preview without making changes
ionbus-cache create /path/to/config.yaml --dry-run --verbose

# Update using a different DataSource but keep existing cache configuration
ionbus-cache create /path/to/alt_source.yaml md.futures_daily \
    --preserve-config
```

The `--preserve-config` option keeps the existing cache structure (date_partition, partition_columns, etc.) and only uses the YAML file for the DataSource definition. This is useful when you want to update a cache using a different data provider without changing how the data is partitioned or organized.

### ionbus-cache update

Update existing datasets using stored metadata (no YAML files needed).

The first argument is the cache directory. The second optional argument
is the dataset name.

```bash
# Update all datasets with new data
ionbus-cache update /path/to/cache

# Update a specific dataset
ionbus-cache update /path/to/cache md.futures_daily

# Backfill historical data
ionbus-cache update /path/to/cache \
    --backfill --start-date 2020-01-01

# Restate (fix bad data)
ionbus-cache update /path/to/cache \
    --restate --start-date 2024-01-15 --end-date 2024-01-20

# Update specific instruments only
ionbus-cache update /path/to/cache \
    --instruments ES,NQ

# Preview without making changes
ionbus-cache update /path/to/cache --dry-run --verbose
```

### ionbus-cache subset

Create a local dated dataset from a filtered snapshot in another local
cache. For a hosted dataset, [pull the source snapshot](#pull-hosted-snapshots-for-offline-use)
first. For example, keep only the ETFs you follow from a larger equities
dataset. Save this selection as `etfs.subset.yaml`.

```yaml
source_cache: /data/market
dest_cache: /data/subsets

datasets:
  md.equities_daily:
    dest_name: md.etfs_daily
    source_snapshot: latest
    start_date: 2020-01-01
    instruments_file: etfs.txt
    columns: [date, month, instrument_id, close]
```

Keep the YAML file to refresh the subset. Give the subset its own name
to distinguish it from the complete dataset. The instrument list in
`etfs.txt` is resolved relative to the specification file.

```bash
# Create or update all local subsets in the spec
ionbus-cache subset etfs.subset.yaml

# Preview actions without writing
ionbus-cache subset etfs.subset.yaml --dry-run --verbose

# Process one dataset entry
ionbus-cache subset etfs.subset.yaml \
    --dataset md.equities_daily
```

Re-running the same spec is idempotent: if the resolved source snapshot and
effective spec hash match the latest local subset provenance, the command skips
publishing a new snapshot unless `--force` is supplied. The effective hash uses
the normalized contents of `instruments_file`, so changing that file changes the
planned local subset even when the path stays the same.

Column projections must include the inherited DPD layout columns: `date_col`,
`partition_columns`, `instrument_column` when configured, and `sort_columns`.
The destination keeps the source layout, including date partitioning, instrument
bucketing, sort columns, and row group size.

Partition columns are structural: they must be available during
materialization, but normal DPD layout rules may store them in directory names
rather than in each parquet file. If a subset matches zero rows, no destination
snapshot is published.

### ionbus-cache import

Import a parquet file or directory as a complete `NonDatedParquetDataset`
snapshot. Use this when reference/static data has already been produced outside
the parquet cache and should be stored under a cache-managed NPD name.

```bash
# Import one parquet file
ionbus-cache import \
    /path/to/cache ref.instrument_master /source/instruments.parquet

# Import a directory containing parquet files
ionbus-cache import \
    /path/to/cache ref.exchange_calendar /source/exchange_calendar/

# Import with snapshot info and explicit provenance
ionbus-cache import \
    /path/to/cache ref.instrument_master /source/instruments.parquet \
    --info-file /source/instruments.info.yaml \
    --provenance-file /source/instruments.provenance.yaml

# Preview without copying
ionbus-cache import \
    /path/to/cache ref.instrument_master /source/instruments.parquet \
    --dry-run

# Skip per-file footer checks for a trusted source
ionbus-cache import /path/to/cache ref.instrument_master /source/instruments.parquet \
    --skip-validation
```

The importer still needs the schema when you use `--skip-validation`.
The destination must be a local cache.

`--info-file` is an optional strict YAML mapping with only these top-level
keys: `notes`, `annotations`, and `column_descriptions`. Missing fields carry
forward from the previous NPD snapshot. Unknown keys are errors. Notes may be
long YAML block strings; there are intentionally no per-field CLI flags.

```yaml
notes: |
  Long human notes are fine.

annotations:
  vendor: example

column_descriptions:
  instrument_id: Quiet symbology_v2 listing-level UUID.
  vendor_symbol: Vendor ticker-like symbol.
```

`--provenance-file` is a separate YAML mapping for explicit per-snapshot
provenance. It never carries forward from the previous NPD snapshot.

### ionbus-cache cleanup

Keep the last five snapshots of a local dataset and give readers an hour
after the last change to `latest` to finish. Choose a grace period that
covers your longest read. The first command previews the files to retire.

```bash
ionbus-cache cleanup /data/cache md.futures_daily --keep-last 5 --grace-seconds 3600
ionbus-cache cleanup /data/cache md.futures_daily --keep-last 5 --grace-seconds 3600 --apply
```

Cleanup preserves every file referenced by **any retained snapshot**.
For example, if the last five snapshots all use a partition written two
years ago, that file stays. Use `--snapshot ID` instead of `--keep-last`
to retire a specific historical snapshot. Add `--non-dated` for a reference
table. See [cleanup details](docs/design/local_reference.md#clean-up-local-v2-history).

### ionbus-cache sync

Both `pull` and `push` take the source first and destination second.
By default, sync copies the latest snapshot of each selected dataset
and preserves older snapshots at the destination.

```bash
# Preview a working copy of one dataset
ionbus-cache sync pull /team/cache /data/cache --dataset md.futures_daily --dry-run

# Fetch just the latest snapshot and its files
ionbus-cache sync pull /team/cache /data/cache --dataset md.futures_daily

# Copy a specific older version without moving a newer local pointer back
ionbus-cache sync pull /team/cache /data/cache --dataset md.futures_daily --snapshot 0T4DW00

# Copy all retained history to another local directory
ionbus-cache sync push /data/cache /archive/cache --all-snapshots
```

Local transfers include `yaml/` and `code/` by default. Use `--no-yaml`
or `--no-code` to omit them. Saved configuration travels in the manifest.
Sync copies code without executing it. Review it before running updates.
[Hosted pulls](#pull-hosted-snapshots-for-offline-use) require named datasets
and copy only the files referenced by the selected snapshots.

Matching immutable data and provenance files with the same path and size
skip hashing by default. Use `--verify` to recheck the selected files on
both sides. If a transfer reports a conflict, review the
[conflict rules](docs/design/local_reference.md#review-conflicts-before-writing)
before using `--force`. Conflicting manifests with the same ID stop the transfer.

For repeated transfers, save the names and roots in a file such as
`market-sync.yaml`. Here the local copy has a different name.

```yaml
source_cache: /team/cache
dest_cache: /data/cache
datasets:
  md.futures_daily: {dest_name: md.team_futures}
  ref.instrument_master: {}
include_code: false
```

```bash
ionbus-cache sync pull --config market-sync.yaml --dry-run
ionbus-cache sync pull --config market-sync.yaml
```

To retire snapshots removed from the source, review
[mirroring historical removals](docs/design/local_reference.md#mirror-historical-removals).

### Sync Functions

Use `sync_local()` from a notebook or scheduled Python job. A list keeps
the dataset names. A dictionary maps source names to destination names.

```python
from ionbus_parquet_cache.local_sync import sync_local

paths = sync_local(
    "/team/cache",
    "/data/cache",
    datasets={"md.futures_daily": "md.team_futures"},
    include_code=False,
    dry_run=True,
)
print(paths)

sync_local("/team/cache", "/data/cache", datasets=["ref.instrument_master"])
```

### ionbus-cache repair

To rebuild a missing or damaged local `latest`, verify the newest snapshot
first. If verification fails, investigate the missing or damaged files.

```bash
ionbus-cache repair /data/cache md.futures_daily --rebuild-latest --dry-run
ionbus-cache repair /data/cache md.futures_daily --rebuild-latest
```

### ionbus-cache restore

Trim excludes whole partitions ending before the cutoff. Rollback makes
a retained snapshot’s contents current again. Each operation previews
by default. Add `--apply` to publish a **new** snapshot.

```bash
ionbus-cache restore trim /data/cache md.futures_daily --before 2020-01-01
ionbus-cache restore rollback /data/cache md.futures_daily 0T4DW00
```

To undo a trim, keep the pre-trim snapshot and use the exact trim ID while
it is still current. See [trim, undo and rollback](docs/design/local_reference.md#trim-undo-and-rollback).

### ionbus-cache rename

Finish reads using the old path and coordinate writers for both names.
Preview the move, then apply it.

```bash
ionbus-cache rename /data/cache md.futures_daily md.daily_prices
ionbus-cache rename /data/cache md.futures_daily md.daily_prices --apply
```

The move preserves snapshot history. Open the new name in a fresh registry,
update YAML references and republish any catalog listing the old name.

### ionbus-cache publish and catalog

Publish a [site catalog](docs/design/local_reference.md#publish-a-site-catalog)
from trusted site and listing YAML. Readers can import the file and search
it locally. See [Federated Catalogs](#federated-catalogs) for remote sites.

```bash
ionbus-cache publish site.yaml catalog.duckdb --dry-run
ionbus-cache publish site.yaml catalog.duckdb
ionbus-cache catalog --catalog /data/sites.duckdb refresh catalog.duckdb
ionbus-cache catalog --catalog /data/sites.duckdb search futures
```

## Common Patterns

### Detecting new data

For long-running processes or notebooks, you may want to check if new snapshots are available and reload the data.

#### Refreshing a single dataset

Use `refresh()` to check for and load a newer snapshot. It returns `True` if a newer snapshot was found and loaded, `False` otherwise.

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance(cache="/path/to/cache")
dpd = registry.get_dataset("md.futures_daily")

# Check if new data is available and refresh if so
if dpd.refresh():
    print("Dataset was refreshed with new data!")
else:
    print("Already on latest snapshot")
```

This works the same for non-dated datasets (NPDs):

```python
npd = registry.get_dataset("ref.instrument_master")

if npd.refresh():
    print("Reference data updated!")
```

#### Refreshing all datasets

For long-running notebooks where you've accessed multiple datasets, use `refresh_all()` to refresh everything at once. It refreshes all DPDs and NPDs that have been accessed via the registry.

```python
# Refresh all cached datasets (useful in long-running notebooks)
if registry.refresh_all():
    print("Some datasets were refreshed!")
else:
    print("All datasets already current")
```

#### Polling for updates in a loop

For continuous processes, combine `refresh()` with a polling loop:

```python
from ionbus_parquet_cache import CacheRegistry
import time

registry = CacheRegistry.instance(cache="/path/to/cache")
dpd = registry.get_dataset("md.futures_daily")

while True:
    # Check for new snapshots periodically
    if dpd.refresh():
        print("New data available!")

    # Use the data
    df = dpd.read_data(start_date="2024-01-01")
    process(df)

    time.sleep(60)
```

### Setting up a daily update job

Schedule one job per dataset or group of datasets. This script updates a
dated dataset, pushes its current snapshot to a team directory and previews
local cleanup. Schedule cleanup separately if readers need more time.

```bash
#!/bin/bash
set -e
CACHE_DIR="/data/cache"
DATASET="md.futures_daily"

ionbus-cache update "$CACHE_DIR" "$DATASET" --verbose
ionbus-cache sync push "$CACHE_DIR" /team/cache --dataset "$DATASET"
ionbus-cache cleanup "$CACHE_DIR" "$DATASET" --keep-last 5 --grace-seconds 3600
```

### Reading across multiple caches

```python
from ionbus_parquet_cache import CacheRegistry

# Register multiple caches in priority order
registry = CacheRegistry.instance(
    local="/fast/local/cache",
    firm="/slow/firm/cache",
)

# CacheRegistry picks the FIRST cache containing the dataset (in registration order)
# It does NOT merge data across caches by date coverage
df = registry.read_data("md.futures_daily", start_date="2020-01-01")

# If your local cache only has recent data and you need historical data from
# the firm cache, you must explicitly specify the cache:
df_historical = registry.read_data(
    "md.futures_daily",
    start_date="2020-01-01",
    end_date="2022-12-31",
    cache_name="firm",  # Explicitly read from firm cache
)
```

### Discovering available datasets

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance(cache="/path/to/cache")

# List all DPDs across registered local caches
dpds = registry.discover_all_dpds()
for name, (cache_name, path) in dpds.items():
    print(f"DPD: {name} (in {cache_name})")

# List all NPDs across registered local caches
npds = registry.discover_all_npds()
for name, (cache_name, path) in npds.items():
    print(f"NPD: {name} (in {cache_name})")

# Get summary of all datasets
summary_df = registry.data_summary()
print(summary_df)
```

## Hosted Caches

### Performance considerations

**Bring the computation to the data whenever practical.** The same dataset
APIs work with local and hosted caches, so you can choose where to run a
workload based on how often it reads the same data.

- For exploration and occasional queries, read directly from the hosted cache.
- For repeated analysis or backtesting,
  [pull a local copy](#pull-hosted-snapshots-for-offline-use).
- For large datasets that are impractical to copy, run the application
  close to the storage, ideally on a low-latency network.

The [IonBus FinTech ES1 benchmark](https://github.com/ionbus/ionbus_fintech/blob/main/examples/benchmark_es1.py)
used `ionbus_fintech` to build a continuous, multiplicatively adjusted
E-mini S&P 500 futures series for 5,867 trading dates from 1999 to 2022.
It opened the daily dataset, read the roll schedules, used DuckDB to join
contract prices to holding periods, and calculated adjusted closes.
The results matched exactly and took about **45 ms locally** and
**1,215 ms over HTTPS**.

To try it, follow the [FinTech walkthrough](https://github.com/ionbus/ionbus_fintech/blob/main/docs/futures-rolls.md#try-the-sample-caches)
to clone the [sample caches](https://github.com/ionbus-data) and run
`python examples/benchmark_es1.py` from the FinTech checkout. The benchmark
runs locally by default. A remote comparison requires `--source both`
and an explicit `--site` URL.

The measured network round-trip time (RTT) was about **44 ms**. Even a
request for a seven-byte snapshot ID took about one round trip on an
existing HTTPS connection. Those delays add up when one request must
finish before the next can start. Your results will depend on network
latency, storage, and the number and size of files read.

### Registering a hosted cache

Register a hosted root just like a local directory. Registration makes no
network requests. Use an explicit alias or `cache_name=` to read it.

```python
from ionbus_parquet_cache import CacheRegistry, DatasetType

registry = CacheRegistry()
registry.add_cache("web", "https://example.org/market")
registry.add_cache("archive", "s3://example-bucket/market")
prices = registry.pyarrow_dataset("web:Daily_prices", start_date="2024-01-01")
older = registry.pyarrow_dataset("archive:Daily_prices", snapshot="0T4DW00")
calendar = registry.get_dataset("archive:calendar", dataset_type=DatasetType.NON_DATED)
```

Pass `get_client=` for HTTPS or `filesystem=` or `anonymous=True` for S3
or GCS to `add_cache` using the same options as the readers below. A lookup tries
the dated path first. If a missing object returns 403, specify the type
as shown for `calendar` to avoid probing the dated path.

Use either dataset in the same [Polars](#analyze-with-polars) or
[DuckDB](#query-with-duckdb) queries as a local snapshot. Hosted dataset
objects are read-only. Publish through [sync push](#push-snapshots-to-s3-or-gcs).
Normal reads stay pinned until `refresh()`
or `registry.refresh_all()`. An explicit snapshot bypasses `latest` and
leaves the pin unchanged. Discovery and summary across caches remain local.

### HTTP and HTTPS

Use the [full installation](#installation) for HTTP access. The low-level
reader accepts a cache root URL, a dataset name
and either `"dated"` or `"non-dated"`.

```python
from ionbus_parquet_cache.http_snapshots import HttpSnapshots

prices = HttpSnapshots("https://example.org/market", "Daily_prices", "dated")
selected = prices.open()
frame = prices.read_data(selected, columns=["Date", "Close"])
provenance = prices.read_provenance(selected)
```

The initial open fetches `latest` and the selected manifest. Reuse
`selected` to keep reading the same snapshot. Call `open()` again to
check for a newer one, or `open("0T4DW00")` to bypass the pointer.
Directory listing and HEAD access are unnecessary. Serve immutable
Parquet files with byte-range support and no content encoding. Use
the final URL because the reader rejects redirects. Only HTTPS accepts
a custom async `get_client` factory returning an aiohttp session.

### S3

Use a PyArrow build with S3 support. The reader uses the AWS SDK's
credential discovery by default. Public buckets can use `anonymous=True`.
For a custom endpoint such as Cloudflare R2, pass a configured
`pyarrow.fs.S3FileSystem` as `filesystem=`. Keep credentials out of the URL.

```python
from ionbus_parquet_cache.s3_snapshots import S3Snapshots

prices = S3Snapshots("s3://example-bucket/market", "Daily_prices", "dated")
selected = prices.open()
frame = prices.read_data(selected, columns=["Date", "Close"])
calendar = S3Snapshots("s3://example-bucket/market", "calendar", "non-dated")
table = calendar.dataset(calendar.open()).to_table()
```

For Amazon S3 the default client uses `AWS_REGION` or `AWS_DEFAULT_REGION`.
If neither is set, it attempts to discover the bucket region. If discovery
fails, it falls back to the SDK default. Set `AWS_REGION` explicitly if you
get HTTP 301. For an S3-compatible service, supply the endpoint and region
on a PyArrow filesystem. A supplied filesystem bypasses region discovery.
This example uses [Cloudflare R2](https://developers.cloudflare.com/r2/api/s3/api/)
with credentials configured through the AWS SDK.

```python
from pyarrow import fs
from ionbus_parquet_cache import CacheRegistry

r2 = fs.S3FileSystem(
    endpoint_override="<ACCOUNT_ID>.r2.cloudflarestorage.com",
    scheme="https",
    region="auto",
)
registry = CacheRegistry()
registry.add_cache("r2", "s3://example-bucket/market", filesystem=r2)
r2_prices = registry.pyarrow_dataset("r2:Daily_prices")
```

Ordinary reads use object metadata and byte-range requests without
listing the bucket. A 403 can mean either denied access or a missing
object when listing is unavailable. Supply a known ID with
`prices.open("0T4DW00")` to bypass `latest`. Only the explicit recovery
scan `prices.open(ignore_latest=True)` needs permission to list the
dataset's `_meta_data/` prefix. It leaves the pointer unchanged.

### Google Cloud Storage

Use a PyArrow build with `pyarrow.fs.GcsFileSystem`. The reader uses
Google Application Default Credentials. Pass `anonymous=True` for a
public bucket or `filesystem=` for a configured PyArrow filesystem.
For local development, `gcloud auth application-default login` sets up
credentials. The default GCS client uses a 30-second retry budget. A
request can take longer while an attempt finishes. You can supply a client
with its own retry policy. No separate `gcsfs` installation is needed.

```python
from ionbus_parquet_cache.gcs_snapshots import GCSSnapshots

prices = GCSSnapshots("gs://example-bucket/market", "Daily_prices", "dated")
frame = prices.read_data(prices.open())
```

Reading the current snapshot or a known ID requires only object access.
Use `prices.open(ignore_latest=True)` to scan manifests with listing
permission if the pointer is missing or damaged. This leaves the remote
pointer unchanged. GCS has been tested against a simulated bucket only.

### Pull hosted snapshots for offline use

```bash
ionbus-cache sync pull https://example.org/market /data/copy --dataset Daily_prices --dry-run
ionbus-cache sync pull https://example.org/market /data/copy --dataset Daily_prices
ionbus-cache sync pull gs://example-bucket/market /data/copy --dataset Daily_prices
ionbus-cache sync pull s3://example-bucket/market /data/copy --dataset calendar --kind non-dated
```

Name the datasets with `--dataset` or a [sync YAML mapping](docs/design/local_reference.md).
By default a hosted pull fetches only the latest manifest and any missing
files it references. Use `--snapshot 0T4DW00` to select a specific ID.
Neither requires listing. The pull checks matching IDs for conflicts
within the selection and keeps older local snapshots. If the selected manifests show that the incoming
history skips the current local snapshot, sync warns and continues.
A pull never fetches extra manifests to check ancestry. Gaps in the history
can hide local corrections, so keep independent edits in a separate dataset.

S3 and GCS support `--all-snapshots` with listing permission and
`--anonymous` for public buckets. For a custom endpoint, pass a configured
`filesystem=` to `ionbus_parquet_cache.local_sync.sync_local` in Python.
HTTPS accepts `get_client=` there too.

A pull stages new files in the system temporary directory and checks their
sizes and checksums before publishing the original manifest and updating
`latest` locally. Allow temporary space for the new files across all selected
datasets. Existing data and provenance with matching paths and sizes are
reused. Use `--verify` to download and recheck them against the manifest.
A dry run reads metadata and provenance and skips data downloads unless
you request verification.

Hosted pulls include the snapshot's embedded metadata and referenced
files. Pulls omit separate `yaml/` and `code/` directories.

### Push snapshots to S3 or GCS

Create and update datasets locally, then publish to an existing bucket.
Use one writer per destination dataset. Start with a dry run and review
the paths, especially before sharing a cache publicly.

```bash
ionbus-cache sync push /data/market s3://example-bucket/market --dataset Daily_prices --dry-run
ionbus-cache sync push /data/market s3://example-bucket/market --dataset Daily_prices
ionbus-cache sync push /data/market gs://example-bucket/market --dataset Daily_prices
```

The default selection is the current snapshot of each local dataset.
Use `--dataset` to select names, `--snapshot ID` for a retained version,
or `--all-snapshots` for history. An older ID never moves `latest`
backward. The same [sync YAML](#ionbus-cache-sync) supports renaming.
**Push includes cache-wide `yaml/` and `code/` directories by default**,
even with `--dataset`. Use `--no-yaml --no-code` to omit them. Embedded
configuration and referenced provenance still travel with the snapshot.

Give the publisher permission to list, read, write and copy objects under
the destination prefix and to delete its temporary objects. Push lists
each selected dataset once, using additional pages as necessary. It
compares sizes from the listing and reuses matching immutable files.
Use `--verify` to download and checksum existing files. Readers of the
current snapshot still need no listing access. HTTP(S) is read-only and
cloud pushes reject `--delete`.

Sync checks for conflicts before writing. Each upload goes to a temporary
key ending in `.upload-<unique ID>`. After verification the publisher
copies the object to its final key and removes the temporary key. Data
and provenance come first, then manifests, then each dataset's `latest`.
Publication is independent for each dataset.

**S3 file size.** Each new file must fit in a single S3 copy request
(5 GiB maximum). The limit applies per file, so a larger dataset can
still be pushed in smaller partitions. Both preview and push check the
planned uploads before writing. S3-compatible services may set lower limits.

The first push uploads files one at a time. Later pushes skip matching
files. The publishing account needs permission to read, list, write,
copy and delete temporary objects. GCS push has been tested with a local
filesystem substitute. Live GCS publishing remains unverified.

**After an interruption**, fix any reported source problem and repeat the
same push. A leftover temporary key is ignored on retry. If cleanup fails,
the warning names the key you can remove after the writer stops. For a
suspected bad upload from an older build, use `--verify` before publishing.
Review mismatches before using `--force` to repair data files.

A conflicting manifest always stops sync. If an older upload left a
partial manifest, check the exact key against your trusted source and
published history. Remove it and retry **only if you can confirm it was
never published**. Preserve any published version and investigate the ID
conflict separately.

For a custom S3 endpoint, pass the [configured filesystem](#s3) directly.

```python
from ionbus_parquet_cache.local_sync import sync_local

sync_local("/data/market", "s3://example-bucket/market", mode="push",
           datasets=["Daily_prices"], filesystem=r2, dry_run=True)
```

#### Uploading a site catalog

`sync push` leaves the site's DuckDB catalog separate. For a new or changed
listing, push the datasets first, then build the catalog and upload it to
the location advertised in the site YAML. For example, if the cache root
is `market` relative to the catalog, choose the command for your provider.

```bash
ionbus-cache publish site.yaml catalog.duckdb

# Amazon S3
aws s3 cp catalog.duckdb s3://example-bucket/catalog.duckdb

# Google Cloud Storage
gcloud storage cp catalog.duckdb gs://example-bucket/catalog.duckdb
```

Routine snapshot updates leave the listing unchanged and need no catalog
upload.

## Federated Catalogs

A site can publish one DuckDB catalog describing several independent
caches. The catalog advertises datasets and expected update schedules.
Each dataset publishes its own snapshots without rewriting the catalog.
See [publish a site catalog](docs/design/local_reference.md#publish-a-site-catalog).

### Search site catalogs offline

Set `IBU_PARQUET_CATALOG` to the local DuckDB file that combines your
sites. Keep `IBU_PARQUET_CACHE` for ordinary cache search paths. Import a
trusted catalog by local path, HTTP(S) URL, S3 URI or GCS URI.

```bash
export IBU_PARQUET_CATALOG="$HOME/.ionbus/catalog.duckdb"
ionbus-cache catalog refresh https://example.org/catalog.duckdb
ionbus-cache catalog list
ionbus-cache catalog search prices
```

Search matches names, descriptions and tags. Each result shows its
alias, which defaults to `<site_id>_<cache_id>`. For a site called
`example` with a cache called `market`, use the alias directly.

```python
from ionbus_parquet_cache import CacheRegistry

registry = CacheRegistry.instance()
print(registry.search("prices"))
prices = registry.pyarrow_dataset("example_market:Daily_prices")
registry.pull("example_market:Daily_prices", "/data/copy")
```

Creating a registry and reading an ordinary local cache leave the catalog
unopened. Searches and automatic alias lookups use read-only connections,
so parallel workers can share a read-only catalog. Only an explicit
`refresh` or `register` operation needs write access.

Searches keep using the previous catalog while a refresh builds a new
copy. Once the copy passes validation, Ionbus replaces the local file
in one step. Allow space for an extra copy in the same directory.
Refreshes and alias registrations take turns using a hidden lock file
beside the catalog. Leave that file in place even when no writer is active.
On Windows, if replacement fails because another program has the file
open, close it and retry the update.

Imported caches require an alias even when their files are local. If both dataset kinds
have the same name, dated wins by default. Pass
`dataset_type=DatasetType.NON_DATED` to select the other one after
importing `DatasetType` from `ionbus_parquet_cache`.

Use `ionbus-cache catalog refresh --all` to refresh all previously imported
sites. A failed refresh preserves that site's previous listings. Snapshot
updates use the dataset's own `latest`, so daily reads and pulls do not
require a catalog refresh.

If a trusted site moves, supply the new catalog address and the existing
site ID. For example, to move the site named `example`, run

```bash
ionbus-cache catalog refresh https://new.example.org/catalog.duckdb --relocate example
```

In Python use `catalog.refresh(new_url, relocate="example")`. The site ID
must match. A successful move preserves aliases and resolves unchanged
relative cache paths under the new location. A failed move keeps the
previous listings. Supply credentials separately for the new endpoint.

`registry.pull("example_market:Daily_prices", "/data/copy")` also works
when the catalog points to a local directory. Local pulls follow the
usual local sync defaults, including cache-wide YAML and code. Pass
`include_yaml=False, include_code=False` to omit those directories.
The pull selects just the listed dataset kind and defaults to its latest
snapshot.

An explicit `CacheRegistry(catalog="my_sites.duckdb")` or
`CacheRegistry.instance(catalog="my_sites.duckdb")` overrides the environment.
The CLI equivalent is `ionbus-cache catalog --catalog my_sites.duckdb list`.
Without either setting the registry operates without federation.

### Optional aliases and authentication

Use `registry.catalog.register(registry, "example", "market", alias="us")`
to save a shorter alias or resolve a collision between generated aliases.
Then use `us:Daily_prices`. Explicitly configured cache paths take precedence
over automatic catalog aliases.

Relative roots resolve under the catalog directory. For an address outside
that directory or a changed cache address, explicitly approve a root.

```python
registry.catalog.register(registry, "example", "market", alias="us", root="/data/market")
```

The catalog remembers this choice across sessions while the site and its
advertised cache address stay unchanged. Reapprove a custom root after
relocation or a change to the listing.
For hosted roots under the site directory, `registry.catalog.refresh(url, ...)`
accepts `get_client=` for HTTPS and `filesystem=` or `anonymous=True` for S3 or GCS.
These settings stay in memory. Pass them directly to `register` when
reopening offline, using an explicit root, or accessing a private cache
from a public listing. Repeat manual registration after a listing change.
