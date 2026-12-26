# IonBus Parquet Cache

![IonBus Parquet Cache](ionbus_parquet_cache.png)

Store time series and reference tables as versioned Parquet datasets.
Read a specific snapshot, update a date range, or copy selected datasets
between local caches. Readers can keep using their selected snapshot while
a writer publishes the next one.

**The `ionbus-cache` commands in this guide require the development build
after RC1.** This build adds HTTP, S3 and GCS reads and pulls. The published
[RC1 guide](https://github.com/ionbus/ionbus_parquet_cache/blob/2.0.0.0rc1/README.md)
covers the separate commands and local storage available in RC1.

## Installation

Python 3.9 or newer is required. To install RC1, choose one of these commands.

```bash
python -m pip install "ionbus-parquet-cache==2.0.0.0rc1"
```

```bash
conda install -c conda-forge -c ionbus "ionbus-parquet-cache=2.0.0.0rc1"
```

For a local candidate build, pass the wheel path to `python -m pip install`.

[Upgrading an existing 1.x cache](UPGRADING.md)

## Quick start

This example creates a temporary cache, writes two days of prices, imports
a reference table and reads both by cache alias. It needs no external data.

```python
import datetime as dt
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ionbus_parquet_cache import (
    CacheRegistry, DataSource, DatedParquetDataset, NonDatedParquetDataset,
)


class Prices(DataSource):
    def available_dates(self):
        return dt.date(2024, 1, 2), dt.date(2024, 1, 3)

    def get_data(self, spec):
        dates = pd.date_range(spec.start_date, spec.end_date)
        return pd.DataFrame({"Date": dates, "Close": 100 + dates.day})


with TemporaryDirectory() as work:
    root = Path(work) / "market"
    prices = DatedParquetDataset(
        cache_dir=root, name="Daily_prices", date_partition="day"
    )
    snapshot = prices.update(Prices(prices))

    source = Path(work) / "symbols.parquet"
    pq.write_table(pa.table({"Symbol": ["ES", "NQ"]}), source)
    symbols = NonDatedParquetDataset(cache_dir=root, name="symbols")
    symbols.import_snapshot(source)

    registry = CacheRegistry()
    registry.add_cache("site_a_market_data_cache", root)
    frame = registry.read_data(
        "site_a_market_data_cache:Daily_prices", start_date="2024-01-03"
    )
    assert frame.Close.tolist() == [103]
    assert registry.read_data("site_a_market_data_cache:symbols").shape == (2, 1)

    pinned = DatedParquetDataset.open(root, "Daily_prices", snapshot=snapshot)
    assert pinned.to_table().num_rows == 2
```

Use the constructor to create a dataset and `open(root, name)` to restore
an existing dataset's configuration. A **dated dataset** partitions rows
by calendar date and optionally by other columns. The date column is Arrow
`date32`. A **non-dated dataset** imports a complete Parquet file or Hive
directory on each refresh.

## Snapshots and writers

A dataset's `latest` file selects an immutable manifest at
`_meta_data/<ID>.parquet`. The manifest lists every data file needed by
that snapshot. Several snapshots can share a file. Optional provenance
lives at `_provenance/<ID>.json`. Normal opens read the pointer and manifest
without listing the history.

**Assign one writer per dataset.** Different datasets can update concurrently.
Serialize updates, imports, incoming syncs, repair, cleanup, restore and
rename for the same dataset. An optional update lock does not coordinate
all these operations. Allow readers time to finish before retiring history.

An open dataset stays pinned. Check `is_update_available()` or call
`refresh()` to advance it. If `latest` is missing or corrupt, open a known
ID with `snapshot=...` or request a read-only scan with
`ignore_latest=True`. Review the [repair procedure](docs/design/local_reference.md#low-level-storage)
before rebuilding the pointer.

## Read a hosted snapshot (RC2 development)

### HTTP and HTTPS

Install `fsspec` and `aiohttp` alongside the development package to use
the low-level HTTP reader. It accepts a cache root URL, a dataset name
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
No separate `gcsfs` installation is needed for these reads or pulls.

```python
from ionbus_parquet_cache.gcs_snapshots import GCSSnapshots

prices = GCSSnapshots("gs://example-bucket/market", "Daily_prices", "dated")
frame = prices.read_data(prices.open())
```

Reading the current snapshot or a known ID requires only object access.
Use `prices.open(ignore_latest=True)` to scan manifests with listing
permission if the pointer is missing or damaged. This leaves the remote
pointer unchanged. GCS has been tested against a simulated bucket only.

### Hosted caches in CacheRegistry

Register a hosted root just like a local directory. Registration makes no
network requests. Use an explicit alias or `cache_name=` to read it.

```python
from ionbus_parquet_cache import CacheRegistry, DatasetType

registry = CacheRegistry()
registry.add_cache("web", "https://example.org/market")
registry.add_cache("archive", "s3://example-bucket/market")
prices = registry.read_data("web:Daily_prices", columns=["Date", "Close"])
older = registry.read_data("archive:Daily_prices", snapshot="0T4DW00")
calendar = registry.get_dataset("archive:calendar", dataset_type=DatasetType.NON_DATED)
```

Pass `get_client=` for HTTPS or `filesystem=` or `anonymous=True` for S3
or GCS to `add_cache` using the same options as the readers above. A lookup tries
the dated path first. If a missing object returns 403, specify the type
as shown for `calendar` to avoid probing the dated path.

Hosted datasets are read-only. Normal reads stay pinned until `refresh()`
or `registry.refresh_all()`. An explicit snapshot bypasses `latest` and
leaves the pin unchanged. Discovery and summary across caches remain local.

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
within the selection and keeps older local snapshots. It skips unselected
upstream manifests, so it cannot warn about local corrections in those
snapshots. Keep independent edits in a separate dataset.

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
files. Separate `yaml/` and `code/` directories, push and `--delete` remain
local-only.

## Multiple caches and sites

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
prices = registry.read_data("example_market:Daily_prices")
registry.pull("example_market:Daily_prices", "/data/copy")
```

Creating a registry and reading an ordinary local cache leave the catalog
unopened. Searches and automatic alias lookups use read-only connections,
so parallel workers can share a read-only catalog. Only an explicit
`refresh` or `register` operation needs write access. Keep these operations
in one process and outside long-running catalog queries. Connections retry
briefly if another process holds a conflicting lock.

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

### Local search order

Register local roots with `registry.add_cache(alias, path)`. You can also set
`IBU_PARQUET_CACHE="local|/data/local,team|/data/team"` before creating a registry.
An alias such
as `site_a_market_data_cache` is a local choice. Use `alias:dataset` to
select one cache. For unqualified names the registry checks local caches in
registration order, looking for a dated dataset first within each cache.
An unavailable root raises an error. You can also pass `cache_name=` with
an unqualified name.

## Command-line interface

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

```bash
ionbus-cache create /data/market/yaml/prices.yaml Daily_prices --dry-run
ionbus-cache update /data/market Daily_prices --dry-run
ionbus-cache sync pull /data/market /data/copy --dataset Daily_prices --dry-run
ionbus-cache cleanup /data/market Daily_prices --keep-last 5 --grace-seconds 3600
```

Review source and cleaner code before running a YAML creation or update,
even with `--dry-run`. Sync copies `yaml/` and `code/` by default without
executing them. Use `--no-yaml` or `--no-code` to exclude those directories.
Saved configuration still travels in the manifest. Matching immutable data
and provenance files with the same path and size skip hashing by default.
Use `--verify` for a full checksum check of selected files. See
[sync conflicts and renames](docs/design/local_reference.md#local-sync).

## Python reference

- [Reading data](#reading-data), [filters](filtering.md) and [history](#snapshot-history-and-provenance)
- [Writing a DataSource](#writing-a-datasource) and [credentials](#credentials-and-secrets)
- [YAML configuration](#yaml-configuration) and [data cleaning](#data-cleaning)
- [Instrument hash bucketing](#instrument-hash-bucketing)

## Reading Data

The following examples assume an existing cache with a dated
`md.futures_daily` dataset and a non-dated `ref.instrument_master` dataset.

### Pandas calendar dates

In the development version after RC1, `read_data(date_mode=None)` checks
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
prices = registry.read_data("market:Daily_prices", date_mode="arrow")
selected = prices[prices.Date == date(2024, 1, 3)]

# Use datetime for timestamp comparisons, joins with datetime columns or resampling.
prices = registry.read_data("market:Daily_prices", date_mode="datetime")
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

### Basic reading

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
df = registry.read_data(
    "md.futures_daily",
    start_date="2024-01-01",
    filters=[("FutureRoot", "in", ["ES", "NQ"])],
)

# Multiple filters (ANDed together)
df = registry.read_data(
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

### Using with other tools

Filter at the PyArrow level before passing to DuckDB or Polars. This ensures
partition pruning works correctly (DuckDB may not push predicates down to
PyArrow datasets in all versions).

```python
dpd = registry.get_dataset("md.futures_daily")

# Filter when creating the dataset - this enables partition pruning
dataset = dpd.pyarrow_dataset(
    start_date="2024-01-01",
    end_date="2024-03-31",
    filters=[("FutureRoot", "in", ["ES", "NQ"])],
)

# Use with DuckDB
import duckdb
result = duckdb.query("""
    SELECT Date, AVG(Close) as avg_close
    FROM dataset
    GROUP BY Date
""").df()

# Use with Polars
import polars as pl
lf = pl.scan_pyarrow_dataset(dataset)
df = lf.collect()
```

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

Every update creates a new snapshot with a unique suffix (7-character base-36
encoding of the Unix timestamp, e.g. `0T4DW00`). Suffixes sort lexicographically
in chronological order and are valid through April 5, 4453 (when 36^7 seconds
elapses since the Unix epoch). You can read from any snapshot.

**Registry methods supporting `snapshot`:**
- `read_data(name, ..., snapshot=...)` - returns pandas DataFrame
- `read_data_pl(name, ..., snapshot=...)` - returns Polars DataFrame
- `pyarrow_dataset(name, ..., snapshot=...)` - returns PyArrow Dataset

Use `get_latest_snapshot()` to inspect or record the exact snapshot being read
before passing it explicitly — useful when you need a reproducible read or want
to log provenance.

```python
# Read from current snapshot (default)
df = registry.read_data("md.futures_daily", start_date="2024-01-01")

# Inspect the snapshot selected by the registry
suffix = registry.get_latest_snapshot("md.futures_daily")
print(suffix)  # e.g. "0T4DW01"

# Pin to a specific snapshot for a reproducible read
df = registry.read_data(
    "md.futures_daily",
    start_date="2024-01-01",
    snapshot=suffix,
)

# Read from a specific historical snapshot by known suffix
df = registry.read_data(
    "md.futures_daily",
    start_date="2024-01-01",
    snapshot="0T4DW00",
)

# Also works with read_data_pl and pyarrow_dataset
df_pl = registry.read_data_pl("md.futures_daily", snapshot="0T4DW00")
dataset = registry.pyarrow_dataset("md.futures_daily", snapshot="0T4DW00")
```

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
