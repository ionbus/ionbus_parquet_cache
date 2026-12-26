# Local version 2 reference site

Use `ionbus_parquet_cache.v2` for local RC1 datasets. The existing package
root imports and maintenance tools still use the 1.x layout. Keep the two
cache roots separate. The 1.x writers and maintenance tools in this tree
recognize ID-only manifests even without `latest`. The released 1.8.2.0
guard can miss these datasets when the pointer is absent. Older tools
may classify live v2 files as orphans. If a dataset contains both layouts, stop writers,
back it up and review both histories before restoring a known-good copy
in a separate root.

Staged files use normal file permissions subject to the process umask and
directory ACLs. For example, a umask of `022` normally produces `0644` files.

The [generator](build_reference_cache.py) creates a
small example using the new storage modules.

From the repository root, in a development environment with the package
dependencies installed, run the following commands. The generator requires
a new destination and refuses to overwrite an existing directory.

```bash
export PYTHONPATH="$PWD/..${PYTHONPATH:+:$PYTHONPATH}"
python docs/design/build_reference_cache.py /tmp/ionbus-reference
```

The site has one DuckDB catalog and one cache named `market`. The first
daily snapshot has one trading day. The second reuses that file and adds
another day. The quotes dataset has monthly partitions split into instrument
buckets. The calendar is a non-dated import.

The current prices manifest is `market/Daily_prices/_meta_data/1H4DW01.parquet`.
Its optional provenance is `market/Daily_prices/_provenance/1H4DW01.json`.
The directory determines the local dataset name. Each manifest keeps the
name used when that snapshot was published. Renaming a local dataset
directory leaves historical files unchanged. Open the new name before
updating and refresh any catalog listings that refer to the old path.
Regenerate development fixtures created with name-prefixed manifests.

```python
from pathlib import Path

from ionbus_parquet_cache.local_snapshots import LocalSnapshots
from ionbus_parquet_cache.site_catalog import read_catalog

site = Path("/tmp/ionbus-reference")
catalog = read_catalog(site / "catalog.duckdb")
for row in catalog["datasets"]:
    print(row["kind"], row["name"], row["schema_summary"])

prices = LocalSnapshots(site / "market/Daily_prices", "Daily_prices", "dated")
current = prices.open()
print(current.header["suffix"])              # 1H4DW01
print(current.inventory.to_pylist())         # two file references
print(prices.read_data(current))             # pandas
print(prices.dataset(current).to_table())    # Arrow
print(prices.read_provenance(current))
print(prices.read_data(prices.open("1H4DW00")))  # one trading day
```

## Dataset and registry APIs

```python
from ionbus_parquet_cache.v2 import CacheRegistry, DatedParquetDataset

registry = CacheRegistry()
registry.add_cache("market", site / "market")
print(registry.read_data("market:Quotes", instruments=["ES"]))
print(registry.read_data("market:calendar"))

daily = DatedParquetDataset.open(site / "market", "Daily_prices")
print(daily.read_data(start_date="2024-01-03"))
print(daily.get_annotations())
print(daily.read_provenance())
```

Use the regular constructor for new datasets. Use `open()` on an existing
dataset to restore its configuration. Reads stay pinned until `refresh()`.
Call `is_update_available()` to check without changing the selection.
Use `open(..., snapshot="1H4DW00")` to read a known manifest even if the
pointer is missing. Explicit recovery with `open(..., ignore_latest=True)`
leaves the pointer unchanged. A stale writer must refresh before updating.

Dated updates accept a `DataSource` through `dataset.update(source)`.
Calendar dates are Arrow `date32` for all partition granularities. Pandas
keeps `.dt` access, although timestamp resolution can change. Only
timezone-free midnight timestamps can be converted to calendar dates.
Use `NonDatedParquetDataset.import_snapshot()` for Parquet files or Hive
directories. The v2 writer refuses legacy datasets and replicas.

## Convert a trusted local 1.x cache

**Use 1.8.2.0 as the minimum version for any 1.x tools still in use
during migration.** Its guard recognizes `latest` and name-prefixed
manifests. Keep 1.x tools pointed exclusively at the old cache root.

Version 2 accepts only text and integer YAML mapping keys. Quote keys
such as `"NO"`, `"on"`, `"yes"`, `"off"`, `"2024-01-01"` and `"1.50"`
to preserve their spelling. For example, write `{"NO": Norway}` because
the YAML parser interprets unquoted `NO` as false. Integer keys may
remain unquoted. This rule applies to keys, so boolean and date values
can stay as they are.

**Only use a trusted source.** Both preview and conversion load legacy
pickles, which can execute Python code. The preview builds a temporary
copy, so allow enough free space. It prints metadata and provenance that
may include local configuration. The destination must be a new path
outside the source. The converter includes existing `yaml/` and `code/`
directories. Review their contents before sharing.

```bash
python -m ionbus_parquet_cache.convert_cache /data/cache-v1 /data/cache-v2 --dry-run
python -m ionbus_parquet_cache.convert_cache /data/cache-v1 /data/cache-v2
python -m ionbus_parquet_cache.convert_cache /data/cache-v1 /data/prices-v2 --dataset Daily_prices Quotes --all-snapshots
```

By default only the newest snapshot of each dataset is converted. Add
`--all-snapshots` to both commands for full retained history. Conversion
preserves snapshot IDs and reuses shared files. It cannot reconstruct rows
lost by an earlier update or remove historical duplicates. Validate the
result on a copy before switching applications.

Use `--dataset` with one or more exact names to limit conversion. A name
selects both dated and non-dated datasets when both exist. Unknown names
stop conversion. The cache-wide `yaml/` and `code/` directories are
included even for a partial conversion.

Both modes check all selected snapshot metadata and provenance before
copying data. The error report identifies the dataset kind, name, snapshot
ID and affected fields. Fix unsupported values in a trusted working copy
or narrow the selection. Keep the source stable during conversion because
the converter rereads metadata one snapshot at a time to bound memory.

Data files requiring physical date conversion are rewritten with Zstd
compression, even if the source used Snappy. Conversion processes one
source row group at a time and preserves its boundaries up to PyArrow's
writer limit. Allow memory for the largest decoded row group. Other
data files are copied byte for byte.

## Low-level storage

A manifest stays pinned to its ID. Call `open()` again to resolve the
current pointer. An explicit ID bypasses the pointer. For recovery,
`open(ignore_latest=True)` scans for the newest manifest without making
changes. `LocalSnapshots.repair_latest()` verifies the newest manifest,
its files and provenance before replacing the local pointer. It also
works on replicas with valid ownership records and leaves them read-only.

The [manifest](../../snapshot_manifest.py) stores the dataset schema as
Arrow IPC and the inventory as Parquet. The local publisher expects
completed data files and a single responsible writer. It stages the
provenance, manifest and pointer in that order. A failure after the
manifest is visible can leave a stale pointer. Check the data and repair
the pointer before resuming publication.

Run the format and recovery tests independently with

```bash
python -m pytest tests/test_local_snapshots.py tests/test_site_catalog.py tests/test_v2_datasets.py tests/test_convert_cache.py -q
```

## Local sync and ownership

Use the v2 module directly during RC1 development. The installed 1.x sync
command still targets the older layout. The examples below assume the
reference site above and a new destination outside the source cache.

```bash
python -m ionbus_parquet_cache.local_sync pull /tmp/ionbus-reference/market /tmp/ionbus-copy --dry-run
python -m ionbus_parquet_cache.local_sync pull /tmp/ionbus-reference/market /tmp/ionbus-copy
python -m ionbus_parquet_cache.local_sync pull /tmp/ionbus-reference/market /tmp/ionbus-copy --dataset Daily_prices --all-snapshots
```

A pull records the source root, dataset kind and name in a destination-only
`_upstream.json`. Repeat the pull from the same source to refresh the
replica. A copy of a replica follows its immediate source. To retrieve
a known snapshot use `--dataset Daily_prices --snapshot 1H4DW00`.
The destination keeps its newest snapshot selected.

An ordinary whole-cache pull warns and skips datasets owned locally at
the destination. It also skips upstream replicas whose first pull has
yet to publish `latest`. Other datasets continue to sync. Explicitly
requesting either with `--dataset` reports an error. If the pull skips
every dataset, it leaves the shared YAML and code directories alone.

If a pull stops after copying a manifest but before updating `latest`,
retry the ordinary pull from the recorded source. This also works after
the source publishes a newer snapshot. To recover offline, run
`repair_latest()` on the local replica. Repair the pointer first if
you only want to pull older history.

A first pull with `--independent` creates a writable copy. A push also
leaves a new destination independently writable. Neither operation can
replace an existing replica's ownership. Both directions copy cache-wide
`yaml/` and `code/` by default, including when selecting a single dataset.
Use `--no-yaml` and `--no-code` to skip them. The destination keeps each
file's source identity and last synchronized checksum in `_sync_sources.json`
at the cache root. In a replica-only cache, sync replaces unmodified
copies. If any destination dataset is locally owned, including after
takeover or an independent pull, sync warns and keeps existing code and
YAML even when syncing a different dataset. New files still transfer.
Review upstream changes before using `--update-code` on pull or push to
allow replacement of unmodified copies in both directories. Local edits
and differing untracked files remain protected with that flag. Use
`--no-code` or `--no-yaml` to exclude a directory entirely.
On older replicas, matching copies establish the initial checksum.
Preview prints metadata and provenance, so review its output before sharing it.

Snapshot files are immutable. By default, pull and push trust a matching
dataset-relative path and file size on both sides. Sync uses the local
manifest for an existing snapshot and skips hashing reused data and
provenance even when a new snapshot references them for the first time.
It verifies new copies and stops on size mismatches. Mutable YAML and
code files still use checksums to detect edits.

Use `--verify` periodically or when you suspect corruption. It compares
the selected manifests and checksums their referenced files on both
sides. The default check can miss changed contents of the same size.
Add `--all-snapshots` to verify the full retained source history.

### Follow a moved source

If a share moves or mounts under a new path, use `relocate-source` with
the replica cache, the old source root recorded in `_upstream.json` and
the new source root, in that order. The old root can be offline. For
example, after moving the reference cache to `/mnt/market`, run

```bash
python -m ionbus_parquet_cache.local_sync relocate-source /tmp/ionbus-copy /tmp/ionbus-reference/market /mnt/market --dry-run
python -m ionbus_parquet_cache.local_sync relocate-source /tmp/ionbus-copy /tmp/ionbus-reference/market /mnt/market
python -m ionbus_parquet_cache.local_sync pull /mnt/market /tmp/ionbus-copy
```

Choose a trusted replacement source. By default the command checks every
replica following the old root. If the source retired some datasets, add
`--dataset Daily_prices Quotes` to both relocation commands to move only
those named replicas. Unselected replicas keep their recorded source.
Each selected replica needs at least one shared snapshot ID and matching
manifests for every shared ID. The command reports blocking datasets
together before changing any records.

Relocation updates the matching ownership records and the source identity
for tracked YAML and code files. This tracking is cache-wide even with
`--dataset`. Relocation leaves local edits, snapshots,
`latest` and other sources alone. Each record is replaced atomically.
If interrupted, rerun the same command to finish the remaining records
before pulling. The subsequent pull fetches any newer data.

### Take ownership

To stop following a source, first review the downloaded configuration and
code. Local updates can execute that code after takeover. The following
command detaches the named dataset without modifying its snapshot.

```bash
python -m ionbus_parquet_cache.local_sync take-ownership /tmp/ionbus-copy Daily_prices
```

For a non-dated dataset add `--kind non-dated`. Local sync currently
preserves destination history and does not implement deletion or renaming.
