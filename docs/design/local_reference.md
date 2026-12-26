# Local version 2 reference site

Import local RC1 datasets directly from `ionbus_parquet_cache`. Keep the two
cache roots separate. The 1.x writers and maintenance tools in this tree
recognize ID-only manifests even without `latest`. The released 1.8.2.0
guard can miss these datasets when the pointer is absent. Older tools
may classify live v2 files as orphans. If a dataset contains both layouts, stop writers,
back it up and review both histories before restoring a known-good copy
in a separate root.

The installed v2 commands are `convert-cache`, `sync-cache`, `cleanup-cache`,
`restore-cache`, `rename-cache`, `subset-cache`, `yaml-create-datasets`,
`update-cache`, `import-npd`, `repair-cache` and `publish-catalog`.
Use `convert-cache` only
with trusted 1.x input. The other commands operate on local v2 caches.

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

## Publish a site catalog

The reference generator writes `site.yaml` and `market.yaml` alongside
the sample catalog. Use the same command to preview or republish it.

```bash
cd /tmp/ionbus-reference
publish-catalog site.yaml catalog.duckdb --dry-run
publish-catalog site.yaml catalog.duckdb
```

The preview builds a temporary database, reads it back and prints the
public site, cache and dataset rows as JSON. Publication validates a
staged DuckDB file before replacing the destination. An existing output
must be a readable catalog for the same site ID.

Each cache ID in the site YAML has a public name and root URI. Set
`local_root` to the cache directory on the publisher's machine and
`listing` to its listing YAML. Both paths resolve relative to the site
YAML and stay out of the export. Keep these operator files outside a
public web root. For a hosted site the definition might look like this.

```yaml
site_id: example
name: Example
catalog_uri: https://example.org/catalog.duckdb
caches:
  market:
    name: Market
    root_uri: https://example.org/market
    local_root: market
    listing: market.yaml
```

In `market.yaml`, list each dataset under its kind. An empty mapping
uses defaults. Unlisted datasets stay out of the catalog and remain
accessible to anyone with direct read access.

```yaml
dated:
  Daily_prices:
    tags: [prices, daily]
    expected_frequency: daily
    expected_coverage: Previous trading day
  Quotes: {}
non-dated:
  calendar:
    description: Exchange holidays
    include_schema: false
```

The publisher opens the current manifest for each listed dataset.
Dated listings inherit the saved description unless overridden. Other
descriptions are blank by default. Schema summaries include Arrow field
names and types unless `include_schema` is false. Notes, provenance,
source settings, snapshot IDs and actual coverage stay out of the export.
Rebuild the catalog after a listing or advertised schema changes. Routine
dataset updates leave the catalog alone.

## Dataset and registry APIs

```python
from ionbus_parquet_cache import CacheRegistry, DatedParquetDataset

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
directories. A synced v2 dataset is independently writable. Convert
legacy datasets before updating them.

## Import a non-dated snapshot

Use the installed `import-npd` command with an existing local cache
root, a dataset name and a Parquet file or Hive directory. The example
copies the reference calendar under a new name.

```bash
cache=/tmp/ionbus-reference/market
source_file="$cache/non-dated/calendar/_data/1H4DW02/data.parquet"
import-npd "$cache" calendar_copy "$source_file" --dry-run
import-npd "$cache" calendar_copy "$source_file"
```

A dry run reads the input, computes checksums and validates the proposed
inventory without copying files or publishing a pointer. The ID can change
between preview and publication. The default checks every Parquet footer.
`--skip-validation` skips the additional per-file footer checks. Arrow
still needs a readable dataset schema.

Use `--info-file PATH` for YAML notes, annotations and column descriptions.
Omitted fields carry forward. Use `--provenance-file PATH` for a YAML mapping
specific to this snapshot. The writer stores it as JSON and records the
reference in the manifest.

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

**Only use a trusted source.** The converter is the only version 2 tool
that reads 1.x pickles. Both preview and conversion can execute Python
code when loading metadata, non-dated info or provenance. Keep these
files inside the source cache. The preview builds a temporary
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

### Switch applications and roll back

1. Keep the 1.x environment and original root available. Pause writers and
   incoming syncs while making a consistent copy. Rehearse conversion on
   that trusted copy first.
2. Compare snapshot IDs, date ranges, row counts, keys and representative
   values in the two environments. Check notes and provenance. If you
   selected full history, open at least one older snapshot by ID.
3. For the actual switch, stop writes, convert the final source to a fresh
   destination and repeat the checks. Point version 2 readers at that
   destination. Keep one writer per dataset and resume it only after
   validating reads.
4. To roll back, stop version 2 writes and syncs. Switch both the software
   and the cache path back to 1.x. The original root stops at the point of
   conversion. Preserve the version 2 directory and replay later updates
   from the upstream data source if needed. There is no reverse converter.

## Low-level storage

A manifest stays pinned to its ID. Call `open()` again to resolve the
current pointer. An explicit ID bypasses the pointer. For recovery,
`open(ignore_latest=True)` scans for the newest manifest without making
changes. `LocalSnapshots.repair_latest()` verifies the newest manifest,
its files and provenance before replacing the local pointer. The same
procedure works for local updates and downloaded snapshots.

Run repair as the dataset's single writer. Use `--non-dated` for a
non-dated dataset. The preview verifies the same files as the repair.

```bash
cache=/tmp/ionbus-reference/market
repair-cache "$cache" Daily_prices --rebuild-latest --dry-run
repair-cache "$cache" Daily_prices --rebuild-latest
```

If the newest manifest or a referenced file fails verification, repair
stops and leaves the pointer unchanged. A correct pointer keeps its
modification time. Replacing a missing, stale or malformed pointer
restarts the cleanup grace period.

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

## Local sync

The installed `sync-cache` command runs the same local sync as the module below.
The examples assume the
reference site above and a new destination outside the source cache.

```bash
python -m ionbus_parquet_cache.local_sync pull /tmp/ionbus-reference/market /tmp/ionbus-copy --dry-run
python -m ionbus_parquet_cache.local_sync pull /tmp/ionbus-reference/market /tmp/ionbus-copy
python -m ionbus_parquet_cache.local_sync pull /tmp/ionbus-reference/market /tmp/ionbus-copy --dataset Daily_prices --all-snapshots
```

Push and pull both use source first and destination second. Each cache
is independently writable. Schedule exactly one writer per dataset and
coordinate incoming transfers with updates. Sync does not execute code.
Review downloaded configuration and code before running local updates.

For a known snapshot use `--dataset Daily_prices --snapshot 1H4DW00`.
Historical pulls preserve a newer destination pointer. Retry a transfer
interrupted before `latest` with the same or a newer snapshot. For a
damaged pointer use the repair procedure above.

### Repeat a transfer with different local names

Save the following as `/tmp/market-sync.yaml`. Relative roots resolve
from the directory containing the YAML file. An empty mapping keeps the
source name. Omitting `datasets` selects the whole cache.

```yaml
source_cache: ionbus-reference/market
dest_cache: combined
datasets:
  Daily_prices: {dest_name: US_daily_prices}
  calendar: {}
include_yaml: true
include_code: false
```

```bash
python -m ionbus_parquet_cache.local_sync pull --config /tmp/market-sync.yaml --dry-run
python -m ionbus_parquet_cache.local_sync pull --config /tmp/market-sync.yaml
```

If the source moves, edit `source_cache` and rerun the command. The
destination needs no ownership record or sync configuration for reads.
Changing a mapping selects a new destination and leaves the previous one
intact. Manifest bytes and creation names survive the transfer.

### Review conflicts before writing

Preflight checks the selection before copying any files. A normal sync
stops if the destination is newer. A shared snapshot ID must have identical
manifest bytes. Sync checks the selected IDs and the current destination
ID when available at the source. Use `--all-snapshots` for full history.

Existing immutable data and provenance with matching relative paths and
sizes skip hashing. New copies are verified. Use `--verify` to checksum
selected files on both sides and detect same-size corruption.

Sync includes cache-wide `yaml/` and `code/` by default and compares
their contents. Use `--no-yaml` or `--no-code` to exclude either directory.
Differences stop the transfer. Review them before supplying `--force`,
which can overwrite local edits in both directories. This flag is available
only on the command line. It can restore damaged files when the source
agrees with every retained reference and can add older history to a newer
cache. It never replaces a conflicting manifest, rolls back `latest` or
deletes files. Use `--dry-run` to preview changes. The preview includes
metadata and provenance, so review it before sharing.

### Mirror historical removals

Use `--delete` only when the source should determine which older snapshots
remain in the selected destination datasets. This can remove independent
local snapshots. Preview the paths first.

```bash
python -m ionbus_parquet_cache.local_sync pull --config /tmp/market-sync.yaml \
    --all-snapshots --delete --grace-seconds 3600 --dry-run
```

Omit `--dry-run` to apply the plan. Both push and pull require
`--all-snapshots` and an explicit reader grace with `--delete`. The
command checks both histories before writing and completes every transfer
before removing files. It retires destination snapshots older than the
source tip and absent from the source. It preserves newer history even
with `--force`, along with shared files, unrelated datasets, destination-only
code and YAML, and operator files.

A pointer advance starts a new grace period. With a positive grace,
the preview marks affected snapshots as `DEFER`. Repeat the sync after
the grace period to retire them. No background deletion is scheduled.

## Clean up local v2 history

Run cleanup as the dataset's single writer. Schedule it separately from
publication, repair and sync. This example previews one dated dataset
and keeps its newest snapshot.

```bash
python -m ionbus_parquet_cache.local_cleanup /tmp/ionbus-reference/market Daily_prices --keep-last 1 --grace-seconds 3600
```

Use `--snapshot 1H4DW00` in place of `--keep-last 1` to retire just that
historical ID. Add `--non-dated` for a dataset under `non-dated/`.
Review the preview, then repeat with `--apply` to recompute the plan
and remove the listed files. The current snapshot always stays.

Choose a grace period long enough for readers to finish. The local
planner protects **all** history until that many seconds have passed
since the last local update of `latest`, using its modification time.
A pointer repair restarts the wait. If updates arrive more often than
the grace period, cleanup can stay deferred indefinitely. Use zero
only when no readers need the old snapshots.

Cleanup validates the pointer, reads every manifest and checks referenced
file sizes before removing anything. It retires manifests first and
removes only data and provenance unique to the retired set. The first
daily snapshot's data file survives because the second still uses it.
Cleanup leaves unrelated files and existing orphans alone. An interrupted
cleanup can leave orphan files.

## Trim, undo and rollback

Run these commands as the dataset's single writer. Each command previews
by default. Add `--apply` to verify the source files again and publish
a new snapshot. Use the ID printed by the applied command for later
operations. The preview ID depends on the clock and can change.

```bash
cache=/tmp/ionbus-reference/market
python -m ionbus_parquet_cache.local_restore trim "$cache" Daily_prices --before 2024-01-03
```

Trim excludes whole partitions ending before the cutoff. The example
keeps January 3 and drops January 2 from the new inventory. A monthly
partition overlapping the cutoff stays intact. The command skips a trim
that changes nothing and refuses one that would remove every partition.

After applying the trim, preview an undo using the trim ID you recorded.
For example, if the applied ID was `1H4DW02`, run

```bash
python -m ionbus_parquet_cache.local_restore undo-trim "$cache" Daily_prices 1H4DW02
```

Undo requires that exact trim to still be current and the pre-trim
snapshot to remain available. Keep it until you have checked the result.
If another update has arrived, review those changes before choosing an
explicit rollback. Rollback makes the selected snapshot's contents
current, so later changes will be absent from the new snapshot.

```bash
python -m ionbus_parquet_cache.local_restore rollback "$cache" Daily_prices 1H4DW00
```

Use `--non-dated` for a non-dated rollback. All three operations reuse
verified data files, copy any provenance to the new snapshot ID and
publish `latest` last. Existing snapshots stay readable until cleanup.
In `cache_history()`, `base_snapshot` identifies the previous current
snapshot and `source_snapshot` identifies the source of the contents.

## Create a local dated subset

Save this as `/tmp/subset.yaml`. The cache roots resolve relative to the
specification file.

```yaml
source_cache: ionbus-reference/market
dest_cache: sample-cache
datasets:
  Daily_prices:
    dest_name: ES_prices
    instruments: [ES]
    start_date: 2024-01-03
    columns: [Date, Ticker, Close]
```

```bash
subset-cache /tmp/subset.yaml --dry-run --count
subset-cache /tmp/subset.yaml
```

The Python equivalent is `local_subset("/tmp/subset.yaml")` after
`from ionbus_parquet_cache import local_subset`.

The example selects one row. The writer pins the source snapshot and
publishes an independent dated dataset. Use `--source-snapshot ID` to
read a specific retained version. Repeat runs skip an unchanged source
snapshot and spec. Use `--force` to republish. Each dataset reports its
own result, so one failure can leave other subsets successfully published.

In history, `base_snapshot` links to the preceding local version and
`source_snapshot` identifies the input. JSON provenance includes the
source and destination cache paths and the subset specification path.
Review them with `sync-cache pull --dry-run` before sharing the subset.

## Create and update dated datasets from trusted configuration

**Review the configuration and code before running either command.**
Both commands load configured sources and cleaners, including during
`--dry-run`. The preview skips publication but can call source preparation
and availability methods. Reading or syncing a snapshot does not execute
those hooks.

Save this as `/tmp/ionbus-reference/derived.yaml`. The cache path resolves
relative to the YAML file. The built-in `DPDSource` reads a v2 dataset in
the same cache. Use `dpd_cache_path` or a registered `dpd_cache_name` in
`source_init_args` to read another local cache.

```yaml
cache_dir: market
datasets:
  derived:
    source_class_name: DPDSource
    source_init_args: {dpd_name: Daily_prices}
    date_partition: day
```

Create the first snapshot with one day of data.

```bash
yaml-create-datasets /tmp/ionbus-reference/derived.yaml derived --end-date 2024-01-02
```

Once the clock advances to the next second, add the remaining day from
the source. The second command uses the configuration captured in the
current manifest. It no longer needs the YAML file. Any configured source
and cleaner modules must still be available.

```bash
update-cache /tmp/ionbus-reference/market derived
```

Omitting the name selects all dated datasets in the cache, including
ones without a configured source. Select a name to update one dataset.
Readers that require chronological order should sort by the date column.

Rerun `yaml-create-datasets` to apply revised YAML settings. Existing
partition layouts must match. With `--preserve-config`, the command keeps
the saved configuration and uses the supplied YAML for source, cleaner
and transform settings during this run. Missing or stale pointers require
repair before updating an existing dataset.

## Rename a local dataset

Run this example last, since the other examples use the original name.
Coordinate both names with writers and finish reads using the old path
before applying the move.

```bash
cache=/tmp/ionbus-reference/market
rename-cache "$cache" Daily_prices US_daily_prices
rename-cache "$cache" Daily_prices US_daily_prices --apply
```

From a source checkout use `python -m ionbus_parquet_cache.local_rename`
in place of `rename-cache`. Add `--non-dated` to select the dataset under
`non-dated/`. The command checks the pointer, retained manifests and
referenced file sizes. It refuses an occupied destination, including an
empty directory or a dangling link.

Applying the rename moves the directory once. It preserves all files,
including `latest`, historical manifests and provenance. Open the new name
in a fresh registry. Update any YAML references and republish the site
catalog if the dataset was listed. The command leaves these external
references to the operator. To give a copy a different name during sync,
use `dest_name` in the sync configuration instead.
