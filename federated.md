# Federated Parquet caches

**Version 2 is a clean format break.** Each site publishes one DuckDB
catalog. Each dataset has a mandatory `latest` file and one immutable
Parquet manifest per snapshot. The first 2.0 prerelease targets local
caches only. Subsequent builds add GCS, HTTP(S) and S3 access and pulls
using the same on-disk formats.

This document describes the 2.0 design. Command names and YAML options
are proposed interfaces. See the [implementation plan](#implementation-plan).

| Release | Cache layout | Compatibility |
| --- | --- | --- |
| 1.x | Existing gzip pickles | Pin `ionbus-parquet-cache<2` while operating an unconverted cache. |
| 2.0 | Parquet manifests, `latest` and portable sidecars | Open version 2 caches only. The trusted conversion command is the only code that may load 1.x pickles. |

The manifest and catalog schemas have independent versions.
Version 2 starts with manifest schema 1.0. The aim is portable
reads without deserializing executable Python objects. The
[metadata benchmark](docs/design/snapshot_benchmark.md) also found smaller,
faster manifests for large inventories.

**A site advertises what it hosts. Each cache independently decides what is current.**
A user can search across downloaded catalogs while offline. Once the user selects
a dataset, the reader can go directly to its cache, even if the site's catalog
publisher is offline. A cache can still operate without joining a federation.

## One responsible writer per dataset

**Each dataset has exactly one responsible writer.** Writers may update
different datasets in the same cache at the same time. Each writer serializes
all changes to its dataset, including updates, imports, incoming syncs,
cleanup, rename, trim, undo and pointer repair. Schedule these operations
so they never overlap. The optional local update lock does not coordinate
all these operations or protect remote destinations.

### Independent caches

The single-writer rule is an operational responsibility. Every destination
is an independent cache. A successful pull leaves ordinary writable datasets.
Choose which process updates each dataset and coordinate local writes with
incoming syncs. Review downloaded code before enabling local updates.
Sync itself must never execute downloaded code.

Keep source locations and name mappings in the operator's sync YAML.
Moving a source means editing that configuration or using a different
command-line path. Reading, writing and repairing a dataset require no
sync configuration or ownership record. The local directory gives the
dataset its current name. A manifest records the name at publication.

## Recognizing the dataset format

Use version 2 by default. There is no cache-wide version file. A new cache
can start empty or with just `yaml/` and `code/`. The first write publishes
the dataset's Parquet manifest and then `latest`.

- A snapshot metadata file named `_meta_data/<name>_<ID>.pkl.gz` identifies
  1.x. If encountered, direct the owner to the converter without opening
  the pickle. Do not mix formats within a dataset.
- A 1.x non-dated dataset can lack pickle metadata. Before writing to
  an existing non-dated directory, check for a file `<name>_<ID>.parquet`
  or directory `<name>_<ID>/` directly under its root. Either indicates
  a legacy snapshot. Stop and suggest conversion. If the writer cannot
  verify an existing destination, do not assume it is new.
- For a normal read, go straight to the dataset's `latest` and validate
  the referenced Parquet manifest, including its `format_version`. A known
  ID goes straight to its manifest. Neither path needs a directory listing
  or a separate request to check for pickles.
- For a selected dataset, a missing pointer or manifest is a read error.
  If `latest` is missing, mention possible 1.x data and conversion even
  when listing is unavailable. Reads never create files.

## Converting a trusted 1.x cache

Keep 1.x tools on separate roots throughout migration. Use at least
`1.8.2.0` for legacy caches. That release detects `latest` and name-prefixed
manifests but can miss an ID-only v2 dataset when its pointer is absent.
Never run 1.x cleanup or writers against a v2 root. The stricter YAML key checks
begin in v2. Quote text keys that YAML would interpret as booleans,
nulls, dates or decimals. For example, use `{"NO": Norway}` to preserve
the country code.

Version 2 readers, writers, sync and maintenance commands never load pickles,
including provenance. Keep the legacy decoder isolated in the converter.

```bash
ionbus-cache convert /data/cache-v1 /data/cache-v2 --all-snapshots
```

1. Use a trusted source and a new destination root. Leave the source intact
   for rollback. By default convert the current snapshot of each dataset.
   Use `--dataset` to select names and `--all-snapshots` for retained history.
   Preserve IDs and lineage, including references to history outside
   the selection.
2. Check metadata and provenance across the selection before copying data.
   Report unsupported fields together with the dataset kind, name and
   snapshot ID. Normalize paths and partition keys and copy shared files
   once. Preserve source row groups up to the writer limit and use Zstd
   when rewriting physical dates. Copy other files unchanged. Inspect
   non-dated data files for missing schemas, partition values, sizes and
   checksums. Preview captured configuration and provenance before publishing.
3. Generate manifests and `latest` in staging. Verify row counts, schemas,
   partition values and sample reads against the source. Allow only the
   documented normalization of the designated date column when comparing
   schemas. Conversion preserves existing rows, including any duplicates
   from older daily updates. Check affected datasets before migration.
4. Make the destination available only after validation. Switch clients together and keep 1.x
   tools pointed exclusively at the old root.

## Three independent update schedules

The site directory and cache listings share one published catalog in the
first version. Dataset snapshots have their own publication schedule.

| Scope | Owner and contents | When to publish |
| --- | --- | --- |
| Site directory | A site lists its cache IDs, root URIs and catalog locations. | A cache joins, moves or leaves. |
| Cache catalog | Each cache lists its datasets, types, descriptions, tags and optional schema summaries. | A dataset joins, leaves or changes its description or expected schedule. |
| Dataset | Its cache publishes a pointer to the current immutable snapshot. | The cache publishes a new default snapshot. |

For example, a site hosts a market data cache and a reference cache. Prices
update every minute. An exchange calendar changes twice a year. Publishing
prices should touch only the price dataset. It should require no rewrite of
the site directory, the calendar, or any user's local search database.

### Expected delivery and actual coverage

**Publishing a snapshot never triggers a catalog update.** This holds
for routine deliveries, late arrivals, corrections and backfills. A cache
can publish snapshots even when the catalog publisher is offline.

The catalog can describe the expected frequency and the period each delivery
normally covers. Both fields are optional and descriptive. They do not
schedule work or certify that data arrived.

| Dataset | expected_frequency | expected_coverage |
| --- | --- | --- |
| Daily_prices | daily | Previous trading day |
| Weekly_sales | weekly | Previous calendar week |
| Exchange_calendar | irregular | Updated when holidays change |

A user can search offline for datasets expected to cover yesterday.
To check whether yesterday's prices actually arrived, read the selected
cache's latest pointer and inspect the snapshot's coverage metadata.
If coverage is unavailable, report it as unknown. A new snapshot may correct
old prices without extending coverage, so its publication time alone cannot
answer that question.

Keep the current suffix, actual data dates, row counts and last successful
data update out of both the site export and local search database.
Catalog sync times describe only when the user retrieved the listings. If a publisher changes the expected
schedule, include that change in the next catalog publication.

## Searching across sites

### One published file per site, one combined file per user

Each site publishes one downloadable catalog. The user configures the site
URLs and combines the listings into one local DuckDB database for offline search.
No site needs to know which other sites the user follows.

### Why the site catalog uses DuckDB

**We use DuckDB because we can expand what a site publishes while
keeping one downloadable file and a stable set of core tables.** We can
start by answering “Which caches carry daily prices?” without deciding
up front how to represent every future question about those datasets.

Suppose we later want to answer “Which datasets would I need to rebuild
if I corrected daily prices?” A publisher could add an optional
`dataset_dependencies` table to `catalog.duckdb`, with one row for each
link between a derived dataset and an input. Several derived datasets can
share an input, and each can have many inputs. The existing `datasets`
table still has exactly one row per dataset.

Older clients keep searching the same core tables. Newer clients can join
the dependency table when present. If a site omits it, the client reports
that dependency information is unavailable. A site can adopt the new
feature on its own schedule without coordinating a federation-wide upgrade.

This works if readers select known columns, ignore unfamiliar optional
tables and check for optional features before using them. Reserve a major
catalog schema version change for incompatible changes to the core tables.
**Keep the existing DuckDB 1.0 minimum. Recommend current DuckDB 2.x
for new environments.** Use `duckdb>=1.0` on PyPI and
`python-duckdb>=1.0` on conda-forge. Test the oldest supported release
before raising the minimum for a specific feature or compatibility issue.

Target the 1.0 storage format for site catalogs. Keep the catalog schema
version independent of the DuckDB file format.
[DuckDB introduced explicit storage versions in 1.2](https://duckdb.org/docs/sql/statements/attach)
and 2.0 defaults to its newest format. On DuckDB 1.2 and later create
each staged catalog explicitly.

```sql
ATTACH 'catalog.duckdb' AS site (STORAGE_VERSION 'v1.0.0');
```

On DuckDB 1.0 and 1.1, use native file creation without that option.
Verify that a 1.0 reader can open exports from each supported publisher.
Run the suite on the minimum and current releases. Test catalogs in both
directions, including optional tables, and check Python, pip and conda
support on the supported platforms.

The initial catalog would contain these core tables.

- `export_info(format_version, export_id, published_at)`
- `sites(site_id, name, catalog_uri)`
- `caches(site_id, cache_id, name, root_uri)`
- `datasets(site_id, cache_id, kind, name, relative_path, description, tags, schema_summary, expected_frequency, expected_coverage)`

Use stable catalog and cache addresses without embedded credentials,
query strings or fragments. Supply authentication separately. Dataset
paths must equal the name for dated data or `non-dated/<name>` for
non-dated data. Publishers reject unknown fields, including misspellings
in schema summaries. Readers still ignore extra tables and columns.
The default limits are 256 MiB per catalog file, one million rows across
the core tables and 1 MiB per field measured as UTF-8 text, including
the complete text representation of a list.

The site operator runs `ionbus-cache publish site.yaml catalog.duckdb`.
Use `--dry-run` to inspect the public rows first. The
[local publisher](docs/design/local_reference.md#publish-a-site-catalog)
combines the site definition with each cache's listing YAML. Key listings
by dataset kind and name. The YAML selects visible datasets and stores optional
description overrides, tags and expected delivery details. A dated dataset can
supply its existing description. For non-dated datasets allow a description
in YAML and leave it blank when absent. Listing a dataset is a separate
decision from publishing its metadata. Catalog generation uses only the
public values of listed datasets. Omitting a listing does not restrict
direct access to its files.

Bind a site's identity to its locally configured URL. Reject changes of ID or
a conflicting registration. Keep search connections short and read-only and
test refreshing the local database while a notebook is open on Windows.

Keep aliases and sync status in local tables so importing a site never
overwrites user preferences. Republish the site file when any advertised
entry changes. Adding a dataset to one cache changes the site file.
Appending today's prices to an existing dataset changes only that dataset's
snapshot and pointer.

For example, a user looking for prices can see all locations before choosing one.

```sql
SELECT site_id, cache_id, kind, name, description, expected_frequency, expected_coverage
FROM datasets
WHERE name ILIKE '%price%' OR description ILIKE '%price%'
ORDER BY name, site_id, cache_id;
```

Keep both matches when two caches publish the same name. Use the full
identity (site, cache, dataset kind, dataset name) to open a result.
Matching names alone do not establish that datasets have the same history.
Preserve existing cache priority rules for ordinary local lookups.

### Publishing a complete catalog

**A successful refresh sees one complete export.** Readers already using an
older export may finish on that version. If publication or download fails,
keep serving the last validated copy. A cached response can delay visibility
of a new export.

1. Build a new database in a staging location. Commit all transactions,
   run [`CHECKPOINT`](https://duckdb.org/docs/current/sql/statements/checkpoint)
   and close all connections to the staged database. Verify the database
   file opens on its own, without a write-ahead log, and validate its export
   ID, schema and contents. Never edit the served file in place.
2. On local storage and filesystem-backed web servers, stage on the same
   filesystem and [atomically replace](https://docs.python.org/3/library/os.html#os.replace)
   `catalog.duckdb`. If replacement is blocked by an open handle, retry
   later. Never delete the old file first. On object storage, use a completed
   atomic replacement of a single object where supported. Otherwise publish
   immutable export URLs and switch a small pointer atomically.
3. Download the whole database in one request to a temporary local file.
   Restart interrupted downloads from scratch unless pinned to the same
   object version. Never combine byte ranges from different exports.
   Revalidate the stable URL when checking for updates.
4. Treat downloads as untrusted. Limit download size and row counts. Attach
   read-only in a separate connection and disable external access before
   querying. Require real core tables, reject views in their place and
   validate expected column types. Import only known columns. Register
   trusted sites only.
5. Validate the downloaded file before replacing that site's listings in a
   single local transaction. Roll back on failure. Keep aliases and previous
   results, and record the last successful sync and any error. A successful
   complete refresh can remove old entries.

Test a refresh while an earlier download is in progress and interrupt a
publisher before replacement. Verify each completed download matches one
entire export. For dataset snapshots, immutable Parquet files and manifests
provide the same guarantee when readers resolve `latest` once, the writer
switches it last, and cleanup retains files in use. The site catalog and
individual datasets advance independently.

## Selecting a dataset by name

Keep site and cache as separate fields in the catalog. Give each registered
cache a single alias in the user's registry. For example, a user could write
`site_a_market_data_cache:Daily_prices`. The proposed lookup is equivalent to
the existing Python call once the cache is registered.

```python
registry.get_dataset("Daily_prices", cache_name="site_a_market_data_cache")
```

Split the reference at the colon and look up the entire left side as an alias.
Never split on underscores. The local registry could hold this mapping.

| Alias | Site ID | Cache ID |
| --- | --- | --- |
| site_a_market_data_cache | site_a | market_data_cache |
| site_b_market_data_cache | site_b | market_data_cache |

Suggest `<site_id>_<cache_id>` when importing a cache. Let the user choose a
shorter alias such as `market`. If two pairs produce the same alias, require a
distinct alias before registering the second. Never silently redirect an existing
alias. On an approved root change, invalidate loaded objects for that cache.
A move outside approved roots needs explicit local approval.

- `Daily_prices` follows the existing cache search order. Importing a site
  never adds its caches to that order. A miss must make no network requests
  to imported sites. Keep the alias map separate from the search order.
- `market:Daily_prices` searches only the cache registered as `market`. An unknown
  alias or missing dataset must not fall back to another cache.
- Accept `alias:name` for local and federated aliases in all registry methods
  that take a dataset name. Reject combining it with `cache_name`.
- Use the catalog's kind and relative path to open a site result directly.
  If both kinds have the same name, keep the dated-first default and support
  an explicit `dataset_type` on all reads. Never probe both remote paths.

### When to continue searching

For unqualified names, try the next cache only after confirming that the
cache root is available and the dataset is absent. A missing root stops
the search and identifies the cache and its path. Use `alias:name` to
select another available cache explicitly.
An existing dataset with a missing or invalid `latest`,
a broken manifest or denied access stops the lookup. Report the cache and
path so the user can diagnose the error. On object storage a missing
pointer alone cannot establish that the dataset prefix is absent. If a
listing would be necessary but is unavailable, report the ambiguity and
suggest selecting a cache explicitly with `alias:name`. Direct lookups
never need listing access.

For shared configurations, store the site ID, cache ID, kind and dataset name
so the reference works even when users choose different local aliases.

## What does finding the latest snapshot cost?

In 1.x, [CacheRegistry._get_dpd](cache_registry.py) discovers datasets on a
cold lookup. On GCS, discovery lists the cache root and probes candidate
metadata directories. It then scans the chosen dataset's metadata names
to find the greatest eligible suffix. It loads only the selected metadata file.

[Dated datasets](dated_dataset.py) scan `_meta_data/` and exclude trimmed
snapshots. [Non-dated datasets](non_dated_dataset.py) scan their snapshot
directory. Repeated registry lookups reuse loaded objects. In particular,
`get_latest_snapshot()` returns the selected suffix on a cached object.
An explicit [update check or refresh](parquet_dataset_base.py) rediscovers
the current suffix.

| Method | Work to find the current suffix |
| --- | --- |
| Local scan | Examine all relevant directory entries. Elapsed time depends on the filesystem and its caches. |
| S3 scan | [ListObjectsV2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html) returns at most 1,000 keys per page. Scanning 100,000 snapshot keys takes at least 100 requests. |
| Plain HTTP(S) | A static server may offer no directory index. Readers need known object paths. |
| Version 2 | One small GET of `latest` for a known dataset, independent of snapshot count. |

These are request counts, not latency measurements. Fetching the selected
snapshot manifest and reading Parquet data are separate costs. A manifest
can be large if the **current snapshot** references many files.

## Opening a dataset directly

A catalog result supplies the cache root and the dataset's relative path.
Every published dataset requires a plain text file named `latest` directly
under its root.
For example, `site_a_market_data_cache:Daily_prices` resolves to a cache
and dataset. Read `Daily_prices/latest` relative to that cache. For a
non-dated dataset the path would be `non-dated/calendar/latest`.

The entire file contains the current **snapshot ID** (the existing suffix).

```text
1H4DW01
```

Allow a trailing newline and validate the ID against the seven-character
base-36 format in [snapshot.py](snapshot.py). No directory listing or
catalog refresh is needed. If the ID matches the reader's loaded snapshot,
the freshness check ends here.

For either dataset kind, resolve the ID to
`_meta_data/<ID>.parquet` under the dataset root. Read only the
manifest for that ID in one complete request, then open the selected data
files. A non-dated directory snapshot lists each file so even a static
server can serve it.

## Snapshot metadata format

### One manifest per snapshot

Write a Zstd-compressed Parquet manifest on **every** new dated or non-dated
publication, including local updates, imports, subsets and trims. This
manifest replaces the snapshot pickle and standalone JSON proposal.
The following layout shows two dated snapshots sharing one data file
and a non-dated import.

```text
Daily_prices/
    latest                                  # 1H4DW01
    _meta_data/
        1H4DW00.parquet
        1H4DW01.parquet
    _provenance/1H4DW01.json                # optional provenance
    Date=2024-01-02/1H4DW00.parquet         # reused data
    Date=2024-01-03/1H4DW01.parquet
non-dated/calendar/
    latest                                  # 1H4DW02
    _meta_data/1H4DW02.parquet
    _data/1H4DW02/data.parquet
```

Omit the dataset name from generated filenames. A dated partition can
contain one file per writing snapshot or use a part number for multiple
files. Preserve relative paths within imported directory trees. Converted
files may keep their original basenames. Always use the manifest inventory
to locate data, including files shared across snapshots.

Renaming `Daily_prices` to `US_daily_prices` changes only the directory
and any advertised listing. Resolve paths relative to the new directory.
Keep existing manifests, provenance and data byte-for-byte identical.
A subsequent local publication records `US_daily_prices` in its new manifest.

Treat `_meta_data/` as a reserved directory. A manifest must never enter a
data scan, including recursive scans, subset creation and orphan detection.
Store non-dated snapshot data under `_data/<ID>/`. The manifest identifies
the complete set of published files.

The [benchmark](docs/design/snapshot_benchmark.md) measured 10,000 file
references at 824,208 bytes, 5.6 ms to write and 7.9 ms to read with Parquet.
The 1.x pickle measured 940,349 bytes, 40.8 ms and 9.9 ms. Tiny snapshots
favored gzip. These are local synthetic measurements. The prototype also
reconstructed equal Arrow tables after two real incremental updates.

### Manifest schema 1.0

Each row describes one data file. Preserve row order and reject duplicate
paths. Read the inventory as a single Parquet file without inferring Hive
partitions from the manifest's own location.

| Column | Type | Meaning |
| --- | --- | --- |
| `path` | UTF-8 string | Relative to the dataset root, with forward slashes. |
| `partition_values` | Nullable struct | One typed field per partition key, in dataset order. Use a null column for unpartitioned data. |
| `size_bytes` | int64 | Nonnegative length of the stored data file. |
| `checksum` | UTF-8 string | Lowercase hex BLAKE2b-512 over the entire data file, matching the existing default. |

For the dated example, store the day partition identifiers as ISO strings
`"2024-01-02"` and `"2024-01-03"` in the manifest. Use the same strings for
directory names, matching updates and `get_partition_values()`. Reconstruct
the virtual `Date` column as an Arrow calendar date (`date32`). Verify
that it remains a date across reads, updates and sync.

Each dataset defines what its date means. For example, a trading date
can differ from a settlement date. Use that calendar date directly for
partitioning and filtering. Never infer a time zone or convert the date
through midnight or UTC. Store event timestamps in separate columns.

For day, week, month, quarter and year partitions, normalize the designated
date column to Arrow `date32` before schema comparison and merging. Day
partitions reconstruct it from the key. Other partitions store it in the
data files. Accept timezone-free midnight timestamps from existing sources.
Reject zoned timestamps and non-midnight times in this column with an
error identifying the field. Apply the same rules during conversion.

For pandas `read_data()`, RC1 converts the designated date to a timezone-free
datetime. Subsequent versions apply one mode to all Arrow calendar dates,
including non-dated tables. Resolve `date_mode=None` from
`IBU_PARQUET_DATE_MODE` on each call. The fallback is `arrow` with pandas
2.0 or newer and `datetime` on pandas 1.x. Also allow `python` for native
date objects. Leave timestamp fields unchanged.

Each partition column has one type across the manifest. Require all declared
keys on every partitioned row. A missing key is an error. Preserve explicit
nulls where allowed. The calendar example has one row with null partitions
and unknown date coverage. For partitioned
non-dated imports, capture the types inferred at import time and verify the
result matches a direct Hive read. Define the column types even for zero rows.

Store raw paths, never full URLs. Reject absolute paths, drive prefixes,
backslashes, empty segments, `.` and `..`. Encode each path segment once
when constructing an HTTP URL, preserving separators. For example,
`FutureRoot=ES/part 1.parquet` becomes `FutureRoot%3DES/part%201.parquet`.
Check containment within the approved root. Verify size and checksum on
full copies and explicit integrity checks. Range reads do not download
entire objects for checksumming. A missing referenced file is an error.

Store UTF-8 JSON under the Parquet footer key `snapshot`. The inventory's
own Arrow schema describes the four columns above. Store the **dataset**
schema separately in the JSON as Base64 of an Arrow IPC schema message.
Preserve field and schema metadata, nullability, nested types, time zones,
decimals and dictionaries. A reader must validate the version, kind, name
and ID before using any paths. Validate the creation name as a legal
dataset name without requiring equality with the directory name. Require
the kind and ID to match the request. Reject unknown major versions clearly.

Required fields for both kinds are `format_version`, `kind`, `name`, `suffix`,
`schema_ipc_base64`, ordered `partition_columns`, `cache_start_date` and
`cache_end_date`. Dated datasets also require `date_col` and `date_partition`.
Include `instrument_column` for instrument filtering. Bucketed datasets
require it together with `num_instrument_buckets` and the physical bucket
partition key. Apply [the existing algorithm](bucketing.py) to the UTF-8
instrument name, using unsigned CRC32 modulo the bucket count, then uppercase
base 36 padded to three characters. Filter by instrument within the bucket.

Descriptions, notes, annotations, lineage, captured configuration and
provenance references are optional for reading. Readers need no source
classes, update credentials or local configuration to interpret a snapshot.

Illustrative headers for the examples above follow. The Base64
strings are abbreviated. Coverage dates are ISO 8601 or null when unknown.

```json
{
  "format_version": "1.0", "kind": "dated",
  "name": "Daily_prices", "suffix": "1H4DW01",
  "schema_ipc_base64": "...", "partition_columns": ["Date"],
  "date_col": "Date", "date_partition": "day",
  "cache_start_date": "2024-01-02", "cache_end_date": "2024-01-03"
}
```

```json
{
  "format_version": "1.0", "kind": "non-dated",
  "name": "calendar", "suffix": "1H4DW02",
  "schema_ipc_base64": "...", "partition_columns": [],
  "cache_start_date": null, "cache_end_date": null
}
```

For example, a bucketed dated manifest adds the following fields and
replaces the example's `partition_columns` list.

```json
{
  "instrument_column": "Ticker",
  "num_instrument_buckets": 256,
  "partition_columns": ["__instrument_bucket__", "Date"]
}
```

### Metadata visibility

**Anyone authorized to read a dataset can read all its snapshot metadata.**
Sync copies the same manifest bytes, provenance and referenced artifacts
to every destination. This includes captured update configuration, notes,
annotations, schema metadata and source references. Skipping standalone
`yaml/` or `code/` directories during sync leaves the snapshot unchanged.

Keep credentials in local credential providers. Never embed tokens,
passwords or signed URLs in a cache. Before publishing, review the exact
output, including initialization arguments, local paths, provenance, YAML
and code. Readers can inspect source code or a versioned link. Reading or
pulling a snapshot never runs that code.

Extend `ionbus-cache sync --dry-run` to show the selected snapshots, metadata,
provenance and files that would be published or deleted. Flag likely local
paths, including source and destination cache locations and subset specs.
Use the same selection and exclusion options as a real sync. The preview
must not write files, run hooks or import source code.

### JSON extensions

The footer and JSON sidecars use standard JSON syntax. The following
rules preserve types in free-form fields without changing the Parquet
columns or Arrow schema.
Ordinary strings, booleans, finite numbers, nulls, lists and maps with
ordinary string keys use their usual JSON representation.

For example, the [annotation test](tests/test_yaml_config.py) uses integer
bit positions. Plain JSON object keys would silently change `1` to `"1"`.
Use a list of key/value pairs only where the ordinary object loses information
or a user key could be mistaken for a type tag.

```json
{
  "vendor": "example",
  "flags": {"$map": [[1, "active"], [2, "stale"], ["1", "string key"]]},
  "as_of": {"$date": "2024-01-02"},
  "collected_at": {"$datetime": "2024-01-03T09:30:00+00:00"},
  "literal": {"$map": [["$date", "a label"]]}
}
```

Schema 1.0 uses three tags.

- Use `$map` for a map with any integer key or any string key beginning
  with `$`. Encode every entry as a pair, preserving integer and string keys
  recursively. Only strings and integers are valid keys. Reject booleans,
  nulls, dates and all other key types. Validate YAML keys before building
  a dictionary so Python cannot merge `true` and `1`. Reject duplicate
  keys, invalid pairs and unknown tags.
- Use `$date` and `$datetime` for free-form date and timestamp values. Keep
  offsets where supplied and distinguish a naive datetime from one with an
  offset. An untagged date-like string remains a string. Fields with declared
  types such as coverage dates already have a schema and need no tag.
- Store declared filesystem settings such as `lock_dir` as strings. Rebuild
  a local path only when the setting is used. Do not infer types from text.
- Reject unsupported values such as non-finite floats, decimals, bytes,
  arbitrary classes, sets and tuples before publication. Report the field
  path and type. Never fall back to pickle, silently coerce a type or
  dynamically import a class during decoding.

### Optional provenance

Keep provenance separate so ordinary reads never fetch it. The dated
[source hook](data_source.py) and [non-dated import](non_dated_dataset.py)
accept a dictionary. An empty dictionary creates no sidecar. Version 2
stores the entire dictionary in `_provenance/<ID>.json` using the same
JSON conventions. Record its relative path, format, size and checksum in
the manifest. Load the sidecar on demand with `read_provenance()`.

[Local subsetting](local_subset.py) provides a concrete example. Source
dataset IDs, filters, selected columns, checksums and timestamps can travel
with the snapshot. Review local paths and internal notes before sharing.
Large tables can live in separate Parquet artifacts referenced by relative
path, format, size and checksum. A 1.x source returning arbitrary Python
objects needs an explicit conversion to supported values or artifacts.
The converter must identify any incompatible field and stop before publishing.

### Required pointer and recovery

Cold opens of the default snapshot, explicit update checks and refreshes
use `latest` on every backend. If
the pointer is absent, empty, malformed or names a missing manifest, report
an error. Never fall back automatically to a listing. An explicit snapshot
ID opens its manifest directly without consulting `latest`.

- `ignore_latest=True` requests a read-only scan of `_meta_data/` for the
  greatest eligible ID, bypassing the cached default. Accept only exact
  `<ID>.parquet` filenames for that dataset. Exclude staging and
  trimmed files. Validate the selected manifest. Leave the ordinary
  registry entry and the pointer untouched.
- `ionbus-cache repair CACHE DATASET --rebuild-latest` uses the same scan for
  local datasets. Add `--non-dated` for a non-dated dataset. Verify the
  newest manifest and all referenced files before atomically replacing a
  missing, corrupt or stale pointer. Leave healthy pointers unchanged.
  `--dry-run` performs verification without writing.
- Scans require listing permission. If listing is unavailable, use a known
  ID or repair the pointer at the publisher. On S3 a 403 can mean denial or
  a missing object without list access. Report the ambiguity and do not scan.

### When should a write change `latest`?

**After every successful publication, `latest` equals the greatest eligible
snapshot timestamp ID.** Reading this file saves a scan. A scan and a pointer
read must agree. Keep unpublished versions outside discovery paths.

| Operation | Pointer behavior |
| --- | --- |
| First publish, routine update, restatement, backfill, trim or NPD import | Write the new greatest ID. |
| Sync | Use the greatest eligible ID at the destination. Never skip a changed pointer based on byte length. |
| Copy an older snapshot or restore identical files | Leave the pointer alone if the greatest ID is unchanged. |
| Roll back published data | Publish the old contents under a new, greater ID. |
| Undo a trim | Restore retained files and publish a new, greater ID referencing the restored contents. |
| Rename or sync with a YAML name mapping | Keep the ID, pointer and snapshot files unchanged. Republish the listing if advertised. |

A trim removes older partitions from the current dataset. For example,
snapshot A contains January and February. Trim publishes B with February
only. Undo publishes C with both months again, so a cache at B sees C on
its next sync. Use a command in place of the 1.x script that deletes B.
Verify the required files still exist before publishing. If the dataset
has advanced since B, require an explicit restore plan to avoid discarding
later updates. Leave existing snapshots intact until normal cleanup.

Use one publication path for trim, undo and rollback. Verify the inventory
to be published. If the source snapshot has provenance, copy its payload
to `_provenance/<new-ID>.json` and regenerate the reference. Record the
operation, the source snapshot ID and the prior current ID in lineage.
Keep the original snapshot and its provenance unchanged.

### Publication and reads

1. Stage outside discovery paths. Ensure every referenced data file exists
   at the destination, including files reused from older IDs. Parallelize
   within this step. Finish all referenced sidecars before the manifest. A failed
   copy must prevent publication.
2. Publish the complete Parquet manifest at its final path. Its appearance
   makes the ID discoverable by scans. Use an atomic local rename or a
   completed object upload. Never identify data dependencies by suffix.
3. Replace `latest` last. A crash between steps 2 and 3 can leave a stale
   pointer. On recovery the writer compares against discovery and repairs
   it. Readers without listing access rely on the publisher for repair.
4. Preserve the [existing refresh behavior](parquet_dataset_base.py).
   `is_update_available()` reports whether the published ID is newer
   without switching snapshots. `refresh()` switches to a different ID
   and invalidates cached reads only when the ID changes.

### Retention and deletion

Use one shared function for cleanup, trim and sync with `--delete` to
compute the files in use. Validate every retained manifest and collect
its path, all referenced data files, provenance and artifacts, plus
`latest`. Include files protected by the reader grace period. Stop before
deletion if any manifest needed for the decision is missing or unreadable.
Never infer that a file is unused from the ID in its filename.

Apply the cache's retention policy and measure the reader grace period
from replacement time. Only remove files outside the protected set and
inside the requested scope. Preserve unrelated datasets, configuration,
code and operator files. Show the proposed deletions in a dry run.

## HTTP(S) first, S3 next

Share the reader logic across local files, GCS, HTTP(S) and S3. The common
operations are reading a small object, checking its version and opening a
random-access file. Directory listing is optional. Keep credentials in the
client's configuration and out of catalog exports.

For efficient remote Parquet reads, verify [HTTP byte ranges](https://developer.mozilla.org/en-US/docs/Web/HTTP/Guides/Range_requests)
work through the actual hosting service. Test for a 206 response and correct
bytes. Decide whether to allow whole-file downloads when ranges are ignored.
Prefer HTTPS. Plain HTTP requires a trusted network or separate integrity checks.

### HTTP caching and refresh

Keep the selected snapshot pinned across reads. Repeated `read_data()`
calls and `get_latest_snapshot()` on a loaded dataset never request
`latest`. Fetch data as needed from the selected snapshot. Do not poll
or switch snapshots on a timer.

Serve `latest` and `catalog.duckdb` with `Cache-Control: no-cache` so a
cache revalidates before reuse. Fetch the small `latest` file when
resolving the default snapshot or explicitly checking for updates.
Searching a downloaded catalog stays local. On an explicit catalog
refresh, use `If-None-Match` when an ETag is available. A `304 Not Modified`
keeps the current copy. Immutable manifests and data files can use long
cache lifetimes within the site's access policy.

### Listing access and sync options

Simple transfers take source and destination on the command line. Use
a reusable YAML file for dataset selection and renaming.

```yaml
source_cache: /data/market
dest_cache: /local/combined
datasets:
  Daily_prices:
    dest_name: US_daily_prices
  Daily_volume:
    dest_name: US_daily_volume
include_yaml: true
include_code: true
```

Resolve relative roots against the YAML file's directory. An omitted
`dest_name` keeps the source name. Validate all names, reject duplicate
destinations and overlapping roots, and resolve all selected snapshots
before changing the destination. A missing or malformed source pointer
stops a default pull. An explicit history request can select a known ID.
A dry run reports the proposed changes and conflicts without writing.

**Recommend listing access where practical. It is optional for readers.**
Test sites with directory indexes disabled and S3 identities without list
permission. Current and known-ID reads and pulls must work with object
reads alone. Use the site catalog to enumerate advertised datasets.
Never assume that a denied listing means an empty cache.

In 2.0, discovering all retained snapshot IDs requires listing access to
the dataset's `_meta_data/` directory. If listing is unavailable, report
that a full-history pull cannot be completed. Users can still read or pull
the latest snapshot or any known retained ID.

### Sync conflicts and verification

Preflight the entire selection before writing. Report conflicts together.
Apply the same rules to push and pull. Keep the following options independent.

- `--verify` rechecks the selected files on both sides. By default trust
  immutable data and provenance with matching relative paths and sizes.
  Always compare manifests for a selected ID present on both sides, even
  when their sizes match.
  Check new copies against their expected size and checksum.
- `--force` explicitly chooses the source when a conflict can be resolved
  safely. It cannot bypass validation, overwrite a retained immutable
  snapshot or invalidate a file needed by another snapshot. Stop if safe
  resolution requires a new snapshot or a separate destination.
- `--delete` authorizes only the planned removals within the selected
  scope, subject to the shared retention check. Neither force nor deletion
  implies the other. Accept both only as explicit command-line options.
  Local sync requires `--all-snapshots` and `--grace-seconds` with
  `--delete`. Retire only destination IDs absent from the source and
  older than its newest ID. Protect incoming references during preflight
  and complete every publication before deleting anything. A pointer
  advance restarts reader grace. Retry deferred removals on a later sync.

| Situation | Default action |
| --- | --- |
| Missing destination file | Copy and verify it. |
| Existing data or provenance differs in size, or verification finds a mismatch | Stop. |
| Same snapshot ID with different manifest bytes | Stop. Preserve both histories. |
| Normal sync to a destination with a newer snapshot | Stop. Never roll back `latest` silently. |
| Explicit historical snapshot | Copy missing files and keep the greatest eligible ID selected. |
| Existing code or YAML differs | Stop. Review before replacing it with `--force`. |

A forced sync to a newer destination may add older history but cannot
move the pointer backward. To make older contents current, publish a new
snapshot through the rollback operation.

Include `yaml/` and `code/` by default when present. These directories
are cache-wide even when selecting a single dataset. Compare their contents
because names and sizes cannot establish equality for mutable files.
Support `--no-yaml` and `--no-code` on push and pull. Excluded directories
stay untouched even with `--delete`. These options do not rewrite metadata.
If a remote site cannot enumerate these optional directories, report that
limitation and continue the data transfer. Direct reads never require them.

### Remote downloads in 2.0

**Add remote pulls after the local prerelease.** Use the same site
authentication, dataset identity and manifest reader as
direct reads. Support local storage, GCS, HTTP(S) and S3 sources. Direct
HTTP(S) access and pulls require no web server write API.

1. Validate an existing destination before any writes. Resolve the dataset
   from its alias and catalog entry or a
   supplied cache root, kind and name. For an entire site cache, enumerate
   its listed datasets from the catalog. Report when no inventory exists.
2. Pin the requested ID or resolve `latest` once per dataset. Fetch the
   complete manifest. Skip upstream manifests outside the selection, even
   when the destination points to an older ID. Hosted pulls therefore omit
   the local sync warning about superseded corrections.
   A current or explicit snapshot pull needs no directory
   listing. For a full-history pull, list the retained manifests.
3. Stage all referenced data files, provenance and artifacts locally.
   Include reused files regardless of filename suffix. Verify size and
   checksum for newly copied files before publication. Trust existing
   immutable files with matching dataset-relative paths and sizes, even
   when the incoming manifest is new. Compare shared manifests and apply
   the same conflict and verification rules as local sync.
4. Publish the unchanged manifest and switch `latest` last. Keep the greatest
   eligible destination ID even when pulling older history. A failed pull
   leaves the previous default readable. A retry may finish a missing or
   stale destination pointer after validating the incoming snapshot and
   checking for conflicts. A downloaded cache supports offline reads.

## Optional dependencies

Keep the base pip and conda requirements unchanged. DuckDB and PyArrow
are already required in [pyproject.toml](pyproject.toml). Follow the lazy
import pattern in [gcs_utils.py](gcs_utils.py) for all remote backends.

| Backend | Proposed installation and loading |
| --- | --- |
| Local files and offline catalog search | Base installation only. |
| GCS | Use PyArrow’s native `GcsFileSystem` for reads, catalog refresh and pulls. Keep `gcsfs` optional for legacy tooling. |
| HTTP and HTTPS | Declare `fsspec` and `aiohttp` explicitly in the combined extra so both package managers see them. |
| S3 | Use the existing PyArrow installation when it exposes `S3FileSystem`. No required `boto3` or `s3fs`. If [S3 support was disabled at build time](https://arrow.apache.org/docs/developers/python/building.html), explain how to select an S3-enabled build on first use. |

### Proposed PyPI and Conda installs

| Scope | PyPI (pip) | Conda (conda-forge and ionbus channels) |
| --- | --- | --- |
| Base | `pip install ionbus-parquet-cache` | `conda install ionbus-parquet-cache` |
| All supported transports | `pip install 'ionbus-parquet-cache[all]'` | `conda install ionbus-parquet-cache-all` |

Offer exactly two install choices. Define only `all` in
`[project.optional-dependencies]` with `fsspec`, `aiohttp` and `gcsfs`.
Base users can install the individual libraries listed above directly.
Include those instructions in the package documentation and import errors.
Use one PyPI wheel. For Conda, add an IonBus Build output to the same
`pyproject.toml` that extends the base package and selects the combined extra.

```toml
[[tool.ionbus-build.conda.outputs]]
name = "ionbus-parquet-cache-all"
extras = ["all"]
```

[The GCS client](https://github.com/fsspec/gcsfs/blob/main/pyproject.toml)
already depends on the HTTP libraries. Most additional dependencies beyond
HTTP support come from Google authentication and storage. Check the generated
Conda recipe and test both base and full installs in clean environments.
Verify native S3 and GCS availability in both distributions and check which GCS client
versions resolve on Python 3.9 and 3.10 before promising full support there.

Registering a site or searching a downloaded catalog must work without
loading the clients for the URLs it contains. For example, a user can
search a local catalog of HTTPS caches without installing the HTTP libraries.
Only fetching a remote resource requires its transport. If a client is
missing, report the specific install command at that point.

Test the base install with optional clients absent, then test each transport
independently. Check that a missing backend cannot prevent local reads or
use of another configured backend.

## Authentication

**Configure authentication once per site.** All caches at that site inherit
the same local authentication settings, including caches discovered on a
later catalog refresh. The first version needs no per-cache overrides.

For example, a user configures one HTTPS session for `site_a` at
`https://data.example.org/`. The catalog, market data cache and reference
cache under that root all use the session. Adding a research cache under
the same root requires no new login or configuration.

Delegate login, credential discovery, signing and renewal to standard clients
or the caller's existing identity provider. The federation has no accounts
or token store. Each endpoint enforces its own access rules. Finding a
dataset in a catalog does not grant permission to read it.

| Endpoint | Proposed default | Private access |
| --- | --- | --- |
| HTTP | Anonymous reads only | Use HTTPS for credentials. |
| HTTPS | Anonymous reads | Supply a locally configured HTTP client for that origin. |
| S3 | PyArrow's AWS credential discovery | Use the configured AWS identity or supply a configured filesystem. Opt into anonymous access for public buckets. |

### Local configuration

Associate the settings with the user's local site registration. The catalog
uses the site's authentication by default and may also be public. For a site
spanning HTTPS and S3, configure the HTTPS client and AWS identity once at
the site level. Each transport uses its own authentication mechanism.

Bind credentials locally to approved endpoints and cache roots. A catalog
cannot select an AWS role, request a token or override a trusted endpoint.
Do not forward credentials across origins on redirects. Keep tokens, keys,
cookies and signed URLs out of catalogs, manifests, logs and persisted aliases.

### Client choices

- For S3, use [PyArrow S3FileSystem](https://arrow.apache.org/docs/python/generated/pyarrow.fs.S3FileSystem.html)
  for metadata and Parquet reads. Let the AWS SDK handle request signing
  and discover credentials from the environment, shared AWS files or an
  instance role. Verify any required SSO profile with the deployed SDK
  before promising support. Allow a caller-supplied filesystem for other setups.
- For HTTPS, use [fsspec HTTPFileSystem](https://filesystem-spec.readthedocs.io/en/latest/_modules/fsspec/implementations/http.html)
  with an [aiohttp session](https://docs.aiohttp.org/en/stable/client_advanced.html)
  and [PyArrow's filesystem adapter](https://arrow.apache.org/docs/python/filesystems.html).
  A caller can supply a session factory for Basic authentication, bearer
  tokens or an existing token refresh mechanism. Keep TLS verification on.
  No interactive login or OAuth flow is built into the cache library.

Use the same endpoint-specific client for all requests to that endpoint,
including metadata checks, manifests and Parquet byte ranges. Surface access
denials without falling back to a directory scan or another cache.

Verify that two caches and a newly discovered third cache under an approved
site root use the same settings. Verify anonymous reads, denied access and a
successful authenticated range read. Test a
public catalog pointing to a private cache. Check that redirects and catalog
entries pointing elsewhere cannot receive the original endpoint's credentials.

## Implementation plan

Prioritize 2.0.0.0 through RC1, RC2 and production. The 1.x data-loss
fixes shipped in 1.8.2.0. Keep legacy and v2 roots separate. Update the
guard on the development branch alongside the new filename format.

### RC1 — Local caches and new formats (`2.0.0.0rc1`)

1. **Freeze the formats.** Switch to ID-only manifest and provenance
   filenames. Remove ownership records, takeover, relocation and the
   source checksum ledger from the development implementation. Update
   reference files for dated, bucketed and non-dated datasets, JSON
   extensions, provenance and the DuckDB site catalog.
   Test the minimum and current DuckDB versions.
2. **Build the local core.** Implement manifests, `latest`, recovery and
   repair through a storage interface with a filesystem implementation.
   Interrupt publication at each step. Verify that ordinary reads require
   no listing. Reject remote URLs clearly in this build.
3. **Convert trusted caches.** Test current and full-history conversions
   on local copies. Compare rows, schemas, IDs, partitions and lineage.
   Update a converted daily dataset twice and check for duplicates.
4. **Update local tools.** Cover local sync and preview, cleanup, trim and
   undo, rename, imports and subsets. Implement YAML sync mappings,
   conflict preflight and the shared retention and republication helpers.
   Route YAML updates and subsets through the v2 dataset class and publisher.
   Exercise shared files, filtered cleanup and `--delete`. Publish and
   read a local catalog.
   Confirm that only the converter loads pickles.

Publish RC1 for testing with copies of real local caches. Verify
offline operation without cloud packages, migration instructions and
rollback to untouched 1.x roots. Keep these formats unchanged when adding
remote clients.

### RC2 — Remote storage and federation (`2.0.0.0rc2`)

5. **Implement remote backends.** Rebuild GCS support on the same storage
   interface, including sync and pointer replacement. Use fixtures and
   simulated failures while live GCS access is unavailable. Track live GCS
   verification separately. Exercise HTTP(S) and S3 reads and pulls early
   against ionbus.info and an S3-compatible test bucket. Test authentication,
   denied listing, interrupted transfers, checksums and offline reopening.
6. **Connect sites.** Import remote catalogs into local DuckDB, resolve
   aliases and test offline search, direct reads and pulls. Check empty
   caches, new optional tables, interrupted refresh, alias conflicts and
   concurrent notebook access. Unqualified misses must avoid imported sites.

### Production (`2.0.0.0`)

7. **Verify and release 2.0.** Test base and complete PyPI and Conda installs
   in clean environments. Publish the backend test matrix, identifying any
   unverified live services. Include migration, pinning and rollback guidance.

### After 2.0 — 1.8.3.0 compatibility patch

Backport the updated layout guard to 1.x. Recognize both name-prefixed
and ID-only v2 manifests without `latest`. Test both dataset kinds and
verify that legacy cleanup stops before generating deletion scripts.

## Acceptance tests

Repeat a YAML sync with renamed datasets. Verify that local lookup uses
the new name, historical manifests retain their creation names and a
local update publishes under the new name. Move the source and change
only the YAML path. Check that sync never executes downloaded code.

Verify a same-size manifest conflict, a newer destination and a differing
YAML file each stop the whole sync before writes. Test historical pulls
and the independent effects of `--force`, `--verify` and `--delete`.
Protect files shared by retained snapshots even under force. Corrupt a
manifest and confirm cleanup and deletion stop. Trim and undo a snapshot
with provenance and verify both lineage and sidecar references.

Check missing and corrupt pointers on every backend. An ordinary open
fails. A recovery scan works only with listing access and leaves the
next ordinary open unchanged. Verify an explicit ID works without a
pointer. Test an S3 403 without list access.

Round-trip a snapshot with captured configuration and nested provenance.
Compare manifest and provenance bytes before and after sync, including
with both source directories skipped. Verify that `1` and `"1"` remain
distinct map keys and that invalid YAML keys fail before publication.
Test first writes in an empty root and one containing only `yaml/` and
`code/`. Verify that encountering 1.x metadata prompts conversion without
loading a pickle. With listing disabled, verify a cold open fetches only
`latest` and the selected manifest before reading data.

Check an unqualified lookup across two caches. A missing dataset permits
fallback. A broken dataset or denied access must stop the search. Test
1.x non-dated files and directories without sidecars on reads and imports.
Compare pandas date behavior before and after day and month conversion,
including a later update from a timestamp source and unrelated date fields.
Preview a subset and check that local paths are flagged. Confirm `--delete`
preserves destination-owned source files.

### Hosted test environments

Use a small synthetic cache on ionbus.info for HTTPS tests. **Try Cloudflare
R2 Standard first for hosted S3-compatible testing.** Its [monthly free
allowance](https://developers.cloudflare.com/r2/pricing/) should cover a small
test cache. Use a private bucket with bucket-scoped read credentials.

Keep the S3 endpoint in local configuration so the same tests can run against
another provider if it offers better compatibility, lower costs or simpler
setup. Verify AWS credentials and region handling separately on Amazon S3.

### Read and publication tests

Serve a dated and a non-dated dataset over HTTP with directory indexes disabled.
Compare cold opens, repeated reads and explicit refreshes with 1, 1,000 and
100,000 historical snapshots while holding the current file set fixed. Count
requests and bytes, and measure elapsed time. Repeat on S3 without list access.
Check that an interrupted publish leaves the previous version readable and
that a stale catalog can still open a newly published snapshot at a known path.

Publish a new snapshot behind an HTTP cache. Verify that repeated reads
make no pointer requests, `is_update_available()` sees the change without
switching snapshots and `refresh()` switches once. A second refresh should
return `False`. Verify that a catalog search makes no network requests and
that an unchanged catalog can refresh without downloading the file again.

Publish a routine update, a late delivery and a backfill. Verify that neither
catalog file is rewritten and that the backfill can change the current suffix
without advancing the last covered date.

Restate an old date in the current dataset and verify the new default retains
all later dates.

## Future work

### Snapshot history without directory listings

Defer `history.json` until after 2.0. The initial release neither writes
nor reads this file. A future publisher could place it beside each
dataset's `latest` to support full-history pulls on sites without listing
access. For example, `Daily_prices/history.json` could contain
`["1H4DW00", "1H4DW01"]`, listing retained snapshot IDs oldest first.

The publisher would refresh the index whenever snapshots are added or
removed, including cleanup that leaves `latest` unchanged. Keep ordinary
reads and pulls independent of the index.

### Discovering YAML and code without listing

Consider a cache-level inventory of relative YAML and code paths for
hosts without directory listing. Update it only when these files change.

### Historical corrections

Correcting an individual historical snapshot is outside the current scope.
If the need arises, preserve the original B and insert B′ between B and C
without touching `latest`. With daily snapshots, a timestamp one second
after B would normally fit.
