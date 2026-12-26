# Federated Parquet caches

Working proposal for discussion. File names, schemas, and refresh policies are provisional.

**A site advertises what it hosts. Each cache independently decides what is current.**
A user can search across downloaded catalogs while offline. Once the user selects
a dataset, the reader can go directly to its cache, even if the site's catalog
publisher is offline. A cache can still operate without joining a federation.

## Three independent update schedules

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

**Publishing a snapshot never triggers a DuckDB catalog update.** This holds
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
data update out of both DuckDB catalogs. Catalog sync times describe only
when the user retrieved the listings. If a publisher changes the expected
schedule, include that change in the next catalog publication.

## Searching across sites

### One published file per site, one combined file per user

For the first version, each trusted site publishes a self-contained
`catalog.duckdb` describing its own caches and datasets. The user configures
the site URLs. A local sync imports each catalog into one `federation.duckdb`.
No site needs to know which other sites the user follows.

```text
site_a/catalog.duckdb  (3 caches) ──┐
                                   ├── local federation.duckdb
site_b/catalog.duckdb  (2 caches) ──┘   (2 sites, 5 caches, all dataset listings)
```

The directory and cache catalogs are logical tables in the same file.
Each site export contains one site row, one row per cache, and one row
per dataset in each cache. The local file combines those same tables.

- `sites(site_id, name, catalog_uri)`
- `caches(site_id, cache_id, name, root_uri)`
- `datasets(site_id, cache_id, kind, name, relative_path, description, expected_frequency, expected_coverage)`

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
Matching names alone do not establish that the datasets are replicas.
Preserve existing cache priority rules for ordinary local lookups.

Publish completed, versioned exports. Validate the format version and replace
only the corresponding source's rows in a local transaction. Record the last
successful sync and any error. If a site is unreachable, keep its previous
results and show their age. A successful complete refresh can remove old entries.
An unchanged site file says nothing about the freshness of individual snapshots.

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
alias. A catalog refresh can update the root URI for the same pair.

- `Daily_prices` follows the existing cache search order.
- `market:Daily_prices` searches only the cache registered as `market`. An unknown
  alias or missing dataset must not fall back to another cache.
- Both forms keep the registry's dated-first default and explicit type filter.

For shared configurations, store the site ID, cache ID, kind and dataset name
so the reference works even when users choose different local aliases.

## What does finding the latest snapshot cost?

Today, [CacheRegistry._get_dpd](cache_registry.py) discovers datasets on a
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
| Proposed pointer | One small GET for a known dataset, independent of snapshot count. |

These are request counts, not latency measurements. Fetching the selected
snapshot manifest and reading Parquet data are separate costs. A manifest
can be large if the **current snapshot** references many files.

## Opening a dataset directly

A catalog result supplies the cache root and the dataset's relative path.
Read a plain text file named `latest` directly under that dataset root.
For example, `site_a_market_data_cache:Daily_prices` resolves to a cache
and dataset. Read `Daily_prices/latest` relative to that cache. For a
non-dated dataset the path would be `non-dated/calendar/latest`.

The entire file contains the current **snapshot ID** (the existing suffix).

```text
1H4DW01
```

Allow a trailing newline and validate the ID against the seven-character
base-36 format in [snapshot.py](snapshot.py). No directory listing or
DuckDB refresh is needed. If the ID matches the reader's loaded snapshot,
the freshness check ends here.

For a dated dataset the existing metadata path follows directly from the ID,
for example `Daily_prices/_meta_data/Daily_prices_1H4DW01.pkl.gz`.
For HTTP federation, use a predictable data-only manifest path for both
dataset kinds, such as `_meta_data/Daily_prices_1H4DW01.json` relative to
the dataset root. The manifest lists the files, schema and partition values.
This matters for non-dated snapshots, which can be a single file or a
directory containing many files. The ID alone cannot enumerate that directory.

### Backward compatibility

**If `latest` is absent, use the existing snapshot discovery logic.** Existing
local and GCS caches remain readable without migration, configuration changes
or write access. Apply this rule per dataset on initial discovery and refresh.
A single cache can contain datasets with and without `latest`.

- For dated datasets, scan `_meta_data/` and select the greatest eligible
  suffix, skipping trimmed snapshots as today.
- For non-dated datasets, scan the dataset directory for snapshot files and
  directories using the existing selection rules.

Reading an older cache never creates `latest`. Writers can introduce it on
a subsequent publication once all writers for that dataset maintain it.
Keep staged files outside the paths matched by legacy discovery so a scan
cannot select an unpublished snapshot.

### Recovering from a corrupt `latest`

By default, only a missing `latest` triggers automatic fallback. Report an
empty or malformed pointer, or a pointer to a missing snapshot, with a hint
to retry using the proposed `ignore_latest=True` option.

For that open or refresh, bypass both `latest` and any previously cached
default selection. Run the same discovery scan used for older caches and
read the greatest eligible suffix. This also works when the file contains
a valid but incorrect ID. Leave `latest` untouched. Subsequent ordinary
opens follow the default policy. An explicitly requested snapshot ID always
bypasses both discovery methods.

Scanning requires directory listing access. If unavailable, as on a static
HTTP server without an index, report that limitation and allow the caller
to supply a known snapshot ID. Surface permission and transport errors
instead of treating them as missing files.

### When should a write change `latest`?

Proposed rule: `latest` identifies the snapshot a reader gets by default.
Writing snapshot files and changing that default are separate decisions.

| Operation | Change `latest`? |
| --- | --- |
| Publish the first snapshot or a routine update | Yes, after the snapshot is complete. |
| Restate old prices or backfill missing dates in the current dataset | Yes, publish a new snapshot that includes the correction and retains subsequent data. |
| Restore missing files for an older snapshot from an identical backup | No. |
| Import or sync a historical snapshot for explicit reads | No, even if it has a higher ID. |
| Stage a snapshot for review or abandon a failed write | No. |

### Publication and reads

1. Finish writing the data files and immutable manifest at the destination.
2. Only for publication, verify under writer coordination that the current
   ID still matches the expected starting ID, then atomically replace `latest`
   as the final step. If another update won, stop and reconcile the changes.
   Apply this rule independently at each sync destination.
3. A reader resolves the pointer once and pins the suffix for the read.
   A caller specifying a suffix can fetch that manifest directly.
4. Revalidate the pointer on an explicit freshness check. With an ETag,
   [If-None-Match](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/If-None-Match)
   allows an unchanged pointer to return 304. This still takes a round trip.
   Configure intermediaries to revalidate the pointer. Cache immutable files by version.
5. Cleanup must preserve the current version and allow time for in-flight
   reads of older versions. Publish a separate history index if users need
   to browse old snapshots over HTTP.

## HTTP(S) first, S3 next

Share the reader logic across local files, GCS, HTTP(S) and S3. The common
operations are reading a small object, checking its version and opening a
random-access file. Directory listing is optional. Keep credentials in the
client's configuration and out of catalog exports.

For efficient remote Parquet reads, verify [HTTP byte ranges](https://developer.mozilla.org/en-US/docs/Web/HTTP/Guides/Range_requests)
work through the actual hosting service. Test for a 206 response and correct
bytes. Decide whether to allow whole-file downloads when ranges are ignored.
Prefer HTTPS. Plain HTTP requires a trusted network or separate integrity checks.

Existing snapshot metadata uses Python pickle. [Unpickling untrusted data can
execute code](https://docs.python.org/3/library/pickle.html). Publish validated,
data-only manifests for federation. Restrict file references to the configured
cache root. For independent publishers, consider Parquet catalog tables imported
into a locally created DuckDB database. Keep downloaded native databases limited
to trusted sources.

## Questions to settle

1. How large and how frequently updated would a site catalog need to be
   before separate per-cache downloads would save meaningful bandwidth?
2. Should a new open always revalidate, or should existing registry objects
   stay pinned until explicitly refreshed?
3. How long should old snapshots remain readable after publication?

## First verification

Open and refresh existing dated and non-dated datasets without `latest` on
local storage and GCS. Verify the selected IDs match the old reader, including
when the newest dated snapshot is trimmed. Confirm no files are written.
Add `latest` to just one dataset and verify that only the other still scans.

Corrupt `latest` and confirm that normal discovery reports the error. Retry
with `ignore_latest=True` and verify the newest eligible snapshot is read
even when an older selection was cached. Confirm the corrupt file is unchanged
and a subsequent ordinary open still reports the error.

Serve a dated and a non-dated dataset over HTTP with directory indexes disabled.
Compare cold opens, repeated reads and explicit refreshes with 1, 1,000 and
100,000 historical snapshots while holding the current file set fixed. Count
requests and bytes, and measure elapsed time. Repeat on S3 without list access.
Check that an interrupted publish leaves the previous version readable and
that a stale catalog can still open a newly published snapshot at a known path.

Publish a routine update, a late delivery and a backfill. Verify that neither
DuckDB file is rewritten and that the backfill can change the current suffix
without advancing the last covered date.

Restate an old date in the current dataset and verify the new default retains
all later dates.

## Future consideration only

Correcting an individual historical snapshot is outside the current scope.
If the need arises, preserve the original B and insert B′ between B and C
without touching `latest`. With daily snapshots, a timestamp one second
after B would normally fit.
