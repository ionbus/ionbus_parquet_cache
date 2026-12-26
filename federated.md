# Federated Parquet caches

**IonBus Parquet Cache 2.0 will introduce federation and switch new
snapshot metadata to Parquet.** This is the release plan. The site catalog
format remains a separate decision.

| Release | Snapshot metadata | Compatibility |
| --- | --- | --- |
| 1.x | Continue writing gzip pickle. Ship sync and discovery fixes independently. | Existing cache layout and clients continue to work. |
| 2.0 | Write one Parquet manifest per new snapshot, with no companion pickle. | Read trusted historical 1.x snapshots. Federated reads use only portable data. |

Upgrade readers, sync and cleanup tools before the first 2.0 write to a
shared cache. A 1.x reader can silently select an older pickle after that
point. Existing read-only 1.x caches need no conversion for trusted local
use. Export legacy snapshots to the portable format before serving them
through federation. The package release number and the manifest schema
version are independent. The first manifest schema is version 1.0.

The [metadata benchmark](docs/design/snapshot_benchmark.md) motivated this
change after the second review of commit `becf543`. The review
assumed a separate JSON manifest alongside a pickle. Here, “manifest” means
the Parquet metadata file itself.

**A site advertises what it hosts. Each cache independently decides what is current.**
A user can search across downloaded catalogs while offline. Once the user selects
a dataset, the reader can go directly to its cache, even if the site's catalog
publisher is offline. A cache can still operate without joining a federation.

## One responsible writer per dataset

**Each dataset has exactly one responsible writer.** Writers may update
different datasets in the same cache at the same time. The owner serializes
all changes to its dataset, including updates, imports, incoming syncs,
cleanup, rename, trim, undo and pointer repair. Schedule these operations
so they never overlap. The optional local update lock does not coordinate
all these operations or protect remote destinations.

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
URLs and combines the listings into one local database for offline search.
No site needs to know which other sites the user follows.

### Site catalog decision for review

**Choose between DuckDB and Parquet for the one file each site publishes.**
Both are already dependencies. Either can feed a local DuckDB search
database. This decision is independent of the Parquet snapshot manifest.

| Candidate | Fit for this catalog | Tradeoff |
| --- | --- | --- |
| DuckDB | Separate tables for sites, caches, datasets and columns. Empty caches have their own rows. | Choose a storage version supported by the oldest reader. Attach or import each site's tables. |
| Parquet | One row per listed dataset, nested columns and tags, export details in the footer. Query multiple files together. | Empty caches and independent cache attributes need an explicit representation, for example a cache directory in the footer. |

The key review question is whether the catalog must describe a site even
when some caches have no listed datasets. Compare both layouts with the
same sample site, including an empty cache, a wide dataset, and two sites
using different catalog schema versions. The snapshot benchmark measures
file inventories and cannot decide this question.

The logical tables below describe the information to preserve regardless
of how it travels.

- `export_info(format_version, export_id, published_at)`
- `sites(site_id, name, catalog_uri)`
- `caches(site_id, cache_id, name, root_uri)`
- `datasets(site_id, cache_id, kind, name, relative_path, description, tags, schema_summary, expected_frequency, expected_coverage)`

The proposed `publish-catalog` command runs under the site operator's control.
It combines the site definition with each cache's listing YAML. Key listings
by dataset kind and name. The YAML selects visible datasets and stores optional
description overrides, tags and expected delivery details. A dated dataset can
supply its existing description. For non-dated datasets allow a description
in YAML and leave it blank when absent. Publish only explicitly listed entries.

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
catalog refresh is needed. If the ID matches the reader's loaded snapshot,
the freshness check ends here.

For either dataset kind, resolve the ID to
`_meta_data/<name>_<ID>.parquet` under the dataset root. Read only the
manifest for that ID, then open the selected data files. A non-dated
directory snapshot lists each file so even a static server can serve it.

## Snapshot metadata format

### One manifest per snapshot

Write a Zstd-compressed Parquet manifest on **every** new dated or non-dated
publication, including local updates, imports, subsets and trims. This
manifest replaces the snapshot pickle and standalone JSON proposal.
Separate provenance sidecars have their own migration decision. The snapshot ID remains the
same seven-character timestamp format. An upgraded cache can look like this.

```text
Daily_prices/
    latest                                      # 1H4DW01
    _meta_data/
        Daily_prices_1H4DW00.pkl.gz             # trusted legacy history
        Daily_prices_1H4DW01.parquet            # new manifest
    Date=2024-01-02/prices_1H4DW00.parquet      # reused data
    Date=2024-01-03/prices_1H4DW01.parquet
non-dated/calendar/
    latest                                      # 1H4DW02
    _meta_data/calendar_1H4DW02.parquet
    _data/1H4DW02/calendar.parquet
```

Treat `_meta_data/` as a reserved directory. A manifest must never enter a
data scan, including recursive scans, subset creation and orphan detection.
For new non-dated snapshots, use a reserved data subtree outside the legacy
discovery pattern so an incomplete upload cannot look published.

The [benchmark](docs/design/snapshot_benchmark.md) measured 10,000 file
references at 824,208 bytes, 5.6 ms to write and 7.9 ms to read with Parquet.
The current pickle measured 940,349 bytes, 40.8 ms and 9.9 ms. Tiny snapshots
favored gzip. These are local synthetic measurements. The prototype also
reconstructed equal Arrow tables after two real incremental updates.

### Proposed version 1 encoding

Each row describes one data file. Preserve row order and reject duplicate
paths. Read the inventory as a single Parquet file without inferring Hive
partitions from the manifest's own location.

| Column | Type | Meaning |
| --- | --- | --- |
| `path` | UTF-8 string | Relative to the dataset root, with forward slashes. |
| `partition_values` | Nullable struct | One typed field per partition key, in dataset order. Use a null column for unpartitioned data. |
| `size_bytes` | int64 | Nonnegative length of the stored data file. |
| `checksum` | UTF-8 string | Lowercase hex BLAKE2b-512 over the entire data file, matching the existing default. |

For the dated example, the two rows have a `Date` partition of type
`date32` with values 2024-01-02 and 2024-01-03. The calendar example has
one row with null partitions and unknown date coverage. For partitioned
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
and ID before using any paths. Reject unknown major versions clearly.

Illustrative public headers for the examples above follow. The Base64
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

### Values that must survive a metadata round trip

Trusted working copies need configuration for future updates, lineage,
descriptions, notes, annotations and provenance references. Preserve
partition summaries or derive them losslessly from typed rows.

**Integer keys are a current requirement.** The [annotation test](tests/test_yaml_config.py)
expects `{1: "active", 2: "stale"}` for bitmask definitions. JSON object
keys turn both numbers into strings. That breaks integer lookup and can
break append-only annotation checks on the next update. A proposed encoding
uses typed key/value pairs for these maps. Preserve the distinction between
`1` and `"1"`. Keep ordinary string-keyed dictionaries simple and make
the encoding unambiguous for user keys that resemble type markers.

Use ISO dates in declared date fields. Preserve date versus datetime versus
plain string in free-form values where type matters. The [provenance test](tests/test_update_pipeline.py)
expects `collected_at` to round-trip as a Python datetime. Handle Arrow types
through the schema and typed partition columns independently of this policy.

The benchmark used paths, decimals and bytes as compatibility probes. It
did not establish a requirement for those types in the footer. Check actual
writer configurations before migration. Report the field path and type of
unsupported values before publishing. Never silently stringify or embed
pickles in JSON.

### Provenance is optional and separate

Today a dated [source hook](data_source.py) returns a dictionary and a
[non-dated import](non_dated_dataset.py) accepts one explicitly. An empty
dictionary writes no sidecar. Values can be anything the current pickle
protocol can serialize. The snapshot records only a relative path, size
and checksum. Normal reads never need the payload. Load it explicitly with
`read_provenance()`.

[Local subsetting](local_subset.py) already records source and destination,
snapshot IDs, coverage dates, filters, columns, instrument counts and hashes,
specification details and a timestamp. Some fields are private local paths.

**Proposed policy for review.** Keep trusted local Python sidecars available
independently of the manifest migration. Offer an optional portable export
of approved audit information, including source and snapshot IDs, batch IDs,
dates, timestamps, filters, parameters, input checksums and code revisions
or reviewed source links. Use nested lists and maps with documented scalar
types. For large tables or other artifacts, publish a separate file and
reference its path, size, format and checksum. State the sidecar format in
the reference. Omit private sidecars from public manifests. If an explicitly
requested export cannot represent a value, report it to the publisher.
Site readers never unpickle provenance or execute supplied code.

### Backward compatibility and discovery

**If `latest` is absent, scan where listing is available.** Use one resolver
for initial lookup, refresh, repair, sync and cleanup. Explicit IDs skip
discovery. Apply the rules per dataset.

- In a trusted dated cache, take the greatest ID across exact matches for
  `<name>_<ID>.pkl.gz` and `<name>_<ID>.parquet` in `_meta_data/`. A
  pickle-first scan would strand the example above at `1H4DW00`.
- In a trusted non-dated cache, combine new manifest IDs with legacy snapshot
  file and directory IDs at the dataset root. Old optional info sidecars
  alone never define a snapshot.
- In a site-registered cache, consider only Parquet manifests, for both kinds
  and every transport. Never unpickle site content. Exclude temporary,
  trimmed and staged entries everywhere, including old `.tmp.pkl.gz` files.
- For an ID with both formats, prefer the validated Parquet manifest. Only
  a confirmed absence permits legacy lookup in a trusted cache. Never hide
  corruption by switching formats. Conversion must compare the reconstructed
  snapshot with its source and stop on disagreement.

No mandatory conversion or opt-in. Reading a historical cache writes nothing.
The next publication creates `latest`. An optional maintenance command can
check or rebuild pointers without converting metadata. A separate trusted
conversion mode can export the current snapshot by default or all retained
snapshots on request, preserving IDs and data. Validate before publishing,
leave originals intact and publish only converted versions to sites.

**Upgrade readers and maintenance commands before switching writers.**
Old dated readers may silently return the last pickle in a mixed cache.
An old sync or cleanup command can also misclassify the new files. The
compatibility guarantee is that upgraded software reads historical caches.

### Recovering from a corrupt `latest`

By default, only a missing `latest` triggers automatic fallback. Report an
empty or malformed pointer, or a pointer to a missing snapshot, with a hint
to retry using the proposed `ignore_latest=True` option.

For that open or refresh, bypass both `latest` and any previously cached
default selection. Do not cache the recovery result as the normal object.
Run the same discovery scan used for older caches and read the greatest
eligible suffix. This also works when the file contains
a valid but incorrect ID. Leave `latest` untouched. Subsequent ordinary
opens follow the default policy. An explicitly requested snapshot ID always
bypasses both discovery methods.

Scanning requires directory listing access. If unavailable, as on a static
HTTP server without an index, report that limitation and allow the caller
to supply a known snapshot ID. Surface permission and transport errors
instead of treating them as missing files. On S3 without list permission,
a 403 can mean either a missing object or denied access. Report both
possibilities and do not scan on a 403.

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
| Undo a trim | The undo script restores the prior eligible set and its greatest ID. |
| Rename or sync with `--rename` | Keep the ID. Rewrite manifest names, embedded dataset names and affected paths. Republish the listing. |

### Publication and reads

1. Stage outside discovery paths. Ensure every referenced data file exists
   at the destination, including files reused from older IDs. Parallelize
   within this step. A failed copy must prevent publication.
2. Publish the complete Parquet manifest at its final path. Its appearance
   makes the ID discoverable by scans. Use an atomic local rename or a
   completed object upload. Never identify data dependencies by suffix.
3. Replace `latest` last. A crash between steps 2 and 3 can leave a stale
   pointer. On recovery the writer compares against discovery and repairs
   it. Readers without listing access rely on the publisher for repair.
4. Keep loaded registry objects pinned until explicit refresh. Compare IDs
   for inequality on update checks so undoing a trim is visible.
5. Cleanup and sync with `--delete` must protect retained manifests, referenced
   files and the pointer. Trim and undo must handle both metadata formats.
   For copies of legacy snapshots, preserve their original metadata unless
   explicitly converting them.

## HTTP(S) first, S3 next

Share the reader logic across local files, GCS, HTTP(S) and S3. The common
operations are reading a small object, checking its version and opening a
random-access file. Directory listing is optional. Keep credentials in the
client's configuration and out of catalog exports.

For efficient remote Parquet reads, verify [HTTP byte ranges](https://developer.mozilla.org/en-US/docs/Web/HTTP/Guides/Range_requests)
work through the actual hosting service. Test for a 206 response and correct
bytes. Decide whether to allow whole-file downloads when ranges are ignored.
Prefer HTTPS. Plain HTTP requires a trusted network or separate integrity checks.

### Snapshot metadata and source code

Trusted writers can retain update settings in a private working cache.
A site publisher builds a separate distribution copy using an allowlist
for public footer fields, schema metadata and provenance. Omit credentials,
private source arguments, lock paths and machine-specific locations. Never
serve the private cache directly. Do not load Python classes or execute
source described by a downloaded manifest. [Unpickling untrusted data can
execute code](https://docs.python.org/3/library/pickle.html).

Keep the transformation logic inspectable. Allow the publisher to include
a versioned source link or reviewed source text as provenance. Treat it as
documentation and never execute it on read. Select public fields explicitly
so credentials, private initialization arguments and machine-specific paths
stay out of the export.

## Optional dependencies

Keep the base pip and conda requirements unchanged. DuckDB and PyArrow
are already required in [pyproject.toml](pyproject.toml). Follow the lazy
import pattern in [gcs_utils.py](gcs_utils.py) for all remote backends.

| Backend | Proposed installation and loading |
| --- | --- |
| Local files and offline catalog search | Base installation only. |
| GCS | Keep the existing optional `gcsfs` install and import it on first use. |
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
Verify S3 availability in both distributions and check which GCS client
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

## Implementation order and remaining decisions

The 1.x fixes address the two bugs in the second review of commit
`becf543`. [GCS source selection](sync_cache.py) follows the selected
metadata's file inventory. [Dated metadata staging](dated_dataset.py)
avoids published filenames, and discovery ignores old `.tmp.pkl.gz` files.

Start 2.0 by centralizing snapshot selection and publication.
Then add mixed-format readers, conversion and validation before enabling
Parquet writes and `latest`. Exercise local and GCS workflows first. Add
a shared storage interface, direct read-only HTTPS and S3 access, then
catalog import and offline search. Reject unsupported URL schemes.

Remaining decisions include DuckDB versus Parquet for the site catalog,
the typed map encoding, the portable provenance policy and whether the first
remote release includes `sync-cache pull`. Start with one catalog per site.
Let the owner set retention. For an in-flight reader grace period, measure
from replacement time so an infrequently updated dataset stays readable.

## First verification

- Sync two real incremental updates from GCS and compare rows. Verify a
  same-length pointer update is copied and `--delete` preserves dependencies.
- Leave old and new temporary files behind. Check discovery, sync and cleanup.
- Test both dataset kinds with legacy-only, mixed and Parquet-only history.
  Include ID conflicts, conversion checks, corrupt manifests, unknown versions,
  `ignore_latest=True` and explicit IDs. Confirm manifests never become data.
- Interrupt each publication step, repair a stale pointer and compare with
  the scan. Test trim, undo, rename and sync with rename.
- Check that public exports omit private settings and no site read unpickles
  anything. Verify an unqualified miss does not contact imported sites.
- Check that S3 without list permission supports a valid pointer and reports
  the ambiguity of a 403 for a missing pointer.

Open and refresh existing dated and non-dated datasets without `latest` on
local storage and GCS. Verify the selected IDs match the old reader, including
when the newest dated snapshot is trimmed. Confirm no files are written.
Add `latest` to just one dataset and verify that only the other still scans.

Corrupt `latest` and confirm that normal discovery reports the error. Retry
with `ignore_latest=True` and verify the newest eligible snapshot is read
even when an older selection was cached. Confirm the corrupt file is unchanged
and a subsequent ordinary open still reports the error.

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

Publish a routine update, a late delivery and a backfill. Verify that neither
catalog file is rewritten and that the backfill can change the current suffix
without advancing the last covered date.

Restate an old date in the current dataset and verify the new default retains
all later dates.

## Future consideration only

Correcting an individual historical snapshot is outside the current scope.
If the need arises, preserve the original B and insert B′ between B and C
without touching `latest`. With daily snapshots, a timestamp one second
after B would normally fit.
