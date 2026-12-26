# Federated Parquet caches

Working proposal for discussion. File names, schemas, and refresh policies are provisional.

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

**Format open for discussion.** Parquet suits a flat export with one row
per dataset and repeated site and cache fields. SQLite and DuckDB can each
carry multiple tables in a single file, including caches with no datasets.
The local search engine can be chosen independently of the exchange format.
DuckDB is already available and can query Parquet directly.

The logical tables below describe the information to preserve regardless
of how it travels.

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

- `Daily_prices` follows the existing cache search order. Importing a site
  never adds its caches to that order. A miss must make no network requests
  to imported sites. The colon explicitly selects a federated cache.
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
catalog refresh is needed. If the ID matches the reader's loaded snapshot,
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

Reading an older cache never creates `latest`. The next publication writes it
automatically. No opt-in or migration flag is required. For closed historical
caches, provide an optional maintenance operation to scan each dataset and
create missing pointers without publishing new snapshots. A check mode can
also report stale pointers for repair. Production writers run current software.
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

**After every successful publication, `latest` equals the greatest eligible
snapshot timestamp ID.** Reading this file saves a scan. A scan and a pointer
read must agree. Keep unpublished versions outside discovery paths.

| Operation | Pointer behavior |
| --- | --- |
| First publish, routine update, restatement, backfill, trim or NPD import | Write the new greatest ID. |
| Sync | Use the greatest eligible ID at the destination. Never skip a changed pointer based on byte length. |
| Copy an older snapshot or restore identical files | Leave the pointer alone if the greatest ID is unchanged. |
| Roll back published data | Publish the old contents under a new, greater ID. |
| Undo a trim | Restore the prior eligible set and its greatest ID. |

### Publication and reads

1. The responsible writer stages files outside discovery paths. Write all
   referenced data first, including files reused from earlier versions, then
   the immutable public manifest when applicable.
2. For a dated cache using legacy metadata, publish the gzip pickle under its
   final name only when complete. For a non-dated cache, expose the completed
   snapshot file or directory. On a manifest-only site, publish the completed
   manifest before updating the pointer.
3. Replace `latest` last. If interrupted after a version becomes discoverable
   but before the pointer changes, the writer must reconcile it with discovery
   on recovery. Readers without listing access rely on the publisher to repair it.
4. Pin the selected ID for the read. Fetch `latest` on an explicit refresh.
   A reader requesting a particular ID can open that snapshot directly.
5. Cleanup protects all files referenced by retained versions. Allow time for
   readers of replaced versions to finish before removing their files.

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

Preserve the gzip pickle per snapshot for trusted Python workflows. A
site-registered dataset uses a versioned, language-independent manifest
over every transport, including GCS. Never unpickle data from a site.
[Python's pickle documentation](https://docs.python.org/3/library/pickle.html)
explains the risk of executing code during deserialization.

Generate the manifest from the same snapshot as the pickle. Include dataset
name and kind, ID, coverage where applicable, schema, typed partitions and
relative file paths with sizes and checksums. Validate paths under the
dataset root. A trusted publisher can export existing snapshots without
rerunning the source.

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
