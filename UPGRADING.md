# Upgrade a local cache from 1.x to 2.0

Version 2 uses Parquet manifests and optional JSON provenance. Keep
the original cache and its environment for rollback. Install version 2
in a separate environment and run the commands below there. Convert local
copies of trusted caches. Version 2 can [read hosted snapshots](README.md#hosted-caches)
and pull them to a local cache. Update datasets locally, then
[push snapshots to S3 or GCS](README.md#push-snapshots-to-s3-or-gcs).

## Changes for scheduled jobs and cloud users

Review scripts before switching environments. Convert into a separate
local root and publish to a **new bucket prefix**. Keep the old prefix
available to 1.x readers while you verify the new one.

| 1.x workflow | Version 2 |
|---|---|
| `sync-cache push` to GCS | `ionbus-cache sync push /data/v2 gs://example-bucket/v2`. The publisher writes `latest` last. |
| `gcsfs` credentials | Use PyArrow with Google Application Default Credentials. |
| Automatic GCS search by dataset name | Register a cache and use `alias:dataset` or `cache_name=`. |
| Standalone `sync_cache`, `cleanup_cache`, `rename_cache` modules | Use `ionbus-cache sync`, `ionbus-cache cleanup` and `ionbus-cache rename`. |
| Sync `--daemon`, `--workers` and sync functions | Schedule repeated runs externally. Coordinate one writer per dataset. |
| Sync `--rename` or `--ignore-datasets` | Use a [sync YAML mapping](README.md#ionbus-cache-sync) to select and rename datasets. |
| Cleanup `--older-than` or `--find-orphans` | Select snapshots with `--keep-last` or `--snapshot` and set `--grace-seconds`. Unreferenced orphans are left alone. |
| Cleanup `--before-date` or `--keep-days` | Calculate the cutoff and use `ionbus-cache restore trim CACHE DATASET --before DATE`. This publishes a new snapshot when applied. |

Cleanup, rename and restore preview by default. Check the plan before
adding `--apply`. Sync writes by default, so use `--dry-run` for a preview.

## Prepare the source

**Use 1.8.2.0 as the minimum version for any 1.x tools still in use
during migration.** Its guard recognizes `latest` and name-prefixed
manifests but can miss ID-only manifests if the pointer is absent.
Keep 1.x tools pointed exclusively at the old cache root. Older cleanup
tools can mistake live files for orphans. If a dataset contains both
layouts, stop writers, back it up and inspect the histories before
restoring a known-good copy to a separate root.

Pause writers and incoming syncs while making a consistent local copy.
Use that copy for the first rehearsal.

Version 2 accepts only text and integer YAML mapping keys. Quote keys
such as `"NO"`, `"on"`, `"yes"`, `"off"`, `"2024-01-01"` and `"1.50"`
to preserve their spelling. For example, write `{"NO": Norway}` because
the YAML parser interprets unquoted `NO` as false. Integer keys may
remain unquoted. This rule applies to keys, so boolean and date values
can stay as they are.

## Preview and convert

**Only use a trusted source.** The converter is the only version 2 tool
that reads 1.x pickles. Both preview and conversion can execute Python
code when loading metadata, non-dated info or provenance. Keep these
files inside the source cache. The preview builds a temporary
copy, so allow enough free space. It prints metadata and provenance that
may include local configuration. The destination must be a new path
outside the source. The converter includes existing `yaml/` and `code/`
directories. Review their contents before sharing.

```bash
ionbus-cache convert /data/cache-v1 /data/cache-v2 --dry-run
ionbus-cache convert /data/cache-v1 /data/cache-v2
```

By default only the newest snapshot of each dataset is converted. Add
`--all-snapshots` to both commands for full retained history. Conversion
preserves snapshot IDs and reuses shared files. It cannot reconstruct rows
lost by an earlier update or remove historical duplicates. Validate the
result on a copy before switching applications.

For a subset with retained history, choose a separate output directory.

```bash
ionbus-cache convert /data/cache-v1 /data/prices-v2 --dataset Daily_prices Quotes --all-snapshots --dry-run
ionbus-cache convert /data/cache-v1 /data/prices-v2 --dataset Daily_prices Quotes --all-snapshots
```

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

## Check date arithmetic in pandas

The designated date column is Arrow `date32` in version 2. In 1.x,
`read_data()` could return Python dates or pandas timestamps depending on
the source. In version 2, [pandas date modes](README.md#pandas-calendar-dates)
apply to all calendar columns. Choose `date_mode="datetime"` for comparisons with
`pd.Timestamp` or `date_mode="python"` for Python date objects. On pandas
2.0 and newer, the default Arrow-backed mode supports `.dt` and returns
Python date scalars. Use `dataset.to_table()` for Arrow dates in any version.

**Check equality filters when upgrading.** On an Arrow date column,
`df.Date == pd.Timestamp("2024-01-03")` can silently return all false
even when the date is present. Compare with `datetime.date(2024, 1, 3)`
instead. If your code compares or joins against pandas timestamps, set
`IBU_PARQUET_DATE_MODE=datetime` for timezone-free pandas datetimes
across calendar columns. An empty environment variable selects the version default.

## Switch applications and roll back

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
