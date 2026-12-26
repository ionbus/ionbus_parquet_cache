# Snapshot metadata benchmark

Measured 2026-12-26 on macOS arm64, Python 3.12.16, PyArrow 25.0.1 and pandas 3.1.2.
The experiment compares **one snapshot with many data files**, independent of
the number of historical snapshots. It excludes network latency, listing,
data file I/O and publication. No production cache was used.

## Findings

At 10,000 files, gzip JSON saved 1% in size over current pickle but added
10 ms per read. Parquet saved 12% in size and 35 ms per write. At 50,000
files, Parquet saved 13% in size and 180 ms per write versus current pickle.
Tiny snapshots favor gzip. Compression level 1 reduced write times substantially
for both gzip formats. The JSON implementation materializes the full encoded
document in memory. A streaming implementation might reduce the write peak.

For a portable manifest, prototype one Parquet row per file before committing
to a JSON-only migration. Keep trusted pickle reads. Independent decisions
remain for arbitrary Python provenance and for distributing the site catalog.

## Measurements

Median of seven warm local file writes and reads after a round-trip check.
Each read rebuilds the Python metadata and file objects. No fsync. Peak MiB
is incremental Python allocation measured separately with tracemalloc.
It excludes most native Arrow buffers and is **not total process memory**.
Do not infer a Parquet RAM advantage from this column.

| File references | Format | Bytes | Write ms | Read ms | Write peak MiB | Read peak MiB |
|---:|---|---:|---:|---:|---:|---:|
| 10 | Current pickle | 2,156 | 0.368 | 0.225 | 0.35 | 0.15 |
| 10 | JSON gzip 9 | 2,397 | 0.48 | 0.203 | 0.33 | 0.15 |
| 10 | Pickle gzip 1 | 2,219 | 0.307 | 0.228 | 0.35 | 0.15 |
| 10 | JSON gzip 1 | 2,562 | 0.306 | 0.207 | 0.33 | 0.15 |
| 10 | Parquet Zstd | 14,315 | 0.536 | 0.397 | 0.02 | 0.02 |
| 1,000 | Current pickle | 95,479 | 4.23 | 1.128 | 1.01 | 1.09 |
| 1,000 | JSON gzip 9 | 94,851 | 6.14 | 2.176 | 2.08 | 1.71 |
| 1,000 | Pickle gzip 1 | 99,794 | 1.824 | 0.989 | 1.01 | 1.09 |
| 1,000 | JSON gzip 1 | 104,342 | 2.95 | 2.108 | 2.08 | 1.71 |
| 1,000 | Parquet Zstd | 94,657 | 1.089 | 1.106 | 0.04 | 0.81 |
| 10,000 | Current pickle | 940,349 | 40.766 | 9.916 | 2.91 | 8.98 |
| 10,000 | JSON gzip 9 | 930,756 | 56.97 | 20.137 | 18.00 | 16.75 |
| 10,000 | Pickle gzip 1 | 980,664 | 15.964 | 8.522 | 2.91 | 8.98 |
| 10,000 | JSON gzip 1 | 1,023,888 | 26.358 | 18.962 | 18.00 | 16.75 |
| 10,000 | Parquet Zstd | 824,208 | 5.574 | 7.91 | 0.33 | 7.99 |
| 50,000 | Current pickle | 4,692,106 | 203.72 | 68.226 | 12.65 | 45.63 |
| 50,000 | JSON gzip 9 | 4,643,895 | 282.156 | 96.676 | 88.72 | 83.60 |
| 50,000 | Pickle gzip 1 | 4,893,046 | 78.294 | 61.289 | 12.64 | 45.67 |
| 50,000 | JSON gzip 1 | 5,109,373 | 128.793 | 92.089 | 88.72 | 83.60 |
| 50,000 | Parquet Zstd | 4,076,984 | 23.272 | 55.98 | 1.70 | 39.92 |

## Formats and fixtures

- Current pickle uses the project's SnapshotMetadata.to_pickle and from_pickle
  with pandas and gzip. The fast pickle variant writes protocol 4 directly
  through gzip level 1 and reads with the same project reader.
- JSON uses compact UTF-8, tagged types, Base64 Arrow IPC schema and gzip.
- Parquet uses Zstd and four columns for relative path, partition values
  (Arrow struct), checksum and size. The footer carries the remaining
  snapshot fields as tagged JSON including the same Arrow IPC schema.
  This is a hybrid prototype. Footer overhead matters for small snapshots.
- Synthetic fixtures use 40 columns, ten buckets per day, day and bucket
  partition values, unique 128-character BLAKE2b hex checksums, and
  representative paths, sizes, configuration, lineage and provenance references.
  The tests check field types and values including schema and field metadata,
  timezone, nullability, dictionary, nested and decimal types. All 20 cases passed.
  These timings do not measure the cost of writing separate sidecars.

## Compatibility checks

Two actual dated updates in a temporary cache produced two then three rows.
Both JSON and Parquet rebuilt equal metadata and Arrow tables for each.
JSON round-tripped a non-dated import's info and provenance reference and
the dated and non-dated provenance payloads, including dates, decimals and bytes.
These checks used the existing trusted pickle readers to obtain the originals.

The prototype JSON codec converted tuples to lists and integer keys to strings.
Sets, non-finite NaN and a dictionary colliding with the reserved type tag
failed. These limitations also apply to JSON in the Parquet footer.
Require explicit type handling or a clear error before publishing. Arbitrary
pickle-compatible Python objects remain outside this experiment. Test other
partition shapes, very wide schemas and real workloads before migration.
Neither prototype is a production decoder for untrusted input.

## Reproduction

Run from the repository root in an environment with the project dependencies.
The second command prints expected negative checks as well as the positive result.

```bash
PYTHONPATH="$PWD/.." python docs/design/benchmark_snapshots.py
PYTHONPATH="$PWD/.." python docs/design/benchmark_snapshots.py --verify
```
