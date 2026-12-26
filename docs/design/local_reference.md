# Local version 2 reference site

The [generator](build_reference_cache.py) exercises the RC1 storage modules
in isolation. The existing dataset APIs and command-line tools still use
the 1.x layout. Keep this example in a separate directory and use the
version 2 reader shown below.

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

A manifest stays pinned to its ID. Call `open()` again to resolve the
current pointer. An explicit ID bypasses the pointer. For recovery,
`open(ignore_latest=True)` scans for the newest manifest without making
changes. The separate writer operation `repair_latest()` verifies the
selected files and provenance before replacing the pointer.

The [manifest](../../snapshot_manifest.py) stores the dataset schema as
Arrow IPC and the inventory as Parquet. The local publisher expects
completed data files and a single responsible writer. It stages the
provenance, manifest and pointer in that order. A failure after the
manifest is visible can leave a stale pointer. Check the data and repair
the pointer before resuming publication.

Run the format and recovery tests independently with

```bash
python -m pytest tests/test_local_snapshots.py tests/test_site_catalog.py -q
```
