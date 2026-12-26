"""Run the old command paths explicitly for 1.x regression fixtures."""

from functools import partial

from ionbus_parquet_cache import (
    import_npd,
    update_datasets,
    yaml_create_datasets,
)
from ionbus_parquet_cache.dated_dataset import _LegacyDatedParquetDataset
from ionbus_parquet_cache.local_subset import local_subset as subset
from ionbus_parquet_cache.local_subset import local_subset_main as subset_main
from ionbus_parquet_cache.non_dated_dataset import (
    _LegacyNonDatedParquetDataset,
)

create_cache_main = partial(
    yaml_create_datasets.create_cache_main,
    dataset_cls=_LegacyDatedParquetDataset,
)
update_cache_main = partial(
    update_datasets.update_cache_main, dataset_cls=_LegacyDatedParquetDataset
)
import_npd_main = partial(
    import_npd.import_npd_main, dataset_cls=_LegacyNonDatedParquetDataset
)
local_subset = partial(subset, dataset_cls=_LegacyDatedParquetDataset)
local_subset_main = partial(
    subset_main, dataset_cls=_LegacyDatedParquetDataset
)
