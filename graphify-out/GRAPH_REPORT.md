# Graph Report - ionbus_parquet_cache  (2026-12-26)

## Corpus Check
- 77 files represented in the graph. Graphify skipped `.gitignore` and `integration_tests/run_all.bat` because it did not recognize their file types.
- The graph includes 20 curated links from documentation to code, 14 links for integration test scripts and configurations, and the README banner reference. Review these links when their sources change.

## Summary
- 3155 nodes · 6363 edges · 175 communities (161 shown, 14 thin omitted)
- Extraction: 78% EXTRACTED · 22% INFERRED · 0% AMBIGUOUS · INFERRED: 1400 edges (avg confidence: 0.9)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `5f6d779b`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- sync_cache_main
- DPDSource
- .instance
- CacheRegistry
- Path
- Path
- rename_cache
- sync_function_runner.py
- Path
- Any
- import_npd_main
- SnapshotNotFoundError
- load_yaml_file
- ConfigurationError
- test_update_pipeline.py
- _discover_dpd_snapshots
- dpd_from_metadata_config
- create_cache_main
- gcs_utils.py
- Path
- ValidationError
- TestPandasFilterListToExpression
- cleanup_cache.py
- apply_yaml_transforms
- Path
- DatedParquetDataset
- generate_snapshot_suffix
- _collect_gcs_sync_blobs
- local_subset
- local_subset.py
- SimpleTestSource
- TestPostSyncFunctions
- publish_subset_table
- Path
- dated_dataset.py
- compute_update_window
- TestPartitionSpec
- sync_cache.py
- MockDataSource
- yaml_config.py
- cleanup_cache_main
- verify.py
- PartitionSpec
- build_dataset_filter
- DataCleaner
- _should_copy_file
- Path
- _process_work_item
- Local Subsetting Of Remote Datasets
- test_cache_registry.py
- validate_schema
- ParquetDataset
- update_pipeline.py
- TestDatePartitionColumnName
- _assert_current_snapshot_column_type
- .import_snapshot
- FileMetadata
- SnapshotProvenanceRef
- update_cache_main
- _discover_datasets_from_disk
- InvalidProvenanceMockSource
- .get_dataset
- _resolve_cleaner_class
- .to_table
- convert_to_arrow
- _run_create_from_yaml
- NoOpCleaner
- .reset
- SnapshotMetadata
- TestDatePartitions
- ._load_metadata
- TestSyncCacheMain
- build_filter_expression
- _run_import_npd
- Path
- ionbus_parquet_cache Architecture Guide
- test_cache_registry_reconstructs_all_dpd_config_fields
- pathlib
- YAML Configuration
- _generate_cleanup_script
- ._discover_current_suffix
- .test_backfill_raises_when_start_after_cache_start
- TestOrFilter
- DatasetConfig
- get_current_suffix
- DPD Config Round-Trip Refactor Plan
- LocalSubsetResult
- TestChunkExpander
- build_update_plan
- extract_suffix_from_filename
- Any
- test_builtin_sources.py
- TestCacheRegistryGCSMetadataLoading
- TestComputePartitionValuesForRange
- TestAndFilter
- NonDatedParquetDataset
- TestDatePartitionValue
- InstrumentMockSource
- TestArrowDateRange
- bucketing.py
- Filtering Data
- ionbus_parquet_cache — ai agent reference
- TestCreateCleanerFromMetadata
- instrument_dpd
- ._load_snapshot_info
- TestDatedDatasetInit
- TestDatePartitionRange
- TestDedupTransforms
- Level 2: Core Classes
- Snapshot Info and Provenance
- ._build_dataset_from_metadata
- TestLoadAllConfigs
- TestModeFlags
- filter_utils.py
- Reading Data
- parse_snapshot_suffix
- ionbus_parquet_cache
- TestMissingCacheDirectory
- TestDataCleanerWithDuckDB
- TestYamlTransformsInPipeline
- TestDryRunFlag
- TestDateParsing
- Update lock
- source_with_dpd
- Common Patterns
- SnapshotLineage
- TestDataCleanerInit
- TestSnapshotSuffixCollisionDetection
- TestDatedDatasetRefresh
- ionbus_parquet_cache_dated_dataset
- DatasetType
- README.md
- key patterns and recommended usage
- Writing a DataSource
- TestDataCleanerInterface
- .read_data
- Excise Pandas From Update Writes
- gcs_join
- __init__.py
- test_dpd_config_contract.py
- TestDatedDatasetNoSnapshot
- .pyarrow_dataset
- WriteGroup
- gcs_open
- ._discover_current_suffix
- TestCacheRegistryDiscovery
- ._snapshot_root_dir
- Updating Data
- Dataset Types
- TestCacheRegistryReadData
- .dpd_with_data
- .invalidate_read_cache
- TestCacheRegistrySearchOrder
- .test_discover_datasets_ignores_trimmed_metadata
- TestDataSourceError
- Acceptance Criteria (MVP)
- ProvenanceMockSource
- TestDatePartitionsConstant
- .from_path
- TestBuiltinSourcesWithYamlConfig
- _add_sync_options
- .test_undo_script_deletes_new_metadata
- _get_filter_operator
- .test_backfill_raises_when_start_equals_cache_start
- Using Multiple Caches
- TestBucketAssignment
- 01_setup_data.sh
- .test_backfill_succeeds_when_start_before_cache_start
- TestNonDatedDatasetSummary
- 04_copy_rename.sh
- 05_restate.sh
- 06_preserve_config.sh
- run_all.sh
- tests/__init__.py
- ionbus-parquet-cache

## God Nodes (most connected - your core abstractions)
1. `DatedParquetDataset` - 317 edges
2. `NonDatedParquetDataset` - 106 edges
3. `ValidationError` - 77 edges
4. `PartitionSpec` - 74 edges
5. `CacheRegistry` - 70 edges
6. `sync_cache_main()` - 65 edges
7. `DataSource` - 63 edges
8. `create_cache_main()` - 56 edges
9. `FileMetadata` - 53 edges
10. `ConfigurationError` - 50 edges

## Surprising Connections (you probably didn't know these)
- `Validation` --references--> `ValidationError`  [INFERRED]
  Parquet_Cache_Spec.md → exceptions.py
- `Definition of Done` --references--> `DatedParquetDataset`  [INFERRED]
  docs/design/DPD_Config_Round_Trip_Refactor_Plan.md → dated_dataset.py
- `Fields That Stay Separate` --references--> `DatedParquetDataset`  [INFERRED]
  docs/design/DPD_Config_Round_Trip_Refactor_Plan.md → dated_dataset.py
- `Non-Goals` --references--> `DatedParquetDataset`  [INFERRED]
  docs/design/DPD_Config_Round_Trip_Refactor_Plan.md → dated_dataset.py
- `Configuration reference` --references--> `DataCleaner`  [INFERRED]
  README.md → data_cleaner.py

## Import Cycles
- None detected.

## Communities (175 total, 14 thin omitted)

### Community 0 - "sync_cache_main"
Cohesion: 0.05
Nodes (41): Main entry point for sync-cache command. Syncs a cache between locations (push…, sync_cache_main(), Path, Tests for --rename option., --rename without colon should fail., --rename should copy dataset with new name., --rename should auto-filter to source dataset., Tests for sync_cache_main CLI. (+33 more)

### Community 1 - "DPDSource"
Cohesion: 0.07
Nodes (28): Level 4: Configuration & CLI, DPDSource, DataSource that reads from another DatedParquetDataset. Useful for building…, Get or create the source DPD instance., Return the date range available in the source DPD. Reads from the source DPD's…, Path, Tests for DPDSource initialization., Should raise if dpd_name not provided. (+20 more)

### Community 2 - ".instance"
Cohesion: 0.07
Nodes (28): Get or create the singleton registry. Args: **named_paths: Named cache paths to…, Path, Tests for getting datasets., Should get NPD by name., Should get DPD by name., Getting nonexistent dataset should return None., Should get from specific cache when specified., Should only search for DPD when dataset_type=DATED. (+20 more)

### Community 3 - "CacheRegistry"
Cohesion: 0.10
Nodes (22): CacheRegistry, Path, Register a cache location. If already registered, updates the path but…, Get the path for a named cache. Args: name: Cache name. Returns: Path to the…, Discover DPDs in a cache by scanning for _meta_data directories. Args:…, Discover DPDs in a GCS cache using efficient two-level listing., Discover NPDs by scanning the non-dated directory. Args: cache_path: Path or…, Discover NPDs in a GCS cache using efficient two-level listing. (+14 more)

### Community 4 - "Path"
Cohesion: 0.07
Nodes (33): DataFrame, fixture, MonkeyPatch, Path, Tests for NonDatedParquetDataset., Import a hive-partitioned directory as snapshot., Importing multiple times creates multiple snapshots., Importing nonexistent path should raise. (+25 more)

### Community 5 - "Path"
Cohesion: 0.06
Nodes (21): bucketed_dpd(), _make_ticker_data(), MockBucketedDataSource, PhysicalTickerDataSource, date, fixture, Path, Table (+13 more)

### Community 6 - "rename_cache"
Cohesion: 0.13
Nodes (12): main(), Path, Rename a DatedParquetDataset from old_name to new_name. Args: cache_dir: Root…, rename_cache(), _create_fake_dataset(), Path, Trimmed snapshots should be left in place (not renamed)., Create a fake DPD directory structure with metadata files. (+4 more)

### Community 7 - "sync_function_runner.py"
Cohesion: 0.07
Nodes (52): importlib, importlib_util, inspect, ionbus_parquet_cache_sync_function_runner, _parse_cli_sync_function_config(), Load and run sync functions for selected targets., Parse command-line sync function configuration., _run_selected_sync_functions() (+44 more)

### Community 8 - "Path"
Cohesion: 0.06
Nodes (35): ionbus_parquet_cache_yaml_create_datasets, multi_dataset_yaml(), fixture, Path, Tests for yaml_create_datasets CLI tool., Create a temporary cache with yaml/ and code/ directories., Tests for creating datasets from YAML configuration., Should create a dataset from YAML configuration. (+27 more)

### Community 9 - "Any"
Cohesion: 0.13
Nodes (12): _parse_cache_dir(), Any, Return current snapshot info, or an empty dict for a new dataset., Reject unknown snapshot-info fields., Return annotations from the current snapshot, or an empty dict., Reject annotation removals and changes to existing values., Return notes from the current snapshot, or None., Validate notes is a string. (+4 more)

### Community 10 - "import_npd_main"
Cohesion: 0.09
Nodes (18): import_npd_main(), main(), Main entry point for importing an NPD snapshot. Returns: Exit code (0 for…, Entry point for python -m ionbus_parquet_cache.import_npd., Tests for import-npd CLI., Should fail with missing cache directory., Should import a single parquet file as an NPD snapshot., Should import a directory containing parquet files. (+10 more)

### Community 11 - "SnapshotNotFoundError"
Cohesion: 0.06
Nodes (31): Exception, ParquetCacheError, Exception taxonomy for ionbus_parquet_cache. All exceptions inherit from…, Base exception for all ionbus_parquet_cache errors., Raised when schema validation fails. This occurs when: - A column type changes…, Base class for snapshot-related errors., Raised when publishing a new snapshot fails. This may occur due to: -…, Raised when no valid snapshot exists. This occurs when: - A dataset has no… (+23 more)

### Community 12 - "load_yaml_file"
Cohesion: 0.05
Nodes (35): User-authored YAML must not smuggle in runtime bucket columns., Unknown YAML dataset keys should not be silently ignored., test_unknown_yaml_dataset_keys_raise(), test_yaml_config_rejects_reserved_runtime_bucket_column(), Tests for load_yaml_file()., Should load a basic YAML file., Should load partition and sort columns., Should load data source settings. (+27 more)

### Community 13 - "ConfigurationError"
Cohesion: 0.04
Nodes (45): HiveParquetSource, Any, Dataset, date, Path, Schema, Discover partition values from Hive directory structure., Return the date range available in the source. Scans the source to determine… (+37 more)

### Community 14 - "test_update_pipeline.py"
Cohesion: 0.13
Nodes (19): Built-in DataSource implementations. Provides standard data sources for common…, DataSource abstract class - interface for supplying data to…, datetime, ionbus_parquet_cache_bucketing, ionbus_parquet_cache_data_source, ionbus_parquet_cache_exceptions, ionbus_parquet_cache_partition, ionbus_parquet_cache_update_pipeline (+11 more)

### Community 15 - "_discover_dpd_snapshots"
Cohesion: 0.16
Nodes (18): _discover_dpd_snapshots(), _discover_npd_snapshots(), _expected_npd_sidecars(), _find_orphaned_files(), _generate_trim_delete_script(), _generate_trim_undo_script(), Any, Path (+10 more)

### Community 16 - "dpd_from_metadata_config"
Cohesion: 0.15
Nodes (12): dpd_from_config(), _dpd_from_config(), dpd_from_metadata_config(), Path, Construct a DPD from portable user-authored config., Construct a DPD with caller-selected runtime cleanup., Construct a DPD from trusted runtime snapshot metadata config., Resolve a DPD lock directory relative to a local cache root. (+4 more)

### Community 17 - "create_cache_main"
Cohesion: 0.08
Nodes (21): LogCaptureFixture, cleanup-cache should list single-snapshot datasets without --verbose., Tests for sync push/pull operations., Push should sync DPD data files., Dry run should not copy files., --delete should remove files at destination not in source., Sync should skip files that already exist with matching content., Dry-run sync should report files that would actually be copied. (+13 more)

### Community 18 - "gcs_utils.py"
Cohesion: 0.16
Nodes (19): gcs_exists(), gcs_find(), gcs_info(), gcs_ls(), gcs_size(), gcs_strip_prefix(), get_gcs_filesystem(), Any (+11 more)

### Community 19 - "Path"
Cohesion: 0.12
Nodes (17): Path, DatasetConfig should use the canonical DPD field contract., Direct DPD metadata capture should use the same DPD config helper., Relative lock dirs should remain relative in captured config., Explicit absolute lock dirs should remain absolute., GCS lock dirs must not silently become local pathlib paths., Local subset destinations should not hand-copy layout fields., NPD snapshot info remains separate from DPD config. (+9 more)

### Community 20 - "ValidationError"
Cohesion: 0.12
Nodes (20): Initialize computed values after model init., Raised when data validation fails. This occurs when: - File integrity checks…, ValidationError, Breaking change detection, Bucket hash formula, Directory layout example, Instrument Hash Bucketing, `instruments` parameter on `read_data()` / `read_data_pl()` (+12 more)

### Community 21 - "TestPandasFilterListToExpression"
Cohesion: 0.06
Nodes (19): Single tuple with == operator., Single tuple with > operator., Single tuple with >= operator., Single tuple with < operator., Single tuple with <= operator., Single tuple with in operator., Single tuple with not in operator., List of tuples are ANDed together. (+11 more)

### Community 22 - "cleanup_cache.py"
Cohesion: 0.12
Nodes (20): argparse, Command-line tool for cleaning up DatedParquetDataset caches. Entry point:…, Command-line tool for importing NonDatedParquetDataset snapshots. Entry point:…, ionbus_parquet_cache_yaml_config, ionbus_utils_file_utils, ionbus_utils_logging_utils, cleanup-cache, CLI Tools (+12 more)

### Community 23 - "apply_yaml_transforms"
Cohesion: 0.15
Nodes (11): Tests for apply_yaml_transforms()., Should rename columns., Should drop specified columns., Should drop rows with nulls in specified columns., Should deduplicate keeping last occurrence., Should deduplicate keeping first occurrence., Should pass through unchanged when no transforms., Should apply multiple transforms in order. (+3 more)

### Community 24 - "Path"
Cohesion: 0.07
Nodes (28): fixture, MonkeyPatch, Path, Create an importable module with sample DataCleaner classes., Create a temporary cache directory with yaml/ subdirectory., Create a sample YAML file., Tests for get_dataset_config()., Should return config for existing dataset. (+20 more)

### Community 25 - "DatedParquetDataset"
Cohesion: 0.04
Nodes (47): DatedParquetDataset, Return True if the process is alive, False if dead, None if undetermined. Uses…, Write the lock file, raising UpdateLockedError if one already exists., Delete the lock file; silently ignored if already gone., Remove the update lock for this dataset. Args: force: If False (default),…, Update the cache using the given DataSource. This method orchestrates the full…, Date-partitioned parquet dataset with snapshot metadata. DPDs store: - Data…, Validate date_partition is a valid granularity. (+39 more)

### Community 26 - "generate_snapshot_suffix"
Cohesion: 0.12
Nodes (14): Publish a new snapshot with the given files. Creates metadata and atomically…, generate_snapshot_suffix(), is_valid_suffix(), Check if a string is a valid snapshot suffix. Args: suffix: String to check.…, Generate a snapshot suffix from a timestamp. The suffix is a base-36 encoded…, Tests for is_valid_suffix()., Tests for generate_snapshot_suffix()., Suffix should always be exactly 7 characters. (+6 more)

### Community 27 - "_collect_gcs_sync_blobs"
Cohesion: 0.10
Nodes (25): _collect_gcs_sync_blobs(), _gcs_rel_snapshot_info(), _is_expected_gcs_dpd_provenance_rel(), _is_expected_gcs_npd_sidecar_rel(), _is_gcs_dpd_metadata_rel(), _is_gcs_dpd_provenance_rel(), _is_gcs_npd_sidecar_rel(), Return normalized relative path parts for local and GCS paths. (+17 more)

### Community 28 - "local_subset"
Cohesion: 0.14
Nodes (30): ionbus_parquet_cache_local_subset, local_subset(), Create local DPD subsets described by a subset spec., _get_dest_dpd(), _publish_source_snapshot(), DataFrame, Path, Tests for local DPD subsetting. (+22 more)

### Community 29 - "local_subset.py"
Cohesion: 0.09
Nodes (41): hashlib, ionbus_parquet_cache_gcs_utils, _canonical_effective_spec(), hash_jsonable(), jsonable(), load_subset_spec(), _normalize_instrument_list(), open_source_dpd() (+33 more)

### Community 30 - "SimpleTestSource"
Cohesion: 0.04
Nodes (36): InstrumentTestSource, DataFrame, date, Tests for available_dates()., Should return start and end dates., _do_prepare should set internal state., Should accept instruments when instrument_column is partition column., Tests for get_partitions(). (+28 more)

### Community 31 - "TestPostSyncFunctions"
Cohesion: 0.07
Nodes (23): parametrize, LogCaptureFixture, MonkeyPatch, Tests for sync-cache post-sync function execution., Create YAML sync-function config for a dataset., A command-line sync function should run after file copying., Post-sync targets should not rediscover newer source snapshots., CLI init args should instantiate class-based sync functions. (+15 more)

### Community 32 - "publish_subset_table"
Cohesion: 0.13
Nodes (24): _count_rows(), DatasetWork, _drop_partition_columns(), _lineage_for_subset(), _partition_table(), _partition_values_by_column(), publish_subset_table(), date (+16 more)

### Community 33 - "Path"
Cohesion: 0.06
Nodes (23): Path, Should raise if yaml_config has no source_class_name., Should return transforms from stored yaml_config., Should return None if no transforms configured., Tests for watched user annotations., Omitted annotations should inherit current metadata annotations., Existing annotation keys are append-only., Annotations should be readable from snapshot metadata. (+15 more)

### Community 34 - "dated_dataset.py"
Cohesion: 0.12
Nodes (18): collections_abc, copy, DatedParquetDataset - date-partitioned parquet datasets with snapshot metadata.…, gzip, io, ionbus_parquet_cache, ionbus_parquet_cache_parquet_dataset_base, ionbus_utils_yaml_utils_pdyaml (+10 more)

### Community 35 - "compute_update_window"
Cohesion: 0.08
Nodes (19): Inner update implementation (called after lock is acquired)., Implementation Plan, Tests for incremental updates when cache already has data., Incremental update should start from cache end date + 1., repull_n_days should go back N business days, not calendar days., Tests for start_date_str and end_date_str clamping., start_date_str should clamp the start of the update window., end_date_str should clamp the end of the update window. (+11 more)

### Community 36 - "TestPartitionSpec"
Cohesion: 0.14
Nodes (8): Tests for PartitionSpec dataclass., Create a basic partition spec., start_date > end_date should raise ValueError., partition_key should be hashable and consistent., temp_file_path should not affect equality., chunk_info should not affect equality comparison., chunk_info should affect hash for distinct work items., TestPartitionSpec

### Community 37 - "sync_cache.py"
Cohesion: 0.07
Nodes (49): concurrent_futures, json, _apply_rename(), _collect_local_sync_files(), _collect_selected_local_snapshots(), _dataset_name_from_rel(), _format_eta(), _local_dpd_snapshot_files() (+41 more)

### Community 38 - "MockDataSource"
Cohesion: 0.08
Nodes (19): MockDataSource, Tests for suffix consistency between data files and metadata., Data file names should contain the same suffix as metadata., Simple mock data source for testing., Integration tests for DatedParquetDataset.update()., Update should create a new snapshot., Lineage should point from an update back to its base snapshot., A lineage-aware update should not guess legacy cache origin. (+11 more)

### Community 39 - "yaml_config.py"
Cohesion: 0.18
Nodes (10): dataclasses, duckdb, ionbus_parquet_cache_data_cleaner, ionbus_utils_general, Snapshot lineage and provenance models., Tests for DataCleaner abstract class., Tests for YAML configuration loading., typing (+2 more)

### Community 40 - "cleanup_cache_main"
Cohesion: 0.11
Nodes (15): cleanup_cache_main(), main(), Main entry point for cleanup-cache command. Manages disk usage by analyzing old…, Entry point for cleanup-cache command., Tests for --find-orphans script generation., --find-orphans should generate a cleanup script for orphaned files., NPD sidecars without a matching snapshot should be reported., --find-orphans should not generate script when no orphans found. (+7 more)

### Community 41 - "verify.py"
Cohesion: 0.06
Nodes (43): 1. Extend sync-cache to Support Rename, 1. Futures Daily Data (Real Data), 2. Fake Equity Data (Generated), 2. Update Without Overwriting Config (`--preserve-config`), Daily Bars, Data Sources, Example Test Flow (02_initial_load.sh), Generate commands (+35 more)

### Community 42 - "PartitionSpec"
Cohesion: 0.04
Nodes (69): Table, Return data for the partition. Reads from the source dataset with date…, Return data for the partition. Reads from the source DPD with date filtering., BucketedDataSource, DataSource, ABC, Any, date (+61 more)

### Community 43 - "build_dataset_filter"
Cohesion: 0.12
Nodes (15): build_dataset_filter(), _compute_partition_values_for_range(), date, Compute all partition values that a date range spans. Args: start_date: First…, Build a combined filter expression from dates and user filters. For dated…, Tests for build_dataset_filter()., No filters should return None., Should add date column filters for dated datasets. (+7 more)

### Community 44 - "DataCleaner"
Cohesion: 0.08
Nodes (29): DataCleaner, Any, Abstract base class for custom data cleaning logic. DataCleaners receive a…, Initialize the DataCleaner. Args: dataset: The owning dataset (DPD or NPD).…, Apply custom cleaning logic to the data. Called after all YAML-specified…, Cache Directory Layout, Credentials and Secrets, Data Cleaner Interface (+21 more)

### Community 45 - "_should_copy_file"
Cohesion: 0.19
Nodes (9): Check if a file should be copied (doesn't exist or differs). Uses size…, _collect(), _should_copy_file(), Tests for _should_copy_file function., Should copy if destination doesn't exist., Should copy if sizes differ., Should copy if same size but different content., Should not copy if files are identical. (+1 more)

### Community 46 - "Path"
Cohesion: 0.07
Nodes (23): configured_cache(), fixture, Path, Should fail when --backfill and --restate both specified., Should fail when --restate used without both dates., Should fail with invalid date format., Dry run should not create any files., Successful create should create snapshot. (+15 more)

### Community 47 - "_process_work_item"
Cohesion: 0.13
Nodes (16): _build_filters(), _latest_local_subset_provenance(), _latest_local_subset_source_snapshot(), _latest_local_subset_spec_hash(), _process_work_item(), Process one resolved dataset entry., Ensure an existing destination still matches source DPD layout., Build date/filter/instrument filters for the source read. (+8 more)

### Community 48 - "Local Subsetting Of Remote Datasets"
Cohesion: 0.11
Nodes (18): CLI, Column Projection, Effective Spec Hash, Failure And Safety, Filtering, Local Subsetting Of Remote Datasets, Non-Goals, Open Questions (+10 more)

### Community 49 - "test_cache_registry.py"
Cohesion: 0.11
Nodes (15): cache_with_dpd(), cache_with_npd(), fixture, Tests for CacheRegistry., Tests for adding caches., Caches should be searched in registration order., Reset the singleton registry before each test., Tests for data_summary(). (+7 more)

### Community 50 - "validate_schema"
Cohesion: 0.13
Nodes (13): Tests for validate_schema()., With no existing schema, should return new schema., Compatible schemas should pass validation., Integer promotion (int32 -> int64) should be allowed., Incompatible type change should raise SchemaMismatchError., Adding new columns should be allowed., Schema merge should preserve columns from existing schema., Merged schema should have new columns first, then old-only columns. (+5 more)

### Community 51 - "ParquetDataset"
Cohesion: 0.14
Nodes (11): ParquetDataset, ABC, Schema, Return the dataset-relative provenance sidecar path., Write a gzip pickle provenance sidecar for a snapshot., Best-effort cleanup for an unpublished provenance sidecar., Abstract base class for parquet datasets with snapshot versioning. Provides the…, True when this dataset is backed by GCS storage. (+3 more)

### Community 52 - "update_pipeline.py"
Cohesion: 0.08
Nodes (43): Level 3: Data Pipeline, Scalar, DateRange, Inclusive date range recorded in snapshot lineage., Tests for UpdatePlan dataclass., Should create an UpdatePlan with suffix., TestUpdatePlan, tzinfo (+35 more)

### Community 53 - "TestDatePartitionColumnName"
Cohesion: 0.17
Nodes (7): Tests for date_partition_column_name()., Day partition uses Date column by default., Day partition should use custom date_col when provided., Other partitions use their own column names., Non-day partitions should ignore date_col parameter., Invalid partition should raise ValueError., TestDatePartitionColumnName

### Community 54 - "_assert_current_snapshot_column_type"
Cohesion: 0.14
Nodes (8): _assert_current_snapshot_column_type(), _current_snapshot_parquet_files(), DataType, Return parquet files listed by the current DPD snapshot metadata., Assert metadata and physical parquet schemas agree for a column., Arrow-native sorting should not widen nullable uint8 columns., Backfill date filtering should preserve nullable uint8 columns., Restate filtering should preserve uint8 and use date bounds.

### Community 55 - ".import_snapshot"
Cohesion: 0.09
Nodes (17): computed_field, Any, Path, Return the NPD-root-relative info sidecar path., Return the info sidecar path for a suffix., Write the normalized NPD info sidecar for a snapshot., Best-effort cleanup for an unpublished NPD info sidecar., Validate and carry forward NPD snapshot info. (+9 more)

### Community 56 - "FileMetadata"
Cohesion: 0.09
Nodes (17): FileMetadata, Metadata for a single parquet file in a snapshot., Tests for _trimmed file filtering in CacheRegistry., Should ignore _trimmed.pkl.gz files when finding current snapshot., Tests for refresh_all() method., refresh_all() returns False when no datasets are cached., refresh_all() returns False when all datasets are current., refresh_all() returns True when new snapshot is found. (+9 more)

### Community 57 - "SnapshotProvenanceRef"
Cohesion: 0.15
Nodes (10): Return requested suffix or discover the current NPD suffix., Load and validate an NPD info sidecar payload., Return snapshot info from the optional NPD sidecar., Return the NPD provenance reference from the info sidecar., Core Classes, `NonDatedParquetDataset`, `ParquetDataset` (base class), Check if a newer snapshot exists on disk. Returns: True if a newer snapshot… (+2 more)

### Community 58 - "update_cache_main"
Cohesion: 0.14
Nodes (12): Tests for update-cache CLI (metadata-based)., Should fail with missing cache directory., Should fail with no datasets having metadata., Should fail when --backfill used with --end-date., Should fail when --backfill and --restate both specified., Should fail when --restate used without both dates., Should fail with invalid date format., TestUpdateCacheMain (+4 more)

### Community 59 - "_discover_datasets_from_disk"
Cohesion: 0.08
Nodes (25): BucketedInstrumentSource, MockDataSource, DataFrame, date, fixture, Path, Table, row_group_size preserved through update-cache: verify that row_group_size=5000… (+17 more)

### Community 60 - "InvalidProvenanceMockSource"
Cohesion: 0.40
Nodes (3): InvalidProvenanceMockSource, The provenance hook must return a dict., Mock source that violates the provenance hook contract.

### Community 61 - ".get_dataset"
Cohesion: 0.15
Nodes (11): Any, DataFrame, date, Return a DPD or raise SnapshotNotFoundError., Get a dataset by name. Searches caches in registration order unless cache_name…, Return DPD snapshot lineage history. Args: name: Dataset name. cache_name:…, Load optional external provenance for a dataset snapshot. Args: name: Dataset…, Read data from a dataset. Args: name: Dataset name. start_date: Optional start… (+3 more)

### Community 62 - "_resolve_cleaner_class"
Cohesion: 0.12
Nodes (16): _load_builtin_source(), _load_class_from_file(), _load_class_from_module(), _load_installed_module_source(), Dynamically load the DataCleaner class if configured. Resolution order: 1. If…, Create a configured DataCleaner instance if configured. Args: dataset: The…, Resolve a path that may be relative to cache_dir or absolute. Args: cache_dir:…, Resolve and load a DataSource class from source_location. Resolution order: 1.… (+8 more)

### Community 63 - ".to_table"
Cohesion: 0.31
Nodes (7): DataFrame, date, Expression, Table, Return data as a PyArrow Table with optional filtering and projection. Args:…, Read data into a pandas DataFrame., Read data into a Polars DataFrame.

### Community 64 - "convert_to_arrow"
Cohesion: 0.14
Nodes (12): Problem, Tests for convert_to_arrow()., Should convert pandas DataFrame to Arrow Table., Arrow Table should pass through unchanged., Invalid data type should raise ValidationError., Should convert polars DataFrame to Arrow Table., Should convert polars LazyFrame to Arrow Table., Should convert LazyFrame with pending operations to Arrow Table. (+4 more)

### Community 65 - "_run_create_from_yaml"
Cohesion: 0.12
Nodes (15): Tests for check_config_consistency function., Should return empty list when configs match., Should detect mismatched date_col., Should detect mismatched partition_columns., Should treat None and empty list as equivalent for list fields., Should handle sort_columns default to [date_col]., Should report all mismatches., TestCheckConfigConsistency (+7 more)

### Community 66 - "NoOpCleaner"
Cohesion: 0.29
Nodes (6): NoOpCleaner, A DataCleaner that does nothing - passes data through unchanged. Useful as a…, Return the relation unchanged., Tests for NoOpCleaner., NoOpCleaner should return relation unchanged., TestNoOpCleaner

### Community 67 - ".reset"
Cohesion: 0.15
Nodes (9): Reset the singleton instance (mainly for testing)., Tests for singleton behavior., Multiple calls to instance() should return same object., instance() should add caches to existing registry., reset() should clear the singleton., TestCacheRegistrySingleton, fixture, Reset the singleton registry before each test. (+1 more)

### Community 68 - "SnapshotMetadata"
Cohesion: 0.18
Nodes (10): Metadata for a DPD snapshot. Stored as a pickled file in `_meta_data/`…, Fill fields missing from older pickles and drop retired state., Load from pickle file., SnapshotMetadata, Test serialization roundtrip., Older metadata pickles should load without created_at., Tests for SnapshotMetadata., TestSnapshotMetadata (+2 more)

### Community 69 - "TestDatePartitions"
Cohesion: 0.18
Nodes (6): Tests for date_partitions()., Empty range returns empty list., Range spanning multiple months., Range spanning multiple years., Range with max_business_days splits partitions., TestDatePartitions

### Community 70 - "._load_metadata"
Cohesion: 0.07
Nodes (20): Schema, Create a DataSource from the stored yaml_config in metadata. This allows…, Create a DataCleaner from the stored yaml_config in metadata. Returns: A…, Get YAML transform settings from the stored metadata. Returns: Dict with…, Discover the current (most recent) snapshot suffix. Scans the _meta_data…, Discover the current suffix by listing GCS metadata blobs., Load metadata for a specific snapshot suffix. Args: suffix: Snapshot suffix to…, Load the current snapshot metadata. Returns: The SnapshotMetadata for the… (+12 more)

### Community 71 - "TestSyncCacheMain"
Cohesion: 0.14
Nodes (8): Tests for sync-cache CLI., Should fail without push/pull subcommand., Should fail with missing source., S3 sync should return error (not implemented)., Should fail with multiple mode options., Should handle empty cache gracefully., Push should create destination directory., TestSyncCacheMain

### Community 72 - "build_filter_expression"
Cohesion: 0.17
Nodes (10): build_filter_expression(), Build a PyArrow filter expression from a list of filter tuples. Args: filters:…, Tests for build_filter_expression()., Should build equality filter., Multiple filters should be AND-ed together., Should handle 'in' operator., Should handle 'not in' operator., not in' filter should exclude specified values when applied. (+2 more)

### Community 73 - "_run_import_npd"
Cohesion: 0.15
Nodes (16): _dpd_exists(), _generate_valid_import_suffix(), _load_yaml_mapping(), Any, Path, Validate and import a parquet source into an NPD snapshot., Validate a dataset name before using it as a cache subdirectory., Return True if a DPD with this name exists in the cache. (+8 more)

### Community 74 - "Path"
Cohesion: 0.06
Nodes (19): instrument_dpd(), fixture, Path, Tests for navigation directory creation in partition paths., Month partition should create YYYY/ navigation directory., Day partition should create YYYY/MM/ navigation directories., Year partition should NOT add extra navigation directories., Create a temporary cache directory. (+11 more)

### Community 75 - "ionbus_parquet_cache Architecture Guide"
Cohesion: 0.13
Nodes (14): Class Hierarchy, CLI Update Flow, File Structure, ionbus_parquet_cache Architecture Guide, Key Concepts, Key Data Flows, Lazy Evaluation, Metadata Storage (+6 more)

### Community 76 - "test_cache_registry_reconstructs_all_dpd_config_fields"
Cohesion: 0.20
Nodes (14): _assert_dpd_config_equal(), _publish_config_snapshot(), Assert all canonical DPD config fields match., Runtime metadata config with injected bucket columns should rebuild., update-cache discovery should preserve the canonical DPD config., CacheRegistry should preserve the canonical DPD config., DPDSource metadata fallback should use the canonical DPD config., Return a DPD with non-default values for every DPD config field. (+6 more)

### Community 77 - "pathlib"
Cohesion: 0.22
Nodes (9): ionbus_parquet_cache_rename_cache, ionbus_parquet_cache_snapshot_history, pathlib, pyarrow, Snapshot suffix utilities for ionbus_parquet_cache. Snapshot suffixes are…, Tests for DatedParquetDataset., Tests for rename_cache.py, Tests for sync_cache CLI tool. (+1 more)

### Community 78 - "YAML Configuration"
Cohesion: 0.33
Nodes (6): Basic example, Column descriptions, Configuration reference, Notes, With data transformations, YAML Configuration

### Community 79 - "_generate_cleanup_script"
Cohesion: 0.18
Nodes (8): _generate_cleanup_script(), Generate a shell script to delete the specified files., Tests for cleanup script filename base-36 suffix format., _generate_cleanup_script produces filename with base-36 suffix pattern., _generate_trim_delete_script produces filename with base-36 suffix pattern., _generate_trim_undo_script produces filename with base-36 suffix pattern., Verify suffix contains only 0-9, A-Z characters., TestCleanupScriptNaming

### Community 80 - "._discover_current_suffix"
Cohesion: 0.25
Nodes (5): Schema, Get the path to the current snapshot file or directory. Returns: Path (local)…, Load the schema from the current snapshot if needed., Build the PyArrow dataset for the current snapshot. Returns: A…, Discover the current (most recent) snapshot suffix. Scans the NPD directory for…

### Community 82 - "TestOrFilter"
Cohesion: 0.14
Nodes (8): Tests for or_filter function., Empty list returns None., List of None values returns None., Single expression is returned unchanged., Two expressions are ORed., None values are skipped., Multiple expressions with None mixed in., TestOrFilter

### Community 83 - "DatasetConfig"
Cohesion: 0.06
Nodes (22): Should raise ConfigurationError if class doesn't inherit DataSource., Should load DataSource from metadata with module:// location., Should load DataCleaner class from an importable module., Should create a DataCleaner instance from module:// config., Should raise ConfigurationError if cleaner class is missing., Should raise ConfigurationError if cleaner module is missing., Should raise ConfigurationError if class is not a DataCleaner., Cleaner class names should not fall back to built-ins. (+14 more)

### Community 84 - "get_current_suffix"
Cohesion: 0.33
Nodes (4): get_current_suffix(), Get the current (most recent) snapshot suffix from a list. The current snapshot…, Tests for get_current_suffix()., TestGetCurrentSuffix

### Community 85 - "DPD Config Round-Trip Refactor Plan"
Cohesion: 0.11
Nodes (16): Current Status, Definition of Done, DPD Config Round-Trip Refactor Plan, Fields That Stay Separate, Goal, Non-Goals, Out of Scope for the Core Refactor, Phase 0: Immediate Fixes and Adjacent Cleanup (+8 more)

### Community 86 - "LocalSubsetResult"
Cohesion: 0.15
Nodes (12): __getattr__(), Any, Lazily expose local subset APIs without preloading the CLI module., local_subset_main(), LocalSubsetResult, _log_results(), main(), Log per-dataset local subset results. (+4 more)

### Community 87 - "TestChunkExpander"
Cohesion: 0.15
Nodes (6): Tests for chunk_expander function-based expansion., chunk_expander function should expand each spec., chunk_expander can use partition info for dynamic expansion., chunk_expander should be applied after chunk_values., None chunk_expander should not expand specs., TestChunkExpander

### Community 88 - "build_update_plan"
Cohesion: 0.10
Nodes (15): None return must not raise ValidationError (the pre-fix behaviour)., Tests for build_update_plan()., Plan should have a snapshot suffix., Specs with same partition_values should be grouped., Each spec should get a temp_file_path assigned., Multiple specs in same group should have numbered temp files., Tests for execute_update()., Dry run should return suffix without writing files. (+7 more)

### Community 89 - "extract_suffix_from_filename"
Cohesion: 0.31
Nodes (4): extract_suffix_from_filename(), Extract the snapshot suffix from a filename. Handles patterns like: -…, Tests for extract_suffix_from_filename()., TestExtractSuffixFromFilename

### Community 90 - "Any"
Cohesion: 0.24
Nodes (10): dpd_config_for_metadata(), dpd_config_from_dataset(), dpd_config_from_mapping(), Any, Return canonical DPD config from the runtime DPD object., Return portable DPD config for snapshot metadata capture., Build the default captured YAML config for this DPD., Return captured YAML with watched snapshot-info fields resolved. (+2 more)

### Community 91 - "test_builtin_sources.py"
Cohesion: 0.20
Nodes (10): ionbus_parquet_cache_builtin_sources, parquet_source_dir(), fixture, Tests for built-in data sources., Create a temporary cache directory., Reset CacheRegistry before and after each test., Create a directory with test Parquet files., Create a single test Parquet file. (+2 more)

### Community 92 - "TestCacheRegistryGCSMetadataLoading"
Cohesion: 0.17
Nodes (7): Tests for CacheRegistry GCS metadata loading., Test that _get_dpd() correctly loads DPD metadata from GCS., Test that _get_dpd() ignores _trimmed metadata files when loading from GCS., Test that _get_dpd() returns None when dataset is not found in GCS., Test that _get_dpd() returns None when no metadata is found in GCS., Test that _get_dpd() correctly loads all configuration options from GCS…, TestCacheRegistryGCSMetadataLoading

### Community 93 - "TestComputePartitionValuesForRange"
Cohesion: 0.17
Nodes (7): Quarter partition should return correct values., Month partition should return correct values., Day partition should return one value per day., Tests for _compute_partition_values_for_range()., Single year range should return one partition value., Multi-year range should return multiple partition values., TestComputePartitionValuesForRange

### Community 94 - "TestAndFilter"
Cohesion: 0.17
Nodes (7): Tests for and_filter function., Empty list returns None., List of None values returns None., Single expression is returned unchanged., Two expressions are ANDed., None values are skipped., TestAndFilter

### Community 95 - "NonDatedParquetDataset"
Cohesion: 0.08
Nodes (24): NonDatedParquetDataset, Parquet dataset without date-based partitioning. NPDs store versioned snapshots…, Class and architecture changes, CLI and sync, Comparison with `core_utils/parquet_cache`, Data source and transformation, Reading and partitioning, Schema and versioning (+16 more)

### Community 96 - "TestDatePartitionValue"
Cohesion: 0.17
Nodes (7): Tests for date_partition_value()., Day partition returns ISO date., Week partition returns ISO week., Month partition returns month identifier., Quarter partition returns quarter identifier., Year partition returns year identifier., TestDatePartitionValue

### Community 97 - "InstrumentMockSource"
Cohesion: 0.17
Nodes (7): InstrumentMockSource, DataFrame, date, Return test data for the partition., Update with instruments filter should limit partitions., Mock source with instrument partitioning., Return test data for the partition.

### Community 98 - "TestArrowDateRange"
Cohesion: 0.25
Nodes (5): Tests for Arrow-native date range tracking helpers., Date range tracking should ignore nulls and return plain dates., All-null date columns should not update snapshot date bounds., Timestamp min/max values should be tracked as dates., TestArrowDateRange

### Community 99 - "bucketing.py"
Cohesion: 0.18
Nodes (11): all_bucket_strings(), bucket_instruments(), instrument_bucket(), Instrument hash-bucketing utilities for ionbus_parquet_cache. These functions…, Return the bucket string for a single instrument. Args: instrument: Instrument…, Return the sorted list of all bucket strings for a given bucket count. Args:…, Group instruments into hash buckets. Args: instruments: Instrument identifiers…, collections (+3 more)

### Community 100 - "Filtering Data"
Cohesion: 0.18
Nodes (11): Basic Filter Syntax, Combining Filters with AND, Combining Filters with OR, Complex Filters (AND + OR), Date Filtering, Examples, Filtering Data, Partition Pruning (+3 more)

### Community 101 - "ionbus_parquet_cache — ai agent reference"
Cohesion: 0.20
Nodes (10): configuration reference, environment variables, gcs support, ionbus_parquet_cache — ai agent reference, key fields, post-sync operations, testing patterns, things not to do (+2 more)

### Community 102 - "TestCreateCleanerFromMetadata"
Cohesion: 0.24
Nodes (7): Any, Tests for creating cleaners from stored metadata., Create a DPD with one metadata snapshot containing yaml_config., Should create cleaner from module:// metadata., Should return None when metadata has no cleaner configured., Should raise when cleaner name lacks a location., TestCreateCleanerFromMetadata

### Community 103 - "instrument_dpd"
Cohesion: 0.32
Nodes (8): instrument_dpd(), fixture, Path, Create a temporary cache directory., Create a simple DPD for testing., Create a DPD with instrument partitioning., simple_dpd(), temp_cache()

### Community 104 - "._load_snapshot_info"
Cohesion: 0.18
Nodes (6): Return stored snapshot info for a snapshot. Subclasses override this to read…, Validate column_descriptions is a dict[str, str]., Return annotations stored for a snapshot. Returns a copy of the annotations…, Return notes stored for a snapshot. Returns None when the snapshot has no notes…, Return column descriptions stored for a snapshot. Returns a copy of the…, reading snapshot info and provenance

### Community 105 - "TestDatedDatasetInit"
Cohesion: 0.20
Nodes (6): Tests for DatedParquetDataset initialization., Test basic initialization., Test initialization with all parameters., Invalid date_partition should raise ValueError., All DATE_PARTITIONS should be valid., TestDatedDatasetInit

### Community 106 - "TestDatePartitionRange"
Cohesion: 0.20
Nodes (6): Tests for date_partition_range()., Day partition covers single day., Month partition covers full month., Quarter partition covers 3 months., Year partition covers full year., TestDatePartitionRange

### Community 107 - "TestDedupTransforms"
Cohesion: 0.20
Nodes (4): Tests for dedup transforms in update pipeline., Dedup with keep='first' should keep first occurrence., Dedup with keep='last' should keep last occurrence., TestDedupTransforms

### Community 108 - "Level 2: Core Classes"
Cohesion: 0.27
Nodes (10): Level 2: Core Classes, Suggested Reading Order, gcs_download(), gcs_upload(), Path, Upload a local file to GCS., Download a GCS blob to a local path, creating parent dirs as needed., Return True if gcs_url should be downloaded (missing or size differs). (+2 more)

### Community 109 - "Snapshot Info and Provenance"
Cohesion: 0.20
Nodes (9): Return optional cache-local provenance for this snapshot. The default empty…, Documentation Follow-Up, NPD info file, NPD info sidecar, NPD Snapshot Provenance, Provenance, Snapshot Info and Provenance, Validation (+1 more)

### Community 110 - "._build_dataset_from_metadata"
Cohesion: 0.24
Nodes (6): Dataset, Expression, Build the PyArrow dataset for the current snapshot. Uses the file list and…, Build the PyArrow dataset for a specific snapshot. Args: suffix: The snapshot…, Build a PyArrow dataset from snapshot metadata. Args: metadata: The snapshot…, Build a partition expression from partition values. Args: partition_values:…

### Community 111 - "TestLoadAllConfigs"
Cohesion: 0.20
Nodes (6): Tests for load_all_configs()., Should load all configs from yaml/ directory., Empty yaml/ directory should return empty dict., Missing yaml/ directory should return empty dict., Duplicate dataset names should raise ConfigurationError., TestLoadAllConfigs

### Community 112 - "TestModeFlags"
Cohesion: 0.20
Nodes (6): Tests for --backfill and --restate flags., Should fail when both --backfill and --restate are specified., Should fail when --backfill is used with --end-date., Should fail when --restate is used without both dates., Should fail when --restate is used without start date., TestModeFlags

### Community 113 - "filter_utils.py"
Cohesion: 0.18
Nodes (17): Level 1: Foundation (Read First), and_filter(), or_filter(), pandas_filter_list_to_expression(), Expression, Filter utilities for PyArrow dataset expressions., Convert a single filter tuple to PyArrow expression., OR multiple filter expressions together. Args: filters: List of PyArrow dataset… (+9 more)

### Community 114 - "Reading Data"
Cohesion: 0.17
Nodes (11): Return the latest snapshot suffix available for a dataset. Args: name: Dataset…, Basic reading, Cache invalidation, Checking for updates, Filtering data, Reading Data, Reading from historical snapshots, Reading non-dated (reference) data (+3 more)

### Community 115 - "parse_snapshot_suffix"
Cohesion: 0.29
Nodes (6): parse_snapshot_suffix(), Parse a snapshot suffix back to Unix timestamp (seconds). Args: suffix:…, Tests for parse_snapshot_suffix()., Encoding then decoding should give back the original value., Invalid suffixes should raise ValueError., TestParseSnapshotSuffix

### Community 116 - "ionbus_parquet_cache"
Cohesion: 0.22
Nodes (9): Creating and updating datasets, Credentials and Secrets, Data Cleaning, Installation, ionbus_parquet_cache, Quick Start, Reading data, Table of Contents (+1 more)

### Community 117 - "TestMissingCacheDirectory"
Cohesion: 0.25
Nodes (5): Tests for missing cache directory error handling., Should fail when cache_dir from YAML doesn't exist., Should fail when YAML file doesn't exist., Should fail when default cache location doesn't exist., TestMissingCacheDirectory

### Community 118 - "TestDataCleanerWithDuckDB"
Cohesion: 0.22
Nodes (5): Test a cleaner that transforms data., Tests for DataCleaner with actual DuckDB relations., Test a cleaner that filters rows., TestDataCleanerWithDuckDB, __init__()

### Community 119 - "TestYamlTransformsInPipeline"
Cohesion: 0.22
Nodes (5): Tests for YAML transforms in update pipeline., Should rename columns via transforms dict., Should drop columns via transforms dict., Transforms should be applied before DataCleaner., TestYamlTransformsInPipeline

### Community 120 - "TestDryRunFlag"
Cohesion: 0.22
Nodes (6): LogCaptureFixture, Tests for --dry-run flag behavior., Dry run should not create any files., Dry run should not create any parquet files., Dry run with verbose should show what would happen., TestDryRunFlag

### Community 121 - "TestDateParsing"
Cohesion: 0.25
Nodes (5): Tests for date argument parsing., Should fail with invalid start date format., Should fail with invalid end date format., Should accept valid ISO format dates., TestDateParsing

### Community 122 - "Update lock"
Cohesion: 0.67
Nodes (3): Temp directory, Update lock, Update Operations

### Community 123 - "source_with_dpd"
Cohesion: 0.29
Nodes (8): Subset Spec Shape, dest_cache(), fixture, Create a source cache with test data., Create a destination cache directory., Create a source cache with a DPD containing test data., source_cache(), source_with_dpd()

### Community 124 - "Common Patterns"
Cohesion: 0.25
Nodes (8): Common Patterns, Detecting new data, Discovering available datasets, Polling for updates in a loop, Reading across multiple caches, Refreshing a single dataset, Refreshing all datasets, Setting up a daily update job

### Community 125 - "SnapshotLineage"
Cohesion: 0.28
Nodes (7): Lineage And Provenance, How a DPD snapshot was produced., SnapshotLineage, Tests for provenance sidecars and lineage history., Provenance sidecars are explicit reads and history follows lineage., A missing base snapshot should not erase known first_snapshot_id., TestDatedDatasetProvenanceAndHistory

### Community 126 - "TestDataCleanerInit"
Cohesion: 0.25
Nodes (4): Tests for DataCleaner initialization., Init should set dataset reference., Init should set kwargs as attributes., TestDataCleanerInit

### Community 127 - "TestSnapshotSuffixCollisionDetection"
Cohesion: 0.25
Nodes (5): Tests for snapshot suffix collision detection in _publish_snapshot., When current_suffix is None, no error should be raised., When new_suffix > current_suffix, no error should be raised., When new_suffix == current_suffix, SnapshotPublishError should be raised., TestSnapshotSuffixCollisionDetection

### Community 128 - "TestDatedDatasetRefresh"
Cohesion: 0.25
Nodes (5): Tests for refresh functionality., Refresh should clear cached metadata when new snapshot found., Refresh should preserve metadata when already on latest snapshot., summary() should have all keys even after refresh() clears _metadata., TestDatedDatasetRefresh

### Community 129 - "ionbus_parquet_cache_dated_dataset"
Cohesion: 0.13
Nodes (12): CacheRegistry - manage multiple cache locations with priority search. The…, ABC, DataCleaner abstract class - interface for custom data transformations.…, ionbus_parquet_cache_dated_dataset, ionbus_parquet_cache_non_dated_dataset, os, pandas, dpd() (+4 more)

### Community 130 - "DatasetType"
Cohesion: 0.29
Nodes (7): DatasetType, Enum for specifying dataset type in searches., Enum, _new_destination_dpd(), Return existing destination DPD or a new DPD with source layout., Create a destination DPD with the source layout., _resolve_destination_dpd()

### Community 132 - "key patterns and recommended usage"
Cohesion: 0.33
Nodes (6): cache refresh and invalidation, creating/updating datasets, key patterns and recommended usage, reading data, reading historical snapshots, two workflows with CacheRegistry

### Community 133 - "Writing a DataSource"
Cohesion: 0.29
Nodes (7): Built-in sources, Minimal example, Packaging DataSources in installed modules, Post-update bookkeeping, Snapshot provenance, With chunking for large datasets, Writing a DataSource

### Community 134 - "TestDataCleanerInterface"
Cohesion: 0.29
Nodes (4): Tests for DataCleaner interface requirements., Subclass must implement __call__., __call__ should receive the DuckDB relation., TestDataCleanerInterface

### Community 135 - ".read_data"
Cohesion: 0.33
Nodes (4): date, Read data into a pandas DataFrame, with optional instrument filter. When…, Read data into a Polars DataFrame, with optional instrument filter. See…, Build combined filters incorporating instrument bucket and row filters. Returns…

### Community 136 - "Excise Pandas From Update Writes"
Cohesion: 0.15
Nodes (12): 1. Chunk Sort Before Temp Write, 2. Backfill Date Filter, 3. Normal/Restate Update-Window Filter, 4. Final Combined Partition Sort, 5. Date Range Tracking, Code Paths To Change, Confirmed Behavior, Excise Pandas From Update Writes (+4 more)

### Community 137 - "gcs_join"
Cohesion: 0.29
Nodes (6): gcs_join(), gcs_pa_filesystem(), Return a PyArrow-compatible filesystem backed by gcsfs., Join GCS path segments., Dataset, Build the PyArrow dataset for a specific snapshot. Args: suffix: The snapshot…

### Community 138 - "__init__.py"
Cohesion: 0.29
Nodes (5): ionbus_parquet_cache: Parquet dataset management with snapshot versioning. This…, ionbus_parquet_cache_filter_utils, ionbus_parquet_cache_snapshot, ionbus_parquet_cache_version, Tests for snapshot.py - base-36 timestamp utilities.

### Community 139 - "test_dpd_config_contract.py"
Cohesion: 0.12
Nodes (11): ionbus_parquet_cache_cache_registry, ionbus_parquet_cache_cleanup_cache, ionbus_parquet_cache_import_npd, ionbus_parquet_cache_sync_cache, ionbus_parquet_cache_update_datasets, Tests for size formatting., TestFormatSize, Tests for the canonical DPD configuration contract. (+3 more)

### Community 140 - "TestDatedDatasetNoSnapshot"
Cohesion: 0.33
Nodes (4): Tests for DatedParquetDataset with no snapshot., No snapshots should return None., Accessing dataset with no snapshot should raise., TestDatedDatasetNoSnapshot

### Community 141 - ".pyarrow_dataset"
Cohesion: 0.38
Nodes (4): Dataset, Build the PyArrow dataset for the current snapshot. Returns: A…, Build the PyArrow dataset for a specific snapshot. Args: suffix: The snapshot…, Return the PyArrow Dataset for a snapshot. The unfiltered dataset is cached and…

### Community 142 - "WriteGroup"
Cohesion: 0.40
Nodes (5): Tests for WriteGroup dataclass., Should create a WriteGroup with partition values., TestWriteGroup, A group of PartitionSpecs that will be consolidated into one partition file.…, WriteGroup

### Community 143 - "gcs_open"
Cohesion: 0.33
Nodes (4): gcs_open(), Open a GCS blob as a file-like object., Return an optional provenance reference for a snapshot., Load the optional external provenance sidecar for a snapshot. Returns an empty…

### Community 144 - "._discover_current_suffix"
Cohesion: 0.33
Nodes (3): Invalidate cached read state (dataset and schema)., Invalidate cached dataset and load the latest snapshot. This method checks for…, Discover the current (most recent) snapshot suffix. Returns: The…

### Community 145 - "TestCacheRegistryDiscovery"
Cohesion: 0.33
Nodes (4): Tests for dataset discovery., Should discover DPDs by _meta_data directory., Should discover NPDs in non-dated directory., TestCacheRegistryDiscovery

### Community 147 - "Updating Data"
Cohesion: 0.40
Nodes (5): Backfill (add historical data), Creating a new dataset (from YAML), Restate (fix bad data), Routine updates (from metadata), Updating Data

### Community 148 - "Dataset Types"
Cohesion: 0.40
Nodes (5): Dataset Types, DatedParquetDataset (DPD), NonDatedParquetDataset (NPD), Search order and naming conventions, Specifying dataset type

### Community 149 - "TestCacheRegistryReadData"
Cohesion: 0.33
Nodes (4): Tests for reading data., Should read NPD data., Reading nonexistent dataset should raise., TestCacheRegistryReadData

### Community 150 - ".dpd_with_data"
Cohesion: 0.40
Nodes (4): fixture, Create a DPD with some test data., Create a temporary cache directory., temp_cache()

### Community 152 - "TestCacheRegistrySearchOrder"
Cohesion: 0.33
Nodes (4): Tests for cache search order., First cache with dataset should be used., Should fall back to second cache if first doesn't have dataset., TestCacheRegistrySearchOrder

### Community 153 - ".test_discover_datasets_ignores_trimmed_metadata"
Cohesion: 0.50
Nodes (3): Tests for _trimmed file filtering in discovery functions., _discover_datasets_from_disk should ignore _trimmed.pkl.gz files., TestTrimmedFileFiltering

### Community 154 - "TestDataSourceError"
Cohesion: 0.33
Nodes (4): Error with source class and partition info., Tests for DataSourceError., Basic error with just message., TestDataSourceError

### Community 155 - "Acceptance Criteria (MVP)"
Cohesion: 0.40
Nodes (5): Acceptance Criteria (MVP), Read path, Schema evolution, Snapshot/cleanup/sync, Update path

### Community 156 - "ProvenanceMockSource"
Cohesion: 0.40
Nodes (3): ProvenanceMockSource, Mock source that returns snapshot provenance., Non-empty provenance dict should be stored outside metadata.

### Community 157 - "TestDatePartitionsConstant"
Cohesion: 0.50
Nodes (3): Tests for DATE_PARTITIONS constant., All expected partition types should be present., TestDatePartitionsConstant

### Community 158 - ".from_path"
Cohesion: 0.50
Nodes (3): Create FileMetadata from a file path., cleanup-cache trim should not reopen DPDs with default config., test_cleanup_trim_reconstructs_bucketed_dpd_from_metadata()

### Community 159 - "TestBuiltinSourcesWithYamlConfig"
Cohesion: 0.50
Nodes (3): Tests for built-in sources loaded via YAML config., Should load HiveParquetSource via YAML config., TestBuiltinSourcesWithYamlConfig

### Community 160 - "_add_sync_options"
Cohesion: 0.67
Nodes (3): ArgumentParser, _add_sync_options(), Add common sync options to a parser.

### Community 161 - ".test_undo_script_deletes_new_metadata"
Cohesion: 0.50
Nodes (3): Tests for trim undo script generation., Undo script should explicitly delete new metadata created by trim., TestTrimUndoScript

### Community 162 - "_get_filter_operator"
Cohesion: 0.67
Nodes (3): _get_filter_operator(), Any, Check if obj is a valid filter tuple and return operator.

### Community 164 - "Using Multiple Caches"
Cohesion: 0.67
Nodes (3): Auto-loading caches from an environment variable, GCS caches, Using Multiple Caches

### Community 168 - "TestNonDatedDatasetSummary"
Cohesion: 0.50
Nodes (3): Tests for summary functionality., Test summary returns expected info., TestNonDatedDatasetSummary

## Knowledge Gaps
- **153 isolated node(s):** `Basic Filter Syntax`, `Combining Filters with AND`, `Combining Filters with OR`, `Complex Filters (AND + OR)`, `Date Filtering` (+148 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 1499 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **14 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `DatedParquetDataset` connect `DatedParquetDataset` to `TestDatedDatasetRefresh`, `DPDSource`, `DatasetType`, `CacheRegistry`, `.instance`, `Path`, `sync_cache_main`, `.read_data`, `ionbus_parquet_cache_dated_dataset`, `Path`, `SnapshotNotFoundError`, `TestDatedDatasetNoSnapshot`, `ConfigurationError`, `test_dpd_config_contract.py`, `dpd_from_metadata_config`, `ValidationError`, `cleanup_cache.py`, `.invalidate_read_cache`, `.dpd_with_data`, `generate_snapshot_suffix`, `local_subset`, `local_subset.py`, `SimpleTestSource`, `.from_path`, `publish_subset_table`, `Path`, `dated_dataset.py`, `compute_update_window`, `TestPostSyncFunctions`, `ProvenanceMockSource`, `MockDataSource`, `PartitionSpec`, `DataCleaner`, `_process_work_item`, `test_cache_registry.py`, `ParquetDataset`, `_assert_current_snapshot_column_type`, `.import_snapshot`, `FileMetadata`, `SnapshotProvenanceRef`, `_discover_datasets_from_disk`, `InvalidProvenanceMockSource`, `.get_dataset`, `._load_metadata`, `Path`, `test_cache_registry_reconstructs_all_dpd_config_fields`, `DatasetConfig`, `DPD Config Round-Trip Refactor Plan`, `TestChunkExpander`, `build_update_plan`, `Any`, `NonDatedParquetDataset`, `InstrumentMockSource`, `TestCreateCleanerFromMetadata`, `instrument_dpd`, `TestDatedDatasetInit`, `TestDedupTransforms`, `Level 2: Core Classes`, `._build_dataset_from_metadata`, `TestYamlTransformsInPipeline`, `source_with_dpd`, `SnapshotLineage`, `TestSnapshotSuffixCollisionDetection`?**
  _High betweenness centrality (0.373) - this node is a cross-community bridge._
- **Why does `NonDatedParquetDataset` connect `NonDatedParquetDataset` to `sync_cache_main`, `.instance`, `CacheRegistry`, `Path`, `gcs_join`, `import_npd_main`, `SnapshotNotFoundError`, `Path`, `ValidationError`, `cleanup_cache.py`, `TestCacheRegistrySearchOrder`, `DatedParquetDataset`, `Acceptance Criteria (MVP)`, `dated_dataset.py`, `cleanup_cache_main`, `TestNonDatedDatasetSummary`, `DataCleaner`, `test_cache_registry.py`, `ParquetDataset`, `.import_snapshot`, `FileMetadata`, `SnapshotProvenanceRef`, `.get_dataset`, `_run_import_npd`, `._discover_current_suffix`, `Level 2: Core Classes`?**
  _High betweenness centrality (0.084) - this node is a cross-community bridge._
- **Why does `DataSource` connect `PartitionSpec` to `DPDSource`, `InstrumentMockSource`, `compute_update_window`, `Writing a DataSource`, `._load_metadata`, `Path`, `MockDataSource`, `TestDedupTransforms`, `DataCleaner`, `Snapshot Info and Provenance`, `ConfigurationError`, `test_update_pipeline.py`, `update_pipeline.py`, `ValidationError`, `_resolve_cleaner_class`, `DatedParquetDataset`, `_discover_datasets_from_disk`, `SimpleTestSource`?**
  _High betweenness centrality (0.078) - this node is a cross-community bridge._
- **Are the 171 inferred relationships involving `DatedParquetDataset` (e.g. with `Level 2: Core Classes` and `DPDSource`) actually correct?**
  _`DatedParquetDataset` has 171 INFERRED edges - model-reasoned connections that need verification._
- **Are the 78 inferred relationships involving `NonDatedParquetDataset` (e.g. with `Level 2: Core Classes` and `CacheRegistry`) actually correct?**
  _`NonDatedParquetDataset` has 78 INFERRED edges - model-reasoned connections that need verification._
- **Are the 74 inferred relationships involving `ValidationError` (e.g. with `BucketedDataSource` and `.get_partitions()`) actually correct?**
  _`ValidationError` has 74 INFERRED edges - model-reasoned connections that need verification._
- **Are the 52 inferred relationships involving `PartitionSpec` (e.g. with `Level 1: Foundation (Read First)` and `DPDSource`) actually correct?**
  _`PartitionSpec` has 52 INFERRED edges - model-reasoned connections that need verification._