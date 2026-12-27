# Graph Report - ionbus_parquet_cache  (2026-12-27)

## Corpus Check
- The graph covers 134 of 136 tracked files outside `graphify-out/`. Graphify skipped `.gitignore` and `integration_tests/run_all.bat` because it did not recognize their file types.
- The 59 curated links include 36 documentation references, 14 integration script and configuration links, 8 CLI handler references and the README banner. Review them when headings, command handlers or examples change.

## Summary
- 4262 nodes · 8347 edges · 277 communities (132 shown, 145 thin omitted)
- Extraction: 87% EXTRACTED · 13% INFERRED · 0% AMBIGUOUS · INFERRED: 1085 edges (avg confidence: 0.94)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `5b017024`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- Legacy sync tests
- TestDPDSourceCacheRegistry
- Cache registry tests
- CacheRegistry
- Non-dated dataset tests
- Instrument bucketing tests
- rename_cache
- sync_function_runner.py
- test_yaml_create_datasets.py
- ParquetDataset
- CLI tests
- ParquetCacheError
- YAML configuration tests
- HiveParquetSource
- Arrow reads and migration tests
- cleanup_cache.py
- Federated Parquet caches
- TestSyncPushPull
- gcs_utils.py
- test_dpd_config_contract.py
- test_local_snapshots.py
- TestPandasFilterListToExpression
- IonBus CLI commands
- TestApplyYamlTransforms
- TestDatasetConfig
- DatedParquetDataset
- test_snapshot.py
- _collect_gcs_sync_blobs
- local_subset
- local_subset.py
- SimpleTestSource
- TestPostSyncFunctions
- publish_subset_table
- Dated dataset tests
- Paths and partitions
- ValidationError
- TestPartitionSpec
- sync_cache.py
- MockDataSource
- pytest
- TestCleanupCacheMain
- sys
- PartitionSpec
- build_dataset_filter
- DataCleaner
- TestShouldCopyFile
- TestCreateCacheMain
- test_local_sync.py
- Local Subsetting Of Remote Datasets
- TestCacheRegistryDataSummary
- TestValidateSchema
- `ParquetDataset` (base class)
- DateRange
- TestDatePartitionColumnName
- _assert_current_snapshot_column_type
- _LegacyNonDatedParquetDataset
- TestRefreshAll
- test_local_restore.py
- TestUpdateCacheMain
- BucketedInstrumentSource
- TestExecuteUpdate
- _LegacyCacheRegistry
- ConfigurationError
- TestConvertToArrow
- TestCheckConfigConsistency
- .npd_dir
- TestCacheRegistrySingleton
- .from_pickle
- TestDatePartitions
- _LegacyDatedParquetDataset
- TestSyncCacheMain
- build_filter_expression
- LocalSnapshots
- TestNoneFromGetData
- ionbus_parquet_cache Architecture Guide
- Local cache sync
- Layout guards and compatibility tests
- test_federated_catalog.py
- TestCleanupScriptNaming
- Parquet snapshot manifests
- TestBackfillValidation
- TestOrFilter
- TestInstalledModuleDataSource
- Site catalog validation
- DPD Config Round-Trip Refactor Plan
- test_object_push.py
- TestChunkExpander
- TestBuildUpdatePlan
- test_update_pipeline.py
- Any
- test_builtin_sources.py
- .instance
- TestComputePartitionValuesForRange
- TestAndFilter
- NonDatedParquetDataset
- TestDatePartitionValue
- InstrumentMockSource
- TestArrowDateRange
- bucketing.py
- Filtering Data
- .update
- TestCreateCleanerFromMetadata
- instrument_dpd
- .is_update_available
- TestDatedDatasetInit
- TestDatePartitionRange
- TestDedupTransforms
- Trusted 1.x conversion
- Snapshot Info and Provenance
- TestLoadAllConfigs
- TestModeFlags
- filter_utils.py
- Reading Data
- BucketedDataSource
- IonBus Parquet Cache
- TestMissingCacheDirectory
- TestDataCleanerWithDuckDB
- TestYamlTransformsInPipeline
- TestDryRunFlag
- TestDateParsing
- Level 1: Foundation (Read First)
- source_cache
- Common Patterns
- FileMetadata
- TestDataCleanerInit
- TestSnapshotSuffixCollisionDetection
- TestDatedDatasetRefresh
- TestLockPath
- HTTP snapshots and error handling
- README.md
- test_yaml_config.py
- Writing a DataSource
- TestDataCleanerInterface
- Excise Pandas From Update Writes
- test_cleanup_retention.py
- Object uploads and migration checks
- TestFormatSize
- TestDatedDatasetNoSnapshot
- _ManifestDataset
- UpdatePlan
- SnapshotReader
- TestCacheRegistryDiscovery
- ._write_provenance_sidecar
- .data_summary
- Dataset Types
- TestCacheRegistryReadData
- .dpd_with_data
- benchmark_snapshots.py
- TestCacheRegistrySearchOrder
- .test_discover_datasets_ignores_trimmed_metadata
- DataSourceError
- test_v2_datasets.py
- Catalog storage and locking
- TestDatePartitionsConstant
- test_local_cleanup.py
- snapshot_json.py
- _run_sync_push_gcs
- TestTrimUndoScript
- SyncFunctionConfig
- S3 and GCS snapshots
- snapshot.py
- _run_post_sync_if_requested
- run_all.sh script
- TestSyncCacheMain
- TestNonDatedDatasetSummary
- test_v2_yaml_updates.py
- HTTP object access
- Integration Tests Plan
- SyncError
- MockBucketedDataSource
- ionbus-parquet-cache
- test_local_import_repair.py
- update_pipeline.py
- SnapshotPublishError
- TestCacheRegistryDiscoverAll
- .meta_dir
- Federated catalog search
- Site catalog publication
- YAML dataset creation tests
- SnapshotMetadata
- Local cache reference
- duckdb
- md.equity_minute
- test_publish_catalog.py
- local_cleanup.py
- TestChunkValues
- _arrow_temporal_scalar
- TestDatedDatasetWithSnapshot
- TestNonDatedDatasetGCSSnapshotPathResolution
- 02_initial_load.sh
- re
- md.equity_daily
- md.equity_minute
- md.futures_daily
- `cleanup-cache`
- rename_cache
- TestBuiltinSourcesChunkValues
- TestCacheRegistryLoadedState
- TestDiscoverSnapshots
- TestNonDatedDatasetRead
- TestGcsBlobSelection
- TestPartitionColumnStripping
- TestPerChunkSorting
- TestErrorHandlingInvalidYaml
- md.equity_daily
- md.futures_daily
- local_subset_main
- Non-dated snapshot tests
- 03_incremental_update.sh
- Hosted Caches
- generate_snapshot_suffix
- legacy_pickle_reads
- TestHiveParquetSourceInit
- TestDPDSourceInit
- TestFindOrphansScriptGeneration
- TestCreateSourceFromMetadata
- TestNonDatedDatasetRefresh
- TestSnapshotSuffixCollisionDetection
- TestRenameValidation
- TestRename
- TestCreateDatasetsFromYaml
- Snapshot metadata benchmark
- Catalog alias registration
- 2. Fake Equity Data (Generated)
- _run_create_from_yaml
- `CacheRegistry`
- Site refresh
- Code Paths To Change
- Quick Start
- TestHiveParquetSourceGetData
- test_preflight_collects_all_errors_before_copy
- TestDatedDatasetProvenanceAndHistory
- TestDatedDatasetPublish
- TestConfigurationError
- TestSchemaMismatchError
- TestSnapshotNotFoundError
- TestIncrementalUpdateWithExistingCache
- TestGetDatasetConfig
- TestDatasetFiltering
- TestCacheDirResolution
- TestPreserveConfig
- _run_sync_push
- IonBus Parquet Cache
- TestBackfillRestateValidation
- TestSyncError
- TestNonDatedDatasetBasic
- ._get_dpd
- TestDPDSourceIntegration
- TestCacheRegistryTrimmedFiles
- test_catalog_publication_failure_and_retry
- TestAllSnapshots
- TestSyncPull
- .test_data_files_match_metadata_suffix
- TestWriteGroup
- TestUpdatePlan
- Local catalog path
- .get_latest_snapshot
- Snapshot metadata format
- Hosted snapshot pulls
- TestComputeUpdateWindow
- Comparison with `core_utils/parquet_cache`
- Snapshot restoration
- Key Concepts
- Future work
- local_only

## God Nodes (most connected - your core abstractions)
1. `DatedParquetDataset` - 233 edges
2. `ValidationError` - 170 edges
3. `PartitionSpec` - 76 edges
4. `DataSource` - 67 edges
5. `SyncError` - 62 edges
6. `_LegacyDatedParquetDataset` - 61 edges
7. `CacheRegistry` - 59 edges
8. `ParquetDataset` - 54 edges
9. `ConfigurationError` - 52 edges
10. `LocalSnapshots` - 45 edges

## Surprising Connections (you probably didn't know these)
- `Create and update dated datasets from trusted configuration` --references--> `DPDSource`  [INFERRED]
  docs/design/local_reference.md → builtin_sources.py
- `Definition of Done` --references--> `DatedParquetDataset`  [INFERRED]
  docs/design/DPD_Config_Round_Trip_Refactor_Plan.md → dated_dataset.py
- `Fields That Stay Separate` --references--> `DatedParquetDataset`  [INFERRED]
  docs/design/DPD_Config_Round_Trip_Refactor_Plan.md → dated_dataset.py
- `Non-Goals` --references--> `DatedParquetDataset`  [INFERRED]
  docs/design/DPD_Config_Round_Trip_Refactor_Plan.md → dated_dataset.py
- `Repeat a transfer with different local names` --references--> `source_cache()`  [INFERRED]
  docs/design/local_reference.md → tests/test_sync_cache.py

## Import Cycles
- None detected.

## Communities (277 total, 145 thin omitted)

### Community 3 - "CacheRegistry"
Cohesion: 0.08
Nodes (6): CacheRegistry, check_client(), test_gcs_credentials_and_validation(), test_registry_rejects_invalid_options(), test_native_s3_without_listing(), _run_update()

### Community 4 - "Non-dated dataset tests"
Cohesion: 0.18
Nodes (3): sample_df(), sample_hive_dir(), sample_parquet()

### Community 5 - "Instrument bucketing tests"
Cohesion: 0.09
Nodes (7): bucketed_dpd(), temp_cache(), TestBucketedDataSource, TestFullIntegration, TestPartialInstrumentUpdateGuard, TestReadDataInstrumentsWithoutBucketing, TestValidationErrors

### Community 6 - "rename_cache"
Cohesion: 0.16
Nodes (4): _create_fake_dataset(), TestDryRun, TestRenameSuccess, TestTrimmedSnapshotsIgnored

### Community 7 - "sync_function_runner.py"
Cohesion: 0.15
Nodes (8): _load_builtin_sync_function(), _load_object_from_file(), _load_object_from_module(), load_sync_function(), _load_sync_function_object(), parse_sync_function_spec(), _resolve_path(), _validate_signature()

### Community 8 - "test_yaml_create_datasets.py"
Cohesion: 0.21
Nodes (4): multi_dataset_yaml(), sample_source_file(), sample_yaml(), temp_cache()

### Community 10 - "CLI tests"
Cohesion: 0.09
Nodes (3): configured_cache(), temp_cache(), TestImportNpdMain

### Community 11 - "ParquetCacheError"
Cohesion: 0.14
Nodes (4): ParquetCacheError, SchemaMismatchError, SnapshotError, TestExceptionHierarchy

### Community 13 - "HiveParquetSource"
Cohesion: 0.07
Nodes (8): DPDSource, HiveParquetSource, Built-in Data Sources, DPD `_meta_data/` directory, `DPDSource`, Example layout, `HiveParquetSource`, Partition Structure on Disk

### Community 14 - "Arrow reads and migration tests"
Cohesion: 0.06
Nodes (22): build_reference_cache(), _save(), create(), Prices, rollback(), rows(), verify(), date_partitions() (+14 more)

### Community 15 - "cleanup_cache.py"
Cohesion: 0.13
Nodes (11): cleanup_cache_main(), _discover_dpd_snapshots(), _discover_npd_snapshots(), _expected_npd_sidecars(), _find_orphaned_files(), _generate_cleanup_script(), _generate_trim_delete_script(), _generate_trim_undo_script() (+3 more)

### Community 16 - "Federated Parquet caches"
Cohesion: 0.07
Nodes (27): Acceptance tests, After 2.0 — 1.8.3.0 compatibility patch, Authentication, Client choices, Converting a trusted 1.x cache, Expected delivery and actual coverage, Federated Parquet caches, Hosted test environments (+19 more)

### Community 18 - "gcs_utils.py"
Cohesion: 0.11
Nodes (15): Level 2: Core Classes, gcs_download(), gcs_exists(), gcs_find(), gcs_info(), gcs_ls(), gcs_open(), gcs_pa_filesystem() (+7 more)

### Community 19 - "test_dpd_config_contract.py"
Cohesion: 0.09
Nodes (17): _assert_dpd_config_equal(), _rich_dataset_config(), _rich_dpd(), test_absolute_lock_dir_round_trips_as_absolute_config(), test_cache_registry_reconstructs_all_dpd_config_fields(), test_dataset_config_round_trips_all_dpd_fields(), test_default_yaml_config_uses_canonical_dpd_fields(), test_dpd_from_config_reconstructs_runtime_metadata_config() (+9 more)

### Community 20 - "test_local_snapshots.py"
Cohesion: 0.14
Nodes (16): daily(), store(), test_date_rejects_loss(), test_failure_before_manifest(), test_interrupted_publish_and_recovery(), test_invalid_json(), test_invalid_path(), test_missing_and_damaged_files_prevent_repair() (+8 more)

### Community 22 - "IonBus CLI commands"
Cohesion: 0.05
Nodes (32): main(), main(), _dpd_exists(), _generate_valid_import_suffix(), import_npd_main(), _load_yaml_mapping(), main(), _run_import_npd() (+24 more)

### Community 25 - "DatedParquetDataset"
Cohesion: 0.07
Nodes (9): DatedParquetDataset, UpdateLockedError, TestDataSourceChunking, TestDataSourceInit, TestDataSourcePrepare, TestAcquireLock, TestClearUpdateLock, TestReleaseLock (+1 more)

### Community 26 - "test_snapshot.py"
Cohesion: 0.05
Nodes (5): TestExtractSuffixFromFilename, TestGenerateSnapshotSuffix, TestGetCurrentSuffix, TestIsValidSuffix, TestParseSnapshotSuffix

### Community 27 - "_collect_gcs_sync_blobs"
Cohesion: 0.15
Nodes (8): _collect_gcs_sync_blobs(), _dataset_name_from_rel(), _gcs_rel_snapshot_info(), _is_expected_gcs_dpd_provenance_rel(), _is_expected_gcs_npd_sidecar_rel(), _is_gcs_npd_sidecar_rel(), _rel_parts(), _select_snapshot_suffixes()

### Community 28 - "local_subset"
Cohesion: 0.14
Nodes (12): _get_dest_dpd(), _publish_source_snapshot(), _sample_rows(), test_bucketed_source_subset_writes_bucketed_destination(), test_instruments_file_contents_affect_spec_hash(), test_local_subset_cli_returns_nonzero_on_partial_failure(), test_local_subset_dry_run_writes_nothing_and_counts(), test_local_subset_publishes_filtered_dpd_snapshot() (+4 more)

### Community 29 - "local_subset.py"
Cohesion: 0.07
Nodes (24): _canonical_effective_spec(), hash_jsonable(), jsonable(), _latest_local_subset_provenance(), load_subset_spec(), local_subset(), _new_destination_dpd(), _normalize_instrument_list() (+16 more)

### Community 30 - "SimpleTestSource"
Cohesion: 0.05
Nodes (7): InstrumentTestSource, SimpleTestSource, TestBuildPartitionsHelper, TestDataSourceAvailableDates, TestDataSourceGetData, TestDataSourceGetPartitionColumnValues, TestDataSourceGetPartitions

### Community 31 - "TestPostSyncFunctions"
Cohesion: 0.08
Nodes (3): TestPostSyncFunctions, _write_sync_hooks(), _write_yaml_sync_config()

### Community 32 - "publish_subset_table"
Cohesion: 0.10
Nodes (14): _build_filters(), _count_rows(), DatasetWork, _drop_partition_columns(), _lineage_for_subset(), _partition_table(), _partition_values_by_column(), _process_work_item() (+6 more)

### Community 35 - "ValidationError"
Cohesion: 0.08
Nodes (22): ValidationError, Breaking change detection, Bucket hash formula, Directory layout example, Instrument Hash Bucketing, `instruments` parameter on `read_data()` / `read_data_pl()`, New DatedParquetDataset fields, Overview (+14 more)

### Community 37 - "sync_cache.py"
Cohesion: 0.12
Nodes (12): _apply_rename(), _collect_local_sync_files(), _collect_selected_local_snapshots(), _local_dpd_snapshot_files(), _local_npd_snapshot_files(), _local_sync_pairs_from_selected(), _select_local_snapshots(), _selected_local_sync_pairs() (+4 more)

### Community 38 - "MockDataSource"
Cohesion: 0.07
Nodes (4): MockDataSource, TestDateStrClamping, TestDPDUpdate, TestNavigationDirectories

### Community 39 - "pytest"
Cohesion: 0.09
Nodes (3): TestBucketAssignment, test_help(), test_invalid_command()

### Community 41 - "sys"
Cohesion: 0.16
Nodes (9): check_dataset_exists(), check_incremental_update(), check_initial_load(), check_restate(), corrupt_data(), get_cache_dir(), get_date_range(), get_row_count() (+1 more)

### Community 42 - "PartitionSpec"
Cohesion: 0.07
Nodes (12): `available_dates()`, `build_partitions(...)` helper, `DataSource` abstract class, `date_partitions(...)` (static method), `get_data(...)`, `get_partition_column_values(...)` (optional override), `get_partitions()`, Implementing a `DataSource` (+4 more)

### Community 44 - "DataCleaner"
Cohesion: 0.08
Nodes (30): DataCleaner, DataSource, Cache Directory Layout, Chunked DataSource Example, Chunked Partition Processing, CLI Tools, Core Classes, Credentials and Secrets (+22 more)

### Community 47 - "test_local_sync.py"
Cohesion: 0.08
Nodes (27): _files(), source(), test_corrupt_data_and_overlapping_roots(), test_daily_sync_only_hashes_new_files(), test_delete_after_publication(), test_delete_preflights_all_history(), test_delete_rejects_incomplete_listing(), test_delete_requires_complete_history_and_grace() (+19 more)

### Community 48 - "Local Subsetting Of Remote Datasets"
Cohesion: 0.11
Nodes (18): CLI, Column Projection, Effective Spec Hash, Failure And Safety, Filtering, Local Subsetting Of Remote Datasets, Non-Goals, Open Questions (+10 more)

### Community 52 - "DateRange"
Cohesion: 0.40
Nodes (3): DateRange, _lineage_date_ranges(), _make_date_range()

### Community 54 - "_assert_current_snapshot_column_type"
Cohesion: 0.13
Nodes (3): _assert_current_snapshot_column_type(), _current_snapshot_parquet_files(), TestArrowNativeWritePath

### Community 57 - "test_local_restore.py"
Cohesion: 0.05
Nodes (13): test_native_gcs(), files(), prices(), test_corrupt_restore_input(), test_expired_undo_source(), test_noop_empty_and_duplicate_id(), test_preview_cli(), test_reference_restore_commands_with_real_clock() (+5 more)

### Community 59 - "BucketedInstrumentSource"
Cohesion: 0.11
Nodes (3): BucketedInstrumentSource, temp_cache(), TestUpdateCacheReconstruction

### Community 60 - "TestExecuteUpdate"
Cohesion: 0.11
Nodes (3): InvalidProvenanceMockSource, ProvenanceMockSource, TestExecuteUpdate

### Community 62 - "ConfigurationError"
Cohesion: 0.08
Nodes (15): Level 4: Configuration & CLI, ConfigurationError, apply_yaml_transforms(), DatasetConfig, get_dataset_config(), load_all_configs(), _load_builtin_source(), _load_class_from_file() (+7 more)

### Community 68 - ".from_pickle"
Cohesion: 0.22
Nodes (4): TestSnapshotMetadata, test_only_conversion_reads_legacy_snapshots(), check_blocked(), forbidden()

### Community 73 - "LocalSnapshots"
Cohesion: 0.10
Nodes (8): Low-level storage, _local_root(), LocalSnapshots, staged_file(), _store(), _update_store(), store(), test_pointer_failure_preserves_published_inventory()

### Community 75 - "ionbus_parquet_cache Architecture Guide"
Cohesion: 0.18
Nodes (10): Class Hierarchy, CLI Update Flow, File Structure, ionbus_parquet_cache Architecture Guide, Key Data Flows, Package Overview, Quick Reference, Reading Data (+2 more)

### Community 76 - "Local cache sync"
Cohesion: 0.12
Nodes (20): _check_file(), _check_replacements(), _check_write_paths(), _Copy, _exists(), _finish(), load_sync_config(), main() (+12 more)

### Community 77 - "Layout guards and compatibility tests"
Cohesion: 0.06
Nodes (8): reset_registry(), _contents(), test_gcs_layout_guard(), test_legacy_cleanup_rejects_non_dated_id_only_manifest(), test_legacy_commands_never_modify_v2(), test_legacy_writer_stops_before_lock_and_source(), test_mixed_layout_reports_recovery(), test_shared_permissions_update_pull_and_conversion()

### Community 78 - "test_federated_catalog.py"
Cohesion: 0.08
Nodes (24): clean_env(), export(), test_ambiguous_generated_alias(), test_automatic_alias_tracks_listing_changes(), test_automatic_hosted_alias(), test_cli(), test_env_registry_and_alias_override(), test_failed_refresh_and_removal() (+16 more)

### Community 80 - "Parquet snapshot manifests"
Cohesion: 0.12
Nodes (15): _check_keys(), _check_reference(), _day(), file_reference(), _inventory_schema(), local_path(), Manifest, relative_path() (+7 more)

### Community 84 - "Site catalog validation"
Cohesion: 0.13
Nodes (5): _check_keys(), _check_rows(), _check_uri(), publish_catalog(), read_catalog()

### Community 85 - "DPD Config Round-Trip Refactor Plan"
Cohesion: 0.10
Nodes (14): Current Status, Definition of Done, DPD Config Round-Trip Refactor Plan, Fields That Stay Separate, Goal, Non-Goals, Out of Scope for the Core Refactor, Phase 0: Immediate Fixes and Adjacent Cleanup (+6 more)

### Community 86 - "test_object_push.py"
Cohesion: 0.07
Nodes (17): bucket(), test_cli_config(), test_failed_cleanup_does_not_mask_upload_error(), test_push_interrupted_and_retry(), fail(), test_push_legacy(), test_push_options(), test_push_preflight_conflict_and_verify() (+9 more)

### Community 89 - "test_update_pipeline.py"
Cohesion: 0.12
Nodes (14): instrument_dpd(), replacement_ids(), ReplacementSource, simple_dpd(), temp_cache(), test_daily_backfill_keeps_existing_days(), test_daily_restate_keeps_other_instruments(), test_expanded_chunks_overlap_on_inclusive_boundary() (+6 more)

### Community 90 - "Any"
Cohesion: 0.11
Nodes (8): dpd_config_for_metadata(), dpd_config_from_dataset(), dpd_config_from_mapping(), dpd_from_config(), _dpd_from_config(), dpd_from_metadata_config(), _resolve_dpd_lock_dir(), Phase 2: Canonical DPD Config Contract

### Community 91 - "test_builtin_sources.py"
Cohesion: 0.17
Nodes (5): parquet_source_dir(), simple_dpd(), single_parquet_file(), temp_cache(), TestBuiltinSourcesWithYamlConfig

### Community 95 - "NonDatedParquetDataset"
Cohesion: 0.12
Nodes (13): Dataset and registry APIs, NonDatedParquetDataset, Acceptance Criteria (MVP), GCS Support, Read path, Schema evolution, Snapshot/cleanup/sync, Update path (+5 more)

### Community 99 - "bucketing.py"
Cohesion: 0.18
Nodes (5): all_bucket_strings(), bucket_instruments(), instrument_bucket(), BucketedDataSource, test_reference_site()

### Community 100 - "Filtering Data"
Cohesion: 0.18
Nodes (11): Basic Filter Syntax, Combining Filters with AND, Combining Filters with OR, Complex Filters (AND + OR), Date Filtering, Examples, Filtering Data, Partition Pruning (+3 more)

### Community 103 - "instrument_dpd"
Cohesion: 0.32
Nodes (3): instrument_dpd(), simple_dpd(), temp_cache()

### Community 104 - ".is_update_available"
Cohesion: 0.22
Nodes (3): Publication and reads, `NonDatedParquetDataset`, Lookup, dates and refresh

### Community 108 - "Trusted 1.x conversion"
Cohesion: 0.15
Nodes (15): _build(), _convert_dated(), _convert_file(), _convert_non_dated(), convert_trusted_cache(), _date_schema(), _dated_metadata(), _DatedSource (+7 more)

### Community 109 - "Snapshot Info and Provenance"
Cohesion: 0.11
Nodes (16): Documentation Follow-Up, `get_provenance(...)`, NPD info file, NPD info sidecar, NPD Snapshot Provenance, Provenance, Snapshot Info and Provenance, Validation (+8 more)

### Community 113 - "filter_utils.py"
Cohesion: 0.24
Nodes (4): build_dataset_filter(), build_filter_expression(), _compute_partition_values_for_range(), _get_filter_operator()

### Community 114 - "Reading Data"
Cohesion: 0.22
Nodes (9): Basic reading, Checking for updates, Filtering data, Pandas calendar dates, Reading Data, Reading non-dated (reference) data, Scanning Arrow batches, Snapshot history and provenance (+1 more)

### Community 115 - "BucketedDataSource"
Cohesion: 0.10
Nodes (3): BucketedDataSource, DataSource.get_data() returning None, `prepare(...)`

### Community 116 - "IonBus Parquet Cache"
Cohesion: 0.10
Nodes (21): Auto-loading caches from an environment variable, Backfill (add historical data), Creating a new dataset (from YAML), Credentials and Secrets, Data Cleaning, Federated Catalogs, Hosted caches and site catalogs, Installation (+13 more)

### Community 122 - "Level 1: Foundation (Read First)"
Cohesion: 0.22
Nodes (9): Level 1: Foundation (Read First), and_filter(), or_filter(), pandas_filter_list_to_expression(), _tuple_to_expression(), and_filter, Helper Functions, or_filter (+1 more)

### Community 123 - "source_cache"
Cohesion: 0.15
Nodes (4): Subset Spec Shape, dest_cache(), source_cache(), source_with_dpd()

### Community 124 - "Common Patterns"
Cohesion: 0.25
Nodes (8): Common Patterns, Detecting new data, Discovering available datasets, Polling for updates in a loop, Reading across multiple caches, Refreshing a single dataset, Refreshing all datasets, Setting up a daily update job

### Community 125 - "FileMetadata"
Cohesion: 0.24
Nodes (6): FileMetadata, _lineage(), _metadata_from_manifest(), Lineage And Provenance, SnapshotLineage, SnapshotMetadata

### Community 130 - "HTTP snapshots and error handling"
Cohesion: 0.16
Nodes (10): SnapshotNotFoundError, HttpSnapshots, test_http_checks_provenance_and_missing_manifest(), test_http_partition_pruning_and_escaped_name(), test_http_reader(), test_http_recovery(), test_http_rejects_ignored_range(), test_http_without_extras() (+2 more)

### Community 131 - "README.md"
Cohesion: 0.25
Nodes (4): IonBus Parquet Cache banner, Check version 2 migration before publishing, Publish, Releasing IonBus Parquet Cache

### Community 132 - "test_yaml_config.py"
Cohesion: 0.09
Nodes (9): sample_cleaner_file(), sample_cleaner_module(), sample_source_file(), sample_yaml(), temp_cache(), test_yaml_error_suggests_original_key_as_text(), test_yaml_key_collision_reports_file(), TestInstalledModuleDataCleaner (+1 more)

### Community 133 - "Writing a DataSource"
Cohesion: 0.29
Nodes (7): Built-in sources, Minimal example, Packaging DataSources in installed modules, Post-update bookkeeping, Snapshot provenance, With chunking for large datasets, Writing a DataSource

### Community 136 - "Excise Pandas From Update Writes"
Cohesion: 0.15
Nodes (10): Confirmed Behavior, Excise Pandas From Update Writes, Implementation Plan, Local Helper Strategy, Non-Goals, Problem, Scope, Test Plan (+2 more)

### Community 137 - "test_cleanup_retention.py"
Cohesion: 0.16
Nodes (12): cache(), DailySource, prices(), test_filtered_orphans_ignore_other_datasets(), test_gcs_incremental_sync(), test_incremental_sync_and_cleanup(), test_leftover_metadata_ignored(), test_missing_shared_file_fails_read() (+4 more)

### Community 138 - "Object uploads and migration checks"
Cohesion: 0.11
Nodes (10): check(), inventory(), _digest(), _inventory(), _listed_size(), ObjectPush, _size(), _Upload (+2 more)

### Community 142 - "UpdatePlan"
Cohesion: 0.12
Nodes (7): Level 3: Data Pipeline, NoOpCleaner, TestNoOpCleaner, build_update_plan(), UpdatePlan, _validate_chunk_coverage(), WriteGroup

### Community 148 - "Dataset Types"
Cohesion: 0.40
Nodes (5): Dataset Types, DatedParquetDataset (DPD), NonDatedParquetDataset (NPD), Search order and naming conventions, Specifying dataset type

### Community 151 - "benchmark_snapshots.py"
Cohesion: 0.14
Nodes (11): check(), decode(), dumps(), encode(), example(), loads(), measure(), read() (+3 more)

### Community 154 - "DataSourceError"
Cohesion: 0.12
Nodes (4): DataSourceError, Implementation Readiness Checklist, TestHiveParquetSourceAvailableDates, TestDataSourceError

### Community 155 - "test_v2_datasets.py"
Cohesion: 0.15
Nodes (12): test_bad_legacy_file_aborts_entire_conversion(), Prices, test_failed_refresh_keeps_previous_data(), test_import_and_reload(), test_incremental_update_history_and_pinning(), test_legacy_is_never_loaded_or_overwritten(), test_lookup_misses_versus_broken_caches(), test_public_imports_use_manifest_api() (+4 more)

### Community 156 - "Catalog storage and locking"
Cohesion: 0.14
Nodes (10): _connect(), _default_root(), _fetch(), _location(), _lock_windows(), _replace_catalog(), _require_standalone(), _root() (+2 more)

### Community 158 - "test_local_cleanup.py"
Cohesion: 0.14
Nodes (4): test_bad_selection(), test_corrupt_manifest_aborts_before_removing_anything(), test_link_in_retained_path(), test_stale_pointer()

### Community 159 - "snapshot_json.py"
Cohesion: 0.19
Nodes (10): dumps(), _encode(), _finite(), load_yaml_metadata(), construct_mapping(), loads(), _mapping(), _object() (+2 more)

### Community 160 - "_run_sync_push_gcs"
Cohesion: 0.17
Nodes (6): _add_sync_options(), main(), _parse_cli_sync_function_config(), _run_sync_pull_gcs(), _run_sync_push_gcs(), sync_cache_main()

### Community 162 - "SyncFunctionConfig"
Cohesion: 0.15
Nodes (8): SyncFunctionConfig, _target(), test_incompatible_signature_raises(), test_load_class_sync_function_with_init_args(), test_load_sync_function_from_file(), test_module_sync_function_loads(), test_parse_sync_function_spec_module_location(), test_plain_function_rejects_init_args()

### Community 163 - "S3 and GCS snapshots"
Cohesion: 0.23
Nodes (5): _access(), cache_path(), object_filesystem(), object_reader(), ObjectSnapshots

### Community 164 - "snapshot.py"
Cohesion: 0.17
Nodes (5): dpd_metadata_suffix(), extract_suffix_from_filename(), get_current_suffix(), is_valid_suffix(), parse_snapshot_suffix()

### Community 165 - "_run_post_sync_if_requested"
Cohesion: 0.20
Nodes (5): _run_post_sync_if_requested(), _run_selected_sync_functions(), _sync_function_targets_from_selected(), run_sync_function(), SyncFunctionTarget

### Community 166 - "run_all.sh script"
Cohesion: 0.20
Nodes (5): 01_setup_data.sh script, 04_copy_rename.sh script, 05_restate.sh script, 06_preserve_config.sh script, run_all.sh script

### Community 169 - "test_v2_yaml_updates.py"
Cohesion: 0.22
Nodes (13): config(), forbidden(), create(), test_broken_target_fails_before_loading_source(), test_builtin_dpd_source(), test_config_preservation(), test_dry_run_and_factory(), test_dry_run_leaves_staging_alone() (+5 more)

### Community 170 - "HTTP object access"
Cohesion: 0.14
Nodes (4): _check_response(), _HttpObjects, _ManifestFiles, _validate_http_cache()

### Community 171 - "Integration Tests Plan"
Cohesion: 0.12
Nodes (16): 1. Extend sync-cache to Support Rename, 2. Update Without Overwriting Config (`--preserve-config`), Example Test Flow (02_initial_load.sh), How Tests Work, Integration Tests Plan, New Functionality Required, Prerequisites, Test 1: Initial Load (Partial Data) (+8 more)

### Community 172 - "SyncError"
Cohesion: 0.16
Nodes (10): SyncError, test_hosted_pull_warns_only_for_proven_divergence(), test_hosted_scope(), test_http_config(), test_http_incremental(), test_http_preflight(), test_remote_rollback_protection(), test_s3_history() (+2 more)

### Community 173 - "MockBucketedDataSource"
Cohesion: 0.10
Nodes (7): test_bucketed_conversion_and_update(), _make_ticker_data(), MockBucketedDataSource, PhysicalTickerDataSource, test_empty_bucket_keeps_previous_file(), TestBreakingChangeBuckets, TickerYearDataSource

### Community 176 - "test_local_import_repair.py"
Cohesion: 0.23
Nodes (11): cache(), run_import(), run_repair(), test_bad_newest_snapshot_never_falls_back(), test_import_checks_every_footer(), test_import_preview_and_publish(), test_invalid_yaml_returns_error_without_writing(), test_legacy_non_dated_guard() (+3 more)

### Community 177 - "update_pipeline.py"
Cohesion: 0.16
Nodes (9): _apply_yaml_transforms(), _arrow_date_range(), _build_snapshot_lineage(), execute_update(), _filter_new_dates(), _filter_out_date_window(), _sort_table(), _spec_date_window() (+1 more)

### Community 178 - "SnapshotPublishError"
Cohesion: 0.13
Nodes (8): SnapshotPublishError, check_snapshot_order(), store(), test_invalid_names(), test_legacy_dataset(), test_missing_historical_data(), test_never_replace_destination(), test_stale_pointer()

### Community 182 - "Site catalog publication"
Cohesion: 0.28
Nodes (7): catalog_definition(), _dataset(), _load(), main(), _mapping(), publish_from_yaml(), _required()

### Community 185 - "Local cache reference"
Cohesion: 0.17
Nodes (12): Clean up local v2 history, Create a local dated subset, Create and update dated datasets from trusted configuration, Import a non-dated snapshot, Local cache reference, Local sync, Mirror historical removals, Publish a site catalog (+4 more)

### Community 186 - "duckdb"
Cohesion: 0.36
Nodes (8): export(), _republish(), test_bound_decompressed_catalog_values(), test_catalog_public_addresses_and_non_dated_path(), test_catalog_rejects_view_and_ignores_extensions(), test_catalog_roundtrip(), test_invalid_catalog_values_on_publish_and_read(), test_reject_misspelled_fields_before_publication()

### Community 187 - "md.equity_minute"
Cohesion: 0.17
Nodes (11): cache_dir, datasets, md.equity_minute, date_col, date_partition, description, partition_columns, sort_columns (+3 more)

### Community 188 - "test_publish_catalog.py"
Cohesion: 0.15
Nodes (5): site(), test_bad_listing_preserves_export(), test_preview_rejects_credentials_before_printing(), test_snapshot_changes_do_not_republish_and_unlisted_data_is_ignored(), test_wrong_site_preserves_export()

### Community 189 - "local_cleanup.py"
Cohesion: 0.29
Nodes (6): checked_history(), cleanup(), main(), plan_retention(), _regular_file(), RetentionPlan

### Community 191 - "_arrow_temporal_scalar"
Cohesion: 0.17
Nodes (4): _arrow_temporal_scalar(), _timezone_for_arrow(), _types_compatible(), validate_schema()

### Community 194 - "02_initial_load.sh"
Cohesion: 0.18
Nodes (7): 02_initial_load.sh script, cache_dir, datasets, cache_dir, datasets, cache_dir, datasets

### Community 195 - "re"
Cohesion: 0.29
Nodes (5): check_dataset(), check_legacy_blobs(), check_legacy_cache(), _reject(), _version()

### Community 196 - "md.equity_daily"
Cohesion: 0.20
Nodes (10): md.equity_daily, date_col, date_partition, description, end_date_str, partition_columns, sort_columns, source_class_name (+2 more)

### Community 197 - "md.equity_minute"
Cohesion: 0.20
Nodes (10): md.equity_minute, date_col, date_partition, description, end_date_str, partition_columns, sort_columns, source_class_name (+2 more)

### Community 198 - "md.futures_daily"
Cohesion: 0.20
Nodes (10): md.futures_daily, date_col, date_partition, description, end_date_str, partition_columns, sort_columns, source_class_name (+2 more)

### Community 199 - "`cleanup-cache`"
Cohesion: 0.67
Nodes (3): `cleanup-cache`, Finding orphaned files, Trimming (Dangerous Operation)

### Community 200 - "rename_cache"
Cohesion: 0.20
Nodes (7): rename_cache(), Changes for scheduled jobs and cloud users, Check date arithmetic in pandas, Prepare the source, Preview and convert, Switch applications and roll back, Upgrade a local cache from 1.x to 2.0

### Community 209 - "md.equity_daily"
Cohesion: 0.22
Nodes (9): md.equity_daily, date_col, date_partition, description, partition_columns, sort_columns, source_class_name, source_init_args (+1 more)

### Community 210 - "md.futures_daily"
Cohesion: 0.22
Nodes (9): md.futures_daily, date_col, date_partition, description, partition_columns, sort_columns, source_class_name, source_init_args (+1 more)

### Community 211 - "local_subset_main"
Cohesion: 0.20
Nodes (4): local_subset_main(), LocalSubsetResult, _log_results(), main()

### Community 213 - "03_incremental_update.sh"
Cohesion: 0.25
Nodes (5): 03_incremental_update.sh script, cache_dir, datasets, cache_dir, datasets

### Community 214 - "Hosted Caches"
Cohesion: 0.18
Nodes (9): GCSSnapshots, S3Snapshots, Google Cloud Storage, Hosted Caches, HTTP and HTTPS, Push snapshots to S3 or GCS, Registering a hosted cache, S3 (+1 more)

### Community 216 - "legacy_pickle_reads"
Cohesion: 0.29
Nodes (4): legacy_pickle_reads(), read_fixture(), read_metadata(), object_server()

### Community 226 - "Snapshot metadata benchmark"
Cohesion: 0.29
Nodes (6): Compatibility checks, Findings, Formats and fixtures, Measurements, Reproduction, Snapshot metadata benchmark

### Community 228 - "2. Fake Equity Data (Generated)"
Cohesion: 0.29
Nodes (7): 1. Futures Daily Data (Real Data), 2. Fake Equity Data (Generated), Daily Bars, Data Sources, Generate commands, How to determine date range, Minute Bars

### Community 232 - "Site refresh"
Cohesion: 0.47
Nodes (3): remember_client(), update(), _site_version()

### Community 233 - "Code Paths To Change"
Cohesion: 0.33
Nodes (6): 1. Chunk Sort Before Temp Write, 2. Backfill Date Filter, 3. Normal/Restate Update-Window Filter, 4. Final Combined Partition Sort, 5. Date Range Tracking, Code Paths To Change

### Community 234 - "Quick Start"
Cohesion: 0.33
Nodes (6): Analyze with Polars, Creating and updating datasets, Query with DuckDB, Quick Start, Read into pandas, Reading an existing dataset

### Community 236 - "test_preflight_collects_all_errors_before_copy"
Cohesion: 0.33
Nodes (3): contents(), test_convert_and_continue(), test_preflight_collects_all_errors_before_copy()

### Community 248 - "_run_sync_push"
Cohesion: 0.20
Nodes (5): _format_eta(), _run_sync_pull(), _run_sync_push(), _collect(), _should_copy_file()

### Community 249 - "IonBus Parquet Cache"
Cohesion: 0.40
Nodes (4): Installation, IonBus Parquet Cache, License, Read an existing cache

### Community 257 - "test_catalog_publication_failure_and_retry"
Cohesion: 0.50
Nodes (3): test_catalog_publication_failure_and_retry(), test_catalog_retries_transient_lock(), busy()

### Community 264 - ".get_latest_snapshot"
Cohesion: 0.22
Nodes (7): HTTP caching and refresh, HTTP(S) first, S3 next, Listing access and sync options, Remote downloads in 2.0, Sync conflicts and verification, What does finding the latest snapshot cost?, Reading from historical snapshots

### Community 265 - "Snapshot metadata format"
Cohesion: 0.22
Nodes (9): JSON extensions, Manifest schema 1.0, Metadata visibility, One manifest per snapshot, Optional provenance, Required pointer and recovery, Retention and deletion, Snapshot metadata format (+1 more)

### Community 267 - "Hosted snapshot pulls"
Cohesion: 0.32
Nodes (3): Pull hosted snapshots for offline use, prepare_remote(), RemoteSource

### Community 269 - "Comparison with `core_utils/parquet_cache`"
Cohesion: 0.29
Nodes (7): Class and architecture changes, CLI and sync, Comparison with `core_utils/parquet_cache`, Data source and transformation, `ParquetMetaCache` -> `CacheRegistry`, Reading and partitioning, Schema and versioning

### Community 271 - "Snapshot restoration"
Cohesion: 0.40
Nodes (3): republish(), _trim(), test_trimmed_subset_requires_rebuild()

### Community 273 - "Key Concepts"
Cohesion: 0.40
Nodes (5): Key Concepts, Lazy Evaluation, Metadata Storage, Partition Structure, Snapshot Suffixes

### Community 274 - "Future work"
Cohesion: 0.50
Nodes (4): Discovering YAML and code without listing, Future work, Historical corrections, Snapshot history without directory listings

## Knowledge Gaps
- **2 isolated node(s):** `ionbus-parquet-cache`, `IonBus Parquet Cache banner`
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 1901 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **145 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `DatedParquetDataset` connect `DatedParquetDataset` to `TestLockPath`, `HTTP snapshots and error handling`, `CacheRegistry`, `.test_data_files_match_metadata_suffix`, `Instrument bucketing tests`, `test_cleanup_retention.py`, `TestComputeUpdateWindow`, `HiveParquetSource`, `UpdatePlan`, `_ManifestDataset`, `Comparison with `core_utils/parquet_cache``, `Arrow reads and migration tests`, `gcs_utils.py`, `test_dpd_config_contract.py`, `.dpd_with_data`, `benchmark_snapshots.py`, `IonBus CLI commands`, `DataSourceError`, `local_subset`, `local_subset.py`, `SimpleTestSource`, `publish_subset_table`, `Paths and partitions`, `ValidationError`, `MockDataSource`, `PartitionSpec`, `SyncError`, `DataCleaner`, `SnapshotPublishError`, ``ParquetDataset` (base class)`, `_assert_current_snapshot_column_type`, `TestExecuteUpdate`, `_LegacyCacheRegistry`, `TestChunkValues`, `ConfigurationError`, `TestDatedDatasetWithSnapshot`, `_LegacyDatedParquetDataset`, `TestBuiltinSourcesChunkValues`, `TestNoneFromGetData`, `Parquet snapshot manifests`, `local_subset_main`, `TestInstalledModuleDataSource`, `DPD Config Round-Trip Refactor Plan`, `TestChunkExpander`, `TestBuildUpdatePlan`, `TestHiveParquetSourceInit`, `Any`, `test_builtin_sources.py`, `TestDPDSourceInit`, `test_update_pipeline.py`, `TestPreserveConfig`, `NonDatedParquetDataset`, `InstrumentMockSource`, `.update`, `TestCreateCleanerFromMetadata`, ``CacheRegistry``, `.is_update_available`, `instrument_dpd`, `_run_create_from_yaml`, `TestHiveParquetSourceGetData`, `Trusted 1.x conversion`, `TestDedupTransforms`, `TestIncrementalUpdateWithExistingCache`, `TestYamlTransformsInPipeline`, `._get_dpd`, `TestBackfillRestateValidation`, `FileMetadata`?**
  _High betweenness centrality (0.163) - this node is a cross-community bridge._
- **Are the 91 inferred relationships involving `DatedParquetDataset` (e.g. with `Level 2: Core Classes` and `DPDSource`) actually correct?**
  _`DatedParquetDataset` has 91 INFERRED edges - model-reasoned connections that need verification._
- **What connects `ionbus-parquet-cache`, `IonBus Parquet Cache banner` to the rest of the system?**
  _2 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Legacy sync tests` be split into smaller, more focused modules?**
  _Cohesion score 0.09032258064516129 - nodes in this community are weakly interconnected._
- **Why does `ValidationError` connect `ValidationError` to `HTTP snapshots and error handling`, `CacheRegistry`, `Instrument bucketing tests`, `Excise Pandas From Update Writes`, `ParquetDataset`, `ParquetCacheError`, `HiveParquetSource`, `_ManifestDataset`, `Snapshot restoration`, `SnapshotReader`, `Arrow reads and migration tests`, `UpdatePlan`, `test_dpd_config_contract.py`, `test_local_snapshots.py`, `IonBus CLI commands`, `DatedParquetDataset`, `test_v2_datasets.py`, `Catalog storage and locking`, `local_subset.py`, `test_local_cleanup.py`, `snapshot_json.py`, `publish_subset_table`, `Dated dataset tests`, `S3 and GCS snapshots`, `HTTP object access`, `DataCleaner`, `MockBucketedDataSource`, `update_pipeline.py`, `SnapshotPublishError`, `Federated catalog search`, `Site catalog publication`, `_LegacyNonDatedParquetDataset`, `SnapshotMetadata`, `test_local_restore.py`, `duckdb`, `test_publish_catalog.py`, `local_cleanup.py`, `TestExecuteUpdate`, `_arrow_temporal_scalar`, `TestConvertToArrow`, `ConfigurationError`, `_LegacyDatedParquetDataset`, `LocalSnapshots`, `Parquet snapshot manifests`, `TestBackfillValidation`, `Site catalog validation`, `test_update_pipeline.py`, `Any`, `NonDatedParquetDataset`, `bucketing.py`, `_run_create_from_yaml`, `Trusted 1.x conversion`, `Snapshot Info and Provenance`, `test_preflight_collects_all_errors_before_copy`, `BucketedDataSource`, `TestBackfillRestateValidation`?**
  _High betweenness centrality (0.141) - this node is a cross-community bridge._
- **Are the 167 inferred relationships involving `ValidationError` (e.g. with `CacheRegistry` and `_convert_dated()`) actually correct?**
  _`ValidationError` has 167 INFERRED edges - model-reasoned connections that need verification._
- **Should `Cache registry tests` be split into smaller, more focused modules?**
  _Cohesion score 0.11231884057971014 - nodes in this community are weakly interconnected._