# Releasing IonBus Parquet Cache

Use Python 3.11+ and [IonBus Build 1.1+](https://github.com/ionbus/ionbus_build/blob/main/README_RELEASE.md).
Install the release tools with
`conda install -c conda-forge -c ionbus ionbus-build-release`.
Maintain dependencies, package files and Conda settings in
`pyproject.toml`. IonBus Build generates the recipe and `_version.py`.

Include `fsspec` and `aiohttp` in the test environment so the HTTP tests
run. Use `python -m pytest tests -q -rs` to review any skips.

Run the tests and commit your changes. From the repository root, preview
the files, recipe and release plan.

```bash
ionbus-build check --files
ionbus-build show-recipe
ionbus-build release build --tag --version 2.0.0.0 --allow-unpushed --dry-run
```

After review, create the local release tag and build the Python distribution
and both Conda packages. This step leaves the branch and tag local. Use the explicit
version when switching release lines.

```bash
ionbus-build release build --tag --version 2.0.0.0 --allow-unpushed
```

## Check version 2 migration before publishing

Run the following from a checkout with the local `1.8.2.0` tag. Use a
Python environment with pip and the runtime dependencies installed.
Pass the exact candidate wheel you plan to publish. Run the check on
Python 3.9 and 3.12.

```bash
python integration_tests/check_migration.py dist/ionbus_parquet_cache-2.0.0.0-py3-none-any.whl
```

The check extracts the tagged 1.x code and installs the candidate wheel
into separate temporary directories without downloading dependencies.
It creates dated and non-dated snapshots, exercises preview, current-only
and full-history conversion, then updates the converted dataset twice.
It checks the original files by hash and reopens them with 1.x.
The workers block Python socket connections and common cloud imports.

Also rehearse migration and rollback
with a trusted copy of a representative cache before switching production.

## Publish

Keep the tested artifacts and tagged commit unchanged. Preview the upload,
then publish those same files. The second command pushes the branch,
publishes to Conda and PyPI, then pushes the tag.

```bash
ionbus-build release send --push --dry-run
ionbus-build release send --push
```
