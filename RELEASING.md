# Releasing IonBus Parquet Cache

Use Python 3.11+ and [IonBus Build 1.1+](https://github.com/ionbus/ionbus_build/blob/main/README_RELEASE.md).
Install the release tools with
`conda install -c conda-forge -c ionbus ionbus-build-release`.
Maintain dependencies, package files and Conda settings in
`pyproject.toml`. IonBus Build generates the recipe and `_version.py`.

Run the tests and commit your changes. From the repository root, preview
the files, recipe and release plan.

```bash
ionbus-build check --files
ionbus-build show-recipe
ionbus-build release all --tag --push --dry-run
```

When ready, `ionbus-build release all --tag --push` pushes the branch,
publishes to Conda and PyPI, then pushes the release tag.
