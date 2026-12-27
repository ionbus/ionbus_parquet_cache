"""Cloud publishing with a private bucket backed by a temporary filesystem."""

from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from pyarrow import fs

from ionbus_parquet_cache import object_push, object_snapshots
from ionbus_parquet_cache.cli import main
from ionbus_parquet_cache.docs.design.build_reference_cache import (
    build_reference_cache,
)
from ionbus_parquet_cache.exceptions import SyncError
from ionbus_parquet_cache.local_sync import sync_local
from ionbus_parquet_cache.object_snapshots import object_reader

NAME = "Daily_prices"
FIRST, LAST = "0T4DW00", "0T4DW01"


@pytest.fixture(params=["s3", "gs"])
def bucket(request, tmp_path):
    build_reference_cache(tmp_path / "site")
    client = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    return (
        tmp_path / "site" / "market",
        f"{request.param}://bucket/cache",
        client,
        tmp_path / "bucket" / "cache",
    )


def test_push_and_pull(bucket, tmp_path, monkeypatch):
    src, url, client, root = bucket
    options = {"mode": "push", "filesystem": client}
    preview = sync_local(src, url, dry_run=True, **options)
    assert not root.exists()
    assert preview == sync_local(src, url, **options)
    assert preview[-1].endswith("/latest")
    assert all(p.startswith(url + "/") for p in preview)
    assert not (root / NAME / "_meta_data" / f"{FIRST}.parquet").exists()
    reader = object_reader(url)(url, NAME, "dated", filesystem=client)
    assert reader.read_data(reader.open()).Close.tolist() == [100, 101]
    assert reader.read_provenance(reader.open())["source"] == "example"
    sync_local(
        url,
        tmp_path / "copy",
        datasets=[NAME, "calendar", "Quotes"],
        filesystem=client,
    )
    assert (tmp_path / "copy" / "non-dated/calendar/latest").is_file()
    sync_local(src, url, datasets=[NAME], snapshots=[FIRST], **options)
    assert reader.latest() == LAST
    assert reader.read_data(reader.open(FIRST)).Close.tolist() == [100]
    assert sync_local(src, url, all_snapshots=True, **options) == []
    assert sync_local(src, url, **options) == []


def test_push_interrupted_and_retry(bucket, monkeypatch):
    src, url, client, root = bucket
    options = {"mode": "push", "filesystem": client, "datasets": [NAME]}
    sync_local(src, url, snapshots=[FIRST], **options)
    upload = object_push._upload

    def fail(client, item, verify):
        if item.key.endswith("/latest"):
            raise OSError("interrupted")
        upload(client, item, verify)

    monkeypatch.setattr(object_push, "_upload", fail)
    with pytest.raises(SyncError, match="interrupted"):
        sync_local(src, url, **options)
    assert (root / NAME / "latest").read_text() == FIRST
    monkeypatch.setattr(object_push, "_upload", upload)
    assert sync_local(src, url, **options) == [f"{url}/{NAME}/latest"]
    (src / NAME / "latest").write_text(FIRST)
    with pytest.raises(SyncError, match="newer"):
        sync_local(src, url, **options)
    assert not sync_local(src, url, force=True, **options)
    assert (root / NAME / "latest").read_text() == LAST


def test_push_preflight_conflict_and_verify(bucket):
    src, url, client, root = bucket
    options = {"mode": "push", "filesystem": client}
    sync_local(src, url, datasets=[NAME], **options)
    part = root / NAME / "Date=2024-01-03" / f"{LAST}.parquet"
    original = part.read_bytes()
    part.write_bytes(b"x" * len(original))
    assert sync_local(src, url, datasets=[NAME], **options) == []
    with pytest.raises(SyncError, match="checksum"):
        sync_local(src, url, verify=True, **options)
    sync_local(src, url, datasets=[NAME], verify=True, force=True, **options)
    assert part.read_bytes() == original
    manifest = root / NAME / "_meta_data" / f"{LAST}.parquet"
    manifest.write_bytes(b"bad")
    with pytest.raises(SyncError, match="Conflicting manifest"):
        sync_local(
            src, url, datasets=["calendar", NAME], force=True, **options
        )
    assert not (root / "non-dated").exists()
    assert manifest.read_bytes() == b"bad"


def test_cli_config(bucket, tmp_path, monkeypatch):
    src, url, client, root = bucket
    (src / "code").mkdir(exist_ok=True)
    (src / "code" / "script.py").write_text("raise RuntimeError()")
    (src / "yaml").mkdir(exist_ok=True)
    (src / "yaml" / "prices.yaml").write_text("x: 1")
    config = tmp_path / "sync.yaml"
    config.write_text(
        f"source_cache: site/market\ndest_cache: {url}\ndatasets:\n  Daily_prices: {{dest_name: renamed}}\n"
    )
    monkeypatch.setattr(
        object_push, "object_filesystem", lambda *args: client
    )
    main(["sync", "push", "--config", str(config), "--no-code"])
    assert (root / "renamed" / "latest").read_text() == LAST
    assert (root / "yaml/prices.yaml").read_text() == "x: 1"
    assert not (root / "code").exists()
    (src / "yaml/prices.yaml").write_text("x: 2")
    with pytest.raises(SyncError, match="Different"):
        sync_local(src, url, mode="push", filesystem=client)
    assert not (root / NAME).exists()
    sync_local(src, url, mode="push", filesystem=client, force=True)
    assert (root / "yaml/prices.yaml").read_text() == "x: 2"
    assert (root / "code/script.py").exists()


def test_push_legacy(bucket):
    src, url, client, root = bucket
    folder = root / NAME / "_meta_data"
    folder.mkdir(parents=True)
    (folder / f"{NAME}_{FIRST}.pkl.gz").touch()
    with pytest.raises(SyncError, match="1.x"):
        sync_local(src, url, mode="push", filesystem=client, datasets=[NAME])
    assert not (root / NAME / "latest").exists()


def test_cloud_errors():
    for provider, message, expected in [
        (
            "GCS",
            "Could not obtain an access token",
            "application-default login",
        ),
        ("S3", "HTTP status 301", "AWS_REGION"),
    ]:
        with (
            pytest.raises(OSError, match=expected),
            object_snapshots._access(provider, "bucket/key"),
        ):
            raise OSError(message)


def test_region_settings(monkeypatch):
    monkeypatch.setattr(
        fs, "S3FileSystem", lambda **options: options, raising=False
    )

    def fail(bucket):
        assert bucket == "bucket"
        raise OSError("denied")

    monkeypatch.setattr(fs, "resolve_s3_region", fail, raising=False)
    for key in (
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
    ):
        monkeypatch.delenv(key, raising=False)
    factory = object_snapshots.object_filesystem
    assert factory("s3://bucket/path", None, False) == {"anonymous": False}
    monkeypatch.setattr(
        fs,
        "resolve_s3_region",
        lambda bucket: pytest.fail("unexpected lookup"),
    )
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")
    assert factory("s3://bucket/path", None, False)["region"] == "eu-west-1"
    monkeypatch.setenv("AWS_REGION", "us-west-1")
    assert factory("s3://bucket/path", None, False)["region"] == "us-west-1"


def test_retry_after_manifest_before_first_pointer(bucket, monkeypatch):
    src, url, client, root = bucket
    options = {"mode": "push", "filesystem": client, "datasets": [NAME]}
    original = object_push._upload

    def interrupt(client, item, verify):
        if item.key.endswith("latest"):
            raise OSError("lost connection")
        original(client, item, verify)

    monkeypatch.setattr(object_push, "_upload", interrupt)
    with pytest.raises(SyncError, match="lost connection"):
        sync_local(src, url, **options)
    assert not (root / NAME / "latest").exists()
    monkeypatch.setattr(object_push, "_upload", original)
    with pytest.raises(SyncError, match="Missing latest"):
        sync_local(src, url, snapshots=[FIRST], **options)
    assert sync_local(src, url, **options) == [f"{url}/{NAME}/latest"]


def test_push_rejects_corrupt_upload_before_manifest(bucket, monkeypatch):
    src, url, client, root = bucket
    digest = object_push._digest

    def corrupt(client, key):
        return "bad" if "/Date=" in key else digest(client, key)

    monkeypatch.setattr(object_push, "_digest", corrupt)
    with pytest.raises(SyncError, match="verification failed"):
        sync_local(
            src,
            url,
            mode="push",
            datasets=[NAME],
            filesystem=client,
            verify=True,
        )
    assert not list((root / NAME).rglob("*.parquet*"))
    assert not (root / NAME / "_meta_data").exists()
    assert not (root / NAME / "latest").exists()


def test_push_options(bucket):
    src, url, client, root = bucket
    for opts in [
        {},
        {
            "mode": "push",
            "delete": True,
            "all_snapshots": True,
            "grace_seconds": 0,
        },
        {"mode": "push", "anonymous": True},
        {"mode": "push", "datasets": {NAME: "same", "Quotes": "same"}},
    ]:
        with pytest.raises(SyncError):
            sync_local(src, url, filesystem=client, **opts)
    assert not root.exists()


@pytest.mark.parametrize(
    "failure", ["changed", "interrupt", "manifest", "pointer"]
)
def test_retry_after_stream_failure(bucket, monkeypatch, failure):
    src, url, client, root = bucket
    opts = {"mode": "push", "datasets": [NAME], "filesystem": client}
    sync_local(src, url, snapshots=[FIRST], **opts)
    local = src / NAME
    remote = root / NAME
    part = f"Date=2024-01-03/{LAST}.parquet"
    manifest = f"_meta_data/{LAST}.parquet"
    target = {"manifest": manifest, "pointer": "latest"}.get(failure, part)
    original = object_push._upload

    def fail_during_upload(client, item, verify):
        if not item.key.endswith("/" + target):
            return original(client, item, verify)
        if failure == "changed":
            # Preflight passed. The source changed before streaming.
            changed = src / "changed"
            changed.write_bytes(b"x" * item.size)
            return original(client, replace(item, source=changed), verify)

        class InterruptedClient:
            def __getattr__(self, key):
                return getattr(client, key)

            @contextmanager
            def open_output_stream(self, key, **kwargs):
                with client.open_output_stream(key, **kwargs) as stream:

                    def interrupt(data):
                        stream.write(data[: len(data) // 2])
                        raise KeyboardInterrupt()

                    yield SimpleNamespace(write=interrupt)

        original(InterruptedClient(), item, verify)

    with monkeypatch.context() as patch:
        patch.setattr(object_push, "_upload", fail_during_upload)
        with pytest.raises(
            SyncError if failure == "changed" else KeyboardInterrupt
        ):
            sync_local(src, url, **opts)
    assert (remote / "latest").read_text() == FIRST
    assert not list(remote.rglob("*.upload-*"))
    if target != "latest":
        assert not (remote / target).exists()
    sync_local(src, url, **opts)
    assert (remote / "latest").read_text() == LAST
    for key in [part, manifest]:
        assert (remote / key).read_bytes() == (local / key).read_bytes()


def test_failed_cleanup_does_not_mask_upload_error(bucket, caplog):
    src, _, client, root = bucket

    class DenyDelete:
        def __getattr__(self, attr):
            return getattr(client, attr)

        def delete_file(self, key):
            raise PermissionError("delete denied")

    key = "bucket/cache/prices.parquet"
    source = src / NAME / "latest"
    item = object_push._Upload(key, source, source.stat().st_size, "wrong")
    with pytest.raises(SyncError, match="Source changed"):
        object_push._upload(DenyDelete(), item, False)
    assert not (root / "prices.parquet").exists()
    (leftover,) = root.iterdir()
    assert leftover.name in caplog.text
    assert "delete denied" in caplog.text


def test_push_preflight_lists_once_without_per_file_checks(bucket):
    src, url, client, _ = bucket
    opts = {"mode": "push", "datasets": [NAME]}
    sync_local(src, url, filesystem=client, **opts)
    requests = []

    class CountingClient:
        def __getattr__(self, attr):
            return getattr(client, attr)

        def get_file_info(self, value):
            requests.append(value)
            return client.get_file_info(value)

    assert sync_local(src, url, filesystem=CountingClient(), **opts) == []
    (selector,) = requests
    assert selector.base_dir == f"bucket/cache/{NAME}"
    assert selector.recursive


def test_s3_copy_limit_checked_before_any_upload(bucket, monkeypatch):
    src, url, client, root = bucket
    options = {"mode": "push", "filesystem": client, "datasets": [NAME]}
    # Make the manifest too large even though the data files fit.
    limit = (src / NAME / "_meta_data" / f"{LAST}.parquet").stat().st_size
    monkeypatch.setattr(object_push, "_S3_COPY_LIMIT", limit - 1)
    if url.startswith("gs://"):
        assert sync_local(src, url, **options)
        return
    for preview in (True, False):
        with pytest.raises(SyncError, match="5 GiB"):
            sync_local(src, url, dry_run=preview, **options)
        assert not root.exists()
    monkeypatch.setattr(object_push, "_S3_COPY_LIMIT", limit)
    assert sync_local(src, url, **options)
