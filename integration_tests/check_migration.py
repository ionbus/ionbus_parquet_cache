"""Check a candidate wheel against a cache produced by the released 1.x code."""

from __future__ import annotations

import argparse
import hashlib
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile


def inventory(root):
    return {
        path.relative_to(root): hashlib.sha256(path.read_bytes()).digest()
        for path in root.rglob("*")
        if path.is_file()
    }


def check(wheel: Path, work: Path):
    legacy = work / "legacy"
    candidate = work / "candidate"
    archive = work / "legacy.zip"
    subprocess.run(
        [
            "git",
            "archive",
            "--format=zip",
            "--prefix=ionbus_parquet_cache/",
            "-o",
            str(archive),
            "refs/tags/1.8.2.0",
            ":(top,glob)*.py",
        ],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
    )
    with ZipFile(archive) as files:
        files.extractall(legacy)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--target",
            str(candidate),
            str(wheel),
        ],
        check=True,
        cwd=work,
    )

    def run(package, *args):
        # Fresh interpreters keep pickle class lookups and imports independent.
        subprocess.run(
            [
                sys.executable,
                "-I",
                str(Path(__file__).with_name("migration_case.py").resolve()),
                str(package),
                *args,
            ],
            cwd=work,
            check=True,
            stdout=subprocess.PIPE if "--dry-run" in args else None,
        )

    run(legacy, "create")
    old = work / "old"
    before = inventory(old)
    assert before and any(p.name.endswith(".pkl.gz") for p in before)
    run(candidate, "convert", "old", "new", "--all-snapshots", "--dry-run")
    assert not (work / "new").exists()
    run(candidate, "convert", "old", "current")
    run(candidate, "convert", "old", "new", "--all-snapshots")
    run(candidate, "verify")
    assert (
        inventory(old) == before
    ), "Conversion or new updates changed the 1.x cache"
    run(legacy, "rollback")
    print("Migration and rollback passed on", sys.version.split()[0])


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O so migration assertions are enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    with TemporaryDirectory() as directory:
        check(parser.parse_args().wheel.resolve(strict=True), Path(directory))
