"""The console entry point and python -m expose the same commands."""

import pytest

from ionbus_parquet_cache.cli import main


@pytest.mark.parametrize(
    "command",
    [
        "",
        "create",
        "update",
        "import",
        "subset",
        "catalog",
        "catalog refresh",
        "catalog search",
        "catalog list",
        "publish",
        "sync",
        "sync pull",
        "sync push",
        "cleanup",
        "repair",
        "restore",
        "restore trim",
        "restore undo-trim",
        "restore rollback",
        "rename",
        "convert",
    ],
)
def test_help(command, capsys):
    with pytest.raises(SystemExit) as result:
        main([*command.split(), "--help"])
    assert result.value.code == 0
    assert capsys.readouterr().out.startswith(
        f"usage: ionbus-cache {command}"
    )


@pytest.mark.parametrize(
    "args", [[], ["typo"], ["sync", "typo"], ["update", "--invalid"]]
)
def test_invalid_command(args, capsys):
    with pytest.raises(SystemExit) as result:
        main(args)
    assert result.value.code == 2
    assert "ionbus-cache" in capsys.readouterr().err
