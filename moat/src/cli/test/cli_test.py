from unittest import mock

from click.testing import CliRunner

from cli.src.cli import cli


def test_sync_access_command_passes_platform_and_dry_run() -> None:
    with mock.patch("cli.src.cli.SyncController") as controller_type:
        controller_type.return_value.sync.return_value = (
            "reporting_db: 2 access changes planned"
        )

        result = CliRunner().invoke(
            cli, ["sync-access", "--platform", "reporting_db", "--dry-run"]
        )

    assert result.exit_code == 0
    assert result.output == "reporting_db: 2 access changes planned\n"
    controller_type.return_value.sync.assert_called_once_with(
        platform="reporting_db", dry_run=True
    )


def test_sync_access_command_leaves_dry_run_unset_when_not_requested() -> None:
    with mock.patch("cli.src.cli.SyncController") as controller_type:
        controller_type.return_value.sync.return_value = (
            "reporting_db: 0 access changes applied"
        )

        result = CliRunner().invoke(cli, ["sync-access", "--platform", "reporting_db"])

    assert result.exit_code == 0
    controller_type.return_value.sync.assert_called_once_with(
        platform="reporting_db", dry_run=None
    )
