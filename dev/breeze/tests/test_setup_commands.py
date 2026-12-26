# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

from unittest import mock

import pytest
from click.testing import CliRunner

from airflow_breeze.commands.setup_commands import END_LINE, START_LINE, autocomplete, change_config


@pytest.mark.parametrize(("shell", "shell_file"), [("zsh", ".zshrc"), ("bash", ".bash_completion")])
def test_autocomplete_with_force_backs_up_original_shell_file(tmp_path, shell, shell_file):
    script = tmp_path / shell_file
    original = f"# before\n{START_LINE}source /old/breeze.sh\n{END_LINE}# after\n".encode()
    script.write_bytes(original)

    result = CliRunner().invoke(
        autocomplete,
        ["--force", "--answer", "yes"],
        env={"HOME": str(tmp_path), "SHELL": f"/bin/{shell}", "DRY_RUN": None},
    )

    assert result.exit_code == 0, result.output
    assert (tmp_path / f"{shell_file}.bak").read_bytes() == original
    updated = script.read_text()
    assert "source /old/breeze.sh" not in updated
    assert updated.count(START_LINE) == 1
    assert f"breeze-complete-{shell}.sh" in updated


@pytest.mark.parametrize(
    ("shell", "shell_file"),
    [
        ("zsh", ".zshrc"),
        ("bash", ".bash_completion"),
        ("fish", ".config/fish/completions/breeze.fish"),
    ],
)
def test_autocomplete_dry_run_with_force_preserves_shell_file(tmp_path, shell, shell_file):
    script = tmp_path / shell_file
    script.parent.mkdir(parents=True, exist_ok=True)
    original = f"# user settings\n{START_LINE}source /old/breeze.sh\n{END_LINE}"
    script.write_text(original)

    result = CliRunner().invoke(
        autocomplete,
        ["--dry-run", "--force", "--answer", "yes"],
        env={"HOME": str(tmp_path), "SHELL": f"/bin/{shell}"},
    )

    assert result.exit_code == 0, result.output
    assert script.read_text() == original
    assert not script.with_name(script.name + ".bak").exists()
    assert "would be" in result.output
    assert "Copy of the original file" not in result.output
    assert "re-enter your shell" not in result.output


def test_autocomplete_dry_run_before_first_install_preserves_backup(tmp_path):
    script = tmp_path / ".zshrc"
    script.write_text("# user settings\n")
    backup = tmp_path / ".zshrc.bak"
    backup.write_text("# previous settings\n")

    result = CliRunner().invoke(
        autocomplete,
        ["--dry-run", "--answer", "yes"],
        env={"HOME": str(tmp_path), "SHELL": "/bin/zsh"},
    )

    assert result.exit_code == 0, result.output
    assert script.read_text() == "# user settings\n"
    assert backup.read_text() == "# previous settings\n"
    assert "Copy of the original file" not in result.output


@pytest.mark.parametrize("args", [[], ["--force"]], ids=["default", "force"])
def test_autocomplete_dry_run_does_not_create_fish_completion(tmp_path, args):
    script = tmp_path / ".config/fish/completions/breeze.fish"
    script.parent.mkdir(parents=True)

    result = CliRunner().invoke(
        autocomplete,
        ["--dry-run", "--answer", "yes", *args],
        env={"HOME": str(tmp_path), "SHELL": "/bin/fish"},
    )

    assert result.exit_code == 0, result.output
    assert not script.exists()


@pytest.mark.parametrize("enable", [False, True])
def test_setup_config_toggles_podman_for_all_worktrees(tmp_path, enable):
    shared_build = tmp_path / "main" / ".build"
    marker = shared_build / "enable_podman"
    if not enable:
        shared_build.mkdir(parents=True)
        marker.touch()
    with (
        mock.patch(
            "airflow_breeze.commands.setup_commands.get_shared_build_cache_path",
            autospec=True,
            return_value=shared_build,
        ),
        mock.patch(
            "airflow_breeze.utils.path_utils.get_shared_build_cache_path",
            autospec=True,
            return_value=shared_build,
        ),
    ):
        result = CliRunner().invoke(change_config, ["--podman" if enable else "--no-podman"])
    assert result.exit_code == 0, result.output
    assert marker.exists() is enable
    assert f"Podman: {'enabled' if enable else 'disabled'}" in result.output
