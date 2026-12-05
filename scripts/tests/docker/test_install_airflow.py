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

import importlib.util
import os
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pytest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT_PATH = Path(__file__).resolve().parents[2] / "docker" / "install_airflow.py"
# The tests patch subprocess.run; the one that runs the real filter helper needs the original.
REAL_RUN = subprocess.run
_spec = importlib.util.spec_from_file_location("install_airflow", SCRIPT_PATH)
assert _spec and _spec.loader
install_airflow = importlib.util.module_from_spec(_spec)
sys.modules["install_airflow"] = install_airflow
_spec.loader.exec_module(install_airflow)

PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}"
UV = install_airflow.PackagingTool(
    name="uv",
    command=["uv", "pip"],
    extra_install_flags=["--no-binary", "lxml", "--no-binary", "xmlsec"],
    extra_uninstall_flags=[],
    upgrade_to_highest_resolution=["--upgrade", "--resolution", "highest"],
    upgrade_if_needed=["--upgrade"],
)
PIP = install_airflow.PackagingTool(
    name="pip",
    command=["pip"],
    extra_install_flags=["--root-user-action", "ignore", "--no-binary", "lxml,xmlsec"],
    extra_uninstall_flags=["--yes"],
    upgrade_to_highest_resolution=["--upgrade", "--upgrade-strategy", "eager"],
    upgrade_if_needed=["--upgrade", "--upgrade-strategy", "only-if-needed"],
)
PACKAGING_TOOLS = ["bash", str(install_airflow.SCRIPTS_DIR / "install_packaging_tools.sh")]


class Commands:
    """Stands in for subprocess.run: records the commands and fails those matching a prefix."""

    def __init__(
        self, failing: tuple[tuple[str, ...], ...] = (), stdout: dict[tuple[str, ...], str] | None = None
    ):
        self.calls: list[list[str]] = []
        self.failing = failing
        self.stdout = stdout or {}

    def __call__(self, command, *args, **kwargs):
        self.calls.append(list(command))
        returncode = 1 if any(tuple(command[: len(prefix)]) == prefix for prefix in self.failing) else 0
        stdout = next(
            (out for prefix, out in self.stdout.items() if tuple(command[: len(prefix)]) == prefix), ""
        )
        if kwargs.get("check") and returncode:
            raise subprocess.CalledProcessError(returncode, command)
        return subprocess.CompletedProcess(command, returncode, stdout=stdout, stderr="")


@pytest.fixture
def commands():
    recorder = Commands()
    with mock.patch.object(install_airflow.subprocess, "run", autospec=True, side_effect=recorder):
        yield recorder


def _patch_commands(**kwargs):
    recorder = Commands(**kwargs)
    return recorder, mock.patch.object(install_airflow.subprocess, "run", autospec=True, side_effect=recorder)


class TestGetPackagingTool:
    def test_requires_use_uv(self):
        with pytest.raises(install_airflow.InstallationError, match="AIRFLOW_USE_UV: Should be set"):
            install_airflow.get_packaging_tool({})

    @pytest.mark.parametrize(
        ("environ", "expected_flags"),
        [
            pytest.param({}, ["--no-binary", "lxml", "--no-binary", "xmlsec"], id="default"),
            pytest.param(
                {"INCLUDE_PRE_RELEASE": "true"},
                ["--no-binary", "lxml", "--no-binary", "xmlsec", "--prerelease", "if-necessary"],
                id="pre-release",
            ),
        ],
    )
    def test_uv(self, environ, expected_flags):
        tool = install_airflow.get_packaging_tool({"AIRFLOW_USE_UV": "true", **environ})

        assert tool.command == ["uv", "pip"]
        assert tool.extra_install_flags == expected_flags
        assert tool.upgrade_if_needed == ["--upgrade"]
        assert "UV_CONCURRENT_DOWNLOADS" in tool.environment

    def test_uv_installs_the_dev_group_from_sources(self, tmp_path, monkeypatch):
        (tmp_path / "pyproject.toml").write_text("")
        monkeypatch.chdir(tmp_path)

        tool = install_airflow.get_packaging_tool(
            {"AIRFLOW_USE_UV": "true", "AIRFLOW_INSTALLATION_METHOD": "."}
        )

        assert tool.extra_install_flags[0] == "--group=dev"

    @pytest.mark.parametrize(
        ("environ", "expected_flags"),
        [
            pytest.param({}, ["--root-user-action", "ignore", "--no-binary", "lxml,xmlsec"], id="default"),
            pytest.param(
                {"INCLUDE_PRE_RELEASE": "true"},
                ["--root-user-action", "ignore", "--no-binary", "lxml,xmlsec", "--pre"],
                id="pre-release",
            ),
        ],
    )
    def test_pip(self, environ, expected_flags):
        tool = install_airflow.get_packaging_tool({"AIRFLOW_USE_UV": "false", **environ})

        assert tool.command == ["pip"]
        assert tool.extra_install_flags == expected_flags
        assert tool.extra_uninstall_flags == ["--yes"]


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        pytest.param({"AIRFLOW_VERSION": "3.4.0"}, "==3.4.0", id="from-version"),
        pytest.param(
            {"AIRFLOW_VERSION": "3.4.0", "AIRFLOW_VERSION_SPECIFICATION": "<4"}, "<4", id="explicit"
        ),
        pytest.param({"AIRFLOW_VERSION": "3.4.0", "AIRFLOW_INSTALLATION_METHOD": "."}, "", id="sources"),
        pytest.param({}, "", id="no-version"),
    ],
)
def test_get_airflow_version_specification(environ, expected):
    assert install_airflow.get_airflow_version_specification(environ) == expected


class TestGetConstraintsLocation:
    def test_sources_export_the_lock(self, tmp_path):
        recorder, patch = _patch_commands()
        with patch:
            install_airflow.get_constraints_location({"AIRFLOW_INSTALLATION_METHOD": "."}, tmp_path)

        assert recorder.calls[0][:2] == ["uv", "export"]

    @pytest.mark.parametrize(
        ("environ", "expected_reference"),
        [
            pytest.param({"AIRFLOW_VERSION": "3.4.0"}, "constraints-3.4.0", id="released-version"),
            pytest.param(
                {"AIRFLOW_VERSION": "main-dev", "DEFAULT_CONSTRAINTS_BRANCH": "constraints-main"},
                "constraints-main",
                id="default-branch",
            ),
            pytest.param(
                {"AIRFLOW_VERSION": "3.4.0", "AIRFLOW_CONSTRAINTS_REFERENCE": "constraints-3-4"},
                "constraints-3-4",
                id="explicit-reference",
            ),
        ],
    )
    def test_downloads_the_constraints(self, tmp_path, environ, expected_reference):
        environ = {
            **environ,
            "CONSTRAINTS_GITHUB_REPOSITORY": "apache/airflow",
            "AIRFLOW_CONSTRAINTS_MODE": "constraints",
        }
        recorder, patch = _patch_commands()
        with patch:
            location = install_airflow.get_constraints_location(environ, tmp_path)

        expected = (
            f"https://raw.githubusercontent.com/apache/airflow/{expected_reference}/constraints-{PYTHON}.txt"
        )
        assert location == expected
        assert recorder.calls == [["curl", "-sSf", "-o", str(tmp_path / "constraints.txt"), expected]]

    def test_missing_constraints_fall_back_to_none(self, tmp_path):
        recorder, patch = _patch_commands(failing=(("curl",),))
        with patch:
            location = install_airflow.get_constraints_location(
                {"AIRFLOW_CONSTRAINTS_LOCATION": "https://example.com/c.txt"}, tmp_path
            )

        assert location == ""
        assert (tmp_path / "constraints.txt").read_text() == ""

    def test_local_constraints_are_copied(self, tmp_path):
        local = tmp_path / "local.txt"
        local.write_text("a==1\n")
        home = tmp_path / "home"
        home.mkdir()

        location = install_airflow.get_constraints_location(
            {"AIRFLOW_CONSTRAINTS_LOCATION": str(local)}, home
        )

        assert location == str(local)
        assert (home / "constraints.txt").read_text() == "a==1\n"


FROZEN = ["uv", "sync", "--all-packages", "--frozen", "--group", "ci-image"]


@pytest.fixture
def no_excluded_providers():
    with mock.patch.object(
        install_airflow, "has_providers_excluded_for_python", autospec=True, return_value=False
    ):
        yield


@pytest.mark.usefixtures("no_excluded_providers")
class TestInstallFromSources:
    def test_locked_only_skips_upgrade_builds(self, commands):
        install_airflow.install_from_sources(
            {"INSTALL_LOCKED_THIRD_PARTY_ONLY": "true", "UPGRADE_RANDOM_INDICATOR_STRING": "x"}, UV
        )

        assert commands.calls == []

    def test_upgrade_needs_uv(self, commands):
        with pytest.raises(install_airflow.InstallationError, match="only support uv"):
            install_airflow.install_from_sources({"UPGRADE_RANDOM_INDICATOR_STRING": "x"}, PIP)

    def test_upgrade_resolves_highest(self, commands):
        install_airflow.install_from_sources(
            {"UPGRADE_RANDOM_INDICATOR_STRING": "x", "VIRTUAL_ENV": "/v"}, UV
        )

        (call,) = commands.calls
        assert call[:6] == ["uv", "sync", "--all-packages", "--resolution", "highest", "--group"]
        assert "--active" in call

    def test_frozen_installation(self, commands):
        install_airflow.install_from_sources({}, UV)

        (call,) = commands.calls
        assert call[: len(FROZEN)] == FROZEN
        assert "--no-install-workspace" not in call

    def test_locked_only_skips_a_lock_out_of_sync(self):
        recorder, patch = _patch_commands(failing=(tuple(FROZEN),))
        with patch:
            install_airflow.install_from_sources({"INSTALL_LOCKED_THIRD_PARTY_ONLY": "true"}, UV)

        (call,) = recorder.calls
        assert call[-1] == "--dry-run"
        assert "--no-install-workspace" in call

    @pytest.mark.parametrize(
        ("environ", "message"),
        [
            pytest.param({}, "fallback is disabled", id="no-fallback"),
        ],
    )
    def test_failed_frozen_installation_without_fallback(self, environ, message):
        recorder, patch = _patch_commands(failing=(tuple(FROZEN),))
        with patch, pytest.raises(install_airflow.InstallationError, match=message):
            install_airflow.install_from_sources(environ, UV)

    def test_failed_locked_only_installation(self):
        def fail_install(command, *args, **kwargs):
            returncode = 0 if command[-1] == "--dry-run" else 1
            return subprocess.CompletedProcess(command, returncode)

        with (
            mock.patch.object(install_airflow.subprocess, "run", autospec=True, side_effect=fail_install),
            pytest.raises(install_airflow.InstallationError, match="although uv.lock matches"),
        ):
            install_airflow.install_from_sources({"INSTALL_LOCKED_THIRD_PARTY_ONLY": "true"}, UV)

    def test_failed_frozen_installation_falls_back(self):
        recorder, patch = _patch_commands(failing=(tuple(FROZEN),))
        with patch:
            install_airflow.install_from_sources({"AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION": "true"}, UV)

        assert recorder.calls[-1][:4] == ["uv", "sync", "--all-packages", "--group"]


class FakeTools:
    """Stands in for subprocess.run when the workspace is installed without excluded providers.

    python3 plays the filter helper: it answers --probe and writes the kept packages and editables.
    uv records its arguments; "uv lock --check" exits with check_exit. With real_helper, python3 runs
    the real helper with the interpreter running the tests.
    """

    def __init__(self, probe_exit=0, helper_exit=0, check_exit=0, real_helper=False):
        self.calls: list[list[str]] = []
        self.probe_exit = probe_exit
        self.helper_exit = helper_exit
        self.check_exit = check_exit
        self.real_helper = real_helper

    def __call__(self, command, *args, **kwargs):
        command = list(command)
        self.calls.append(command)
        returncode = 0
        if command[0] == "python3":
            if self.real_helper:
                return REAL_RUN([sys.executable, *command[1:]], *args, **kwargs)
            if "--probe" in command:
                returncode = self.probe_exit
            elif self.helper_exit:
                returncode = self.helper_exit
            else:
                Path(command[command.index("--packages") + 1]).write_text(
                    "apache-airflow\napache-airflow-providers-kept\n"
                )
                Path(command[command.index("--editables") + 1]).write_text(
                    f"{os.getcwd()}/kept\n{os.getcwd()}/kept with space\n"
                )
        elif command[:3] == ["uv", "lock", "--check"]:
            returncode = self.check_exit
        if kwargs.get("check") and returncode:
            raise subprocess.CalledProcessError(returncode, command)
        return subprocess.CompletedProcess(command, returncode, stdout="", stderr="")


def _patch_tools(**kwargs):
    tools = FakeTools(**kwargs)
    return tools, mock.patch.object(install_airflow.subprocess, "run", autospec=True, side_effect=tools)


@pytest.fixture
def workspace_bin(tmp_path, monkeypatch):
    """The directory with the python3 that PATH resolves, as in the CI image."""
    monkeypatch.chdir(tmp_path)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "python3").write_text("")
    (bin_dir / "python3").chmod(0o755)
    return bin_dir


EXCLUDED = install_airflow.EXIT_HAS_EXCLUDED_MEMBERS
NOT_EXCLUDED = install_airflow.EXIT_NO_EXCLUDED_MEMBERS


class TestInstallWithoutExcludedProviders:
    @pytest.mark.parametrize(("probe_exit", "filtered"), [(EXCLUDED, True), (NOT_EXCLUDED, False)])
    @pytest.mark.parametrize("upgrade", [False, True])
    def test_source_install_selects_path_from_the_probe(self, workspace_bin, probe_exit, filtered, upgrade):
        environ = {"PATH": str(workspace_bin), "UPGRADE_RANDOM_INDICATOR_STRING": "x" if upgrade else ""}
        tools, patch = _patch_tools(probe_exit=probe_exit)
        with (
            patch,
            mock.patch.object(
                install_airflow, "install_workspace_without_excluded_providers", autospec=True
            ) as filtered_install,
        ):
            install_airflow.install_from_sources(environ, UV)

        uv_calls = [call for call in tools.calls if call[0] == "uv"]
        if filtered and upgrade:
            (lock,) = uv_calls
            assert lock[:4] == ["uv", "lock", "--resolution", "highest"]
            # The upgrade build has just re-locked, so it installs that lock without checking it.
            filtered_install.assert_called_once_with(environ, allow_relock=False)
        elif filtered:
            assert uv_calls == []
            filtered_install.assert_called_once_with(environ, allow_relock=True)
        elif upgrade:
            (sync,) = uv_calls
            assert sync[:6] == ["uv", "sync", "--all-packages", "--resolution", "highest", "--group"]
            filtered_install.assert_not_called()
        else:
            (sync,) = uv_calls
            assert sync[: len(FROZEN)] == FROZEN
            filtered_install.assert_not_called()

    @pytest.mark.parametrize(("probe_exit", "skipped"), [(EXCLUDED, True), (NOT_EXCLUDED, False)])
    def test_locked_third_party_install_skips_when_providers_are_excluded(
        self, workspace_bin, probe_exit, skipped
    ):
        """The warm-up layer has no workspace sources, so neither the plain sync nor the filtered path fits."""
        tools, patch = _patch_tools(probe_exit=probe_exit)
        with (
            patch,
            mock.patch.object(
                install_airflow, "install_workspace_without_excluded_providers", autospec=True
            ) as filtered_install,
        ):
            install_airflow.install_from_sources({"INSTALL_LOCKED_THIRD_PARTY_ONLY": "true"}, UV)

        filtered_install.assert_not_called()
        uv_calls = [call for call in tools.calls if call[0] == "uv"]
        if skipped:
            assert uv_calls == []
        else:
            assert uv_calls[0][: len(FROZEN)] == FROZEN
            assert "--no-install-workspace" in uv_calls[0]

    @pytest.mark.parametrize(("probe_exit", "excluded"), [(EXCLUDED, True), (NOT_EXCLUDED, False)])
    def test_probe_leaves_the_python_version_to_the_interpreter(self, workspace_bin, probe_exit, excluded):
        tools, patch = _patch_tools(probe_exit=probe_exit)
        with patch:
            assert install_airflow.has_providers_excluded_for_python() is excluded

        # No --python: an empty or minor-only AIRFLOW_PYTHON_VERSION must not decide which path is taken.
        assert tools.calls == [
            [
                "python3",
                str(install_airflow.FILTER_CI_INSTALL_SET),
                "--root",
                str(workspace_bin.parent),
                "--probe",
            ]
        ]

    def test_probe_failure_never_reads_as_nothing_excluded(self, workspace_bin):
        """Sharing an answer with "nothing is excluded" would install exactly the set this path avoids."""
        tools, patch = _patch_tools(probe_exit=23)
        with (
            patch,
            pytest.raises(
                install_airflow.InstallationError, match=r"excluded providers \(exit 23\)"
            ) as error,
        ):
            install_airflow.install_from_sources({"PATH": str(workspace_bin)}, UV)

        assert error.value.exit_code == 23
        assert not [call for call in tools.calls if call[0] == "uv"]

    @pytest.mark.parametrize("helper_fails", [False, True])
    def test_filtered_install_exports_only_the_kept_members(self, workspace_bin, helper_fails):
        tools, patch = _patch_tools(helper_exit=23 if helper_fails else 0)
        with patch:
            if helper_fails:
                with pytest.raises(subprocess.CalledProcessError) as error:
                    install_airflow.install_workspace_without_excluded_providers(
                        {"PATH": str(workspace_bin)}, allow_relock=False
                    )
                assert error.value.returncode == 23
            else:
                install_airflow.install_workspace_without_excluded_providers(
                    {"PATH": str(workspace_bin)}, allow_relock=False
                )

        helper = tools.calls[0]
        assert helper[:4] == [
            "python3",
            str(install_airflow.FILTER_CI_INSTALL_SET),
            "--root",
            str(workspace_bin.parent),
        ]
        # The helper takes the Python version from the interpreter running it, never from the build argument.
        assert not [token for token in helper if token.startswith("--python")]
        if helper_fails:
            assert len(tools.calls) == 1
            return
        export = tools.calls[1]
        assert export[:3] == ["uv", "export", "--frozen"]
        # One --package per kept member is the filter: uv then exports only their closure.
        assert [export[index + 1] for index, token in enumerate(export) if token == "--package"] == [
            "apache-airflow",
            "apache-airflow-providers-kept",
        ]
        for flag in ("--group", "ci-image", "--no-emit-workspace"):
            assert flag in export
        assert "--no-hashes" not in export
        pins_install, editable_install = tools.calls[2], tools.calls[3]
        assert pins_install[-2:] == ["--requirement", export[export.index("--output-file") + 1]]
        assert (
            pins_install[pins_install.index("--config-file") + 1]
            == helper[helper.index("--uv-pip-config") + 1]
        )
        assert editable_install[-4:] == [
            "--editable",
            str(workspace_bin.parent / "kept"),
            "--editable",
            str(workspace_bin.parent / "kept with space"),
        ]
        assert "--require-hashes" in pins_install
        assert "--exact" in pins_install
        for flag in ("--no-deps", "--no-binary", "lxml", "xmlsec"):
            assert flag in pins_install and flag in editable_install
        assert tools.calls[4] == ["uv", "pip", "check", "--python", str(workspace_bin / "python3")]

    @pytest.mark.parametrize("in_virtualenv", [False, True])
    def test_filtered_install_targets_the_virtualenv_when_one_is_active(self, workspace_bin, in_virtualenv):
        """The PROD stage puts the base interpreter ahead of the venv on PATH, so PATH alone is not enough."""
        virtual_env = workspace_bin.parent / "venv"
        environ = {"PATH": str(workspace_bin)}
        if in_virtualenv:
            environ["VIRTUAL_ENV"] = str(virtual_env)
        tools, patch = _patch_tools()
        with patch:
            install_airflow.install_workspace_without_excluded_providers(environ, allow_relock=False)

        expected = str(virtual_env / "bin" / "python") if in_virtualenv else str(workspace_bin / "python3")
        installs = [call for call in tools.calls if call[:2] == ["uv", "pip"]]
        assert installs
        for install in installs:
            assert install[install.index("--python") + 1] == expected

    @pytest.mark.parametrize(
        ("check_exit", "fallback_allowed"), [(0, False), (1, False), (1, True), (2, False), (2, True)]
    )
    def test_frozen_filtered_install_relocks_a_stale_lock_only_when_fallback_is_allowed(
        self, workspace_bin, check_exit, fallback_allowed
    ):
        """`uv export --frozen` exports a stale lock as it stands, so staleness is checked before exporting.

        `uv lock --check` exits 1 for a lock that does not match the manifests and 2 when it cannot check
        at all; only the first may be re-resolved, or a failure to check would read as a stale lock.
        """
        environ = {
            "PATH": str(workspace_bin),
            "AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION": str(fallback_allowed).lower(),
        }
        tools, patch = _patch_tools(check_exit=check_exit)
        failure = None
        with patch:
            try:
                install_airflow.install_workspace_without_excluded_providers(environ, allow_relock=True)
            except install_airflow.InstallationError as error:
                failure = error

        kinds = [call[:2] if call[0] == "uv" else call[:1] for call in tools.calls]
        assert tools.calls[0][:3] == ["uv", "lock", "--check"]
        for call in tools.calls:
            if call[:2] == ["uv", "lock"]:
                assert call[call.index("--python") + 1] == str(workspace_bin / "python3")
                assert {"--no-python-downloads", "--no-managed-python"} <= set(call)
        installed = [["python3"], ["uv", "export"], ["uv", "pip"], ["uv", "pip"], ["uv", "pip"]]
        if check_exit == 0:
            assert failure is None
            assert kinds[1:] == installed
        elif fallback_allowed and check_exit == 1:
            assert failure is None
            # Re-locked before anything is exported from the lock.
            assert kinds[1:] == [["uv", "lock"], *installed]
            assert "--check" not in tools.calls[1]
        else:
            # Nothing is re-locked, exported or installed, and the check's own status survives.
            assert failure is not None
            assert failure.exit_code == check_exit
            assert kinds == [["uv", "lock"]]
            assert ("does not match" if check_exit == 1 else "could not be checked") in str(failure)

    @pytest.mark.parametrize("excludes_running_interpreter", [True, False])
    def test_source_install_follows_the_real_helper(
        self, tmp_path, monkeypatch, excludes_running_interpreter
    ):
        """The installer and the helper agree on the probe's answers and on the helper's options."""
        running = f"{sys.version_info.major}.{sys.version_info.minor}"
        other = f"{sys.version_info.major}.{sys.version_info.minor + 1}"
        workspace = tmp_path / "workspace"
        (workspace / "providers" / "kept").mkdir(parents=True)
        (workspace / "providers" / "excluded").mkdir(parents=True)
        (workspace / "pyproject.toml").write_text(
            '[project]\nname = "apache-airflow"\n'
            '[tool.uv.workspace]\nmembers = [".", "providers/kept", "providers/excluded"]\n'
        )
        (workspace / "providers" / "kept" / "pyproject.toml").write_text(
            '[project]\nname = "apache-airflow-providers-kept"\nrequires-python = ">=3.11"\n'
        )
        (workspace / "providers" / "excluded" / "pyproject.toml").write_text(
            '[project]\nname = "apache-airflow-providers-excluded"\n'
            f'requires-python = ">=3.11,!={running if excludes_running_interpreter else other}.*"\n'
        )
        monkeypatch.chdir(workspace)
        tools, patch = _patch_tools(real_helper=True)
        with patch:
            install_airflow.install_from_sources({}, UV)

        uv_calls = [call for call in tools.calls if call[0] == "uv"]
        if excludes_running_interpreter:
            assert uv_calls[0][:3] == ["uv", "lock", "--check"]
            export = uv_calls[1]
            assert export[:3] == ["uv", "export", "--frozen"]
            assert [export[index + 1] for index, token in enumerate(export) if token == "--package"] == [
                "apache-airflow",
                "apache-airflow-providers-kept",
            ]
            editable_install = uv_calls[3]
            assert [
                Path(editable_install[index + 1]).resolve()
                for index, token in enumerate(editable_install)
                if token == "--editable"
            ] == [workspace.resolve(), (workspace / "providers" / "kept").resolve()]
        else:
            assert uv_calls[0][: len(FROZEN)] == FROZEN


@pytest.mark.parametrize("dockerfile", ["Dockerfile.PROD", "Dockerfile.ci"])
def test_image_includes_filter_helper(dockerfile):
    source = (ROOT / dockerfile).read_text()
    assert 'COPY <<"EOF" /filter_ci_install_set.py\n' in source
    copies = [
        line for line in source.replace("\\\n", "").splitlines() if line.startswith("COPY --from=scripts ")
    ]
    assert any("filter_ci_install_set.py" in line and "/scripts/docker/" in line for line in copies)


class TestInstallFromExternalSpec:
    def test_unsupported_method(self, commands, tmp_path):
        with pytest.raises(install_airflow.InstallationError, match="Supported methods"):
            install_airflow.install_from_external_spec(
                {"AIRFLOW_INSTALLATION_METHOD": "git"}, UV, "", "", tmp_path
            )

    def test_constrained_installation(self, commands, tmp_path):
        install_airflow.install_from_external_spec(
            {"AIRFLOW_INSTALLATION_METHOD": "apache-airflow", "ADDITIONAL_PIP_INSTALL_FLAGS": "--a --b"},
            UV,
            "celery",
            "==3.4.0",
            tmp_path,
        )

        assert commands.calls == [
            [
                *UV.command,
                "install",
                *UV.extra_install_flags,
                "--a",
                "--b",
                "apache-airflow[celery]==3.4.0",
                "--constraint",
                str(tmp_path / "constraints.txt"),
            ]
        ]

    def test_upgrade_reinstalls_airflow(self, tmp_path):
        recorder, patch = _patch_commands(
            stdout={
                ("uv", "pip", "freeze"): "apache-airflow==3.4.0\nrequests==2\napache-airflow-core==3.4.0\n"
            }
        )
        with patch:
            install_airflow.install_from_external_spec(
                {"AIRFLOW_INSTALLATION_METHOD": "apache-airflow", "UPGRADE_RANDOM_INDICATOR_STRING": "x"},
                UV,
                "",
                "",
                tmp_path,
            )

        assert recorder.calls[1] == ["uv", "pip", "uninstall", "apache-airflow", "apache-airflow-core"]
        assert recorder.calls[2][-4:] == ["--upgrade", "--resolution", "highest", "apache-airflow[]"]

    def test_failed_constraints_without_fallback(self, tmp_path):
        recorder, patch = _patch_commands(failing=(("uv", "pip", "install"),))
        with patch, pytest.raises(install_airflow.InstallationError, match="fallback is disabled"):
            install_airflow.install_from_external_spec(
                {"AIRFLOW_INSTALLATION_METHOD": "apache-airflow"}, UV, "", "", tmp_path
            )

    def test_failed_constraints_fall_back(self, tmp_path):
        calls = []

        def fail_first(command, *args, **kwargs):
            calls.append(list(command))
            return subprocess.CompletedProcess(command, 1 if len(calls) == 1 else 0)

        with mock.patch.object(install_airflow.subprocess, "run", autospec=True, side_effect=fail_first):
            install_airflow.install_from_external_spec(
                {
                    "AIRFLOW_INSTALLATION_METHOD": "apache-airflow",
                    "AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION": "true",
                },
                UV,
                "",
                "",
                tmp_path,
            )

        assert "--constraint" not in calls[1]
        assert calls[1][-2:] == ["--upgrade", "apache-airflow[]"]


@pytest.mark.parametrize(
    ("extras", "mysql", "postgres", "expected"),
    [
        pytest.param("mysql", "false", "true", "", id="alone"),
        pytest.param("mysql,async", "false", "true", "async", id="first"),
        pytest.param("async,mysql,ssh", "false", "true", "async,ssh", id="middle"),
        pytest.param("async, mysql", "false", "true", "async", id="last"),
        pytest.param("async,ssh", "false", "false", "async,ssh", id="absent"),
        pytest.param("mysql,async,postgres", "false", "false", "async", id="both-disabled"),
        pytest.param("mysql,postgres", "true", "true", "mysql,postgres", id="both-enabled"),
        pytest.param("async,mysqlx", "false", "true", "async,mysqlx", id="only-exact-names"),
    ],
)
def test_extras_of_disabled_database_clients_are_dropped(extras, mysql, postgres, expected):
    environ = {"AIRFLOW_EXTRAS": extras, "INSTALL_MYSQL_CLIENT": mysql, "INSTALL_POSTGRES_CLIENT": postgres}

    assert install_airflow.get_airflow_extras_without_disabled_clients(environ, verbose=False) == expected


class TestInstallAirflow:
    def test_drops_extras_of_disabled_clients_and_checks(self, commands, tmp_path):
        install_airflow.install_airflow(
            {
                "AIRFLOW_INSTALLATION_METHOD": "apache-airflow",
                "AIRFLOW_EXTRAS": "async,mysql,postgres,ssh",
                "INSTALL_MYSQL_CLIENT": "false",
                "INSTALL_POSTGRES_CLIENT": "true",
            },
            UV,
            "",
            tmp_path,
        )

        assert "apache-airflow[async,postgres,ssh]" in commands.calls[0]
        assert commands.calls[1:] == [PACKAGING_TOOLS, ["pip", "check"]]

    @pytest.mark.usefixtures("no_excluded_providers")
    def test_sources_locked_only_skips_the_checks(self, commands, tmp_path):
        install_airflow.install_airflow(
            {"AIRFLOW_INSTALLATION_METHOD": ".", "INSTALL_LOCKED_THIRD_PARTY_ONLY": "true"}, UV, "", tmp_path
        )

        assert commands.calls[0][:2] == ["uv", "sync"]
        assert PACKAGING_TOOLS not in commands.calls


@pytest.fixture
def context_files(tmp_path, monkeypatch):
    folder = tmp_path / "docker-context-files"
    folder.mkdir()
    monkeypatch.setattr(install_airflow, "DOCKER_CONTEXT_FILES", folder)
    return folder


def test_user_dockerfile_creates_the_placeholder_the_installer_checks():
    user_dockerfile = (SCRIPT_PATH.parents[2] / "Dockerfile").read_text()

    assert f'COPY <<"EOF" /{install_airflow.DOCKER_CONTEXT_FILES_PLACEHOLDER}\n' in user_dockerfile


class TestInstallFromDockerContextFiles:
    def test_requires_the_folder(self, commands, tmp_path, monkeypatch):
        monkeypatch.setattr(install_airflow, "DOCKER_CONTEXT_FILES", tmp_path / "missing")

        with pytest.raises(install_airflow.InstallationError, match="docker-context-files folder"):
            install_airflow.install_from_docker_context_files({}, UV, tmp_path)

    def test_placeholder_without_a_passed_folder_fails_when_installing_from_context(
        self, context_files, commands
    ):
        (context_files / install_airflow.DOCKER_CONTEXT_FILES_PLACEHOLDER).write_text("placeholder")

        with pytest.raises(install_airflow.InstallationError, match="--build-context docker-context-files="):
            install_airflow.install_from_docker_context_files(
                {"INSTALL_DISTRIBUTIONS_FROM_CONTEXT": "true"}, UV, context_files
            )

        assert commands.calls == []

    def test_placeholder_is_fine_when_not_installing_from_context(self, context_files, commands):
        (context_files / install_airflow.DOCKER_CONTEXT_FILES_PLACEHOLDER).write_text("placeholder")

        install_airflow.install_from_docker_context_files(
            {"INSTALL_DISTRIBUTIONS_FROM_CONTEXT": "false"}, UV, context_files
        )

        assert commands.calls == []

    def test_repository_docker_context_files_folder_is_not_a_placeholder(self, context_files, commands):
        # The folder in the Airflow sources, which Dockerfile.PROD copies, holds a .README.md.
        (context_files / ".README.md").write_text("readme")

        install_airflow.install_from_docker_context_files(
            {"INSTALL_DISTRIBUTIONS_FROM_CONTEXT": "true", "AIRFLOW_VERSION": "3.5.0"}, UV, context_files
        )

        assert any(call[-1] == "apache-airflow-core==3.5.0" for call in commands.calls)

    def test_installs_the_distributions_found(self, context_files, tmp_path):
        (context_files / "apache_airflow-3.5.0-py3-none-any.whl").write_text("")
        (context_files / "apache_airflow_providers_ssh-4.0.0-py3-none-any.whl").write_text("")
        recorder, patch = _patch_commands(
            stdout={
                (
                    "python",
                    str(install_airflow.SCRIPTS_DIR / "get_distribution_specs.py"),
                    str(context_files / "apache_airflow-3.5.0-py3-none-any.whl"),
                ): "apache-airflow[ssh] @ file:///a.whl\n",
                (
                    "python",
                    str(install_airflow.SCRIPTS_DIR / "get_distribution_specs.py"),
                    str(context_files / "apache_airflow_providers_ssh-4.0.0-py3-none-any.whl"),
                ): "apache-airflow-providers-ssh @ file:///p.whl\n",
            }
        )
        with patch:
            install_airflow.install_from_docker_context_files(
                {
                    "AIRFLOW_EXTRAS": "ssh",
                    "INSTALL_MYSQL_CLIENT": "true",
                    "INSTALL_POSTGRES_CLIENT": "true",
                    "AIRFLOW_VERSION": "3.5.0",
                },
                UV,
                tmp_path,
            )

        install = next(
            call for call in recorder.calls if call[-1] == "apache-airflow-providers-ssh @ file:///p.whl"
        )
        assert install[-3:] == [
            "apache-airflow[ssh] @ file:///a.whl",
            "apache-airflow-core==3.5.0",
            "apache-airflow-providers-ssh @ file:///p.whl",
        ]
        assert recorder.calls[-2:] == [PACKAGING_TOOLS, ["pip", "check"]]

    def test_uses_the_constraints_in_the_folder(self, context_files, tmp_path):
        local = context_files / f"constraints-{PYTHON}" / f"constraints-{PYTHON}.txt"
        local.parent.mkdir()
        local.write_text("a==1\n")
        recorder, patch = _patch_commands()
        with patch:
            install_airflow.install_from_docker_context_files(
                {
                    "USE_CONSTRAINTS_FOR_CONTEXT_DISTRIBUTIONS": "true",
                    "AIRFLOW_CONSTRAINTS_MODE": "constraints",
                },
                UV,
                tmp_path,
            )

        assert ["--upgrade", "--constraint", str(local)] == recorder.calls[1][
            len(UV.command) + 1 + len(UV.extra_install_flags) :
        ]
        assert (tmp_path / "constraints.txt").read_text() == "a==1\n"

    def test_failed_installation_without_fallback(self, context_files, tmp_path):
        def fail_distributions(command, *args, **kwargs):
            returncode = 1 if command[-1] != "packaging" and "install" in command else 0
            if kwargs.get("check") and returncode:
                raise subprocess.CalledProcessError(returncode, command)
            return subprocess.CompletedProcess(command, returncode, stdout="")

        with (
            mock.patch.object(
                install_airflow.subprocess, "run", autospec=True, side_effect=fail_distributions
            ),
            pytest.raises(install_airflow.InstallationError, match="fallback is disabled"),
        ):
            install_airflow.install_from_docker_context_files({"AIRFLOW_VERSION": "3.5.0"}, UV, tmp_path)

    def test_installs_other_distributions_without_dependencies(self, context_files, commands):
        (context_files / "requests-2.0-py3-none-any.whl").write_text("")
        (context_files / "apache_airflow-3.5.0-py3-none-any.whl").write_text("")

        install_airflow.install_all_other_distributions_from_docker_context_files(UV, {})

        assert commands.calls[0][-4:] == [
            "--force-reinstall",
            "--no-deps",
            "--no-index",
            str(context_files / "requests-2.0-py3-none-any.whl"),
        ]
        assert commands.calls[1] == PACKAGING_TOOLS

    def test_no_other_distributions(self, context_files, commands):
        install_airflow.install_all_other_distributions_from_docker_context_files(UV, {})

        assert commands.calls == []


class TestInstallAdditionalDependencies:
    def test_requires_dependencies(self, commands):
        with pytest.raises(install_airflow.InstallationError, match="ADDITIONAL_PYTHON_DEPS: Should be set"):
            install_airflow.install_additional_dependencies({"ADDITIONAL_PYTHON_DEPS": " "}, UV)

    @pytest.mark.parametrize(
        ("environ", "expected_upgrade_flags"),
        [
            pytest.param({}, ["--upgrade"], id="only-if-needed"),
            pytest.param(
                {"UPGRADE_RANDOM_INDICATOR_STRING": "x"},
                ["--upgrade", "--resolution", "highest"],
                id="upgrade",
            ),
        ],
    )
    def test_installs_them(self, commands, environ, expected_upgrade_flags):
        install_airflow.install_additional_dependencies({"ADDITIONAL_PYTHON_DEPS": "a==1  b", **environ}, UV)

        assert commands.calls[0] == [
            *UV.command,
            "install",
            *UV.extra_install_flags,
            *expected_upgrade_flags,
            "a==1",
            "b",
        ]
        assert commands.calls[1:] == [PACKAGING_TOOLS, ["pip", "check"]]


class TestMain:
    def test_usage(self, capsys):
        assert install_airflow.main([], {}) == 2

    def test_installation_error_exits_with_1(self, capsys):
        assert install_airflow.main(["airflow"], {}) == 1
        assert "AIRFLOW_USE_UV: Should be set" in capsys.readouterr().err

    def test_installation_error_exits_with_its_code(self, capsys):
        error = install_airflow.InstallationError("probe failed", exit_code=23)
        with mock.patch.object(install_airflow, "get_packaging_tool", autospec=True, side_effect=error):
            assert install_airflow.main(["airflow"], {}) == 23
        assert "probe failed" in capsys.readouterr().err

    def test_failed_command_exits_with_its_code(self, tmp_path):
        environ = {
            "AIRFLOW_USE_UV": "true",
            "HOME": str(tmp_path),
            "ADDITIONAL_PYTHON_DEPS": "a",
            "AIRFLOW_CONSTRAINTS_LOCATION": "https://example.com/c.txt",
        }

        def fail_install(command, *args, **kwargs):
            if command[:3] == ["uv", "pip", "install"]:
                raise subprocess.CalledProcessError(3, command)
            return subprocess.CompletedProcess(command, 0, stdout="")

        with mock.patch.object(install_airflow.subprocess, "run", autospec=True, side_effect=fail_install):
            assert install_airflow.main(["additional-dependencies"], environ) == 3
        assert "UV_CONCURRENT_DOWNLOADS" in environ
