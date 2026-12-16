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
"""The release smoke test of the first run of a user: `uvx airflow bootstrap demo`, from the wheels under test."""

from __future__ import annotations

import argparse
import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest
from helpers import REPO_ROOT, SMOKE_SCRIPT, hermetic_environment, run


@pytest.fixture(scope="module")
def smoke_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("verify_airflow_alias", SMOKE_SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_uvx_bootstrap_demo_runs_and_reruns_one_task(
    pool_a: Path, version_a: str, test_python: str, tmp_path: Path
):
    env = hermetic_environment(tmp_path / "home", tmp_path / "cache")
    # The script chooses its own caches and Python, and gets its sources from the arguments only.
    env = {key: value for key, value in env.items() if not key.startswith(("UV_", "PIP_"))}

    result = run(
        [
            sys.executable,
            SMOKE_SCRIPT,
            "--find-links",
            pool_a,
            "--no-index",
            "--version",
            version_a,
            "--python",
            test_python,
        ],
        env=env,
        cwd=REPO_ROOT,
        check=False,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert f"OK: uvx airflow bootstrap demo works with airflow=={version_a}" in result.stdout
    assert "total: 12" in result.stdout


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        pytest.param("3.5.0", False, id="release"),
        pytest.param("3.5.0.post1", False, id="post-release"),
        pytest.param("3.5.0+abc", False, id="local-version-with-letters"),
        pytest.param("3.5.0a1", True, id="alpha"),
        pytest.param("3.5.0b2", True, id="beta"),
        pytest.param("3.5.0rc1", True, id="release-candidate"),
        pytest.param("3.5.0.dev0", True, id="development"),
    ],
)
def test_only_a_pre_release_is_installed_with_pre_releases_allowed(
    smoke_script: ModuleType, version: str, expected: bool
):
    assert smoke_script.is_prerelease(version) is expected


@pytest.mark.parametrize("no_index", [pytest.param(False, id="pypi"), pytest.param(True, id="no-index")])
def test_settings_of_the_machine_do_not_reach_the_smoke_test(
    smoke_script: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, no_index: bool
):
    dropped = {
        "UV_DEFAULT_INDEX": "http://127.0.0.1:9/simple",
        "UV_INDEX": "internal=http://127.0.0.1:9/simple",
        "UV_INDEX_URL": "http://127.0.0.1:9/simple",
        "UV_EXTRA_INDEX_URL": "http://127.0.0.1:9/simple",
        "UV_FIND_LINKS": "/somewhere",
        "UV_PRERELEASE": "allow",
        "UV_RESOLUTION": "lowest",
        "PIP_INDEX_URL": "http://127.0.0.1:9/simple",
        "AIRFLOW_HOME": "/somewhere",
        "AIRFLOW__CORE__DAGS_FOLDER": "/somewhere",
        "PYTHONPATH": "/somewhere",
        "PYTHONHOME": "/somewhere",
        "PYTHONUSERBASE": "/somewhere",
        "VIRTUAL_ENV": "/somewhere",
    }
    for name, value in dropped.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("UV_NATIVE_TLS", "true")
    arguments = argparse.Namespace(find_links=[], no_index=no_index, python=None, version="3.5.0")

    env = smoke_script.build_environment(tmp_path, arguments)

    assert not set(dropped) & set(env)
    assert env["UV_NATIVE_TLS"] == "true"
    assert env["UV_NO_CONFIG"] == "1"
    assert env["UV_CACHE_DIR"] == str(tmp_path / "uv-cache")


def test_a_uv_command_that_does_not_finish_fails_the_smoke_test(smoke_script: ModuleType, tmp_path: Path):
    fake_uv = tmp_path / "bin" / "uv"
    fake_uv.parent.mkdir()
    fake_uv.write_text("#!/bin/sh\nexec sleep 60\n")
    fake_uv.chmod(0o755)
    env = {"PATH": f"{fake_uv.parent}{os.pathsep}/usr/bin{os.pathsep}/bin"}

    with pytest.raises(smoke_script.SmokeTestFailure, match="did not finish in 1 seconds"):
        smoke_script.run_uv(["run", "pipeline.py"], cwd=tmp_path, env=env, timeout=1)
