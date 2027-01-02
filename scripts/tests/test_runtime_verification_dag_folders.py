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

import json
import os
import subprocess
from pathlib import Path

import pytest

START = Path(__file__).resolve().parents[2] / ".agents/skills/airflow-runtime-verification/scripts/start.sh"


@pytest.mark.parametrize(
    ("run", "options", "expected_folder", "all_admins"),
    [
        ("first", [], "/files/verify/first/dags", "True"),
        ("second", ["--require-login"], "/files/verify/second/dags", ""),
    ],
)
def test_start_uses_run_dag_folder(tmp_path, run, options, expected_folder, all_admins):
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    (tmp_path / "airflow-core").mkdir()
    docker = """
case "$1" in
    info) echo test-daemon ;;
    ps) echo test-container ;;
    inspect) echo "$PWD/airflow-core" ;;
    *) exit 1 ;;
esac
"""
    # Simulate Breeze setting its defaults and loading a saved bundle before the container command.
    breeze = """
export AIRFLOW__CORE__DAGS_FOLDER=/files/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=True
unset AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[{"name":"shared","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{"path":"/files/dags"}}]'
exec bash -c "$(sed 's|/files/|./files/|g' <<< "${!#}")"
"""
    airflow = """
echo "$AIRFLOW__CORE__DAGS_FOLDER"
echo "$AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"
echo "$AIRFLOW__CORE__LOAD_EXAMPLES"
echo "$AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS"
"""
    for name, command in {"docker": docker, "uv": "exit 0", "breeze": breeze, "airflow": airflow}.items():
        executable = tmp_path / name
        executable.write_text(f"#!/usr/bin/env bash\n{command}\n")
        executable.chmod(0o755)

    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}", "DOCKER_HOST": "unix:///fixture/docker.sock"}
    subprocess.run([START, run, *options], cwd=tmp_path, env=env, check=True)

    run_dir = tmp_path / "files" / "verify" / run
    folder, bundles, examples, admins = (run_dir / "standalone.log").read_text().splitlines()
    assert folder == expected_folder
    assert (run_dir / "dags").is_dir()
    assert json.loads(bundles) == [
        {
            "name": "dags-folder",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {},
        }
    ]
    assert examples == "False"
    assert admins == all_admins
