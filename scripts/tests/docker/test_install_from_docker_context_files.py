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

import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
INSTALLER = ROOT / "scripts" / "docker" / "install_from_docker_context_files.sh"
FUNCTION = "install_all_other_distributions_from_docker_context_files"


def _run_reinstall_function(tmp_path: Path, file_names: list[str]) -> list[str]:
    """Run the function against a fake docker-context-files folder and return what it passes to the installer."""
    context_files = tmp_path / "context"
    context_files.mkdir()
    for file_name in file_names:
        (context_files / file_name).touch()

    source = INSTALLER.read_text(encoding="utf-8")
    function = re.search(rf"^function {FUNCTION}\(\) \{{\n.*?^\}}\n", source, flags=re.MULTILINE | re.DOTALL)
    assert function is not None
    assert "/docker-context-files/" in function.group()
    function_source = function.group().replace("/docker-context-files/", f"{context_files}/")

    packaging_tool = tmp_path / "packaging-tool"
    packaging_tool.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@"\n', encoding="utf-8")
    packaging_tool.chmod(0o755)
    script = (
        "set -euo pipefail\n"
        "function common::install_packaging_tools() { :; }\n"
        f"{function_source}\n"
        f"{FUNCTION} 2>/dev/null\n"
    )
    result = subprocess.run(
        ["bash", "-c", script],
        check=True,
        capture_output=True,
        text=True,
        env={
            "PATH": "/usr/bin:/bin",
            "PACKAGING_TOOL_CMD": str(packaging_tool),
            "EXTRA_INSTALL_FLAGS": "",
            "ADDITIONAL_PIP_INSTALL_FLAGS": "",
            "COLOR_BLUE": "",
            "COLOR_RESET": "",
        },
    )
    return [Path(line).name for line in result.stdout.splitlines() if line.startswith(str(context_files))]


def test_airflow_alias_is_not_reinstalled_with_the_other_distributions(tmp_path):
    reinstalled = _run_reinstall_function(
        tmp_path,
        [
            "apache_airflow-3.5.0-py3-none-any.whl",
            "apache_airflow_core-3.5.0-py3-none-any.whl",
            "airflow-3.5.0-py3-none-any.whl",
            "airflow-3.5.0.tar.gz",
            "airflow-3.5.0rc1-py3-none-any.whl",
            "other_package-1.0-py3-none-any.whl",
            "airflow_code_editor-1.2.tar.gz",
        ],
    )

    assert sorted(reinstalled) == ["airflow_code_editor-1.2.tar.gz", "other_package-1.0-py3-none-any.whl"]
