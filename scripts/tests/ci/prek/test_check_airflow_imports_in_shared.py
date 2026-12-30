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

from pathlib import Path

import pytest
from check_airflow_imports_in_shared import check_file_for_prohibited_imports


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        pytest.param(
            "import importlib\nimportlib.import_module('airflow.configuration')",
            [(2, "importlib.import_module('airflow.configuration')")],
            id="importlib",
        ),
        pytest.param(
            "import importlib as loader\nloader.import_module('airflow.sdk.configuration')",
            [(2, "loader.import_module('airflow.sdk.configuration')")],
            id="importlib-alias",
        ),
        pytest.param(
            "import importlib.metadata\nimportlib.import_module('airflow.sdk.configuration')",
            [(2, "importlib.import_module('airflow.sdk.configuration')")],
            id="importlib-submodule",
        ),
        pytest.param(
            "from importlib import import_module as load\nload(name='airflow.configuration')",
            [(2, "load(name='airflow.configuration')")],
            id="import-module-alias",
        ),
        pytest.param(
            "__import__('airflow.sdk.configuration')",
            [(1, "__import__('airflow.sdk.configuration')")],
            id="builtin",
        ),
        pytest.param(
            "from builtins import __import__ as load\nload('airflow.configuration')",
            [(2, "load('airflow.configuration')")],
            id="builtin-alias",
        ),
        pytest.param(
            "from importlib import import_module\nimport_module('airflow._shared.configuration')",
            [],
            id="allowed-shared-module",
        ),
        pytest.param(
            "import importlib\nimportlib.import_module('.configuration', 'airflow_shared')",
            [],
            id="relative-module",
        ),
        pytest.param(
            "from importlib import import_module\nimport_module(module_name)",
            [],
            id="computed-module-name",
        ),
        pytest.param(
            "from other import import_module\nimport_module('airflow.configuration')",
            [],
            id="unrelated-function",
        ),
        pytest.param(
            "from importlib import import_module as load\ndef f(load):\n    load('airflow.configuration')",
            [],
            id="shadowed-alias",
        ),
        pytest.param(
            "import importlib\nimportlib = other_loader\nimportlib.import_module('airflow.configuration')",
            [],
            id="reassigned-importlib",
        ),
        pytest.param(
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    __import__('airflow.configuration')",
            [],
            id="type-check-only",
        ),
        pytest.param(
            "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n"
            "    from airflow import configuration\n"
            "else:\n"
            "    __import__('airflow.configuration')",
            [(5, "__import__('airflow.configuration')")],
            id="type-check-else-runs-at-runtime",
        ),
    ],
)
def test_dynamic_imports(tmp_path: Path, code: str, expected: list[tuple[int, str]]):
    file_path = tmp_path / "example.py"
    file_path.write_text(code, encoding="utf-8")
    assert check_file_for_prohibited_imports(file_path) == expected
