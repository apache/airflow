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
from check_shared_imports_in_devel_common import check_file_for_shared_imports


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        pytest.param(
            "from airflow_shared.secrets_masker import DEFAULT_SENSITIVE_FIELDS\n",
            [(1, "from airflow_shared.secrets_masker import DEFAULT_SENSITIVE_FIELDS")],
            id="from-import-shared-submodule",
        ),
        pytest.param(
            "import airflow_shared.module_loading\n",
            [(1, "import airflow_shared.module_loading")],
            id="import-shared-submodule",
        ),
        pytest.param(
            "from airflow_shared import module_loading\n",
            [(1, "from airflow_shared import module_loading")],
            id="from-shared-package",
        ),
        pytest.param(
            "def f():\n    from airflow_shared.module_loading import import_string\n",
            [(2, "from airflow_shared.module_loading import import_string")],
            id="local-import",
        ),
        pytest.param(
            "from airflow._shared.secrets_masker import DEFAULT_SENSITIVE_FIELDS\n",
            [],
            id="vendored-core-copy-allowed",
        ),
        pytest.param(
            "from airflow.sdk._shared.module_loading import import_string\n",
            [],
            id="vendored-sdk-copy-allowed",
        ),
        pytest.param(
            "import airflow_shared_extras\n",
            [],
            id="name-prefix-only-allowed",
        ),
        pytest.param(
            "from airflow_shared.module_loading import import_string  # noqa: DEVC001\n",
            [],
            id="nocheck-marker",
        ),
    ],
)
def test_check_file_for_shared_imports(tmp_path: Path, code: str, expected: list[tuple[int, str]]):
    file_path = tmp_path / "example.py"
    file_path.write_text(code)
    assert check_file_for_shared_imports(file_path) == expected
