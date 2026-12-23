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

import subprocess
import sys
from unittest import mock

import pytest
from click import ClickException

from docs import build_docs


@mock.patch.object(subprocess, "run", autospec=True)
def test_check_pagefind_once_for_all_packages(mock_run):
    build_docs.check_pagefind(["task-sdk", "apache-airflow", "helm-chart"])

    mock_run.assert_called_once_with(
        [sys.executable, "-m", "pagefind", "--version"], check=True, timeout=10, stdout=subprocess.DEVNULL
    )


@mock.patch.object(subprocess, "run", autospec=True)
def test_check_pagefind_skips_packages_without_search(mock_run):
    build_docs.check_pagefind(["task-sdk", "apache-airflow-mypy"])

    mock_run.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [
        subprocess.CalledProcessError(-4, "pagefind"),
        subprocess.TimeoutExpired("pagefind", 10),
        OSError("cannot start"),
    ],
)
@mock.patch.object(subprocess, "run", autospec=True)
def test_check_pagefind_reports_startup_failure(mock_run, error):
    mock_run.side_effect = error

    with pytest.raises(ClickException, match="PAGEFIND_BINARY_PATH"):
        build_docs.check_pagefind(["apache-airflow-providers-amazon"])
