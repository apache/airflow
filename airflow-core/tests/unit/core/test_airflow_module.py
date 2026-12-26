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

import pytest

import airflow
from airflow.exceptions import AirflowException


def test_deprecated_exception():
    from airflow.utils.deprecation_tools import DeprecatedImportWarning

    warning_pattern = "Import 'AirflowException' directly from the airflow module is deprecated"
    with pytest.warns(DeprecatedImportWarning, match=warning_pattern):
        # If there is no warning, then most possible it imported somewhere else.
        assert getattr(airflow, "AirflowException") is AirflowException


def test_dir_exposes_lazy_imports():
    """dir(airflow) must list the lazy imports so REPLs, IDEs and tooling can
    discover the public API before each name is first accessed (PEP-562
    pairs __getattr__ with __dir__)."""
    expected = set(airflow.__lazy_imports)
    missing = expected - set(dir(airflow))
    assert missing == set(), f"lazy imports missing from dir(): {sorted(missing)}"


def test_lazy_imports_resolve():
    """Every name in __lazy_imports must resolve cleanly so introspection tools
    like inspect.getmembers(airflow) do not fail on stale entries."""
    import inspect
    import warnings

    from airflow.utils.deprecation_tools import DeprecatedImportWarning

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecatedImportWarning)
        for name in airflow.__lazy_imports:
            getattr(airflow, name)
        members = dict(inspect.getmembers(airflow))
        assert set(airflow.__lazy_imports) <= set(members)
