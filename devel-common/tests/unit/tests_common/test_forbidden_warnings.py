#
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

import types

import pytest
from _pytest.config.findpaths import ConfigValue

from tests_common._internals.forbidden_warnings import ForbiddenWarningsPlugin


def _make_plugin(tmp_path, ignores: list[str] | None = None) -> ForbiddenWarningsPlugin:
    ignore_file = tmp_path / "deprecations_ignore.yml"
    ignore_file.write_text("\n".join(f"- {entry}" for entry in (ignores or [])) or "[]\n", encoding="utf-8")
    config = types.SimpleNamespace(
        inicfg={
            "airflow_deprecations_ignore": ConfigValue(value=str(ignore_file), origin="override", mode="ini")
        }
    )
    return ForbiddenWarningsPlugin(
        config=config,  # type: ignore[arg-type]
        forbidden_warnings=("DeprecationWarning",),
    )


class _DummyItem:
    def __init__(self, nodeid: str) -> None:
        self.nodeid = nodeid
        self.markers: list[tuple[object, bool]] = []

    def add_marker(self, marker: object, append: bool = True) -> None:
        self.markers.append((marker, append))


class TestForbiddenWarningsPluginExclusions:
    @pytest.mark.parametrize(
        "nodeid",
        [
            "tests/system/example_empty.py::test_run",
            "airflow-core/tests/system/example_empty.py::test_run",
            "providers/google/tests/system/google/cloud/bigquery/example_bigquery_to_bigquery.py::test_run",
            "providers/amazon/tests/integration/aws/test_emr.py::test_run",
            "airflow-core/tests/dags/test_dag.py::test_parse",
            "airflow-core/tests/models/test_dagbag.py::TestDagBag::test_load_subdags",
            "airflow-core/tests/models/test_dagbag.py::TestDagBag::test_load_subdags[param]",
            "providers/google/tests/unit/google/cloud/hooks/test_bigquery.py::test_legacy",
        ],
    )
    def test_excluded_nodeids_do_not_get_forbidden_warning_markers(self, tmp_path, nodeid: str) -> None:
        plugin = _make_plugin(
            tmp_path,
            ignores=[
                "tests/models/test_dagbag.py::TestDagBag::test_load_subdags",
                "providers/google/tests/unit/google/cloud/hooks/test_bigquery.py::test_legacy",
            ],
        )
        item = _DummyItem(nodeid)

        plugin.pytest_itemcollected(item)  # type: ignore[arg-type]

        assert item.markers == []

    @pytest.mark.parametrize(
        "nodeid",
        [
            "airflow-core/tests/unit/models/test_dag.py::test_valid",
            "providers/google/tests/unit/google/cloud/hooks/test_bigquery.py::test_other",
            "providers/amazon/my_tests/system/example.py::test_run",
            "airflow-core/tests/unit/test_param.py::test_case[tests/system/]",
        ],
    )
    def test_non_excluded_nodeids_get_forbidden_warning_markers(self, tmp_path, nodeid: str) -> None:
        plugin = _make_plugin(tmp_path)
        item = _DummyItem(nodeid)

        plugin.pytest_itemcollected(item)  # type: ignore[arg-type]

        assert len(item.markers) == 1
        marker, append = item.markers[0]
        assert append is False
        assert marker.name == "filterwarnings"  # type: ignore[attr-defined]
        assert marker.args == ("error::DeprecationWarning",)  # type: ignore[attr-defined]
