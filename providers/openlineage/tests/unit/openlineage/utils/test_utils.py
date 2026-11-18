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

import datetime
import enum
import pathlib
import pickle
import threading
from decimal import Decimal
from types import SimpleNamespace
from unittest import mock
from unittest.mock import MagicMock, PropertyMock, patch
from uuid import UUID, uuid4

import attrs
import pendulum
import pytest
from openlineage.client.facet_v2 import parent_run
from sqlalchemy.orm.exc import DetachedInstanceError
from uuid6 import uuid7

from airflow import DAG
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance, TaskInstanceState
from airflow.providers.common.compat.assets import Asset, AssetAlias
from airflow.providers.common.compat.sdk import BaseOperator, TaskGroup, task, task_group, timezone
from airflow.providers.openlineage.conf import namespace
from airflow.providers.openlineage.plugins.facets import AirflowDagRunFacet, AirflowJobFacet
from airflow.providers.openlineage.utils.utils import (
    _MAX_DOC_BYTES,
    AssetInfo,
    DagInfo,
    DagRunInfo,
    InfoJsonEncodable,
    OutletPartitionKeys,
    TaskGroupInfo,
    TaskInfo,
    TaskInfoComplete,
    TaskInstanceInfo,
    TaskInstancePosition,
    _build_labeled_edge_map,
    _convert_to_json_safe,
    _extract_ol_info_from_asset_event,
    _get_ol_job_dependencies_from_asset_events,
    _get_openlineage_data_from_dagrun_conf,
    _get_task_groups_details,
    _get_tasks_details,
    _truncate_string_to_byte_size,
    build_dag_run_ol_run_id,
    build_partitioned_output_dataset,
    build_task_event_job_facets,
    build_task_event_run_facets,
    build_task_instance_ol_run_id,
    get_airflow_dag_run_facet,
    get_airflow_job_facet,
    get_airflow_mapped_task_facet,
    get_airflow_run_facet,
    get_airflow_state_run_facet,
    get_asset_infos,
    get_dag_documentation,
    get_dag_job_dependency_facet,
    get_dag_parent_run_facet,
    get_dag_run_dag_and_task_from_ti,
    get_fully_qualified_class_name,
    get_job_name,
    get_operator_class,
    get_operator_provider_version,
    get_orm_task_instance_positions,
    get_outlet_partition_keys,
    get_parent_information_from_dagrun_conf,
    get_resolved_asset_ref,
    get_root_information_from_dagrun_conf,
    get_runtime_outlet_assets,
    get_task_documentation,
    get_task_instance_map_index,
    get_task_instance_position,
    get_task_instance_run_id,
    get_task_loop_info,
    get_task_parent_run_facet,
    get_user_provided_run_facets,
    is_dag_run_asset_triggered,
    is_valid_uuid,
    prefetch_asset_refs,
    translate_airflow_asset,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.timetables.events import EventsTimetable
from airflow.timetables.trigger import CronTriggerTimetable
from airflow.utils.edgemodifier import Label
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunType

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.compat import BashOperator, OperatorSerialization, PythonOperator
from tests_common.test_utils.dag import create_scheduler_dag
from tests_common.test_utils.mock_operators import MockOperator
from tests_common.test_utils.taskinstance import create_task_instance
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_3_PLUS,
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)

BASH_OPERATOR_PATH = "airflow.providers.standard.operators.bash"
PYTHON_OPERATOR_PATH = "airflow.providers.standard.operators.python"

if AIRFLOW_V_3_4_PLUS:
    from airflow.models.dagbag import DBDagBag
    from airflow.models.dynamic_region import DynamicRegion
    from airflow.models.task_coordinates import TaskCoordinateResolver
    from airflow.sdk import LoopDecision
    from airflow.sdk.definitions._internal.loop import LoopGateOperator, create_loop
    from airflow.sdk.execution_time.loop import LoopMaxIterationsExceeded, execute_loop_gate
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
_UTILS = "airflow.providers.openlineage.utils.utils"


def _asset_alias_event_supports_dest_asset_extra() -> bool:
    """
    ``AssetAliasEvent.dest_asset_extra`` was added in Airflow 3.1.4 (and 3.2+).

    Earlier 3.0.x / 3.1.0-3.1.3 builds only expose ``extra`` on the event. The merge-behavior
    tests below are skipped on those versions; ``get_runtime_outlet_assets`` uses ``getattr``
    with a ``{}`` fallback in production, so the runtime code still works there — it just
    doesn't have per-asset extras to merge.
    """
    if not AIRFLOW_V_3_0_PLUS:
        return False
    try:
        import attrs

        from airflow.sdk.definitions.asset import AssetAliasEvent

        return "dest_asset_extra" in attrs.fields_dict(AssetAliasEvent)
    except Exception:
        return False


_ALIAS_EVENT_HAS_DEST_ASSET_EXTRA = _asset_alias_event_supports_dest_asset_extra()


class CustomOperatorForTest(BashOperator):
    pass


class CustomOperatorFromEmpty(EmptyOperator):
    pass


@pytest.mark.db_test
def test_get_airflow_job_facet():
    with DAG(dag_id="dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        task_0 = BashOperator(task_id="task_0", bash_command="exit 0;")

        with TaskGroup("section_1", prefix_group_id=True):
            task_10 = PythonOperator(task_id="task_3", python_callable=lambda: 1)

        task_0 >> task_10

    dagrun_mock = MagicMock(DagRun)
    dagrun_mock.dag = dag

    result = get_airflow_job_facet(dagrun_mock)
    assert result == {
        "airflow": AirflowJobFacet(
            taskTree={},
            taskGroups={
                "section_1": {
                    "parent_group": None,
                    "is_mapped": False,
                    "is_loop": False,
                    "parse_time_mapped_count": None,
                    "ui_color": "CornflowerBlue",
                    "ui_fgcolor": "#000",
                    "ui_label": "section_1",
                    "downstream_task_edges": {},
                    "downstream_group_edges": {},
                }
            },
            tasks={
                "task_0": {
                    "operator": f"{BASH_OPERATOR_PATH}.BashOperator",
                    "task_group": None,
                    "loop_group": None,
                    "is_mapped": False,
                    "parse_time_mapped_count": None,
                    "trigger_rule": "all_success",
                    "depends_on_past": False,
                    "retries": 0,
                    "emits_ol_events": True,
                    "ui_color": "#f0ede4",
                    "ui_fgcolor": "#000",
                    "ui_label": "task_0",
                    "is_setup": False,
                    "is_teardown": False,
                    "downstream_task_ids": ["section_1.task_3"],
                    "downstream_task_edges": {},
                    "downstream_group_edges": {},
                },
                "section_1.task_3": {
                    "operator": f"{PYTHON_OPERATOR_PATH}.PythonOperator",
                    "task_group": "section_1",
                    "loop_group": None,
                    "is_mapped": False,
                    "parse_time_mapped_count": None,
                    "trigger_rule": "all_success",
                    "depends_on_past": False,
                    "retries": 0,
                    "emits_ol_events": True,
                    "ui_color": "#ffefeb",
                    "ui_fgcolor": "#000",
                    "ui_label": "task_3",
                    "is_setup": False,
                    "is_teardown": False,
                    "downstream_task_ids": [],
                    "downstream_task_edges": {},
                    "downstream_group_edges": {},
                },
            },
        )
    }


@pytest.mark.db_test
def test_get_airflow_dag_run_facet():
    with DAG(
        dag_id="dag",
        schedule="@once",
        start_date=datetime.datetime(2024, 6, 1),
        tags=["test"],
    ) as dag:
        task_0 = BashOperator(task_id="task_0", bash_command="exit 0;")

        with TaskGroup("section_1", prefix_group_id=True):
            task_10 = PythonOperator(task_id="task_3", python_callable=lambda: 1)

        task_0 >> task_10

    dagrun_mock = MagicMock(DagRun)
    dagrun_mock.dag = dag
    dagrun_mock.conf = {}
    dagrun_mock.clear_number = 0
    dagrun_mock.dag_id = dag.dag_id
    dagrun_mock.data_interval_start = datetime.datetime(2024, 6, 1, 1, 2, 3, tzinfo=datetime.UTC)
    dagrun_mock.data_interval_end = datetime.datetime(2024, 6, 1, 2, 3, 4, tzinfo=datetime.UTC)
    dagrun_mock.external_trigger = True
    dagrun_mock.run_id = "manual_2024-06-01T00:00:00+00:00"
    dagrun_mock.run_type = DagRunType.MANUAL
    dagrun_mock.execution_date = datetime.datetime(2024, 6, 1, 1, 2, 4, tzinfo=datetime.UTC)
    dagrun_mock.logical_date = datetime.datetime(2024, 6, 1, 1, 2, 4, tzinfo=datetime.UTC)
    dagrun_mock.run_after = datetime.datetime(2024, 6, 1, 1, 2, 4, tzinfo=datetime.UTC)
    dagrun_mock.start_date = datetime.datetime(2024, 6, 1, 1, 2, 4, tzinfo=datetime.UTC)
    dagrun_mock.end_date = datetime.datetime(2024, 6, 1, 1, 2, 14, 34172, tzinfo=datetime.UTC)
    dagrun_mock.triggering_user_name = "user1"
    dagrun_mock.triggered_by = "something"
    dagrun_mock.note = "note"
    dagrun_mock.partition_key = "some_partition_key"
    dagrun_mock.partition_date = datetime.datetime(2024, 6, 1, 2, 3, 34, tzinfo=datetime.UTC)
    dagrun_mock.dag_versions = [
        MagicMock(
            bundle_name="bundle_name",
            bundle_version="bundle_version",
            id="version_id",
            version_number="version_number",
            version_data={"some": "data"},
        )
    ]
    dagrun_mock.deadlines = []

    result = get_airflow_dag_run_facet(dagrun_mock)

    expected_dag_info = {
        "dag_id": "dag",
        "description": None,
        "fileloc": pathlib.Path(__file__).resolve().as_posix(),
        "owner": "airflow",
        "timetable": {},
        "timetable_summary": "@once",
        "start_date": "2024-06-01T00:00:00+00:00",
        "tags": "['test']",
        "owner_links": {},
    }
    if hasattr(dag, "schedule_interval"):  # Airflow 2 compat.
        expected_dag_info["schedule_interval"] = "@once"

    optional_result = {}
    if AIRFLOW_V_3_2_PLUS:
        optional_result["note"] = "note"

    if AIRFLOW_V_3_3_PLUS:
        optional_result["dag_version_data"] = {"some": "data"}

    assert result == {
        "airflowDagRun": AirflowDagRunFacet(
            dag=expected_dag_info,
            dagRun={
                "conf": {},
                "clear_number": 0,
                "dag_id": "dag",
                "data_interval_start": "2024-06-01T01:02:03+00:00",
                "data_interval_end": "2024-06-01T02:03:04+00:00",
                "external_trigger": True,
                "run_id": "manual_2024-06-01T00:00:00+00:00",
                "run_type": DagRunType.MANUAL,
                "start_date": "2024-06-01T01:02:04+00:00",
                "end_date": "2024-06-01T01:02:14.034172+00:00",
                "duration": 10.034172,
                "deadlines": None,
                "execution_date": "2024-06-01T01:02:04+00:00",
                "logical_date": "2024-06-01T01:02:04+00:00",
                "run_after": "2024-06-01T01:02:04+00:00",
                "dag_bundle_name": "bundle_name",
                "dag_bundle_version": "bundle_version",
                "dag_version_id": "version_id",
                "dag_version_number": "version_number",
                "dag_team_name": None,
                "triggering_user_name": "user1",
                "partition_key": "some_partition_key",
                "partition_date": "2024-06-01T02:03:34+00:00",
                "triggered_by": "something",
                "note": None,
                "dag_version_data": None,
                **optional_result,
            },
        )
    }


@pytest.mark.parametrize(
    ("dag_run_attrs", "expected_duration"),
    (
        ({"start_date": None, "end_date": None}, None),
        ({"start_date": datetime.datetime(2025, 1, 1), "end_date": None}, None),
        ({"start_date": None, "end_date": datetime.datetime(2025, 1, 1)}, None),
        ({"start_date": "2024-06-01T01:02:04+00:00", "end_date": "2024-06-01T01:02:14.034172+00:00"}, None),
        (
            {
                "start_date": datetime.datetime(2025, 1, 1, 6, 1, 1, tzinfo=datetime.UTC),
                "end_date": datetime.datetime(2025, 1, 1, 6, 1, 12, 3456, tzinfo=datetime.UTC),
            },
            11.003456,
        ),
    ),
)
def test_dag_run_duration(dag_run_attrs, expected_duration):
    dag_run = MagicMock(**dag_run_attrs)
    result = DagRunInfo.duration(dag_run)
    assert result == expected_duration


def test_dag_run_version_no_versions():
    dag_run = MagicMock()
    del dag_run.dag_versions
    result = DagRunInfo.dag_version_info(dag_run, "somekey")
    assert result is None


@pytest.mark.parametrize("key", ["bundle_name", "bundle_version", "version_id", "version_number"])
def test_dag_run_version_detached_version_row(key):
    """The DagVersion rows are lazy-loaded, so reading their columns can hit a detached session."""
    version = MagicMock()
    type(version).bundle_name = PropertyMock(side_effect=DetachedInstanceError)
    type(version).bundle_version = PropertyMock(side_effect=DetachedInstanceError)
    type(version).id = PropertyMock(side_effect=DetachedInstanceError)
    type(version).version_number = PropertyMock(side_effect=DetachedInstanceError)
    dag_run = MagicMock()
    dag_run.dag_versions = [version]
    assert DagRunInfo.dag_version_info(dag_run, key) is None


@pytest.mark.parametrize("key", ["bundle_name", "bundle_version", "version_id", "version_number"])
@pytest.mark.db_test
def test_dag_run_version(key):
    dagrun_mock = MagicMock(DagRun)
    dagrun_mock.dag_versions = [
        MagicMock(
            bundle_name="bundle_name",
            bundle_version="bundle_version",
            id="version_id",
            version_number="version_number",
        )
    ]
    result = DagRunInfo.dag_version_info(dagrun_mock, key)
    assert result == key


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="version_data requires Airflow 3.3+")
def test_dag_run_version_data():
    dagrun_mock = MagicMock(DagRun)
    dagrun_mock.dag_versions = [MagicMock(version_data={"schema": 1})]
    assert DagRunInfo.dag_version_info(dagrun_mock, "version_data") == {"schema": 1}


@pytest.mark.db_test
@patch("airflow.providers.openlineage.utils.utils.AIRFLOW_V_3_3_PLUS", False)
def test_dag_run_version_data_below_3_3():
    dagrun_mock = MagicMock(DagRun)
    dagrun_mock.dag_versions = [MagicMock(version_data={"schema": 1})]
    assert DagRunInfo.dag_version_info(dagrun_mock, "version_data") is None


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="version_data requires Airflow 3.3+")
def test_dag_run_version_data_detached_version_row():
    """version_data is lazy-loaded and can hit a detached session like the other columns."""
    version = MagicMock()
    type(version).version_data = PropertyMock(side_effect=DetachedInstanceError)
    dag_run = MagicMock()
    dag_run.dag_versions = [version]
    assert DagRunInfo.dag_version_info(dag_run, "version_data") is None


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="multi-team requires Airflow 3.3+")
@patch("airflow.models.dag.DagModel.get_team_name", return_value="team_a")
@patch("sqlalchemy.orm.object_session")
@patch("airflow.providers.openlineage.utils.utils.airflow_conf.getboolean", return_value=True)
def test_dag_run_team_name(mock_getboolean, mock_object_session, mock_get_team_name):
    """DB fallback uses the dagrun's existing session — no new session opened, no HA lock risk."""
    mock_session = MagicMock()
    mock_object_session.return_value = mock_session

    dagrun_mock = MagicMock(spec=DagRun)
    dagrun_mock.dag_id = "test_dag"

    assert DagRunInfo.team_name(dagrun_mock) == "team_a"
    mock_get_team_name.assert_called_once_with("test_dag", session=mock_session)


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="multi-team requires Airflow 3.3+")
@pytest.mark.parametrize("team_name", ["team_a", None])
@patch("sqlalchemy.orm.object_session")
@patch("airflow.providers.openlineage.utils.utils.airflow_conf.getboolean", return_value=True)
def test_dag_run_team_name_from_execution_api_dag_run(mock_getboolean, mock_object_session, team_name):
    """
    The task runner has no DB session, so a DagRun carrying `team_name` must be trusted as-is.

    The cascade must stop at the first step — the DB lookup (object_session) must never be reached.
    """
    dagrun_mock = MagicMock(spec_set=["team_name"])
    dagrun_mock.team_name = team_name

    assert DagRunInfo.team_name(dagrun_mock) == team_name

    mock_object_session.assert_not_called()


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="multi-team requires Airflow 3.3+")
@patch("airflow.models.dag.DagModel.get_team_name", side_effect=RuntimeError("db gone"))
@patch("sqlalchemy.orm.object_session")
@patch("airflow.providers.openlineage.utils.utils.airflow_conf.getboolean", return_value=True)
def test_dag_run_team_name_lookup_failure_does_not_raise(
    mock_getboolean, mock_object_session, mock_get_team_name
):
    """A failed lookup must degrade to None -- `_cast_fields` would otherwise lose the whole event."""
    mock_object_session.return_value = MagicMock()
    dagrun_mock = MagicMock(spec=DagRun)
    dagrun_mock.dag_id = "test_dag"

    assert DagRunInfo.team_name(dagrun_mock) is None


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="multi-team requires Airflow 3.3+")
@patch("sqlalchemy.orm.object_session", return_value=None)
@patch("airflow.providers.openlineage.utils.utils.airflow_conf.getboolean", return_value=True)
def test_dag_run_team_name_no_session(mock_getboolean, mock_object_session):
    """When the dagrun has no attached session the lookup is skipped and None is returned."""
    dagrun_mock = MagicMock(spec=DagRun)
    dagrun_mock.dag_id = "test_dag"

    assert DagRunInfo.team_name(dagrun_mock) is None


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="multi-team requires Airflow 3.3+")
@patch("airflow.models.dagbundle.DagBundleModel.get_team_name")
@patch("airflow.providers.openlineage.utils.utils.airflow_conf.getboolean", return_value=False)
def test_dag_run_team_name_multi_team_disabled(mock_getboolean, mock_get_team_name):

    dagrun_mock = MagicMock(DagRun)

    assert DagRunInfo.team_name(dagrun_mock) is None

    mock_get_team_name.assert_not_called()


@pytest.mark.db_test
@patch("airflow.providers.openlineage.utils.utils.AIRFLOW_V_3_3_PLUS", False)
def test_dag_run_team_name_below_airflow_3_3():
    """Airflow < 3.3 has no multi-team support — team_name must return None unconditionally."""
    dagrun_mock = MagicMock(spec=DagRun)

    assert DagRunInfo.team_name(dagrun_mock) is None


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="multi-team requires Airflow 3.3+")
@patch("sqlalchemy.orm.object_session")
@patch("airflow.providers.openlineage.utils.utils.airflow_conf.getboolean", return_value=True)
def test_dag_run_team_name_from_scheduler_stamp(mock_getboolean, mock_object_session):
    """
    Scheduler stamps _team_name on ORM DagRun objects; the attribute is read back as-is.

    The cascade must stop at `_team_name` — the DB lookup (object_session) must never be reached.
    """
    dagrun_mock = MagicMock(spec=DagRun)
    dagrun_mock._team_name = "team_a"

    assert DagRunInfo.team_name(dagrun_mock) == "team_a"

    mock_object_session.assert_not_called()


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="multi-team requires Airflow 3.3+")
@patch("sqlalchemy.orm.object_session", return_value=None)
@patch("airflow.providers.openlineage.utils.utils.airflow_conf.getboolean", return_value=True)
def test_dag_run_team_name_from_scheduler_stamp_non_str(mock_getboolean, mock_object_session):
    """Non-str _team_name (corrupted stamp) must not propagate — fall through returns None."""
    dagrun_mock = MagicMock(spec=DagRun)
    dagrun_mock._team_name = 42

    assert DagRunInfo.team_name(dagrun_mock) is None


def test_get_fully_qualified_class_name_serialized_operator():
    op_module_path = BASH_OPERATOR_PATH
    op_name = "BashOperator"

    op = BashOperator(task_id="test", bash_command="echo 1")
    op_path_before_serialization = get_fully_qualified_class_name(op)
    assert op_path_before_serialization == f"{op_module_path}.{op_name}"

    serialized = OperatorSerialization.serialize_operator(op)
    deserialized = OperatorSerialization.deserialize_operator(serialized)

    op_path_after_deserialization = get_fully_qualified_class_name(deserialized)
    assert op_path_after_deserialization == f"{op_module_path}.{op_name}"
    assert deserialized._task_module == op_module_path
    assert deserialized.task_type == op_name


def test_get_fully_qualified_class_name_mapped_operator():
    mapped = MockOperator.partial(task_id="task_2").expand(arg2=["a", "b", "c"])
    mapped_op_path = get_fully_qualified_class_name(mapped)
    assert mapped_op_path == "tests_common.test_utils.mock_operators.MockOperator"


def test_get_fully_qualified_class_name_bash_operator():
    result = get_fully_qualified_class_name(BashOperator(task_id="test", bash_command="echo 0;"))
    expected_result = f"{BASH_OPERATOR_PATH}.BashOperator"
    assert result == expected_result


def test_truncate_string_to_byte_size_ascii_below_limit():
    s = "A" * (_MAX_DOC_BYTES - 500)
    result = _truncate_string_to_byte_size(s)
    assert result == s
    assert len(result.encode("utf-8")) == _MAX_DOC_BYTES - 500


def test_truncate_string_to_byte_size_ascii_exact_limit():
    s = "A" * _MAX_DOC_BYTES
    result = _truncate_string_to_byte_size(s)
    assert result == s
    assert len(result.encode("utf-8")) == _MAX_DOC_BYTES


def test_truncate_string_to_byte_size_ascii_over_limit():
    s = "A" * (_MAX_DOC_BYTES + 10)
    result = _truncate_string_to_byte_size(s)
    assert len(result.encode("utf-8")) == _MAX_DOC_BYTES
    assert result == s[:_MAX_DOC_BYTES]  # Each ASCII char = 1 byte


def test_truncate_string_to_byte_size_utf8_multibyte_under_limit():
    emoji = "🧠"
    s = emoji * 1000  # Each emoji is 4 bytes, total 4000 bytes
    result = _truncate_string_to_byte_size(s)
    assert result == s
    assert len(result.encode("utf-8")) <= _MAX_DOC_BYTES


def test_truncate_string_to_byte_size_utf8_multibyte_truncation():
    emoji = "🧠"
    full = emoji * (_MAX_DOC_BYTES // 4 + 10)
    result = _truncate_string_to_byte_size(full)
    result_bytes = result.encode("utf-8")
    assert len(result_bytes) <= _MAX_DOC_BYTES
    assert result_bytes.decode("utf-8") == result  # still valid UTF-8
    # Ensure we didn't include partial emoji
    assert result.endswith(emoji)


def test_truncate_string_to_byte_size_split_multibyte_character():
    s = "A" * 10 + "🧠"
    encoded = s.encode("utf-8")
    # Chop in the middle of the emoji (🧠 = 4 bytes)
    partial = encoded[:-2]
    result = _truncate_string_to_byte_size(s, max_size=len(partial))
    assert "🧠" not in result
    assert result == "A" * 10  # emoji should be dropped


def test_truncate_string_to_byte_size_empty_string():
    result = _truncate_string_to_byte_size("")
    assert result == ""


def test_truncate_string_to_byte_size_exact_multibyte_fit():
    emoji = "🚀"
    num = _MAX_DOC_BYTES // len(emoji.encode("utf-8"))
    s = emoji * num
    result = _truncate_string_to_byte_size(s)
    assert result == s
    assert len(result.encode("utf-8")) <= _MAX_DOC_BYTES


def test_truncate_string_to_byte_size_null_characters():
    s = "\x00" * (_MAX_DOC_BYTES + 10)
    result = _truncate_string_to_byte_size(s)
    assert len(result.encode("utf-8")) == _MAX_DOC_BYTES
    assert all(c == "\x00" for c in result)


def test_truncate_string_to_byte_size_non_bmp_characters():
    # Characters like '𝄞' (U+1D11E) are >2 bytes in UTF-8
    s = "𝄞" * 1000
    result = _truncate_string_to_byte_size(s)
    assert len(result.encode("utf-8")) <= _MAX_DOC_BYTES
    assert result.encode("utf-8").decode("utf-8") == result


@pytest.mark.parametrize(
    ("operator", "expected_doc", "expected_mime_type"),
    [
        (None, None, None),
        (MagicMock(doc=None, doc_md=None, doc_json=None, doc_yaml=None, doc_rst=None), None, None),
        (MagicMock(doc="Test doc"), "Test doc", "text/plain"),
        (MagicMock(doc_md="test.md", doc=None), "test.md", "text/markdown"),
        (
            MagicMock(doc_json='{"key": "value"}', doc=None, doc_md=None),
            '{"key": "value"}',
            "application/json",
        ),
        (
            MagicMock(doc_yaml="key: value", doc_json=None, doc=None, doc_md=None),
            "key: value",
            "application/x-yaml",
        ),
        (
            MagicMock(doc_rst="Test RST", doc_yaml=None, doc_json=None, doc=None, doc_md=None),
            "Test RST",
            "text/x-rst",
        ),
    ],
)
def test_get_task_documentation(operator, expected_doc, expected_mime_type):
    result_doc, result_mime_type = get_task_documentation(operator)
    assert result_doc == expected_doc
    assert result_mime_type == expected_mime_type


def test_get_task_documentation_serialized_operator():
    op = BashOperator(task_id="test", bash_command="echo 1", doc="some_doc")
    op_doc_before_serialization = get_task_documentation(op)
    assert op_doc_before_serialization == ("some_doc", "text/plain")

    serialized = OperatorSerialization.serialize_operator(op)
    deserialized = OperatorSerialization.deserialize_operator(serialized)

    op_doc_after_deserialization = get_task_documentation(deserialized)
    assert op_doc_after_deserialization == ("some_doc", "text/plain")


def test_get_task_documentation_mapped_operator():
    mapped = MockOperator.partial(task_id="task_2", doc_md="some_doc").expand(arg2=["a", "b", "c"])
    mapped_op_doc = get_task_documentation(mapped)
    assert mapped_op_doc == ("some_doc", "text/markdown")


def test_get_task_documentation_longer_than_allowed():
    doc = "A" * (_MAX_DOC_BYTES + 10)
    operator = MagicMock(doc=doc)
    result_doc, result_mime_type = get_task_documentation(operator)
    assert result_doc == "A" * _MAX_DOC_BYTES
    assert result_mime_type == "text/plain"


@pytest.mark.parametrize(
    ("dag", "expected_doc", "expected_mime_type"),
    [
        (None, None, None),
        (MagicMock(doc_md=None, description=None), None, None),
        (MagicMock(doc_md="test.md", description=None), "test.md", "text/markdown"),
        (MagicMock(doc_md="test.md", description="Description text"), "test.md", "text/markdown"),
        (MagicMock(description="Description text", doc_md=None), "Description text", "text/plain"),
    ],
)
def test_get_dag_documentation(dag, expected_doc, expected_mime_type):
    result_doc, result_mime_type = get_dag_documentation(dag)
    assert result_doc == expected_doc
    assert result_mime_type == expected_mime_type


def test_get_dag_documentation_longer_than_allowed():
    doc = "A" * (_MAX_DOC_BYTES + 10)
    dag = MagicMock(doc_md=doc, description=None)
    result_doc, result_mime_type = get_dag_documentation(dag)
    assert result_doc == "A" * _MAX_DOC_BYTES
    assert result_mime_type == "text/markdown"


def test_get_job_name():
    task_instance = MagicMock(dag_id="example_dag", task_id="example_task")
    expected_result = "example_dag.example_task"
    assert get_job_name(task_instance) == expected_result


def test_get_job_name_empty_ids():
    task_instance = MagicMock(dag_id="", task_id="")
    expected_result = "."
    assert get_job_name(task_instance) == expected_result


def test_get_operator_class():
    op_class = get_operator_class(BashOperator(task_id="test", bash_command="echo 0;"))
    assert op_class == BashOperator


def test_get_operator_class_mapped_operator():
    mapped = MockOperator.partial(task_id="task").expand(arg2=["a", "b", "c"])
    op_class = get_operator_class(mapped)
    assert op_class == MockOperator


@pytest.mark.parametrize("dr_conf", (None, {}))
def test_get_openlineage_data_from_dagrun_conf_none_conf(dr_conf):
    _dr_conf = None if dr_conf is None else {}
    assert _get_openlineage_data_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == _dr_conf  # Assert conf is not changed


def test_get_openlineage_data_from_dagrun_conf_no_openlineage_key():
    dr_conf = {"something_else": {"a": 1}}
    assert _get_openlineage_data_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"something_else": {"a": 1}}  # Assert conf is not changed


def test_get_openlineage_data_from_dagrun_conf_invalid_type():
    dr_conf = {"openlineage": "not_a_dict"}
    assert _get_openlineage_data_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"openlineage": "not_a_dict"}  # Assert conf is not changed


def test_get_openlineage_data_from_dagrun_conf_valid_dict():
    dr_conf = {"openlineage": {"key": "value"}}
    assert _get_openlineage_data_from_dagrun_conf(dr_conf) == {"key": "value"}
    assert dr_conf == {"openlineage": {"key": "value"}}  # Assert conf is not changed


@pytest.mark.parametrize("dr_conf", (None, {}))
def test_get_parent_information_from_dagrun_conf_no_conf(dr_conf):
    _dr_conf = None if dr_conf is None else {}
    assert get_parent_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == _dr_conf  # Assert conf is not changed


def test_get_parent_information_from_dagrun_conf_no_openlineage():
    dr_conf = {"something": "else"}
    assert get_parent_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"something": "else"}  # Assert conf is not changed


def test_get_parent_information_from_dagrun_conf_openlineage_not_dict():
    dr_conf = {"openlineage": "my_value"}
    assert get_parent_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"openlineage": "my_value"}  # Assert conf is not changed


def test_get_parent_information_from_dagrun_conf_missing_keys():
    dr_conf = {"openlineage": {"parentRunId": "id_only"}}
    assert get_parent_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"openlineage": {"parentRunId": "id_only"}}  # Assert conf is not changed


def test_get_parent_information_from_dagrun_conf_invalid_run_id():
    dr_conf = {
        "openlineage": {
            "parentRunId": "not_uuid",
            "parentJobNamespace": "ns",
            "parentJobName": "jobX",
        }
    }
    assert get_parent_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {  # Assert conf is not changed
        "openlineage": {
            "parentRunId": "not_uuid",
            "parentJobNamespace": "ns",
            "parentJobName": "jobX",
        }
    }


def test_get_parent_information_from_dagrun_conf_valid_data():
    dr_conf = {
        "openlineage": {
            "parentRunId": "11111111-1111-1111-1111-111111111111",
            "parentJobNamespace": "ns",
            "parentJobName": "jobX",
        }
    }
    expected = {
        "parent_run_id": "11111111-1111-1111-1111-111111111111",
        "parent_job_namespace": "ns",
        "parent_job_name": "jobX",
    }
    assert get_parent_information_from_dagrun_conf(dr_conf) == expected
    assert dr_conf == {  # Assert conf is not changed
        "openlineage": {
            "parentRunId": "11111111-1111-1111-1111-111111111111",
            "parentJobNamespace": "ns",
            "parentJobName": "jobX",
        }
    }


@pytest.mark.parametrize("dr_conf", (None, {}))
def test_get_root_information_from_dagrun_conf_no_conf(dr_conf):
    _dr_conf = None if dr_conf is None else {}
    assert get_root_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == _dr_conf  # Assert conf is not changed


def test_get_root_information_from_dagrun_conf_no_openlineage():
    dr_conf = {"something": "else"}
    assert get_root_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"something": "else"}  # Assert conf is not changed


def test_get_root_information_from_dagrun_conf_openlineage_not_dict():
    dr_conf = {"openlineage": "my_value"}
    assert get_root_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"openlineage": "my_value"}  # Assert conf is not changed


def test_get_root_information_from_dagrun_conf_missing_keys():
    dr_conf = {"openlineage": {"rootParentRunId": "id_only"}}
    assert get_root_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {"openlineage": {"rootParentRunId": "id_only"}}  # Assert conf is not changed


def test_get_root_information_from_dagrun_conf_invalid_run_id():
    dr_conf = {
        "openlineage": {
            "rootParentRunId": "not_uuid",
            "rootParentJobNamespace": "ns",
            "rootParentJobName": "jobX",
        }
    }
    assert get_root_information_from_dagrun_conf(dr_conf) == {}
    assert dr_conf == {  # Assert conf is not changed
        "openlineage": {
            "rootParentRunId": "not_uuid",
            "rootParentJobNamespace": "ns",
            "rootParentJobName": "jobX",
        }
    }


def test_get_root_information_from_dagrun_conf_valid_data():
    dr_conf = {
        "openlineage": {
            "rootParentRunId": "11111111-1111-1111-1111-111111111111",
            "rootParentJobNamespace": "ns",
            "rootParentJobName": "jobX",
        }
    }
    expected = {
        "root_parent_run_id": "11111111-1111-1111-1111-111111111111",
        "root_parent_job_namespace": "ns",
        "root_parent_job_name": "jobX",
    }
    assert get_root_information_from_dagrun_conf(dr_conf) == expected
    assert dr_conf == {  # Assert conf is not changed
        "openlineage": {
            "rootParentRunId": "11111111-1111-1111-1111-111111111111",
            "rootParentJobNamespace": "ns",
            "rootParentJobName": "jobX",
        }
    }


@pytest.mark.parametrize("dr_conf", (None, {}))
def test_get_dag_parent_run_facet_no_conf(dr_conf):
    _dr_conf = None if dr_conf is None else {}
    assert get_dag_parent_run_facet(dr_conf) == {}
    assert dr_conf == _dr_conf  # Assert conf is not changed


def test_get_dag_parent_run_facet_missing_keys():
    dr_conf = {"openlineage": {"parentRunId": "11111111-1111-1111-1111-111111111111"}}
    assert get_dag_parent_run_facet(dr_conf) == {}
    # Assert conf is not changed
    assert dr_conf == {"openlineage": {"parentRunId": "11111111-1111-1111-1111-111111111111"}}


def test_get_dag_parent_run_facet_valid_no_root():
    dr_conf = {
        "openlineage": {
            "parentRunId": "11111111-1111-1111-1111-111111111111",
            "parentJobNamespace": "ns",
            "parentJobName": "jobA",
        }
    }

    result = get_dag_parent_run_facet(dr_conf)
    parent_facet = result.get("parent")

    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    assert parent_facet.root is not None  # parent is used as root, since root is missing
    assert parent_facet.root.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.root.job.namespace == "ns"
    assert parent_facet.root.job.name == "jobA"

    assert dr_conf == {  # Assert conf is not changed
        "openlineage": {
            "parentRunId": "11111111-1111-1111-1111-111111111111",
            "parentJobNamespace": "ns",
            "parentJobName": "jobA",
        }
    }


def test_get_dag_parent_run_facet_invalid_uuid():
    dr_conf = {
        "openlineage": {
            "parentRunId": "not_uuid",
            "parentJobNamespace": "ns",
            "parentJobName": "jobA",
        }
    }

    result = get_dag_parent_run_facet(dr_conf)
    assert result == {}
    assert dr_conf == {  # Assert conf is not changed
        "openlineage": {
            "parentRunId": "not_uuid",
            "parentJobNamespace": "ns",
            "parentJobName": "jobA",
        }
    }


def test_get_dag_parent_run_facet_valid_with_root():
    dr_conf = {
        "openlineage": {
            "parentRunId": "11111111-1111-1111-1111-111111111111",
            "parentJobNamespace": "ns",
            "parentJobName": "jobA",
            "rootParentRunId": "22222222-2222-2222-2222-222222222222",
            "rootParentJobNamespace": "rootns",
            "rootParentJobName": "rootjob",
        }
    }

    result = get_dag_parent_run_facet(dr_conf)
    parent_facet = result.get("parent")

    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    assert parent_facet.root is not None
    assert parent_facet.root.run.runId == "22222222-2222-2222-2222-222222222222"
    assert parent_facet.root.job.namespace == "rootns"
    assert parent_facet.root.job.name == "rootjob"

    assert dr_conf == {  # Assert conf is not changed
        "openlineage": {
            "parentRunId": "11111111-1111-1111-1111-111111111111",
            "parentJobNamespace": "ns",
            "parentJobName": "jobA",
            "rootParentRunId": "22222222-2222-2222-2222-222222222222",
            "rootParentJobNamespace": "rootns",
            "rootParentJobName": "rootjob",
        }
    }


def test_get_task_parent_run_facet_defaults():
    """Test default behavior with minimal parameters - parent is used as root with default namespace."""
    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
    )
    parent_facet = result.get("parent")

    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == namespace()
    assert parent_facet.job.name == "jobA"
    # Root should default to parent values when no root info is provided
    assert parent_facet.root.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.root.job.namespace == namespace()
    assert parent_facet.root.job.name == "jobA"


def test_get_task_parent_run_facet_custom_root_values():
    """Test with all explicit root parameters provided - root should use the provided values."""
    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        root_parent_run_id="22222222-2222-2222-2222-222222222222",
        root_parent_job_name="rjob",
        root_parent_job_namespace="rns",
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    assert parent_facet.root.run.runId == "22222222-2222-2222-2222-222222222222"
    assert parent_facet.root.job.namespace == "rns"
    assert parent_facet.root.job.name == "rjob"


def test_get_task_parent_run_facet_partial_root_info_ignored():
    """Test that incomplete explicit root identifiers are ignored - root defaults to parent."""
    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        root_parent_run_id="22222222-2222-2222-2222-222222222222",  # Only run_id provided
        # Missing root_parent_job_name and root_parent_job_namespace
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should default to parent since incomplete root info was ignored
    assert parent_facet.root.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.root.job.namespace == "ns"
    assert parent_facet.root.job.name == "jobA"


def test_get_task_parent_run_facet_with_empty_dr_conf():
    """Test with empty dr_conf - root should default to function parent parameters."""
    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf={},
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should default to parent
    assert parent_facet.root.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.root.job.namespace == "ns"
    assert parent_facet.root.job.name == "jobA"


def test_get_task_parent_run_facet_with_dr_conf_root_info():
    """Test with dr_conf containing root information - root should use values from dr_conf."""
    dr_conf = {
        "openlineage": {
            "rootParentRunId": "22222222-2222-2222-2222-222222222222",
            "rootParentJobNamespace": "rootns",
            "rootParentJobName": "rootjob",
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should use values from dr_conf
    assert parent_facet.root.run.runId == "22222222-2222-2222-2222-222222222222"
    assert parent_facet.root.job.namespace == "rootns"
    assert parent_facet.root.job.name == "rootjob"


def test_get_task_parent_run_facet_with_dr_conf_parent_info_only():
    """Test with dr_conf containing only parent information - parent info is used as root fallback."""
    dr_conf = {
        "openlineage": {
            "parentRunId": "33333333-3333-3333-3333-333333333333",
            "parentJobNamespace": "conf_parent_ns",
            "parentJobName": "conf_parent_job",
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should use parent info from dr_conf as fallback
    assert parent_facet.root.run.runId == "33333333-3333-3333-3333-333333333333"
    assert parent_facet.root.job.namespace == "conf_parent_ns"
    assert parent_facet.root.job.name == "conf_parent_job"


def test_get_task_parent_run_facet_with_dr_conf_both_parent_and_root():
    """Test with dr_conf containing both root and parent information - root info takes precedence."""
    dr_conf = {
        "openlineage": {
            "parentRunId": "33333333-3333-3333-3333-333333333333",
            "parentJobNamespace": "conf_parent_ns",
            "parentJobName": "conf_parent_job",
            "rootParentRunId": "44444444-4444-4444-4444-444444444444",
            "rootParentJobNamespace": "conf_root_ns",
            "rootParentJobName": "conf_root_job",
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should use explicit root info from dr_conf
    assert parent_facet.root.run.runId == "44444444-4444-4444-4444-444444444444"
    assert parent_facet.root.job.namespace == "conf_root_ns"
    assert parent_facet.root.job.name == "conf_root_job"


def test_get_task_parent_run_facet_with_dr_conf_incomplete_root():
    """Test with dr_conf containing incomplete root information - root defaults to function parent."""
    dr_conf = {
        "openlineage": {
            "rootParentRunId": "22222222-2222-2222-2222-222222222222",
            # Missing rootParentJobNamespace and rootParentJobName
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should default to parent since dr_conf root info is incomplete
    assert parent_facet.root.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.root.job.namespace == "ns"
    assert parent_facet.root.job.name == "jobA"


def test_get_task_parent_run_facet_with_dr_conf_invalid_root_uuid():
    """Test with dr_conf containing invalid root UUID - validation fails, root defaults to parent."""
    dr_conf = {
        "openlineage": {
            "rootParentRunId": "not_a_valid_uuid",
            "rootParentJobNamespace": "rootns",
            "rootParentJobName": "rootjob",
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should default to parent since dr_conf root UUID is invalid
    assert parent_facet.root.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.root.job.namespace == "ns"
    assert parent_facet.root.job.name == "jobA"


def test_get_task_parent_run_facet_explicit_root_overrides_dr_conf():
    """Test that explicitly provided root parameters take precedence over dr_conf values."""
    dr_conf = {
        "openlineage": {
            "rootParentRunId": "99999999-9999-9999-9999-999999999999",
            "rootParentJobNamespace": "conf_rootns",
            "rootParentJobName": "conf_rootjob",
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        root_parent_run_id="22222222-2222-2222-2222-222222222222",
        root_parent_job_name="explicit_rjob",
        root_parent_job_namespace="explicit_rns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should use explicitly provided values, not dr_conf
    assert parent_facet.root.run.runId == "22222222-2222-2222-2222-222222222222"
    assert parent_facet.root.job.namespace == "explicit_rns"
    assert parent_facet.root.job.name == "explicit_rjob"


def test_get_task_parent_run_facet_partial_root_in_dr_conf_with_full_parent():
    """Test partial root + full parent in dr_conf - parent info is used as root fallback."""
    dr_conf = {
        "openlineage": {
            "parentRunId": "33333333-3333-3333-3333-333333333333",
            "parentJobNamespace": "conf_parent_ns",
            "parentJobName": "conf_parent_job",
            "rootParentRunId": "44444444-4444-4444-4444-444444444444",
            # Missing rootParentJobNamespace and rootParentJobName
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should use parent info from dr_conf since root info is incomplete
    assert parent_facet.root is not None
    assert parent_facet.root.run.runId == "33333333-3333-3333-3333-333333333333"
    assert parent_facet.root.job.namespace == "conf_parent_ns"
    assert parent_facet.root.job.name == "conf_parent_job"


def test_get_task_parent_run_facet_partial_root_and_partial_parent_in_dr_conf():
    """Test both root and parent incomplete in dr_conf - root defaults to function parent."""
    dr_conf = {
        "openlineage": {
            "parentRunId": "33333333-3333-3333-3333-333333333333",
            # Missing parentJobNamespace and parentJobName
            "rootParentRunId": "44444444-4444-4444-4444-444444444444",
            # Missing rootParentJobNamespace and rootParentJobName
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should default to function parent since both dr_conf root and parent are incomplete
    assert parent_facet.root is not None
    assert parent_facet.root.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.root.job.namespace == "ns"
    assert parent_facet.root.job.name == "jobA"


def test_get_task_parent_run_facet_invalid_root_uuid_with_valid_parent_in_dr_conf():
    """Test invalid root UUID with valid parent in dr_conf - parent info used as root fallback."""
    dr_conf = {
        "openlineage": {
            "parentRunId": "33333333-3333-3333-3333-333333333333",
            "parentJobNamespace": "conf_parent_ns",
            "parentJobName": "conf_parent_job",
            "rootParentRunId": "not_a_valid_uuid",
            "rootParentJobNamespace": "conf_root_ns",
            "rootParentJobName": "conf_root_job",
        }
    }

    result = get_task_parent_run_facet(
        parent_run_id="11111111-1111-1111-1111-111111111111",
        parent_job_name="jobA",
        parent_job_namespace="ns",
        dr_conf=dr_conf,
    )

    parent_facet = result.get("parent")
    assert isinstance(parent_facet, parent_run.ParentRunFacet)
    assert parent_facet.run.runId == "11111111-1111-1111-1111-111111111111"
    assert parent_facet.job.namespace == "ns"
    assert parent_facet.job.name == "jobA"
    # Root should use parent info from dr_conf since root UUID is invalid
    assert parent_facet.root is not None
    assert parent_facet.root.run.runId == "33333333-3333-3333-3333-333333333333"
    assert parent_facet.root.job.namespace == "conf_parent_ns"
    assert parent_facet.root.job.name == "conf_parent_job"


def test_get_tasks_details():
    class TestMappedOperator(BaseOperator):
        def __init__(self, value, **kwargs):
            super().__init__(**kwargs)
            self.value = value

        def execute(self, context):
            return self.value + 1

    @task
    def generate_list() -> list:
        return [1, 2, 3]

    @task
    def process_item(item: int) -> int:
        return item * 2

    @task
    def sum_values(values: list[int]) -> int:
        return sum(values)

    with DAG(dag_id="dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        task_ = CustomOperatorForTest(task_id="task", bash_command="exit 0;")
        task_0 = BashOperator(task_id="task_0", bash_command="exit 0;")
        task_1 = CustomOperatorFromEmpty(task_id="task_1")
        task_2 = PythonOperator(task_id="task_2", python_callable=lambda: 1)
        task_3 = BashOperator(task_id="task_3", bash_command="exit 0;")
        task_4 = EmptyOperator(task_id="task_4.test.dot")
        task_5 = BashOperator(task_id="task_5", bash_command="exit 0;")
        task_6 = TestMappedOperator.partial(task_id="task_6").expand(value=[1, 2])

        list_result = generate_list()
        processed_results = process_item.expand(item=list_result)
        result_sum = sum_values(processed_results)  # noqa: F841

        with TaskGroup("section_1", prefix_group_id=True) as tg:
            task_10 = PythonOperator(task_id="task_3", python_callable=lambda: 1)
            with TaskGroup("section_2", parent_group=tg) as tg2:
                task_11 = EmptyOperator(task_id="task_11")  # noqa: F841
                with TaskGroup("section_3", parent_group=tg2):
                    task_12 = PythonOperator(task_id="task_12", python_callable=lambda: 1)

        task_ >> [task_2, task_6]
        task_0 >> [task_2, task_1] >> task_3 >> [task_4, task_5]
        task_1 >> task_6 >> task_3 >> task_4 >> task_5
        task_3 >> task_10 >> task_12

    py_decorator_path = (
        "airflow.providers.standard.decorators.python._PythonDecoratedOperator"
        if AIRFLOW_V_3_0_PLUS
        else "airflow.decorators.python._PythonDecoratedOperator"
    )

    expected = {
        "generate_list": {
            "emits_ol_events": True,
            "is_setup": False,
            "is_teardown": False,
            "operator": py_decorator_path,
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "ui_color": "#ffefeb",
            "ui_fgcolor": "#000",
            "ui_label": "generate_list",
            "downstream_task_ids": [
                "process_item",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "process_item": {
            "emits_ol_events": True,
            "is_setup": False,
            "is_teardown": False,
            "operator": py_decorator_path,
            "task_group": None,
            "loop_group": None,
            "is_mapped": True,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "ui_color": "#ffefeb",
            "ui_fgcolor": "#000",
            "ui_label": "process_item",
            "downstream_task_ids": [
                "sum_values",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "sum_values": {
            "emits_ol_events": True,
            "is_setup": False,
            "is_teardown": False,
            "operator": py_decorator_path,
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "ui_color": "#ffefeb",
            "ui_fgcolor": "#000",
            "ui_label": "sum_values",
            "downstream_task_ids": [],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task": {
            "operator": "unit.openlineage.utils.test_utils.CustomOperatorForTest",
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": True,
            "ui_color": CustomOperatorForTest.ui_color,
            "ui_fgcolor": CustomOperatorForTest.ui_fgcolor,
            "ui_label": "task",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [
                "task_2",
                "task_6",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task_0": {
            "operator": f"{BASH_OPERATOR_PATH}.BashOperator",
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": True,
            "ui_color": BashOperator.ui_color,
            "ui_fgcolor": BashOperator.ui_fgcolor,
            "ui_label": "task_0",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [
                "task_1",
                "task_2",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task_1": {
            "operator": "unit.openlineage.utils.test_utils.CustomOperatorFromEmpty",
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": False,
            "ui_color": CustomOperatorFromEmpty.ui_color,
            "ui_fgcolor": CustomOperatorFromEmpty.ui_fgcolor,
            "ui_label": "task_1",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [
                "task_3",
                "task_6",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task_2": {
            "operator": f"{PYTHON_OPERATOR_PATH}.PythonOperator",
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": True,
            "ui_color": PythonOperator.ui_color,
            "ui_fgcolor": PythonOperator.ui_fgcolor,
            "ui_label": "task_2",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [
                "task_3",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task_3": {
            "operator": f"{BASH_OPERATOR_PATH}.BashOperator",
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": True,
            "ui_color": BashOperator.ui_color,
            "ui_fgcolor": BashOperator.ui_fgcolor,
            "ui_label": "task_3",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [
                "section_1.task_3",
                "task_4.test.dot",
                "task_5",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task_4.test.dot": {
            "operator": "airflow.providers.standard.operators.empty.EmptyOperator",
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": False,
            "ui_color": EmptyOperator.ui_color,
            "ui_fgcolor": EmptyOperator.ui_fgcolor,
            "ui_label": "task_4.test.dot",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [
                "task_5",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task_5": {
            "operator": f"{BASH_OPERATOR_PATH}.BashOperator",
            "task_group": None,
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": True,
            "ui_color": BashOperator.ui_color,
            "ui_fgcolor": BashOperator.ui_fgcolor,
            "ui_label": "task_5",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "task_6": {
            "emits_ol_events": True,
            "is_setup": False,
            "is_teardown": False,
            "operator": "unit.openlineage.utils.test_utils.TestMappedOperator",
            "task_group": None,
            "loop_group": None,
            "is_mapped": True,
            # Task SDK operators count a literal expansion only once serialized from Airflow 3.2 on
            "parse_time_mapped_count": None if AIRFLOW_V_3_2_PLUS else 2,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "ui_color": "#fff",
            "ui_fgcolor": "#000",
            "ui_label": "task_6",
            "downstream_task_ids": [
                "task_3",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "section_1.task_3": {
            "operator": f"{PYTHON_OPERATOR_PATH}.PythonOperator",
            "task_group": "section_1",
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": True,
            "ui_color": PythonOperator.ui_color,
            "ui_fgcolor": PythonOperator.ui_fgcolor,
            "ui_label": "task_3",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [
                "section_1.section_2.section_3.task_12",
            ],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "section_1.section_2.task_11": {
            "operator": "airflow.providers.standard.operators.empty.EmptyOperator",
            "task_group": "section_1.section_2",
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": False,
            "ui_color": EmptyOperator.ui_color,
            "ui_fgcolor": EmptyOperator.ui_fgcolor,
            "ui_label": "task_11",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "section_1.section_2.section_3.task_12": {
            "operator": f"{PYTHON_OPERATOR_PATH}.PythonOperator",
            "task_group": "section_1.section_2.section_3",
            "loop_group": None,
            "is_mapped": False,
            "parse_time_mapped_count": None,
            "trigger_rule": "all_success",
            "depends_on_past": False,
            "retries": 0,
            "emits_ol_events": True,
            "ui_color": PythonOperator.ui_color,
            "ui_fgcolor": PythonOperator.ui_fgcolor,
            "ui_label": "task_12",
            "is_setup": False,
            "is_teardown": False,
            "downstream_task_ids": [],
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
    }

    result = _get_tasks_details(dag, edge_map=_build_labeled_edge_map(dag))
    assert result == expected


def test_get_tasks_details_empty_dag():
    dag = DAG("test_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1))
    assert _get_tasks_details(dag, edge_map=_build_labeled_edge_map(dag)) == {}


def test_build_labeled_edge_map_no_labels():
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        t1 = EmptyOperator(task_id="t1")
        t2 = EmptyOperator(task_id="t2")
        t1 >> t2
    assert _build_labeled_edge_map(dag) == {}


def test_build_labeled_edge_map_root_to_root():
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        t1 = EmptyOperator(task_id="t1")
        t2 = EmptyOperator(task_id="t2")
        t3 = EmptyOperator(task_id="t3")
        t1 >> Label("a") >> t2
        t1 >> Label("b") >> t3
    assert _build_labeled_edge_map(dag) == {
        "t1": ({"t2": {"label": "a"}, "t3": {"label": "b"}}, {}),
    }


def test_build_labeled_edge_map_intra_group():
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        with TaskGroup("grp"):
            t1 = EmptyOperator(task_id="t1")
            t2 = EmptyOperator(task_id="t2")
        t1 >> Label("x") >> t2
    assert _build_labeled_edge_map(dag) == {
        "grp.t1": ({"grp.t2": {"label": "x"}}, {}),
    }


def test_build_labeled_edge_map_root_to_group_task():
    """Target is a real task (even though cross-group), so it's a task_edge."""
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        start = EmptyOperator(task_id="start")
        with TaskGroup("grp"):
            inner = EmptyOperator(task_id="inner")
        start >> Label("go") >> inner
    assert _build_labeled_edge_map(dag) == {
        "start": ({"grp.inner": {"label": "go"}}, {}),
    }


def test_build_labeled_edge_map_cross_group_via_downstream_join():
    """Cross-group label promoted to group boundary; source resolved to group_id."""
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        with TaskGroup("grp"):
            inner = EmptyOperator(task_id="inner")
        end = EmptyOperator(task_id="end")
        inner >> Label("done") >> end
    assert _build_labeled_edge_map(dag) == {
        "grp": ({"end": {"label": "done"}}, {}),
    }


def test_build_labeled_edge_map_mixed_task_and_group_edges():
    """Task >> TaskGroup produces both task_edges (per-root) and group_edges (group-level)."""
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        start = EmptyOperator(task_id="start")
        branch = EmptyOperator(task_id="branch")
        with TaskGroup("grp") as tg:
            EmptyOperator(task_id="inner")
        start >> Label("stay") >> branch
        start >> Label("go") >> tg
    assert _build_labeled_edge_map(dag) == {
        "start": (
            {"branch": {"label": "stay"}, "grp.inner": {"label": "go"}},
            {"grp": {"label": "go"}},
        ),
    }


def test_build_labeled_edge_map_results_sorted():
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        start = EmptyOperator(task_id="start")
        z = EmptyOperator(task_id="z")
        a = EmptyOperator(task_id="a")
        with TaskGroup("grp_m") as tg_m:
            EmptyOperator(task_id="m")
        with TaskGroup("grp_b") as tg_b:
            EmptyOperator(task_id="b")
        start >> Label("z") >> z
        start >> Label("a") >> a
        start >> Label("m") >> tg_m
        start >> Label("b") >> tg_b
    result = _build_labeled_edge_map(dag)
    assert len(result) == 1
    task_e, group_e = result["start"]
    assert list(task_e) == ["a", "grp_b.b", "grp_m.m", "z"]
    assert list(group_e) == ["grp_b", "grp_m"]


def test_build_labeled_edge_map_multiple_targets_same_group():
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        start = EmptyOperator(task_id="start")
        with TaskGroup("grp"):
            t1 = EmptyOperator(task_id="t1")
            t2 = EmptyOperator(task_id="t2")
        start >> Label("route A") >> t1
        start >> Label("route B") >> t2
    assert _build_labeled_edge_map(dag) == {
        "start": ({"grp.t1": {"label": "route A"}, "grp.t2": {"label": "route B"}}, {}),
    }


def test_build_labeled_edge_map_task_to_taskgroup():
    """Task >> TaskGroup: per-root entries in task_edges, group-level in group_edges."""
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        start = EmptyOperator(task_id="start")
        with TaskGroup("grp") as tg:
            EmptyOperator(task_id="t1")
            EmptyOperator(task_id="t2")
        start >> Label("go") >> tg
    assert _build_labeled_edge_map(dag) == {
        "start": (
            {"grp.t1": {"label": "go"}, "grp.t2": {"label": "go"}},
            {"grp": {"label": "go"}},
        ),
    }


def test_build_labeled_edge_map_taskgroup_to_taskgroup():
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        with TaskGroup("src") as tg_src:
            EmptyOperator(task_id="s1")
        with TaskGroup("dst") as tg_dst:
            EmptyOperator(task_id="d1")
        tg_src >> Label("forward") >> tg_dst
    assert _build_labeled_edge_map(dag) == {
        "src": ({}, {"dst": {"label": "forward"}}),
    }


def test_build_labeled_edge_map_taskgroup_to_task():
    with DAG(dag_id="test", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        with TaskGroup("grp") as tg:
            EmptyOperator(task_id="inner")
        end = EmptyOperator(task_id="end")
        tg >> Label("out") >> end
    assert _build_labeled_edge_map(dag) == {
        "grp": ({"end": {"label": "out"}}, {}),
    }


def test_get_tasks_details_with_edge_labels():
    """
    Comprehensive test for dag with labeled edges.

    See ``_build_labeled_edge_map`` docstring for classification rules and consumer guidance.
    """
    with DAG(dag_id="labeled_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        start = BashOperator(task_id="start", bash_command="echo start")
        branch_a = BashOperator(task_id="branch_a", bash_command="echo a")
        branch_b = BashOperator(task_id="branch_b", bash_command="echo b")
        branch_c = BashOperator(task_id="branch_c", bash_command="echo c")
        end = EmptyOperator(task_id="end")

        with TaskGroup("processing") as tg_processing:
            step_1 = PythonOperator(task_id="step_1", python_callable=lambda: 1)
            step_2 = PythonOperator(task_id="step_2", python_callable=lambda: 2)
            step_3 = EmptyOperator(task_id="step_3")

            with TaskGroup("inner") as tg_inner:
                task_a = EmptyOperator(task_id="task_a")
                task_b = EmptyOperator(task_id="task_b")

        with TaskGroup("postprocessing") as tg_postprocessing:
            final = EmptyOperator(task_id="final")
            EmptyOperator(task_id="some_other")

        # Intra-group: task -> task (same group)
        step_1 >> Label("transform") >> step_2
        step_1 >> Label("passthrough") >> step_3

        # Intra-nested-group: task -> task
        task_a >> Label("refine") >> task_b

        # Child group -> parent-group task (cross-group)
        task_b >> Label("escalate") >> step_2

        # Root-level task -> task
        start >> Label("success route") >> branch_a
        start >> Label("failure route") >> branch_b

        # Root-level task -> task in group (edge_info stores real task IDs)
        start >> Label("direct") >> step_1
        start >> Label("direct") >> task_a

        # Task -> task in group (cross-group, different source)
        branch_a >> Label("process") >> step_1
        branch_a >> Label("alternate") >> final

        # Task >> TaskGroup (creates upstream_join_id target + per-root entries)
        branch_c >> Label("dunno") >> tg_processing
        branch_b >> Label("side path") >> tg_postprocessing
        start >> Label("quick check") >> tg_postprocessing

        # TaskGroup >> task (group-level, stored on downstream_join_id)
        tg_processing >> Label("test") >> end

        # TaskGroup >> TaskGroup (upstream_join_id target only)
        tg_inner >> Label("inner done") >> tg_postprocessing

        # Cross-group task -> task (goes through downstream_join_id)
        step_2 >> Label("handoff") >> final

        # Nested group -> root task (through downstream_join_id)
        task_b >> Label("report") >> end

        # Group -> root task (through downstream_join_id)
        final >> Label("finish") >> end

        # Unlabeled edge
        branch_b >> end

    edge_map = _build_labeled_edge_map(dag)
    tasks_result = _get_tasks_details(dag, edge_map=edge_map)
    groups_result = _get_task_groups_details(dag, edge_map=edge_map)

    #  Root-level task with mixed task + group edges
    # edge_info["start"] has:
    #   - real task targets (branch_a, branch_b, processing.step_1, etc.) → task_edges
    #   - upstream_join_id target (postprocessing.upstream_join_id) → group_edges keyed by "postprocessing"
    #   - per-root entry (postprocessing.final) from ``start >> tg_postprocessing`` → task_edges

    assert tasks_result["start"]["downstream_task_edges"] == {
        "branch_a": {"label": "success route"},
        "branch_b": {"label": "failure route"},
        "postprocessing.some_other": {"label": "quick check"},
        "postprocessing.final": {"label": "quick check"},
        "processing.inner.task_a": {"label": "direct"},
        "processing.step_1": {"label": "direct"},
    }
    assert tasks_result["start"]["downstream_group_edges"] == {
        "postprocessing": {"label": "quick check"},
    }

    #  Task -> tasks in other groups (all real task_ids → task_edges)

    assert tasks_result["branch_a"]["downstream_task_edges"] == {
        "postprocessing.final": {"label": "alternate"},
        "processing.step_1": {"label": "process"},
    }
    assert tasks_result["branch_a"]["downstream_group_edges"] == {}

    #  Task >> TaskGroup (branch_b >> tg_postprocessing)
    # Per-root entries are real task_ids → task_edges.
    # upstream_join_id target → group_edge.

    assert tasks_result["branch_b"]["downstream_task_edges"] == {
        "postprocessing.final": {"label": "side path"},
        "postprocessing.some_other": {"label": "side path"},
    }
    assert tasks_result["branch_b"]["downstream_group_edges"] == {
        "postprocessing": {"label": "side path"},
    }

    #  Task >> TaskGroup (branch_c >> tg_processing)
    # Per-root entries (step_1, task_a) are real task_ids → task_edges.
    # upstream_join_id target → group_edge.

    assert tasks_result["branch_c"]["downstream_task_edges"] == {
        "processing.inner.task_a": {"label": "dunno"},
        "processing.step_1": {"label": "dunno"},
    }
    assert tasks_result["branch_c"]["downstream_group_edges"] == {
        "processing": {"label": "dunno"},
    }

    #  Intra-group task -> task labels

    assert tasks_result["processing.step_1"]["downstream_task_edges"] == {
        "processing.step_2": {"label": "transform"},
        "processing.step_3": {"label": "passthrough"},
    }
    assert tasks_result["processing.step_1"]["downstream_group_edges"] == {}

    #  Intra-nested-group task -> task labels

    assert tasks_result["processing.inner.task_a"]["downstream_task_edges"] == {
        "processing.inner.task_b": {"label": "refine"},
    }
    assert tasks_result["processing.inner.task_a"]["downstream_group_edges"] == {}

    #  Boundary tasks — no direct edge_info
    # Cross-group labels are stored on group downstream_join_ids, not on
    # the individual tasks that triggered them.

    assert tasks_result["processing.step_2"]["downstream_task_edges"] == {}
    assert tasks_result["processing.step_2"]["downstream_group_edges"] == {}

    assert tasks_result["processing.step_3"]["downstream_task_edges"] == {}
    assert tasks_result["processing.step_3"]["downstream_group_edges"] == {}

    assert tasks_result["processing.inner.task_b"]["downstream_task_edges"] == {}
    assert tasks_result["processing.inner.task_b"]["downstream_group_edges"] == {}

    assert tasks_result["postprocessing.final"]["downstream_task_edges"] == {}
    assert tasks_result["postprocessing.final"]["downstream_group_edges"] == {}

    #  Group edges (from downstream_join_ids)

    # processing.downstream_join_id → targets: end, postprocessing.final (both real tasks → task_edges)
    assert groups_result["processing"]["downstream_task_edges"] == {
        "end": {"label": "test"},
        "postprocessing.final": {"label": "handoff"},
    }
    assert groups_result["processing"]["downstream_group_edges"] == {}

    # processing.inner.downstream_join_id → targets: end, processing.step_2 (real tasks → task_edges),
    # postprocessing.upstream_join_id (→ group_edge keyed by "postprocessing")
    assert groups_result["processing.inner"]["downstream_task_edges"] == {
        "end": {"label": "report"},
        "processing.step_2": {"label": "escalate"},
    }
    assert groups_result["processing.inner"]["downstream_group_edges"] == {
        "postprocessing": {"label": "inner done"},
    }

    # postprocessing.downstream_join_id → target: end (root → task_edge)
    assert groups_result["postprocessing"]["downstream_task_edges"] == {
        "end": {"label": "finish"},
    }
    assert groups_result["postprocessing"]["downstream_group_edges"] == {}

    #  Leaf node

    assert tasks_result["end"]["downstream_task_edges"] == {}
    assert tasks_result["end"]["downstream_group_edges"] == {}
    assert tasks_result["end"]["downstream_task_ids"] == []


def test_get_tasks_large_dag():
    """Test how get_tasks behaves for a large dag with many dependent tasks."""
    with DAG("test", schedule=None) as dag:
        start = EmptyOperator(task_id="start")

        a = [
            start >> EmptyOperator(task_id=f"a_1_{i}") >> EmptyOperator(task_id=f"a_2_{i}")
            for i in range(200)
        ]

        middle = EmptyOperator(task_id="middle")

        b = [
            middle >> EmptyOperator(task_id=f"b_1_{i}") >> EmptyOperator(task_id=f"b_2_{i}")
            for i in range(200)
        ]

        middle2 = EmptyOperator(task_id="middle2")

        c = [
            middle2 >> EmptyOperator(task_id=f"c_1_{i}") >> EmptyOperator(task_id=f"c_2_{i}")
            for i in range(200)
        ]

        end = EmptyOperator(task_id="end")

        start >> a >> middle >> b >> middle2 >> c >> end

    result = _get_tasks_details(dag, edge_map=_build_labeled_edge_map(dag))

    expected_dependencies = {
        "start": 400,
        "middle": 400,
        "middle2": 400,
        "end": 0,
    }

    assert len(result) == 1204
    for task_id, task_info in result.items():
        assert len(task_info["downstream_task_ids"]) == expected_dependencies.get(task_id, 1)


def test_get_task_groups_details():
    with DAG("test_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        with TaskGroup("tg1", prefix_group_id=True):
            task_1 = EmptyOperator(task_id="task_1")  # noqa: F841
        with TaskGroup("tg2", prefix_group_id=False):
            task = EmptyOperator(task_id="task_1")  # noqa: F841
        with TaskGroup("tg3"):
            task_2 = EmptyOperator(task_id="task_2")  # noqa: F841

    result = _get_task_groups_details(dag, edge_map=_build_labeled_edge_map(dag))
    expected = {
        "tg1": {
            "parent_group": None,
            "is_mapped": False,
            "is_loop": False,
            "parse_time_mapped_count": None,
            "ui_color": "CornflowerBlue",
            "ui_fgcolor": "#000",
            "ui_label": "tg1",
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "tg2": {
            "parent_group": None,
            "is_mapped": False,
            "is_loop": False,
            "parse_time_mapped_count": None,
            "ui_color": "CornflowerBlue",
            "ui_fgcolor": "#000",
            "ui_label": "tg2",
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "tg3": {
            "parent_group": None,
            "is_mapped": False,
            "is_loop": False,
            "parse_time_mapped_count": None,
            "ui_color": "CornflowerBlue",
            "ui_fgcolor": "#000",
            "ui_label": "tg3",
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
    }

    assert result == expected


def _add_loop(*, mapped: bool = False, in_loop: bool = True):
    """Add task ``body.work`` to the Dag being defined, in loop ``body``, or in plain task group ``body``."""

    @task_group
    def body():
        if mapped:
            PythonOperator.partial(task_id="work", python_callable=list).expand(op_kwargs=[{}, {}])
        else:
            EmptyOperator(task_id="work")

    return create_loop(body, max_iterations=3) if in_loop else body()


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
def test_get_task_groups_details_has_loop_attributes_only_for_a_loop():
    with DAG("loop_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        _add_loop()
        with TaskGroup("plain"):
            EmptyOperator(task_id="work")

    result = _get_task_groups_details(dag, edge_map=_build_labeled_edge_map(dag))

    loop_attributes = {"max_iterations", "has_until", "terminal_task_id", "gate_task_id"}
    assert {k: result["body"][k] for k in loop_attributes} == {
        "max_iterations": 3,
        "has_until": False,
        "terminal_task_id": "body.work",
        "gate_task_id": "body.__loop_gate",
    }
    assert not loop_attributes & set(result["plain"])


def test_get_task_groups_details_tells_a_loop_by_its_type():
    # A group of another type that has a loop's attributes
    group = SimpleNamespace(
        parent_group=None,
        ui_color="#fff",
        ui_fgcolor="#000",
        label="group",
        is_mapped=False,
        gate_task_id="group.__loop_gate",
        has_until=False,
        max_iterations=3,
        terminal_task_id="group.work",
    )

    result = _get_task_groups_details(SimpleNamespace(task_group_dict={"group": group}), edge_map={})

    assert result["group"]["is_loop"] is False
    assert not {"gate_task_id", "has_until", "max_iterations", "terminal_task_id"} & set(result["group"])


@patch(f"{_UTILS}._emits_ol_events", return_value=True)
def test_get_tasks_details_leaves_out_what_a_task_does_not_have(mock_emits):
    # A task of an Airflow version, or an operator, without the attributes that describe how it runs
    task = SimpleNamespace(
        task_id="task",
        task_group=None,
        ui_color="#fff",
        ui_fgcolor="#000",
        label="task",
        is_setup=False,
        is_teardown=False,
        downstream_task_ids=set(),
    )

    details = _get_tasks_details(SimpleNamespace(tasks=[task]), edge_map={})["task"]

    fields = (
        "loop_group",
        "is_mapped",
        "parse_time_mapped_count",
        "trigger_rule",
        "depends_on_past",
        "retries",
    )
    assert {k: details[k] for k in fields} == {
        "loop_group": None,
        "is_mapped": None,
        "parse_time_mapped_count": None,
        "trigger_rule": None,
        "depends_on_past": None,
        "retries": None,
    }


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
@patch(f"{_UTILS}._find_enclosing_loop", return_value=(True, SimpleNamespace(group_id="body")))
def test_task_loop_info_leaves_out_what_the_loop_group_does_not_have(mock_find_enclosing_loop):
    # A loop group of another Airflow version, which may not define all of these
    assert get_task_loop_info(SimpleNamespace()) == {
        "group_id": "body",
        "max_iterations": None,
        "has_until": None,
        "gate_task_id": None,
        "terminal_task_id": None,
    }


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
def test_get_tasks_details_has_the_loop_of_each_task():
    with DAG("loop_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:

        @task_group
        def body():
            direct = EmptyOperator(task_id="direct")
            with TaskGroup("inner"):
                direct >> EmptyOperator(task_id="nested")

        create_loop(body, max_iterations=3)
        EmptyOperator(task_id="outside")

    result = _get_tasks_details(dag, edge_map=_build_labeled_edge_map(dag))

    assert {
        task_id: (result[task_id]["task_group"], result[task_id]["loop_group"])
        for task_id in ("body.direct", "body.inner.nested", "outside")
    } == {
        "body.direct": ("body", "body"),
        "body.inner.nested": ("body.inner", "body"),
        "outside": (None, None),
    }


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
def test_job_facet_tells_which_tasks_expand_and_when_they_run():
    with DAG("structure_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:

        @task
        def produce():
            return [1, 2]

        @task(retries=2, depends_on_past=True, trigger_rule="all_done")
        def consume(x):
            return x

        literal_mapped = PythonOperator.partial(task_id="literal", python_callable=list).expand(
            op_kwargs=[{}, {}, {}]
        )
        dynamic = consume.expand(x=produce())

        @task_group
        def fan_out(x):
            EmptyOperator(task_id="member")

        literal_mapped >> dynamic >> fan_out.expand(x=[1, 2])
        _add_loop()
    scheduler_dag = create_scheduler_dag(dag)
    edge_map = _build_labeled_edge_map(scheduler_dag)

    tasks = _get_tasks_details(scheduler_dag, edge_map=edge_map)
    groups = _get_task_groups_details(scheduler_dag, edge_map=edge_map)

    fields = (
        "is_mapped",
        "parse_time_mapped_count",
        "trigger_rule",
        "depends_on_past",
        "retries",
        "loop_group",
    )
    assert {task_id: tuple(tasks[task_id][f] for f in fields) for task_id in tasks} == {
        "literal": (True, 3, "all_success", False, 0, None),
        "produce": (False, None, "all_success", False, 0, None),
        # Expanded over an upstream result, so its size is only known when the Dag runs
        "consume": (True, None, "all_done", True, 2, None),
        "fan_out.member": (True, 2, "all_success", False, 0, None),
        "body.work": (False, None, "all_success", False, 0, "body"),
        "body.__loop_gate": (False, None, "all_success", False, 0, "body"),
    }
    assert {
        group_id: (g["is_mapped"], g["is_loop"], g["parse_time_mapped_count"])
        for group_id, g in groups.items()
    } == {
        "fan_out": (True, False, 2),
        "body": (False, True, None),
    }


@pytest.mark.parametrize("dag_kind", ["task_sdk", "scheduler"])
def test_job_facet_tells_mapped_task_groups_apart(dag_kind):
    with DAG("groups_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:

        @task_group
        def fan_out(x):
            EmptyOperator(task_id="member")

        fan_out.expand(x=[1, 2])
        with TaskGroup("plain"):
            EmptyOperator(task_id="work")
    if dag_kind == "scheduler":
        if not AIRFLOW_V_3_0_PLUS:
            pytest.skip("Airflow 2 has no separate scheduler Dag")
        dag = create_scheduler_dag(dag)

    groups = _get_task_groups_details(dag, edge_map=_build_labeled_edge_map(dag))

    assert {group_id: (g["is_mapped"], g["is_loop"]) for group_id, g in groups.items()} == {
        "fan_out": (True, False),
        "plain": (False, False),
    }


def test_get_task_groups_details_nested():
    with DAG("test_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1)) as dag:
        with TaskGroup("tg1", prefix_group_id=True) as tg:
            with TaskGroup("tg2", parent_group=tg) as tg2:
                with TaskGroup("tg3", parent_group=tg2):
                    pass

    result = _get_task_groups_details(dag, edge_map=_build_labeled_edge_map(dag))
    expected = {
        "tg1": {
            "parent_group": None,
            "is_mapped": False,
            "is_loop": False,
            "parse_time_mapped_count": None,
            "ui_color": "CornflowerBlue",
            "ui_fgcolor": "#000",
            "ui_label": "tg1",
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "tg1.tg2": {
            "parent_group": "tg1",
            "is_mapped": False,
            "is_loop": False,
            "parse_time_mapped_count": None,
            "ui_color": "CornflowerBlue",
            "ui_fgcolor": "#000",
            "ui_label": "tg2",
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
        "tg1.tg2.tg3": {
            "parent_group": "tg1.tg2",
            "is_mapped": False,
            "is_loop": False,
            "parse_time_mapped_count": None,
            "ui_color": "CornflowerBlue",
            "ui_fgcolor": "#000",
            "ui_label": "tg3",
            "downstream_task_edges": {},
            "downstream_group_edges": {},
        },
    }

    assert result == expected


def test_get_task_groups_details_no_task_groups():
    dag = DAG("test_dag", schedule=None, start_date=datetime.datetime(2024, 6, 1))
    assert _get_task_groups_details(dag, edge_map=_build_labeled_edge_map(dag)) == {}


@patch("airflow.providers.openlineage.conf.custom_run_facets", return_value=set())
def test_get_user_provided_run_facets_with_no_function_definition(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert result == {}


@patch(
    "airflow.providers.openlineage.conf.custom_run_facets",
    return_value={"unit.openlineage.utils.custom_facet_fixture.get_additional_test_facet"},
)
def test_get_user_provided_run_facets_with_function_definition(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert len(result) == 1
    assert result["additional_run_facet"].name == f"test-lineage-namespace-{TaskInstanceState.RUNNING}"
    assert result["additional_run_facet"].cluster == "TEST_test-dag.test-task"


@patch(
    "airflow.providers.openlineage.conf.custom_run_facets",
    return_value={
        "unit.openlineage.utils.custom_facet_fixture.get_additional_test_facet",
    },
)
def test_get_user_provided_run_facets_with_return_value_as_none(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=BashOperator(
                task_id="test-task",
                bash_command="exit 0;",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=BashOperator(
                task_id="test-task",
                bash_command="exit 0;",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert result == {}


@patch(
    "airflow.providers.openlineage.conf.custom_run_facets",
    return_value={
        "invalid_function",
        "unit.openlineage.utils.custom_facet_fixture.get_additional_test_facet",
        "unit.openlineage.utils.custom_facet_fixture.return_type_is_not_dict",
        "unit.openlineage.utils.custom_facet_fixture.get_another_test_facet",
    },
)
def test_get_user_provided_run_facets_with_multiple_function_definition(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert len(result) == 2
    assert result["additional_run_facet"].name == f"test-lineage-namespace-{TaskInstanceState.RUNNING}"
    assert result["additional_run_facet"].cluster == "TEST_test-dag.test-task"
    assert result["another_run_facet"] == {"name": "another-lineage-namespace"}


@patch(
    "airflow.providers.openlineage.conf.custom_run_facets",
    return_value={
        "unit.openlineage.utils.custom_facet_fixture.get_additional_test_facet",
        "unit.openlineage.utils.custom_facet_fixture.get_duplicate_test_facet_key",
    },
)
def test_get_user_provided_run_facets_with_duplicate_facet_keys(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert len(result) == 1
    assert result["additional_run_facet"].name == f"test-lineage-namespace-{TaskInstanceState.RUNNING}"
    assert result["additional_run_facet"].cluster == "TEST_test-dag.test-task"


@patch(
    "airflow.providers.openlineage.conf.custom_run_facets",
    return_value={"invalid_function"},
)
def test_get_user_provided_run_facets_with_invalid_function_definition(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert result == {}


@patch(
    "airflow.providers.openlineage.conf.custom_run_facets",
    return_value={"providers.unit.openlineage.utils.custom_facet_fixture.return_type_is_not_dict"},
)
def test_get_user_provided_run_facets_with_wrong_return_type_function(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert result == {}


@patch(
    "airflow.providers.openlineage.conf.custom_run_facets",
    return_value={"providers.unit.openlineage.utils.custom_facet_fixture.get_custom_facet_throws_exception"},
)
def test_get_user_provided_run_facets_with_exception(mock_custom_facet_funcs):
    if AIRFLOW_V_3_0_PLUS:
        sample_ti = create_task_instance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
            dag_version_id=mock.MagicMock(),
        )
    else:
        sample_ti = TaskInstance(
            task=EmptyOperator(
                task_id="test-task",
                dag=DAG("test-dag", schedule=None, start_date=datetime.datetime(2024, 7, 1)),
            ),
            state="running",
        )
    result = get_user_provided_run_facets(sample_ti, TaskInstanceState.RUNNING)
    assert result == {}


def test_daginfo_timetable_summary():
    from airflow.timetables.simple import NullTimetable

    dag = MagicMock()
    # timetable is enough to get summary
    dag.timetable = NullTimetable()
    dag.timetable_summary = None
    assert DagInfo(dag)["timetable_summary"] == "None"

    # but if summary is present, it's preferred
    dag.timetable_summary = "explicit_summary"
    assert DagInfo(dag)["timetable_summary"] == "explicit_summary"


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 tests")
class TestDagInfoAirflow2:
    def test_dag_info(self):
        with DAG(
            dag_id="dag_id",
            schedule="@once",
            start_date=datetime.datetime(2024, 6, 1),
            tags=["test"],
            description="test desc",
            owner_links={"some_owner": "https://airflow.apache.org"},
        ) as dag:
            task_0 = BashOperator(task_id="task_0", bash_command="exit 0;", owner="first")  # noqa: F841
            task_1 = BashOperator(task_id="task_1", bash_command="exit 1;", owner="second")  # noqa: F841

        result = dict(DagInfo(dag))
        assert sorted(result["owner"].split(", ")) == ["first", "second"]
        result.pop("owner")
        assert result == {
            "dag_id": "dag_id",
            "description": "test desc",
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "schedule_interval": "@once",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "['test']",
            "timetable": {},
            "timetable_summary": "@once",
            "owner_links": {"some_owner": "https://airflow.apache.org"},
        }

    def test_dag_info_schedule_cron(self):
        dag = DAG(
            dag_id="dag_id",
            schedule="*/4 3 * * *",
            start_date=datetime.datetime(2024, 6, 1),
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "schedule_interval": "*/4 3 * * *",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "timetable": {"expression": "*/4 3 * * *", "timezone": "UTC"},
            "timetable_summary": "*/4 3 * * *",
            "owner_links": {},
        }

    def test_dag_info_schedule_events_timetable(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=EventsTimetable(
                event_dates=[
                    pendulum.datetime(2025, 3, 3, 8, 27, tz="America/Chicago"),
                    pendulum.datetime(2025, 3, 17, 8, 27, tz="America/Chicago"),
                    pendulum.datetime(2025, 3, 22, 20, 50, tz="America/Chicago"),
                ],
                description="My Team's Baseball Games",
            ),
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "schedule_interval": "My Team's Baseball Games",
            "timetable_summary": "My Team's Baseball Games",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "event_dates": [
                    "2025-03-03 08:27:00-06:00",
                    "2025-03-17 08:27:00-05:00",
                    "2025-03-22 20:50:00-05:00",
                ],
                "restrict_to_events": False,
            },
        }

    def test_dag_info_schedule_list_single_dataset(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=[Asset(uri="uri1", extra={"a": 1})],
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "schedule_interval": "Dataset",
            "timetable_summary": "Dataset",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "dataset_condition": {
                    "__type": "dataset_all",
                    "objects": [{"__type": "dataset", "uri": "uri1", "extra": {"a": 1}}],
                }
            },
        }

    def test_dag_info_schedule_list_two_datasets(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=[Asset(uri="uri1", extra={"a": 1}), Asset(uri="uri2")],
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "schedule_interval": "Dataset",
            "timetable_summary": "Dataset",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "dataset_condition": {
                    "__type": "dataset_all",
                    "objects": [
                        {"__type": "dataset", "uri": "uri1", "extra": {"a": 1}},
                        {"__type": "dataset", "uri": "uri2", "extra": None},
                    ],
                }
            },
        }

    def test_dag_info_schedule_datasets_logical_condition(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=((Asset("uri1", extra={"a": 1}) | Asset("uri2")) & (Asset("uri3") | Asset("uri4"))),
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "schedule_interval": "Dataset",
            "timetable_summary": "Dataset",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "dataset_condition": {
                    "__type": "dataset_all",
                    "objects": [
                        {
                            "__type": "dataset_any",
                            "objects": [
                                {"__type": "dataset", "uri": "uri1", "extra": {"a": 1}},
                                {"__type": "dataset", "uri": "uri2", "extra": None},
                            ],
                        },
                        {
                            "__type": "dataset_any",
                            "objects": [
                                {"__type": "dataset", "uri": "uri3", "extra": None},
                                {"__type": "dataset", "uri": "uri4", "extra": None},
                            ],
                        },
                    ],
                }
            },
        }

    def test_dag_info_schedule_dataset_or_time_schedule(self):
        # Airflow 2 import, this test is only run on Airflow 2
        from airflow.timetables.datasets import DatasetOrTimeSchedule

        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=DatasetOrTimeSchedule(
                timetable=CronTriggerTimetable("*/4 3 * * *", timezone="UTC"),
                datasets=((Asset("uri1", extra={"a": 1}) | Asset("uri2")) & (Asset("uri3") | Asset("uri4"))),
            ),
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "schedule_interval": "Dataset or */4 3 * * *",
            "timetable_summary": "Dataset or */4 3 * * *",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "dataset_condition": {
                    "__type": "dataset_all",
                    "objects": [
                        {
                            "__type": "dataset_any",
                            "objects": [
                                {"__type": "dataset", "uri": "uri1", "extra": {"a": 1}},
                                {"__type": "dataset", "uri": "uri2", "extra": None},
                            ],
                        },
                        {
                            "__type": "dataset_any",
                            "objects": [
                                {"__type": "dataset", "uri": "uri3", "extra": None},
                                {"__type": "dataset", "uri": "uri4", "extra": None},
                            ],
                        },
                    ],
                },
                "timetable": {
                    "__type": "airflow.timetables.trigger.CronTriggerTimetable",
                    "__var": {"expression": "*/4 3 * * *", "timezone": "UTC", "interval": 0.0},
                },
            },
        }


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 tests")
class TestDagInfoAirflow210:
    def test_dag_info_schedule_single_dataset_directly(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=Asset(uri="uri1", extra={"a": 1}),
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {"dataset_condition": {"__type": "dataset", "uri": "uri1", "extra": {"a": 1}}},
            "schedule_interval": "Dataset",
            "timetable_summary": "Dataset",
        }


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 tests")
class TestDagInfoAirflow3:
    def test_dag_info(self):
        with DAG(
            dag_id="dag_id",
            schedule="@once",
            start_date=datetime.datetime(2024, 6, 1),
            tags={"test"},
            description="test desc",
            owner_links={"some_owner": "https://airflow.apache.org"},
        ) as dag:
            task_0 = BashOperator(task_id="task_0", bash_command="exit 0;", owner="first")  # noqa: F841
            task_1 = BashOperator(task_id="task_1", bash_command="exit 1;", owner="second")  # noqa: F841

        result = dict(DagInfo(dag))
        assert sorted(result["owner"].split(", ")) == ["first", "second"]
        result.pop("owner")
        assert result == {
            "dag_id": "dag_id",
            "description": "test desc",
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "['test']",
            "timetable": {},
            "timetable_summary": "@once",
            "owner_links": {"some_owner": "https://airflow.apache.org"},
        }

    def test_dag_info_schedule_cron(self):
        dag = DAG(
            dag_id="dag_id",
            schedule="*/4 3 * * *",
            start_date=datetime.datetime(2024, 6, 1),
        )

        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {"expression": "*/4 3 * * *", "timezone": "UTC"},
            "timetable_summary": "*/4 3 * * *",
        }

    def test_dag_info_schedule_events_timetable(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=EventsTimetable(
                event_dates=[
                    pendulum.datetime(2025, 3, 3, 8, 27, tz="America/Chicago"),
                    pendulum.datetime(2025, 3, 17, 8, 27, tz="America/Chicago"),
                    pendulum.datetime(2025, 3, 22, 20, 50, tz="America/Chicago"),
                ],
                description="My Team's Baseball Games",
            ),
        )

        timetable = {
            "event_dates": [
                "2025-03-03T08:27:00-06:00",
                "2025-03-17T08:27:00-05:00",
                "2025-03-22T20:50:00-05:00",
            ],
            "restrict_to_events": False,
        }
        if AIRFLOW_V_3_0_3_PLUS:
            timetable.update(
                {
                    "_summary": "My Team's Baseball Games",
                    "description": "My Team's Baseball Games",
                }
            )
            timetable["description"] = "My Team's Baseball Games"
        result = DagInfo(dag)
        assert dict(result) == {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": timetable,
            "timetable_summary": "My Team's Baseball Games",
        }

    def test_dag_info_schedule_single_asset_directly(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=Asset(uri="uri1", extra={"a": 1}),
        )

        result = DagInfo(dag)
        expected: dict = {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "asset_condition": {
                    "__type": "asset",
                    "uri": "uri1",
                    "name": "uri1",
                    "group": "asset",
                    "extra": {"a": 1},
                },
            },
            "timetable_summary": "Asset",
        }
        if AIRFLOW_V_3_4_PLUS:
            expected["timetable"]["batch_asset_events"] = False
        assert dict(result) == expected

    def test_dag_info_schedule_list_single_assets(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=[Asset(uri="uri1", extra={"a": 1})],
        )

        result = DagInfo(dag)
        expected: dict = {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "asset_condition": {
                    "__type": "asset_all",
                    "objects": [
                        {
                            "__type": "asset",
                            "uri": "uri1",
                            "name": "uri1",
                            "group": "asset",
                            "extra": {"a": 1},
                        }
                    ],
                },
            },
            "timetable_summary": "Asset",
        }
        if AIRFLOW_V_3_4_PLUS:
            expected["timetable"]["batch_asset_events"] = False
        assert dict(result) == expected

    def test_dag_info_schedule_list_two_assets(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=[Asset(uri="uri1", extra={"a": 1}), Asset(uri="uri2")],
        )

        result = DagInfo(dag)
        expected: dict = {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "asset_condition": {
                    "__type": "asset_all",
                    "objects": [
                        {
                            "__type": "asset",
                            "uri": "uri1",
                            "name": "uri1",
                            "group": "asset",
                            "extra": {"a": 1},
                        },
                        {"__type": "asset", "uri": "uri2", "name": "uri2", "group": "asset", "extra": {}},
                    ],
                },
            },
            "timetable_summary": "Asset",
        }
        if AIRFLOW_V_3_4_PLUS:
            expected["timetable"]["batch_asset_events"] = True
        assert dict(result) == expected

    def test_dag_info_schedule_assets_logical_condition(self):
        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=((Asset("uri1", extra={"a": 1}) | Asset("uri2")) & (Asset("uri3") | Asset("uri4"))),
        )

        result = DagInfo(dag)
        expected: dict = {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "asset_condition": {
                    "__type": "asset_all",
                    "objects": [
                        {
                            "__type": "asset_any",
                            "objects": [
                                {
                                    "__type": "asset",
                                    "uri": "uri1",
                                    "name": "uri1",
                                    "group": "asset",
                                    "extra": {"a": 1},
                                },
                                {
                                    "__type": "asset",
                                    "uri": "uri2",
                                    "name": "uri2",
                                    "group": "asset",
                                    "extra": {},
                                },
                            ],
                        },
                        {
                            "__type": "asset_any",
                            "objects": [
                                {
                                    "__type": "asset",
                                    "uri": "uri3",
                                    "name": "uri3",
                                    "group": "asset",
                                    "extra": {},
                                },
                                {
                                    "__type": "asset",
                                    "uri": "uri4",
                                    "name": "uri4",
                                    "group": "asset",
                                    "extra": {},
                                },
                            ],
                        },
                    ],
                },
            },
            "timetable_summary": "Asset",
        }
        if AIRFLOW_V_3_4_PLUS:
            expected["timetable"]["batch_asset_events"] = True
        assert dict(result) == expected

    def test_dag_info_schedule_asset_or_time_schedule(self):
        from airflow.timetables.assets import AssetOrTimeSchedule

        dag = DAG(
            dag_id="dag_id",
            start_date=datetime.datetime(2024, 6, 1),
            schedule=AssetOrTimeSchedule(
                timetable=CronTriggerTimetable("*/4 3 * * *", timezone="UTC"),
                assets=((Asset("uri1", extra={"a": 1}) | Asset("uri2")) & (Asset("uri3") | Asset("uri4"))),
            ),
        )

        result = DagInfo(dag)
        expected: dict = {
            "dag_id": "dag_id",
            "description": None,
            "fileloc": pathlib.Path(__file__).resolve().as_posix(),
            "owner": "",
            "start_date": "2024-06-01T00:00:00+00:00",
            "tags": "[]",
            "owner_links": {},
            "timetable": {
                "asset_condition": {
                    "__type": "asset_all",
                    "objects": [
                        {
                            "__type": "asset_any",
                            "objects": [
                                {
                                    "__type": "asset",
                                    "uri": "uri1",
                                    "name": "uri1",
                                    "group": "asset",
                                    "extra": {"a": 1},
                                },
                                {
                                    "__type": "asset",
                                    "uri": "uri2",
                                    "name": "uri2",
                                    "group": "asset",
                                    "extra": {},
                                },
                            ],
                        },
                        {
                            "__type": "asset_any",
                            "objects": [
                                {
                                    "__type": "asset",
                                    "uri": "uri3",
                                    "name": "uri3",
                                    "group": "asset",
                                    "extra": {},
                                },
                                {
                                    "__type": "asset",
                                    "uri": "uri4",
                                    "name": "uri4",
                                    "group": "asset",
                                    "extra": {},
                                },
                            ],
                        },
                    ],
                },
                "timetable": {
                    "__type": "airflow.timetables.trigger.CronTriggerTimetable",
                    "__var": {
                        "expression": "*/4 3 * * *",
                        "timezone": "UTC",
                        "interval": 0.0,
                        "run_immediately": False,
                    },
                },
            },
            "timetable_summary": "Asset or */4 3 * * *",
        }
        if AIRFLOW_V_3_4_PLUS:
            expected["timetable"]["batch_asset_events"] = True
        assert dict(result) == expected


class TestDagRunInfoDeadlines:
    """Tests for deadline state and alert definitions in DagRunInfo."""

    def test_dagrun_no_deadlines_attribute(self):
        dagrun = MagicMock(spec=[])
        assert DagRunInfo.deadlines(dagrun) is None

    def test_dagrun_empty_deadlines(self):
        dagrun = MagicMock()
        dagrun.deadlines = []
        assert DagRunInfo.deadlines(dagrun) is None

    def test_dagrun_with_deadline_and_alert(self):
        alert = MagicMock(spec=["name", "description", "reference", "interval", "callback_def"])
        alert.name = "SLA Alert"
        alert.description = "Must finish within 1 hour"
        alert.reference = {"reference_type": "DagRunLogicalDateDeadline"}
        alert.interval = 3600.0
        alert.callback_def = {"path": "my_module.on_deadline_missed", "kwargs": {}}

        deadline = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        deadline.deadline_time = datetime.datetime(2025, 6, 1, 12, 0, 0, tzinfo=datetime.UTC)
        deadline.missed = False
        deadline.deadline_alert = alert

        dagrun = MagicMock()
        dagrun.deadlines = [deadline]

        assert DagRunInfo.deadlines(dagrun) == {
            "alerts": [
                {
                    "deadline_time": "2025-06-01T12:00:00+00:00",
                    "missed": False,
                    "name": "SLA Alert",
                    "description": "Must finish within 1 hour",
                    "reference": {"reference_type": "DagRunLogicalDateDeadline"},
                    "interval": 3600.0,
                    "callback_def": {"path": "my_module.on_deadline_missed", "kwargs": {}},
                },
            ],
        }

    def test_dagrun_with_multiple_deadlines(self):
        alert1 = MagicMock(spec=["name", "description", "reference", "interval", "callback_def"])
        alert1.name = None
        alert1.description = None
        alert1.reference = {"reference_type": "DagRunLogicalDateDeadline"}
        alert1.interval = 3600.0
        alert1.callback_def = {"path": "mod.cb1", "kwargs": {}}

        alert2 = MagicMock(spec=["name", "description", "reference", "interval", "callback_def"])
        alert2.name = "Queued Deadline"
        alert2.description = None
        alert2.reference = {"reference_type": "DagRunQueuedAtDeadline"}
        alert2.interval = 7200.0
        alert2.callback_def = {"path": "mod.cb2", "kwargs": {"notify": True}}

        d1 = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        d1.deadline_time = datetime.datetime(2025, 6, 1, 12, 0, 0, tzinfo=datetime.UTC)
        d1.missed = True
        d1.deadline_alert = alert1

        d2 = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        d2.deadline_time = datetime.datetime(2025, 6, 1, 14, 0, 0, tzinfo=datetime.UTC)
        d2.missed = False
        d2.deadline_alert = alert2

        dagrun = MagicMock()
        dagrun.deadlines = [d1, d2]

        assert DagRunInfo.deadlines(dagrun) == {
            "alerts": [
                {
                    "deadline_time": "2025-06-01T12:00:00+00:00",
                    "missed": True,
                    "reference": {"reference_type": "DagRunLogicalDateDeadline"},
                    "interval": 3600.0,
                    "callback_def": {"path": "mod.cb1", "kwargs": {}},
                },
                {
                    "deadline_time": "2025-06-01T14:00:00+00:00",
                    "missed": False,
                    "name": "Queued Deadline",
                    "reference": {"reference_type": "DagRunQueuedAtDeadline"},
                    "interval": 7200.0,
                    "callback_def": {"path": "mod.cb2", "kwargs": {"notify": True}},
                },
            ],
        }

    def test_dagrun_deadline_alert_access_fails(self):
        """When the alert relationship can't be loaded, execution details still appear."""
        deadline = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        deadline.deadline_time = datetime.datetime(2025, 6, 1, 12, 0, 0, tzinfo=datetime.UTC)
        deadline.missed = False
        type(deadline).deadline_alert = PropertyMock(side_effect=Exception("DB not available"))

        dagrun = MagicMock()
        dagrun.deadlines = [deadline]

        assert DagRunInfo.deadlines(dagrun) == {
            "alerts": [
                {
                    "deadline_time": "2025-06-01T12:00:00+00:00",
                    "missed": False,
                },
            ],
        }

    def test_dagrun_deadline_none_alert_fields_excluded(self):
        """None-valued alert fields are excluded from the output."""
        alert = MagicMock(spec=["name", "description", "reference", "interval", "callback_def"])
        alert.name = None
        alert.description = None
        alert.reference = {"reference_type": "DagRunLogicalDateDeadline"}
        alert.interval = 3600.0
        alert.callback_def = None

        deadline = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        deadline.deadline_time = datetime.datetime(2025, 6, 1, 12, 0, 0, tzinfo=datetime.UTC)
        deadline.missed = True
        deadline.deadline_alert = alert

        dagrun = MagicMock()
        dagrun.deadlines = [deadline]

        result = DagRunInfo.deadlines(dagrun)
        assert result == {
            "alerts": [
                {
                    "deadline_time": "2025-06-01T12:00:00+00:00",
                    "missed": True,
                    "reference": {"reference_type": "DagRunLogicalDateDeadline"},
                    "interval": 3600.0,
                },
            ],
        }
        assert "name" not in result["alerts"][0]
        assert "description" not in result["alerts"][0]
        assert "callback_def" not in result["alerts"][0]

    def test_dagrun_deadlines_property_raises(self):
        """When accessing dagrun.deadlines itself raises, return None."""
        dagrun = MagicMock()
        type(dagrun).deadlines = PropertyMock(side_effect=Exception("Session closed"))

        assert DagRunInfo.deadlines(dagrun) is None

    def test_dagrun_deadline_time_isoformat_raises(self):
        """When deadline_time.isoformat() raises, that deadline is skipped."""
        bad_time = MagicMock()
        bad_time.isoformat.side_effect = AttributeError("not a datetime")

        deadline = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        deadline.deadline_time = bad_time
        deadline.missed = False
        deadline.deadline_alert = None

        dagrun = MagicMock()
        dagrun.deadlines = [deadline]

        assert DagRunInfo.deadlines(dagrun) is None

    def test_dagrun_bad_deadline_skipped_others_preserved(self):
        """A failing deadline is skipped; valid siblings still appear."""
        bad_deadline = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        bad_time = MagicMock()
        bad_time.isoformat.side_effect = TypeError("broken")
        bad_deadline.deadline_time = bad_time
        bad_deadline.missed = False
        bad_deadline.deadline_alert = None

        good_deadline = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        good_deadline.deadline_time = datetime.datetime(2025, 6, 1, 14, 0, 0, tzinfo=datetime.UTC)
        good_deadline.missed = True
        good_deadline.deadline_alert = None

        dagrun = MagicMock()
        dagrun.deadlines = [bad_deadline, good_deadline]

        assert DagRunInfo.deadlines(dagrun) == {
            "alerts": [
                {
                    "deadline_time": "2025-06-01T14:00:00+00:00",
                    "missed": True,
                },
            ],
        }

    def test_dagrun_alert_attribute_access_raises(self):
        """When reading an attribute on the alert object raises, execution details still appear."""
        alert = MagicMock(spec=["name", "description", "reference", "interval", "callback_def"])
        alert.name = "Good Name"
        type(alert).reference = PropertyMock(side_effect=Exception("Column error"))

        deadline = MagicMock(spec=["deadline_time", "missed", "deadline_alert"])
        deadline.deadline_time = datetime.datetime(2025, 6, 1, 12, 0, 0, tzinfo=datetime.UTC)
        deadline.missed = False
        deadline.deadline_alert = alert

        dagrun = MagicMock()
        dagrun.deadlines = [deadline]

        result = DagRunInfo.deadlines(dagrun)
        assert result == {
            "alerts": [
                {
                    "deadline_time": "2025-06-01T12:00:00+00:00",
                    "missed": False,
                },
            ],
        }


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 test")
@patch.object(DagRun, "dag_versions", new_callable=PropertyMock)
def test_dagrun_info_af3(mocked_dag_versions):
    from airflow.models.dag_version import DagVersion
    from airflow.utils.types import DagRunTriggeredByType

    date = datetime.datetime(2024, 6, 1, tzinfo=datetime.UTC)
    dv1 = DagVersion()
    dv2 = DagVersion()
    dv2.id = "version_id"
    dv2.version_number = "version_number"
    dv2.bundle_name = "bundle_name"
    dv2.bundle_version = "bundle_version"
    dv2.version_data = {"some": "data"}

    optional_args = {}
    if AIRFLOW_V_3_2_PLUS:
        optional_args["note"] = "note"
        optional_args["partition_key"] = "some_partition_key"
        optional_args["partition_date"] = date

    mocked_dag_versions.return_value = [dv1, dv2]
    dagrun = DagRun(
        dag_id="dag_id",
        run_id="dag_run__run_id",
        queued_at=date,
        logical_date=date,
        run_after=date,
        start_date=date,
        conf={"a": 1},
        state=DagRunState.RUNNING,
        run_type=DagRunType.MANUAL,
        creating_job_id=123,
        data_interval=(date, date),
        triggered_by=DagRunTriggeredByType.UI,
        backfill_id=999,
        bundle_version="bundle_version",
        **optional_args,
    )
    assert dagrun.dag_versions == [dv1, dv2]
    dagrun.end_date = date + datetime.timedelta(seconds=74, microseconds=546)
    dagrun.triggering_user_name = "my_user"

    optional_result = {}
    if AIRFLOW_V_3_2_PLUS:
        optional_result["partition_key"] = "some_partition_key"
        optional_result["partition_date"] = "2024-06-01T00:00:00+00:00"

    if AIRFLOW_V_3_3_PLUS:
        optional_result["dag_version_data"] = {"some": "data"}

    result = DagRunInfo(dagrun)
    assert dict(result) == {
        "conf": {"a": 1},
        "clear_number": 0,
        "dag_id": "dag_id",
        "dag_team_name": None,
        "dag_version_data": None,
        "data_interval_end": "2024-06-01T00:00:00+00:00",
        "data_interval_start": "2024-06-01T00:00:00+00:00",
        "duration": 74.000546,
        "deadlines": None,
        "end_date": "2024-06-01T00:01:14.000546+00:00",
        "run_id": "dag_run__run_id",
        "run_type": DagRunType.MANUAL,
        "start_date": "2024-06-01T00:00:00+00:00",
        "logical_date": "2024-06-01T00:00:00+00:00",
        "run_after": "2024-06-01T00:00:00+00:00",
        "dag_bundle_name": "bundle_name",
        "dag_bundle_version": "bundle_version",
        "dag_version_id": "version_id",
        "dag_version_number": "version_number",
        "triggered_by": DagRunTriggeredByType.UI,
        "triggering_user_name": "my_user",
        "note": optional_args.get("note"),
        **optional_result,
    }


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 test")
def test_dagrun_info_af2():
    date = datetime.datetime(2024, 6, 1, tzinfo=datetime.UTC)
    dag = DAG(
        "dag_id",
        schedule=None,
        start_date=date,
    )

    dagrun = dag.create_dagrun(
        run_id="dag_run__run_id",
        data_interval=(date, date),
        run_type=DagRunType.MANUAL,
        state=DagRunState.RUNNING,
        execution_date=date,
        conf={"a": 1},
    )
    dagrun.start_date = date
    dagrun.end_date = date + datetime.timedelta(seconds=74, microseconds=546)

    result = DagRunInfo(dagrun)
    assert dict(result) == {
        "conf": {"a": 1},
        "clear_number": 0,
        "dag_id": "dag_id",
        "dag_team_name": None,
        "data_interval_end": "2024-06-01T00:00:00+00:00",
        "data_interval_start": "2024-06-01T00:00:00+00:00",
        "duration": 74.000546,
        "deadlines": None,
        "end_date": "2024-06-01T00:01:14.000546+00:00",
        "run_id": "dag_run__run_id",
        "run_type": DagRunType.MANUAL,
        "external_trigger": False,
        "start_date": "2024-06-01T00:00:00+00:00",
        "execution_date": "2024-06-01T00:00:00+00:00",
        "logical_date": "2024-06-01T00:00:00+00:00",
        "dag_bundle_name": None,
        "dag_bundle_version": None,
        "dag_version_id": None,
        "dag_version_number": None,
        "dag_version_data": None,
        "note": None,
    }


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 test")
def test_taskinstance_info_af3():
    from airflow.sdk.api.datamodels._generated import TaskInstance
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    task = BaseOperator(task_id="hello")
    task._is_mapped = True
    dag_id = "basic_task"

    dag = DAG(dag_id=dag_id, start_date=timezone.datetime(2024, 12, 3))
    task.dag = dag

    ti_id = uuid7()
    ti = TaskInstance(
        id=ti_id,
        task_id=task.task_id,
        dag_id=dag_id,
        run_id="test_run",
        try_number=1,
        map_index=2,
        dag_version_id=ti_id,
    )
    start_date = timezone.datetime(2025, 1, 1)

    runtime_ti = RuntimeTaskInstance.model_construct(
        **ti.model_dump(exclude_unset=True),
        task=task,
        _ti_context_from_server=None,
        start_date=start_date,
    )
    runtime_ti.end_date = start_date + datetime.timedelta(seconds=12, milliseconds=345)
    bundle_instance = MagicMock(version="bundle_version")
    bundle_instance.name = "bundle_name"
    runtime_ti.bundle_instance = bundle_instance
    runtime_ti.max_tries = 3
    runtime_ti.state = TaskInstanceState.UP_FOR_RETRY

    assert dict(TaskInstanceInfo(runtime_ti)) == {
        "duration": 12.345,
        "start_date": "2025-01-01T00:00:00+00:00",
        "end_date": "2025-01-01T00:00:12.345000+00:00",
        "id": str(runtime_ti.id),
        "log_url": runtime_ti.log_url,
        "map_index": 2,
        "max_tries": 3,
        "rendered_map_index": None,
        "state": "up_for_retry",
        "try_number": 1,
        # Runtime task instances of Airflow 3.0 have no Dag version
        "dag_version_id": str(v) if (v := getattr(runtime_ti, "dag_version_id", None)) else None,
        "dag_bundle_version": "bundle_version",
        "dag_bundle_name": "bundle_name",
    }

    runtime_ti.rendered_map_index = "country=PL"
    assert dict(TaskInstanceInfo(runtime_ti))["rendered_map_index"] == "country=PL"

    # Should only be included if task is mapped
    runtime_ti.map_index = -1
    runtime_ti.rendered_map_index = None
    result = dict(TaskInstanceInfo(runtime_ti))
    assert result["map_index"] is None
    assert result["rendered_map_index"] is None


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 test")
@pytest.mark.parametrize("rendered", ["country=PL", None])
def test_stored_task_instance_info_has_only_a_rendered_map_index_label(rendered):
    task_obj = PythonOperator(task_id="task_id", python_callable=lambda x: x)
    ti = TaskInstance(task=task_obj, run_id="task_instance_run_id", map_index=2, dag_version_id=uuid7())
    ti._rendered_map_index = rendered

    info = dict(TaskInstanceInfo(ti, position=TaskInstancePosition(in_loop=False, map_index=2)))

    # The stored task instance's own rendered_map_index would fall back to "2", which the worker doesn't send
    assert info["rendered_map_index"] == rendered


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 test")
@patch.object(TaskInstance, "log_url", "some_log_url")  # Depends on the host, hard to test exact value
def test_taskinstance_info_af2():
    some_date = datetime.datetime(2024, 6, 1, tzinfo=datetime.UTC)
    task_obj = PythonOperator(task_id="task_id", python_callable=lambda x: x)
    ti = TaskInstance(
        task=task_obj, run_id="task_instance_run_id", state=TaskInstanceState.RUNNING, map_index=2
    )
    # Left from the previous try, as end_date is cleared when the next one starts, so it isn't reported
    ti.duration = 12.345
    ti.queued_dttm = some_date

    assert dict(TaskInstanceInfo(ti)) == {
        "map_index": 2,
        "rendered_map_index": None,
        "pool": "default_pool",
        "try_number": 0,
        "max_tries": 0,
        "state": TaskInstanceState.RUNNING,
        "queued_dttm": "2024-06-01T00:00:00+00:00",
        "log_url": "some_log_url",
        "dag_version_id": None,
        "dag_bundle_name": None,
        "dag_bundle_version": None,
    }

    # Also tested manually that it works well on AF2, hard to test hybrid property so just mocking it here
    with patch.object(TaskInstance, "rendered_map_index", "country=PL"):
        assert dict(TaskInstanceInfo(ti))["rendered_map_index"] == "country=PL"

    ti_unmapped = TaskInstance(
        task=task_obj, run_id="task_instance_run_id", state=TaskInstanceState.RUNNING, map_index=-1
    )
    # Should only be included if task is mapped
    with patch.object(TaskInstance, "rendered_map_index", "should-not-be-emitted"):
        result = dict(TaskInstanceInfo(ti_unmapped))
    assert result["map_index"] is None
    assert result["rendered_map_index"] is None


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 test")
def test_task_info_af3():
    class CustomOperator(PythonOperator):
        def __init__(self, *args, **kwargs):
            # Mock some specific attributes from different operators
            self.deferrable = True  # Deferrable operators
            self.column_mapping = "column_mapping"  # SQLColumnCheckOperator
            self.column_names = "column_names"  # SQLInsertRowsOperator
            self.database = "database"  # BaseSQlOperator
            self.execution_date = "execution_date"  # AF 2 ExternalTaskMarker (if run, as it's EmptyOperator)
            self.external_dag_id = (
                "external_dag_id"  # ExternalTaskSensor and ExternalTaskMarker (if run, as it's EmptyOperator)
            )
            self.external_dates_filter = "external_dates_filter"  # ExternalTaskSensor
            self.external_task_group_id = "external_task_group_id"  # ExternalTaskSensor
            self.external_task_id = "external_task_id"  # ExternalTaskSensor and ExternalTaskMarker (if run, as it's EmptyOperator)
            self.external_task_ids = "external_task_ids"  # ExternalTaskSensor
            self.follow_branch = "follow_branch"  # BranchSQLOperator
            self.follow_task_ids_if_false = "follow_task_ids_if_false"  # BranchSQLOperator
            self.follow_task_ids_if_true = "follow_task_ids_if_true"  # BranchSQLOperator
            self.ignore_zero = "ignore_zero"  # SQLIntervalCheckOperator
            self.logical_date = "logical_date"  # AF 3 ExternalTaskMarker (if run, as it's EmptyOperator)
            self.max_threshold = "max_threshold"  # SQLThresholdCheckOperator
            self.metrics_thresholds = "metrics_thresholds"  # SQLIntervalCheckOperator
            self.min_threshold = "min_threshold"  # SQLThresholdCheckOperator
            self.parameters = "parameters"  # SQLCheckOperator, SQLValueCheckOperator and BranchSQLOperator
            self.pass_value = "pass_value"  # SQLValueCheckOperator
            self.postoperator = "postoperator"  # SQLInsertRowsOperator
            self.preoperator = "preoperator"  # SQLInsertRowsOperator
            self.ratio_formula = "ratio_formula"  # SQLIntervalCheckOperator
            self.table_name_with_schema = "table_name_with_schema"  # SQLInsertRowsOperator
            self.tol = "tol"  # SQLValueCheckOperator
            self.trigger_dag_id = "trigger_dag_id"  # TriggerDagRunOperator
            self.trigger_run_id = "trigger_run_id"  # TriggerDagRunOperator
            self.note = "note"  # TriggerDagRunOperator
            self.hitl_summary = "hitl_summary"  # HITLOperator
            super().__init__(*args, **kwargs)

    with DAG(
        dag_id="dag",
        schedule="@once",
        start_date=datetime.datetime(2024, 6, 1),
    ) as dag:
        task_0 = BashOperator(task_id="task_0", bash_command="exit 0;", dag=dag)
        task_1 = BashOperator(task_id="task_1", bash_command="exit 0;", dag=dag)

        with TaskGroup("section_1", prefix_group_id=True) as tg:
            task_10 = CustomOperator(
                task_id="task_3",
                python_callable=lambda: 1,
                inlets=[Asset(uri="uri1", extra={"a": 1})],
                outlets=[Asset(uri="uri2", extra={"b": 2}), Asset(uri="uri3", extra={"c": 3})],
            )

        task_0 >> task_10
        tg >> task_1

    result = TaskInfo(task_10)
    tg_info = TaskGroupInfo(tg)
    assert dict(tg_info) == {
        "downstream_group_ids": "[]",
        "downstream_task_ids": "['task_1']",
        "group_id": "section_1",
        "unique_group_id": "section_1",
        "prefix_group_id": True,
        "tooltip": "",
        "upstream_group_ids": "[]",
        "upstream_task_ids": "[]",
    }
    assert dict(result) == {
        "deferrable": True,
        "depends_on_past": False,
        "downstream_task_ids": "['task_1']",
        "execution_timeout": None,
        "executor_config": {},
        "hitl_summary": "hitl_summary",
        "ignore_first_depends_on_past": False,
        "inlets": "[{'name': 'uri1', 'uri': 'uri1', 'extra': {'a': 1}, 'type': 'asset'}]",
        "inlets_list": [{"name": "uri1", "uri": "uri1", "extra": {"a": 1}, "type": "asset"}],
        "mapped": False,
        "max_active_tis_per_dag": None,
        "max_active_tis_per_dagrun": None,
        "max_retry_delay": None,
        "multiple_outputs": False,
        "note": "note",
        "operator_class": "CustomOperator",
        "operator_class_path": get_fully_qualified_class_name(task_10),
        "operator_provider_version": None,  # Custom operator doesn't have provider version
        "outlets": "[{'name': 'uri2', 'uri': 'uri2', 'extra': {'b': 2}, 'type': 'asset'}, {'name': 'uri3', 'uri': 'uri3', 'extra': {'c': 3}, 'type': 'asset'}]",
        "outlets_list": [
            {"name": "uri2", "uri": "uri2", "extra": {"b": 2}, "type": "asset"},
            {"name": "uri3", "uri": "uri3", "extra": {"c": 3}, "type": "asset"},
        ],
        "owner": "airflow",
        "priority_weight": 1,
        "queue": "default",
        "retries": 0,
        "retry_delay": "300.0 seconds",
        "retry_exponential_backoff": False,
        "run_as_user": None,
        "loop": None,
        "task_group": tg_info,
        "task_id": "section_1.task_3",
        "trigger_rule": "all_success",
        "upstream_task_ids": "['task_0']",
        "wait_for_downstream": False,
        "wait_for_past_depends_before_skipping": False,
        # Operator-specific useful attributes
        "column_mapping": "column_mapping",
        "column_names": "column_names",
        "database": "database",
        "execution_date": "execution_date",
        "external_dag_id": "external_dag_id",
        "external_dates_filter": "external_dates_filter",
        "external_task_group_id": "external_task_group_id",
        "external_task_id": "external_task_id",
        "external_task_ids": "external_task_ids",
        "follow_branch": "follow_branch",
        "follow_task_ids_if_false": "follow_task_ids_if_false",
        "follow_task_ids_if_true": "follow_task_ids_if_true",
        "ignore_zero": "ignore_zero",
        "logical_date": "logical_date",
        "max_threshold": "max_threshold",
        "metrics_thresholds": "metrics_thresholds",
        "min_threshold": "min_threshold",
        "parameters": "parameters",
        "pass_value": "pass_value",
        "postoperator": "postoperator",
        "preoperator": "preoperator",
        "ratio_formula": "ratio_formula",
        "table_name_with_schema": "table_name_with_schema",
        "tol": "tol",
        "trigger_dag_id": "trigger_dag_id",
        "trigger_run_id": "trigger_run_id",
    }


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 test")
def test_task_info_af2():
    class CustomOperator(PythonOperator):
        def __init__(self, *args, **kwargs):
            # Mock some specific attributes from different operators
            self.deferrable = True  # Deferrable operators
            self.column_mapping = "column_mapping"  # SQLColumnCheckOperator
            self.column_names = "column_names"  # SQLInsertRowsOperator
            self.database = "database"  # BaseSQlOperator
            self.execution_date = "execution_date"  # AF 2 ExternalTaskMarker (if run, as it's EmptyOperator)
            self.external_dag_id = (
                "external_dag_id"  # ExternalTaskSensor and ExternalTaskMarker (if run, as it's EmptyOperator)
            )
            self.external_dates_filter = "external_dates_filter"  # ExternalTaskSensor
            self.external_task_group_id = "external_task_group_id"  # ExternalTaskSensor
            self.external_task_id = "external_task_id"  # ExternalTaskSensor and ExternalTaskMarker (if run, as it's EmptyOperator)
            self.external_task_ids = "external_task_ids"  # ExternalTaskSensor
            self.follow_branch = "follow_branch"  # BranchSQLOperator
            self.follow_task_ids_if_false = "follow_task_ids_if_false"  # BranchSQLOperator
            self.follow_task_ids_if_true = "follow_task_ids_if_true"  # BranchSQLOperator
            self.ignore_zero = "ignore_zero"  # SQLIntervalCheckOperator
            self.logical_date = "logical_date"  # AF 3 ExternalTaskMarker (if run, as it's EmptyOperator)
            self.max_threshold = "max_threshold"  # SQLThresholdCheckOperator
            self.metrics_thresholds = "metrics_thresholds"  # SQLIntervalCheckOperator
            self.min_threshold = "min_threshold"  # SQLThresholdCheckOperator
            self.parameters = "parameters"  # SQLCheckOperator, SQLValueCheckOperator and BranchSQLOperator
            self.pass_value = "pass_value"  # SQLValueCheckOperator
            self.postoperator = "postoperator"  # SQLInsertRowsOperator
            self.preoperator = "preoperator"  # SQLInsertRowsOperator
            self.ratio_formula = "ratio_formula"  # SQLIntervalCheckOperator
            self.table_name_with_schema = "table_name_with_schema"  # SQLInsertRowsOperator
            self.tol = "tol"  # SQLValueCheckOperator
            self.trigger_dag_id = "trigger_dag_id"  # TriggerDagRunOperator
            self.trigger_run_id = "trigger_run_id"  # TriggerDagRunOperator
            self.note = "note"  # TriggerDagRunOperator
            self.hitl_summary = "hitl_summary"  # HITLOperator
            super().__init__(*args, **kwargs)

    with DAG(
        dag_id="dag",
        schedule="@once",
        start_date=datetime.datetime(2024, 6, 1),
    ) as dag:
        task_0 = BashOperator(task_id="task_0", bash_command="exit 0;", dag=dag)
        task_1 = BashOperator(task_id="task_1", bash_command="exit 0;", dag=dag)

        with TaskGroup("section_1", prefix_group_id=True) as tg:
            task_10 = CustomOperator(
                task_id="task_3",
                python_callable=lambda: 1,
                inlets=[Asset(uri="uri1", extra={"a": 1})],
                outlets=[Asset(uri="uri2", extra={"b": 2}), Asset(uri="uri3", extra={"c": 3})],
            )

        task_0 >> task_10
        tg >> task_1

    result = TaskInfo(task_10)
    tg_info = TaskGroupInfo(tg)
    assert dict(tg_info) == {
        "downstream_group_ids": "[]",
        "downstream_task_ids": "['task_1']",
        "group_id": "section_1",
        "unique_group_id": "section_1",
        "prefix_group_id": True,
        "tooltip": "",
        "upstream_group_ids": "[]",
        "upstream_task_ids": "[]",
    }
    assert dict(result) == {
        "deferrable": True,
        "depends_on_past": False,
        "downstream_task_ids": "['task_1']",
        "execution_timeout": None,
        "executor_config": {},
        "hitl_summary": "hitl_summary",
        "ignore_first_depends_on_past": True,
        "is_setup": False,
        "is_teardown": False,
        "sla": None,
        "inlets": "[{'name': 'uri1', 'uri': 'uri1', 'extra': {'a': 1}, 'type': 'asset'}]",
        "inlets_list": [{"name": "uri1", "uri": "uri1", "extra": {"a": 1}, "type": "asset"}],
        "mapped": False,
        "max_active_tis_per_dag": None,
        "max_active_tis_per_dagrun": None,
        "max_retry_delay": None,
        "multiple_outputs": False,
        "operator_class": "CustomOperator",
        "operator_class_path": get_fully_qualified_class_name(task_10),
        "operator_provider_version": None,  # Custom operator doesn't have provider version
        "outlets": "[{'name': 'uri2', 'uri': 'uri2', 'extra': {'b': 2}, 'type': 'asset'}, {'name': 'uri3', 'uri': 'uri3', 'extra': {'c': 3}, 'type': 'asset'}]",
        "outlets_list": [
            {"name": "uri2", "uri": "uri2", "extra": {"b": 2}, "type": "asset"},
            {"name": "uri3", "uri": "uri3", "extra": {"c": 3}, "type": "asset"},
        ],
        "owner": "airflow",
        "priority_weight": 1,
        "queue": "default",
        "retries": 0,
        "retry_delay": "300.0 seconds",
        "retry_exponential_backoff": False,
        "run_as_user": None,
        "loop": None,
        "task_group": tg_info,
        "task_id": "section_1.task_3",
        "trigger_rule": "all_success",
        "upstream_task_ids": "['task_0']",
        "wait_for_downstream": False,
        "wait_for_past_depends_before_skipping": False,
        # Operator-specific useful attributes
        "column_mapping": "column_mapping",
        "column_names": "column_names",
        "database": "database",
        "execution_date": "execution_date",
        "external_dag_id": "external_dag_id",
        "external_dates_filter": "external_dates_filter",
        "external_task_group_id": "external_task_group_id",
        "external_task_id": "external_task_id",
        "external_task_ids": "external_task_ids",
        "follow_branch": "follow_branch",
        "follow_task_ids_if_false": "follow_task_ids_if_false",
        "follow_task_ids_if_true": "follow_task_ids_if_true",
        "ignore_zero": "ignore_zero",
        "logical_date": "logical_date",
        "max_threshold": "max_threshold",
        "metrics_thresholds": "metrics_thresholds",
        "min_threshold": "min_threshold",
        "note": "note",
        "parameters": "parameters",
        "pass_value": "pass_value",
        "postoperator": "postoperator",
        "preoperator": "preoperator",
        "ratio_formula": "ratio_formula",
        "table_name_with_schema": "table_name_with_schema",
        "tol": "tol",
        "trigger_dag_id": "trigger_dag_id",
        "trigger_run_id": "trigger_run_id",
    }


def test_task_info_complete():
    task_0 = BashOperator(task_id="task_0", bash_command="exit 0;")
    result = TaskInfoComplete(task_0)
    assert "'bash_command': 'exit 0;'" in str(result)
    assert result["retry_delay"] == "300.0 seconds"


@patch("airflow.providers.openlineage.utils.utils.get_fully_qualified_class_name")
def test_get_operator_provider_version_exception_handling(mock_class_name):
    mock_class_name.side_effect = Exception("Test exception")
    operator = MagicMock()
    assert get_operator_provider_version(operator) is None


def test_get_operator_provider_version_for_core_operator():
    """Test that get_operator_provider_version returns None for core operators."""
    operator = BaseOperator(task_id="test_task")
    result = get_operator_provider_version(operator)
    assert result is None


@patch("airflow.providers_manager.ProvidersManager")
def test_get_operator_provider_version_for_provider_operator(mock_providers_manager):
    """Test that get_operator_provider_version returns version for provider operators."""
    # Mock ProvidersManager
    mock_manager_instance = MagicMock()
    mock_providers_manager.return_value = mock_manager_instance

    # Mock providers data
    mock_manager_instance.providers = {
        "apache-airflow-providers-standard": MagicMock(version="1.2.0"),
        "apache-airflow-providers-amazon": MagicMock(version="8.12.0"),
        "apache-airflow-providers-google": MagicMock(version="10.5.0"),
    }

    # Test with BashOperator (standard provider)
    operator = BashOperator(task_id="test_task", bash_command="echo test")
    result = get_operator_provider_version(operator)
    assert result == "1.2.0"


@patch("airflow.providers_manager.ProvidersManager")
def test_get_operator_provider_version_provider_not_found(mock_providers_manager):
    """Test that get_operator_provider_version returns None when provider is not found."""
    # Mock ProvidersManager with no matching provider
    mock_manager_instance = MagicMock()
    mock_providers_manager.return_value = mock_manager_instance
    mock_manager_instance.providers = {
        "apache-airflow-providers-amazon": MagicMock(version="8.12.0"),
        "apache-airflow-providers-google": MagicMock(version="10.5.0"),
    }

    operator = BashOperator(task_id="test_task", bash_command="echo test")
    result = get_operator_provider_version(operator)
    assert result is None


def test_get_operator_provider_version_for_custom_operator():
    """Test that get_operator_provider_version returns None for custom operators."""

    # Create a custom operator that doesn't belong to any provider
    class CustomOperator(BaseOperator):
        def execute(self, context):
            pass

    operator = CustomOperator(task_id="test_task")
    result = get_operator_provider_version(operator)
    assert result is None


@patch("airflow.providers_manager.ProvidersManager")
def test_get_operator_provider_version_for_mapped_operator(mock_providers_manager):
    """Test that get_operator_provider_version works with mapped operators."""
    # Mock ProvidersManager
    mock_manager_instance = MagicMock()
    mock_providers_manager.return_value = mock_manager_instance

    # Mock providers data
    mock_manager_instance.providers = {
        "apache-airflow-providers-standard": MagicMock(version="1.2.0"),
        "apache-airflow-providers-amazon": MagicMock(version="8.12.0"),
    }

    # Test with mapped BashOperator (standard provider)
    mapped_operator = BashOperator.partial(task_id="test_task").expand(bash_command=["echo 1", "echo 2"])
    result = get_operator_provider_version(mapped_operator)
    assert result == "1.2.0"


class TestGetAirflowStateRunFacet:
    @pytest.mark.db_test
    def test_task_with_timestamps_defined(self, dag_maker):
        """Test task instance with defined start_date and end_date."""
        with dag_maker(dag_id="test_dag"):
            BaseOperator(task_id="test_task")

        dag_run = dag_maker.create_dagrun()
        ti = dag_run.get_task_instance(task_id="test_task")

        # Set valid timestamps
        start_time = pendulum.parse("2024-01-01T10:00:00Z")
        end_time = pendulum.parse("2024-01-01T10:02:30Z")  # 150 seconds difference
        ti.start_date = start_time
        ti.end_date = end_time
        ti.state = TaskInstanceState.SUCCESS
        ti.duration = None

        # Persist changes to database
        with create_session() as session:
            session.merge(ti)
            session.commit()

        result = get_airflow_state_run_facet(
            dag_id="test_dag",
            run_id=dag_run.run_id,
            task_ids=["test_task"],
            dag_run_state=DagRunState.SUCCESS,
        )

        assert result["airflowState"].tasksDuration["test_task"] == 150.0

    @pytest.mark.db_test
    def test_task_with_none_timestamps_fallback_to_zero(self, dag_maker):
        """Test task with None timestamps falls back to 0.0."""
        with dag_maker(dag_id="test_dag"):
            BaseOperator(task_id="terminated_task")

        dag_run = dag_maker.create_dagrun()
        ti = dag_run.get_task_instance(task_id="terminated_task")

        # Set None timestamps (signal-terminated case)
        ti.start_date = None
        ti.end_date = None
        ti.state = TaskInstanceState.SKIPPED
        ti.duration = None

        # Persist changes to database
        with create_session() as session:
            session.merge(ti)
            session.commit()

        result = get_airflow_state_run_facet(
            dag_id="test_dag",
            run_id=dag_run.run_id,
            task_ids=["terminated_task"],
            dag_run_state=DagRunState.FAILED,
        )

        assert result["airflowState"].tasksDuration["terminated_task"] == 0.0

    @patch(
        "airflow.providers.openlineage.utils.utils.DagRun.fetch_task_instances",
        side_effect=Exception("db hiccup"),
    )
    def test_db_failure_returns_empty_facet(self, _mock_fetch):
        """A DB error in the pool worker should drop only the facet, not the whole event."""
        result = get_airflow_state_run_facet(
            dag_id="test_dag",
            run_id="test_run",
            task_ids=["test_task"],
            dag_run_state=DagRunState.SUCCESS,
        )
        assert result == {}


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 specific test")
def test_is_dag_run_asset_triggered_af3():
    """Test is_dag_run_asset_triggered for Airflow 3."""
    from airflow.models.dagrun import DagRunTriggeredByType

    dag_run = MagicMock(triggered_by=DagRunTriggeredByType.ASSET)

    assert is_dag_run_asset_triggered(dag_run) is True

    dag_run.triggered_by = DagRunTriggeredByType.TIMETABLE
    assert is_dag_run_asset_triggered(dag_run) is False


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 specific test")
def test_is_dag_run_asset_triggered_af2():
    """Test is_dag_run_asset_triggered for Airflow 2."""
    from airflow.models.dagrun import DagRunType

    dag_run = MagicMock(run_type=DagRunType.DATASET_TRIGGERED)

    assert is_dag_run_asset_triggered(dag_run) is True

    dag_run.run_type = DagRunType.MANUAL
    assert is_dag_run_asset_triggered(dag_run) is False


def test_build_task_instance_ol_run_id():
    """Test deterministic UUID generation for task instance."""
    logical_date = datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
    run_id = build_task_instance_ol_run_id(
        dag_id="test_dag",
        task_id="test_task",
        try_number=1,
        logical_date=logical_date,
        map_index=0,
    )

    assert run_id == "018cc4e5-2200-7b27-b511-a7a14aa0662a"

    # Should be deterministic - same inputs produce same output
    run_id2 = build_task_instance_ol_run_id(
        dag_id="test_dag",
        task_id="test_task",
        try_number=1,
        logical_date=logical_date,
        map_index=0,
    )
    assert run_id == run_id2

    # Different inputs should produce different outputs
    run_id3 = build_task_instance_ol_run_id(
        dag_id="test_dag",
        task_id="test_task",
        try_number=2,  # Different try_number
        logical_date=logical_date,
        map_index=0,
    )
    assert run_id != run_id3


def test_build_dag_run_ol_run_id():
    """Test deterministic UUID generation for DAG run."""
    logical_date = datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
    run_id = build_dag_run_ol_run_id(
        dag_id="test_dag",
        logical_date=logical_date,
        clear_number=0,
    )
    assert run_id == "018cc4e5-2200-725f-8091-596ad71712b2"

    # Should be deterministic - same inputs produce same output
    run_id2 = build_dag_run_ol_run_id(
        dag_id="test_dag",
        logical_date=logical_date,
        clear_number=0,
    )
    assert run_id == run_id2

    # Different inputs should produce different outputs
    run_id3 = build_dag_run_ol_run_id(
        dag_id="test_dag",
        logical_date=logical_date,
        clear_number=1,  # Different clear_number
    )
    assert run_id != run_id3


def test_validate_uuid_valid():
    """Test validation of valid UUID strings."""
    valid_uuids = [
        "550e8400-e29b-41d4-a716-446655440000",
        "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
        "00000000-0000-0000-0000-000000000000",
    ]
    for uuid_str in valid_uuids:
        assert is_valid_uuid(uuid_str) is True


def test_validate_uuid_invalid():
    """Test validation of invalid UUID strings."""
    invalid_uuids = [
        "not-a-uuid",
        "550e8400-e29b-41d4-a716",  # Too short
        "550e8400-e29b-41d4-a716-446655440000-extra",  # Too long
        "550e8400-e29b-41d4-a716-44665544000g",  # Invalid character
        "",
        "123",
        None,
    ]
    for uuid_str in invalid_uuids:
        assert is_valid_uuid(uuid_str) is False


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region projection requires Airflow 3.4")
@pytest.mark.parametrize("mapped", [False, True])
def test_orm_lineage_facets_project_public_index(dag_maker, session, mapped):
    with dag_maker(serialized=True):
        if mapped:
            PythonOperator.partial(task_id="work", python_callable=list).expand(op_kwargs=[{}, {}, {}])
        else:
            EmptyOperator(task_id="work")
    run = dag_maker.create_dagrun()
    if mapped:
        ti = next(ti for ti in run.task_instances if ti.region_index == 2)
    else:
        region = DynamicRegion(dag_id=run.dag_id, run_id=run.run_id, node_id="loop")
        session.add(region)
        session.flush()
        ti = run.task_instances[0]
        ti.region_id = region.id
        ti.region_index = 2
    session.flush()

    with patch.object(DBDagBag, "get_dag", autospec=True) as get_dag:
        info = dict(TaskInstanceInfo(ti))
        facets = get_airflow_mapped_task_facet(ti)

    get_dag.assert_not_called()
    assert info["map_index"] == (2 if mapped else None)
    if mapped:
        assert facets["airflow_mappedTask"].mapIndex == 2
    else:
        assert facets == {}
    assert ti in session


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region identity requires Airflow 3.4")
@pytest.mark.parametrize(
    ("in_loop", "has_loop_context"),
    [
        pytest.param(False, False, id="outside_a_loop"),
        pytest.param(True, False, id="in_a_loop"),
        # The worker parsed a later version of the Dag, where the task left the loop the attempt runs in
        pytest.param(False, True, id="in_the_loop_of_the_pinned_version"),
    ],
)
def test_task_instance_run_id_is_the_attempt_uuid_only_inside_a_loop(in_loop, has_loop_context):
    with DAG("run_id_dag") as dag:
        _add_loop(in_loop=in_loop)
    ti = SimpleNamespace(
        id=uuid4(),
        dag_id="run_id_dag",
        task_id="body.work",
        try_number=1,
        region_id=uuid4(),
        map_index=-1,
        task=dag.get_task("body.work"),
        loop=SimpleNamespace(index=1) if has_loop_context else None,
    )
    logical_date = timezone.datetime(2024, 1, 1)

    run_id = get_task_instance_run_id(ti, logical_date=logical_date)

    assert run_id == (
        str(ti.id)
        if in_loop or has_loop_context
        else build_task_instance_ol_run_id(
            dag_id="run_id_dag", task_id="body.work", try_number=1, logical_date=logical_date, map_index=-1
        )
    )
    assert get_task_instance_map_index(ti) == -1


def test_task_instance_run_id_uses_the_map_index_of_the_given_position():
    ti = SimpleNamespace(id=uuid4(), dag_id="dag", task_id="task", try_number=2)
    logical_date = timezone.datetime(2024, 1, 1)

    run_id = get_task_instance_run_id(
        ti, logical_date=logical_date, position=TaskInstancePosition(in_loop=False, map_index=3)
    )

    assert run_id == build_task_instance_ol_run_id(
        dag_id="dag", task_id="task", try_number=2, logical_date=logical_date, map_index=3
    )


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loop iteration requires Airflow 3.4")
def test_runtime_task_instance_position_without_its_loop_context_has_no_iteration():
    with DAG("position_dag") as dag:
        _add_loop()
    ti = SimpleNamespace(
        id=uuid4(), region_id=uuid4(), map_index=-1, task=dag.get_task("body.work"), loop=None
    )

    assert get_task_instance_position(ti) == TaskInstancePosition(in_loop=True, map_index=-1)


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loop iteration requires Airflow 3.4")
def test_runtime_task_instance_position_reads_its_loop_and_expansion_from_the_task_instance():
    with DAG("position_dag") as dag:
        _add_loop(mapped=True)
    loop_region_id, forked_from_region_id = uuid4(), uuid4()
    ti = SimpleNamespace(
        id=uuid4(),
        region_id=uuid4(),
        map_index=1,
        task=dag.get_task("body.work"),
        expanded_ti_count=2,
        loop=SimpleNamespace(
            index=2,
            max_iterations=3,
            region_id=loop_region_id,
            trajectory=2,
            forked_from_region_id=forked_from_region_id,
            resumes_from_index=1,
        ),
    )

    assert get_task_instance_position(ti) == TaskInstancePosition(
        in_loop=True,
        map_index=1,
        expanded_ti_count=2,
        loop_index=2,
        loop_region_id=loop_region_id,
        loop_trajectory=2,
        loop_forked_from_region_id=forked_from_region_id,
        loop_resumes_from_index=1,
    )


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
@pytest.mark.parametrize("holds_another_version", [False, True])
def test_stored_task_instance_holding_another_dag_version_is_placed_from_its_region(
    dag_maker, session, holds_another_version
):
    with dag_maker(serialized=True):
        _add_loop()
    ti = next(ti for ti in dag_maker.create_dagrun().task_instances if ti.task_id == "body.work")
    if holds_another_version:
        # The scheduler holds the latest version of a Dag edited since, where the task left the loop
        with DAG(ti.dag_id) as edited:
            _add_loop(in_loop=False)
        ti.task = create_scheduler_dag(edited).get_task("body.work")
        ti.task.dag.dag_version_id = uuid7()
    else:
        ti.task.dag.dag_version_id = ti.dag_version_id

    with assert_queries_count(1 if holds_another_version else 0):
        position = get_orm_task_instance_positions([ti], session=session)[ti.id]

    assert position == (
        TaskInstancePosition(in_loop=True, map_index=-1)
        if holds_another_version
        else TaskInstancePosition(in_loop=True, map_index=-1, loop_index=1)
    )


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loop iteration requires Airflow 3.4")
@pytest.mark.parametrize("task_id", ["body.plain", "body.inner.mapped"])
def test_stored_and_runtime_task_instances_identify_an_execution_alike(dag_maker, session, task_id):
    """
    The scheduler's events about a stored task instance must agree with the worker's about it.

    The scheduler places it without querying Airflow, so its events leave out some of what the worker is told,
    but a field the two tell differently would describe two executions.
    """
    with dag_maker(serialized=True):

        @task_group
        def body():
            plain = EmptyOperator(task_id="plain")
            with TaskGroup("inner"):
                plain >> PythonOperator.partial(task_id="mapped", python_callable=list).expand(
                    op_kwargs=[{}, {}]
                )

        create_loop(body, max_iterations=3)
    run = dag_maker.create_dagrun()
    stored = next(ti for ti in run.task_instances if ti.task_id == task_id and ti.region_index in (0, 1))
    # As the scheduler's Dag has them: the Dag processor serializes its bundle name, the Dag bag sets its version
    stored.task.dag.bundle_name = stored.dag_model.bundle_name
    run.bundle_version = "v1"
    stored.task.dag.dag_version_id = stored.dag_version_id
    stored.state, stored.try_number, stored.max_tries = TaskInstanceState.UP_FOR_RETRY, 1, 2
    resolver = TaskCoordinateResolver.for_dag(stored.task.dag, session)
    mapped = stored.task.get_needs_expansion()
    # What the server sends the worker for this execution, on the task of the Dag the worker parses
    runtime = SimpleNamespace(
        id=stored.id,
        dag_id=stored.dag_id,
        run_id=stored.run_id,
        task_id=stored.task_id,
        try_number=stored.try_number,
        max_tries=stored.max_tries,
        state=stored.state,
        map_index=stored.region_index if mapped else -1,
        rendered_map_index=None,
        region_id=stored.region_id,
        region_index=stored.region_index,
        dag_version_id=stored.dag_version_id,
        # As the scheduler builds the workload the worker runs
        bundle_instance=SimpleNamespace(
            name=stored.dag_model.bundle_name, version=stored.dag_run.bundle_version
        ),
        loop=resolver.get_loop_context(stored, task=stored.task),
        expanded_ti_count=resolver.get_expanded_ti_count(stored, task=stored.task),
        task=dag_maker.dag.get_task(task_id),
    )

    with assert_queries_count(0):
        stored_position = get_orm_task_instance_positions([stored], session=session)[stored.id]
        stored_info = dict(
            TaskInstanceInfo(stored, position=stored_position, dag=stored.task.dag, dag_run=run)
        )
    runtime_info = dict(TaskInstanceInfo(runtime, position=get_task_instance_position(runtime)))

    # Only stored task instances have these, which describe the attempt's resources rather than which it is
    left_out = {"duration", "pool", "queued_dttm", "log_url"}
    # Only the worker is told these
    left_out |= {"expanded_ti_count", "loop"}
    assert {k: v for k, v in stored_info.items() if k not in left_out} == {
        k: v for k, v in runtime_info.items() if k not in left_out
    }
    # Only the iteration of a task that isn't mapped is stored with the task instance
    assert stored_info.get("loop", {}) == ({} if mapped else {"index": runtime_info["loop"]["index"]})
    assert ("expanded_ti_count" in runtime_info) is mapped
    assert runtime_info["loop"]["trajectory"] == 1
    identity = ("task_id", "task_group", "loop", "retries", "retry_delay")
    assert {k: dict(TaskInfo(stored.task))[k] for k in identity} == {
        k: dict(TaskInfo(runtime.task))[k] for k in identity
    }


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
def test_task_in_a_task_group_of_unknown_type_is_assumed_in_a_loop():
    task = SimpleNamespace(task_id="work", task_group=SimpleNamespace(group_id="unknown"))
    ti = SimpleNamespace(id=uuid4(), region_id=uuid4(), map_index=-1, task=task)

    assert get_task_instance_position(ti) == TaskInstancePosition(in_loop=True, map_index=-1)


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loop iteration requires Airflow 3.4")
@pytest.mark.parametrize("mapped", [False, True])
@pytest.mark.parametrize("in_loop", [False, True])
def test_runtime_task_instance_info_has_loop_only_inside_a_loop(in_loop, mapped):
    with DAG("loop_index_dag") as dag:
        _add_loop(mapped=mapped, in_loop=in_loop)
    ti = SimpleNamespace(
        id=uuid4(),
        region_id=uuid4(),
        map_index=1 if mapped else -1,
        task=dag.get_task("body.work"),
    )
    if in_loop:
        ti.loop = SimpleNamespace(
            index=2,
            max_iterations=3,
            region_id=None,
            trajectory=None,
            forked_from_region_id=None,
            resumes_from_index=None,
        )

    info = dict(TaskInstanceInfo(ti))

    assert info["map_index"] == (1 if mapped else None)
    if in_loop:
        assert info["loop"] == {
            "index": 2,
        }
    else:
        assert "loop" not in info


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
@pytest.mark.parametrize("nested", [False, True])
def test_task_info_has_the_loop_around_the_task(nested):
    def ready():
        return True

    with DAG("nested_loop_dag") as dag:
        with TaskGroup("outer"):

            @task_group
            def body():
                if nested:

                    @task_group
                    def inner():
                        EmptyOperator(task_id="work")

                    inner()
                else:
                    EmptyOperator(task_id="work")

            create_loop(body, max_iterations=3, until=ready)
    task_id = "outer.body.inner.work" if nested else "outer.body.work"

    info = dict(TaskInfo(dag.get_task(task_id)))

    assert info["loop"] == {
        "group_id": "outer.body",
        "max_iterations": 3,
        "has_until": True,
        "gate_task_id": dag.task_group_dict["outer.body"].gate_task_id,
        "terminal_task_id": task_id,
    }
    # task_group is the task's own group and never describes the loop; its unique id tells whether it is the loop
    assert (info["task_group"]["group_id"], info["task_group"]["unique_group_id"]) == (
        ("inner", "outer.body.inner") if nested else ("body", "outer.body")
    )
    assert (info["task_group"]["unique_group_id"] == info["loop"]["group_id"]) is not nested
    assert "gate_task_id" not in info["task_group"]


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
@pytest.mark.parametrize(
    ("until", "loop_index", "expected", "runs_out"),
    [
        pytest.param(None, 1, {"stop": False}, False, id="no_until_continues"),
        pytest.param(None, 3, {"stop": True}, False, id="no_until_stops_at_last"),
        pytest.param("done", 1, {"stop": True, "reason": "done"}, False, id="until_stops_with_reason"),
        pytest.param(False, 3, {"stop": False}, True, id="until_false_at_last"),
    ],
)
def test_task_instance_info_has_the_decision_of_a_loop_gate(until, loop_index, expected, runs_out):
    class GateTaskInstance(SimpleNamespace):
        loop_decision = RuntimeTaskInstance.loop_decision

    if until is False:
        until_callable = lambda: False
    elif until is not None:
        until_callable = lambda: LoopDecision(stop=True, reason=until)
    else:
        until_callable = None
    gate = LoopGateOperator(task_id="__loop_gate", until=until_callable)
    ti = GateTaskInstance(id=uuid7(), map_index=-1, _loop_decision=None)
    context = {"loop": SimpleNamespace(index=loop_index, max_iterations=3), "ti": ti}

    if runs_out:
        with pytest.raises(LoopMaxIterationsExceeded):
            execute_loop_gate(gate, context)
    else:
        execute_loop_gate(gate, context)
    info = dict(TaskInstanceInfo(ti, position=TaskInstancePosition(in_loop=False, map_index=-1)))

    assert info["loop"]["decision"] == expected


def test_task_instance_info_has_no_loop_decision_for_other_tasks():
    ti = SimpleNamespace(id=uuid7(), map_index=-1)

    info = dict(TaskInstanceInfo(ti, position=TaskInstancePosition(in_loop=False, map_index=-1)))

    assert "loop" not in info


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Attempt UUIDs require Airflow 3")
@pytest.mark.parametrize("stored", [False, True])
@pytest.mark.parametrize("in_region", [False, True])
def test_task_instance_info_has_attempt_id_and_region_only_in_a_region(stored, in_region):
    region_id = uuid4() if in_region else UUID(int=0)
    if stored:
        ti = TaskInstance(task=MagicMock(), run_id="run_id", dag_version_id=uuid7())
    else:
        ti = SimpleNamespace(id=uuid7(), map_index=-1)
    ti.region_id = region_id
    ti.region_index = 2 if in_region else -1

    info = dict(TaskInstanceInfo(ti, position=TaskInstancePosition(in_loop=False, map_index=-1)))

    assert info.get("id") == (str(ti.id) if AIRFLOW_V_3_4_PLUS or not stored else None)
    if in_region:
        assert (info["region_id"], info["region_index"]) == (str(region_id), 2)
    else:
        assert "region_id" not in info
        assert "region_index" not in info


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loop iteration requires Airflow 3.4")
def test_stored_task_instance_in_loop_has_its_iteration():
    with DAG("stored_loop_dag") as dag:
        _add_loop()
    ti = TaskInstance(task=dag.get_task("body.work"), dag_version_id=uuid7())
    ti.region_id = uuid4()
    ti.region_index = 2

    assert get_orm_task_instance_positions([ti], session=None) == {
        ti.id: TaskInstancePosition(in_loop=True, map_index=-1, loop_index=2)
    }


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region identity requires Airflow 3.4")
def test_task_instance_info_of_stored_instance_without_task_does_not_raise():
    ti = TaskInstance(task=MagicMock(), run_id="run_id", dag_version_id=uuid7())
    ti.dag_id = "dag_id"
    ti.task_id = "task_id"
    ti.region_id = uuid4()
    ti.region_index = 2
    ti.task = None

    info = dict(TaskInstanceInfo(ti))

    assert info["map_index"] is None
    assert "loop" not in info


def _get_info_json_encodable_subclasses(cls: type[InfoJsonEncodable] = InfoJsonEncodable):
    for subclass in cls.__subclasses__():
        # Leave out the subclasses other tests define
        if subclass.__module__ == InfoJsonEncodable.__module__:
            yield subclass
        yield from _get_info_json_encodable_subclasses(subclass)


@pytest.mark.db_test
def test_info_json_encodables_of_stored_objects_pickle_to_their_items_only(dag_maker):
    """
    The scheduler and API server send facets to a process pool, while what they are built from may not pickle.

    A serialized Dag with a mapped operator doesn't, so no encodable may keep it or any other built-from object.
    """
    asset = Asset("s3://bucket/key")
    with dag_maker(serialized=True):
        with TaskGroup("group"):
            plain = EmptyOperator(task_id="plain", inlets=[asset], outlets=[asset])
        plain >> PythonOperator.partial(task_id="mapped", python_callable=list).expand(op_kwargs=[{}, {}])
        PythonOperator.partial(task_id="mapped_from_upstream", python_callable=list).expand(
            op_kwargs=plain.output
        )
    run = dag_maker.create_dagrun()
    stored = next(ti for ti in run.task_instances if ti.task_id == "group.plain")
    dag = stored.task.dag

    infos = [
        DagInfo(dag),
        DagRunInfo(run),
        TaskInstanceInfo(stored, dag=dag, dag_run=run),
        AssetInfo(asset),
        TaskInfo(stored.task, runtime_assets=[(asset, None)]),
        TaskInfoComplete(stored.task),
        TaskInfo(dag.get_task("mapped")),
        TaskInfoComplete(dag.get_task("mapped")),
        TaskInfo(dag.get_task("mapped_from_upstream")),
        TaskInfoComplete(dag.get_task("mapped_from_upstream")),
        TaskGroupInfo(stored.task.task_group),
    ]

    # A new encodable must be added here too
    assert {type(info) for info in infos} == set(_get_info_json_encodable_subclasses())
    for info in infos:
        assert vars(info) == {}
        unpickled = pickle.loads(pickle.dumps(info))
        assert type(unpickled) is type(info)
        assert unpickled == info


@pytest.mark.db_test
def test_task_info_complete_of_stored_mapped_task_leaves_out_its_expand_input(dag_maker):
    with dag_maker(serialized=True):

        @task
        def produce():
            return [1, 2]

        @task
        def consume(x):
            return x

        produced = produce()
        consume.expand(x=produced)
        PythonOperator.partial(task_id="mapped", python_callable=list).expand(op_kwargs=produced)
    dag = dag_maker.create_dagrun().task_instances[0].task.dag

    for task_id in ("consume", "mapped"):
        assert not {"expand_input", "op_kwargs_expand_input"} & TaskInfoComplete(dag.get_task(task_id)).keys()


def test_task_info_complete_keeps_only_json_native_values_of_operator_attributes():
    operator = BashOperator(task_id="t", bash_command="echo 1")
    operator.custom = {"when": datetime.datetime(2026, 1, 2), "lock": threading.Lock()}

    info = TaskInfoComplete(operator)

    assert info["custom"] == {"when": "2026-01-02 00:00:00", "lock": "<<non-serializable: lock>>"}
    pickle.dumps(info)


def test_task_instance_info_uses_the_position_it_is_given():
    # The task instance's own loop and expansion differ, so the info can only match the given position
    ti = SimpleNamespace(
        id=uuid4(),
        region_id=uuid4(),
        map_index=-1,
        expanded_ti_count=9,
        loop=SimpleNamespace(index=9, max_iterations=9),
    )
    loop_region_id, forked_from_region_id = uuid4(), uuid4()
    position = TaskInstancePosition(
        in_loop=True,
        map_index=1,
        expanded_ti_count=4,
        loop_index=2,
        loop_region_id=loop_region_id,
        loop_trajectory=2,
        loop_forked_from_region_id=forked_from_region_id,
        loop_resumes_from_index=2,
    )

    info = dict(TaskInstanceInfo(ti, position=position))

    assert (info["map_index"], info["expanded_ti_count"]) == (1, 4)
    assert info["loop"] == {
        "index": 2,
        "region_id": str(loop_region_id),
        "trajectory": 2,
        "forked_from_region_id": str(forked_from_region_id),
        "resumes_from_index": 2,
    }


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
def test_task_group_info_has_no_loop_attributes():
    with DAG("loop_group_dag"):
        loop = _add_loop()
        with TaskGroup("plain") as plain_group:
            EmptyOperator(task_id="work")

    loop_attributes = {"max_iterations", "has_until", "terminal_task_id", "gate_task_id"}
    loop_info = dict(TaskGroupInfo(loop))
    assert loop_info["group_id"] == "body"
    assert not loop_attributes & set(loop_info)
    assert not loop_attributes & set(TaskGroupInfo(plain_group))


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region identity requires Airflow 3.4")
def test_mapped_task_in_a_mapped_task_group_stays_rejected_by_the_task_sdk():
    """
    Pin a Dag shape the Task SDK rejects, which ``get_orm_task_instance_positions`` relies on.

    The region of a mapped task in a mapped task group would sit in the group's region, so a stored task instance
    without its task would be placed as in a loop: support the shape there, then update this test.
    """

    @task_group
    def mapped_group(x):
        @task
        def member(y):
            return y

        member.expand(y=[x])

    with DAG("mapped_task_in_mapped_group_dag"):
        with pytest.raises(NotImplementedError, match="operator expansion in an expanded task group"):
            mapped_group.expand(x=[1, 2])


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region identity requires Airflow 3.4")
@pytest.mark.parametrize("mapped", [False, True])
def test_stored_regional_instance_without_its_task_is_placed_from_its_region(dag_maker, session, mapped):
    with dag_maker(serialized=True):
        if mapped:
            PythonOperator.partial(task_id="work", python_callable=list).expand(op_kwargs=[{}, {}])
        else:
            EmptyOperator(task_id="work")
    run = dag_maker.create_dagrun()
    ti = max(run.task_instances, key=lambda ti: ti.region_index)
    if not mapped:
        region = DynamicRegion(dag_id=run.dag_id, run_id=run.run_id, node_id="loop")
        session.add(region)
        session.flush()
        ti.region_id = region.id
        ti.region_index = 2
    session.flush()
    ti.task = None

    with pytest.raises(ValueError, match="has no task attached"):
        get_task_instance_run_id(ti, logical_date=timezone.datetime(2024, 1, 1))
    with assert_queries_count(1):
        positions = get_orm_task_instance_positions([ti], session=session)

    assert positions == {
        ti.id: TaskInstancePosition(in_loop=not mapped, map_index=ti.region_index if mapped else -1)
    }


@pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region identity requires Airflow 3.4")
def test_placing_stored_instances_without_a_session_only_refuses_those_needing_their_region():
    placed = TaskInstance(task=MagicMock(), dag_version_id=uuid7())
    placed.region_id = UUID(int=0)
    placed.region_index = -1
    unplaced = TaskInstance(task=MagicMock(), dag_version_id=uuid7())
    unplaced.region_id = uuid4()
    unplaced.region_index = 2
    unplaced.task = None

    assert get_orm_task_instance_positions([placed], session=None) == {
        placed.id: TaskInstancePosition(in_loop=False, map_index=-1)
    }
    with pytest.raises(ValueError, match="needs the session"):
        get_orm_task_instance_positions([placed, unplaced], session=None)


class TestExtractOlInfoFromAssetEvent:
    """Tests for _extract_ol_info_from_asset_event function."""

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region attribution requires Airflow3.4")
    @pytest.mark.parametrize("in_loop", [False, True])
    def test_regional_source_run_identity_follows_its_placement(self, in_loop):
        logical_date = datetime.datetime(2024, 1, 1, tzinfo=datetime.UTC)
        ti = SimpleNamespace(
            id=uuid4(),
            dag_id="source",
            task_id="task",
            try_number=1,
            region_id=uuid4(),
            region_index=3,
        )
        event = SimpleNamespace(
            source_task_instance_id=ti.id,
            source_task_instance=ti,
            source_dag_id="source",
            source_task_id="task",
            source_map_index=3,
            source_dag_run=SimpleNamespace(logical_date=logical_date),
        )
        positions = {ti.id: TaskInstancePosition(in_loop=in_loop, map_index=3)}

        result = _extract_ol_info_from_asset_event(event, positions)

        expected_run_id = (
            str(ti.id)
            if in_loop
            else build_task_instance_ol_run_id(
                dag_id="source", task_id="task", try_number=1, logical_date=logical_date, map_index=3
            )
        )
        assert result == {"job_name": "source.task", "job_namespace": namespace(), "run_id": expected_run_id}

    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region attribution requires Airflow3.4")
    def test_regional_source_without_its_task_or_placement_is_refused(self):
        ti = SimpleNamespace(id=uuid4(), dag_id="source", task_id="task", region_id=uuid4(), region_index=3)
        event = SimpleNamespace(source_task_instance=ti, source_dag_run=None)

        with pytest.raises(ValueError, match="has no task attached"):
            _extract_ol_info_from_asset_event(event)

    @pytest.mark.db_test
    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region attribution requires Airflow3.4")
    def test_stored_regional_asset_sources_are_placed_with_one_region_query(self, dag_maker, session):
        with dag_maker():
            EmptyOperator(task_id="work")
        run = dag_maker.create_dagrun()
        root = DynamicRegion(dag_id=run.dag_id, run_id=run.run_id, node_id="mapped")
        loop = DynamicRegion(dag_id=run.dag_id, run_id=run.run_id, node_id="loop")
        session.add_all([root, loop])
        session.flush()
        nested = DynamicRegion(
            dag_id=run.dag_id,
            run_id=run.run_id,
            node_id="nested",
            parent_region_id=loop.id,
            parent_region_index=2,
        )
        session.add(nested)
        session.flush()
        events = []
        tis = {}
        for region, task_id in [(root, "mapped"), (loop, "work"), (nested, "nested")]:
            ti = tis[task_id] = TaskInstance(task=MagicMock(), dag_version_id=uuid7())
            ti.dag_id = run.dag_id
            ti.task_id = task_id
            ti.run_id = run.run_id
            ti.try_number = 1
            ti.region_id = region.id
            ti.region_index = 2
            ti.task = None
            for index in range(10):
                events.append(
                    SimpleNamespace(
                        id=len(events),
                        asset_id=index,
                        uri=f"test://asset{index}",
                        extra={},
                        source_task_instance=ti,
                        source_dag_id=ti.dag_id,
                        source_task_id=ti.task_id,
                        source_run_id=run.run_id,
                        source_map_index=-1 if task_id == "work" else 2,
                        source_dag_run=SimpleNamespace(logical_date=run.run_after),
                    )
                )
        session.commit()

        with assert_queries_count(1):
            dependencies = _get_ol_job_dependencies_from_asset_events(events)

        assert len(dependencies) == 3
        assert {(item["job_name"], item["run_id"]) for item in dependencies} == {
            (
                f"{run.dag_id}.mapped",
                build_task_instance_ol_run_id(
                    dag_id=run.dag_id,
                    task_id="mapped",
                    try_number=1,
                    logical_date=run.run_after,
                    map_index=2,
                ),
            ),
            (f"{run.dag_id}.work", str(tis["work"].id)),
            (f"{run.dag_id}.nested", str(tis["nested"].id)),
        }
        assert all(len(item["asset_events"]) == 10 for item in dependencies)

    def test_extract_ol_info_from_task_instance(self):
        """Test extraction from TaskInstance (priority 1)."""
        logical_date = datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)

        # Mock TaskInstance - using MagicMock without spec to avoid SQLAlchemy mapper inspection
        ti = MagicMock()
        ti.dag_id = "source_dag"
        ti.task_id = "source_task"
        ti.try_number = 1
        ti.map_index = 0
        ti.region_id = UUID(int=0)

        # Mock DagRun
        source_dr = MagicMock()
        source_dr.logical_date = logical_date
        source_dr.run_after = None

        # Mock AssetEvent
        asset_event = MagicMock()
        asset_event.source_task_instance = ti
        asset_event.source_map_index = 0
        asset_event.source_dag_run = source_dr
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {}

        result = _extract_ol_info_from_asset_event(asset_event)

        expected_run_id = build_task_instance_ol_run_id(
            dag_id="source_dag",
            task_id="source_task",
            try_number=1,
            logical_date=logical_date,
            map_index=0,
        )
        assert result == {
            "job_name": "source_dag.source_task",
            "job_namespace": namespace(),
            "run_id": expected_run_id,
        }

    def test_extract_ol_info_from_task_instance_no_logical_date(self):
        """Test extraction from TaskInstance without logical_date."""
        # Mock TaskInstance
        ti = MagicMock()
        ti.dag_id = "source_dag"
        ti.task_id = "source_task"
        ti.try_number = 1
        ti.map_index = 0
        ti.region_id = UUID(int=0)

        # Mock DagRun with None logical_date
        source_dr = MagicMock()
        source_dr.logical_date = None
        source_dr.run_after = None

        # Mock AssetEvent
        asset_event = MagicMock()
        asset_event.source_task_instance = ti
        asset_event.source_map_index = 0
        asset_event.source_dag_run = source_dr
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {}

        result = _extract_ol_info_from_asset_event(asset_event)

        # run_id should not be included if logical_date is None
        assert result == {
            "job_name": "source_dag.source_task",
            "job_namespace": namespace(),
        }

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 specific test")
    def test_extract_ol_info_from_task_instance_run_after_fallback(self):
        """Test extraction from TaskInstance with run_after fallback (AF3)."""
        run_after = datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)

        # Mock TaskInstance
        ti = MagicMock()
        ti.dag_id = "source_dag"
        ti.task_id = "source_task"
        ti.try_number = 1
        ti.map_index = 0
        ti.region_id = UUID(int=0)

        # Mock DagRun with None logical_date but run_after set
        source_dr = MagicMock()
        source_dr.logical_date = None
        source_dr.run_after = run_after

        # Mock AssetEvent
        asset_event = MagicMock()
        asset_event.source_task_instance = ti
        asset_event.source_map_index = 0
        asset_event.source_dag_run = source_dr
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {}

        result = _extract_ol_info_from_asset_event(asset_event)

        # Should use run_after as fallback for logical_date
        expected_run_id = build_task_instance_ol_run_id(
            dag_id="source_dag",
            task_id="source_task",
            try_number=1,
            logical_date=run_after,
            map_index=0,
        )
        assert result == {
            "job_name": "source_dag.source_task",
            "job_namespace": namespace(),
            "run_id": expected_run_id,
        }

    def test_extract_ol_info_from_source_fields(self):
        """Test extraction from AssetEvent source fields (priority 2)."""
        # Mock AssetEvent without TaskInstance
        asset_event = MagicMock()
        asset_event.source_task_instance = None
        asset_event.source_dag_run = None
        asset_event.source_dag_id = "source_dag"
        asset_event.source_task_id = "source_task"
        asset_event.extra = {}

        result = _extract_ol_info_from_asset_event(asset_event)

        # run_id cannot be constructed from source fields alone
        assert result == {
            "job_name": "source_dag.source_task",
            "job_namespace": namespace(),
        }

    def test_extract_ol_info_from_extra(self):
        """Test extraction from asset_event.extra (priority 3)."""
        # Mock AssetEvent
        asset_event = MagicMock()
        asset_event.source_task_instance = None
        asset_event.source_dag_run = None
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {
            "openlineage": {
                "parentJobName": "extra_job",
                "parentJobNamespace": "extra_namespace",
                "parentRunId": "550e8400-e29b-41d4-a716-446655440000",
            }
        }

        result = _extract_ol_info_from_asset_event(asset_event)

        assert result == {
            "job_name": "extra_job",
            "job_namespace": "extra_namespace",
            "run_id": "550e8400-e29b-41d4-a716-446655440000",
        }

    def test_extract_ol_info_from_extra_no_run_id(self):
        """Test extraction from asset_event.extra without run_id."""
        # Mock AssetEvent
        asset_event = MagicMock()
        asset_event.source_task_instance = None
        asset_event.source_dag_run = None
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {
            "openlineage": {
                "parentJobName": "extra_job",
                "parentJobNamespace": "extra_namespace",
            }
        }

        result = _extract_ol_info_from_asset_event(asset_event)

        assert result == {
            "job_name": "extra_job",
            "job_namespace": "extra_namespace",
        }

    def test_extract_ol_info_from_extra_no_job_name(self):
        """Test extraction from asset_event.extra without job_name."""
        # Mock AssetEvent
        asset_event = MagicMock()
        asset_event.source_task_instance = None
        asset_event.source_dag_run = None
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {
            "openlineage": {
                "parentRunId": "550e8400-e29b-41d4-a716-446655440000",
                "parentJobNamespace": "extra_namespace",
            }
        }

        result = _extract_ol_info_from_asset_event(asset_event)

        assert result is None

    def test_extract_ol_info_insufficient_info(self):
        """Test extraction when no information is available."""
        # Mock AssetEvent with no information
        asset_event = MagicMock()
        asset_event.source_task_instance = None
        asset_event.source_dag_run = None
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {}

        result = _extract_ol_info_from_asset_event(asset_event)

        assert result is None


class TestGetOlJobDependenciesFromAssetEvents:
    """Tests for _get_ol_job_dependencies_from_asset_events function."""

    def test_get_ol_job_dependencies_no_events(self):
        """Test when no events are provided."""
        result = _get_ol_job_dependencies_from_asset_events([])

        assert result == []

    @patch("airflow.providers.openlineage.utils.utils._extract_ol_info_from_asset_event")
    def test_get_ol_job_dependencies_with_events(self, mock_extract):
        """Test extraction and deduplication of asset events."""
        # Mock asset events
        asset_event1 = MagicMock()
        asset_event1.source_task_instance = None
        asset_event1.id = 1
        asset_event1.source_run_id = "run1"
        asset_event1.asset_id = 101
        asset_event1.dataset_id = 101
        asset_event1.uri = "s3://bucket/file1"
        asset_event1.extra = {}
        asset_event1.partition_key = None

        asset_event2 = MagicMock()
        asset_event2.source_task_instance = None
        asset_event2.id = 2
        asset_event2.source_run_id = "run2"
        asset_event2.asset_id = 102
        asset_event2.dataset_id = 102
        asset_event2.uri = "s3://bucket/file2"
        asset_event2.extra = {}
        asset_event2.partition_key = None

        # Mock extraction results
        mock_extract.side_effect = [
            {
                "job_name": "dag1.task1",
                "job_namespace": "namespace",
                "run_id": "550e8400-e29b-41d4-a716-446655440000",
            },
            {
                "job_name": "dag2.task2",
                "job_namespace": "namespace",
                "run_id": "550e8400-e29b-41d4-a716-446655440001",
            },
        ]

        result = _get_ol_job_dependencies_from_asset_events([asset_event1, asset_event2])

        assert result == [
            {
                "job_name": "dag1.task1",
                "job_namespace": "namespace",
                "run_id": "550e8400-e29b-41d4-a716-446655440000",
                "asset_events": [
                    {
                        "dag_run_id": "run1",
                        "asset_event_id": 1,
                        "asset_event_extra": None,
                        "asset_id": 101,
                        "asset_uri": "s3://bucket/file1",
                        "partition_key": None,
                    }
                ],
            },
            {
                "job_name": "dag2.task2",
                "job_namespace": "namespace",
                "run_id": "550e8400-e29b-41d4-a716-446655440001",
                "asset_events": [
                    {
                        "dag_run_id": "run2",
                        "asset_event_id": 2,
                        "asset_event_extra": None,
                        "asset_id": 102,
                        "asset_uri": "s3://bucket/file2",
                        "partition_key": None,
                    }
                ],
            },
        ]

    @patch("airflow.providers.openlineage.utils.utils._extract_ol_info_from_asset_event")
    def test_get_ol_job_dependencies_deduplication(self, mock_extract):
        """Test deduplication of duplicate asset events."""
        # Mock asset events
        asset_event1 = MagicMock()
        asset_event1.source_task_instance = None
        asset_event1.id = 1
        asset_event1.source_run_id = "run1"
        asset_event1.asset_id = 101
        asset_event1.dataset_id = 101
        asset_event1.uri = "s3://bucket/file1"
        asset_event1.extra = {}
        asset_event1.partition_key = None

        asset_event2 = MagicMock()
        asset_event2.source_task_instance = None
        asset_event2.id = 2
        asset_event2.source_run_id = "run2"
        asset_event2.asset_id = 102
        asset_event2.dataset_id = 102
        asset_event2.uri = "s3://bucket/file2"
        asset_event2.extra = {}
        asset_event2.partition_key = None

        # Mock extraction results - same job/run (should be deduplicated)
        same_info = {
            "job_name": "dag1.task1",
            "job_namespace": "namespace",
        }
        mock_extract.side_effect = [same_info, same_info]

        result = _get_ol_job_dependencies_from_asset_events([asset_event1, asset_event2])

        # Should be deduplicated to one entry with both events aggregated
        assert result == [
            {
                "job_name": "dag1.task1",
                "job_namespace": "namespace",
                "asset_events": [
                    {
                        "dag_run_id": "run1",
                        "asset_event_id": 1,
                        "asset_event_extra": None,
                        "asset_id": 101,
                        "asset_uri": "s3://bucket/file1",
                        "partition_key": None,
                    },
                    {
                        "dag_run_id": "run2",
                        "asset_event_id": 2,
                        "asset_event_extra": None,
                        "asset_id": 102,
                        "asset_uri": "s3://bucket/file2",
                        "partition_key": None,
                    },
                ],
            }
        ]

    @patch("airflow.providers.openlineage.utils.utils._extract_ol_info_from_asset_event")
    def test_get_ol_job_dependencies_insufficient_info(self, mock_extract):
        """Test handling when extraction returns None."""
        # Mock asset event
        asset_event = MagicMock()
        asset_event.source_task_instance = None
        asset_event.id = 1

        # Mock extraction returning None
        mock_extract.return_value = None

        result = _get_ol_job_dependencies_from_asset_events([asset_event])

        assert result == []


class TestGetDagJobDependencyFacet:
    """
    Tests for get_dag_job_dependency_facet function.

    These tests mock only the DB-accessing function (_get_eagerly_loaded_dagrun_consumed_asset_events)
    to test the full flow of facet generation including event processing and facet building.
    """

    @patch("airflow.providers.openlineage.utils.utils._get_eagerly_loaded_dagrun_consumed_asset_events")
    def test_get_dag_job_dependency_facet_no_events(self, mock_get_events):
        """Test when no asset events are found."""
        mock_get_events.return_value = []

        result = get_dag_job_dependency_facet("test_dag", "test_run_id")

        assert result == {}
        mock_get_events.assert_called_once_with("test_dag", "test_run_id")

    @patch("airflow.providers.openlineage.utils.utils._get_eagerly_loaded_dagrun_consumed_asset_events")
    def test_get_dag_job_dependency_facet_exception_handling(self, mock_get_events):
        """Test exception handling in get_dag_job_dependency_facet."""
        mock_get_events.side_effect = Exception("Database error")

        result = get_dag_job_dependency_facet("test_dag", "test_run_id")

        assert result == {}

    @patch("airflow.providers.openlineage.utils.utils._get_eagerly_loaded_dagrun_consumed_asset_events")
    def test_get_dag_job_dependency_facet_insufficient_info_skipped(self, mock_get_events):
        """Test that events with insufficient info are skipped."""
        # Create an event with no usable information
        asset_event = MagicMock()
        asset_event.source_task_instance = None
        asset_event.source_dag_run = None
        asset_event.source_dag_id = None
        asset_event.source_task_id = None
        asset_event.extra = {}
        asset_event.id = 1
        asset_event.source_run_id = None
        asset_event.asset_id = 101
        asset_event.dataset_id = 101
        asset_event.uri = "s3://bucket/file"
        asset_event.partition_key = None

        mock_get_events.return_value = [asset_event]

        result = get_dag_job_dependency_facet("test_dag", "test_run_id")

        assert result == {}

    @patch("airflow.providers.openlineage.utils.utils._get_eagerly_loaded_dagrun_consumed_asset_events")
    def test_get_dag_job_dependency_facet_with_events(self, mock_get_events):
        """Test facet generation with asset events - tests full flow."""
        logical_date = datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)

        # Create mock asset events with source TaskInstance (priority 1 source)
        ti1 = MagicMock()
        ti1.dag_id = "source_dag1"
        ti1.task_id = "source_task1"
        ti1.try_number = 1
        ti1.map_index = 0
        ti1.region_id = UUID(int=0)

        source_dr1 = MagicMock()
        source_dr1.logical_date = logical_date
        source_dr1.run_after = None

        asset_event1 = MagicMock()
        asset_event1.source_task_instance = ti1
        asset_event1.source_map_index = 0
        asset_event1.source_dag_run = source_dr1
        asset_event1.source_dag_id = None
        asset_event1.source_task_id = None
        asset_event1.extra = {}
        asset_event1.id = 1
        asset_event1.source_run_id = "run1"
        asset_event1.asset_id = 101
        asset_event1.dataset_id = 101
        asset_event1.uri = "s3://bucket/file1"
        asset_event1.partition_key = None

        # Second event with source fields (priority 2 source, no run_id)
        asset_event2 = MagicMock()
        asset_event2.source_task_instance = None
        asset_event2.source_dag_run = None
        asset_event2.source_dag_id = "source_dag2"
        asset_event2.source_task_id = "source_task2"
        asset_event2.extra = {}
        asset_event2.id = 2
        asset_event2.source_run_id = "run2"
        asset_event2.asset_id = 102
        asset_event2.dataset_id = 102
        asset_event2.uri = "s3://bucket/file2"
        asset_event2.partition_key = None

        mock_get_events.return_value = [asset_event1, asset_event2]

        result = get_dag_job_dependency_facet("test_dag", "test_run_id")

        # Verify result structure
        assert len(result) == 1
        facet = result["jobDependencies"]
        assert len(facet.upstream) == 2
        assert len(facet.downstream) == 0

        # Verify first dependency (from TaskInstance source, has run_id)
        dep1 = facet.upstream[0]
        assert dep1.job.namespace == namespace()
        assert dep1.job.name == "source_dag1.source_task1"
        expected_run_id = build_task_instance_ol_run_id(
            dag_id="source_dag1",
            task_id="source_task1",
            try_number=1,
            logical_date=logical_date,
            map_index=0,
        )
        assert dep1.run.runId == expected_run_id
        assert dep1.dependency_type == "IMPLICIT_ASSET_DEPENDENCY"
        assert dep1.airflow["asset_events"] == [
            {
                "dag_run_id": "run1",
                "asset_event_id": 1,
                "asset_event_extra": None,
                "asset_id": 101,
                "asset_uri": "s3://bucket/file1",
                "partition_key": None,
            }
        ]

        # Verify second dependency (from source fields, no run_id)
        dep2 = facet.upstream[1]
        assert dep2.job.namespace == namespace()
        assert dep2.job.name == "source_dag2.source_task2"
        assert dep2.run is None
        assert dep2.dependency_type == "IMPLICIT_ASSET_DEPENDENCY"
        assert dep2.airflow["asset_events"] == [
            {
                "dag_run_id": "run2",
                "asset_event_id": 2,
                "asset_event_extra": None,
                "asset_id": 102,
                "asset_uri": "s3://bucket/file2",
                "partition_key": None,
            }
        ]

    @patch("airflow.providers.openlineage.utils.utils._get_eagerly_loaded_dagrun_consumed_asset_events")
    def test_get_dag_job_dependency_facet_deduplication(self, mock_get_events):
        """Test that duplicate asset events from same job/run are deduplicated."""
        logical_date = datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)

        # Create two events from the same source TI (should be deduplicated)
        ti = MagicMock()
        ti.dag_id = "source_dag"
        ti.task_id = "source_task"
        ti.try_number = 1
        ti.map_index = 0
        ti.region_id = UUID(int=0)

        source_dr = MagicMock()
        source_dr.logical_date = logical_date
        source_dr.run_after = None

        asset_event1 = MagicMock()
        asset_event1.source_task_instance = ti
        asset_event1.source_map_index = 0
        asset_event1.source_dag_run = source_dr
        asset_event1.source_dag_id = None
        asset_event1.source_task_id = None
        asset_event1.extra = {}
        asset_event1.id = 1
        asset_event1.source_run_id = "run1"
        asset_event1.asset_id = 101
        asset_event1.dataset_id = 101
        asset_event1.uri = "s3://bucket/file1"
        asset_event1.partition_key = None

        asset_event2 = MagicMock()
        asset_event2.source_task_instance = ti  # Same TI
        asset_event2.source_map_index = 0
        asset_event2.source_dag_run = source_dr  # Same DR
        asset_event2.source_dag_id = None
        asset_event2.source_task_id = None
        asset_event2.extra = {}
        asset_event2.id = 2
        asset_event2.source_run_id = "run1"
        asset_event2.asset_id = 102  # Different asset
        asset_event2.dataset_id = 102  # Different asset
        asset_event2.uri = "s3://bucket/file2"
        asset_event2.partition_key = None

        mock_get_events.return_value = [asset_event1, asset_event2]

        result = get_dag_job_dependency_facet("test_dag", "test_run_id")

        assert len(result) == 1
        facet = result["jobDependencies"]
        assert len(facet.upstream) == 1
        assert len(facet.downstream) == 0

        # Verify the single deduplicated dependency
        dep = facet.upstream[0]
        assert dep.job.namespace == namespace()
        assert dep.job.name == "source_dag.source_task"
        expected_run_id = build_task_instance_ol_run_id(
            dag_id="source_dag",
            task_id="source_task",
            try_number=1,
            logical_date=logical_date,
            map_index=0,
        )
        assert dep.run.runId == expected_run_id
        assert dep.dependency_type == "IMPLICIT_ASSET_DEPENDENCY"

        # Both asset events should be aggregated into single dependency
        assert dep.airflow["asset_events"] == [
            {
                "dag_run_id": "run1",
                "asset_event_id": 1,
                "asset_event_extra": None,
                "asset_id": 101,
                "asset_uri": "s3://bucket/file1",
                "partition_key": None,
            },
            {
                "dag_run_id": "run1",
                "asset_event_id": 2,
                "asset_event_extra": None,
                "asset_id": 102,
                "asset_uri": "s3://bucket/file2",
                "partition_key": None,
            },
        ]


def test_get_dag_run_dag_and_task_from_ti_af3():
    ti = MagicMock()
    ti.get_template_context.return_value = {
        "dag_run": mock.sentinel.dr,
        "dag": mock.sentinel.dag,
        "task": mock.sentinel.task,
    }
    with patch(f"{_UTILS}.AIRFLOW_V_3_0_PLUS", True):
        assert get_dag_run_dag_and_task_from_ti(ti) == (
            mock.sentinel.dr,
            mock.sentinel.dag,
            mock.sentinel.task,
        )


def test_get_dag_run_dag_and_task_from_ti_af2():
    ti = MagicMock()
    ti.dag_run = mock.sentinel.dr
    ti.task = MagicMock(dag=mock.sentinel.dag)
    expected_task = ti.task
    with patch(f"{_UTILS}.AIRFLOW_V_3_0_PLUS", False):
        assert get_dag_run_dag_and_task_from_ti(ti) == (
            mock.sentinel.dr,
            mock.sentinel.dag,
            expected_task,
        )
    ti.get_template_context.assert_not_called()


@patch(f"{_UTILS}.get_processing_engine_facet", return_value={"processing_engine": "pe"})
@patch(f"{_UTILS}.get_airflow_debug_facet", return_value={"debug": "d"})
@patch(f"{_UTILS}.get_airflow_run_facet", return_value={"airflow": "af"})
@patch(f"{_UTILS}.get_task_parent_run_facet", return_value={"parent": "p"})
@patch(f"{_UTILS}.get_user_provided_run_facets", return_value={"user": "u"})
def test_build_task_event_run_facets_composes_all_sections(
    mock_user, mock_parent, mock_airflow, mock_debug, mock_pe
):
    dag = MagicMock(dag_id="my_dag")
    dag_run = MagicMock(
        conf={"k": "v"},
        data_interval_start=datetime.datetime(2024, 1, 1, tzinfo=datetime.UTC),
        data_interval_end=datetime.datetime(2024, 1, 2, tzinfo=datetime.UTC),
    )
    facets = build_task_event_run_facets(
        task_instance=MagicMock(),
        dag_run=dag_run,
        dag=dag,
        task=MagicMock(),
        task_uuid="uuid",
        ti_state=TaskInstanceState.RUNNING,
        parent_run_id="pid",
    )
    assert set(facets) == {"user", "parent", "airflow", "debug", "processing_engine", "nominalTime"}
    # defaults flow through to downstream helpers
    mock_parent.assert_called_once_with(parent_run_id="pid", parent_job_name="my_dag", dr_conf={"k": "v"})
    assert facets["nominalTime"].nominalStartTime == "2024-01-01T00:00:00+00:00"
    assert facets["nominalTime"].nominalEndTime == "2024-01-02T00:00:00+00:00"


@patch(f"{_UTILS}.get_processing_engine_facet", return_value={})
@patch(f"{_UTILS}.get_airflow_debug_facet", return_value={})
@patch(f"{_UTILS}.get_airflow_run_facet", return_value={})
@patch(f"{_UTILS}.get_task_parent_run_facet", return_value={})
@patch(f"{_UTILS}.get_user_provided_run_facets", return_value={})
def test_build_task_event_run_facets_omits_nominal_time_when_missing(*_):
    dag_run = MagicMock(conf={}, data_interval_start=None, data_interval_end=None)
    facets = build_task_event_run_facets(
        task_instance=MagicMock(),
        dag_run=dag_run,
        dag=MagicMock(dag_id="d"),
        task=MagicMock(),
        task_uuid="uuid",
        ti_state=TaskInstanceState.RUNNING,
        parent_run_id="pid",
    )
    assert "nominalTime" not in facets


@patch(f"{_UTILS}.get_processing_engine_facet", return_value={})
@patch(f"{_UTILS}.get_airflow_debug_facet", return_value={})
@patch(f"{_UTILS}.get_airflow_run_facet", return_value={})
@patch(f"{_UTILS}.get_task_parent_run_facet", return_value={"parent": "internal"})
@patch(f"{_UTILS}.get_user_provided_run_facets", return_value={})
def test_build_task_event_run_facets_internals_win_over_additional(*_):
    facets = build_task_event_run_facets(
        task_instance=MagicMock(),
        dag_run=MagicMock(conf={}, data_interval_start=None),
        dag=MagicMock(dag_id="d"),
        task=MagicMock(),
        task_uuid="uuid",
        ti_state=TaskInstanceState.RUNNING,
        parent_run_id="pid",
        additional_run_facets={"parent": "malicious", "custom": "ok"},
    )
    assert facets["parent"] == "internal"
    assert facets["custom"] == "ok"


def _job_task(**kw):
    defaults = dict(owner="alice", doc=None, doc_md=None, doc_json=None, doc_yaml=None, doc_rst=None)
    defaults.update(kw)
    return MagicMock(**defaults)


def _job_dag(**kw):
    defaults = dict(owner="dag_owner", tags=[], doc_md=None, description=None)
    defaults.update(kw)
    return MagicMock(**defaults)


def test_build_task_event_job_facets_prefers_task_doc_over_dag_doc():
    facets = build_task_event_job_facets(
        task=_job_task(doc_md="task-doc"),
        dag=_job_dag(doc_md="dag-doc"),
    )
    assert facets["documentation"].description == "task-doc"
    assert facets["documentation"].contentType == "text/markdown"


def test_build_task_event_job_facets_owner_falls_back_to_dag_for_default_task_owner():
    facets = build_task_event_job_facets(
        task=_job_task(owner="airflow"),
        dag=_job_dag(owner="dag_owner"),
    )
    assert {o.name for o in facets["ownership"].owners} == {"dag_owner"}


def test_build_task_event_job_facets_tags_sorted_from_dag():
    facets = build_task_event_job_facets(
        task=_job_task(owner="airflow"),
        dag=_job_dag(owner="", tags=["b", "a"]),
    )
    assert [t.key for t in facets["tags"].tags] == ["a", "b"]


def test_build_task_event_job_facets_minimal_when_nothing_set():
    # task.owner=="airflow" triggers dag fallback; dag.owner empty -> no ownership facet
    facets = build_task_event_job_facets(
        task=_job_task(owner="airflow"),
        dag=_job_dag(owner=""),
    )
    assert set(facets) == {"jobType"}
    assert facets["jobType"].jobType == "TASK"


def test_build_task_event_job_facets_internals_win_over_additional():
    facets = build_task_event_job_facets(
        task=_job_task(),
        dag=_job_dag(),
        additional_job_facets={"jobType": "malicious", "custom": "ok"},
    )
    assert facets["jobType"] != "malicious"
    assert facets["jobType"].jobType == "TASK"
    assert facets["custom"] == "ok"


class TestInfoJsonEncodableExtendFields:
    """Exercise the ``_extend_fields`` subclass hook on ``InfoJsonEncodable``."""

    def test_base_hook_is_noop(self):
        """Base class hook does nothing, so a plain subclass round-trips only obj fields."""

        class _Obj:
            def __init__(self):
                self.a = 1
                self.b = 2

        class _PlainInfo(InfoJsonEncodable):
            includes = ["a", "b"]

        assert dict(_PlainInfo(_Obj())) == {"a": 1, "b": 2}

    def test_hook_can_add_fields_from_init_args(self):
        """Values passed into __init__ can be registered and surface in the final dict."""

        class _Obj:
            def __init__(self):
                self.a = 1

        class _WithExtra(InfoJsonEncodable):
            includes = ["a"]

            def __init__(self, obj, tag):
                self._tag = tag
                super().__init__(obj)

            def _extend_fields(self):
                self.tag = self._tag
                self._fields.append("tag")

        assert dict(_WithExtra(_Obj(), tag="hello")) == {"a": 1, "tag": "hello"}

    def test_hook_runs_after_include_cast_rename(self):
        """The hook sees fields already set by casts/renames/includes."""

        class _Obj:
            def __init__(self):
                self.existing = "base"

        seen: dict = {}

        class _Tracked(InfoJsonEncodable):
            includes = ["existing"]

            def _extend_fields(self):
                # Field set by _include_fields before us must be visible here.
                seen["existing_visible"] = hasattr(self, "existing")
                seen["existing_value"] = getattr(self, "existing", None)
                self.derived = f"wrapped:{self.existing}"
                self._fields.append("derived")

        assert dict(_Tracked(_Obj())) == {"existing": "base", "derived": "wrapped:base"}
        assert seen == {"existing_visible": True, "existing_value": "base"}

    def test_hook_fields_get_basic_type_cast(self):
        """Values registered in _extend_fields still run through _cast_basic_types."""

        class _Obj:
            pass

        class _WithList(InfoJsonEncodable):
            def _extend_fields(self):
                self.items = [1, 2, 3]
                self._fields.append("items")

        # _cast_basic_types turns list into a repr string.
        assert dict(_WithList(_Obj())) == {"items": "[1, 2, 3]"}

    def test_instance_attrs_not_in_fields_are_not_serialized(self):
        """Attributes set on self but not appended to _fields must NOT show up in the dict."""

        class _Obj:
            pass

        class _HiddenAttrs(InfoJsonEncodable):
            def __init__(self, obj):
                self._private = "should-not-leak"
                super().__init__(obj)

            def _extend_fields(self):
                self.public = "visible"
                self._fields.append("public")

        result = _HiddenAttrs(_Obj())
        assert dict(result) == {"public": "visible"}
        assert "_private" not in result
        assert "_private" not in dict(result)


class TestAssetInfo:
    """Output-shape tests for the consolidated ``AssetInfo`` encoder."""

    def test_default_static_asset(self):
        asset = Asset(uri="s3://bucket/static.txt", extra={"row_count": 5})
        assert dict(AssetInfo(asset)) == {
            "name": "s3://bucket/static.txt",
            "uri": "s3://bucket/static.txt",
            "extra": {"row_count": 5},
            "type": "asset",
        }

    def test_dynamic_asset_event(self):
        asset = Asset(uri="s3://bucket/dyn.txt", extra={"row_count": 1})
        assert dict(AssetInfo(asset, asset_type="asset_event")) == {
            "name": "s3://bucket/dyn.txt",
            "uri": "s3://bucket/dyn.txt",
            "extra": {"row_count": 1},
            "type": "asset_event",
        }

    def test_alias_resolved_asset_carries_source_alias(self):
        asset = Asset(uri="s3://bucket/aliased.txt", extra={"k": "v"})
        result = AssetInfo(asset, asset_type="asset_event_from_alias", source_alias="my-alias")
        assert dict(result) == {
            "name": "s3://bucket/aliased.txt",
            "uri": "s3://bucket/aliased.txt",
            "extra": {"k": "v"},
            "type": "asset_event_from_alias",
            "source_alias": "my-alias",
        }

    def test_source_alias_omitted_when_none(self):
        """``source_alias`` is only registered when actually supplied."""
        asset = Asset(uri="s3://bucket/x.txt", extra={})
        result = dict(AssetInfo(asset, asset_type="asset_event"))
        assert "source_alias" not in result


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Runtime outlet accessors exist only on AF3")
class TestGetRuntimeOutletAssets:
    """Cover the worker-only collector behind ``get_runtime_outlet_assets``."""

    @staticmethod
    def _make_runtime_ti(outlet_events):
        """
        Build a fake RuntimeTaskInstance with a patched template context.

        ``outlet_events`` is either ``None`` (meaning "omit from context") or an iterable
        of ``(key, accessor)`` pairs. We deliberately avoid building a real ``dict`` here —
        on Airflow 3.0 / 3.1 ``Asset`` and ``AssetAlias`` are not hashable (``Asset.__hash__``
        tries to hash ``self.extra`` which is a dict), so a literal mapping would blow up
        at test setup time. The production code only needs iteration + ``__getitem__``, both
        of which our tiny wrapper supports.
        """
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        class _FakeRuntimeTI(RuntimeTaskInstance):
            pass

        class _FakeOutletEvents:
            """Minimal ``for key in m`` + ``m[key]`` support over unhashable keys."""

            def __init__(self, pairs):
                self._pairs = list(pairs)

            def __iter__(self):
                return (k for k, _ in self._pairs)

            def __getitem__(self, key):
                for k, v in self._pairs:
                    if k is key:
                        return v
                raise KeyError(key)

        ti = MagicMock(spec=_FakeRuntimeTI)
        if outlet_events is None:
            ctx = {}
        else:
            ctx = {"outlet_events": _FakeOutletEvents(outlet_events)}
        ti.get_template_context = MagicMock(return_value=ctx)
        return ti, _FakeRuntimeTI

    def test_returns_empty_on_non_runtime_task_instance(self):
        """Scheduler / API-server TaskInstance must short-circuit to []."""
        from airflow.models.taskinstance import TaskInstance as DBTaskInstance

        db_ti = MagicMock(spec=DBTaskInstance)
        # Don't spec on RuntimeTaskInstance — this simulates the scheduler path.
        assert get_runtime_outlet_assets(db_ti) == []

    def test_returns_empty_on_af2(self):
        """When the version gate is off the function must bail before any imports."""
        with mock.patch("airflow.providers.openlineage.utils.utils.AIRFLOW_V_3_0_PLUS", False):
            assert get_runtime_outlet_assets(MagicMock()) == []

    def test_returns_empty_when_outlet_events_missing_from_context(self):
        ti, fake_cls = self._make_runtime_ti(outlet_events=None)
        with mock.patch(
            "airflow.sdk.execution_time.task_runner.RuntimeTaskInstance",
            fake_cls,
        ):
            assert get_runtime_outlet_assets(ti) == []

    @pytest.mark.skipif(
        not _ALIAS_EVENT_HAS_DEST_ASSET_EXTRA,
        reason="AssetAliasEvent.dest_asset_extra is only available on Airflow 3.1.4+ / 3.2+.",
    )
    def test_collects_asset_alias_resolutions(self):
        """``outlet_events[AssetAlias].add(asset, ...)`` → ``(Asset, alias)`` pairs."""
        from airflow.providers.common.compat.assets import AssetAlias
        from airflow.sdk.definitions.asset import AssetAliasEvent, AssetUniqueKey

        alias = AssetAlias("my-alias")
        accessor = MagicMock()
        accessor.asset_alias_events = [
            AssetAliasEvent(
                source_alias_name="my-alias",
                dest_asset_key=AssetUniqueKey(name="s3://bucket/a.txt", uri="s3://bucket/a.txt"),
                dest_asset_extra={"base": 1},
                extra={"per_event": 2},
            )
        ]
        ti, fake_cls = self._make_runtime_ti(outlet_events=[(alias, accessor)])
        with mock.patch(
            "airflow.sdk.execution_time.task_runner.RuntimeTaskInstance",
            fake_cls,
        ):
            result = get_runtime_outlet_assets(ti)

        assert len(result) == 1
        asset, returned_alias = result[0]
        assert returned_alias is alias
        assert asset.uri == "s3://bucket/a.txt"
        # Per-event extra wins over the asset-level dest_asset_extra.
        assert asset.extra == {"base": 1, "per_event": 2}

    @pytest.mark.skipif(
        not _ALIAS_EVENT_HAS_DEST_ASSET_EXTRA,
        reason="AssetAliasEvent.dest_asset_extra is only available on Airflow 3.1.4+ / 3.2+.",
    )
    def test_per_event_extra_overrides_dest_asset_extra(self):
        """When both extras define the same key, per-event wins (merge order)."""
        from airflow.providers.common.compat.assets import AssetAlias
        from airflow.sdk.definitions.asset import AssetAliasEvent, AssetUniqueKey

        alias = AssetAlias("collision")
        accessor = MagicMock()
        accessor.asset_alias_events = [
            AssetAliasEvent(
                source_alias_name="collision",
                dest_asset_key=AssetUniqueKey(name="s3://b/c.txt", uri="s3://b/c.txt"),
                dest_asset_extra={"k": "from-dest"},
                extra={"k": "from-event"},
            )
        ]
        ti, fake_cls = self._make_runtime_ti(outlet_events=[(alias, accessor)])
        with mock.patch(
            "airflow.sdk.execution_time.task_runner.RuntimeTaskInstance",
            fake_cls,
        ):
            result = get_runtime_outlet_assets(ti)
        assert result[0][0].extra == {"k": "from-event"}

    def test_collects_dynamic_asset_event(self):
        """``outlet_events[Asset].extra = {...}`` → ``(Asset, None)`` pair."""
        asset_key = Asset(uri="s3://bucket/dyn.txt")
        accessor = MagicMock()
        accessor.extra = {"row_count": 42}
        # No asset_alias_events path for a non-alias accessor.
        accessor.asset_alias_events = []

        ti, fake_cls = self._make_runtime_ti(outlet_events=[(asset_key, accessor)])
        with mock.patch(
            "airflow.sdk.execution_time.task_runner.RuntimeTaskInstance",
            fake_cls,
        ):
            result = get_runtime_outlet_assets(ti)

        assert len(result) == 1
        asset, alias = result[0]
        assert alias is None
        assert asset.uri == "s3://bucket/dyn.txt"
        assert asset.extra == {"row_count": 42}

    def test_skips_asset_keys_without_extra(self):
        """Static outlets with no runtime-emitted extra must not appear as dynamic events."""
        asset_key = Asset(uri="s3://bucket/static.txt")
        accessor = MagicMock()
        accessor.extra = {}
        accessor.asset_alias_events = []

        ti, fake_cls = self._make_runtime_ti(outlet_events=[(asset_key, accessor)])
        with mock.patch(
            "airflow.sdk.execution_time.task_runner.RuntimeTaskInstance",
            fake_cls,
        ):
            assert get_runtime_outlet_assets(ti) == []

    def test_static_asset_extra_does_not_leak_into_runtime_events(self):
        """
        An ``Asset`` declared on ``task.outlets`` with its own ``extra`` must NOT be
        re-emitted as a runtime event when the user never writes to the accessor.

        ``Asset.extra`` lives on the Asset object (static, DAG-parse-time). The
        matching ``OutletEventAccessor.extra`` is initialized to ``{}`` by
        ``OutletEventAccessors.__getitem__`` and only changes when the user writes
        ``outlet_events[asset].extra = {...}`` at runtime. This test guards the
        invariant: a static Asset carrying its own declaration-time extra, with an
        untouched accessor, produces no ``(asset, None)`` pair.
        """
        # Static outlet declares its own extra at DAG definition time.
        asset_key = Asset(uri="s3://bucket/static.txt", extra={"static_key": "static_value"})
        # Accessor mirrors production behavior: `extra={}` at construction, unchanged.
        accessor = MagicMock()
        accessor.extra = {}
        accessor.asset_alias_events = []

        ti, fake_cls = self._make_runtime_ti(outlet_events=[(asset_key, accessor)])
        with mock.patch(
            "airflow.sdk.execution_time.task_runner.RuntimeTaskInstance",
            fake_cls,
        ):
            assert get_runtime_outlet_assets(ti) == []

    def test_mixed_alias_and_dynamic_events(self):
        """Multiple accessor kinds co-exist and both surface, in ``outlet_events`` iteration order."""
        from airflow.providers.common.compat.assets import AssetAlias
        from airflow.sdk.definitions.asset import AssetAliasEvent, AssetUniqueKey

        alias = AssetAlias("my-alias")
        alias_accessor = MagicMock()
        # ``dest_asset_extra`` is required on 3.1.4+ / 3.2+ and doesn't exist at all on
        # older 3.x — build the kwargs conditionally so the test works across versions.
        event_kwargs: dict = {
            "source_alias_name": "my-alias",
            "dest_asset_key": AssetUniqueKey(name="s3://b/alias.txt", uri="s3://b/alias.txt"),
            "extra": {"x": 1},
        }
        if _ALIAS_EVENT_HAS_DEST_ASSET_EXTRA:
            event_kwargs["dest_asset_extra"] = {}
        alias_accessor.asset_alias_events = [AssetAliasEvent(**event_kwargs)]
        asset_key = Asset(uri="s3://b/dyn.txt")
        dyn_accessor = MagicMock()
        dyn_accessor.extra = {"y": 2}
        dyn_accessor.asset_alias_events = []

        ti, fake_cls = self._make_runtime_ti(
            outlet_events=[(alias, alias_accessor), (asset_key, dyn_accessor)]
        )
        with mock.patch(
            "airflow.sdk.execution_time.task_runner.RuntimeTaskInstance",
            fake_cls,
        ):
            result = get_runtime_outlet_assets(ti)

        assert result == [
            (Asset(name="s3://b/alias.txt", uri="s3://b/alias.txt", extra={"x": 1}), alias),
            (Asset(name="s3://b/dyn.txt", uri="s3://b/dyn.txt", extra={"y": 2}), None),
        ]


class TestTaskInfoRuntimeAssets:
    """Integration of ``get_runtime_outlet_assets`` output with ``TaskInfo`` outlets."""

    def test_no_runtime_assets_leaves_outlets_untouched(self):
        task = BashOperator(
            task_id="t",
            bash_command="echo 1",
            outlets=[Asset(uri="s3://bucket/static.txt", extra={"x": 1})],
        )
        info = TaskInfo(task)
        # Exactly one outlet, the static one.
        assert (
            info["outlets"]
            == "[{'name': 's3://bucket/static.txt', 'uri': 's3://bucket/static.txt', 'extra': {'x': 1}, 'type': 'asset'}]"
        )

    def test_runtime_assets_appended_as_asset_event(self):
        task = BashOperator(
            task_id="t",
            bash_command="echo 1",
            outlets=[Asset(uri="s3://bucket/static.txt", extra={"x": 1})],
        )
        dyn = Asset(uri="s3://bucket/dyn.txt", extra={"row_count": 3})
        info = TaskInfo(task, runtime_assets=[(dyn, None)])
        assert info["outlets"] == (
            "[{'name': 's3://bucket/static.txt', 'uri': 's3://bucket/static.txt', 'extra': {'x': 1}, 'type': 'asset'}, "
            "{'name': 's3://bucket/dyn.txt', 'uri': 's3://bucket/dyn.txt', 'extra': {'row_count': 3}, 'type': 'asset_event'}]"
        )

    def test_runtime_alias_resolution_carries_source_alias(self):
        from airflow.providers.common.compat.assets import AssetAlias

        task = BashOperator(task_id="t", bash_command="echo 1", outlets=[])
        resolved = Asset(uri="s3://bucket/from_alias.txt", extra={"k": "v"})
        info = TaskInfo(task, runtime_assets=[(resolved, AssetAlias("my-alias"))])
        assert info["outlets"] == (
            "[{'name': 's3://bucket/from_alias.txt', 'uri': 's3://bucket/from_alias.txt', 'extra': {'k': 'v'}, "
            "'type': 'asset_event_from_alias', 'source_alias': 'my-alias'}]"
        )

    def test_runtime_assets_not_exposed_in_dict(self):
        """``_runtime_assets`` is a private constructor kwarg — it must not serialize."""
        task = BashOperator(task_id="t", bash_command="echo 1", outlets=[])
        info = TaskInfo(task, runtime_assets=[(Asset(uri="s3://x/y.txt", extra={"a": 1}), None)])
        result = dict(info)
        assert "_runtime_assets" not in result
        # The runtime asset itself should still appear in the outlets list, just not the kwarg.
        assert (
            result["outlets"]
            == "[{'name': 's3://x/y.txt', 'uri': 's3://x/y.txt', 'extra': {'a': 1}, 'type': 'asset_event'}]"
        )


class TestTaskInfoAssetLists:
    """``inlets_list`` / ``outlets_list`` carry the same assets as ``inlets`` / ``outlets`` as real lists."""

    def test_extra_values_that_break_repr_parsing_stay_valid(self):
        extra = {"etag": '"0x8D0000000000001"', "owner": "O'Brien", "has_header": True, "note": None}
        task = BashOperator(
            task_id="t",
            bash_command="echo 1",
            inlets=[Asset(uri="s3://bucket/in.csv", extra={"k": "v"})],
            outlets=[Asset(uri="s3://bucket/out.csv", extra=extra)],
        )
        info = TaskInfo(task)
        assert info["inlets_list"] == [
            {"name": "s3://bucket/in.csv", "uri": "s3://bucket/in.csv", "extra": {"k": "v"}, "type": "asset"}
        ]
        assert info["outlets_list"] == [
            {"name": "s3://bucket/out.csv", "uri": "s3://bucket/out.csv", "extra": extra, "type": "asset"}
        ]

    def test_no_assets_gives_empty_lists(self):
        info = TaskInfo(BashOperator(task_id="t", bash_command="echo 1"))
        assert info["inlets_list"] == []
        assert info["outlets_list"] == []

    def test_runtime_assets_included(self):
        task = BashOperator(task_id="t", bash_command="echo 1", outlets=[])
        dyn = Asset(
            uri="s3://bucket/dyn.csv", extra={"size": Decimal("10.5"), "day": datetime.date(2026, 1, 2)}
        )
        aliased = Asset(uri="s3://bucket/aliased.csv", extra={"checks": [{"passed": True}]})
        info = TaskInfo(task, runtime_assets=[(dyn, None), (aliased, AssetAlias("my-alias"))])
        assert info["outlets_list"] == [
            {
                "name": "s3://bucket/dyn.csv",
                "uri": "s3://bucket/dyn.csv",
                "extra": {"size": "10.5", "day": "2026-01-02"},
                "type": "asset_event",
            },
            {
                "name": "s3://bucket/aliased.csv",
                "uri": "s3://bucket/aliased.csv",
                "extra": {"checks": [{"passed": True}]},
                "type": "asset_event_from_alias",
                "source_alias": "my-alias",
            },
        ]
        assert info["inlets_list"] == []

    def test_task_info_complete_includes_lists(self):
        task = BashOperator(
            task_id="t", bash_command="echo 1", outlets=[Asset(uri="s3://bucket/out.csv", extra={"k": "v"})]
        )
        assert TaskInfoComplete(task)["outlets_list"] == [
            {
                "name": "s3://bucket/out.csv",
                "uri": "s3://bucket/out.csv",
                "extra": {"k": "v"},
                "type": "asset",
            }
        ]


class _DatasetName(str, enum.Enum):
    SYNC = "user_sync"


class _Color(enum.Enum):
    RED = 1


@attrs.define
class _Creds:
    user: str
    password: str


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param([], [], id="empty"),
        pytest.param(
            [{("tuple", "key"): 1, "uri": "s3://b/o"}], [{"uri": "s3://b/o"}], id="non_str_key_dropped"
        ),
        pytest.param([{"uri": _DatasetName.SYNC}], [{"uri": "user_sync"}], id="str_enum_uses_value"),
        pytest.param([{"n": Decimal("1.5")}], [{"n": "1.5"}], id="decimal"),
        pytest.param(
            [{"ts": datetime.datetime(2026, 1, 2, 3, 4, 5)}], [{"ts": "2026-01-02 03:04:05"}], id="datetime"
        ),
        pytest.param(
            [{"nested": {"items": ["a", None, 1.0]}}], [{"nested": {"items": ["a", None, 1.0]}}], id="nested"
        ),
        pytest.param([{"c": _Color.RED}], [{"c": 1}], id="enum_uses_value"),
        pytest.param([{"s": {"a"}}], [{"s": ["a"]}], id="set"),
        pytest.param(
            [{"creds": _Creds("u", "p")}], [{"creds": {"user": "u", "password": "p"}}], id="attrs_as_dict"
        ),
        pytest.param(
            [{"lock": threading.Lock()}], [{"lock": "<<non-serializable: lock>>"}], id="other_object"
        ),
    ],
)
def test_convert_to_json_safe(value, expected):
    assert _convert_to_json_safe(value, "outlets") == expected


@patch("airflow.providers.openlineage.utils.utils.log", autospec=True)
def test_convert_to_json_safe_returns_none_on_failure(mock_log):
    circular: list = []
    circular.append(circular)
    assert _convert_to_json_safe(circular, "outlets") is None
    mock_log.warning.assert_called_once_with(
        "Unable to convert `%s` to JSON-native types: %s", "outlets", mock.ANY
    )
    assert str(mock_log.warning.call_args.args[2]) == "Circular reference detected"


_DURATION_START = datetime.datetime(2024, 6, 1, 12, 0, 0, tzinfo=datetime.UTC)


@pytest.mark.parametrize(
    ("ti_attrs", "end_date", "expected_duration"),
    [
        pytest.param({"duration": 3.5, "end_date": _DURATION_START}, None, 3.5, id="stored_duration"),
        pytest.param(
            {"duration": 3.5, "start_date": _DURATION_START, "end_date": _DURATION_START},
            _DURATION_START + datetime.timedelta(seconds=10),
            3.5,
            id="stored_duration_wins_over_passed_end_date",
        ),
        pytest.param(
            {"duration": 3.5, "start_date": _DURATION_START, "end_date": None},
            None,
            None,
            id="stored_duration_of_previous_try_without_end_date",
        ),
        pytest.param(
            {"duration": 3.5, "start_date": _DURATION_START, "end_date": None},
            _DURATION_START + datetime.timedelta(seconds=10),
            10.0,
            id="passed_end_date_over_stored_duration_without_end_date",
        ),
        pytest.param(
            {"duration": None, "start_date": _DURATION_START},
            _DURATION_START + datetime.timedelta(seconds=10, milliseconds=500),
            10.5,
            id="passed_end_date_when_stored_duration_is_none",
        ),
        pytest.param(
            {"start_date": _DURATION_START},
            _DURATION_START + datetime.timedelta(minutes=2),
            120.0,
            id="passed_end_date_when_task_instance_has_none_yet",
        ),
        pytest.param(
            {"start_date": _DURATION_START, "end_date": _DURATION_START + datetime.timedelta(seconds=7)},
            None,
            7.0,
            id="end_date_of_task_instance",
        ),
        pytest.param(
            {
                "duration": None,
                "start_date": _DURATION_START,
                "end_date": _DURATION_START + datetime.timedelta(seconds=7),
            },
            None,
            7.0,
            id="end_date_of_task_instance_when_stored_duration_is_none",
        ),
        pytest.param(
            {"start_date": _DURATION_START, "end_date": _DURATION_START + datetime.timedelta(seconds=7)},
            _DURATION_START + datetime.timedelta(seconds=9),
            7.0,
            id="end_date_of_task_instance_wins_over_passed_end_date",
        ),
        pytest.param({"start_date": _DURATION_START}, None, None, id="running_task_instance"),
        pytest.param({}, None, None, id="no_dates"),
        pytest.param(
            {},
            _DURATION_START + datetime.timedelta(seconds=10),
            None,
            id="passed_end_date_without_start_date",
        ),
        pytest.param(
            {"start_date": None, "end_date": _DURATION_START},
            None,
            None,
            id="start_date_is_none",
        ),
        pytest.param(
            {"start_date": "2024-06-01T12:00:00+00:00", "end_date": "2024-06-01T12:00:07+00:00"},
            None,
            None,
            id="dates_are_not_datetimes",
        ),
        pytest.param(
            {"start_date": datetime.datetime(2024, 6, 1, 12, 0, 0)},
            _DURATION_START + datetime.timedelta(seconds=10),
            None,
            id="naive_start_date_and_aware_end_date",
        ),
    ],
)
def test_task_instance_info_duration(ti_attrs, end_date, expected_duration):
    ti = SimpleNamespace(id=uuid7(), map_index=-1, **ti_attrs)

    info = dict(TaskInstanceInfo(ti, end_date=end_date))

    if expected_duration is None:
        assert "duration" not in info
    else:
        assert info["duration"] == expected_duration


@pytest.mark.parametrize(
    ("ti_attrs", "end_date", "expected_dates"),
    [
        pytest.param(
            {"start_date": _DURATION_START, "end_date": _DURATION_START + datetime.timedelta(seconds=7)},
            _DURATION_START + datetime.timedelta(seconds=9),
            {"start_date": "2024-06-01T12:00:00+00:00", "end_date": "2024-06-01T12:00:07+00:00"},
            id="end_date_of_task_instance_wins_over_passed_end_date",
        ),
        pytest.param(
            {"start_date": _DURATION_START, "end_date": None},
            _DURATION_START + datetime.timedelta(seconds=9),
            {"start_date": "2024-06-01T12:00:00+00:00", "end_date": "2024-06-01T12:00:09+00:00"},
            id="passed_end_date_when_task_instance_has_none",
        ),
        pytest.param(
            {"start_date": _DURATION_START},
            None,
            {"start_date": "2024-06-01T12:00:00+00:00"},
            id="running_task_instance",
        ),
        pytest.param(
            {"start_date": "2024-06-01T12:00:00+00:00", "end_date": "2024-06-01T12:00:07+00:00"},
            None,
            {},
            id="dates_are_not_datetimes",
        ),
    ],
)
def test_task_instance_info_dates(ti_attrs, end_date, expected_dates):
    ti = SimpleNamespace(id=uuid7(), map_index=-1, **ti_attrs)

    info = dict(TaskInstanceInfo(ti, end_date=end_date))

    assert {key: info[key] for key in ("start_date", "end_date") if key in info} == expected_dates


@pytest.mark.parametrize(
    ("airflow_3_2_2_plus", "next_method", "expected_fields"),
    [
        pytest.param(False, "execute_complete", {}, id="resumed_before_3_2_2"),
        pytest.param(
            True,
            "execute_complete",
            {"start_date": "2024-06-01T12:00:00+00:00", "duration": 9.0},
            id="resumed_since_3_2_2",
        ),
        pytest.param(
            False,
            None,
            {"start_date": "2024-06-01T12:00:00+00:00", "duration": 9.0},
            id="not_resumed_before_3_2_2",
        ),
    ],
)
def test_task_instance_info_start_date_of_task_resumed_from_deferral(
    airflow_3_2_2_plus, next_method, expected_fields
):
    ti = SimpleNamespace(
        id=uuid7(),
        map_index=-1,
        start_date=_DURATION_START,
        end_date=None,
        _ti_context_from_server=SimpleNamespace(next_method=next_method),
    )

    with patch("airflow.providers.openlineage.utils.utils.AIRFLOW_V_3_2_2_PLUS", airflow_3_2_2_plus):
        info = dict(TaskInstanceInfo(ti, end_date=_DURATION_START + datetime.timedelta(seconds=9)))

    assert {key: info[key] for key in ("start_date", "duration") if key in info} == expected_fields
    assert info["end_date"] == "2024-06-01T12:00:09+00:00"


@patch("airflow.providers.openlineage.utils.utils.get_runtime_outlet_assets", return_value=[])
def test_get_airflow_run_facet_passes_end_date_to_task_instance_facet(mock_get_runtime):
    task = BashOperator(task_id="t", bash_command="echo 1")
    ti = SimpleNamespace(id=uuid7(), map_index=-1, start_date=_DURATION_START)

    facet = get_airflow_run_facet(
        MagicMock(),
        MagicMock(),
        ti,
        task,
        "task_uuid",
        end_date=_DURATION_START + datetime.timedelta(seconds=4),
    )["airflow"]

    assert facet.taskInstance["duration"] == 4.0


@patch("airflow.providers.openlineage.utils.utils.get_runtime_outlet_assets")
@patch("airflow.providers.openlineage.conf.include_full_task_info")
def test_get_airflow_run_facet_plumbs_runtime_assets(mock_include_full, mock_get_runtime):
    """``get_airflow_run_facet`` must pipe runtime outlets into TaskInfo's outlets."""
    mock_include_full.return_value = False
    dyn = Asset(uri="s3://bucket/dynamic.txt", extra={"row_count": 7})
    mock_get_runtime.return_value = [(dyn, None)]

    task = BashOperator(task_id="t", bash_command="echo 1", outlets=[])
    ti = MagicMock()

    facet = get_airflow_run_facet(MagicMock(), MagicMock(), ti, task, MagicMock())

    mock_get_runtime.assert_called_once_with(ti)
    assert facet["airflow"].task["outlets"] == (
        "[{'name': 's3://bucket/dynamic.txt', 'uri': 's3://bucket/dynamic.txt', 'extra': {'row_count': 7}, 'type': 'asset_event'}]"
    )


@patch("airflow.providers.openlineage.utils.utils.get_runtime_outlet_assets")
@patch("airflow.providers.openlineage.conf.include_full_task_info")
def test_get_airflow_run_facet_plumbs_runtime_assets_full(mock_include_full, mock_get_runtime):
    """Same plumbing must work for TaskInfoComplete when include_full_task_info=True."""
    mock_include_full.return_value = True
    dyn = Asset(uri="s3://bucket/dynamic.txt", extra={"x": 1})
    mock_get_runtime.return_value = [(dyn, None)]

    task = BashOperator(task_id="t", bash_command="echo 1", outlets=[])
    facet = get_airflow_run_facet(MagicMock(), MagicMock(), MagicMock(), task, MagicMock())
    assert facet["airflow"].task["outlets"] == (
        "[{'name': 's3://bucket/dynamic.txt', 'uri': 's3://bucket/dynamic.txt', 'extra': {'x': 1}, 'type': 'asset_event'}]"
    )


class TestTranslateAirflowAsset:
    """Guard the behavior of ``translate_airflow_asset``, esp. the added try/except + early returns."""

    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS,
        reason=(
            "AF2 path returns None when ``airflow.datasets._get_normalized_scheme`` is absent "
            "(older 2.x), which is the correct behavior — the happy path isn't meaningful there."
        ),
    )
    def test_known_scheme_returns_ol_dataset(self):
        """Happy path — a registered converter is found for the scheme and its output is returned."""
        from openlineage.client.event_v2 import Dataset

        expected = Dataset(namespace="s3://bucket", name="dir/file.txt")
        fake_pm = MagicMock()
        fake_pm.asset_to_openlineage_converters = {"s3": lambda asset, ctx: expected}

        # Use a mocked asset so we don't depend on an ``s3`` URI normalizer being registered.
        asset = MagicMock()
        asset.normalized_uri = "s3://bucket/dir/file.txt"
        asset.extra = {}

        with mock.patch(
            "airflow.providers.openlineage.utils.utils._get_providers_manager_instance",
            return_value=fake_pm,
        ):
            result = translate_airflow_asset(asset, None)
        assert result == expected

    def test_none_when_normalized_uri_empty(self):
        asset = MagicMock()
        asset.normalized_uri = None
        assert translate_airflow_asset(asset, None) is None

    def test_none_when_normalized_uri_missing(self):
        asset = MagicMock(spec=[])  # No normalized_uri attribute at all.
        assert translate_airflow_asset(asset, None) is None

    def test_none_when_scheme_has_no_converter(self):
        """URI that normalizes cleanly but whose scheme isn't registered → None, no raise."""
        # "no-such-scheme" is not a registered OL converter scheme.
        asset = Asset(uri="no-such-scheme://host/path", extra={})
        assert translate_airflow_asset(asset, None) is None

    @pytest.mark.skipif(
        not AIRFLOW_V_3_0_PLUS,
        reason="AF2 returns None via the import-guard branch before reaching the converter call.",
    )
    def test_converter_exception_is_swallowed(self):
        """New try/except around the converter call must return None instead of bubbling."""

        def _boom(*args, **kwargs):
            raise RuntimeError("converter blew up")

        fake_pm = MagicMock()
        fake_pm.asset_to_openlineage_converters = {"s3": _boom}

        # Mocked asset — see note in ``test_known_scheme_returns_ol_dataset``.
        asset = MagicMock()
        asset.normalized_uri = "s3://bucket/key"
        asset.extra = {}

        with mock.patch(
            "airflow.providers.openlineage.utils.utils._get_providers_manager_instance",
            return_value=fake_pm,
        ):
            assert translate_airflow_asset(asset, None) is None


class TestNextQueryCounterFromContext:
    def test_increments_counter_in_context_dict(self):
        from airflow.providers.openlineage.utils.utils import next_query_counter_from_context

        fake_context: dict = {}
        context_path = (
            "airflow.sdk.get_current_context"
            if AIRFLOW_V_3_0_PLUS
            else "airflow.operators.python.get_current_context"
        )
        with mock.patch(context_path, return_value=fake_context):
            assert next_query_counter_from_context() == "1"
            assert next_query_counter_from_context() == "2"
            assert next_query_counter_from_context() == "3"
        # The helper persists state in the caller-supplied dict.
        assert fake_context["_openlineage_manual_query_counter"] == 3

    def test_isolated_per_context(self):
        """Two separate contexts do not share the counter."""
        from airflow.providers.openlineage.utils.utils import next_query_counter_from_context

        ctx_a: dict = {}
        ctx_b: dict = {}
        context_path = (
            "airflow.sdk.get_current_context"
            if AIRFLOW_V_3_0_PLUS
            else "airflow.operators.python.get_current_context"
        )
        with mock.patch(context_path, return_value=ctx_a):
            assert next_query_counter_from_context() == "1"
            assert next_query_counter_from_context() == "2"
        with mock.patch(context_path, return_value=ctx_b):
            assert next_query_counter_from_context() == "1"

    def test_returns_random_suffix_and_warns_when_no_context(self, caplog):
        """When `get_current_context` raises (no active task), return a random suffix + log warning."""
        import logging

        from airflow.providers.openlineage.utils.utils import next_query_counter_from_context

        context_path = (
            "airflow.sdk.get_current_context"
            if AIRFLOW_V_3_0_PLUS
            else "airflow.operators.python.get_current_context"
        )
        with (
            mock.patch(context_path, side_effect=RuntimeError("no context")),
            caplog.at_level(logging.INFO),
        ):
            first = next_query_counter_from_context()
            second = next_query_counter_from_context()

        assert len(first) == 8
        assert len(second) == 8
        assert first != second  # random per call
        assert "OpenLineage encountered an error when retrieving query counter from context" in caplog.text


_FULL_JOB_TYPE = {"processingType": "STREAMING", "integration": "CUSTOM", "jobType": "PIPELINE"}


@pytest.mark.parametrize(
    ("prefix", "get_information"),
    [
        pytest.param("parent", get_parent_information_from_dagrun_conf, id="parent"),
        pytest.param("rootParent", get_root_information_from_dagrun_conf, id="root"),
    ],
)
@pytest.mark.parametrize(
    ("job_type", "expected"),
    [
        pytest.param(_FULL_JOB_TYPE, _FULL_JOB_TYPE, id="full"),
        pytest.param(None, None, id="missing"),
        pytest.param("invalid", None, id="not-a-dict"),
        pytest.param({}, None, id="empty"),
        pytest.param({"integration": "CUSTOM", "jobType": "PIPELINE"}, None, id="no-processing-type"),
        pytest.param({"processingType": "STREAMING", "jobType": "PIPELINE"}, None, id="no-integration"),
        pytest.param({"processingType": "STREAMING", "integration": "CUSTOM"}, None, id="no-job-type"),
        pytest.param({"processingType": "STREAMING"}, None, id="only-processing-type"),
        pytest.param({**_FULL_JOB_TYPE, "jobType": 1}, None, id="non-string-value"),
        pytest.param({**_FULL_JOB_TYPE, "jobType": ""}, None, id="empty-value"),
        pytest.param({**_FULL_JOB_TYPE, "jobType": None}, None, id="null-value"),
        pytest.param({**_FULL_JOB_TYPE, "other": "x"}, _FULL_JOB_TYPE, id="unknown-field-ignored"),
        pytest.param(
            {
                **_FULL_JOB_TYPE,
                "_producer": "https://example.com/producer",
                "_schemaURL": "https://openlineage.io/spec/facets/2-0-3/JobTypeJobFacet.json",
            },
            _FULL_JOB_TYPE,
            id="serialized-facet-metadata-ignored",
        ),
    ],
)
def test_get_information_from_dagrun_conf_job_type(prefix, get_information, job_type, expected):
    ol_conf = {
        f"{prefix}RunId": "11111111-1111-1111-1111-111111111111",
        f"{prefix}JobNamespace": "ns",
        f"{prefix}JobName": "jobX",
    }
    if job_type is not None:
        ol_conf[f"{prefix}JobType"] = job_type
    result = get_information({"openlineage": ol_conf})
    key = "parent_job_type" if prefix == "parent" else "root_parent_job_type"
    assert result.get(key) == expected
    if expected is not None:
        assert result[key] is not job_type


_PARENT_IDS = {
    "parentRunId": "11111111-1111-1111-1111-111111111111",
    "parentJobNamespace": "ns",
    "parentJobName": "jobA",
}
_ROOT_IDS = {
    "rootParentRunId": "22222222-2222-2222-2222-222222222222",
    "rootParentJobNamespace": "rootns",
    "rootParentJobName": "rootjob",
}
_PARENT_JOB_TYPE = {"processingType": "BATCH", "integration": "AIRFLOW", "jobType": "TASK"}
_ROOT_JOB_TYPE = {"processingType": "STREAMING", "integration": "CUSTOM", "jobType": "PIPELINE"}


def _get_job_type_facets(job: parent_run.Job | parent_run.RootJob) -> dict | None:
    job_type_facet = (job.facets or {}).get("jobType")
    if job_type_facet is None:
        return None
    return {field: getattr(job_type_facet, field) for field in ("processingType", "integration", "jobType")}


@pytest.mark.parametrize(
    ("ol_conf", "expected_parent_type", "expected_root_type"),
    [
        pytest.param(_PARENT_IDS, None, None, id="no-types"),
        pytest.param(
            {**_PARENT_IDS, "parentJobType": _PARENT_JOB_TYPE},
            _PARENT_JOB_TYPE,
            _PARENT_JOB_TYPE,
            id="parent-type-used-as-root-type",
        ),
        pytest.param(
            {
                **_PARENT_IDS,
                "parentJobType": _PARENT_JOB_TYPE,
                **_ROOT_IDS,
                "rootParentJobType": _ROOT_JOB_TYPE,
            },
            _PARENT_JOB_TYPE,
            _ROOT_JOB_TYPE,
            id="parent-and-root-types",
        ),
        pytest.param(
            {**_PARENT_IDS, "parentJobType": _PARENT_JOB_TYPE, **_ROOT_IDS},
            _PARENT_JOB_TYPE,
            None,
            id="root-without-type-does-not-get-parent-type",
        ),
        pytest.param(
            {**_PARENT_IDS, "parentJobType": "invalid", **_ROOT_IDS, "rootParentJobType": "invalid"},
            None,
            None,
            id="invalid-types",
        ),
        pytest.param(
            {
                **_PARENT_IDS,
                "parentJobType": {"processingType": "BATCH", "integration": "AIRFLOW"},
                **_ROOT_IDS,
                "rootParentJobType": {"processingType": "STREAMING", "integration": "CUSTOM"},
            },
            None,
            None,
            id="partial-types-ignored",
        ),
    ],
)
def test_get_dag_parent_run_facet_job_types(ol_conf, expected_parent_type, expected_root_type):
    parent_facet = get_dag_parent_run_facet({"openlineage": ol_conf})["parent"]

    assert _get_job_type_facets(parent_facet.job) == expected_parent_type
    assert _get_job_type_facets(parent_facet.root.job) == expected_root_type


_DAG_JOB_TYPE = {"processingType": "BATCH", "integration": "AIRFLOW", "jobType": "DAG"}


@pytest.mark.parametrize(
    ("ol_conf", "expected_root_type"),
    [
        pytest.param({}, _DAG_JOB_TYPE, id="no-conf-root-is-dag"),
        pytest.param({**_ROOT_IDS, "rootParentJobType": _ROOT_JOB_TYPE}, _ROOT_JOB_TYPE, id="root-type"),
        pytest.param({**_ROOT_IDS}, None, id="root-without-type"),
        pytest.param(
            {**_PARENT_IDS, "parentJobType": _PARENT_JOB_TYPE},
            _PARENT_JOB_TYPE,
            id="parent-type-as-root-type",
        ),
        pytest.param({**_PARENT_IDS}, None, id="parent-without-type-as-root"),
        pytest.param(
            {**_ROOT_IDS, "rootParentJobType": {"processingType": "STREAMING", "integration": "CUSTOM"}},
            None,
            id="partial-root-type-ignored",
        ),
        pytest.param(
            {**_ROOT_IDS, "rootParentRunId": "not-a-uuid", "rootParentJobType": _ROOT_JOB_TYPE},
            _DAG_JOB_TYPE,
            id="rejected-root-type-ignored-root-is-dag",
        ),
    ],
)
def test_get_task_parent_run_facet_job_types(ol_conf, expected_root_type):
    parent_facet = get_task_parent_run_facet(
        parent_run_id="33333333-3333-3333-3333-333333333333",
        parent_job_name="dag_id",
        dr_conf={"openlineage": ol_conf},
    )["parent"]

    assert _get_job_type_facets(parent_facet.job) == _DAG_JOB_TYPE
    assert _get_job_type_facets(parent_facet.root.job) == expected_root_type


def test_get_task_parent_run_facet_without_dr_conf_parent_and_root_are_dag():
    parent_facet = get_task_parent_run_facet(
        parent_run_id="33333333-3333-3333-3333-333333333333", parent_job_name="dag_id"
    )["parent"]

    assert _get_job_type_facets(parent_facet.job) == _DAG_JOB_TYPE
    assert _get_job_type_facets(parent_facet.root.job) == _DAG_JOB_TYPE


def test_get_task_parent_run_facet_explicit_root_ignores_dr_conf_job_type():
    parent_facet = get_task_parent_run_facet(
        parent_run_id="33333333-3333-3333-3333-333333333333",
        parent_job_name="dag_id",
        root_parent_run_id="44444444-4444-4444-4444-444444444444",
        root_parent_job_name="explicit_root",
        root_parent_job_namespace="explicit_ns",
        dr_conf={"openlineage": {**_ROOT_IDS, "rootParentJobType": _ROOT_JOB_TYPE}},
    )["parent"]

    assert parent_facet.root.job.name == "explicit_root"
    assert _get_job_type_facets(parent_facet.job) == _DAG_JOB_TYPE
    assert _get_job_type_facets(parent_facet.root.job) is None


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Asset refs exist only on AF3")
class TestAssetRefs:
    """``Asset.ref(...)`` inlets/outlets: resolved in the task runner, read from the cache when emitting."""

    @pytest.fixture(autouse=True)
    def _empty_ref_cache(self):
        from airflow.sdk.execution_time.context import _AssetRefResolutionMixin

        with mock.patch.dict(_AssetRefResolutionMixin._asset_ref_cache, clear=True):
            yield _AssetRefResolutionMixin._asset_ref_cache

    @staticmethod
    def _cache_resolution(cache, ref, name, uri, extra=None):
        from airflow.sdk.definitions.asset import AssetUniqueKey

        cache[ref] = (AssetUniqueKey(name=name, uri=uri), extra or {})

    @staticmethod
    def _make_runtime_ti():
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        return MagicMock(spec=RuntimeTaskInstance)

    def test_get_resolved_asset_ref_reads_cache(self, _empty_ref_cache):
        ref = Asset.ref(name="orders")
        self._cache_resolution(_empty_ref_cache, ref, "orders", "s3://bucket/orders", {"k": "v"})

        resolved = get_resolved_asset_ref(ref)

        assert (resolved.name, resolved.uri, resolved.extra) == ("orders", "s3://bucket/orders", {"k": "v"})

    def test_get_resolved_asset_ref_reads_airflow_3_0_cache(self, _empty_ref_cache):
        """Airflow 3.0 caches the bare unique key, without the asset extra."""
        from airflow.sdk.definitions.asset import AssetUniqueKey

        ref = Asset.ref(name="orders")
        _empty_ref_cache[ref] = AssetUniqueKey(name="orders", uri="s3://bucket/orders")

        resolved = get_resolved_asset_ref(ref)

        assert (resolved.name, resolved.uri, resolved.extra) == ("orders", "s3://bucket/orders", {})

    @pytest.mark.parametrize(
        "obj",
        [
            pytest.param(Asset.ref(name="unresolved") if AIRFLOW_V_3_0_PLUS else None, id="unresolved_ref"),
            pytest.param(Asset(uri="s3://bucket/a"), id="asset"),
            pytest.param("s3://bucket/a", id="not_an_asset"),
        ],
    )
    def test_get_resolved_asset_ref_returns_none(self, obj):
        assert get_resolved_asset_ref(obj) is None

    def test_get_asset_infos_encodes_resolved_and_unresolved_refs(self, _empty_ref_cache):
        resolved_ref = Asset.ref(uri="s3://bucket/known")
        self._cache_resolution(_empty_ref_cache, resolved_ref, "known", "s3://bucket/known", {"a": 1})

        infos = get_asset_infos(
            [
                Asset(name="static", uri="s3://bucket/static"),
                resolved_ref,
                Asset.ref(name="by-name"),
                Asset.ref(uri="s3://bucket/by-uri"),
                "not-an-asset",
            ]
        )

        assert [dict(i) for i in infos] == [
            {"name": "static", "uri": "s3://bucket/static", "extra": {}, "type": "asset"},
            {"name": "known", "uri": "s3://bucket/known", "extra": {"a": 1}, "type": "asset_ref"},
            {"name": "by-name", "type": "asset_ref"},
            {"uri": "s3://bucket/by-uri", "type": "asset_ref"},
        ]

    def test_task_info_lists_ref_inlets_and_outlets(self, _empty_ref_cache):
        outlet_ref = Asset.ref(name="out")
        self._cache_resolution(_empty_ref_cache, outlet_ref, "out", "s3://bucket/out")
        task = BashOperator(
            task_id="t", bash_command="echo 1", inlets=[Asset.ref(uri="s3://bucket/in")], outlets=[outlet_ref]
        )

        info = TaskInfo(task)

        assert info["inlets_list"] == [{"uri": "s3://bucket/in", "type": "asset_ref"}]
        assert info["outlets_list"] == [
            {"name": "out", "uri": "s3://bucket/out", "extra": {}, "type": "asset_ref"}
        ]

    @mock.patch(
        "airflow.sdk.execution_time.context._AssetRefResolutionMixin._resolve_asset_ref", autospec=True
    )
    def test_prefetch_resolves_only_refs(self, mock_resolve):
        name_ref, uri_ref = Asset.ref(name="in"), Asset.ref(uri="s3://bucket/out")
        task = BashOperator(
            task_id="t",
            bash_command="echo 1",
            inlets=[name_ref, Asset(uri="s3://bucket/static-in")],
            outlets=[uri_ref, Asset(uri="s3://bucket/static-out")],
        )

        prefetch_asset_refs(task, self._make_runtime_ti())

        assert [c.args[1] for c in mock_resolve.call_args_list] == [name_ref, uri_ref]

    @mock.patch(
        "airflow.sdk.execution_time.context._AssetRefResolutionMixin._resolve_asset_ref", autospec=True
    )
    def test_prefetch_keeps_going_when_a_ref_cannot_be_resolved(self, mock_resolve):
        first, second = Asset.ref(name="missing"), Asset.ref(name="present")
        mock_resolve.side_effect = [RuntimeError("asset not found"), None]
        task = BashOperator(task_id="t", bash_command="echo 1", outlets=[first, second])

        prefetch_asset_refs(task, self._make_runtime_ti())

        assert [c.args[1] for c in mock_resolve.call_args_list] == [first, second]

    @mock.patch(
        "airflow.sdk.execution_time.context._AssetRefResolutionMixin._resolve_asset_ref", autospec=True
    )
    def test_prefetch_skips_non_runtime_task_instance(self, mock_resolve):
        """Outside the task runner (scheduler / API server) there is no supervisor to ask."""
        from airflow.models.taskinstance import TaskInstance as DBTaskInstance

        task = BashOperator(task_id="t", bash_command="echo 1", outlets=[Asset.ref(name="out")])

        prefetch_asset_refs(task, MagicMock(spec=DBTaskInstance))

        mock_resolve.assert_not_called()


class TestOutletPartitionKeys:
    """Partition keys of a task's outlet asset events, as Airflow assigns them."""

    @pytest.mark.parametrize(
        ("partition_keys", "name", "expected"),
        [
            pytest.param(OutletPartitionKeys(), "a", [], id="no_partitions"),
            pytest.param(
                OutletPartitionKeys(dag_run_key="2026-11-01"), "a", ["2026-11-01"], id="dag_run_key"
            ),
            pytest.param(
                OutletPartitionKeys(dag_run_key="2026-11-01", runtime_keys={("a", "s3://b/a"): ["p1", "p2"]}),
                "a",
                ["p1", "p2"],
                id="runtime_keys_win",
            ),
            pytest.param(
                OutletPartitionKeys(dag_run_key="2026-11-01", runtime_keys={("a", "s3://b/a"): ["p1"]}),
                "other",
                ["2026-11-01"],
                id="runtime_keys_of_other_asset",
            ),
        ],
    )
    def test_get_asset_keys(self, partition_keys, name, expected):
        assert partition_keys.get_asset_keys(name, "s3://b/a") == expected

    def test_alias_keys_ignore_runtime_keys(self):
        partition_keys = OutletPartitionKeys(
            dag_run_key="2026-11-01", runtime_keys={("a", "s3://b/a"): ["p1"]}
        )
        assert partition_keys.get_alias_keys() == ["2026-11-01"]

    @mock.patch("airflow.providers.openlineage.utils.utils._get_runtime_outlet_events", autospec=True)
    def test_get_outlet_partition_keys(self, mock_events):
        partitioned, extra_only, alias = (
            Asset(name="p", uri="s3://b/p"),
            Asset(uri="s3://b/e"),
            AssetAlias("al"),
        )
        mock_events.return_value = [
            (partitioned, MagicMock(spec=["partition_keys"], partition_keys={"k2", "k1"})),
            (extra_only, MagicMock(spec=["partition_keys"], partition_keys=set())),
            (alias, MagicMock(spec=["partition_keys"], partition_keys=set())),
        ]
        ti = MagicMock(spec=TaskInstance)

        result = get_outlet_partition_keys(ti, MagicMock(spec=DagRun, partition_key="2026-11-01"))

        mock_events.assert_called_once_with(ti)
        assert result == OutletPartitionKeys(
            dag_run_key="2026-11-01", runtime_keys={("p", "s3://b/p"): ["k1", "k2"]}
        )

    @pytest.mark.parametrize(
        "dag_run",
        [
            pytest.param(MagicMock(spec=[]), id="before_airflow_3_2"),
            pytest.param(MagicMock(spec=DagRun, partition_key=None), id="no_dag_run_key"),
        ],
    )
    @mock.patch(
        "airflow.providers.openlineage.utils.utils._get_runtime_outlet_events",
        autospec=True,
        return_value=[],
    )
    def test_get_outlet_partition_keys_without_partitions(self, _mock_events, dag_run):
        assert get_outlet_partition_keys(MagicMock(spec=TaskInstance), dag_run) == OutletPartitionKeys()


class TestBuildPartitionedOutputDataset:
    def test_without_keys_returns_dataset_unchanged(self):
        from openlineage.client.event_v2 import Dataset

        dataset = Dataset(namespace="s3://b", name="a")
        assert build_partitioned_output_dataset(dataset, []) is dataset

    def test_adds_subset_facet_and_keeps_other_output_facets(self):
        from openlineage.client.event_v2 import OutputDataset
        from openlineage.client.facet_v2 import base_subset_dataset, output_statistics_output_dataset

        stats = output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(rowCount=1)
        dataset = OutputDataset(
            namespace="s3://b", name="a", facets={}, outputFacets={"outputStatistics": stats}
        )

        result = build_partitioned_output_dataset(dataset, ["p1", "p2"])

        assert result == OutputDataset(
            namespace="s3://b",
            name="a",
            facets={},
            outputFacets={
                "outputStatistics": stats,
                "subset": base_subset_dataset.OutputSubsetOutputDatasetFacet(
                    outputCondition=base_subset_dataset.PartitionSubsetCondition(
                        partitions=[
                            base_subset_dataset.Partition(identifier="p1", dimensions={}),
                            base_subset_dataset.Partition(identifier="p2", dimensions={}),
                        ]
                    )
                ),
            },
        )


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Asset names and aliases in the facet are AF3 only")
class TestTaskInfoPartitionKeys:
    def test_outlets_carry_their_partition_keys(self):
        partitioned = Asset(name="partitioned", uri="s3://b/partitioned")
        task = BashOperator(
            task_id="t",
            bash_command="echo 1",
            inlets=[Asset(uri="s3://b/in")],
            outlets=[partitioned, Asset(name="plain", uri="s3://b/plain")],
        )
        aliased = Asset(name="aliased", uri="s3://b/aliased")
        partition_keys = OutletPartitionKeys(
            dag_run_key="run-key", runtime_keys={("partitioned", "s3://b/partitioned"): ["p1", "p2"]}
        )

        info = TaskInfo(task, runtime_assets=[(aliased, AssetAlias("al"))], partition_keys=partition_keys)

        assert [o.get("partition_keys") for o in info["outlets_list"]] == [
            ["p1", "p2"],
            ["run-key"],
            ["run-key"],
        ]
        assert "partition_keys" not in info["inlets_list"][0]

    def test_outlets_without_partition_keys_have_no_field(self):
        task = BashOperator(task_id="t", bash_command="echo 1", outlets=[Asset(uri="s3://b/plain")])

        info = TaskInfo(task, partition_keys=OutletPartitionKeys())

        assert "partition_keys" not in info["outlets_list"][0]


@patch("airflow.providers.openlineage.utils.utils.get_outlet_partition_keys", autospec=True)
@patch("airflow.providers.openlineage.conf.include_full_task_info", autospec=True, return_value=False)
def test_get_airflow_run_facet_plumbs_partition_keys(_mock_include_full, mock_partition_keys):
    mock_partition_keys.return_value = OutletPartitionKeys(dag_run_key="run-key")
    task = BashOperator(task_id="t", bash_command="echo 1", outlets=[Asset(uri="s3://b/out")])
    ti, dag_run = MagicMock(spec=TaskInstance), MagicMock(spec=DagRun)

    facet = get_airflow_run_facet(dag_run, DAG(dag_id="d", schedule=None), ti, task, "task-uuid")

    mock_partition_keys.assert_called_once_with(ti, dag_run)
    assert facet["airflow"].task["outlets_list"][0]["partition_keys"] == ["run-key"]
