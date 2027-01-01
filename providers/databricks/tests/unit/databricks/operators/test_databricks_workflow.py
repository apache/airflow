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

import hashlib
from unittest.mock import MagicMock, patch

import pytest

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

# Do not run the tests when FAB / Flask is not installed
pytest.importorskip("flask_session")

from airflow import DAG
from airflow.models.baseoperator import BaseOperator
from airflow.providers.common.compat.sdk import AirflowException, XComArg, timezone
from airflow.providers.databricks.exceptions import DatabricksOperatorPayloadError
from airflow.providers.databricks.hooks.databricks import RunLifeCycleState
from airflow.providers.databricks.operators.databricks import (
    DatabricksNotebookOperator,
    DatabricksTaskBaseOperator,
    DatabricksTaskOperator,
)
from airflow.providers.databricks.operators.databricks_workflow import (
    DatabricksWorkflowTaskGroup,
    WorkflowRunMetadata,
    _CreateDatabricksWorkflowOperator,
    _flatten_node,
)
from airflow.providers.standard.operators.empty import EmptyOperator

DEFAULT_DATE = timezone.datetime(2021, 1, 1)

ACCESS_CONTROL_LIST = [
    {
        "user_name": "jsmith@example.com",
        "permission_level": "CAN_MANAGE",
    }
]


@pytest.fixture
def mock_databricks_hook():
    """Provide a mock DatabricksHook."""
    with patch("airflow.providers.databricks.operators.databricks_workflow.DatabricksHook") as mock_hook:
        yield mock_hook


@pytest.fixture
def context():
    """Provide a mock context object."""
    return MagicMock()


@pytest.fixture
def mock_task_group():
    """Provide a mock DatabricksWorkflowTaskGroup with necessary attributes."""
    mock_group = MagicMock(spec=DatabricksWorkflowTaskGroup)
    mock_group.group_id = "test_group"
    return mock_group


@pytest.fixture
def mock_workflow_run_metadata():
    return MagicMock(spec=WorkflowRunMetadata)


def test_flatten_node():
    """Test that _flatten_node returns a flat list of operators."""
    task_group = MagicMock(spec=DatabricksWorkflowTaskGroup)
    base_operator = MagicMock(spec=BaseOperator)
    task_group.children = {"task1": base_operator, "task2": base_operator}

    result = _flatten_node(task_group)
    assert result == [base_operator, base_operator]


def test_create_workflow_json(mock_databricks_hook, context, mock_task_group):
    """Test that _CreateDatabricksWorkflowOperator.create_workflow_json returns the expected JSON."""
    operator = _CreateDatabricksWorkflowOperator(
        task_id="test_task",
        databricks_conn_id="databricks_default",
    )
    operator.task_group = mock_task_group

    task = MagicMock(spec=BaseOperator, task_id="task_1")
    task._convert_to_databricks_workflow_task = MagicMock(return_value={})
    operator.add_task(task.task_id, task)

    workflow_json = operator.create_workflow_json(context=context)

    assert ".test_group" in workflow_json["name"]
    assert "tasks" in workflow_json
    assert workflow_json["format"] == "MULTI_TASK"
    assert workflow_json["email_notifications"] == {"no_alert_for_skipped_runs": False}
    assert workflow_json["job_clusters"] == []
    assert workflow_json["max_concurrent_runs"] == 1
    assert workflow_json["timeout_seconds"] == 0

    assert "access_control_list" not in workflow_json


@pytest.mark.parametrize("access_control_list", [ACCESS_CONTROL_LIST, []])
def test_create_workflow_json_access_control_list(
    mock_databricks_hook, context, mock_task_group, access_control_list
):
    """Test that _CreateDatabricksWorkflowOperator.create_workflow_json includes access_control_list."""
    operator = _CreateDatabricksWorkflowOperator(
        task_id="test_task",
        databricks_conn_id="databricks_default",
        access_control_list=access_control_list,
    )
    operator.task_group = mock_task_group

    task = MagicMock(spec=BaseOperator, task_id="task_1")
    task._convert_to_databricks_workflow_task = MagicMock(return_value={})
    operator.add_task(task.task_id, task)

    workflow_json = operator.create_workflow_json(context=context)

    # Only validate the access_control_list parameter; everything else has been tested above
    assert workflow_json["access_control_list"] == access_control_list


def test_create_or_reset_job_empty_access_control_list(mock_databricks_hook, context, mock_task_group):
    """Test that access_control_list=[] reaches reset_job unchanged."""
    operator = _CreateDatabricksWorkflowOperator(
        task_id="test_task",
        databricks_conn_id="databricks_default",
        access_control_list=[],
    )
    operator.task_group = mock_task_group
    operator._hook.list_jobs.return_value = [{"job_id": 123}]

    operator._create_or_reset_job(context)

    operator._hook.reset_job.assert_called_once()
    _, job_spec = operator._hook.reset_job.call_args.args

    assert "access_control_list" in job_spec
    assert job_spec["access_control_list"] == []


def test_create_or_reset_job_existing(mock_databricks_hook, context, mock_task_group):
    """Test that _CreateDatabricksWorkflowOperator._create_or_reset_job resets the job if it already exists."""
    operator = _CreateDatabricksWorkflowOperator(task_id="test_task", databricks_conn_id="databricks_default")
    operator.task_group = mock_task_group
    operator._hook.list_jobs.return_value = [{"job_id": 123}]

    job_id = operator._create_or_reset_job(context)
    assert job_id == 123
    operator._hook.reset_job.assert_called_once()


def test_create_or_reset_job_new(mock_databricks_hook, context, mock_task_group):
    """Test that _CreateDatabricksWorkflowOperator._create_or_reset_job creates a new job if it does not exist."""
    operator = _CreateDatabricksWorkflowOperator(task_id="test_task", databricks_conn_id="databricks_default")
    operator.task_group = mock_task_group
    operator._hook.list_jobs.return_value = []
    operator._hook.create_job.return_value = 456

    job_id = operator._create_or_reset_job(context)
    assert job_id == 456
    operator._hook.create_job.assert_called_once()


def test_wait_for_job_to_start(mock_databricks_hook):
    """Test that _CreateDatabricksWorkflowOperator._wait_for_job_to_start waits for the job to start."""
    operator = _CreateDatabricksWorkflowOperator(task_id="test_task", databricks_conn_id="databricks_default")
    mock_hook_instance = mock_databricks_hook.return_value
    mock_hook_instance.get_run_state.side_effect = [
        MagicMock(life_cycle_state=RunLifeCycleState.PENDING.value),
        MagicMock(life_cycle_state=RunLifeCycleState.RUNNING.value),
    ]

    operator._wait_for_job_to_start(123)
    mock_hook_instance.get_run_state.assert_called()


@pytest.mark.db_test
def test_execute(mock_databricks_hook, context, mock_task_group):
    """Test that _CreateDatabricksWorkflowOperator.execute runs the task group."""
    operator = _CreateDatabricksWorkflowOperator(task_id="test_task", databricks_conn_id="databricks_default")
    operator.task_group = mock_task_group

    mock_hook_instance = mock_databricks_hook.return_value
    mock_hook_instance.run_now.return_value = 789
    mock_hook_instance.list_jobs.return_value = [{"job_id": 123}]
    mock_hook_instance.get_run_state.return_value = MagicMock(
        life_cycle_state=RunLifeCycleState.RUNNING.value
    )

    task = MagicMock(spec=BaseOperator, task_id="task_1")
    task.databricks_task_key = "explicit_key_1"
    task._convert_to_databricks_workflow_task = MagicMock(return_value={})
    operator.add_task(task.task_id, task)

    result = operator.execute(context)

    assert result == {
        "conn_id": "databricks_default",
        "job_id": 123,
        "run_id": 789,
        "task_key_map": {"task_1": "explicit_key_1"},
    }
    mock_hook_instance.run_now.assert_called_once()


def test_execute_invalid_task_group(context):
    """Test that _CreateDatabricksWorkflowOperator.execute raises an exception if the task group is invalid."""
    operator = _CreateDatabricksWorkflowOperator(task_id="test_task", databricks_conn_id="databricks_default")
    operator.task_group = MagicMock()  # Not a DatabricksWorkflowTaskGroup

    with pytest.raises(AirflowException, match="Task group must be a DatabricksWorkflowTaskGroup"):
        operator.execute(context)


@pytest.fixture
def mock_databricks_workflow_operator():
    with patch(
        "airflow.providers.databricks.operators.databricks_workflow._CreateDatabricksWorkflowOperator"
    ) as mock_operator:
        yield mock_operator


def test_task_group_initialization():
    """Test that DatabricksWorkflowTaskGroup initializes correctly."""
    with DAG(dag_id="example_databricks_workflow_dag", schedule=None, start_date=DEFAULT_DATE) as example_dag:
        with DatabricksWorkflowTaskGroup(
            group_id="test_databricks_workflow", databricks_conn_id="databricks_conn"
        ) as task_group:
            task_1 = EmptyOperator(task_id="task1")
            task_1._convert_to_databricks_workflow_task = MagicMock(return_value={})
        assert task_group.group_id == "test_databricks_workflow"
        assert task_group.databricks_conn_id == "databricks_conn"
        assert task_group.dag == example_dag


def test_task_group_exit_creates_operator(mock_databricks_workflow_operator):
    """Test that DatabricksWorkflowTaskGroup creates a _CreateDatabricksWorkflowOperator on exit."""
    with DAG(dag_id="example_databricks_workflow_dag", schedule=None, start_date=DEFAULT_DATE) as example_dag:
        with DatabricksWorkflowTaskGroup(
            group_id="test_databricks_workflow",
            databricks_conn_id="databricks_conn",
        ) as task_group:
            task1 = MagicMock(task_id="task1")
            task1._convert_to_databricks_workflow_task = MagicMock(return_value={})
            task2 = MagicMock(task_id="task2")
            task2._convert_to_databricks_workflow_task = MagicMock(return_value={})

            task_group.add(task1)
            task_group.add(task2)

            task1.set_downstream(task2)

    mock_databricks_workflow_operator.assert_called_once_with(
        dag=example_dag,
        task_group=task_group,
        task_id="launch",
        databricks_conn_id="databricks_conn",
        access_control_list=None,
        existing_clusters=[],
        extra_job_params={},
        jar_params=[],
        job_clusters=[],
        max_concurrent_runs=1,
        notebook_params={},
        python_params=[],
        spark_submit_params=[],
    )


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Uses Airflow 3 task SDK TaskGroupContext layout")
def test_task_group_context_cleaned_up_on_internal_exception():
    """
    Regression test for GH-42164.

    When DatabricksWorkflowTaskGroup.__exit__ raises (e.g. an added task does not
    support conversion), super().__exit__ must still run so TaskGroupContext does
    not leak the workflow group onto the global stack and break later DAGs with
    "Cannot mix TaskGroups from different DAGs".
    """
    from airflow.sdk.definitions._internal.contextmanager import TaskGroupContext

    TaskGroupContext._context.clear()

    with pytest.raises(AirflowException, match="does not support conversion"):  # noqa: PT012 raise happens on context exit
        with DAG(dag_id="example_databricks_workflow_dag_err", schedule=None, start_date=DEFAULT_DATE):
            with DatabricksWorkflowTaskGroup(
                group_id="test_databricks_workflow_err", databricks_conn_id="databricks_conn"
            ):
                # EmptyOperator does not implement _convert_to_databricks_workflow_task,
                # which makes DatabricksWorkflowTaskGroup.__exit__ raise mid-way.
                EmptyOperator(task_id="not_convertible")

    assert not TaskGroupContext._context, "TaskGroupContext leaked the workflow task group"


def test_task_group_root_tasks_set_upstream_to_operator(mock_databricks_workflow_operator):
    """Test that tasks added to a DatabricksWorkflowTaskGroup are set upstream to the operator."""
    with DAG(dag_id="example_databricks_workflow_dag", schedule=None, start_date=DEFAULT_DATE):
        with DatabricksWorkflowTaskGroup(
            group_id="test_databricks_workflow1",
            databricks_conn_id="databricks_conn",
        ) as task_group:
            task1 = MagicMock(task_id="task1")
            task1._convert_to_databricks_workflow_task = MagicMock(return_value={})
            task_group.add(task1)

    create_operator_instance = mock_databricks_workflow_operator.return_value
    task1.set_upstream.assert_called_once_with(create_operator_instance)


def test_on_kill(mock_databricks_hook, context, mock_workflow_run_metadata):
    """Test that _CreateDatabricksWorkflowOperator.execute runs the task group."""
    operator = _CreateDatabricksWorkflowOperator(task_id="test_task", databricks_conn_id="databricks_default")
    operator.workflow_run_metadata = mock_workflow_run_metadata

    RUN_ID = 789

    mock_workflow_run_metadata.conn_id = operator.databricks_conn_id
    mock_workflow_run_metadata.job_id = "123"
    mock_workflow_run_metadata.run_id = RUN_ID

    operator.on_kill()

    operator._hook.cancel_run.assert_called_once_with(RUN_ID)


class TestWorkflowDependsOn:
    """End-to-end coverage that ``depends_on`` references the *parent's* ``task_key``.

    Regression coverage for issue apache/airflow#47614 (root cause fixed by #48492).
    Each test builds a real ``DAG`` + ``DatabricksWorkflowTaskGroup`` populated with
    real ``DatabricksNotebookOperator`` tasks (no operator mocks), then drives
    ``_CreateDatabricksWorkflowOperator.create_workflow_json`` and asserts the
    resulting ``tasks[*]['depends_on']`` payload.
    """

    DAG_ID = "test_depends_on_dag"
    GROUP_ID = "wf_group"
    CONN_ID = "databricks_conn"

    @staticmethod
    def _build_notebook(task_id: str, **kwargs) -> DatabricksNotebookOperator:
        return DatabricksNotebookOperator(
            task_id=task_id,
            notebook_path=f"/path/{task_id}",
            source="WORKSPACE",
            **kwargs,
        )

    def _expected_default_key(self, group_task_id: str) -> str:
        full_task_id = f"{self.GROUP_ID}.{group_task_id}"
        return hashlib.md5(f"{self.DAG_ID}__{full_task_id}".encode()).hexdigest()

    def _launch_task(self, dag: DAG) -> _CreateDatabricksWorkflowOperator:
        launch = dag.task_dict[f"{self.GROUP_ID}.launch"]
        assert isinstance(launch, _CreateDatabricksWorkflowOperator)
        return launch

    @staticmethod
    def _tasks_by_key(workflow_json: dict) -> dict:
        return {t["task_key"]: t for t in workflow_json["tasks"]}

    def test_depends_on_uses_parent_key_default_keys(self):
        """``task_A >> task_B`` — ``task_B.depends_on`` references ``task_A``'s key."""
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                task_a = self._build_notebook("task_a")
                task_b = self._build_notebook("task_b")
                task_a >> task_b

        tasks_by_key = self._tasks_by_key(self._launch_task(dag).create_workflow_json())
        a_key = self._expected_default_key("task_a")
        b_key = self._expected_default_key("task_b")

        assert set(tasks_by_key) == {a_key, b_key}
        assert tasks_by_key[a_key]["depends_on"] == []
        assert tasks_by_key[b_key]["depends_on"] == [{"task_key": a_key}]

    def test_depends_on_uses_parent_key_custom_parent_key(self):
        """An explicit ``databricks_task_key`` on the parent flows into ``depends_on``."""
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                task_a = self._build_notebook("task_a", databricks_task_key="custom_a")
                task_b = self._build_notebook("task_b")
                task_a >> task_b

        tasks_by_key = self._tasks_by_key(self._launch_task(dag).create_workflow_json())
        b_key = self._expected_default_key("task_b")

        assert "custom_a" in tasks_by_key
        assert tasks_by_key[b_key]["depends_on"] == [{"task_key": "custom_a"}]

    def test_depends_on_falls_back_to_hash_when_parent_key_too_long(self):
        """A >100-char explicit key is rejected; both task and ``depends_on`` use the hash."""
        too_long_key = "x" * 101
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                task_a = self._build_notebook("task_a", databricks_task_key=too_long_key)
                task_b = self._build_notebook("task_b")
                task_a >> task_b

        tasks_by_key = self._tasks_by_key(self._launch_task(dag).create_workflow_json())
        a_key = self._expected_default_key("task_a")
        b_key = self._expected_default_key("task_b")

        assert too_long_key not in tasks_by_key
        assert a_key in tasks_by_key
        assert tasks_by_key[b_key]["depends_on"] == [{"task_key": a_key}]

    def test_depends_on_diamond_dependency(self):
        """``A >> [B, C] >> D`` — D depends on both B and C; B and C each depend only on A."""
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                task_a = self._build_notebook("task_a")
                task_b = self._build_notebook("task_b")
                task_c = self._build_notebook("task_c")
                task_d = self._build_notebook("task_d")
                task_a >> [task_b, task_c] >> task_d

        tasks_by_key = self._tasks_by_key(self._launch_task(dag).create_workflow_json())
        a_key = self._expected_default_key("task_a")
        b_key = self._expected_default_key("task_b")
        c_key = self._expected_default_key("task_c")
        d_key = self._expected_default_key("task_d")

        assert tasks_by_key[a_key]["depends_on"] == []
        assert tasks_by_key[b_key]["depends_on"] == [{"task_key": a_key}]
        assert tasks_by_key[c_key]["depends_on"] == [{"task_key": a_key}]
        d_parent_keys = {entry["task_key"] for entry in tasks_by_key[d_key]["depends_on"]}
        assert d_parent_keys == {b_key, c_key}

    def test_depends_on_fan_out_dependency(self):
        """``A >> [B, C]`` — both downstreams reference A's key only."""
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                task_a = self._build_notebook("task_a")
                task_b = self._build_notebook("task_b")
                task_c = self._build_notebook("task_c")
                task_a >> [task_b, task_c]

        tasks_by_key = self._tasks_by_key(self._launch_task(dag).create_workflow_json())
        a_key = self._expected_default_key("task_a")
        b_key = self._expected_default_key("task_b")
        c_key = self._expected_default_key("task_c")

        assert tasks_by_key[a_key]["depends_on"] == []
        assert tasks_by_key[b_key]["depends_on"] == [{"task_key": a_key}]
        assert tasks_by_key[c_key]["depends_on"] == [{"task_key": a_key}]

    def test_root_tasks_have_empty_depends_on(self):
        """Root tasks' Airflow upstream is the launch task; that must never appear in ``depends_on``."""
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                root_a = self._build_notebook("root_a")
                root_b = self._build_notebook("root_b")
                self._build_notebook("downstream").set_upstream([root_a, root_b])

        launch_task = self._launch_task(dag)
        # Sanity: both roots actually have the launch task as an Airflow upstream.
        for root_task_id in (f"{self.GROUP_ID}.root_a", f"{self.GROUP_ID}.root_b"):
            assert launch_task.task_id in dag.task_dict[root_task_id].upstream_task_ids

        tasks_by_key = self._tasks_by_key(launch_task.create_workflow_json())
        root_a_key = self._expected_default_key("root_a")
        root_b_key = self._expected_default_key("root_b")

        assert tasks_by_key[root_a_key]["depends_on"] == []
        assert tasks_by_key[root_b_key]["depends_on"] == []

    def test_depends_on_filters_out_external_upstream(self):
        """An Airflow upstream outside the workflow group must not appear in ``depends_on``."""
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            external_op = EmptyOperator(task_id="external_op")
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                dbx_task = self._build_notebook("dbx_task")
            external_op >> dbx_task

        tasks_by_key = self._tasks_by_key(self._launch_task(dag).create_workflow_json())
        dbx_key = self._expected_default_key("dbx_task")

        assert tasks_by_key[dbx_key]["depends_on"] == []


class TestWorkflowDependsOnWirePayload:
    """Wire-boundary coverage: the spec sent to the Databricks Jobs API carries ``depends_on``.

    :class:`TestWorkflowDependsOn` asserts the in-process ``create_workflow_json`` payload.
    These tests assert the *wire* payload — what ``_create_or_reset_job`` actually hands to
    ``DatabricksHook.create_job`` (new job) or ``DatabricksHook.reset_job`` (existing job),
    which is what the Databricks REST API receives.
    """

    DAG_ID = "test_depends_on_wire_dag"
    GROUP_ID = "wf_group"
    CONN_ID = "databricks_conn"

    @staticmethod
    def _build_notebook(task_id: str, **kwargs) -> DatabricksNotebookOperator:
        return DatabricksNotebookOperator(
            task_id=task_id,
            notebook_path=f"/path/{task_id}",
            source="WORKSPACE",
            **kwargs,
        )

    def _expected_default_key(self, group_task_id: str) -> str:
        full_task_id = f"{self.GROUP_ID}.{group_task_id}"
        return hashlib.md5(f"{self.DAG_ID}__{full_task_id}".encode()).hexdigest()

    def _launch_task(self, dag: DAG) -> _CreateDatabricksWorkflowOperator:
        launch = dag.task_dict[f"{self.GROUP_ID}.launch"]
        assert isinstance(launch, _CreateDatabricksWorkflowOperator)
        return launch

    @staticmethod
    def _tasks_by_key(workflow_json: dict) -> dict:
        return {t["task_key"]: t for t in workflow_json["tasks"]}

    def _build_two_task_dag(self) -> DAG:
        with DAG(dag_id=self.DAG_ID, schedule=None, start_date=DEFAULT_DATE) as dag:
            with DatabricksWorkflowTaskGroup(group_id=self.GROUP_ID, databricks_conn_id=self.CONN_ID):
                task_a = self._build_notebook("task_a")
                task_b = self._build_notebook("task_b")
                task_a >> task_b
        return dag

    def _assert_parent_depends_on(self, job_spec: dict) -> None:
        tasks_by_key = self._tasks_by_key(job_spec)
        a_key = self._expected_default_key("task_a")
        b_key = self._expected_default_key("task_b")

        assert len(job_spec["tasks"]) == 2
        assert set(tasks_by_key) == {a_key, b_key}
        assert tasks_by_key[a_key]["depends_on"] == []
        assert tasks_by_key[b_key]["depends_on"] == [{"task_key": a_key}]

    def test_create_job_payload_carries_parent_depends_on(self, mock_databricks_hook):
        """No existing job → ``create_job`` receives a spec whose ``depends_on`` references the parent key."""
        launch_task = self._launch_task(self._build_two_task_dag())
        launch_task._hook.list_jobs.return_value = []
        launch_task._hook.create_job.return_value = 999

        launch_task._create_or_reset_job(context=MagicMock())

        launch_task._hook.create_job.assert_called_once()
        launch_task._hook.reset_job.assert_not_called()
        (job_spec,) = launch_task._hook.create_job.call_args.args
        self._assert_parent_depends_on(job_spec)

    def test_reset_job_payload_carries_parent_depends_on(self, mock_databricks_hook):
        """Existing job → ``reset_job`` receives a spec whose ``depends_on`` references the parent key."""
        launch_task = self._launch_task(self._build_two_task_dag())
        launch_task._hook.list_jobs.return_value = [{"job_id": 42}]

        launch_task._create_or_reset_job(context=MagicMock())

        launch_task._hook.reset_job.assert_called_once()
        launch_task._hook.create_job.assert_not_called()
        job_id, job_spec = launch_task._hook.reset_job.call_args.args
        assert job_id == 42
        self._assert_parent_depends_on(job_spec)


class TestTaskGroupExternalDependencyTransfer:
    """Verify that task-group-level ``>>`` deps transfer to the launch / leaf tasks.

    When ``>>`` is called *before* the ``with`` block, the launch task doesn't
    exist yet; ``__exit__`` must transfer ``self.upstream_task_ids`` to the
    launch task and ``self.downstream_task_ids`` to the leaf tasks.
    """

    JOB_CLUSTERS = [
        {
            "job_cluster_key": "c",
            "new_cluster": {
                "spark_version": "15.4.x-scala2.12",
                "num_workers": 0,
                "node_type_id": "i3.xlarge",
            },
        }
    ]

    def test_upstream_set_before_with_block(self):
        with DAG(dag_id="test_up_before", start_date=DEFAULT_DATE, schedule=None) as dag:
            start = EmptyOperator(task_id="start")
            tg = DatabricksWorkflowTaskGroup(
                group_id="tg", databricks_conn_id="databricks_conn", job_clusters=self.JOB_CLUSTERS
            )
            start >> tg
            with tg:
                DatabricksNotebookOperator(
                    task_id="nb", notebook_path="/t", source="WORKSPACE", job_cluster_key="c"
                )
        launch = dag.get_task("tg.launch")
        assert "start" in launch.upstream_task_ids

    def test_upstream_set_after_with_block(self):
        with DAG(dag_id="test_up_after", start_date=DEFAULT_DATE, schedule=None) as dag:
            start = EmptyOperator(task_id="start")
            tg = DatabricksWorkflowTaskGroup(
                group_id="tg", databricks_conn_id="databricks_conn", job_clusters=self.JOB_CLUSTERS
            )
            with tg:
                DatabricksNotebookOperator(
                    task_id="nb", notebook_path="/t", source="WORKSPACE", job_cluster_key="c"
                )
            start >> tg
        launch = dag.get_task("tg.launch")
        assert "start" in launch.upstream_task_ids

    def test_downstream_set_before_with_block(self):
        with DAG(dag_id="test_down_before", start_date=DEFAULT_DATE, schedule=None) as dag:
            tg = DatabricksWorkflowTaskGroup(
                group_id="tg", databricks_conn_id="databricks_conn", job_clusters=self.JOB_CLUSTERS
            )
            end = EmptyOperator(task_id="end")
            tg >> end
            with tg:
                DatabricksNotebookOperator(
                    task_id="nb", notebook_path="/t", source="WORKSPACE", job_cluster_key="c"
                )
        nb = dag.get_task("tg.nb")
        assert "end" in nb.downstream_task_ids

    def test_downstream_set_after_with_block(self):
        with DAG(dag_id="test_down_after", start_date=DEFAULT_DATE, schedule=None) as dag:
            tg = DatabricksWorkflowTaskGroup(
                group_id="tg", databricks_conn_id="databricks_conn", job_clusters=self.JOB_CLUSTERS
            )
            end = EmptyOperator(task_id="end")
            with tg:
                DatabricksNotebookOperator(
                    task_id="nb", notebook_path="/t", source="WORKSPACE", job_cluster_key="c"
                )
            tg >> end
        nb = dag.get_task("tg.nb")
        assert "end" in nb.downstream_task_ids


class CustomWorkflowTaskOperator(DatabricksTaskBaseOperator):
    """Custom operator subclassing DatabricksTaskBaseOperator."""

    template_fields = ("application_args", "spark_conf")

    def __init__(self, application_args=None, spark_conf=None, **kwargs):
        self.application_args = application_args or []
        self.spark_conf = spark_conf or {}
        super().__init__(**kwargs)

    def _get_task_base_json(self):
        return {
            "spark_jar_task": {
                "parameters": self.application_args,
                "spark_conf": self.spark_conf,
            }
        }


class TestWorkflowTemplateFields:
    """Tests for template field rendering in DatabricksWorkflowTaskGroup members."""

    def test_create_workflow_json_renders_task_operator_template_fields(self):
        """Test that DatabricksTaskOperator task_config is rendered with execution context."""
        with DAG(dag_id="test_dag_task_op", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                DatabricksTaskOperator(
                    task_id="spark_task",
                    task_config={
                        "spark_python_task": {
                            "python_file": "dbfs:/script.py",
                            "parameters": ["--date", "{{ ds }}", "--cluster", "{{ params.cluster_name }}"],
                        }
                    },
                )

        launch_op = dag.get_task("test_tg.launch")
        context = {
            "ds": "2025-06-15",
            "params": {"cluster_name": "prod-cluster"},
        }
        workflow_json = launch_op.create_workflow_json(context=context)
        tasks = workflow_json["tasks"]
        assert len(tasks) == 1
        assert tasks[0]["spark_python_task"]["parameters"] == [
            "--date",
            "2025-06-15",
            "--cluster",
            "prod-cluster",
        ]

    def test_create_workflow_json_renders_notebook_operator_template_fields(self):
        """Test that DatabricksNotebookOperator params are rendered without templating notebook_path or source."""
        with DAG(dag_id="test_dag_nb_op", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
                notebook_params={"group_param": "group_{{ ds }}"},
            ):
                DatabricksNotebookOperator(
                    task_id="notebook_task",
                    notebook_path="/notebooks/{{ literal_dir }}/etl",
                    source="WORKSPACE",
                    notebook_params={"task_param": "task_{{ params.env }}"},
                )

        launch_op = dag.get_task("test_tg.launch")
        context = {
            "ds": "2025-06-15",
            "params": {"env": "prod"},
        }
        workflow_json = launch_op.create_workflow_json(context=context)
        tasks = workflow_json["tasks"]
        assert len(tasks) == 1
        nb_task = tasks[0]["notebook_task"]
        assert nb_task["notebook_path"] == "/notebooks/{{ literal_dir }}/etl"
        assert nb_task["source"] == "WORKSPACE"
        assert nb_task["base_parameters"] == {
            "task_param": "task_prod",
            "group_param": "group_2025-06-15",
        }

    def test_create_workflow_json_renders_custom_operator_template_fields(self):
        """Test that custom DatabricksTaskBaseOperator subclasses render declared template_fields."""
        with DAG(dag_id="test_dag_custom_op", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                CustomWorkflowTaskOperator(
                    task_id="custom_task",
                    application_args=["main.jar", "--date", "{{ ds }}"],
                    spark_conf={"spark.app.name": "app_{{ ds }}"},
                )

        launch_op = dag.get_task("test_tg.launch")
        context = {"ds": "2025-06-15"}
        workflow_json = launch_op.create_workflow_json(context=context)
        tasks = workflow_json["tasks"]
        assert len(tasks) == 1
        assert tasks[0]["spark_jar_task"]["parameters"] == ["main.jar", "--date", "2025-06-15"]
        assert tasks[0]["spark_jar_task"]["spark_conf"] == {"spark.app.name": "app_2025-06-15"}

    def test_create_workflow_json_renders_templated_retry_settings(self):
        """Templated retry settings on workflow member tasks render before coercion."""
        with DAG(dag_id="test_dag_retry_templates", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                nb_task = DatabricksNotebookOperator(
                    task_id="notebook_task",
                    notebook_path="/notebooks/etl",
                    source="WORKSPACE",
                    max_retries="{{ params.max_retries }}",
                    min_retry_interval_millis="{{ params.min_retry }}",
                    retry_on_timeout="{{ params.retry_timeout }}",
                )

        launch_op = dag.get_task("test_tg.launch")
        workflow_json = launch_op.create_workflow_json(
            context={"params": {"max_retries": "2", "min_retry": "1500", "retry_timeout": "true"}}
        )
        task_payload = workflow_json["tasks"][0]
        assert task_payload["max_retries"] == 2
        assert task_payload["min_retry_interval_millis"] == 1500
        assert task_payload["retry_on_timeout"] is True
        assert nb_task.max_retries == "{{ params.max_retries }}"

    def test_create_workflow_json_preserves_databricks_references_and_raw_blocks(self):
        """Databricks dynamic value references and explicit raw blocks survive workflow rendering."""
        with DAG(dag_id="test_dag_dbx_refs", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                DatabricksTaskOperator(
                    task_id="spark_task",
                    task_config={
                        "spark_python_task": {
                            "python_file": "dbfs:/script.py",
                            "parameters": [
                                "{{ job.parameters.my_param }}",
                                "{{ tasks.prev.values.out }}",
                                "{{ task.name }}",
                                "{{ task.run_id }}",
                                "{{ job.run_id }}",
                                "{{ workspace.id }}",
                                "{{ (job.start_time - 1.day).iso_date }}",
                                "{% raw %}{{ job.parameters.escaped }}{% endraw %}",
                                "{{ params.my_param }}",
                                "{{ task.task_id }}",
                            ],
                        }
                    },
                )
                DatabricksNotebookOperator(
                    task_id="notebook_task",
                    notebook_path="/notebooks/etl",
                    source="WORKSPACE",
                    notebook_params={
                        "dbx": "{{ job.parameters.nb_param }}",
                        "raw": "{% raw %}{{ tasks.a.values.b }}{% endraw %}",
                        "af": "{{ ds }}",
                    },
                )

        launch_op = dag.get_task("test_tg.launch")
        workflow_json = launch_op.create_workflow_json(
            context={
                "ds": "2025-06-15",
                "params": {"my_param": "run-1"},
                "task": launch_op,
            }
        )
        tasks = {t["task_key"]: t for t in workflow_json["tasks"]}
        spark_key = dag.get_task("test_tg.spark_task").databricks_task_key
        nb_key = dag.get_task("test_tg.notebook_task").databricks_task_key

        assert tasks[spark_key]["spark_python_task"]["parameters"] == [
            "{{ job.parameters.my_param }}",
            "{{ tasks.prev.values.out }}",
            "{{ task.name }}",
            "{{ task.run_id }}",
            "{{ job.run_id }}",
            "{{ workspace.id }}",
            "{{ (job.start_time - 1.day).iso_date }}",
            "{{ job.parameters.escaped }}",
            "run-1",
            "test_tg.launch",
        ]
        assert tasks[nb_key]["notebook_task"]["base_parameters"] == {
            "dbx": "{{ job.parameters.nb_param }}",
            "raw": "{{ tasks.a.values.b }}",
            "af": "2025-06-15",
        }

    def test_create_workflow_json_escapes_legacy_run_id_with_warning(self, caplog):
        """Legacy ``{{run_id}}`` without spaces escapes to Databricks; spaced ``{{ run_id }}`` renders as Airflow."""
        with DAG(dag_id="test_dag_legacy_run_id", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                DatabricksTaskOperator(
                    task_id="spark_task",
                    task_config={
                        "spark_python_task": {
                            "python_file": "dbfs:/script.py",
                            "parameters": ["{{ run_id }}", "{{run_id}}", "{{ dag_run.run_id }}"],
                        }
                    },
                )
                DatabricksNotebookOperator(
                    task_id="notebook_task",
                    notebook_path="/notebooks/etl",
                    source="WORKSPACE",
                    notebook_params={
                        "r": "{{run_id}}",
                        "r_spaced": "{{ run_id }}",
                        "explicit_raw": "{% raw %}{{run_id}}{% endraw %}",
                        "explicit_raw_spaced": "{% raw %}{{ run_id }}{% endraw %}",
                    },
                )

        launch_op = dag.get_task("test_tg.launch")
        dag_run = MagicMock(run_id="manual__2025-06-15")
        with caplog.at_level("WARNING"):
            workflow_json = launch_op.create_workflow_json(
                context={"run_id": "manual__2025-06-15", "dag_run": dag_run}
            )

        tasks = {t["task_key"]: t for t in workflow_json["tasks"]}
        spark_key = dag.get_task("test_tg.spark_task").databricks_task_key
        nb_key = dag.get_task("test_tg.notebook_task").databricks_task_key

        assert tasks[spark_key]["spark_python_task"]["parameters"] == [
            "manual__2025-06-15",
            "{{run_id}}",
            "manual__2025-06-15",
        ]
        assert tasks[nb_key]["notebook_task"]["base_parameters"] == {
            "r": "{{run_id}}",
            "r_spaced": "manual__2025-06-15",
            "explicit_raw": "{{run_id}}",
            "explicit_raw_spaced": "{{ run_id }}",
        }
        assert "{{run_id}}" in caplog.text
        assert "{{ task.run_id }}" in caplog.text
        assert "{{ dag_run.run_id }}" in caplog.text

    def test_create_workflow_json_without_context_preserves_unrendered_templates(self):
        """Test that create_workflow_json without context leaves raw templates intact."""
        with DAG(dag_id="test_dag_no_ctx", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                DatabricksTaskOperator(
                    task_id="spark_task",
                    task_config={
                        "spark_python_task": {
                            "python_file": "dbfs:/script.py",
                            "parameters": ["--date", "{{ ds }}"],
                        }
                    },
                )

        launch_op = dag.get_task("test_tg.launch")
        workflow_json = launch_op.create_workflow_json(context=None)
        tasks = workflow_json["tasks"]
        assert tasks[0]["spark_python_task"]["parameters"] == ["--date", "{{ ds }}"]

    def test_create_workflow_json_does_not_mutate_member_task_attributes_across_runs(self):
        """Test that multiple workflow JSON generations with different contexts do not mutate operator state."""
        with DAG(dag_id="test_dag_mutation_guard", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
                notebook_params={"group_param": "group_{{ ds }}"},
                notebook_packages=[{"pypi": {"package": "numpy"}}],
            ):
                spark_task = DatabricksTaskOperator(
                    task_id="spark_task",
                    task_config={
                        "spark_python_task": {
                            "python_file": "dbfs:/script.py",
                            "parameters": ["--date", "{{ ds }}"],
                        }
                    },
                )
                nb_task = DatabricksNotebookOperator(
                    task_id="notebook_task",
                    notebook_path="/notebooks/etl",
                    source="WORKSPACE",
                    notebook_params={"task_param": "task_{{ ds }}"},
                    notebook_packages=[{"pypi": {"package": "pandas"}}],
                )

        launch_op = dag.get_task("test_tg.launch")

        wf1 = launch_op.create_workflow_json(context={"ds": "2025-06-15"})
        tasks1 = {t["task_key"]: t for t in wf1["tasks"]}
        assert tasks1[spark_task.databricks_task_key]["spark_python_task"]["parameters"] == [
            "--date",
            "2025-06-15",
        ]
        assert tasks1[nb_task.databricks_task_key]["notebook_task"]["base_parameters"] == {
            "task_param": "task_2025-06-15",
            "group_param": "group_2025-06-15",
        }

        wf2 = launch_op.create_workflow_json(context={"ds": "2025-06-16"})
        tasks2 = {t["task_key"]: t for t in wf2["tasks"]}
        assert tasks2[spark_task.databricks_task_key]["spark_python_task"]["parameters"] == [
            "--date",
            "2025-06-16",
        ]
        assert tasks2[nb_task.databricks_task_key]["notebook_task"]["base_parameters"] == {
            "task_param": "task_2025-06-16",
            "group_param": "group_2025-06-16",
        }

        assert spark_task.task_config == {
            "spark_python_task": {
                "python_file": "dbfs:/script.py",
                "parameters": ["--date", "{{ ds }}"],
            }
        }
        assert nb_task.notebook_params == {"task_param": "task_{{ ds }}"}
        assert nb_task.notebook_packages == [{"pypi": {"package": "pandas"}}]

        spark_init_kwargs = getattr(spark_task, "_BaseOperator__init_kwargs", None)
        if spark_init_kwargs is not None:
            assert spark_init_kwargs["task_config"] == {
                "spark_python_task": {
                    "python_file": "dbfs:/script.py",
                    "parameters": ["--date", "{{ ds }}"],
                }
            }
        nb_init_kwargs = getattr(nb_task, "_BaseOperator__init_kwargs", None)
        if nb_init_kwargs is not None:
            assert nb_init_kwargs["notebook_params"] == {"task_param": "task_{{ ds }}"}

        assert isinstance(spark_task.workflow_run_metadata, XComArg)
        assert spark_task.workflow_run_metadata == launch_op.output
        assert isinstance(nb_task.workflow_run_metadata, XComArg)
        assert nb_task.workflow_run_metadata == launch_op.output

    def test_create_workflow_json_preserves_unresolved_workflow_run_metadata(self):
        """Test that workflow_run_metadata remains an unresolved XComArg and is not rendered prematurely."""
        with DAG(dag_id="test_dag_metadata_guard", start_date=DEFAULT_DATE, schedule=None) as dag:
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                task = DatabricksTaskOperator(
                    task_id="spark_task",
                    task_config={
                        "spark_python_task": {
                            "python_file": "dbfs:/script.py",
                            "parameters": ["--date", "{{ ds }}"],
                        }
                    },
                )

        launch_op = dag.get_task("test_tg.launch")

        assert isinstance(task.workflow_run_metadata, XComArg)
        assert task.workflow_run_metadata == launch_op.output

        workflow_json = launch_op.create_workflow_json(context={"ds": "2025-06-15"})
        assert workflow_json["tasks"][0]["spark_python_task"]["parameters"] == ["--date", "2025-06-15"]

        assert isinstance(task.workflow_run_metadata, XComArg)
        assert task.workflow_run_metadata == launch_op.output

    def test_workflow_external_xcom_arg_wires_launch_upstream_and_resolves(self):
        """External XComArg in a member field makes launch wait for the producer and resolves it."""
        with DAG(dag_id="test_dag_xcom_external", start_date=DEFAULT_DATE, schedule=None) as dag:
            producer = EmptyOperator(task_id="producer")
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                nb_task = DatabricksNotebookOperator(
                    task_id="notebook_task",
                    notebook_path="/notebooks/etl",
                    source="WORKSPACE",
                    notebook_params={"x": producer.output},
                )

        launch_op = dag.get_task("test_tg.launch")
        assert "producer" in launch_op.upstream_task_ids

        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = "from_producer"
        mock_ti.task = launch_op

        workflow_json = launch_op.create_workflow_json(
            context={"ti": mock_ti, "task": launch_op, "expanded_ti_count": None}
        )
        assert workflow_json["tasks"][0]["notebook_task"]["base_parameters"] == {"x": "from_producer"}
        assert isinstance(nb_task.notebook_params["x"], XComArg)

    def test_workflow_intra_group_xcom_arg_rejected_at_parse_time(self):
        """Intra-workflow XComArg in a member field is rejected rather than creating a cycle or None."""

        def _build_dag():
            with DAG(dag_id="test_dag_xcom_internal", start_date=DEFAULT_DATE, schedule=None):
                with DatabricksWorkflowTaskGroup(
                    group_id="test_tg",
                    databricks_conn_id="databricks_conn",
                ):
                    t1 = DatabricksNotebookOperator(
                        task_id="nb1",
                        notebook_path="/notebooks/nb1",
                        source="WORKSPACE",
                    )
                    DatabricksNotebookOperator(
                        task_id="nb2",
                        notebook_path="/notebooks/nb2",
                        source="WORKSPACE",
                        notebook_params={"x": t1.output},
                    )

        with pytest.raises(
            DatabricksOperatorPayloadError, match="cannot reference XComArg from workflow task"
        ):
            _build_dag()

    def test_workflow_unwired_xcom_arg_rejected_at_render_time(self):
        """An XComArg attached after TaskGroup exit (not upstream of launch) fails loudly."""
        with DAG(dag_id="test_dag_xcom_unwired", start_date=DEFAULT_DATE, schedule=None) as dag:
            producer = EmptyOperator(task_id="producer")
            with DatabricksWorkflowTaskGroup(
                group_id="test_tg",
                databricks_conn_id="databricks_conn",
            ):
                nb_task = DatabricksNotebookOperator(
                    task_id="notebook_task",
                    notebook_path="/notebooks/etl",
                    source="WORKSPACE",
                )

        nb_task.notebook_params = {"x": producer.output}
        launch_op = dag.get_task("test_tg.launch")
        assert "producer" not in launch_op.upstream_task_ids

        with pytest.raises(DatabricksOperatorPayloadError, match="is not downstream of"):
            launch_op.create_workflow_json(context={"ti": MagicMock(), "task": launch_op})
