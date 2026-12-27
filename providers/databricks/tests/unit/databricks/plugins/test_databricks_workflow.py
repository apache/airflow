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
import logging
from unittest.mock import MagicMock, Mock, PropertyMock, patch, sentinel

import pytest
from sqlalchemy.orm import Session

pytest.importorskip("airflow.providers.fab")

from flask import url_for

from airflow.models.connection import Connection
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstanceKey
from airflow.providers.common.compat.sdk import AirflowException, AirflowPlugin, BaseOperator, TaskGroup
from airflow.providers.databricks.hooks.databricks import DatabricksHook
from airflow.providers.databricks.operators.databricks_workflow import WorkflowRunMetadata
from airflow.providers.databricks.plugins.databricks_workflow import (
    REPAIR_URL_PREFIX,
    DatabricksWorkflowPlugin,
    RepairConnectionNotSupportedError,
    WorkflowJobRepairAllFailedLink,
    WorkflowJobRepairSingleTaskLink,
    WorkflowJobRunLink,
    _build_repair_url,
    _get_launch_task_key,
    _repair_task,
    get_databricks_task_ids,
    get_launch_task_id,
    store_databricks_job_run_link,
)

from tests_common import RUNNING_TESTS_AGAINST_AIRFLOW_PACKAGES
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_1_1_PLUS

if not AIRFLOW_V_3_0_PLUS:
    from airflow.providers.databricks.plugins.databricks_workflow import (
        RepairDatabricksTasks,
    )

DAG_ID = "test_dag"
TASK_ID = "test_task"
RUN_ID = "test_run_1"
TASK_INSTANCE_KEY = TaskInstanceKey(dag_id=DAG_ID, task_id=TASK_ID, run_id=RUN_ID, try_number=1)
DATABRICKS_CONN_ID = "databricks_default"
DATABRICKS_RUN_ID = 12345
GROUP_ID = "test_group"
WORKER_ONLY_CONNECTIONS = [
    pytest.param(name, conn_args, id=f"{name}-{next(iter(conn_args))}")
    for name, conn_args in [
        ("federated_token_provider", {"extra": {"federated_token_provider": "x"}}),
        ("k8s_projected_volume_token_path", {"extra": {"k8s_projected_volume_token_path": "x"}}),
        ("k8s_token_path", {"extra": {"k8s_token_path": "x"}}),
        ("k8s_namespace_path", {"extra": {"k8s_namespace_path": "x"}}),
        ("use_azure_managed_identity", {"extra": {"use_azure_managed_identity": True}}),
        ("use_default_azure_credential", {"extra": {"use_default_azure_credential": True}}),
        ("federated_k8s", {"extra": {"federated_k8s": True}}),
        ("federated_k8s", {"login": "federated_k8s"}),
        ("federated_aws", {"extra": {"federated_aws": True}}),
        ("federated_aws", {"login": "federated_aws"}),
    ]
]
LOG = MagicMock()
TASK_MAP = {
    "task1": MagicMock(dag_id=DAG_ID, task_id="task1", databricks_task_key="task_key1"),
    "task2": MagicMock(dag_id=DAG_ID, task_id="task2", databricks_task_key="task_key2"),
}

logger = logging.getLogger(__name__)


def test_get_databricks_task_ids():
    result = get_databricks_task_ids(GROUP_ID, TASK_MAP, LOG)

    expected_ids = ["task_key1", "task_key2"]
    assert result == expected_ids


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
def test_get_dagrun_airflow2():
    from airflow.providers.databricks.plugins.databricks_workflow import _get_dagrun

    session = MagicMock()
    dag = MagicMock(dag_id=DAG_ID)
    session.scalars.return_value.one.return_value = DagRun()

    result = _get_dagrun(dag, RUN_ID, session=session)

    assert isinstance(result, DagRun)


@patch("airflow.providers.databricks.plugins.databricks_workflow.DatabricksHook")
def test_repair_task(mock_databricks_hook):
    mock_hook_instance = mock_databricks_hook.return_value
    mock_hook_instance.databricks_conn = Connection(conn_id=DATABRICKS_CONN_ID)
    mock_hook_instance.get_latest_repair_id.return_value = 100
    mock_hook_instance.repair_run.return_value = 200

    tasks_to_repair = ["task1", "task2"]
    result = _repair_task(DATABRICKS_CONN_ID, DATABRICKS_RUN_ID, tasks_to_repair, LOG)

    assert result == 200
    mock_hook_instance.get_latest_repair_id.assert_called_once_with(DATABRICKS_RUN_ID)
    mock_hook_instance.repair_run.assert_called_once()
    # downstream dependents must also be rerun so upstream-failed tasks resume
    assert mock_hook_instance.repair_run.call_args[0][0]["rerun_dependent_tasks"] is True


@pytest.mark.parametrize(("name", "conn_args"), WORKER_ONLY_CONNECTIONS)
def test_repair_task_rejects_worker_only_connection(name, conn_args):
    connection = Connection(conn_id="c", conn_type="databricks", **conn_args)
    with (
        patch.object(DatabricksHook, "get_connection", _mocked_get_connection(connection)),
        patch.object(
            DatabricksHook, "_do_api_call", side_effect=RuntimeError("unexpected call"), autospec=True
        ) as mock_api_call,
        pytest.raises(RepairConnectionNotSupportedError, match=name),
    ):
        _repair_task("c", DATABRICKS_RUN_ID, ["task1"], LOG)
    mock_api_call.assert_not_called()


@patch("airflow.providers.databricks.plugins.databricks_workflow.DatabricksHook")
def test_repair_task_with_params(mock_databricks_hook):
    mock_hook_instance = mock_databricks_hook.return_value
    mock_hook_instance.databricks_conn = Connection(conn_id=DATABRICKS_CONN_ID)
    mock_hook_instance.get_latest_repair_id.return_value = 100
    mock_hook_instance.repair_run.return_value = 200
    mock_hook_instance.get_run.return_value = {
        "overriding_parameters": {
            "key1": "value1",
            "key2": "value2",
        },
    }

    tasks_to_repair = ["task1", "task2"]
    result = _repair_task(DATABRICKS_CONN_ID, DATABRICKS_RUN_ID, tasks_to_repair, LOG)

    expected_payload = {
        "run_id": DATABRICKS_RUN_ID,
        "rerun_tasks": tasks_to_repair,
        "latest_repair_id": 100,
        "rerun_dependent_tasks": True,
        "overriding_parameters": {
            "key1": "value1",
            "key2": "value2",
        },
    }
    assert result == 200
    mock_hook_instance.get_latest_repair_id.assert_called_once_with(DATABRICKS_RUN_ID)
    mock_hook_instance.get_run.assert_called_once_with(DATABRICKS_RUN_ID)
    mock_hook_instance.repair_run.assert_called_once_with(expected_payload)


def test_get_launch_task_id_no_launch_task():
    task_group = MagicMock(get_child_by_label=MagicMock(side_effect=KeyError))
    task_group.parent_group = None

    with pytest.raises(AirflowException):
        get_launch_task_id(task_group)


def test_get_launch_task_key():
    result = _get_launch_task_key(TASK_INSTANCE_KEY, "launch_task")

    assert isinstance(result, TaskInstanceKey)
    assert result.dag_id == TASK_INSTANCE_KEY.dag_id
    assert result.task_id == "launch_task"
    assert result.run_id == TASK_INSTANCE_KEY.run_id


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
@pytest.mark.db_test
def test_get_task_instance_airflow2():
    from airflow.providers.databricks.plugins.databricks_workflow import get_task_instance
    from airflow.www.app import create_app

    app = create_app(testing=True)
    app.config["SERVER_NAME"] = "localhost"

    with app.app_context():
        operator = Mock()
        operator.dag.dag_id = "dag_id"
        operator.task_id = "task_id"
        dttm = "2022-01-01T00:00:00Z"
        session = Mock()
        dag_run = Mock()
        session.scalars().one_or_none.return_value = dag_run

        with patch(
            "airflow.providers.databricks.plugins.databricks_workflow.DagRun.find", return_value=[dag_run]
        ):
            result = get_task_instance(operator, dttm, session=session)
            assert result == dag_run


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
@pytest.mark.db_test
def test_get_return_url_dag_id_run_id_airflow2():
    from airflow.www.app import create_app

    dag_id = "example_dag"
    run_id = "example_run"

    app = create_app(testing=True)
    app.config["SERVER_NAME"] = "localhost"
    with app.app_context():
        expected_url = url_for("Airflow.grid", dag_id=dag_id, dag_run_id=run_id)
        actual_url = RepairDatabricksTasks._get_return_url(dag_id, run_id)
    assert actual_url == expected_url, f"Expected {expected_url}, got {actual_url}"


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
@pytest.mark.db_test
def test_workflow_job_run_link_airflow2():
    from airflow.www.app import create_app

    app = create_app(testing=True)
    app.config["SERVER_NAME"] = "localhost"

    with app.app_context():
        link = WorkflowJobRunLink()
        operator = Mock()
        ti_key = Mock()
        ti_key.dag_id = "dag_id"
        ti_key.task_id = "task_id"
        ti_key.run_id = "run_id"
        ti_key.try_number = 1

        with (
            patch(
                "airflow.providers.databricks.plugins.databricks_workflow.get_task_instance"
            ) as mock_get_task_instance,
            patch(
                "airflow.providers.databricks.plugins.databricks_workflow.get_xcom_result"
            ) as mock_get_xcom_result,
            patch("airflow.providers.databricks.plugins.databricks_workflow._get_dag") as mock_get_dag,
        ):
            mock_connection = Mock()
            mock_connection.extra_dejson = {"host": "mockhost"}

            with patch(
                "airflow.providers.databricks.hooks.databricks.DatabricksHook.get_connection",
                return_value=mock_connection,
            ):
                mock_get_task_instance.return_value = Mock(key=ti_key)
                mock_get_xcom_result.return_value = Mock(conn_id="conn_id", run_id=1, job_id=1)
                mock_get_dag.return_value.get_task = Mock(return_value=Mock(task_id="task_id"))

                result = link.get_link(operator, ti_key=ti_key)
                assert "https://mockhost/#job/1/run/1" in result


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
@pytest.mark.skipif(
    RUNNING_TESTS_AGAINST_AIRFLOW_PACKAGES, reason="Web plugin test doesn't work when not against sources"
)
@pytest.mark.db_test
def test_workflow_job_repair_single_failed_link_airflow2():
    from airflow.www.app import create_app

    app = create_app(testing=True)
    app.config["SERVER_NAME"] = "localhost"
    with app.app_context():
        link = WorkflowJobRepairSingleTaskLink()
        operator = Mock()
        operator.task_group = Mock()
        operator.task_group.group_id = "group_id"
        operator.task_group.get_child_by_label = Mock()
        ti_key = Mock()
        ti_key.dag_id = "dag_id"
        ti_key.task_id = "task_id"
        ti_key.run_id = "run_id"
        ti_key.try_number = 1

        with (
            patch(
                "airflow.providers.databricks.plugins.databricks_workflow.get_task_instance"
            ) as mock_get_task_instance,
            patch(
                "airflow.providers.databricks.plugins.databricks_workflow.get_xcom_result"
            ) as mock_get_xcom_result,
            patch("airflow.providers.databricks.plugins.databricks_workflow.DagBag.get_dag") as mock_get_dag,
        ):
            mock_get_task_instance.return_value = Mock(key=ti_key)
            mock_get_xcom_result.return_value = Mock(conn_id="conn_id", run_id=1)
            mock_get_dag.return_value.get_task = Mock(return_value=Mock(task_id="task_id"))

            result = link.get_link(operator, ti_key=ti_key)
            assert result.startswith("http://localhost/repair_databricks_job")


@pytest.fixture
def plugin():
    return DatabricksWorkflowPlugin()


def test_plugin_is_airflow_plugin(plugin):
    assert isinstance(plugin, AirflowPlugin)


def test_operator_extra_links(plugin):
    for link in plugin.operator_extra_links:
        assert hasattr(link, "get_link")


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
def test_appbuilder_views_airflow2(plugin):
    assert plugin.appbuilder_views is not None
    assert len(plugin.appbuilder_views) == 1

    repair_view = plugin.appbuilder_views[0]["view"]
    assert isinstance(repair_view, RepairDatabricksTasks)
    assert repair_view.default_view == "repair"


def _mocked_get_connection(connection):
    return Mock(spec=DatabricksHook.get_connection, return_value=connection)


def _patched_create_session(dag_run, run_task_ids=("grp.nb",)):
    """Return a ``create_session`` replacement whose session yields ``dag_run`` and the run's tasks.

    The POST handler fetches the DagRun via ``session.scalars(...).one_or_none()`` (building the
    redirect from its persisted identifiers) and the run's TaskInstance ``task_id`` values by
    iterating ``session.scalars(...)``.
    """
    from contextlib import contextmanager

    @contextmanager
    def _factory(*args, **kwargs):
        session = MagicMock(spec=Session)
        session.scalars.return_value.one_or_none.return_value = dag_run
        session.scalars.return_value.__iter__.side_effect = lambda: iter(run_task_ids)
        yield session

    return _factory


@pytest.mark.skipif(not AIRFLOW_V_3_1_1_PLUS, reason="Airflow-3 repair backend requires 3.1.1+")
class TestDatabricksWorkflowPluginAirflow3:
    """Test Databricks Workflow Plugin functionality specific to Airflow 3.1+."""

    def test_plugin_operator_extra_links_include_repair(self):
        """All three extra links (incl. repair) are registered in Airflow 3.x."""
        plugin = DatabricksWorkflowPlugin()

        link_types = {type(link).__name__ for link in plugin.operator_extra_links}
        assert link_types == {
            "WorkflowJobRunLink",
            "WorkflowJobRepairAllFailedLink",
            "WorkflowJobRepairSingleTaskLink",
        }

    def test_plugin_registers_fastapi_repair_app(self):
        """Repair is served by a FastAPI app (not Flask-AppBuilder) in Airflow 3.1+."""
        plugin = DatabricksWorkflowPlugin()

        assert not getattr(plugin, "appbuilder_views", [])
        assert len(plugin.fastapi_apps) == 1
        app = plugin.fastapi_apps[0]
        assert app["url_prefix"] == REPAIR_URL_PREFIX
        assert app["app"] is not None

    def test_build_repair_url_single_task(self):
        """The URL carries only Airflow identifiers — never the Databricks conn/run/task keys."""
        url = _build_repair_url("my_dag", "run 1", "grp.launch", task_id="grp.nb")
        assert url.startswith(f"{REPAIR_URL_PREFIX}/my_dag/run%201")
        assert "://" not in url
        assert "launch_task_id=grp.launch" in url
        assert "task_id=grp.nb" in url
        assert "repair_all" not in url
        assert "databricks_conn_id" not in url
        assert "databricks_run_id" not in url

    def test_build_repair_url_repair_all(self):
        url = _build_repair_url("my_dag", "run1", "grp.launch", repair_all=True)
        assert url.startswith(f"{REPAIR_URL_PREFIX}/my_dag/run1")
        assert "://" not in url
        assert "repair_all=true" in url
        assert "launch_task_id=grp.launch" in url
        assert "&task_id=" not in url

    def test_build_repair_url_uses_base_url_path_only(self):
        from tests_common.test_utils.config import conf_vars

        with conf_vars({("api", "base_url"): "https://host.example/airflow"}):
            url = _build_repair_url("my_dag", "run1", "grp.launch", repair_all=True)
        assert url.startswith("/airflow/databricks/workflow/repair/")
        assert "https://" not in url
        assert "host.example" not in url

    def test_repair_all_link_points_at_own_launch_task(self):
        ti_key = TaskInstanceKey(dag_id="my_dag", task_id="grp.launch", run_id="run 1", try_number=1)
        url = WorkflowJobRepairAllFailedLink().get_link(Mock(spec=BaseOperator), ti_key=ti_key)
        assert url.startswith(f"{REPAIR_URL_PREFIX}/my_dag/run%201?")
        assert "repair_all=true" in url
        assert "launch_task_id=grp.launch" in url

    def test_single_task_link_points_at_group_launch_task(self):
        operator = Mock(spec=BaseOperator)
        operator.task_group = Mock(spec=TaskGroup)
        operator.task_group.get_child_by_label.return_value = Mock(spec=BaseOperator, task_id="grp.launch")
        ti_key = TaskInstanceKey(dag_id="my_dag", task_id="grp.nb", run_id="run1", try_number=1)
        url = WorkflowJobRepairSingleTaskLink().get_link(operator, ti_key=ti_key)
        operator.task_group.get_child_by_label.assert_called_once_with("launch")
        assert url.startswith(f"{REPAIR_URL_PREFIX}/my_dag/run1?")
        assert "launch_task_id=grp.launch" in url
        assert "task_id=grp.nb" in url
        assert "repair_all" not in url

    @pytest.mark.parametrize("link", [WorkflowJobRepairAllFailedLink(), WorkflowJobRepairSingleTaskLink()])
    def test_repair_link_empty_without_ti_key(self, link):
        assert link.get_link(Mock(spec=BaseOperator), ti_key=None) == ""

    def test_get_confirmation_page_does_not_mutate(self):
        """GET renders a read-only confirmation form and never repairs or clears."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        try:
            with (
                patch.object(m, "_repair_task", autospec=True) as mock_repair,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True) as mock_clear,
            ):
                client = TestClient(m.repair_app)
                resp = client.get(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "repair_all": "true"},
                    follow_redirects=False,
                )
            assert resp.status_code == 200
            assert "<form" in resp.text
            assert 'method="post"' in resp.text
            # The repair needs an explicit submit: no script can post the form on its own.
            assert "<script" not in resp.text
            assert 'class="cancel" href="/dags/my_dag/runs/run1"' in resp.text
            mock_repair.assert_not_called()
            mock_clear.assert_not_called()
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_confirmation_page_escapes_identifiers(self):
        """Untrusted path/query identifiers are HTML-escaped on the confirmation page."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        try:
            client = TestClient(m.repair_app)
            resp = client.get(
                "/my_dag/run1",
                params={"launch_task_id": "grp.launch", "task_id": "<script>x</script>"},
                follow_redirects=False,
            )
            assert resp.status_code == 200
            assert "<script>x</script>" not in resp.text
            assert "&lt;script&gt;" in resp.text
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_post_repairs_clears_and_redirects(self):
        """POST resolves failed tasks from live Databricks state, repairs, clears, and redirects."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag = sentinel.dag
        # The task uses an EXPLICIT databricks_task_key that does not survive serialization; the
        # endpoint must recover it from the launch task's trusted task_key_map, not reconstruct md5.
        metadata = WorkflowRunMetadata(
            conn_id="c", job_id=1, run_id=999, task_key_map={"grp.nb": "EXPLICIT_KEY"}
        )
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        try:
            with (
                patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=dag, autospec=True),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(m, "_read_launch_metadata", return_value=metadata, autospec=True),
                patch.object(m, "DatabricksHook", autospec=True) as mock_hook,
                patch.object(m, "_repair_task", autospec=True) as mock_repair,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True) as mock_clear,
            ):
                mock_hook.return_value.databricks_conn = Connection(conn_id="c")
                mock_hook.return_value.get_run_failed_task_keys.return_value = ["EXPLICIT_KEY"]
                client = TestClient(m.repair_app)
                resp = client.post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "repair_all": "true"},
                    follow_redirects=False,
                )
            assert resp.status_code == 303
            # Redirect target is built from the DagRun's own persisted identifiers, not the request.
            assert resp.headers["location"] == "/dags/my_dag/runs/run1"
            assert mock_repair.call_args.kwargs["tasks_to_repair"] == ["EXPLICIT_KEY"]
            assert mock_repair.call_args.kwargs["databricks_run_id"] == 999
            # The explicit key resolved back to the Airflow task_id for clearing.
            assert mock_clear.call_args.args[2] == ["grp.nb"]
            mock_clear.assert_called_once()
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_post_returns_502_on_databricks_error_without_leaking_detail(self):
        """A Databricks/hook failure surfaces as a clean 502 that does not echo the exception."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag = sentinel.dag
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        try:
            with (
                patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=dag, autospec=True),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(
                    m,
                    "_read_launch_metadata",
                    return_value=WorkflowRunMetadata(conn_id="c", job_id=1, run_id=1),
                    autospec=True,
                ),
                patch.object(m, "DatabricksHook", autospec=True) as mock_hook,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True) as mock_clear,
            ):
                mock_hook.return_value.databricks_conn = Connection(conn_id="c")
                mock_hook.return_value.get_run_failed_task_keys.side_effect = Exception("secret token abc")
                client = TestClient(m.repair_app, raise_server_exceptions=False)
                resp = client.post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "repair_all": "true"},
                    follow_redirects=False,
                )
            assert resp.status_code == 502
            assert "secret token abc" not in resp.text
            mock_clear.assert_not_called()
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_post_single_task_uses_explicit_key_from_map(self):
        """Single-task repair resolves the task's real Databricks key from the launch task_key_map."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag = sentinel.dag
        metadata = WorkflowRunMetadata(
            conn_id="c", job_id=1, run_id=42, task_key_map={"grp.nb": "EXPLICIT_KEY"}
        )
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        try:
            with (
                patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=dag, autospec=True),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(m, "_read_launch_metadata", return_value=metadata, autospec=True),
                patch.object(m, "_get_repair_hook", autospec=True),
                patch.object(m, "_repair_task", autospec=True) as mock_repair,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True),
            ):
                client = TestClient(m.repair_app)
                resp = client.post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "task_id": "grp.nb"},
                    follow_redirects=False,
                )
            assert resp.status_code == 303
            # Repairs the explicit key from the map, not a reconstructed md5 hash.
            assert mock_repair.call_args.kwargs["tasks_to_repair"] == ["EXPLICIT_KEY"]
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_post_single_task_falls_back_to_md5_for_legacy_runs(self):
        """A run launched before task_key_map existed (empty map) falls back to md5(dag_id__task_id)."""
        import hashlib

        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag = sentinel.dag
        metadata = WorkflowRunMetadata(conn_id="c", job_id=1, run_id=42, task_key_map={})
        expected = hashlib.md5(b"my_dag__grp.nb").hexdigest()
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        try:
            with (
                patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=dag, autospec=True),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(m, "_read_launch_metadata", return_value=metadata, autospec=True),
                patch.object(m, "_get_repair_hook", autospec=True),
                patch.object(m, "_repair_task", autospec=True) as mock_repair,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True),
            ):
                client = TestClient(m.repair_app)
                resp = client.post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "task_id": "grp.nb"},
                    follow_redirects=False,
                )
            assert resp.status_code == 303
            assert mock_repair.call_args.kwargs["tasks_to_repair"] == [expected]
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_post_single_task_404_when_task_not_in_run(self):
        """The target task is checked against the run's TaskInstance rows, before touching Databricks."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        try:
            with (
                patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", autospec=True) as mock_get_dag,
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(
                    m,
                    "_read_launch_metadata",
                    return_value=WorkflowRunMetadata(conn_id="c", job_id=1, run_id=1),
                    autospec=True,
                ),
                patch.object(m, "_repair_task", autospec=True) as mock_repair,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True) as mock_clear,
            ):
                client = TestClient(m.repair_app)
                resp = client.post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "task_id": "grp.other"},
                    follow_redirects=False,
                )
            assert resp.status_code == 404
            mock_get_dag.assert_not_called()
            mock_repair.assert_not_called()
            mock_clear.assert_not_called()
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_store_databricks_job_run_link_function_works(self):
        """Test that store_databricks_job_run_link works correctly in Airflow 3.x."""
        ti_mock = Mock()
        ti_mock.xcom_push = Mock()

        context = {
            "ti": ti_mock,
            "dag": Mock(dag_id="test_dag"),
            "dag_run": Mock(run_id="test_run"),
            "task": Mock(task_id="test_task"),
        }

        metadata = Mock(conn_id="databricks_default", job_id=12345, run_id=67890)

        with patch("airflow.providers.databricks.plugins.databricks_workflow.DatabricksHook") as mock_hook:
            mock_hook_instance = Mock()
            mock_hook_instance.host = "test-databricks-host"
            mock_hook.return_value = mock_hook_instance

            store_databricks_job_run_link(context, metadata, logger)

            ti_mock.xcom_push.assert_called_once()

            call_args = ti_mock.xcom_push.call_args
            assert call_args[1]["key"] == "databricks_job_run_link"
            assert "test-databricks-host" in call_args[1]["value"]
            assert "12345" in call_args[1]["value"]
            assert "67890" in call_args[1]["value"]
            assert ti_mock.xcom_push.call_count == 1

    def test_workflow_job_run_link_uses_xcom(self):
        """Test that WorkflowJobRunLink.get_link uses XCom in Airflow 3.x."""
        link = WorkflowJobRunLink()
        operator = Mock()
        ti_key = TaskInstanceKey(dag_id="test_dag", task_id="test_task", run_id="test_run", try_number=1)

        expected_link = "https://test-host/#job/123/run/456"

        with patch("airflow.providers.databricks.plugins.databricks_workflow.XCom") as mock_xcom:
            mock_xcom.get_value.return_value = expected_link

            result = link.get_link(operator, ti_key=ti_key)

            mock_xcom.get_value.assert_called_once_with(ti_key=ti_key, key="databricks_job_run_link")

            assert result == expected_link

    def test_store_databricks_job_run_link_exception_handling(self):
        """Test that exceptions are properly handled in store_databricks_job_run_link."""
        ti_mock = Mock()
        ti_mock.xcom_push = Mock()

        context = {
            "ti": ti_mock,
            "dag": Mock(dag_id="test_dag"),
            "dag_run": Mock(run_id="test_run"),
            "task": Mock(task_id="test_task"),
        }

        metadata = Mock(conn_id="databricks_default", job_id=12345, run_id=67890)

        with patch("airflow.providers.databricks.plugins.databricks_workflow.DatabricksHook") as mock_hook:
            mock_hook_instance = Mock()
            type(mock_hook_instance).host = PropertyMock(side_effect=Exception("Connection failed"))
            mock_hook.return_value = mock_hook_instance

            store_databricks_job_run_link(context, metadata, logger)

            # Verify no XCom was pushed due to the exception
            ti_mock.xcom_push.assert_not_called()

    def test_post_repair_all_warns_on_unmapped_keys(self):
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag = sentinel.dag
        metadata = WorkflowRunMetadata(
            conn_id="c", job_id=1, run_id=999, task_key_map={"grp.nb": "KNOWN_KEY"}
        )
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        try:
            with (
                patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=dag, autospec=True),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(m, "_read_launch_metadata", return_value=metadata, autospec=True),
                patch.object(m, "DatabricksHook", autospec=True) as mock_hook,
                patch.object(m, "_repair_task", autospec=True) as mock_repair,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True) as mock_clear,
                patch.object(m.log, "warning", autospec=True) as mock_warning,
            ):
                mock_hook.return_value.databricks_conn = Connection(conn_id="c")
                mock_hook.return_value.get_run_failed_task_keys.return_value = ["KNOWN_KEY", "LEGACY_KEY"]
                client = TestClient(m.repair_app)
                resp = client.post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "repair_all": "true"},
                    follow_redirects=False,
                )
            assert resp.status_code == 303
            assert mock_repair.call_args.kwargs["tasks_to_repair"] == ["KNOWN_KEY", "LEGACY_KEY"]
            assert mock_clear.call_args.args[2] == ["grp.nb"]
            mock_warning.assert_called_once()
            assert "could not be mapped to Airflow tasks" in mock_warning.call_args.args[0]
            assert mock_warning.call_args.args[1] == ["LEGACY_KEY"]
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_post_redirect_includes_api_root_path(self):
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        from tests_common.test_utils.config import conf_vars

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag = sentinel.dag
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        metadata = WorkflowRunMetadata(conn_id="c", job_id=1, run_id=1, task_key_map={})
        try:
            with (
                conf_vars({("api", "base_url"): "https://host.example/airflow"}),
                patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=dag, autospec=True),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(m, "_read_launch_metadata", return_value=metadata, autospec=True),
                patch.object(m, "_get_repair_hook", autospec=True),
                patch.object(m, "_repair_task", autospec=True),
                patch.object(m, "_clear_repaired_and_downstream", autospec=True),
            ):
                client = TestClient(m.repair_app)
                resp = client.post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "task_id": "grp.nb"},
                    follow_redirects=False,
                )
            assert resp.status_code == 303
            assert resp.headers["location"] == "/airflow/dags/my_dag/runs/run1"
        finally:
            m.repair_app.dependency_overrides.clear()

    @staticmethod
    def _session_with_xcom(value):
        session = MagicMock(spec=Session)
        session.scalars.return_value.first.return_value = Mock(spec=["value"], value=value)
        return session

    @pytest.mark.parametrize("as_text", [True, False])
    @pytest.mark.parametrize("task_key_map", [None, {"grp.nb": "KEY"}])
    def test_read_launch_metadata(self, task_key_map, as_text):
        from airflow.providers.databricks.plugins import databricks_workflow as m

        value = {"conn_id": "c", "job_id": 1, "run_id": 2}
        if task_key_map is not None:
            value["task_key_map"] = task_key_map
        session = self._session_with_xcom(json.dumps(value) if as_text else value)

        metadata = m._read_launch_metadata("d", "r", "grp.launch", session)

        assert metadata == WorkflowRunMetadata("c", 1, 2, task_key_map or {})

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(None, id="none"),
            pytest.param("not json", id="not-json"),
            pytest.param([1], id="list"),
            pytest.param({"conn_id": "c", "job_id": 1}, id="missing-run-id"),
            pytest.param({"conn_id": 5, "job_id": 1, "run_id": 2}, id="conn-id-type"),
            pytest.param({"conn_id": "c", "job_id": 1, "run_id": "2"}, id="run-id-type"),
            pytest.param({"conn_id": "c", "job_id": 1, "run_id": 2, "task_key_map": ["x"]}, id="map-type"),
            pytest.param({"conn_id": "c", "job_id": 1, "run_id": 2, "task_key_map": []}, id="empty-map-type"),
            pytest.param(
                {"conn_id": "c", "job_id": 1, "run_id": 2, "task_key_map": {"t": 1}}, id="map-value-type"
            ),
            pytest.param(
                {"__classname__": "builtins.dict", "__version__": 1, "__data__": {"conn_id": "c"}},
                id="serialized-object",
            ),
        ],
    )
    def test_read_launch_metadata_rejects_other_values(self, value):
        from fastapi import HTTPException

        from airflow.models.xcom import XComModel
        from airflow.providers.databricks.plugins import databricks_workflow as m

        with patch.object(XComModel, "deserialize_value", autospec=True) as mock_deserialize:
            with pytest.raises(HTTPException) as ctx:
                m._read_launch_metadata("d", "r", "grp.launch", self._session_with_xcom(json.dumps(value)))

        assert ctx.value.status_code == 400
        mock_deserialize.assert_not_called()

    @pytest.mark.parametrize("repair_all", [True, False])
    @pytest.mark.parametrize(("name", "conn_args"), WORKER_ONLY_CONNECTIONS)
    def test_post_rejects_worker_only_connection(self, name, conn_args, repair_all):
        """The request ends before any call to Databricks, and the tasks are not cleared."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        connection = Connection(conn_id="c", conn_type="databricks", **conn_args)
        params = {"launch_task_id": "grp.launch"}
        params.update({"repair_all": "true"} if repair_all else {"task_id": "grp.nb"})
        try:
            with (
                patch(
                    "airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=sentinel.dag, autospec=True
                ),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(
                    m,
                    "_read_launch_metadata",
                    return_value=WorkflowRunMetadata(conn_id="c", job_id=1, run_id=1),
                    autospec=True,
                ),
                patch.object(m.DatabricksHook, "get_connection", _mocked_get_connection(connection)),
                patch.object(
                    m.DatabricksHook,
                    "_do_api_call",
                    side_effect=RuntimeError("unexpected call"),
                    autospec=True,
                ) as mock_api_call,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True) as mock_clear,
            ):
                resp = TestClient(m.repair_app).post("/my_dag/run1", params=params, follow_redirects=False)
            assert resp.status_code == 400
            assert name not in resp.text
            mock_api_call.assert_not_called()
            mock_clear.assert_not_called()
        finally:
            m.repair_app.dependency_overrides.clear()

    def test_post_reads_the_connection_once(self):
        """The repair uses the connection that was checked, also when it changes in between."""
        from fastapi.testclient import TestClient

        from airflow.providers.databricks.plugins import databricks_workflow as m

        m.repair_app.dependency_overrides[m._require_dag_run_edit] = lambda: None
        dag_run = Mock(spec=["dag_id", "run_id"], dag_id="my_dag", run_id="run1")
        connection = Connection(
            conn_id="c",
            conn_type="databricks",
            host="h",
            password="p",
            extra={
                "federated_k8s": False,
                "use_azure_managed_identity": False,
                "federated_token_provider": "",
            },
        )
        mock_get_connection = _mocked_get_connection(connection)
        metadata = WorkflowRunMetadata(conn_id="c", job_id=1, run_id=1, task_key_map={"grp.nb": "KEY"})
        try:
            with (
                patch(
                    "airflow.models.dagbag.DBDagBag.get_dag_for_run", return_value=sentinel.dag, autospec=True
                ),
                patch("airflow.utils.session.create_session", _patched_create_session(dag_run)),
                patch.object(m, "_read_launch_metadata", return_value=metadata, autospec=True),
                patch.object(m.DatabricksHook, "get_connection", mock_get_connection),
                patch.object(
                    m.DatabricksHook, "get_run_failed_task_keys", return_value=["KEY"], autospec=True
                ),
                patch.object(m.DatabricksHook, "get_latest_repair_id", return_value=None, autospec=True),
                patch.object(m.DatabricksHook, "get_run", return_value={}, autospec=True),
                patch.object(m.DatabricksHook, "repair_run", return_value=7, autospec=True) as mock_repair,
                patch.object(m, "_clear_repaired_and_downstream", autospec=True),
            ):
                resp = TestClient(m.repair_app).post(
                    "/my_dag/run1",
                    params={"launch_task_id": "grp.launch", "repair_all": "true"},
                    follow_redirects=False,
                )
            assert resp.status_code == 303
            mock_repair.assert_called_once()
            mock_get_connection.assert_called_once()
        finally:
            m.repair_app.dependency_overrides.clear()

    @pytest.mark.db_test
    def test_clear_repaired_and_downstream_clears_only_repaired_and_downstream(self, dag_maker, session):
        """Runs against a real serialized Dag: the repaired task and its downstream are cleared, others kept."""
        from airflow.models.serialized_dag import SerializedDagModel
        from airflow.providers.databricks.plugins import databricks_workflow as m
        from airflow.providers.standard.operators.empty import EmptyOperator
        from airflow.utils.state import TaskInstanceState

        with dag_maker("clear_downstream", serialized=True):
            upstream = EmptyOperator(task_id="upstream")
            repaired = EmptyOperator(task_id="repaired")
            downstream = EmptyOperator(task_id="downstream")
            EmptyOperator(task_id="unrelated")
            upstream >> repaired >> downstream
        dag_run = dag_maker.create_dagrun()
        states = {
            "upstream": TaskInstanceState.SUCCESS,
            "repaired": TaskInstanceState.FAILED,
            "downstream": TaskInstanceState.UPSTREAM_FAILED,
            "unrelated": TaskInstanceState.FAILED,
        }
        for ti in dag_run.get_task_instances(session=session):
            ti.state = states[ti.task_id]
        session.flush()
        dag = SerializedDagModel.get_dag("clear_downstream", session=session)

        m._clear_repaired_and_downstream(dag, dag_run.run_id, ["repaired"], session, logger)
        session.flush()

        after = {ti.task_id: ti.state for ti in dag_run.get_task_instances(session=session)}
        assert after["upstream"] == TaskInstanceState.SUCCESS
        assert after["unrelated"] == TaskInstanceState.FAILED
        assert after["repaired"] is None
        assert after["downstream"] is None

    def test_clear_repaired_and_downstream_noop_without_tasks(self):
        from airflow.providers.databricks.plugins import databricks_workflow as m

        dag = Mock(spec=["partial_subset", "clear"])
        m._clear_repaired_and_downstream(dag, "run1", [], sentinel.session, logger)
        dag.partial_subset.assert_not_called()
        dag.clear.assert_not_called()

    @pytest.mark.db_test
    def test_repair_links_survive_serialized_dag_round_trip(self, dag_maker, session):
        """After serialization the API server renders the repair URLs the worker pushed to XCom."""
        from airflow.models.serialized_dag import SerializedDagModel
        from airflow.models.xcom import XComModel
        from airflow.providers.databricks.operators.databricks import DatabricksNotebookOperator
        from airflow.providers.databricks.operators.databricks_workflow import DatabricksWorkflowTaskGroup

        with dag_maker("repair_roundtrip", serialized=True):
            with DatabricksWorkflowTaskGroup(group_id="wf", databricks_conn_id="databricks_default"):
                DatabricksNotebookOperator(task_id="nb", notebook_path="/path/nb", source="WORKSPACE")
        dag_run = dag_maker.create_dagrun()
        serialized = SerializedDagModel.get_dag("repair_roundtrip", session=session)

        # Mirror the task runner's ``finalize``, which pushes each link's ``get_link`` result under its
        # ``xcom_key`` on the worker.
        for task_id in ("wf.nb", "wf.launch"):
            task = dag_maker.dag.get_task(task_id)
            ti_key = TaskInstanceKey(dag_run.dag_id, task_id, dag_run.run_id, try_number=1)
            for link in task.operator_extra_links:
                if isinstance(link, (WorkflowJobRepairAllFailedLink, WorkflowJobRepairSingleTaskLink)):
                    XComModel.set(
                        link.xcom_key,
                        link.get_link(task, ti_key=ti_key),
                        dag_id=dag_run.dag_id,
                        task_id=task_id,
                        run_id=dag_run.run_id,
                        session=session,
                    )
        session.flush()

        member_ti = next(ti for ti in dag_run.task_instances if ti.task_id == "wf.nb")
        launch_ti = next(ti for ti in dag_run.task_instances if ti.task_id == "wf.launch")
        single_url = serialized.get_task("wf.nb").get_extra_links(member_ti, "Repair a single task")
        all_url = serialized.get_task("wf.launch").get_extra_links(launch_ti, "Repair All Failed Tasks")

        assert single_url.startswith(f"{REPAIR_URL_PREFIX}/repair_roundtrip/")
        assert "task_id=wf.nb" in single_url
        assert "launch_task_id=wf.launch" in single_url
        assert "repair_all=true" in all_url
        assert "launch_task_id=wf.launch" in all_url


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow < 3.0")
class TestDatabricksWorkflowPluginAirflow2:
    """Test Databricks Workflow Plugin functionality specific to Airflow 2.x."""

    def test_plugin_operator_extra_links_full_functionality(self):
        """Test that all operator_extra_links are present in Airflow 2.x."""
        plugin = DatabricksWorkflowPlugin()

        # In Airflow 2.x, all links should be present including repair links
        assert len(plugin.operator_extra_links) >= 2  # At least job run link + repair links
        link_types = [type(link).__name__ for link in plugin.operator_extra_links]
        assert "WorkflowJobRunLink" in link_types
        # Should have repair links in 2.x
        assert any("Repair" in link_type for link_type in link_types)

    def test_plugin_has_appbuilder_views(self):
        """Test that appbuilder_views are configured for repair functionality in Airflow 2.x."""
        plugin = DatabricksWorkflowPlugin()

        # In Airflow 2.x, appbuilder_views should be present for repair functionality
        assert hasattr(plugin, "appbuilder_views")
        assert plugin.appbuilder_views is not None

    def test_store_databricks_job_run_link_returns_early(self):
        """Test that store_databricks_job_run_link returns early in Airflow 2.x."""
        ti_mock = Mock()
        ti_mock.xcom_push = Mock()

        context = {
            "ti": ti_mock,
            "dag": Mock(dag_id="test_dag"),
            "dag_run": Mock(run_id="test_run"),
            "task": Mock(task_id="test_task"),
        }

        metadata = Mock(conn_id="databricks_default", job_id=12345, run_id=67890)

        store_databricks_job_run_link(context, metadata, logger)

        ti_mock.xcom_push.assert_not_called()

    def test_workflow_job_run_link_uses_legacy_method(self):
        """Test that WorkflowJobRunLink.get_link uses legacy method in Airflow 2.x."""
        link = WorkflowJobRunLink()
        operator = Mock()
        operator.task_group = Mock()
        operator.task_group.group_id = "test_group"

        ti_key = TaskInstanceKey(dag_id="test_dag", task_id="test_task", run_id="test_run", try_number=1)

        with (
            patch(
                "airflow.providers.databricks.plugins.databricks_workflow.get_task_instance"
            ) as mock_get_ti,
            patch(
                "airflow.providers.databricks.plugins.databricks_workflow.get_xcom_result"
            ) as mock_get_xcom,
            patch("airflow.providers.databricks.plugins.databricks_workflow._get_dag") as mock_get_dag,
            patch("airflow.providers.databricks.plugins.databricks_workflow.DatabricksHook") as mock_hook,
        ):
            mock_get_ti.return_value = Mock(key=ti_key)
            mock_get_xcom.return_value = Mock(conn_id="conn_id", run_id=1, job_id=1)
            mock_get_dag.return_value.get_task.return_value = Mock(task_id="test_task")

            mock_hook_instance = Mock()
            mock_hook_instance.host = "test-host"
            mock_hook.return_value = mock_hook_instance

            result = link.get_link(operator, ti_key=ti_key)

            # Verify legacy method was used (should contain databricks host)
            assert "test-host" in result
            assert "#job/1/run/1" in result
