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

import tempfile
from datetime import datetime
from unittest import mock

import pytest
import time_machine
from sqlalchemy import delete, select, update

from airflow.exceptions import DagRunAlreadyExists
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.log import Log
from airflow.models.taskinstance import TaskInstance
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred, conf
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunLink,
    TriggerDagRunOperator,
)
from airflow.providers.standard.triggers.external_task import DagStateTrigger
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType

from tests_common.test_utils.db import parse_and_sync_to_db
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
)

if AIRFLOW_V_3_0_PLUS:
    from airflow.providers.common.compat.sdk import DagRunTriggerException
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
    from airflow.utils.helpers import build_airflow_dagrun_url
from airflow.providers.common.compat.sdk import timezone

pytestmark = pytest.mark.db_test

DEFAULT_DATE = datetime(2019, 1, 1, tzinfo=timezone.utc)
DEFAULT_RUN_ID = "testing_run_id"
TEST_DAG_ID = "testdag"
TRIGGERED_DAG_ID = "triggerdag"
DAG_SCRIPT = f"""\
from datetime import datetime
from airflow.models import DAG
from airflow.providers.standard.operators.empty import EmptyOperator

dag = DAG(
    dag_id='{TRIGGERED_DAG_ID}',
    schedule=None,
    start_date=datetime(2019, 1, 1),
)

task = EmptyOperator(task_id='test', dag=dag)
"""
OL_UTILS_PATH = "airflow.providers.standard.utils.openlineage"
TRIGGER_OP_PATH = "airflow.providers.standard.operators.trigger_dagrun"


class TestDagRunOperator:
    def setup_method(self):
        # Airflow relies on reading the DAG from disk when triggering it.
        # Therefore write a temp file holding the DAG to trigger.
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            self._tmpfile = f.name
            f.write(DAG_SCRIPT)
            f.flush()
        self.f_name = f.name

        with create_session() as session:
            if AIRFLOW_V_3_0_PLUS:
                from airflow.models.dagbundle import DagBundleModel

                bundle_name = "test_bundle"
                session.add(DagBundleModel(name=bundle_name))
                session.flush()
                session.add(DagModel(dag_id=TRIGGERED_DAG_ID, bundle_name=bundle_name, fileloc=self._tmpfile))
            else:
                session.add(DagModel(dag_id=TRIGGERED_DAG_ID, fileloc=self._tmpfile))
            session.commit()

    def teardown_method(self):
        """Cleanup state after testing in DB."""
        with create_session() as session:
            session.execute(delete(Log).where(Log.dag_id == TEST_DAG_ID))
            for dbmodel in [DagModel, DagRun, TaskInstance]:
                session.execute(delete(dbmodel).where(dbmodel.dag_id.in_([TRIGGERED_DAG_ID, TEST_DAG_ID])))
            if AIRFLOW_V_3_0_PLUS:
                from airflow.models.dagbundle import DagBundleModel

                session.execute(delete(DagBundleModel).where(DagBundleModel.name == "test_bundle"))
            session.commit()

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    def test_trigger_dagrun_with_run_after(self):
        """
        Test TriggerDagRunOperator.

        We only verify that the operator runs and raises correct exception. The actual execution logic
        after the exception is in Task SDK code.
        """
        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf={"foo": "bar"},
                run_after=timezone.datetime(2025, 2, 19, 12, 0, 0),
            )

            # Ensure correct exception is raised
            with pytest.raises(DagRunTriggerException) as exc_info:
                task.execute(context={})

            assert exc_info.value.trigger_dag_id == TRIGGERED_DAG_ID
            assert exc_info.value.conf == {"foo": "bar"}
            assert exc_info.value.logical_date is None
            assert exc_info.value.reset_dag_run is False
            assert exc_info.value.skip_when_already_exists is False
            assert exc_info.value.wait_for_completion is False
            assert exc_info.value.allowed_states == [DagRunState.SUCCESS]
            assert exc_info.value.failed_states == [DagRunState.FAILED]
            if getattr(exc_info, "note", None) is not None:
                assert exc_info.value.note == "Test note"

            expected_run_id = DagRun.generate_run_id(
                run_type=DagRunType.MANUAL, run_after=task.run_after
            ).rsplit("_", 1)[0]
            # rsplit because last few characters are random.
            assert exc_info.value.dag_run_id.rsplit("_", 1)[0] == expected_run_id
            assert task.trigger_run_id.rsplit("_", 1)[0] == expected_run_id  # run_id is saved as attribute

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    def test_trigger_dagrun(self):
        """
        Test TriggerDagRunOperator.

        We only verify that the operator runs and raises correct exception. The actual execution logic
        after the exception is in Task SDK code.
        """
        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            task = TriggerDagRunOperator(
                task_id="test_task", trigger_dag_id=TRIGGERED_DAG_ID, conf={"foo": "bar"}, note="Test note"
            )

            # Ensure correct exception is raised
            with pytest.raises(DagRunTriggerException) as exc_info:
                task.execute(context={})

            assert exc_info.value.trigger_dag_id == TRIGGERED_DAG_ID
            assert exc_info.value.conf == {"foo": "bar"}
            assert exc_info.value.logical_date is not None
            assert exc_info.value.reset_dag_run is False
            assert exc_info.value.skip_when_already_exists is False
            assert exc_info.value.wait_for_completion is False
            assert exc_info.value.allowed_states == [DagRunState.SUCCESS]
            assert exc_info.value.failed_states == [DagRunState.FAILED]
            if getattr(exc_info, "note", None) is not None:
                assert exc_info.value.note == "Test note"

            expected_run_id = DagRun.generate_run_id(
                run_type=DagRunType.MANUAL, run_after=timezone.utcnow()
            ).rsplit("_", 1)[0]
            # rsplit because last few characters are random.
            assert exc_info.value.dag_run_id == expected_run_id
            assert task.trigger_run_id == expected_run_id  # run_id is saved as attribute

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    @mock.patch(f"{TRIGGER_OP_PATH}.XCom.get_value", autospec=True)
    def test_extra_operator_link(self, mock_xcom_get_value, dag_maker):
        from airflow.providers.standard.operators.trigger_dagrun import XCOM_RUN_ID
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id="test_run_id",
                conf={"foo": "bar"},
            )

        dr = dag_maker.create_dagrun(run_id="test_run_id")
        ti = dr.get_task_instance(task_id=task.task_id)

        # Return None for XCOM_DAG_ID (so get_link falls back to operator attribute)
        # and the run_id for XCOM_RUN_ID.
        def _get_value(ti_key, key):
            if key == XCOM_RUN_ID:
                return ti.run_id
            return None

        mock_xcom_get_value.side_effect = _get_value

        link = task.operator_extra_links[0].get_link(operator=task, ti_key=ti.key)

        base_url = conf.get("api", "base_url", fallback="/").lower()
        expected_url = f"{base_url}dags/{TRIGGERED_DAG_ID}/runs/test_run_id"
        assert link == expected_url, f"Expected {expected_url}, but got {link}"

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    @mock.patch(f"{TRIGGER_OP_PATH}.XCom.get_value", autospec=True)
    def test_extra_operator_link_with_dynamic_dag_id(self, mock_xcom_get_value, dag_maker):
        """Operator link uses the resolved ``dag_id`` from XCom when available."""
        from airflow.providers.standard.operators.trigger_dagrun import XCOM_DAG_ID, XCOM_RUN_ID

        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                # In a real scenario this would be a template like "{{ ti.xcom_pull(...) }}".
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id="test_run_id",
            )

        dr = dag_maker.create_dagrun(run_id="test_run_id")
        ti = dr.get_task_instance(task_id=task.task_id)

        def _get_value(ti_key, key):
            if key == XCOM_DAG_ID:
                return "dynamic_dag_id"
            if key == XCOM_RUN_ID:
                return "dynamic_run_id"
            return None

        mock_xcom_get_value.side_effect = _get_value

        link = task.operator_extra_links[0].get_link(operator=task, ti_key=ti.key)

        base_url = conf.get("api", "base_url", fallback="/").lower()
        expected_url = f"{base_url}dags/dynamic_dag_id/runs/dynamic_run_id"
        assert link == expected_url, f"Expected {expected_url}, but got {link}"

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    def test_trigger_dagrun_pushes_extra_link_xcom_before_exception(self):
        """
        Eagerly push the "Triggered DAG" extra-link URL so the UI button is available
        while the task is still running/deferred, not only after finalize() runs.
        """
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunLink
        from airflow.utils import helpers

        build_url_fn = getattr(helpers, "build_airflow_dagrun_url", None)
        if not build_url_fn:
            pytest.skip("Skipping because build_airflow_dagrun_url is not available in this Airflow version")

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            trigger_run_id="custom_run_id",
        )

        ti_mock = mock.MagicMock(spec=["xcom_push"])
        with pytest.raises(DagRunTriggerException):
            task.execute(context={"task_instance": ti_mock})

        expected_url = build_url_fn(dag_id=TRIGGERED_DAG_ID, run_id="custom_run_id")
        ti_mock.xcom_push.assert_called_once_with(
            key=TriggerDagRunLink().xcom_key,
            value=expected_url,
        )

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    def test_trigger_dagrun_custom_run_id(self):
        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            trigger_run_id="custom_run_id",
        )

        with pytest.raises(DagRunTriggerException) as exc_info:
            task.execute(context={})

        assert exc_info.value.dag_run_id == "custom_run_id"

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    def test_trigger_dagrun_with_logical_date(self):
        """Test TriggerDagRunOperator with custom logical_date."""
        task = TriggerDagRunOperator(
            task_id="test_trigger_dagrun_with_logical_date",
            trigger_dag_id=TRIGGERED_DAG_ID,
            logical_date=timezone.datetime(2021, 1, 2, 3, 4, 5),
        )

        with pytest.raises(DagRunTriggerException) as exc_info:
            task.execute(context={})

        assert exc_info.value.logical_date == timezone.datetime(2021, 1, 2, 3, 4, 5)

    def test_trigger_dagrun_with_invalid_logical_date_type_fails_at_execute_time(self):
        task = TriggerDagRunOperator(
            task_id="test_trigger_dagrun_with_invalid_logical_date_type",
            trigger_dag_id=TRIGGERED_DAG_ID,
            logical_date=12345,
        )
        with pytest.raises(TypeError, match="Expected str, datetime.datetime, or None"):
            task.execute(context={})

    def test_trigger_dagrun_operator_templated_invalid_conf(self, dag_maker):
        """Test passing a conf that is not JSON Serializable raise error."""
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_trigger_dagrun_with_invalid_conf",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf={"foo": "{{ dag.dag_id }}", "datetime": timezone.utcnow()},
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dr = dag_maker.create_dagrun()
        with pytest.raises(ValueError, match="conf parameter should be JSON Serializable: "):
            dag_maker.run_ti(task.task_id, dr)

    def test_trigger_dagrun_with_no_failed_state(self, dag_maker):
        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            logical_date=DEFAULT_DATE,
            wait_for_completion=True,
            poke_interval=10,
            failed_states=[],
        )

        assert task.failed_states == []

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow 3")
    def test_trigger_dag_run_execute_complete(self):
        operator = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            wait_for_completion=True,
            poke_interval=10,
            failed_states=[],
        )

        try:
            operator.execute_complete(
                {},
                (
                    "airflow.providers.standard.triggers.external_task.DagStateTrigger",
                    {"run_ids": ["run_id_1"], "run_id_1": "success"},
                ),
            )
        except Exception as e:
            pytest.fail(f"Error: {e}")

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow 3")
    def test_trigger_dag_run_execute_complete_should_fail(self):
        operator = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            wait_for_completion=True,
            poke_interval=10,
            failed_states=["failed"],
        )

        with pytest.raises(AirflowException, match="failed with failed state"):
            operator.execute_complete(
                {},
                (
                    "airflow.providers.standard.triggers.external_task.DagStateTrigger",
                    {"run_ids": ["run_id_1"], "run_id_1": "failed"},
                ),
            )

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow 3")
    def test_trigger_dag_run_execute_complete_re_set_run_id_attribute(self):
        operator = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            wait_for_completion=True,
            poke_interval=10,
            failed_states=[],
        )
        assert operator.trigger_run_id is None

        try:
            operator.execute_complete(
                {},
                (
                    "airflow.providers.standard.triggers.external_task.DagStateTrigger",
                    {"run_ids": ["run_id_1"], "run_id_1": "success"},
                ),
            )
        except Exception as e:
            pytest.fail(f"Error: {e}")

        assert operator.trigger_run_id == "run_id_1"

    def test_trigger_dag_run_execute_complete_fails_with_dict_as_input_type(self):
        operator = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            wait_for_completion=True,
            poke_interval=10,
            failed_states=[],
        )

        with pytest.raises(ValueError, match="too many values to unpack"):
            operator.execute_complete(
                {}, {"dag_id": "dag_id", "run_ids": ["run_id_1"], "poll_interval": 15, "run_id_1": "success"}
            )

    @pytest.mark.skipif(
        not (AIRFLOW_V_3_0_PLUS and not AIRFLOW_V_3_2_PLUS),
        reason="On Airflow 3.0/3.1 the worker cannot resolve the DAG paused state",
    )
    def test_trigger_dag_run_with_fail_when_dag_is_paused_should_fail_below_3_2(self):
        with pytest.raises(
            NotImplementedError, match="Setting `fail_when_dag_is_paused` requires Airflow 3.2.0"
        ):
            TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf={"foo": "bar"},
                fail_when_dag_is_paused=True,
            )

    @pytest.mark.skipif(
        not AIRFLOW_V_3_2_PLUS, reason="Needs the task-SDK GetDag endpoint added in Airflow 3.2.0"
    )
    def test_trigger_dagrun_fails_when_target_dag_is_paused(self):
        from airflow.providers.standard.operators.trigger_dagrun import DagIsPaused

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            fail_when_dag_is_paused=True,
            openlineage_inject_parent_info=False,
        )
        mock_ti = mock.MagicMock(spec=["get_dag", "stats_tags", "xcom_push"], stats_tags={})
        mock_ti.get_dag.return_value.is_paused = True

        with pytest.raises(DagIsPaused, match=f"Dag {TRIGGERED_DAG_ID} is paused"):
            task.execute(context={"ti": mock_ti})

        mock_ti.get_dag.assert_called_once_with(TRIGGERED_DAG_ID)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_2_PLUS, reason="Needs the task-SDK GetDag endpoint added in Airflow 3.2.0"
    )
    def test_trigger_dagrun_proceeds_when_target_dag_is_not_paused(self):
        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            fail_when_dag_is_paused=True,
            openlineage_inject_parent_info=False,
        )
        mock_ti = mock.MagicMock(spec=["get_dag", "stats_tags", "xcom_push"], stats_tags={})
        mock_ti.get_dag.return_value.is_paused = False

        with pytest.raises(DagRunTriggerException) as exc_info:
            task.execute(context={"ti": mock_ti})

        assert exc_info.value.trigger_dag_id == TRIGGERED_DAG_ID
        mock_ti.get_dag.assert_called_once_with(TRIGGERED_DAG_ID)

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    def test_trigger_dagrun_with_str_conf(self):
        """
        Test TriggerDagRunOperator conf is proper json string formatted
        """
        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf='{"foo": "bar"}',
            )

            # Ensure correct exception is raised
            with pytest.raises(DagRunTriggerException) as exc_info:
                task.execute(context={})

            assert exc_info.value.trigger_dag_id == TRIGGERED_DAG_ID
            assert exc_info.value.conf == {"foo": "bar"}

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    def test_trigger_dagrun_with_str_conf_error(self):
        """
        Test TriggerDagRunOperator conf is not proper json string formatted
        """
        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf="{'foo': 'bar', 'key': 123}",
            )

            with pytest.raises(ValueError, match="conf parameter should be JSON Serializable: "):
                task.execute(context={})

    @pytest.mark.parametrize("original_conf", (None, {}, {"foo": "bar"}))
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    @mock.patch(f"{TRIGGER_OP_PATH}.safe_inject_openlineage_properties_into_dagrun_conf", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_disabled_with_explicit_false_arg(
        self, mock_inject, original_conf
    ):
        """Test that conf is not modified when openlineage_inject_parent_info=False."""
        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
                openlineage_inject_parent_info=False,
            )

            with pytest.raises(DagRunTriggerException) as exc_info:
                task.execute(context={"ti": mock.MagicMock(spec=["stats_tags", "xcom_push"], stats_tags={})})

            # Injection function should not be called
            mock_inject.assert_not_called()
            # Conf should remain unchanged
            assert exc_info.value.conf == original_conf

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_disabled_when_ol_not_accessible(
        self, mock_is_accessible
    ):
        """Test that conf is not modified when OpenLineage provider is not accessible."""
        original_conf = {"foo": "bar"}
        # Simulate OL provider being disabled/not accessible
        mock_is_accessible.return_value = False

        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            # openlineage_inject_parent_info defaults to True
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
            )

            ti = mock.MagicMock(spec=["stats_tags", "xcom_push"], stats_tags={})
            with pytest.raises(DagRunTriggerException) as exc_info:
                task.execute(context={"ti": ti})

            # Conf should remain unchanged when OL is unavailable
            assert exc_info.value.conf == original_conf

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    @pytest.mark.parametrize(
        ("provider_version", "should_modify"),
        [
            ("2.7.0", False),  # Below minimum - conf not modified
            ("2.7.9", False),  # Below minimum - conf not modified
            ("2.8.0", True),  # Exactly minimum - conf modified
            ("2.8.1", True),  # Above minimum - conf modified
        ],
    )
    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    @mock.patch("importlib.metadata.version", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_disabled_for_older_ol_providers(
        self, mock_version, mock_is_accessible, provider_version, should_modify
    ):
        """Test that conf is only modified when OpenLineage provider version is sufficient."""
        original_conf = {"foo": "bar"}
        ol_parent_info = {
            "parentRunId": "test-run-id",
            "parentJobName": "test-job",
            "parentJobNamespace": "test-ns",
            "rootParentRunId": "test-root-run-id",
            "rootParentJobName": "test-root-job",
            "rootParentJobNamespace": "test-root-ns",
        }
        injected_conf = {
            "foo": "bar",
            "openlineage": ol_parent_info,
        }

        def _mock_version(package):
            if package == "apache-airflow-providers-openlineage":
                return provider_version
            raise Exception(f"Unexpected package: {package}")

        mock_version.side_effect = _mock_version
        mock_is_accessible.return_value = True

        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
            )

            mock_ti = mock.MagicMock(spec=["stats_tags", "xcom_push"], stats_tags={})
            if should_modify:
                # When version is sufficient, mock _get_openlineage_parent_info to return data
                with mock.patch(
                    f"{OL_UTILS_PATH}._get_openlineage_parent_info",
                    return_value=ol_parent_info,
                    autospec=True,
                ):
                    with pytest.raises(DagRunTriggerException) as exc_info:
                        task.execute(context={"ti": mock_ti})
                    # Conf should be modified
                    assert exc_info.value.conf == injected_conf
            else:
                # When version is insufficient, _get_openlineage_parent_info will raise
                with pytest.raises(DagRunTriggerException) as exc_info:
                    task.execute(context={"ti": mock_ti})
                # Conf should remain unchanged
                assert exc_info.value.conf == original_conf

    @pytest.mark.parametrize(
        "exception",
        [
            Exception("Generic error during injection"),
            ValueError("Invalid data format"),
            RuntimeError("Runtime issue"),
        ],
    )
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_preserves_conf_on_exception(
        self, mock_is_accessible, exception
    ):
        """Test that original conf is preserved when any exception occurs during injection."""
        original_conf = {"foo": "bar"}
        mock_is_accessible.return_value = True

        # Simulate any exception during injection (version check failure, runtime error, etc.)
        with (
            mock.patch(f"{OL_UTILS_PATH}._get_openlineage_parent_info", return_value={}, autospec=True),
            mock.patch(
                f"{OL_UTILS_PATH}._inject_openlineage_parent_info_to_dagrun_conf",
                side_effect=exception,
                autospec=True,
            ),
            time_machine.travel("2025-02-18T08:04:46Z", tick=False),
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
            )

            mock_ti = mock.MagicMock(spec=["stats_tags", "xcom_push"], stats_tags={})
            with pytest.raises(DagRunTriggerException) as exc_info:
                task.execute(context={"ti": mock_ti})

            # Conf should remain unchanged when any exception occurs during injection
            assert exc_info.value.conf == original_conf

    @pytest.mark.parametrize("original_conf", (None, {}, {"foo": "bar"}))
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Implementation is different for Airflow 2 & 3")
    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    @mock.patch(f"{OL_UTILS_PATH}._get_openlineage_parent_info", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_valid_data(
        self, mock_get_parent_info, mock_is_accessible, original_conf
    ):
        """Test that OpenLineage injection works when OL is available and flag is True."""
        ol_parent_info = {
            "rootParentRunId": "22222222-2222-2222-2222-222222222222",
            "rootParentJobNamespace": "rootns",
            "rootParentJobName": "rootjob",
            "parentRunId": "33333333-3333-3333-3333-333333333333",
            "parentJobNamespace": "parentns",
            "parentJobName": "parentjob",
        }
        injected_conf = {
            **(original_conf or {}),
            "openlineage": ol_parent_info,
        }
        mock_is_accessible.return_value = True
        mock_get_parent_info.return_value = ol_parent_info

        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
            )

            mock_ti = mock.MagicMock(spec=["stats_tags", "xcom_push"], stats_tags={})
            with pytest.raises(DagRunTriggerException) as exc_info:
                task.execute(context={"ti": mock_ti})

            # Conf should contain injected OpenLineage metadata
            assert exc_info.value.conf == injected_conf
            # Verify _get_openlineage_parent_info was called with ti
            mock_get_parent_info.assert_called_once_with(ti=mock_ti)


class _FakeTaskStateStore(dict):
    def set(self, key, value, **kwargs):
        self[key] = value


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Durable execution needs Airflow 3.3+")
class TestDagRunOperatorDurable:
    STORED_RUN_ID = "manual__stored"

    @staticmethod
    def _operator(**kwargs):
        return TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id=TRIGGERED_DAG_ID,
            openlineage_inject_parent_info=False,
            poke_interval=0,
            **kwargs,
        )

    @staticmethod
    def _context(stored_run_id=None, exists=True, states=()):
        store = _FakeTaskStateStore()
        if stored_run_id:
            store["trigger_run_id"] = stored_run_id
        ti = mock.MagicMock(spec=RuntimeTaskInstance)
        ti.get_dr_count.return_value = 1 if exists else 0
        ti.get_dagrun_state.side_effect = list(states)
        return {"ti": ti, "task_state_store": store}, store, ti

    def test_first_attempt_stores_run_id_before_triggering(self):
        context, store, ti = self._context(exists=False)
        with pytest.raises(DagRunTriggerException) as exc_info:
            self._operator(wait_for_completion=True).execute(context=context)

        assert store["trigger_run_id"] == exc_info.value.dag_run_id
        ti.get_dr_count.assert_called_once_with(dag_id=TRIGGERED_DAG_ID, run_ids=[exc_info.value.dag_run_id])

    @pytest.mark.parametrize("skip_when_already_exists", [True, False])
    def test_first_attempt_does_not_store_run_id_of_existing_run(self, skip_when_already_exists):
        context, store, _ = self._context(exists=True)

        with pytest.raises(DagRunTriggerException) as exc_info:
            self._operator(
                trigger_run_id=self.STORED_RUN_ID, skip_when_already_exists=skip_when_already_exists
            ).execute(context=context)

        assert exc_info.value.dag_run_id == self.STORED_RUN_ID
        assert "trigger_run_id" not in store

    def test_first_attempt_with_reset_stores_run_id_of_existing_run(self):
        context, store, ti = self._context(exists=True)

        with pytest.raises(DagRunTriggerException):
            self._operator(trigger_run_id=self.STORED_RUN_ID, reset_dag_run=True).execute(context=context)

        assert store["trigger_run_id"] == self.STORED_RUN_ID
        ti.get_dr_count.assert_not_called()

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    def test_retry_with_reset_resets_stored_fixed_run(self, wait_for_completion):
        context, store, ti = self._context(self.STORED_RUN_ID, states=[DagRunState.SUCCESS])

        with pytest.raises(DagRunTriggerException) as exc_info:
            self._operator(
                trigger_run_id=self.STORED_RUN_ID, reset_dag_run=True, wait_for_completion=wait_for_completion
            ).execute(context=context)

        assert exc_info.value.dag_run_id == self.STORED_RUN_ID
        assert exc_info.value.reset_dag_run is True
        assert store["trigger_run_id"] == self.STORED_RUN_ID
        ti.get_dagrun_state.assert_not_called()

    def test_retry_with_reset_reconnects_to_stored_generated_run(self):
        context, _, ti = self._context(self.STORED_RUN_ID, states=[DagRunState.SUCCESS])
        task = self._operator(reset_dag_run=True, wait_for_completion=True)

        task.execute(context=context)

        assert task.trigger_run_id == self.STORED_RUN_ID
        ti.get_dagrun_state.assert_called_once()

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    def test_retry_without_reset_reconnects_to_stored_fixed_run(self, wait_for_completion):
        context, store, ti = self._context(self.STORED_RUN_ID, states=[DagRunState.SUCCESS])
        task = self._operator(
            trigger_run_id=self.STORED_RUN_ID, reset_dag_run=False, wait_for_completion=wait_for_completion
        )

        task.execute(context=context)

        assert task.trigger_run_id == self.STORED_RUN_ID
        assert store["trigger_run_id"] == self.STORED_RUN_ID
        ti.get_dagrun_state.assert_called_once()

    def test_retry_waits_on_running_run_instead_of_triggering(self):
        context, store, ti = self._context(
            self.STORED_RUN_ID, states=[DagRunState.RUNNING, DagRunState.RUNNING, DagRunState.SUCCESS]
        )
        task = self._operator(wait_for_completion=True)

        task.execute(context=context)

        assert task.trigger_run_id == self.STORED_RUN_ID
        assert ti.get_dagrun_state.call_count == 3
        ti.get_dr_count.assert_called_once_with(dag_id=TRIGGERED_DAG_ID, run_ids=[self.STORED_RUN_ID])
        ti.xcom_push.assert_any_call(key="trigger_run_id", value=self.STORED_RUN_ID)
        ti.xcom_push.assert_any_call(
            key=TriggerDagRunLink().xcom_key,
            value=build_airflow_dagrun_url(dag_id=TRIGGERED_DAG_ID, run_id=self.STORED_RUN_ID),
        )

    def test_retry_fails_when_reconnected_run_fails(self):
        context, _, _ = self._context(self.STORED_RUN_ID, states=[DagRunState.RUNNING, DagRunState.FAILED])

        with pytest.raises(AirflowException, match="failed with failed states"):
            self._operator(wait_for_completion=True).execute(context=context)

    def test_retry_defers_on_running_run_when_deferrable(self):
        context, _, _ = self._context(self.STORED_RUN_ID, states=[DagRunState.QUEUED])

        with pytest.raises(TaskDeferred) as exc_info:
            self._operator(wait_for_completion=True, deferrable=True).execute(context=context)

        trigger = exc_info.value.trigger
        assert isinstance(trigger, DagStateTrigger)
        assert trigger.run_ids == [self.STORED_RUN_ID]
        assert trigger.execution_dates is None
        assert exc_info.value.method_name == "execute_complete"

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    def test_retry_succeeds_when_run_already_succeeded(self, wait_for_completion):
        context, _, ti = self._context(self.STORED_RUN_ID, states=[DagRunState.SUCCESS])

        self._operator(wait_for_completion=wait_for_completion).execute(context=context)

        ti.get_dagrun_state.assert_called_once()

    def test_retry_without_waiting_does_not_poll_running_run(self):
        context, _, ti = self._context(self.STORED_RUN_ID, states=[DagRunState.RUNNING])

        self._operator(wait_for_completion=False).execute(context=context)

        ti.get_dagrun_state.assert_called_once()

    def test_retry_triggers_new_run_when_stored_run_failed(self):
        context, store, _ = self._context(self.STORED_RUN_ID, states=[DagRunState.FAILED])

        with pytest.raises(DagRunTriggerException) as exc_info:
            self._operator(wait_for_completion=True).execute(context=context)

        assert exc_info.value.dag_run_id != self.STORED_RUN_ID
        assert store["trigger_run_id"] == exc_info.value.dag_run_id

    def test_retry_without_waiting_reconnects_to_failed_run(self):
        context, store, ti = self._context(self.STORED_RUN_ID, states=[DagRunState.FAILED])
        task = self._operator(wait_for_completion=False)

        task.execute(context=context)

        assert task.trigger_run_id == self.STORED_RUN_ID
        assert store["trigger_run_id"] == self.STORED_RUN_ID
        ti.xcom_push.assert_any_call(key="trigger_run_id", value=self.STORED_RUN_ID)

    def test_retry_triggers_again_when_run_is_in_allowed_and_failed_states(self):
        context, store, _ = self._context(self.STORED_RUN_ID, states=[DagRunState.FAILED])

        with pytest.raises(DagRunTriggerException) as exc_info:
            self._operator(wait_for_completion=True, allowed_states=[DagRunState.FAILED]).execute(
                context=context
            )

        assert store["trigger_run_id"] == exc_info.value.dag_run_id

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    def test_retry_triggers_new_run_when_stored_run_was_never_created(self, wait_for_completion):
        context, store, ti = self._context(self.STORED_RUN_ID, exists=False)

        with pytest.raises(DagRunTriggerException) as exc_info:
            self._operator(wait_for_completion=wait_for_completion).execute(context=context)

        assert exc_info.value.dag_run_id != self.STORED_RUN_ID
        assert store["trigger_run_id"] == exc_info.value.dag_run_id
        ti.get_dagrun_state.assert_not_called()

    def test_not_durable_ignores_task_state_store(self):
        context, store, ti = self._context(self.STORED_RUN_ID)

        with pytest.raises(DagRunTriggerException) as exc_info:
            self._operator(durable=False).execute(context=context)

        assert exc_info.value.dag_run_id != self.STORED_RUN_ID
        assert store == {"trigger_run_id": self.STORED_RUN_ID}
        ti.get_dr_count.assert_not_called()

    def test_no_task_state_store_triggers_new_run(self):
        with pytest.raises(DagRunTriggerException):
            self._operator().execute(context={"ti": mock.MagicMock(spec=RuntimeTaskInstance)})


# TODO: To be removed once the provider drops support for Airflow 2
@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow 2")
class TestDagRunOperatorAF2:
    """Test TriggerDagRunOperator for Airflow 2."""

    def setup_method(self):
        # Airflow relies on reading the DAG from disk when triggering it.
        # Therefore write a temp file holding the DAG to trigger.
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            self._tmpfile = f.name
            f.write(DAG_SCRIPT)
            f.flush()
        self.f_name = f.name

        self.dag_model = DagModel(dag_id=TRIGGERED_DAG_ID, fileloc=self._tmpfile)
        with create_session() as session:
            session.add(self.dag_model)
            session.commit()

    def teardown_method(self):
        """Cleanup state after testing in DB."""
        with create_session() as session:
            session.execute(delete(Log).where(Log.dag_id == TEST_DAG_ID))
            for dbmodel in [DagModel, DagRun, TaskInstance]:
                session.execute(delete(dbmodel).where(dbmodel.dag_id.in_([TRIGGERED_DAG_ID, TEST_DAG_ID])))

    def test_trigger_dagrun(self, dag_maker, mock_supervisor_comms):
        """Test TriggerDagRunOperator."""
        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
                task = TriggerDagRunOperator(
                    task_id="test_task", trigger_dag_id=TRIGGERED_DAG_ID, note="Test note", run_after=None
                )
            with mock.patch.object(task.log, "warning", autospec=True) as mock_warning:
                dag_maker.sync_dagbag_to_db()
                parse_and_sync_to_db(self.f_name)
                dag_maker.create_dagrun()
                task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

            dagrun = dag_maker.session.scalar(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID))
            unsupported_params = ["run_after", "note"]
            assert mock_warning.mock_calls == [
                mock.call(
                    "The following parameters are not supported in Airflow 2.x and will be ignored: %s",
                    ", ".join(unsupported_params),
                )
            ]
            assert dagrun.run_type == DagRunType.MANUAL
            assert dagrun.run_id == DagRun.generate_run_id(DagRunType.MANUAL, dagrun.logical_date)

    def test_trigger_dagrun_does_not_warn_for_default_unsupported_params(
        self, dag_maker, mock_supervisor_comms
    ):
        """Test TriggerDagRunOperator does not warn for unsupported params when they are not provided."""
        with time_machine.travel("2025-02-18T08:04:46Z", tick=False):
            with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
                task = TriggerDagRunOperator(task_id="test_task", trigger_dag_id=TRIGGERED_DAG_ID)
            with mock.patch.object(task.log, "warning", autospec=True) as mock_warning:
                dag_maker.sync_dagbag_to_db()
                parse_and_sync_to_db(self.f_name)
                dag_maker.create_dagrun()
                task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

            mock_warning.assert_not_called()

    def test_explicitly_provided_trigger_run_id_is_saved_as_attr(self, dag_maker, session):
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task", trigger_dag_id=TRIGGERED_DAG_ID, trigger_run_id="test_run_id"
            )
            assert task.trigger_run_id == "test_run_id"
        dag_maker.create_dagrun()
        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        assert task.trigger_run_id == "test_run_id"

    def test_extra_operator_link(self, dag_maker, session):
        """Asserts whether the correct extra links url will be created."""
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task", trigger_dag_id=TRIGGERED_DAG_ID, trigger_run_id="test_run_id"
            )
        dag_maker.create_dagrun()
        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        triggering_ti = session.scalar(
            select(TaskInstance).where(
                TaskInstance.task_id == task.task_id, TaskInstance.dag_id == task.dag_id
            )
        )

        with mock.patch(
            "airflow.utils.helpers.build_airflow_url_with_query", autospec=True
        ) as mock_build_url:
            # This is equivalent of a task run calling this and pushing to xcom
            task.operator_extra_links[0].get_link(operator=task, ti_key=triggering_ti.key)
            assert mock_build_url.called
        args, _ = mock_build_url.call_args
        expected_args = {
            "dag_id": TRIGGERED_DAG_ID,
            "dag_run_id": "test_run_id",
        }
        assert expected_args in args

    @mock.patch(f"{TRIGGER_OP_PATH}.XCom.get_value", autospec=True)
    def test_extra_operator_link_with_dynamic_dag_id(self, mock_xcom_get_value, dag_maker, session):
        """Operator link uses the resolved ``dag_id`` from XCom when available (AF2)."""
        from airflow.providers.standard.operators.trigger_dagrun import XCOM_DAG_ID, XCOM_RUN_ID

        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id="test_run_id",
            )
        dag_maker.create_dagrun()
        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        triggering_ti = session.scalar(
            select(TaskInstance).where(
                TaskInstance.task_id == task.task_id, TaskInstance.dag_id == task.dag_id
            )
        )
        assert triggering_ti is not None

        def _get_value(ti_key, key):
            if key == XCOM_DAG_ID:
                return "dynamic_dag_id"
            if key == XCOM_RUN_ID:
                return "test_run_id"
            return None

        mock_xcom_get_value.side_effect = _get_value

        with mock.patch(
            "airflow.utils.helpers.build_airflow_url_with_query", autospec=True
        ) as mock_build_url:
            task.operator_extra_links[0].get_link(operator=task, ti_key=triggering_ti.key)
            assert mock_build_url.called
        args, _ = mock_build_url.call_args
        # Should use the dag_id resolved from XCom, not the operator attribute.
        expected_args = {
            "dag_id": "dynamic_dag_id",
            "dag_run_id": "test_run_id",
        }
        assert expected_args in args

    def test_trigger_dagrun_with_logical_date(self, dag_maker):
        """Test TriggerDagRunOperator with custom logical_date."""
        custom_logical_date = timezone.datetime(2021, 1, 2, 3, 4, 5)
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_trigger_dagrun_with_logical_date",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=custom_logical_date,
            )
        dag_maker.create_dagrun()
        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        with create_session() as session:
            dagrun = session.scalar(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID))
            assert dagrun.run_type == DagRunType.MANUAL
            assert dagrun.logical_date == custom_logical_date
            assert dagrun.run_id == DagRun.generate_run_id(DagRunType.MANUAL, custom_logical_date)

    def test_trigger_dagrun_twice(self, dag_maker):
        """Test TriggerDagRunOperator with custom logical_date."""
        utc_now = timezone.utcnow()
        run_id = f"manual__{utc_now.isoformat()}"
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_trigger_dagrun_with_logical_date",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id=run_id,
                logical_date=utc_now,
                poke_interval=1,
                reset_dag_run=True,
                wait_for_completion=True,
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()
        dag_run = DagRun(
            dag_id=TRIGGERED_DAG_ID,
            execution_date=utc_now,
            state=DagRunState.SUCCESS,
            run_type="manual",
            run_id=run_id,
        )
        dag_maker.session.add(dag_run)
        dag_maker.session.commit()
        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        dagruns = dag_maker.session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
        assert len(dagruns) == 1
        triggered_dag_run = dagruns[0]
        assert triggered_dag_run.run_type == DagRunType.MANUAL
        assert triggered_dag_run.logical_date == utc_now

    def test_trigger_dagrun_with_scheduled_dag_run(self, dag_maker, mock_supervisor_comms):
        """Test TriggerDagRunOperator with custom logical_date and scheduled dag_run."""
        utc_now = timezone.utcnow()
        run_id = f"scheduled__{utc_now.isoformat()}"
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_trigger_dagrun_with_logical_date",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id=run_id,
                logical_date=utc_now,
                poke_interval=1,
                reset_dag_run=True,
                wait_for_completion=True,
            )
        dag_maker.create_dagrun()
        run_id = f"scheduled__{utc_now.isoformat()}"
        dag_run = DagRun(
            dag_id=TRIGGERED_DAG_ID,
            execution_date=utc_now,
            state=DagRunState.SUCCESS,
            run_type="scheduled",
            run_id=run_id,
        )
        dag_maker.session.add(dag_run)
        dag_maker.session.commit()
        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        dagruns = dag_maker.session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
        assert len(dagruns) == 1
        triggered_dag_run = dagruns[0]
        assert triggered_dag_run.logical_date == utc_now

    def test_trigger_dagrun_with_reset_dag_run_false(self, dag_maker):
        """Test TriggerDagRunOperator without reset_dag_run."""
        logical_date = DEFAULT_DATE
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id=None,
                logical_date=None,
                reset_dag_run=False,
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()
        task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)
        task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 2

    @pytest.mark.parametrize(
        ("trigger_run_id", "trigger_logical_date"),
        [
            (None, DEFAULT_DATE),
            ("dummy_run_id", None),
            ("dummy_run_id", DEFAULT_DATE),
        ],
    )
    def test_trigger_dagrun_with_reset_dag_run_false_fail(
        self, trigger_run_id, trigger_logical_date, dag_maker
    ):
        """Test TriggerDagRunOperator without reset_dag_run but triggered dag fails."""
        logical_date = DEFAULT_DATE
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id=trigger_run_id,
                logical_date=trigger_logical_date,
                reset_dag_run=False,
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()
        task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)

        with pytest.raises(DagRunAlreadyExists):
            task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)

    def test_trigger_dagrun_with_skip_when_already_exists(self, dag_maker):
        """Test TriggerDagRunOperator with skip_when_already_exists."""
        logical_date = DEFAULT_DATE
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id="dummy_run_id",
                reset_dag_run=False,
                skip_when_already_exists=True,
            )
        dr: DagRun = dag_maker.create_dagrun()
        task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)
        assert dr.get_task_instance("test_task").state == TaskInstanceState.SUCCESS
        task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)
        assert dr.get_task_instance("test_task").state == TaskInstanceState.SKIPPED

    @pytest.mark.parametrize(
        ("trigger_run_id", "trigger_logical_date", "expected_dagruns_count"),
        [
            (None, DEFAULT_DATE, 1),
            (None, None, 2),
            ("dummy_run_id", DEFAULT_DATE, 1),
            ("dummy_run_id", None, 1),
        ],
    )
    def test_trigger_dagrun_with_reset_dag_run_true(
        self, trigger_run_id, trigger_logical_date, expected_dagruns_count, dag_maker
    ):
        """Test TriggerDagRunOperator with reset_dag_run."""
        logical_date = DEFAULT_DATE
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id=trigger_run_id,
                logical_date=trigger_logical_date,
                reset_dag_run=True,
            )
        dag_maker.create_dagrun()
        task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)
        task.run(start_date=logical_date, end_date=logical_date, ignore_ti_state=True)

        with create_session() as session:
            dag_runs = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dag_runs) == expected_dagruns_count
            assert dag_runs[0].external_trigger

    def test_trigger_dagrun_with_wait_for_completion_true(self, dag_maker):
        """Test TriggerDagRunOperator with wait_for_completion."""
        logical_date = DEFAULT_DATE
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=logical_date,
                wait_for_completion=True,
                poke_interval=10,
                allowed_states=[DagRunState.QUEUED],
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()
        task.run(start_date=logical_date, end_date=logical_date)

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 1

    def test_trigger_dagrun_with_wait_for_completion_true_fail(self, dag_maker):
        """Test TriggerDagRunOperator with wait_for_completion but triggered dag fails."""
        logical_date = DEFAULT_DATE
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=logical_date,
                wait_for_completion=True,
                poke_interval=10,
                failed_states=[DagRunState.QUEUED],
            )
        dag_maker.create_dagrun()
        with pytest.raises(AirflowException):
            task.run(start_date=logical_date, end_date=logical_date)

    def test_trigger_dagrun_with_wait_for_completion_true_defer_false(self, dag_maker):
        """Test TriggerDagRunOperator with wait_for_completion."""
        logical_date = DEFAULT_DATE
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=logical_date,
                wait_for_completion=True,
                poke_interval=10,
                allowed_states=[DagRunState.QUEUED],
                deferrable=False,
            )
        dag_maker.create_dagrun()
        task.run(start_date=logical_date, end_date=logical_date)

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 1

    def test_trigger_dagrun_with_wait_for_completion_true_defer_true(self, dag_maker):
        """Test TriggerDagRunOperator with wait_for_completion."""
        logical_date = DEFAULT_DATE
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=logical_date,
                wait_for_completion=True,
                poke_interval=10,
                allowed_states=[DagRunState.QUEUED],
                deferrable=True,
                trigger_run_id=DEFAULT_RUN_ID,
            )
        dag_maker.create_dagrun()

        task.run(start_date=logical_date, end_date=logical_date)

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 1
        trigger = DagStateTrigger(
            dag_id="down_stream",
            execution_dates=[DEFAULT_DATE],
            run_ids=[DEFAULT_RUN_ID],
            poll_interval=20,
            states=["success", "failed"],
        )

        task.execute_complete(context={}, event=trigger.serialize())

    def test_trigger_dagrun_with_wait_for_completion_true_defer_true_failure(self, dag_maker):
        """Test TriggerDagRunOperator wait_for_completion dag run in non defined state."""
        logical_date = DEFAULT_DATE
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=logical_date,
                wait_for_completion=True,
                poke_interval=10,
                allowed_states=[DagRunState.SUCCESS],
                deferrable=True,
                trigger_run_id=DEFAULT_RUN_ID,
            )
        dag_maker.create_dagrun()

        task.run(start_date=logical_date, end_date=logical_date)

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 1

        trigger = DagStateTrigger(
            dag_id="down_stream",
            execution_dates=[DEFAULT_DATE],
            run_ids=[DEFAULT_RUN_ID],
            poll_interval=20,
            states=["success", "failed"],
        )
        with pytest.raises(AirflowException, match="which is not in"):
            task.execute_complete(
                context={},
                event=trigger.serialize(),
            )

    def test_trigger_dagrun_with_wait_for_completion_true_defer_true_failure_2(self, dag_maker):
        """Test TriggerDagRunOperator  wait_for_completion dag run in failed state."""
        logical_date = DEFAULT_DATE
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=logical_date,
                wait_for_completion=True,
                poke_interval=10,
                allowed_states=[DagRunState.SUCCESS],
                failed_states=[DagRunState.QUEUED],
                deferrable=True,
                trigger_run_id=DEFAULT_RUN_ID,
            )
        dag_maker.create_dagrun()

        task.run(start_date=logical_date, end_date=logical_date)

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 1

        trigger = DagStateTrigger(
            dag_id="down_stream",
            execution_dates=[DEFAULT_DATE],
            run_ids=[DEFAULT_RUN_ID],
            poll_interval=20,
            states=["success", "failed"],
        )

        with pytest.raises(AirflowException, match="failed with failed state"):
            task.execute_complete(context={}, event=trigger.serialize())

    @pytest.mark.parametrize(
        "trigger_logical_date",
        [
            pytest.param(DEFAULT_DATE, id=f"logical_date={DEFAULT_DATE}"),
            pytest.param(None, id="logical_date=None"),
        ],
    )
    def test_dagstatetrigger_run_id(self, trigger_logical_date, dag_maker):
        """Ensure that the DagStateTrigger is called with the triggered DAG's run id."""
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                logical_date=trigger_logical_date,
                wait_for_completion=True,
                poke_interval=5,
                allowed_states=[DagRunState.QUEUED],
                deferrable=True,
            )
        dag_maker.create_dagrun()

        mock_task_defer = mock.create_autospec(task.defer, side_effect=task.defer)
        with mock.patch.object(task, "defer", mock_task_defer), pytest.raises(TaskDeferred):
            task.execute({"task_instance": mock.MagicMock(spec=["xcom_push"])})

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 1

        assert mock_task_defer.call_args_list[0].kwargs["trigger"].run_ids == [dagruns[0].run_id]

    def test_dagstatetrigger_run_id_with_clear_and_reset(self, dag_maker):
        """Check DagStateTrigger is called with the triggered DAG's run_id on subsequent defers."""
        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id="custom_run_id",
                wait_for_completion=True,
                poke_interval=5,
                allowed_states=[DagRunState.QUEUED],
                deferrable=True,
                reset_dag_run=True,
            )
        dag_maker.create_dagrun()

        mock_task_defer = mock.create_autospec(task.defer, side_effect=task.defer)
        with mock.patch.object(task, "defer", mock_task_defer), pytest.raises(TaskDeferred):
            task.execute({"task_instance": mock.MagicMock(spec=["xcom_push"])})

        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            run_id = dagruns[0].run_id
            assert len(dagruns) == 1

        assert mock_task_defer.call_args_list[0].kwargs["trigger"].run_ids == [run_id]

        # Simulate the TriggerDagRunOperator task being cleared (aka executed again). A DagRunAlreadyExists
        # exception should be raised because of the previous DAG run.
        with (
            mock.patch.object(task, "defer", mock_task_defer),
            pytest.raises((DagRunAlreadyExists, TaskDeferred)),
        ):
            task.execute({"task_instance": mock.MagicMock(spec=["xcom_push"])})

        # Still only one DAG run should exist for the triggered DAG since the DAG will be cleared since the
        # TriggerDagRunOperator task is configured with `reset_dag_run=True`.
        with create_session() as session:
            dagruns = session.scalars(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID)).all()
            assert len(dagruns) == 1

        # The second DagStateTrigger call should still use the original `logical_date` value.
        assert mock_task_defer.call_args_list[1].kwargs["trigger"].run_ids == [run_id]

    def test_trigger_dagrun_with_fail_when_dag_is_paused(self, dag_maker, session):
        """Test TriggerDagRunOperator with fail_when_dag_is_paused set to True."""
        session.execute(
            update(DagModel).where(DagModel.dag_id == self.dag_model.dag_id).values(is_paused=True)
        )
        session.commit()

        with dag_maker(
            TEST_DAG_ID, default_args={"owner": "airflow", "start_date": DEFAULT_DATE}, serialized=True
        ):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                trigger_run_id="dummy_run_id",
                reset_dag_run=False,
                fail_when_dag_is_paused=True,
            )
        dag_maker.create_dagrun()
        with pytest.raises(AirflowException, match=f"^Dag {TRIGGERED_DAG_ID} is paused$"):
            task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE)

    @pytest.mark.parametrize("original_conf", (None, {}, {"foo": "bar"}))
    @mock.patch(f"{TRIGGER_OP_PATH}.safe_inject_openlineage_properties_into_dagrun_conf", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_disabled_with_explicit_false_arg(
        self, mock_inject, original_conf, dag_maker
    ):
        """Test that conf is not modified when openlineage_inject_parent_info=False."""
        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
                openlineage_inject_parent_info=False,
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()

        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        # Injection function should not be called
        mock_inject.assert_not_called()

        # Verify conf was not modified by checking the triggered DAG run
        with create_session() as session:
            dagrun = session.scalar(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID))
            assert dagrun.conf == (original_conf if original_conf is not None else {})

    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_disabled_when_ol_not_accessible(
        self, mock_is_accessible, dag_maker
    ):
        """Test that conf is not modified when OpenLineage provider is not accessible."""
        original_conf = {"foo": "bar"}
        # Simulate OL provider being disabled/not accessible
        mock_is_accessible.return_value = False

        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            # openlineage_inject_parent_info defaults to True
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()

        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        # Verify conf was not modified
        with create_session() as session:
            dagrun = session.scalar(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID))
            assert dagrun.conf == original_conf

    @pytest.mark.parametrize(
        ("provider_version", "should_modify"),
        [
            ("2.7.0", False),  # Below minimum - conf not modified
            ("2.7.9", False),  # Below minimum - conf not modified
            ("2.8.0", True),  # Exactly minimum - conf modified
            ("2.8.1", True),  # Above minimum - conf modified
        ],
    )
    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    @mock.patch("importlib.metadata.version", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_disabled_for_older_ol_providers(
        self, mock_version, mock_is_accessible, provider_version, should_modify, dag_maker
    ):
        """Test that conf is only modified when OpenLineage provider version is sufficient."""
        original_conf = {"foo": "bar"}
        ol_parent_info = {
            "parentRunId": "test-run-id",
            "parentJobName": "test-job",
            "parentJobNamespace": "test-ns",
            "rootParentRunId": "test-root-run-id",
            "rootParentJobName": "test-root-job",
            "rootParentJobNamespace": "test-root-ns",
        }
        injected_conf = {
            "foo": "bar",
            "openlineage": ol_parent_info,
        }

        def _mock_version(package):
            if package == "apache-airflow-providers-openlineage":
                return provider_version
            raise Exception(f"Unexpected package: {package}")

        mock_version.side_effect = _mock_version
        mock_is_accessible.return_value = True

        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()

        if should_modify:
            # When version is sufficient, mock _get_openlineage_parent_info to return data
            with mock.patch(
                f"{OL_UTILS_PATH}._get_openlineage_parent_info", return_value=ol_parent_info, autospec=True
            ):
                task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)
        else:
            # When version is insufficient, _get_openlineage_parent_info will raise
            task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        with create_session() as session:
            dagrun = session.scalar(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID))
            if should_modify:
                # When version is sufficient, conf should be modified
                assert dagrun.conf == injected_conf
            else:
                # When version is insufficient, conf should remain unchanged
                assert dagrun.conf == original_conf

    @pytest.mark.parametrize(
        "exception",
        [
            Exception("Generic error during injection"),
            ValueError("Invalid data format"),
            RuntimeError("Runtime issue"),
        ],
    )
    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_preserves_conf_on_exception(
        self, mock_is_accessible, exception, dag_maker
    ):
        """Test that original conf is preserved when any exception occurs during injection."""
        original_conf = {"foo": "bar"}
        mock_is_accessible.return_value = True

        # Simulate any exception during injection (version check failure, runtime error, etc.)
        with mock.patch(
            f"{OL_UTILS_PATH}._inject_openlineage_parent_info_to_dagrun_conf",
            side_effect=exception,
            autospec=True,
        ):
            with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
                task = TriggerDagRunOperator(
                    task_id="test_task",
                    trigger_dag_id=TRIGGERED_DAG_ID,
                    conf=original_conf,
                )
            dag_maker.sync_dagbag_to_db()
            parse_and_sync_to_db(self.f_name)
            dag_maker.create_dagrun()

            task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

            # Verify conf was not modified when any exception occurs during injection
            with create_session() as session:
                dagrun = session.scalar(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID))
                assert dagrun.conf == original_conf

    @pytest.mark.parametrize("original_conf", (None, {}, {"foo": "bar"}))
    @mock.patch(f"{OL_UTILS_PATH}._is_openlineage_provider_accessible", autospec=True)
    @mock.patch(f"{OL_UTILS_PATH}._get_openlineage_parent_info", autospec=True)
    def test_trigger_dagrun_conf_openlineage_injection_valid_data(
        self, mock_get_parent_info, mock_is_accessible, original_conf, dag_maker
    ):
        """Test that OpenLineage injection works when OL is available and flag is True."""
        ol_parent_info = {
            "rootParentRunId": "22222222-2222-2222-2222-222222222222",
            "rootParentJobNamespace": "rootns",
            "rootParentJobName": "rootjob",
            "parentRunId": "33333333-3333-3333-3333-333333333333",
            "parentJobNamespace": "parentns",
            "parentJobName": "parentjob",
        }
        injected_conf = {
            **(original_conf or {}),
            "openlineage": ol_parent_info,
        }
        mock_is_accessible.return_value = True
        mock_get_parent_info.return_value = ol_parent_info

        with dag_maker(TEST_DAG_ID, default_args={"start_date": DEFAULT_DATE}, serialized=True):
            task = TriggerDagRunOperator(
                task_id="test_task",
                trigger_dag_id=TRIGGERED_DAG_ID,
                conf=original_conf,
            )
        dag_maker.sync_dagbag_to_db()
        parse_and_sync_to_db(self.f_name)
        dag_maker.create_dagrun()

        task.run(start_date=DEFAULT_DATE, end_date=DEFAULT_DATE, ignore_ti_state=True)

        # Verify conf contains injected OpenLineage metadata
        with create_session() as session:
            dagrun = session.scalar(select(DagRun).where(DagRun.dag_id == TRIGGERED_DAG_ID))
            assert dagrun.conf == injected_conf
            # Verify _get_openlineage_parent_info was called
            mock_get_parent_info.assert_called_once()
