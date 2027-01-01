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
import os
import threading
import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import Future, ProcessPoolExecutor
from contextlib import suppress
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest import mock
from unittest.mock import MagicMock, call, patch

import pandas as pd
import pytest
import time_machine
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import Dataset as OpenLineageDataset
from openlineage.client.transport import ConsoleTransport
from openlineage.client.transport.console import ConsoleConfig
from uuid6 import uuid7

from airflow.models import DAG, DagRun, TaskInstance
from airflow.providers.common.compat.sdk import (
    AirflowTaskTimeout,
    BaseOperator,
    BaseSensorOperator,
    timezone,
)
from airflow.providers.openlineage.extractors.base import OperatorLineage
from airflow.providers.openlineage.plugins.adapter import OpenLineageAdapter
from airflow.providers.openlineage.plugins.listener import (
    OpenLineageListener,
    _AssetWatcherEventEmitter,
    _get_task_end_date,
)
from airflow.providers.openlineage.plugins.macros import lineage_run_id
from airflow.providers.openlineage.utils.emission_policy import EmissionPolicy
from airflow.providers.openlineage.utils.selective_enable import disable_lineage, enable_lineage
from airflow.utils import types
from airflow.utils.state import DagRunState, State

from tests_common.test_utils.compat import EmptyOperator, PythonOperator
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import create_scheduler_dag
from tests_common.test_utils.db import clear_db_runs
from tests_common.test_utils.taskinstance import create_task_instance
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)

EXPECTED_TRY_NUMBER_1 = 1

TRY_NUMBER_BEFORE_EXECUTION = 0
TRY_NUMBER_RUNNING = 0
TRY_NUMBER_FAILED = 0
TRY_NUMBER_SUCCESS = 0
TRY_NUMBER_AFTER_EXECUTION = 0

if AIRFLOW_V_3_4_PLUS:
    from airflow.sdk import TaskGroup, task_group
    from airflow.sdk.api.datamodels._generated import LoopContext, LoopDecisionPayload
    from airflow.sdk.definitions._internal.loop import create_loop

if TYPE_CHECKING:
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance


class TemplateOperator(BaseOperator):
    template_fields = ["df"]

    def __init__(self, df, *args, **kwargs):
        self.df = df
        super().__init__(*args, **kwargs)

    def execute(self, context):
        return self.df


def render_df():
    return pd.DataFrame({"col": [1, 2]})


def regular_call(self, callable, callable_name, use_fork):
    callable()


def direct_submit_call(self, callable, *args, **kwargs):
    """Synchronous stand-in for ``OpenLineageListener.submit_callable``.

    Bypasses the ``ProcessPoolExecutor`` so tests can assert against mocked
    adapter methods without hitting pickling of ``unittest.mock.Mock``.
    The module-level pool wrappers pass adapter method *names* and resolve them
    on the per-process adapter; here we resolve them on this listener's adapter
    instead, so assertions against mocked adapter methods keep working. For
    ``_emit_manual_state_change_event`` this also skips its ``Stats.gauge``
    side effect (which would try to ``Serde.to_json`` a ``MagicMock`` return).
    """
    from airflow.providers.openlineage.plugins.listener import (
        _emit_manual_state_change_event,
        _run_adapter_method,
    )

    if callable is _emit_manual_state_change_event:
        adapter_method_name, _stats_key, *_ = args
        return getattr(self.adapter, adapter_method_name)(**kwargs)
    if callable is _run_adapter_method:
        adapter_method_name, *rest = args
        return getattr(self.adapter, adapter_method_name)(*rest, **kwargs)
    return callable(*args, **kwargs)


class MockExecutor:
    def __init__(self, *args, **kwargs):
        self.submitted = False
        self.succeeded = False
        self.result = None

    def submit(self, fn, /, *args, **kwargs):
        self.submitted = True
        try:
            fn(*args, **kwargs)
            self.succeeded = True
        except Exception:
            pass
        return MagicMock()

    def shutdown(self, *args, **kwargs):
        print("Shutting down")


def _probe_process_adapter():
    """Return (pid, adapter id) from inside a pool worker; module-level so it is picklable."""
    import os

    from airflow.providers.openlineage.plugins.listener import _get_process_adapter

    return os.getpid(), id(_get_process_adapter())


class TestProcessAdapterReuse:
    def test_process_adapter_reused_across_pool_submissions(self):
        """
        A pool worker must reuse one adapter (hence one client/transport set) across events.

        Regression test: submitting bound adapter methods pickled a fresh adapter per event,
        making the worker build a new OpenLineageClient (and transport worker threads that are
        never closed) for every DAG-run state change, leaking threads in the scheduler.
        """
        from concurrent.futures import ProcessPoolExecutor

        with ProcessPoolExecutor(max_workers=1) as pool:
            pid_first, adapter_id_first = pool.submit(_probe_process_adapter).result(timeout=60)
            pid_second, adapter_id_second = pool.submit(_probe_process_adapter).result(timeout=60)

        assert pid_first == pid_second
        assert adapter_id_first == adapter_id_second

    @patch("airflow.providers.openlineage.plugins.listener.Stats")
    @patch("airflow.providers.openlineage.plugins.listener.Serde")
    @patch("airflow.providers.openlineage.plugins.listener._get_process_adapter")
    def test_pool_wrappers_return_nothing(self, mock_get_adapter, mock_serde, mock_stats):
        """The emitted event must not be pickled back to the parent.

        An event the pickler chokes on would fail the future and be reported as a submission
        failure, even though the emission itself succeeded.
        """
        from airflow.providers.openlineage.plugins.listener import (
            _emit_manual_state_change_event,
            _run_adapter_method,
        )

        assert _run_adapter_method("dag_started", dag_id="dag") is None
        assert _emit_manual_state_change_event("fail_task", "ol.event.size.fail.op") is None

        mock_get_adapter.return_value.dag_started.assert_called_once_with(dag_id="dag")
        mock_get_adapter.return_value.fail_task.assert_called_once_with()


class TestExecutorInitializer:
    """Tests for _executor_initializer function."""

    @patch("airflow.settings.configure_orm")
    def test_executor_initializer_calls_configure_orm(self, mock_configure_orm):
        """Test that _executor_initializer always calls settings.configure_orm().

        This test runs on all Airflow versions to ensure ORM initialization always happens.
        """
        from airflow.providers.openlineage.plugins.listener import _executor_initializer

        _executor_initializer()

        mock_configure_orm.assert_called_once()

    @pytest.mark.skipif(AIRFLOW_V_3_2_PLUS, reason="Testing older Airflow behavior")
    @patch("airflow.settings.configure_orm")
    @patch("airflow.providers.openlineage.plugins.listener.Stats")
    def test_executor_initializer_skips_stats_on_older_af(self, mock_stats, mock_configure_orm):
        """Test that _executor_initializer skips Stats initialization on Airflow < 3.2."""
        from airflow.providers.openlineage.plugins.listener import _executor_initializer

        _executor_initializer()

        # configure_orm should be called
        mock_configure_orm.assert_called_once()
        # But Stats.initialize should NOT be called (early return)
        mock_stats.initialize.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Airflow 3.2+ tests")
    @patch("airflow.settings.configure_orm")
    @patch("airflow.providers.openlineage.plugins.listener.Stats")
    def test_executor_initializer_initializes_stats_on_af32(self, mock_stats, mock_configure_orm):
        """Test that _executor_initializer initializes Stats on Airflow 3.2+."""
        from airflow.providers.openlineage.plugins.listener import _executor_initializer

        with patch("airflow.observability.metrics.stats_utils.get_stats_factory") as mock_get_factory:
            mock_get_factory.return_value = MagicMock()

            _executor_initializer()

            mock_configure_orm.assert_called_once()
            mock_stats.initialize.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Airflow 3.2+ tests")
    @patch("airflow.settings.configure_orm")
    @patch("airflow.providers.openlineage.plugins.listener.Stats")
    def test_executor_initializer_stats_fallback_on_type_error(self, mock_stats, mock_configure_orm):
        """Test that _executor_initializer falls back to old Stats.initialize signature on TypeError."""
        from airflow.providers.openlineage.plugins.listener import _executor_initializer

        with patch("airflow.observability.metrics.stats_utils.get_stats_factory") as mock_get_factory:
            mock_get_factory.return_value = MagicMock()
            # First call to Stats.initialize raises TypeError (old signature not supported)
            # Second call succeeds (using the fallback)
            mock_stats.initialize.side_effect = [TypeError("unexpected keyword argument"), None]

            _executor_initializer()

            # Both calls to Stats.initialize should happen
            assert mock_stats.initialize.call_count == 2
            # get_stats_factory should be called twice: once for new signature, once for fallback
            assert mock_get_factory.call_count == 2
            # Second call should pass Stats as argument
            mock_get_factory.assert_called_with(mock_stats)

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Airflow 3.2+ tests")
    @patch("airflow.settings.configure_orm")
    @patch("airflow.providers.openlineage.plugins.listener.Stats")
    def test_executor_initializer_exception_does_not_break(self, mock_stats, mock_configure_orm):
        """Test that _executor_initializer doesn't break on exception and logs warning."""
        from airflow.providers.openlineage.plugins.listener import _executor_initializer

        with patch("airflow.observability.metrics.stats_utils.get_stats_factory") as mock_get_factory:
            # Make stats_utils.get_stats_factory raise an exception
            mock_get_factory.side_effect = RuntimeError("stats initialization failed")

            # Should not raise, exception should be caught and logged
            _executor_initializer()

            # configure_orm should still have been called
            mock_configure_orm.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Airflow 3.2+ tests")
    @patch("airflow.settings.configure_orm")
    def test_executor_initializer_with_real_stats(self, mock_configure_orm):
        """Integration test that calls real stats code to catch API changes.

        This test ensures that the stats initialization code remains compatible
        with the actual airflow.observability.metrics.stats_utils implementation.
        If the stats API changes in the future, this test will fail and alert
        developers to update the initializer accordingly.

        Note: configure_orm is mocked to avoid side effects; only stats code is real.
        """
        from airflow.providers.openlineage.plugins.listener import _executor_initializer

        # Call with real stats code (not mocked), but ORM initialization mocked
        # Should not raise and configure_orm should be called
        _executor_initializer()

        mock_configure_orm.assert_called_once()


def _build_fake_task_run_id(dag_id, task_id, try_number, logical_date, map_index):
    return f"{logical_date.isoformat()}.{dag_id}.{task_id}.{try_number}.{map_index}"


@pytest.fixture
def task_run_id_builder():
    """Patch how a task's runId is built outside a loop, with a readable fake that keeps its inputs."""
    with mock.patch(
        "airflow.providers.openlineage.utils.utils.build_task_instance_ol_run_id",
        autospec=True,
        side_effect=_build_fake_task_run_id,
    ) as builder:
        yield builder


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 tests")
class TestOpenLineageListenerAirflow2:
    @pytest.fixture(autouse=True)
    def _use_task_run_id_builder(self, task_run_id_builder):
        self.build_task_run_id = task_run_id_builder

    @patch("airflow.models.TaskInstance.xcom_push")
    @patch("airflow.models.BaseOperator.render_template")
    def test_listener_does_not_change_task_instance(self, render_mock, xcom_push_mock):
        render_mock.return_value = render_df()
        date = timezone.datetime(2022, 1, 1)
        dag = DAG(
            "test",
            schedule=None,
            start_date=date,
            user_defined_macros={"render_df": render_df},
            params={"df": {"col": [1, 2]}},
        )
        t = TemplateOperator(task_id="template_op", dag=dag, do_xcom_push=True, df=dag.param("df"))
        run_id = str(uuid.uuid1())
        dag.create_dagrun(
            run_id=run_id,
            data_interval=(date, date),
            run_type=types.DagRunType.MANUAL,
            state=DagRunState.RUNNING,
        )
        ti = TaskInstance(t, run_id=run_id)
        ti.check_and_change_state_before_execution()  # make listener hook on running event
        ti._run_raw_task()

        # check if task returns the same DataFrame
        pd.testing.assert_frame_equal(xcom_push_mock.call_args.kwargs["value"], render_df())

        # check if render_template method always get the same unrendered field
        assert not isinstance(render_mock.call_args.args[0], pd.DataFrame)

    def _setup_mock_listener(self, mock_listener: mock.Mock, captured_try_numbers: dict[str, int]) -> None:
        """Sets up the mock listener with side effects to capture try numbers for different task instance events.

        :param mock_listener: The mock object for the listener manager.
        :param captured_try_numbers: A dictionary to store captured try numbers keyed by event names.

        This function iterates through specified event names and sets a side effect on the corresponding
        method of the listener manager's hook. The side effect is a nested function that captures the try number
        of the task instance when the method is called.

        :Example:

            captured_try_numbers = {}
            mock_listener = Mock()
            _setup_mock_listener(mock_listener, captured_try_numbers)
            # After running a task, captured_try_numbers will have the try number captured at the moment of
            execution for specified methods. F.e. {"running": 1, "success": 2} for on_task_instance_running and
            on_task_instance_success methods.
        """

        def capture_try_number(method_name):
            def inner(*args, **kwargs):
                captured_try_numbers[method_name] = kwargs["task_instance"].try_number

            return inner

        for event in ["running", "success", "failed"]:
            getattr(
                mock_listener.return_value.hook, f"on_task_instance_{event}"
            ).side_effect = capture_try_number(event)

    def _create_test_dag_and_task(
        self, python_callable: Callable, scenario_name: str
    ) -> tuple[DagRun, TaskInstance]:
        """Creates a test DAG and a task for a custom test scenario.

        :param python_callable: The Python callable to be executed by the PythonOperator.
        :param scenario_name: The name of the test scenario, used to uniquely name the DAG and task.

        :return: TaskInstance: The created TaskInstance object.

        This function creates a DAG and a PythonOperator task with the provided
        python_callable. It generates a unique run ID and creates a DAG run. This
        setup is useful for testing different scenarios in Airflow tasks.

            :Example:

                def sample_callable(**kwargs):
                    print("Hello World")

            task_instance = _create_test_dag_and_task(sample_callable, "sample_scenario")
            # Use task_instance to simulate running a task in a test.
        """
        date = timezone.datetime(2022, 1, 1)
        dag = DAG(
            f"test_{scenario_name}",
            schedule=None,
            start_date=date,
        )
        t = PythonOperator(task_id=f"test_task_{scenario_name}", dag=dag, python_callable=python_callable)
        run_id = str(uuid.uuid1())
        dagrun = create_scheduler_dag(dag).create_dagrun(
            run_id=run_id,
            data_interval=(date, date),
            run_type=types.DagRunType.MANUAL,
            state=DagRunState.RUNNING,
            execution_date=date,  # type: ignore
        )
        if AIRFLOW_V_3_0_PLUS:
            assert dagrun.created_dag_version_id is not None
            task_instance = create_task_instance(
                t,
                run_id=run_id,
                dag_version_id=dagrun.created_dag_version_id,
            )
        else:
            task_instance = TaskInstance(t, run_id=run_id)  # type: ignore
        return dagrun, task_instance

    def _create_listener_and_task_instance(self) -> tuple[OpenLineageListener, TaskInstance]:
        """Creates and configures an OpenLineageListener instance and a mock TaskInstance for testing.

        :return: A tuple containing the configured OpenLineageListener and TaskInstance.

        This function instantiates an OpenLineageListener, sets up its required properties with mock objects, and
        creates a mock TaskInstance with predefined attributes. This setup is commonly used for testing the
        interaction between an OpenLineageListener and a TaskInstance in Airflow.

        :Example:

            listener, task_instance = _create_listener_and_task_instance()
            # Now you can use listener and task_instance in your tests to simulate their interaction.
        """

        def mock_dag_id(dag_id, logical_date, clear_number):
            return f"{logical_date.isoformat()}.{dag_id}.{clear_number}"

        listener = OpenLineageListener()
        listener.extractor_manager = mock.Mock()

        metadata = mock.Mock()
        metadata.run_facets = {"run_facet": 1}
        listener.extractor_manager.extract_metadata.return_value = metadata

        adapter = mock.Mock()
        adapter.build_dag_run_id.side_effect = mock_dag_id
        adapter.start_task = mock.Mock()
        adapter.fail_task = mock.Mock()
        adapter.complete_task = mock.Mock()
        listener.adapter = adapter
        if AIRFLOW_V_3_2_PLUS:
            from airflow.serialization.definitions.baseoperator import SerializedBaseOperator

            task_instance = TaskInstance(
                task=SerializedBaseOperator(task_id="task_id_from_task_and_not_ti"),
                dag_version_id=mock.MagicMock(),
            )
        elif AIRFLOW_V_3_0_PLUS:
            task_instance = TaskInstance(task=mock.Mock(), dag_version_id=mock.MagicMock())
        else:
            task_instance = TaskInstance(task=mock.Mock())  # type: ignore
        task_instance.dag_run = DagRun()
        task_instance.dag_run.run_id = "dag_run_run_id"
        task_instance.dag_run.data_interval_start = None
        task_instance.dag_run.data_interval_end = None
        task_instance.dag_run.clear_number = 0
        task_instance.dag_run.execution_date = timezone.datetime(2020, 1, 1, 1, 1, 1)
        task_instance.task = mock.Mock()
        task_instance.task.task_id = "task_id_from_task_and_not_ti"
        task_instance.task.dag = mock.Mock()
        task_instance.task.dag.dag_id = "dag_id"
        task_instance.task.dag.description = "Test DAG Description"
        task_instance.task.dag.doc_md = None
        task_instance.task.dag.owner = "Test Owner"
        task_instance.task.dag.tags = ["tag1", "tag2"]
        task_instance.task.owner = "task_owner"
        task_instance.task.doc = None
        task_instance.task.doc_md = "Test TASK Description"
        task_instance.task.doc_json = None
        task_instance.task.doc_yaml = None
        task_instance.task.doc_rst = None
        task_instance.task.inlets = []
        task_instance.task.outlets = []
        task_instance.dag_id = "dag_id"
        task_instance.run_id = "dag_run_run_id"
        task_instance.task_id = "task_id"
        task_instance.try_number = 1
        task_instance.state = State.RUNNING
        task_instance.start_date = timezone.datetime(2023, 1, 1, 13, 1, 1)
        task_instance.end_date = timezone.datetime(2023, 1, 3, 13, 1, 1)
        task_instance.logical_date = timezone.datetime(2020, 1, 1, 1, 1, 1)
        task_instance.map_index = -1
        task_instance.next_method = None  # Ensure this is None to reach start_task
        task_instance.get_template_context = mock.MagicMock()  # type: ignore[method-assign]
        task_instance.get_template_context.return_value = defaultdict(mock.MagicMock)
        task_instance.get_template_context()["task_reschedule_count"] = 0

        return listener, task_instance

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_start_task_is_called_with_proper_arguments(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        """Tests that the 'start_task' method of the OpenLineageAdapter is invoked with the correct arguments.

        The test checks that the job name, job description, event time, and other related data are
        correctly passed to the adapter. It also verifies that custom facets and Airflow run facets are
        correctly retrieved and included in the call. This ensures that all relevant data, including custom
        and Airflow-specific metadata, is accurately conveyed to the adapter during the initialization of a task,
        reflecting the comprehensive tracking of task execution contexts."""

        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        listener.on_task_instance_running(None, task_instance, None)
        listener.adapter.start_task.assert_called_once_with(
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            job_name="dag_id.task_id",
            job_description="Test TASK Description",
            job_description_type="text/markdown",
            event_time="2023-01-01T13:01:01+00:00",
            nominal_start_time=None,
            nominal_end_time=None,
            owners=["task_owner"],
            tags=["tag1", "tag2"],
            task=listener.extractor_manager.extract_metadata(),
            run_facets={
                "parent": 4,
                "mapped_facet": 1,
                "custom_user_facet": 2,
                "airflow_run_facet": 3,
                "debug": "packages",
            },
        )

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_start_task_is_called_with_dag_owners_when_task_owner_is_default(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.owner = "airflow"  # Simulate default owner on task to force fallback to DAG owner
        listener.on_task_instance_running(None, task_instance, None)
        assert listener.adapter.start_task.call_args.kwargs["owners"] == ["Test Owner"]

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_job_name")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_start_task_is_called_with_dag_description_when_task_doc_is_empty(
        self,
        mock_get_job_name,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_job_name.return_value = "job_name"
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.doc_md = None  # Simulate lack of task doc to force fallback to DAG description
        listener.on_task_instance_running(None, task_instance, None)
        assert listener.adapter.start_task.call_args.kwargs["job_description"] == "Test DAG Description"
        assert listener.adapter.start_task.call_args.kwargs["job_description_type"] == "text/plain"

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_fail_task_is_called_with_proper_arguments(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
        time_machine,
    ):
        """Tests that the 'fail_task' method of the OpenLineageAdapter is invoked with the correct arguments.

        This test ensures that the job name is accurately retrieved and included, along with the generated
        run_id and task metadata. By mocking the job name retrieval and the run_id generation,
        the test verifies the integrity and consistency of the data passed to the adapter during task
        failure events, thus confirming that the adapter's failure handling is functioning as expected.
        """
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1))

        listener, task_instance = self._create_listener_and_task_instance()
        task_instance.logical_date = timezone.datetime(2020, 1, 1, 1, 1, 1)
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow": {"task": "..."}}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        err = ValueError("test")
        listener.on_task_instance_failed(
            previous_state=None, task_instance=task_instance, error=err, session=None
        )
        listener.adapter.fail_task.assert_called_once_with(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            owners=["task_owner"],
            tags=["tag1", "tag2"],
            nominal_start_time=None,
            nominal_end_time=None,
            job_description="Test TASK Description",
            job_description_type="text/markdown",
            task=listener.extractor_manager.extract_metadata(),
            run_facets={
                "parent": 4,
                "custom_user_facet": 2,
                "airflow": {"task": "..."},
                "debug": "packages",
            },
            error=err,
        )

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_fail_task_is_called_with_dag_owners_when_task_owner_is_default(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.owner = "airflow"  # Simulate default owner on task to force fallback to DAG owner
        err = ValueError("test")
        listener.on_task_instance_failed(
            previous_state=None, task_instance=task_instance, error=err, session=None
        )
        assert listener.adapter.fail_task.call_args.kwargs["owners"] == ["Test Owner"]

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_fail_task_is_called_with_dag_description_when_task_doc_is_empty(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.doc_md = None  # Simulate lack of task doc to force fallback to DAG description
        err = ValueError("test")
        listener.on_task_instance_failed(
            previous_state=None, task_instance=task_instance, error=err, session=None
        )
        assert listener.adapter.fail_task.call_args.kwargs["job_description"] == "Test DAG Description"
        assert listener.adapter.fail_task.call_args.kwargs["job_description_type"] == "text/plain"

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_complete_task_is_called_with_proper_arguments(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
        time_machine,
    ):
        """Tests that the 'complete_task' method of the OpenLineageAdapter is called with the correct arguments.

        It checks that the job name is correctly retrieved and passed,
        along with the run_id and task metadata. The test also simulates changes in the try_number
        attribute of the task instance, as it would occur in Airflow, to ensure that the run_id is updated
        accordingly. This helps confirm the consistency and correctness of the data passed to the adapter
        during the task's lifecycle events.
        """
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1))

        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow": {"task": "..."}}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        listener.on_task_instance_success(None, task_instance, None)
        # This run_id will be different as we did NOT simulate increase of the try_number attribute,
        # which happens in Airflow < 2.10.
        calls = listener.adapter.complete_task.call_args_list
        assert len(calls) == 1
        assert calls[0][1] == dict(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id=f"2020-01-01T01:01:01+00:00.dag_id.task_id.{EXPECTED_TRY_NUMBER_1}.-1",
            task=listener.extractor_manager.extract_metadata(),
            owners=["task_owner"],
            tags=["tag1", "tag2"],
            nominal_start_time=None,
            nominal_end_time=None,
            job_description="Test TASK Description",
            job_description_type="text/markdown",
            run_facets={
                "parent": 4,
                "custom_user_facet": 2,
                "airflow": {"task": "..."},
                "debug": "packages",
            },
        )

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_complete_task_is_called_with_dag_owners_when_task_owner_is_default(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.owner = "airflow"  # Simulate default owner on task to force fallback to DAG owner
        listener.on_task_instance_success(None, task_instance, None)
        assert listener.adapter.complete_task.call_args.kwargs["owners"] == ["Test Owner"]

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_complete_task_is_called_with_dag_description_when_task_doc_is_empty(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.doc_md = None  # Simulate lack of task doc to force fallback to DAG description
        listener.on_task_instance_success(None, task_instance, None)
        assert listener.adapter.complete_task.call_args.kwargs["job_description"] == "Test DAG Description"
        assert listener.adapter.complete_task.call_args.kwargs["job_description_type"] == "text/plain"

    @pytest.mark.parametrize(
        ("hook_name", "hook_kwargs", "adapter_method"),
        [
            pytest.param("on_task_instance_success", {}, "complete_task", id="success"),
            pytest.param("on_task_instance_failed", {"error": ValueError("boom")}, "fail_task", id="failed"),
        ],
    )
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_terminal_event_time_comes_from_task_instance_end_date(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
        time_machine,
        hook_name,
        hook_kwargs,
        adapter_method,
    ):
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)
        listener, task_instance = self._create_listener_and_task_instance()
        task_instance.end_date = timezone.datetime(2023, 1, 2, 3, 4, 5)
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_debug_facet.return_value = {}

        getattr(listener, hook_name)(
            previous_state=None, task_instance=task_instance, session=None, **hook_kwargs
        )

        adapter_call = getattr(listener.adapter, adapter_method)
        assert adapter_call.call_args.kwargs["end_time"] == "2023-01-02T03:04:05+00:00"
        assert mock_get_airflow_run_facet.call_args.kwargs["end_date"] == task_instance.end_date

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_running_correctly_calls_openlineage_adapter_run_id_method(self):
        """Tests the OpenLineageListener's response when a task instance is in the running state.

        This test ensures that when an Airflow task instance transitions to the running state,
        the task's runId is built exactly once from the correct
        parameters derived from the task instance.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        listener.on_task_instance_running(None, task_instance, None)
        self.build_task_run_id.assert_called_once_with(
            dag_id="dag_id",
            task_id="task_id",
            logical_date=timezone.datetime(2020, 1, 1, 1, 1, 1),
            try_number=1,
            map_index=-1,
        )

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_failed_correctly_calls_openlineage_adapter_run_id_method(self):
        """Tests the OpenLineageListener's response when a task instance is in the failed state.

        This test ensures that when an Airflow task instance transitions to the failed state,
        the task's runId is built exactly once from the correct
        parameters derived from the task instance.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        on_task_failed_kwargs = {"error": ValueError("test")}

        listener.on_task_instance_failed(
            previous_state=None, task_instance=task_instance, **on_task_failed_kwargs, session=None
        )
        self.build_task_run_id.assert_called_once_with(
            dag_id="dag_id",
            task_id="task_id",
            logical_date=timezone.datetime(2020, 1, 1, 1, 1, 1),
            try_number=1,
            map_index=-1,
        )

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_success_correctly_calls_openlineage_adapter_run_id_method(self):
        """Tests the OpenLineageListener's response when a task instance is in the success state.

        This test ensures that when an Airflow task instance transitions to the success state,
        the task's runId is built exactly once from the correct
        parameters derived from the task instance.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        listener.on_task_instance_success(None, task_instance, None)
        self.build_task_run_id.assert_called_once_with(
            dag_id="dag_id",
            task_id="task_id",
            logical_date=timezone.datetime(2020, 1, 1, 1, 1, 1),
            try_number=EXPECTED_TRY_NUMBER_1,
            map_index=-1,
        )

    @mock.patch("airflow.models.taskinstance.get_listener_manager")
    def test_listener_on_task_instance_failed_is_called_before_try_number_increment(self, mock_listener):
        """Validates the listener's on-failure method is called before try_number increment happens.

        This test ensures that when a task instance fails, Airflow's listener method for
        task failure (`on_task_instance_failed`) is invoked before the increment of the
        `try_number` attribute happens. A custom exception simulates task failure, and the test
        captures the `try_number` at the moment of this method call.
        """
        captured_try_numbers = {}
        self._setup_mock_listener(mock_listener, captured_try_numbers)

        # Just to make sure no error interferes with the test, and we do not suppress it by accident
        class CustomError(Exception):
            pass

        def fail_callable(**kwargs):
            raise CustomError("Simulated task failure")

        _, task_instance = self._create_test_dag_and_task(fail_callable, "failure")
        # try_number before execution
        assert task_instance.try_number == TRY_NUMBER_BEFORE_EXECUTION
        with suppress(CustomError):
            task_instance.run()

        # try_number at the moment of function being called
        assert captured_try_numbers["running"] == TRY_NUMBER_RUNNING
        assert captured_try_numbers["failed"] == TRY_NUMBER_FAILED

        # try_number after task has been executed
        assert task_instance.try_number == TRY_NUMBER_AFTER_EXECUTION

    @mock.patch("airflow.models.taskinstance.get_listener_manager")
    def test_listener_on_task_instance_success_is_called_after_try_number_increment(self, mock_listener):
        """Validates the listener's on-success method is called before try_number increment happens.

        This test ensures that when a task instance successfully completes, the
        `on_task_instance_success` method of Airflow's listener is called with an
        incremented `try_number` compared to the `try_number` before execution.
        The test simulates a successful task execution and captures the `try_number` at the method call.
        """
        captured_try_numbers = {}
        self._setup_mock_listener(mock_listener, captured_try_numbers)

        def success_callable(**kwargs):
            return None

        _, task_instance = self._create_test_dag_and_task(success_callable, "success")
        # try_number before execution
        assert task_instance.try_number == TRY_NUMBER_BEFORE_EXECUTION
        task_instance.run()

        # try_number at the moment of function being called
        assert captured_try_numbers["running"] == TRY_NUMBER_RUNNING
        assert captured_try_numbers["success"] == TRY_NUMBER_SUCCESS

        # try_number after task has been executed
        assert task_instance.try_number == TRY_NUMBER_AFTER_EXECUTION

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    def test_listener_on_task_instance_running_do_not_call_adapter_when_disabled_operator(
        self, mock_get_user_provided_run_facets, mock_get_airflow_run_facet, mock_disabled
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_facet": 2}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_disabled.return_value = EmissionPolicy(
            emit=False,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        listener.on_task_instance_running(None, task_instance, None)
        mock_disabled.assert_called_once_with(operator=task_instance.task, dag_id="dag_id", task_id="task_id")
        listener.adapter.build_dag_run_id.assert_not_called()
        self.build_task_run_id.assert_not_called()
        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.start_task.assert_not_called()

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    def test_listener_on_task_instance_failed_do_not_call_adapter_when_disabled_operator(
        self, mock_get_user_provided_run_facets, mock_disabled
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_facet": 2}
        mock_disabled.return_value = EmissionPolicy(
            emit=False,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        on_task_failed_kwargs = {"error": ValueError("test")}

        listener.on_task_instance_failed(
            previous_state=None, task_instance=task_instance, **on_task_failed_kwargs, session=None
        )
        mock_disabled.assert_called_once_with(operator=task_instance.task, dag_id="dag_id", task_id="task_id")
        listener.adapter.build_dag_run_id.assert_not_called()
        self.build_task_run_id.assert_not_called()
        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.fail_task.assert_not_called()

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    def test_listener_on_task_instance_success_do_not_call_adapter_when_disabled_operator(
        self, mock_get_user_provided_run_facets, mock_disabled
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_facet": 2}
        mock_disabled.return_value = EmissionPolicy(
            emit=False,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        listener.on_task_instance_success(None, task_instance, None)
        mock_disabled.assert_called_once_with(operator=task_instance.task, dag_id="dag_id", task_id="task_id")
        listener.adapter.build_dag_run_id.assert_not_called()
        self.build_task_run_id.assert_not_called()
        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.complete_task.assert_not_called()

    @pytest.mark.parametrize(
        ("max_workers", "expected"),
        [
            (None, 1),
            ("8", 8),
        ],
    )
    @mock.patch("airflow.providers.openlineage.plugins.listener.ProcessPoolExecutor", autospec=True)
    def test_listener_on_dag_run_state_changes_configure_process_pool_size(
        self, mock_executor, max_workers, expected
    ):
        """mock ProcessPoolExecutor and check if conf.dag_state_change_process_pool_size is applied to max_workers"""
        listener = OpenLineageListener()
        # mock ProcessPoolExecutor class
        with conf_vars({("openlineage", "dag_state_change_process_pool_size"): max_workers}):
            listener.on_dag_run_running(mock.MagicMock(), None)
        mock_executor.assert_called_once_with(max_workers=expected, initializer=mock.ANY)
        mock_executor.return_value.submit.assert_called_once()

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("method", "dag_run_state"),
        [
            ("on_dag_run_running", DagRunState.RUNNING),
            ("on_dag_run_success", DagRunState.SUCCESS),
            ("on_dag_run_failed", DagRunState.FAILED),
        ],
    )
    @patch("airflow.providers.openlineage.plugins.adapter.OpenLineageAdapter.emit")
    def test_listener_on_dag_run_state_changes(self, mock_emit, method, dag_run_state, create_task_instance):
        mock_executor = MockExecutor()
        ti = create_task_instance(dag_id="dag", task_id="op")
        ti.start_date = datetime(2020, 1, 1, tzinfo=timezone.utc)
        ti.end_date = datetime(2020, 1, 1, 1, tzinfo=timezone.utc)
        # Change the state explicitly to set end_date following the logic in the method
        ti.dag_run.set_state(dag_run_state)
        with mock.patch(
            "airflow.providers.openlineage.plugins.listener.ProcessPoolExecutor", return_value=mock_executor
        ):
            listener = OpenLineageListener()
            getattr(listener, method)(ti.dag_run, None)
            assert mock_executor.submitted is True
            assert mock_executor.succeeded is True
            mock_emit.assert_called_once()

    def test_listener_logs_failed_serialization(self):
        listener = OpenLineageListener()
        callback_future = Future()

        def set_result(*args, **kwargs):
            callback_future.set_result(True)

        listener.log = MagicMock()
        listener.log.warning = MagicMock(side_effect=set_result)
        listener.adapter = OpenLineageAdapter(
            client=OpenLineageClient(transport=ConsoleTransport(config=ConsoleConfig()))
        )
        event_time = timezone.utcnow()
        fut = listener.submit_callable(
            listener.adapter.dag_failed,
            dag_id="",
            run_id="",
            end_date=event_time,
            logical_date=callback_future,
            clear_number=0,
            dag_run_state=DagRunState.FAILED,
            task_ids=["task_id"],
            msg="",
        )
        assert fut.exception(10)
        callback_future.result(10)
        assert callback_future.done()
        listener.log.debug.assert_not_called()
        listener.log.warning.assert_called_once()


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 tests")
class TestOpenLineageListenerAirflow3:
    @pytest.fixture(autouse=True)
    def _use_task_run_id_builder(self, task_run_id_builder):
        self.build_task_run_id = task_run_id_builder

    @pytest.mark.parametrize("state", ["success", "failed", "skipped"])
    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region identity requires Airflow 3.4")
    def test_manual_regional_event_uses_same_execution_uuid(self, mocker, state):
        listener, ti = self._create_listener_and_task_instance(runtime_ti=False)
        listener._executor = mocker.Mock(spec=ProcessPoolExecutor)
        listener.adapter.build_dag_run_id.side_effect = OpenLineageAdapter.build_dag_run_id
        with DAG("loop_dag") as loop_dag:

            @task_group
            def body():
                EmptyOperator(task_id="work")

            create_loop(body, max_iterations=2)
        ti.task = loop_dag.get_task("body.work")
        ti.region_id = uuid.uuid4()
        ti.region_index = 2
        mocker.patch(
            "airflow.providers.openlineage.plugins.listener.get_airflow_run_facet",
            autospec=True,
            return_value={},
        )
        submit = mocker.patch.object(listener, "submit_callable", autospec=True)

        listener._on_task_instance_manual_state_change(ti, ti.dag_run, state)

        assert submit.call_args.kwargs["run_id"] == str(ti.id)
        self.build_task_run_id.assert_not_called()

    @pytest.mark.parametrize("state", ["running", "success", "failed", "skipped"])
    @pytest.mark.parametrize("map_index", [-1, 2])
    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Region identity requires Airflow 3.4")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_regional_listener_events_share_macro_execution_identity(self, state, map_index):
        listener, ti = self._create_listener_and_task_instance()
        with DAG("loop_dag") as loop_dag:

            @task_group
            def body():
                EmptyOperator(task_id="work")

            create_loop(body, max_iterations=2)
        ti.task = loop_dag.get_task("body.work")
        listener.adapter.build_dag_run_id.side_effect = OpenLineageAdapter.build_dag_run_id
        ti.region_id = uuid.uuid4()
        ti.region_index = 2
        ti.map_index = map_index
        kwargs = {"error": ValueError("test")} if state == "failed" else {}

        getattr(listener, f"on_task_instance_{state}")(None, ti, **kwargs)

        method = {"running": "start_task", "failed": "fail_task"}.get(state, "complete_task")
        assert getattr(listener.adapter, method).call_args.kwargs["run_id"] == str(ti.id)
        assert lineage_run_id(ti) == str(ti.id)
        self.build_task_run_id.assert_not_called()

    @pytest.mark.parametrize("state", ["running", "success", "failed", "skipped"])
    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_worker_event_of_task_in_loop_has_its_iteration(self, state):
        listener, ti = self._create_listener_and_task_instance()
        listener.adapter.build_dag_run_id.side_effect = OpenLineageAdapter.build_dag_run_id
        with DAG("loop_dag") as loop_dag:

            @task_group
            def body():
                EmptyOperator(task_id="work")

            create_loop(body, max_iterations=3)
        ti.task = loop_dag.get_task("body.work")
        ti.region_id = uuid.uuid4()
        ti.region_index = 1
        forked_from_region_id = uuid.uuid4()
        ti._ti_context_from_server.loop = LoopContext(
            node_id="body",
            index=1,
            max_iterations=3,
            terminal_task_id="body.work",
            terminal_is_mapped=False,
            region_id=ti.region_id,
            trajectory=2,
            forked_from_region_id=forked_from_region_id,
            resumes_from_index=1,
        )
        kwargs = {"error": ValueError("test")} if state == "failed" else {}

        getattr(listener, f"on_task_instance_{state}")(None, ti, **kwargs)

        method = {"running": "start_task", "failed": "fail_task"}.get(state, "complete_task")
        run_facets = getattr(listener.adapter, method).call_args.kwargs["run_facets"]
        assert run_facets["airflow"].task["loop"] == {
            "group_id": "body",
            "max_iterations": 3,
            "has_until": False,
            "gate_task_id": "body.__loop_gate",
            "terminal_task_id": "body.work",
        }
        assert run_facets["airflow"].taskInstance["loop"] == {
            "index": 1,
            "region_id": str(ti.region_id),
            "trajectory": 2,
            "forked_from_region_id": str(forked_from_region_id),
            "resumes_from_index": 1,
        }

    @pytest.mark.parametrize("state", ["running", "success", "failed"])
    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_worker_event_of_loop_gate_has_its_decision_once_evaluated(self, state):
        listener, ti = self._create_listener_and_task_instance()
        listener.adapter.build_dag_run_id.side_effect = OpenLineageAdapter.build_dag_run_id
        if state != "running":
            ti._loop_decision = LoopDecisionPayload(stop=state == "success", reason="checked")
        kwargs = {"error": ValueError("test")} if state == "failed" else {}

        getattr(listener, f"on_task_instance_{state}")(None, ti, **kwargs)

        method = {"running": "start_task", "failed": "fail_task"}.get(state, "complete_task")
        task_instance_facet = (
            getattr(listener.adapter, method).call_args.kwargs["run_facets"]["airflow"].taskInstance
        )
        if state == "running":
            assert "loop" not in task_instance_facet
        else:
            assert task_instance_facet["loop"]["decision"] == {
                "stop": state == "success",
                "reason": "checked",
            }

    @pytest.mark.parametrize("state", ["running", "success", "failed", "skipped"])
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_worker_event_run_id_of_mapped_task_has_its_map_index(self, state):
        listener, ti = self._create_listener_and_task_instance()
        ti.map_index = 2
        kwargs = {"error": ValueError("test")} if state == "failed" else {}

        getattr(listener, f"on_task_instance_{state}")(None, ti, **kwargs)

        assert self.build_task_run_id.call_args.kwargs["map_index"] == 2

    @pytest.mark.db_test
    @pytest.mark.skipif(not AIRFLOW_V_3_4_PLUS, reason="Loops require Airflow 3.4")
    @pytest.mark.parametrize("holds_another_version", [False, True])
    @pytest.mark.parametrize("mapped", [False, True])
    def test_scheduler_failure_of_task_in_loop_shares_the_run_id_of_its_attempt(
        self, mocker, dag_maker, holds_another_version, mapped
    ):
        def add_work():
            if mapped:
                PythonOperator.partial(task_id="work", python_callable=list).expand(op_kwargs=[{}, {}])
            else:
                EmptyOperator(task_id="work")

        with dag_maker(serialized=True):

            @task_group
            def body():
                add_work()

            create_loop(body, max_iterations=3)
        ti = next(ti for ti in dag_maker.create_dagrun().task_instances if ti.task_id == "body.work")
        if holds_another_version:
            # The scheduler holds the latest version of a Dag edited since, where the task left the loop
            with DAG(ti.dag_id) as edited, TaskGroup("body"):
                add_work()
            ti.task = create_scheduler_dag(edited).get_task("body.work")
            ti.task.dag.dag_version_id = uuid7()
        listener = OpenLineageListener()
        listener._executor = mocker.Mock(spec=ProcessPoolExecutor)
        submit = mocker.patch.object(listener, "submit_callable", autospec=True)

        listener.on_task_instance_failed(previous_state=None, task_instance=ti, error=None)

        task_instance_facet = submit.call_args.kwargs["run_facets"]["airflow"].taskInstance
        assert submit.call_args.kwargs["run_id"] == task_instance_facet["id"] == str(ti.id)
        assert task_instance_facet["map_index"] == (ti.region_index if mapped else None)
        # Only the stored region_index of a task that isn't mapped, placed from its own task, is the iteration
        assert task_instance_facet.get("loop") == (None if holds_another_version or mapped else {"index": 1})

    @pytest.mark.skip("Rendering fields is not migrated yet in Airflow 3")
    @patch("airflow.models.BaseOperator.render_template")
    def test_listener_does_not_change_task_instance(self, render_mock, mock_supervisor_comms, spy_agency):
        from airflow.sdk.execution_time.task_runner import (
            RuntimeTaskInstance,
            TaskInstance as SdkTaskInstance,
            run,
        )

        render_mock.return_value = render_df()

        date = timezone.datetime(2022, 1, 1)
        dag = DAG(
            "test",
            schedule=None,
            start_date=date,
            user_defined_macros={"render_df": render_df},
            params={"df": {"col": [1, 2]}},
        )
        task = TemplateOperator(task_id="template_op", dag=dag, do_xcom_push=True, df=dag.param("df"))
        run_id = str(uuid.uuid1())

        dagrun_kwargs = {
            "dag_version": None,
            "logical_date": date,
            "triggered_by": types.DagRunTriggeredByType.TEST,
        }

        dag.create_dagrun(
            run_id=run_id,
            data_interval=(date, date),
            run_type=types.DagRunType.MANUAL,
            state=DagRunState.QUEUED,
            **dagrun_kwargs,
        )
        ti = SdkTaskInstance(
            id=uuid7(),
            task_id="template_op",
            dag_id=dag.dag_id,
            run_id=run_id,
            try_number=1,
            map_index=-1,
            dag_version_id=uuid7(),
        )

        runtime_ti = RuntimeTaskInstance.model_construct(**ti.model_dump(exclude_unset=True), task=task)

        spy_agency.spy_on(runtime_ti.xcom_push, call_original=False)
        run(runtime_ti, None)

        # check if task returns the same DataFrame
        pd.testing.assert_frame_equal(runtime_ti.xcom_push.last_call.args[1], render_df())

        # check if render_template method always get the same unrendered field
        assert not isinstance(runtime_ti.xcom_push.last_call.args[1], pd.DataFrame)

    def _setup_mock_listener(self, mock_listener: mock.Mock, captured_try_numbers: dict[str, int]) -> None:
        """Sets up the mock listener with side effects to capture try numbers for different task instance events.

        :param mock_listener: The mock object for the listener manager.
        :param captured_try_numbers: A dictionary to store captured try numbers keyed by event names.

        This function iterates through specified event names and sets a side effect on the corresponding
        method of the listener manager's hook. The side effect is a nested function that captures the try number
        of the task instance when the method is called.

        :Example:

            captured_try_numbers = {}
            mock_listener = Mock()
            _setup_mock_listener(mock_listener, captured_try_numbers)
            # After running a task, captured_try_numbers will have the try number captured at the moment of
            execution for specified methods. F.e. {"running": 1, "success": 2} for on_task_instance_running and
            on_task_instance_success methods.
        """

        def capture_try_number(method_name):
            def inner(*args, **kwargs):
                captured_try_numbers[method_name] = kwargs["task_instance"].try_number

            return inner

        for event in ["running", "success", "failed"]:
            getattr(
                mock_listener.return_value.hook, f"on_task_instance_{event}"
            ).side_effect = capture_try_number(event)

    def _create_test_dag_and_task(
        self, python_callable: Callable, scenario_name: str
    ) -> tuple[DagRun, TaskInstance]:
        """Creates a test DAG and a task for a custom test scenario.

        :param python_callable: The Python callable to be executed by the PythonOperator.
        :param scenario_name: The name of the test scenario, used to uniquely name the DAG and task.

        :return: TaskInstance: The created TaskInstance object.

        This function creates a DAG and a PythonOperator task with the provided python_callable. It generates a unique
        run ID and creates a DAG run. This setup is useful for testing different scenarios in Airflow tasks.

        :Example:

            def sample_callable(**kwargs):
                print("Hello World")

            task_instance = _create_test_dag_and_task(sample_callable, "sample_scenario")
            # Use task_instance to simulate running a task in a test.
        """
        date = timezone.datetime(2022, 1, 1)
        dag = DAG(
            f"test_{scenario_name}",
            schedule=None,
            start_date=date,
        )
        t = PythonOperator(task_id=f"test_task_{scenario_name}", dag=dag, python_callable=python_callable)
        run_id = str(uuid.uuid1())
        dagrun_kwargs: dict[str, Any] = {
            "dag_version": None,
            "logical_date": date,
            "triggered_by": types.DagRunTriggeredByType.TEST,
        }

        dagrun = create_scheduler_dag(dag).create_dagrun(
            run_id=run_id,
            data_interval=(date, date),
            start_date=date,
            run_type=types.DagRunType.MANUAL,
            state=DagRunState.QUEUED,
            **dagrun_kwargs,
        )
        task_instance = TaskInstance(t, run_id=run_id)  # type: ignore
        task_instance.dag_run = dagrun
        return dagrun, task_instance

    def _create_listener_and_task_instance(
        self, runtime_ti: bool = True
    ) -> tuple[OpenLineageListener, RuntimeTaskInstance | TaskInstance]:
        """Creates and configures an OpenLineageListener instance and a mock task instance for testing.

        :arg runtime_ti: Whether we should return mock RuntimeTaskInstance or mock TaskInstance
        :return: A tuple containing the configured OpenLineageListener and task instance.

        This function instantiates an OpenLineageListener, sets up its required properties with mock objects, and
        creates a mock task instance with predefined attributes. This setup is commonly used for testing the
        interaction between an OpenLineageListener and a task instance in Airflow.

        :Example:

            listener, task_instance = _create_listener_and_task_instance()
            # Now you can use listener and task_instance in your tests to simulate their interaction.
        """
        from airflow.sdk.definitions.dag import DAG

        if not runtime_ti:
            # TaskInstance is used when on API server (when listener gets called about manual state change)
            if AIRFLOW_V_3_2_PLUS:
                from airflow.serialization.definitions.baseoperator import SerializedBaseOperator

                task_instance = TaskInstance(
                    task=SerializedBaseOperator(task_id="task_id"),
                    dag_version_id=uuid7(),
                )
            else:
                task_instance = TaskInstance(task=MagicMock(), dag_version_id=uuid7())

            dag = DAG(
                dag_id="dag_id_from_dag_not_ti",
                description="Test DAG Description",
                tags=["tag1", "tag2"],
            )
            task = EmptyOperator(
                task_id="task_id_from_task_not_ti", dag=dag, owner="task_owner", doc_md="TASK Description"
            )

            task_instance.dag_run = DagRun()
            task_instance.dag_run.dag_id = "dag_id_from_dagrun_and_not_ti"
            task_instance.dag_run.run_id = "dag_run_run_id"
            task_instance.dag_run.clear_number = 0
            task_instance.dag_run.logical_date = timezone.datetime(2020, 1, 1, 1, 1, 1)
            task_instance.dag_run.run_after = timezone.datetime(2020, 1, 1, 1, 1, 1)
            task_instance.dag_run.data_interval_start = timezone.datetime(2020, 1, 1, 1, 1, 1)
            task_instance.dag_run.data_interval_end = timezone.datetime(2020, 1, 1, 1, 1, 1)
            task_instance.dag_run.state = DagRunState.RUNNING
            task_instance.task = task  # type: ignore[assignment]  # For testing we'll avoid serialization
            task_instance.dag = dag
            task_instance.task_id = "task_id"
            task_instance.dag_id = "dag_id"
            task_instance.try_number = 1
            task_instance.map_index = -1
        else:
            # RuntimeTaskInstance is used when on worker
            from airflow.sdk.api.datamodels._generated import (
                DagRun as SdkDagRun,
                DagRunState as SdkDagRunState,
                DagRunType,
                TaskInstance as SdkTaskInstance,
                TIRunContext,
            )
            from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

            dag = DAG(
                dag_id="dag_id_from_dag_not_ti",
                description="Test DAG Description",
                tags=["tag1", "tag2"],
            )
            task = EmptyOperator(
                task_id="task_id_from_task_not_ti", dag=dag, owner="task_owner", doc_md="TASK Description"
            )
            task2 = EmptyOperator(task_id="task_id2_from_task_not_ti", dag=dag, owner="another_owner")  # noqa: F841

            sdk_task_instance = SdkTaskInstance(
                id=uuid7(),
                task_id="task_id",
                dag_id="dag_id",
                run_id="dag_run_run_id",
                try_number=1,
                map_index=-1,
                dag_version_id=uuid7(),
            )
            task_instance = RuntimeTaskInstance.model_construct(  # type: ignore
                **sdk_task_instance.model_dump(exclude_unset=True),
                task=task,
                _ti_context_from_server=TIRunContext(
                    dag_run=SdkDagRun.model_validate(
                        {
                            "dag_id": "dag_id_from_dagrun_not_ti",
                            "run_id": "dag_run_run_id_from_dagrun_not_ti",
                            "logical_date": timezone.datetime(2020, 1, 1, 1, 1, 1),
                            "start_date": timezone.datetime(2023, 1, 1, 13, 1, 1),
                            "end_date": timezone.datetime(2023, 1, 3, 13, 1, 1),
                            "run_type": DagRunType.MANUAL,
                            "run_after": timezone.datetime(2023, 1, 3, 13, 1, 1),
                            "consumed_asset_events": [],
                            # Nullable-but-required on newer SDKs, absent on older ones.
                            **{
                                field: value
                                for field, value in (
                                    ("state", SdkDagRunState.RUNNING),
                                    ("data_interval_start", None),
                                    ("data_interval_end", None),
                                    ("partition_key", None),
                                )
                                if field in SdkDagRun.model_fields
                            },
                        }
                    ),
                    task_reschedule_count=0,
                    max_tries=1,
                    should_retry=False,
                ),
                start_date=timezone.datetime(2023, 1, 1, 13, 1, 1),
            )

        def mock_dag_id(dag_id, logical_date, clear_number):
            return f"{logical_date.isoformat()}.{dag_id}.{clear_number}"

        listener = OpenLineageListener()
        listener.extractor_manager = mock.Mock()

        metadata = mock.Mock()
        metadata.run_facets = {"run_facet": 1}
        listener.extractor_manager.extract_metadata.return_value = metadata

        adapter = mock.Mock()
        adapter.build_dag_run_id.side_effect = mock_dag_id
        adapter.start_task = mock.Mock()
        adapter.fail_task = mock.Mock()
        adapter.complete_task = mock.Mock()
        listener.adapter = adapter

        return listener, task_instance

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param(
                None,
                {
                    "event_type": "running",
                    "operator_name": "emptyoperator",
                },
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {
                    "event_type": "running",
                    "operator_name": "emptyoperator",
                    "team_name": "team_a",
                },
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_3_PLUS,
                    reason="team_name metrics require Airflow 3.3+",
                ),
            ),
        ],
    )
    @mock.patch("airflow.providers.openlineage.plugins.listener.Serde.to_json")
    @mock.patch("airflow.providers.openlineage.plugins.listener.DagRunInfo.team_name")
    @mock.patch("airflow.providers.openlineage.plugins.listener.Stats")
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_start_task_is_called_with_proper_arguments(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
        mock_stats,
        mock_team_name,
        mock_to_json,
        team_name,
        expected_tags,
    ):
        """Tests that the 'start_task' method of the OpenLineageAdapter is invoked with the correct arguments.

        The test checks that the job name, job description, event time, and other related data are
        correctly passed to the adapter. It also verifies that custom facets and Airflow run facets are
        correctly retrieved and included in the call. This ensures that all relevant data, including custom
        and Airflow-specific metadata, is accurately conveyed to the adapter during the initialization of a task,
        reflecting the comprehensive tracking of task execution contexts."""

        listener, task_instance = self._create_listener_and_task_instance()

        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()
        mock_team_name.return_value = team_name
        mock_to_json.return_value = "{}"

        fake_event = SimpleNamespace(
            run=SimpleNamespace(
                facets=(
                    {}
                    if team_name is None
                    else {
                        "airflow": SimpleNamespace(
                            dagRun=SimpleNamespace(
                                dag_team_name=team_name,
                            )
                        )
                    }
                )
            )
        )

        listener.adapter.start_task.return_value = fake_event

        listener.on_task_instance_running(None, task_instance)
        listener.adapter.start_task.assert_called_once_with(
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            job_name="dag_id.task_id",
            job_description="TASK Description",
            job_description_type="text/markdown",
            event_time="2023-01-01T13:01:01+00:00",
            nominal_start_time=None,
            nominal_end_time=None,
            owners=["task_owner"],
            tags={"tag1", "tag2"},
            task=listener.extractor_manager.extract_metadata(),
            run_facets={
                "mapped_facet": 1,
                "custom_user_facet": 2,
                "airflow_run_facet": 3,
                "parent": 4,
                "debug": "packages",
            },
        )

        mock_stats.timer.assert_any_call(
            "ol.extract",
            tags=expected_tags,
        )

        mock_stats.gauge.assert_called_once_with(
            "ol.event.size",
            mock.ANY,
            tags=expected_tags,
        )

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_task_hook_emits_with_defaults_when_emission_policy_misconfigured(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
    ):
        """A non-list ``emission_policy`` config raises ``ValueError`` deep in policy resolution.

        The task hook must guard the resolve call so the misconfiguration degrades to "emit with
        default controls" instead of crashing the task-notification path (i.e. ``start_task`` is
        still invoked).
        """
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {}
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_debug_facet.return_value = {}

        with conf_vars({("openlineage", "emission_policy"): json.dumps({"not": "a list"})}):
            listener.on_task_instance_running(None, task_instance)

        listener.adapter.start_task.assert_called_once()

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_task_hook_failed_emits_with_defaults_when_emission_policy_misconfigured(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
    ):
        """on_task_instance_failed must also degrade gracefully on a non-list emission_policy."""
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {}
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_debug_facet.return_value = {}

        with conf_vars({("openlineage", "emission_policy"): json.dumps({"not": "a list"})}):
            listener.on_task_instance_failed(
                previous_state=None, task_instance=task_instance, error=ValueError("boom")
            )

        listener.adapter.fail_task.assert_called_once()

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_task_hook_success_emits_with_defaults_when_emission_policy_misconfigured(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
    ):
        """on_task_instance_success must also degrade gracefully on a non-list emission_policy."""
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {}
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_debug_facet.return_value = {}

        with conf_vars({("openlineage", "emission_policy"): json.dumps({"not": "a list"})}):
            listener.on_task_instance_success(None, task_instance)

        listener.adapter.complete_task.assert_called_once()

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_extract_operator_metadata_false_skips_extraction(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_policy,
    ):
        """When extract_operator_metadata=False the listener must skip ExtractorManager and emit bare OperatorLineage."""
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {}
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_policy.return_value = EmissionPolicy(
            emit=True,
            extract_operator_metadata=False,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        listener.on_task_instance_running(None, task_instance)

        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.start_task.assert_called_once()
        call_task = listener.adapter.start_task.call_args.kwargs["task"]
        assert call_task == OperatorLineage()

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_include_full_task_info_true_forwarded_to_get_airflow_run_facet(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_policy,
    ):
        """When include_full_task_info=True the listener must forward that flag to get_airflow_run_facet."""
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {}
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_policy.return_value = EmissionPolicy(
            emit=True,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=True,
        )

        listener.on_task_instance_running(None, task_instance)

        mock_get_airflow_run_facet.assert_called_once()
        _, call_kwargs = mock_get_airflow_run_facet.call_args
        assert call_kwargs.get("include_full_task_info") is True

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_start_task_is_called_with_dag_owners_when_task_owner_is_default(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.owner = "airflow"  # Simulate default owner on task to force fallback to DAG owner
        listener.on_task_instance_running(None, task_instance)
        call_owners = listener.adapter.start_task.call_args.kwargs["owners"]
        assert sorted(call_owners) == ["airflow", "another_owner"]

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_job_name")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_start_task_is_called_with_dag_description_when_task_doc_is_empty(
        self,
        mock_get_job_name,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_job_name.return_value = "job_name"
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.doc_md = None  # Simulate lack of task doc to force fallback to DAG description
        listener.on_task_instance_running(None, task_instance)
        assert listener.adapter.start_task.call_args.kwargs["job_description"] == "Test DAG Description"
        assert listener.adapter.start_task.call_args.kwargs["job_description_type"] == "text/plain"

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param(
                None,
                {
                    "event_type": "fail",
                    "operator_name": "emptyoperator",
                },
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {
                    "event_type": "fail",
                    "operator_name": "emptyoperator",
                    "team_name": "team_a",
                },
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_3_PLUS,
                    reason="team_name metrics require Airflow 3.3+",
                ),
            ),
        ],
    )
    @mock.patch("airflow.providers.openlineage.plugins.listener.Serde.to_json")
    @mock.patch("airflow.providers.openlineage.plugins.listener.DagRunInfo.team_name")
    @mock.patch("airflow.providers.openlineage.plugins.listener.Stats")
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_fail_task_is_called_with_proper_arguments(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
        mock_stats,
        mock_team_name,
        mock_to_json,
        time_machine,
        team_name,
        expected_tags,
    ):
        """Tests that the 'fail_task' method of the OpenLineageAdapter is invoked with the correct arguments.

        This test ensures that the job name is accurately retrieved and included, along with the generated
        run_id and task metadata. By mocking the job name retrieval and the run_id generation,
        the test verifies the integrity and consistency of the data passed to the adapter during task
        failure events, thus confirming that the adapter's failure handling is functioning as expected.
        """
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)

        listener, task_instance = self._create_listener_and_task_instance()
        task_instance.get_template_context()["dag_run"].logical_date = timezone.datetime(2020, 1, 1, 1, 1, 1)
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow": {"task": "..."}}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()
        mock_team_name.return_value = team_name
        mock_to_json.return_value = "{}"

        err = ValueError("test")

        fake_event = SimpleNamespace(
            run=SimpleNamespace(
                facets=(
                    {}
                    if team_name is None
                    else {
                        "airflow": SimpleNamespace(
                            dagRun=SimpleNamespace(
                                dag_team_name=team_name,
                            )
                        )
                    }
                )
            )
        )

        listener.adapter.fail_task.return_value = fake_event

        listener.on_task_instance_failed(previous_state=None, task_instance=task_instance, error=err)
        listener.adapter.fail_task.assert_called_once_with(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            task=listener.extractor_manager.extract_metadata(),
            owners=["task_owner"],
            tags={"tag1", "tag2"},
            job_description="TASK Description",
            job_description_type="text/markdown",
            nominal_start_time=None,
            nominal_end_time=None,
            run_facets={
                "parent": 4,
                "custom_user_facet": 2,
                "airflow": {"task": "..."},
                "debug": "packages",
            },
            error=err,
        )

        mock_stats.timer.assert_any_call(
            "ol.extract",
            tags=expected_tags,
        )

        mock_stats.gauge.assert_called_once_with(
            "ol.event.size",
            mock.ANY,
            tags=expected_tags,
        )

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_fail_task_is_called_with_dag_owners_when_task_owner_is_default(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.owner = "airflow"  # Simulate default owner on task to force fallback to DAG owner
        err = ValueError("test")
        listener.on_task_instance_failed(previous_state=None, task_instance=task_instance, error=err)

        call_owners = listener.adapter.fail_task.call_args.kwargs["owners"]
        assert sorted(call_owners) == ["airflow", "another_owner"]

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_fail_task_is_called_with_dag_description_when_task_doc_is_empty(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.doc_md = None  # Simulate lack of task doc to force fallback to DAG description
        err = ValueError("test")
        listener.on_task_instance_failed(previous_state=None, task_instance=task_instance, error=err)
        assert listener.adapter.fail_task.call_args.kwargs["job_description"] == "Test DAG Description"
        assert listener.adapter.fail_task.call_args.kwargs["job_description_type"] == "text/plain"

    @mock.patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._fork_execute")
    @mock.patch("airflow.providers.openlineage.plugins.adapter.OpenLineageAdapter.emit")
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener.submit_callable",
        new=direct_submit_call,
    )
    def test_adapter_fail_task_is_called_with_proper_arguments_for_db_task_instance_model(
        self,
        mock_get_task_parent_run_facet,
        mock_get_airflow_run_facet,
        mock_debug_facet,
        mock_debug_mode,
        mock_emit,
        mock_fork_execute,
        time_machine,
    ):
        """Tests that the 'fail_task' method of the OpenLineageAdapter is invoked with the correct arguments.

        This particular test is using TaskInstance model available on API Server and not on worker,
        to simulate the listener being called after task's state has been manually set via API.
        """
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)

        listener, task_instance = self._create_listener_and_task_instance(runtime_ti=False)
        listener._executor = MagicMock()  # satisfy `if not self.executor` guard
        mock_get_airflow_run_facet.return_value = {"airflow": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}

        err = ValueError("test")

        listener.on_task_instance_failed(previous_state=None, task_instance=task_instance, error=err)
        mock_get_task_parent_run_facet.assert_called_once_with(
            parent_run_id="2020-01-01T01:01:01+00:00.dag_id.0",
            parent_job_name=task_instance.dag_id,
            dr_conf={},
        )
        expected_args = dict(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            task=OperatorLineage(),
            nominal_start_time="2020-01-01T01:01:01+00:00",
            nominal_end_time="2020-01-01T01:01:01+00:00",
            tags={"tag1", "tag2"},
            owners=["task_owner"],
            job_description="TASK Description",
            job_description_type="text/markdown",
            run_facets={
                "parent": 4,
                "airflow": 3,
                "debug": "packages",
            },
            error=err,
        )
        listener.adapter.fail_task.assert_called_once_with(**expected_args)
        # Regression guard: manual state-change emission must not go through _fork_execute.
        mock_fork_execute.assert_not_called()

        expected_args["run_id"] = "9d3b14f7-de91-40b6-aeef-e887e2c7673e"
        adapter = OpenLineageAdapter()
        adapter.fail_task(**expected_args)
        mock_emit.assert_called_once()

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param(
                None,
                {
                    "event_type": "complete",
                    "operator_name": "emptyoperator",
                },
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {
                    "event_type": "complete",
                    "operator_name": "emptyoperator",
                    "team_name": "team_a",
                },
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_3_PLUS,
                    reason="team_name metrics require Airflow 3.3+",
                ),
            ),
        ],
    )
    @mock.patch("airflow.providers.openlineage.plugins.listener.Serde.to_json")
    @mock.patch("airflow.providers.openlineage.plugins.listener.DagRunInfo.team_name")
    @mock.patch("airflow.providers.openlineage.plugins.listener.Stats")
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_complete_task_is_called_with_proper_arguments(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
        mock_stats,
        mock_team_name,
        mock_to_json,
        time_machine,
        team_name,
        expected_tags,
    ):
        """Tests that the 'complete_task' method of the OpenLineageAdapter is called with the correct arguments.

        It checks that the job name is correctly retrieved and passed,
        along with the run_id and task metadata. The test also simulates changes in the try_number
        attribute of the task instance, as it would occur in Airflow, to ensure that the run_id is updated
        accordingly. This helps confirm the consistency and correctness of the data passed to the adapter
        during the task's lifecycle events.
        """
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)

        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow": {"task": "..."}}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()
        mock_team_name.return_value = team_name
        mock_to_json.return_value = "{}"

        fake_event = SimpleNamespace(
            run=SimpleNamespace(
                facets=(
                    {}
                    if team_name is None
                    else {
                        "airflow": SimpleNamespace(
                            dagRun=SimpleNamespace(
                                dag_team_name=team_name,
                            )
                        )
                    }
                )
            )
        )

        listener.adapter.complete_task.return_value = fake_event

        listener.on_task_instance_success(None, task_instance)
        calls = listener.adapter.complete_task.call_args_list
        assert len(calls) == 1
        assert calls[0][1] == dict(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            task=listener.extractor_manager.extract_metadata(),
            owners=["task_owner"],
            tags={"tag1", "tag2"},
            job_description="TASK Description",
            job_description_type="text/markdown",
            nominal_start_time=None,
            nominal_end_time=None,
            run_facets={
                "parent": 4,
                "custom_user_facet": 2,
                "airflow": {"task": "..."},
                "debug": "packages",
            },
        )

        mock_stats.timer.assert_any_call(
            "ol.extract",
            tags=expected_tags,
        )

        mock_stats.gauge.assert_called_once_with(
            "ol.event.size",
            mock.ANY,
            tags=expected_tags,
        )

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_complete_task_is_called_with_dag_owners_when_task_owner_is_default(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.owner = "airflow"  # Simulate default owner on task to force fallback to DAG owner
        listener.on_task_instance_success(None, task_instance)

        call_owners = listener.adapter.complete_task.call_args.kwargs["owners"]
        assert sorted(call_owners) == ["airflow", "another_owner"]

    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_adapter_complete_task_is_called_with_dag_description_when_task_doc_is_empty(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {"mapped_facet": 1}
        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()

        task_instance.task.doc_md = None  # Simulate lack of task doc to force fallback to DAG description
        listener.on_task_instance_success(None, task_instance)
        assert listener.adapter.complete_task.call_args.kwargs["job_description"] == "Test DAG Description"
        assert listener.adapter.complete_task.call_args.kwargs["job_description_type"] == "text/plain"

    @mock.patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._fork_execute")
    @mock.patch("airflow.providers.openlineage.plugins.adapter.OpenLineageAdapter.emit")
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener.submit_callable",
        new=direct_submit_call,
    )
    def test_adapter_complete_task_is_called_with_proper_arguments_for_db_task_instance_model(
        self,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
        mock_emit,
        mock_fork_execute,
        time_machine,
    ):
        """Tests that the 'complete_task' method of the OpenLineageAdapter is called with the correct arguments.

        This particular test is using TaskInstance model available on API Server and not on worker,
        to simulate the listener being called after task's state has been manually set via API.
        """
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)

        listener, task_instance = self._create_listener_and_task_instance(runtime_ti=False)
        listener._executor = MagicMock()  # satisfy `if not self.executor` guard
        delattr(task_instance, "task")  # Test api server path, where task is not available
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}

        listener.on_task_instance_success(None, task_instance)
        calls = listener.adapter.complete_task.call_args_list
        assert len(calls) == 1
        mock_get_task_parent_run_facet.assert_called_once_with(
            parent_run_id="2020-01-01T01:01:01+00:00.dag_id.0",
            parent_job_name=task_instance.dag_id,
            dr_conf={},
        )
        expected_args = dict(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            task=OperatorLineage(),
            nominal_start_time="2020-01-01T01:01:01+00:00",
            nominal_end_time="2020-01-01T01:01:01+00:00",
            tags=None,
            owners=None,
            job_description=None,
            job_description_type=None,
            run_facets={
                "parent": 4,
                "debug": "packages",
            },
        )
        assert calls[0][1] == expected_args
        # Regression guard: manual state-change emission must not go through _fork_execute.
        mock_fork_execute.assert_not_called()

        expected_args["run_id"] = "9d3b14f7-de91-40b6-aeef-e887e2c7673e"
        adapter = OpenLineageAdapter()
        adapter.complete_task(**expected_args)
        mock_emit.assert_called_once()

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_running_correctly_calls_openlineage_adapter_run_id_method(self):
        """Tests the OpenLineageListener's response when a task instance is in the running state.

        This test ensures that when an Airflow task instance transitions to the running state,
        the task's runId is built exactly once from the correct
        parameters derived from the task instance.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        listener.on_task_instance_running(None, task_instance)
        self.build_task_run_id.assert_called_once_with(
            dag_id="dag_id",
            task_id="task_id",
            logical_date=timezone.datetime(2020, 1, 1, 1, 1, 1),
            try_number=1,
            map_index=-1,
        )

    @pytest.mark.parametrize(
        ("sensor_mode", "task_reschedule_count", "should_emit_start"),
        [
            pytest.param("reschedule", 0, True, id="sensor_first_poke_emits_start"),
            pytest.param("reschedule", 3, False, id="sensor_later_poke_skips_start"),
            pytest.param("poke", 3, True, id="poke_sensor_ignores_reschedule_rows"),
            pytest.param(None, 3, True, id="non_sensor_with_reschedule_rows_still_emits"),
        ],
    )
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_mapped_task_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_running_skips_start_event_only_for_rescheduled_sensors(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_mapped_task_facet,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
        sensor_mode,
        task_reschedule_count,
        should_emit_start,
    ):
        """Only a reschedule-mode sensor may have its repeat START suppressed.

        Such a sensor re-runs to poke again without incrementing ``try_number``, so the run id is
        unchanged and a second START would show consumers the same run entering RUNNING twice. Any
        operator can accumulate ``TaskReschedule`` rows though, because a missing-Dag startup failure
        writes them before any listener hook fires, and those attempts have emitted nothing yet.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_airflow_mapped_task_facet.return_value = {}
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_debug_facet.return_value = {}
        if sensor_mode is not None:
            task_instance.task = BaseSensorOperator(  # type: ignore[assignment]
                task_id="sensor_task", dag=task_instance.task.dag, mode=sensor_mode
            )
        task_instance._ti_context_from_server.task_reschedule_count = task_reschedule_count

        listener.on_task_instance_running(None, task_instance)

        if should_emit_start:
            listener.adapter.start_task.assert_called_once()
        else:
            # Stopped at the guard rather than failing somewhere later in the emission path.
            listener.adapter.build_dag_run_id.assert_not_called()
            listener.adapter.start_task.assert_not_called()

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_failed_correctly_calls_openlineage_adapter_run_id_method(self):
        """Tests the OpenLineageListener's response when a task instance is in the failed state.

        This test ensures that when an Airflow task instance transitions to the failed state,
        the task's runId is built exactly once from the correct
        parameters derived from the task instance.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        on_task_failed_kwargs = {"error": ValueError("test")}

        listener.on_task_instance_failed(
            previous_state=None, task_instance=task_instance, **on_task_failed_kwargs
        )
        self.build_task_run_id.assert_called_once_with(
            dag_id="dag_id",
            task_id="task_id",
            logical_date=timezone.datetime(2020, 1, 1, 1, 1, 1),
            try_number=1,
            map_index=-1,
        )

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_success_correctly_calls_openlineage_adapter_run_id_method(self):
        """Tests the OpenLineageListener's response when a task instance is in the success state.

        This test ensures that when an Airflow task instance transitions to the success state,
        the task's runId is built exactly once from the correct
        parameters derived from the task instance.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        listener.on_task_instance_success(None, task_instance)
        self.build_task_run_id.assert_called_once_with(
            dag_id="dag_id",
            task_id="task_id",
            logical_date=timezone.datetime(2020, 1, 1, 1, 1, 1),
            try_number=1,
            map_index=-1,
        )

    @pytest.mark.parametrize(
        ("hook_name", "hook_kwargs", "adapter_method"),
        [
            pytest.param("on_task_instance_success", {}, "complete_task", id="success"),
            pytest.param("on_task_instance_failed", {"error": ValueError("boom")}, "fail_task", id="failed"),
            pytest.param("on_task_instance_skipped", {}, "complete_task", id="skipped"),
        ],
    )
    @pytest.mark.parametrize(
        ("ti_end_date", "expected_end_time"),
        [
            pytest.param(
                timezone.datetime(2023, 1, 2, 3, 4, 5),
                "2023-01-02T03:04:05+00:00",
                id="end_date_set_by_task_runner",
            ),
            pytest.param(None, "2023-01-03T13:01:01+00:00", id="end_date_not_set_falls_back_to_now"),
        ],
    )
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_terminal_event_time_comes_from_runtime_task_instance_end_date(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
        time_machine,
        hook_name,
        hook_kwargs,
        adapter_method,
        ti_end_date,
        expected_end_time,
    ):
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)
        listener, task_instance = self._create_listener_and_task_instance()
        task_instance.end_date = ti_end_date
        mock_get_user_provided_run_facets.return_value = {}
        mock_get_airflow_run_facet.return_value = {}
        mock_get_task_parent_run_facet.return_value = {}
        mock_debug_facet.return_value = {}

        getattr(listener, hook_name)(previous_state=None, task_instance=task_instance, **hook_kwargs)

        adapter_call = getattr(listener.adapter, adapter_method)
        adapter_call.assert_called_once()
        assert adapter_call.call_args.kwargs["end_time"] == expected_end_time
        # The facet must describe the same end date as the event, or its duration would disagree with it
        assert mock_get_airflow_run_facet.call_args.kwargs["end_date"] == timezone.parse(expected_end_time)

    @pytest.mark.parametrize("end_date", [None, "2023-01-02T03:04:05+00:00", MagicMock()])
    @mock.patch("airflow.providers.openlineage.plugins.listener.timezone")
    def test_get_task_end_date_ignores_values_that_are_not_datetimes(self, mock_timezone, end_date):
        mock_timezone.utcnow.return_value = timezone.datetime(2023, 1, 3, 13, 1, 1)
        task_instance = MagicMock(end_date=end_date)

        assert _get_task_end_date(task_instance) == timezone.datetime(2023, 1, 3, 13, 1, 1)

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    def test_listener_on_task_instance_running_do_not_call_adapter_when_disabled_operator(
        self, mock_get_user_provided_run_facets, mock_get_airflow_run_facet, mock_disabled
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_facet": 2}
        mock_get_airflow_run_facet.return_value = {"airflow_run_facet": 3}
        mock_disabled.return_value = EmissionPolicy(
            emit=False,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        listener.on_task_instance_running(None, task_instance)
        mock_disabled.assert_called_once_with(operator=task_instance.task, dag_id="dag_id", task_id="task_id")
        listener.adapter.build_dag_run_id.assert_not_called()
        self.build_task_run_id.assert_not_called()
        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.start_task.assert_not_called()

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    def test_listener_on_task_instance_failed_do_not_call_adapter_when_disabled_operator(
        self, mock_get_user_provided_run_facets, mock_disabled
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_facet": 2}
        mock_disabled.return_value = EmissionPolicy(
            emit=False,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        on_task_failed_kwargs = {"error": ValueError("test")}

        listener.on_task_instance_failed(
            previous_state=None, task_instance=task_instance, **on_task_failed_kwargs
        )
        mock_disabled.assert_called_once_with(operator=task_instance.task, dag_id="dag_id", task_id="task_id")
        listener.adapter.build_dag_run_id.assert_not_called()
        self.build_task_run_id.assert_not_called()
        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.fail_task.assert_not_called()

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    def test_listener_on_task_instance_success_do_not_call_adapter_when_disabled_operator(
        self, mock_get_user_provided_run_facets, mock_disabled
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_facet": 2}
        mock_disabled.return_value = EmissionPolicy(
            emit=False,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        listener.on_task_instance_success(None, task_instance)
        mock_disabled.assert_called_once_with(operator=task_instance.task, dag_id="dag_id", task_id="task_id")
        listener.adapter.build_dag_run_id.assert_not_called()
        self.build_task_run_id.assert_not_called()
        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.complete_task.assert_not_called()

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_on_task_instance_skipped_correctly_calls_openlineage_adapter_run_id_method(self):
        """Tests the OpenLineageListener's response when a task instance is skipped.

        This test ensures that when an Airflow task instance is skipped via AirflowSkipException,
        the task's runId is built exactly once from the correct
        parameters derived from the task instance.
        """
        listener, task_instance = self._create_listener_and_task_instance()
        listener.on_task_instance_skipped(previous_state=None, task_instance=task_instance)
        self.build_task_run_id.assert_called_once_with(
            dag_id="dag_id",
            task_id="task_id",
            logical_date=timezone.datetime(2020, 1, 1, 1, 1, 1),
            try_number=1,
            map_index=-1,
        )

    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    def test_listener_on_task_instance_skipped_do_not_call_adapter_when_disabled_operator(
        self, mock_get_user_provided_run_facets, mock_disabled
    ):
        listener, task_instance = self._create_listener_and_task_instance()
        mock_get_user_provided_run_facets.return_value = {"custom_facet": 2}
        mock_disabled.return_value = EmissionPolicy(
            emit=False,
            extract_operator_metadata=True,
            include_source_code=True,
            hook_lineage=True,
            include_full_task_info=False,
        )

        listener.on_task_instance_skipped(previous_state=None, task_instance=task_instance)
        mock_disabled.assert_called_once_with(operator=task_instance.task, dag_id="dag_id", task_id="task_id")
        listener.adapter.build_dag_run_id.assert_not_called()
        self.build_task_run_id.assert_not_called()
        listener.extractor_manager.extract_metadata.assert_not_called()
        listener.adapter.complete_task.assert_not_called()

    @pytest.mark.parametrize(
        ("team_name", "expected_tags"),
        [
            pytest.param(
                None,
                {
                    "event_type": "complete",
                    "operator_name": "emptyoperator",
                },
                id="without_team",
            ),
            pytest.param(
                "team_a",
                {
                    "event_type": "complete",
                    "operator_name": "emptyoperator",
                    "team_name": "team_a",
                },
                id="with_team",
                marks=pytest.mark.skipif(
                    not AIRFLOW_V_3_3_PLUS,
                    reason="team_name metrics require Airflow 3.3+",
                ),
            ),
        ],
    )
    @mock.patch("airflow.providers.openlineage.plugins.listener.Serde.to_json")
    @mock.patch("airflow.providers.openlineage.plugins.listener.DagRunInfo.team_name")
    @mock.patch("airflow.providers.openlineage.plugins.listener.Stats")
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_run_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_user_provided_run_facets")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute",
        new=regular_call,
    )
    def test_adapter_complete_task_is_called_with_proper_arguments_on_skip(
        self,
        mock_get_user_provided_run_facets,
        mock_get_airflow_run_facet,
        mock_get_task_parent_run_facet,
        mock_disabled,
        mock_debug_facet,
        mock_debug_mode,
        mock_stats,
        mock_team_name,
        mock_to_json,
        time_machine,
        team_name,
        expected_tags,
    ):
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)

        listener, task_instance = self._create_listener_and_task_instance()

        mock_get_user_provided_run_facets.return_value = {"custom_user_facet": 2, "parent": 99}
        mock_get_airflow_run_facet.return_value = {"airflow": {"task": "..."}}
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}
        mock_disabled.return_value = EmissionPolicy.defaults()
        mock_team_name.return_value = team_name
        mock_to_json.return_value = "{}"

        fake_event = SimpleNamespace(
            run=SimpleNamespace(
                facets=(
                    {}
                    if team_name is None
                    else {
                        "airflow": SimpleNamespace(
                            dagRun=SimpleNamespace(
                                dag_team_name=team_name,
                            )
                        )
                    }
                )
            )
        )
        listener.adapter.complete_task.return_value = fake_event

        listener.on_task_instance_skipped(previous_state=None, task_instance=task_instance)

        listener.adapter.complete_task.assert_called_once_with(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            task=listener.extractor_manager.extract_metadata(),
            owners=["task_owner"],
            tags={"tag1", "tag2"},
            job_description="TASK Description",
            job_description_type="text/markdown",
            nominal_start_time=None,
            nominal_end_time=None,
            run_facets={
                "parent": 4,
                "custom_user_facet": 2,
                "airflow": {"task": "..."},
                "debug": "packages",
            },
        )

        mock_stats.timer.assert_any_call(
            "ol.extract",
            tags=expected_tags,
        )

        mock_stats.gauge.assert_called_once_with(
            "ol.event.size",
            mock.ANY,
            tags=expected_tags,
        )

    @mock.patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._fork_execute")
    @mock.patch("airflow.providers.openlineage.plugins.adapter.OpenLineageAdapter.emit")
    @mock.patch("airflow.providers.openlineage.conf.debug_mode", return_value=True)
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_airflow_debug_facet")
    @mock.patch("airflow.providers.openlineage.plugins.listener.get_task_parent_run_facet")
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener.submit_callable",
        new=direct_submit_call,
    )
    def test_adapter_complete_task_is_called_with_proper_arguments_for_db_task_instance_model_on_skip(
        self,
        mock_get_task_parent_run_facet,
        mock_debug_facet,
        mock_debug_mode,
        mock_emit,
        mock_fork_execute,
        time_machine,
    ):
        """Tests that the 'complete_task' method of the OpenLineageAdapter is called with the correct arguments.

        This particular test is using TaskInstance model available on API Server and not on worker,
        to simulate the listener being called after task's state has been manually set to SKIPPED via API.
        """
        time_machine.move_to(timezone.datetime(2023, 1, 3, 13, 1, 1), tick=False)

        listener, task_instance = self._create_listener_and_task_instance(runtime_ti=False)
        listener._executor = MagicMock()  # satisfy `if not self.executor` guard
        delattr(task_instance, "task")  # Test api server path, where task is not available
        mock_get_task_parent_run_facet.return_value = {"parent": 4}
        mock_debug_facet.return_value = {"debug": "packages"}

        listener.on_task_instance_skipped(previous_state=None, task_instance=task_instance)
        calls = listener.adapter.complete_task.call_args_list
        assert len(calls) == 1
        mock_get_task_parent_run_facet.assert_called_once_with(
            parent_run_id="2020-01-01T01:01:01+00:00.dag_id.0",
            parent_job_name=task_instance.dag_id,
            dr_conf={},
        )
        expected_args = dict(
            end_time="2023-01-03T13:01:01+00:00",
            job_name="dag_id.task_id",
            run_id="2020-01-01T01:01:01+00:00.dag_id.task_id.1.-1",
            task=OperatorLineage(),
            nominal_start_time="2020-01-01T01:01:01+00:00",
            nominal_end_time="2020-01-01T01:01:01+00:00",
            tags=None,
            owners=None,
            job_description=None,
            job_description_type=None,
            run_facets={
                "parent": 4,
                "debug": "packages",
            },
        )
        assert calls[0][1] == expected_args
        # Regression guard: manual state-change emission must not go through _fork_execute.
        mock_fork_execute.assert_not_called()

        expected_args["run_id"] = "9d3b14f7-de91-40b6-aeef-e887e2c7673e"
        adapter = OpenLineageAdapter()
        adapter.complete_task(**expected_args)
        mock_emit.assert_called_once()

    @pytest.mark.parametrize(
        ("max_workers", "expected"),
        [
            (None, 1),
            ("8", 8),
        ],
    )
    @mock.patch("airflow.providers.openlineage.plugins.listener.ProcessPoolExecutor", autospec=True)
    def test_listener_on_dag_run_state_changes_configure_process_pool_size(
        self, mock_executor, max_workers, expected
    ):
        """mock ProcessPoolExecutor and check if conf.dag_state_change_process_pool_size is applied to max_workers"""
        listener = OpenLineageListener()
        # mock ProcessPoolExecutor class
        with conf_vars({("openlineage", "dag_state_change_process_pool_size"): max_workers}):
            listener.on_dag_run_running(mock.MagicMock(), None)
        mock_executor.assert_called_once_with(max_workers=expected, initializer=mock.ANY)
        mock_executor.return_value.submit.assert_called_once()

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("method", "dag_run_state"),
        [
            ("on_dag_run_running", DagRunState.RUNNING),
            ("on_dag_run_success", DagRunState.SUCCESS),
            ("on_dag_run_failed", DagRunState.FAILED),
        ],
    )
    @patch("airflow.providers.openlineage.plugins.adapter.OpenLineageAdapter.emit")
    def test_listener_on_dag_run_state_changes(self, mock_emit, method, dag_run_state, create_task_instance):
        mock_executor = MockExecutor()
        ti = create_task_instance(dag_id="dag", task_id="op")
        ti.start_date = datetime(2020, 1, 1, tzinfo=timezone.utc)
        ti.end_date = datetime(2020, 1, 1, 1, tzinfo=timezone.utc)
        # Change the state explicitly to set end_date following the logic in the method
        ti.dag_run.set_state(dag_run_state)
        with mock.patch(
            "airflow.providers.openlineage.plugins.listener.ProcessPoolExecutor", return_value=mock_executor
        ):
            listener = OpenLineageListener()
            getattr(listener, method)(ti.dag_run, None)
            assert mock_executor.submitted is True
            assert mock_executor.succeeded is True
            mock_emit.assert_called_once()

    def test_listener_logs_failed_serialization(self):
        listener = OpenLineageListener()
        callback_future = Future()

        def set_result(*args, **kwargs):
            callback_future.set_result(True)

        listener.log = MagicMock()
        listener.log.warning = MagicMock(side_effect=set_result)
        listener.adapter = OpenLineageAdapter(
            client=OpenLineageClient(transport=ConsoleTransport(config=ConsoleConfig()))
        )
        event_time = timezone.utcnow()
        fut = listener.submit_callable(
            listener.adapter.dag_failed,
            dag_id="",
            run_id="",
            end_date=event_time,
            logical_date=callback_future,
            clear_number=0,
            dag_run_state=DagRunState.FAILED,
            task_ids=["task_id"],
            msg="",
        )
        assert fut.exception(10)
        callback_future.result(10)
        assert callback_future.done()
        listener.log.debug.assert_not_called()
        listener.log.warning.assert_called_once()

    def test_submit_callable_recreates_executor_on_broken_pool(self):
        """When a child process dies and BrokenProcessPool is raised, the
        listener should shut down the broken executor, create a fresh one, and
        retry the submission."""
        from concurrent.futures.process import BrokenProcessPool

        listener = OpenLineageListener()
        broken_executor = MagicMock()
        broken_executor.submit.side_effect = BrokenProcessPool()
        new_executor = MagicMock()
        new_future = MagicMock()
        new_executor.submit.return_value = new_future

        listener._executor = broken_executor
        listener.log = MagicMock()

        def dummy_callable():
            pass

        with mock.patch(
            "airflow.providers.openlineage.plugins.listener.ProcessPoolExecutor",
            return_value=new_executor,
        ):
            fut = listener.submit_callable(dummy_callable, "arg1", kwarg1="val1")

        broken_executor.shutdown.assert_called_once_with(wait=False)
        new_executor.submit.assert_called_once_with(dummy_callable, "arg1", kwarg1="val1")
        new_future.add_done_callback.assert_called_once_with(listener.log_submit_error)
        assert fut is new_future
        listener.log.warning.assert_called_once()
        assert "recreating" in listener.log.warning.call_args[0][0]

    def test_submit_callable_recreates_executor_after_shutdown(self):
        """A pool shut down by `before_stopping` must be replaced, not submitted to."""
        listener = OpenLineageListener()
        dead_executor = MagicMock(spec=ProcessPoolExecutor)
        dead_executor.submit.side_effect = RuntimeError("cannot schedule new futures after shutdown")
        new_executor = MagicMock(spec=ProcessPoolExecutor)
        listener._executor = dead_executor
        listener.log = MagicMock(spec=logging.Logger)

        with mock.patch(
            "airflow.providers.openlineage.plugins.listener.ProcessPoolExecutor",
            return_value=new_executor,
        ):
            fut = listener.submit_callable(lambda: None)

        assert fut is new_executor.submit.return_value
        assert listener._executor is new_executor

    def test_before_stopping_does_not_create_executor(self):
        """On the task runner this hook fires per task; it must not spawn a pool to tear it down."""
        listener = OpenLineageListener()

        with mock.patch(
            "airflow.providers.openlineage.plugins.listener.ProcessPoolExecutor"
        ) as mock_pool_cls:
            listener.before_stopping(MagicMock())

        mock_pool_cls.assert_not_called()
        assert listener._executor is None

    def test_before_stopping_detaches_executor(self):
        executor = MagicMock(spec=ProcessPoolExecutor)
        listener = OpenLineageListener()
        listener._executor = executor

        listener.before_stopping(MagicMock())

        executor.shutdown.assert_called_once_with(wait=True)
        assert listener._executor is None

    def test_before_stopping_swallows_shutdown_failure(self):
        """A timed-out or off-main-thread shutdown must not escape the hook.

        `AirflowTaskTimeout` derives from `BaseException`, so the guard cannot be `except Exception`.
        """
        executor = MagicMock(spec=ProcessPoolExecutor)
        executor.shutdown.side_effect = [AirflowTaskTimeout("timed out"), None]
        listener = OpenLineageListener()
        listener._executor = executor
        listener.log = MagicMock(spec=logging.Logger)

        listener.before_stopping(MagicMock())

        assert executor.shutdown.call_args_list == [mock.call(wait=True), mock.call(wait=False)]
        assert listener._executor is None
        listener.log.warning.assert_called_once()

    @mock.patch("airflow.providers.openlineage.plugins.listener.logging.shutdown")
    @mock.patch("airflow.providers.openlineage.plugins.listener.os._exit")
    @mock.patch("airflow.providers.openlineage.plugins.listener.os.fork", return_value=0)
    def test_fork_execute_child_exits_on_base_exception(self, mock_fork, mock_exit, mock_log_shutdown):
        """A SIGINT to the process group reaches the child as KeyboardInterrupt.

        The child must never return: doing so leaves a duplicate task runner behind, sharing the
        supervisor connection with the real one.
        """
        listener = OpenLineageListener()
        listener.log = MagicMock(spec=logging.Logger)

        listener._fork_execute(
            mock.Mock(spec=Callable, side_effect=KeyboardInterrupt("ctrl-c")), "on_running"
        )

        mock_exit.assert_called_once_with(0)
        mock_log_shutdown.assert_called_once()
        listener.log.warning.assert_called_once()

    @mock.patch("airflow.providers.openlineage.plugins.listener.logging.shutdown")
    @mock.patch("airflow.providers.openlineage.plugins.listener.os._exit")
    @mock.patch("airflow.providers.openlineage.plugins.listener.os.fork", return_value=0)
    def test_fork_execute_child_exits_when_setup_fails(self, mock_fork, mock_exit, mock_log_shutdown):
        """A failure before the emission call must still exit, not unwind into the caller."""
        listener = OpenLineageListener()
        listener.log = MagicMock(spec=logging.Logger)
        callable_ = mock.Mock(spec=Callable)

        with mock.patch(
            "airflow.providers.openlineage.plugins.listener.getproctitle",
            side_effect=OSError("cannot read proc title"),
        ):
            listener._fork_execute(callable_, "on_running")

        callable_.assert_not_called()
        mock_exit.assert_called_once_with(0)
        listener.log.warning.assert_called_once()

    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.logging.shutdown",
        side_effect=RuntimeError("handler close failed"),
    )
    @mock.patch("airflow.providers.openlineage.plugins.listener.os._exit")
    @mock.patch("airflow.providers.openlineage.plugins.listener.os.fork", return_value=0)
    def test_fork_execute_child_exits_when_logging_shutdown_raises(
        self, mock_fork, mock_exit, mock_log_shutdown
    ):
        """logging.shutdown() raising must not bypass os._exit(0).

        A remote task-log handler (S3/GCS) whose close() raises, or a handler lock held
        at fork time, can make logging.shutdown() propagate out of the finally block.
        Without the nested finally the child unwinds into the task runner and runs as a
        second process sharing the supervisor connection.
        """
        listener = OpenLineageListener()
        listener.log = MagicMock(spec=logging.Logger)

        # In the real process os._exit(0) terminates execution before the RuntimeError
        # can propagate; with a mocked os._exit the exception surfaces in the test.
        with pytest.raises(RuntimeError, match="handler close failed"):
            listener._fork_execute(mock.Mock(spec=Callable), "on_running")

        mock_exit.assert_called_once_with(0)


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 2 tests")
@pytest.mark.filterwarnings("ignore::airflow.exceptions.AirflowProviderDeprecationWarning")
class TestOpenLineageSelectiveEnableAirflow2:
    def setup_method(self):
        date = timezone.datetime(2022, 1, 1)
        self.dag = DAG(
            "test_selective_enable",
            schedule=None,
            start_date=date,
        )

        def simple_callable(**kwargs):
            return None

        self.task_1 = PythonOperator(
            task_id="test_task_selective_enable_1", dag=self.dag, python_callable=simple_callable
        )
        self.task_2 = PythonOperator(
            task_id="test_task_selective_enable_2", dag=self.dag, python_callable=simple_callable
        )
        run_id = str(uuid.uuid1())
        self.dagrun = self.dag.create_dagrun(
            run_id=run_id,
            data_interval=(date, date),
            run_type=types.DagRunType.MANUAL,
            state=DagRunState.QUEUED,
            execution_date=date,
        )
        self.task_instance_1 = TaskInstance(self.task_1, run_id=run_id, map_index=-1)
        self.task_instance_2 = TaskInstance(self.task_2, run_id=run_id, map_index=-1)
        self.task_instance_1.dag_run = self.task_instance_2.dag_run = self.dagrun

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize(
        ("selective_enable", "enable_dag", "expected_call_count"),
        [
            ("True", True, 3),
            ("False", True, 3),
            ("True", False, 0),
            ("False", False, 3),
        ],
    )
    def test_listener_with_dag_enabled(self, selective_enable, enable_dag, expected_call_count):
        """Tests listener's behaviour with selective-enable on DAG level."""

        if enable_dag:
            enable_lineage(self.dag)

        with conf_vars({("openlineage", "selective_enable"): selective_enable}):
            listener = OpenLineageListener()
            listener._executor = mock.Mock()

            # run all three DagRun-related hooks
            listener.on_dag_run_running(self.dagrun, msg="test running")
            listener.on_dag_run_failed(self.dagrun, msg="test failure")
            listener.on_dag_run_success(self.dagrun, msg="test success")

    @pytest.mark.parametrize(
        ("selective_enable", "enable_task", "expected_dag_call_count", "expected_task_call_count"),
        [
            ("True", True, 3, 3),
            ("False", True, 3, 3),
            ("True", False, 0, 0),
            ("False", False, 3, 3),
        ],
    )
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_listener_with_task_enabled(
        self, selective_enable, enable_task, expected_dag_call_count, expected_task_call_count
    ):
        """Tests listener's behaviour with selective-enable on task level."""

        if enable_task:
            enable_lineage(self.task_1)

        on_task_failed_kwargs = {"error": ValueError("test")}

        with conf_vars({("openlineage", "selective_enable"): selective_enable}):
            listener = OpenLineageListener()
            listener._executor = mock.Mock()
            listener.extractor_manager = mock.Mock()
            listener.adapter = mock.Mock()

            # run all three DagRun-related hooks
            listener.on_dag_run_running(self.dagrun, msg="test running")
            listener.on_dag_run_failed(self.dagrun, msg="test failure")
            listener.on_dag_run_success(self.dagrun, msg="test success")

            assert expected_dag_call_count == listener._executor.submit.call_count

            # run TaskInstance-related hooks for lineage enabled task
            listener.on_task_instance_running(None, self.task_instance_1, None)
            listener.on_task_instance_success(None, self.task_instance_1, None)
            listener.on_task_instance_failed(
                previous_state=None, task_instance=self.task_instance_1, **on_task_failed_kwargs, session=None
            )

            assert expected_task_call_count == listener.extractor_manager.extract_metadata.call_count

            # run TaskInstance-related hooks for lineage disabled task
            listener.on_task_instance_running(None, self.task_instance_2, None)
            listener.on_task_instance_success(None, self.task_instance_2, None)
            listener.on_task_instance_failed(
                previous_state=None, task_instance=self.task_instance_2, **on_task_failed_kwargs, session=None
            )

            # with selective-enable disabled both task_1 and task_2 should trigger metadata extraction
            if selective_enable == "False":
                expected_task_call_count *= 2

            assert expected_task_call_count == listener.extractor_manager.extract_metadata.call_count

    @pytest.mark.parametrize(
        ("selective_enable", "enable_task", "expected_call_count", "expected_task_call_count"),
        [
            ("True", True, 3, 3),
            ("False", True, 3, 3),
            ("True", False, 0, 0),
            ("False", False, 3, 3),
        ],
    )
    @mock.patch(
        "airflow.providers.openlineage.plugins.listener.OpenLineageListener._execute", new=regular_call
    )
    def test_listener_with_dag_disabled_task_enabled(
        self, selective_enable, enable_task, expected_call_count, expected_task_call_count
    ):
        """Tests listener's behaviour with selective-enable on task level with DAG disabled."""
        disable_lineage(self.dag)

        if enable_task:
            enable_lineage(self.task_1)

        on_task_failed_kwargs = {"error": ValueError("test")}

        with conf_vars({("openlineage", "selective_enable"): selective_enable}):
            listener = OpenLineageListener()
            listener._executor = mock.Mock()
            listener.extractor_manager = mock.Mock()
            listener.adapter = mock.Mock()

            # run all three DagRun-related hooks
            listener.on_dag_run_running(self.dagrun, msg="test running")
            listener.on_dag_run_failed(self.dagrun, msg="test failure")
            listener.on_dag_run_success(self.dagrun, msg="test success")

            # run TaskInstance-related hooks for lineage enabled task
            listener.on_task_instance_running(None, self.task_instance_1, session=None)
            listener.on_task_instance_success(None, self.task_instance_1, session=None)
            listener.on_task_instance_failed(
                previous_state=None, task_instance=self.task_instance_1, **on_task_failed_kwargs, session=None
            )

        assert expected_call_count == listener._executor.submit.call_count
        assert expected_task_call_count == listener.extractor_manager.extract_metadata.call_count


class TestExecuteRouting:
    """Tests for `_execute` fork/thread routing and the `_thread_execute` bound (#65714 follow-up)."""

    @conf_vars({("openlineage", "execute_in_thread"): "False"})
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._thread_execute")
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._fork_execute")
    def test_execute_uses_fork_by_default(self, mock_fork, mock_thread):
        listener = OpenLineageListener()
        callable_ = MagicMock()

        listener._execute(callable_, "on_running", use_fork=True)

        mock_fork.assert_called_once_with(callable_, "on_running")
        mock_thread.assert_not_called()
        callable_.assert_not_called()

    @conf_vars({("openlineage", "execute_in_thread"): "True"})
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._thread_execute")
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._fork_execute")
    def test_execute_uses_thread_when_enabled(self, mock_fork, mock_thread):
        listener = OpenLineageListener()
        callable_ = MagicMock()

        listener._execute(callable_, "on_running", use_fork=True)

        mock_thread.assert_called_once_with(callable_, "on_running")
        mock_fork.assert_not_called()
        callable_.assert_not_called()

    @conf_vars({("openlineage", "execute_in_thread"): "True"})
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._thread_execute")
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageListener._fork_execute")
    def test_execute_runs_inline_without_fork_flag(self, mock_fork, mock_thread):
        # use_fork=False always runs the callable directly, regardless of execute_in_thread.
        listener = OpenLineageListener()
        callable_ = MagicMock()

        listener._execute(callable_, "on_state_change", use_fork=False)

        callable_.assert_called_once_with()
        mock_fork.assert_not_called()
        mock_thread.assert_not_called()

    @conf_vars({("openlineage", "execute_in_thread"): "True", ("openlineage", "execution_timeout"): "5"})
    def test_thread_execute_runs_callable_to_completion(self):
        listener = OpenLineageListener()
        result = {"ran": False}

        def _emit():
            result["ran"] = True

        listener._thread_execute(_emit, "on_running")

        assert result["ran"] is True

    @conf_vars({("openlineage", "execute_in_thread"): "True", ("openlineage", "execution_timeout"): "1"})
    def test_thread_execute_is_bounded_and_abandons_overrunning_emission(self):
        import threading
        import time

        listener = OpenLineageListener()
        started = threading.Event()
        release = threading.Event()
        finished = {"v": False}

        def _slow_emit():
            started.set()
            # Block far longer than execution_timeout; released by the test for cleanup.
            release.wait(timeout=30)
            finished["v"] = True

        try:
            t0 = time.monotonic()
            listener._thread_execute(_slow_emit, "on_running")
            elapsed = time.monotonic() - t0

            # The emission started, but `_thread_execute` returned without waiting for it:
            # bounded by execution_timeout (1s), never blocking for the full 30s emission.
            assert started.is_set()
            assert finished["v"] is False
            assert elapsed < 10
        finally:
            release.set()

    @conf_vars({("openlineage", "execute_in_thread"): "True", ("openlineage", "execution_timeout"): "5"})
    def test_thread_execute_swallows_callable_exception(self):
        listener = OpenLineageListener()
        listener.log = MagicMock()

        def _failing_emit():
            raise RuntimeError("boom")

        listener._thread_execute(_failing_emit, "on_running")

        listener.log.warning.assert_called_once()
        assert "on_running" in listener.log.warning.call_args.args


def _build_listener_asset_event(*, source_task_id=None, extra=None):
    from airflow.serialization.definitions.assets import SerializedAsset

    # Without the event id and source watcher fields, so the listener behaves the same whichever core
    # version is installed; both shapes are covered by the asset event helper tests in test_utils.
    return SimpleNamespace(
        asset=SerializedAsset(name="orders", uri="s3://bucket/orders", group="asset", extra={}, watchers=[]),
        extra={"from_trigger": True, "payload": {"order_id": 1}} if extra is None else extra,
        source_dag_id=None,
        source_task_id=source_task_id,
        source_run_id=None,
        source_map_index=None,
        source_aliases=[],
        partition_key=None,
    )


@pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Asset event listener hook requires Airflow 3.2+")
class TestOpenLineageListenerAssetEvents:
    @pytest.mark.parametrize(
        ("source_task_id", "extra"),
        [
            pytest.param("producer_task", {}, id="task"),
            pytest.param(None, {"custom": "value"}, id="rest-api"),
        ],
    )
    @patch("airflow.providers.openlineage.plugins.listener._AssetWatcherEventEmitter", autospec=True)
    def test_ignores_asset_events_not_produced_by_asset_watcher(
        self, mock_emitter_cls, source_task_id, extra
    ):
        listener = OpenLineageListener()

        listener.on_asset_event_emitted(
            asset_event=_build_listener_asset_event(source_task_id=source_task_id, extra=extra)
        )

        mock_emitter_cls.return_value.submit.assert_not_called()

    @time_machine.travel(datetime(2026, 11, 4, 12, 0, tzinfo=timezone.utc), tick=False)
    @pytest.mark.parametrize(("queue_size", "expected_max_queue_size"), [(None, 100), ("5", 5)])
    @patch("airflow.providers.openlineage.plugins.listener._AssetWatcherEventEmitter", autospec=True)
    def test_submits_asset_watcher_event_with_event_time(
        self, mock_emitter_cls, queue_size, expected_max_queue_size
    ):
        mock_emitter_cls.return_value.pid = os.getpid()
        listener = OpenLineageListener()
        asset_event = _build_listener_asset_event()

        with conf_vars({("openlineage", "asset_watcher_event_queue_size"): queue_size}):
            listener.on_asset_event_emitted(asset_event=asset_event)
            listener.on_asset_event_emitted(asset_event=asset_event)

        mock_emitter_cls.assert_called_once_with(expected_max_queue_size)
        assert (
            mock_emitter_cls.return_value.submit.mock_calls
            == [call(asset_event, datetime(2026, 11, 4, 12, 0, tzinfo=timezone.utc))] * 2
        )

    @patch("airflow.providers.openlineage.plugins.listener._AssetWatcherEventEmitter", autospec=True)
    def test_builds_a_new_emitter_in_a_forked_process(self, mock_emitter_cls):
        parent_emitter, child_emitter = MagicMock(pid=1), MagicMock(pid=2)
        mock_emitter_cls.side_effect = [parent_emitter, child_emitter]
        listener = OpenLineageListener()
        asset_event = _build_listener_asset_event()

        with patch("airflow.providers.openlineage.plugins.listener.os.getpid", return_value=1):
            listener.on_asset_event_emitted(asset_event=asset_event)
        with patch("airflow.providers.openlineage.plugins.listener.os.getpid", return_value=2):
            listener.on_asset_event_emitted(asset_event=asset_event)

        parent_emitter.submit.assert_called_once()
        child_emitter.submit.assert_called_once()

    @pytest.mark.parametrize(
        ("conf_overrides", "log_level"),
        [
            pytest.param(
                {("openlineage", "emission_policy"): '[{"scope": {}, "controls": {"emit": false}}]'},
                "info",
                id="emit-disabled",
            ),
            pytest.param(
                {
                    ("openlineage", "emission_policy"): (
                        '[{"scope": {}, "controls": {"emit_asset_watcher_events": false}}]'
                    )
                },
                "info",
                id="asset-watcher-events-disabled",
            ),
            pytest.param(
                {("openlineage", "asset_watcher_event_queue_size"): "0"}, "info", id="zero-queue-size"
            ),
            pytest.param(
                {("openlineage", "asset_watcher_event_queue_size"): "-1"}, "info", id="negative-queue-size"
            ),
            pytest.param(
                {("openlineage", "asset_watcher_event_queue_size"): "many"},
                "warning",
                id="invalid-queue-size",
            ),
        ],
    )
    @patch("airflow.providers.openlineage.plugins.listener._AssetWatcherEventEmitter", autospec=True)
    def test_creates_nothing_and_logs_once_when_asset_watcher_events_are_disabled(
        self, mock_emitter_cls, conf_overrides, log_level
    ):
        listener = OpenLineageListener()
        listener.log = MagicMock(spec=logging.Logger)

        with conf_vars(conf_overrides):
            listener.on_asset_event_emitted(asset_event=_build_listener_asset_event())
            listener.on_asset_event_emitted(asset_event=_build_listener_asset_event())

        mock_emitter_cls.assert_not_called()
        assert listener._asset_watcher_event_emitter is None
        getattr(listener.log, log_level).assert_called_once()

    @patch(
        "airflow.providers.openlineage.plugins.listener._AssetWatcherEventEmitter",
        autospec=True,
        side_effect=RuntimeError("can't start new thread"),
    )
    def test_turns_events_off_when_emitter_thread_cannot_start(self, mock_emitter_cls):
        listener = OpenLineageListener()
        listener.log = MagicMock(spec=logging.Logger)

        listener.on_asset_event_emitted(asset_event=_build_listener_asset_event())
        listener.on_asset_event_emitted(asset_event=_build_listener_asset_event())

        mock_emitter_cls.assert_called_once()
        listener.log.warning.assert_called_once()

    @patch(
        "airflow.providers.openlineage.plugins.listener.get_asset_event_output_datasets",
        autospec=True,
        return_value=[],
    )
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageAdapter", autospec=True)
    def test_hook_does_not_wait_for_a_hanging_transport(self, mock_adapter_cls, _):
        in_transport, release = threading.Event(), threading.Event()

        def _hang(**_):
            in_transport.set()
            release.wait(timeout=30)

        mock_adapter_cls.return_value.asset_event.side_effect = _hang
        listener = OpenLineageListener()
        listener.log = MagicMock(spec=logging.Logger)
        asset_event = _build_listener_asset_event()
        try:
            with conf_vars({("openlineage", "asset_watcher_event_queue_size"): "5"}):
                listener.on_asset_event_emitted(asset_event=asset_event)
                assert in_transport.wait(timeout=10)
                emitter = listener._asset_watcher_event_emitter
                emitter.log = MagicMock(spec=logging.Logger)
                for _ in range(1000):
                    started = time.monotonic()
                    listener.on_asset_event_emitted(asset_event=asset_event)
                    assert time.monotonic() - started < 1
        finally:
            release.set()

        # One event is held by the hanging transport, five wait in the queue and the rest are dropped.
        assert emitter._dropped_count == 995
        listener.log.warning.assert_not_called()
        emitter.log.warning.assert_not_called()

    @patch("airflow.providers.openlineage.plugins.listener._AssetWatcherEventEmitter", autospec=True)
    def test_before_stopping_logs_unsent_asset_watcher_events(self, mock_emitter_cls):
        mock_emitter_cls.return_value.pid = os.getpid()
        listener = OpenLineageListener()
        listener.on_asset_event_emitted(asset_event=_build_listener_asset_event())

        listener.before_stopping(component=MagicMock())

        mock_emitter_cls.return_value.log_unsent_events.assert_called_once_with()

    @patch(
        "airflow.providers.openlineage.plugins.listener.is_asset_event_from_asset_watcher",
        autospec=True,
        side_effect=RuntimeError("boom"),
    )
    def test_does_not_raise_when_handling_asset_event_fails(self, _):
        listener = OpenLineageListener()
        listener.log = MagicMock(spec=logging.Logger)

        listener.on_asset_event_emitted(asset_event=_build_listener_asset_event())

        listener.log.warning.assert_called_once()
        assert "boom" in [str(arg) for arg in listener.log.warning.call_args.args]
        listener.log.debug.assert_called_once_with("Exception details:", exc_info=True)


@pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Asset event listener hook requires Airflow 3.2+")
class TestAssetWatcherEventEmitter:
    EVENT_TIME = datetime(2026, 11, 4, 12, 0, tzinfo=timezone.utc)
    ASSET_DATASET = OpenLineageDataset(namespace="file://host", name="/orders.csv")

    @patch.object(_AssetWatcherEventEmitter, "_emit", autospec=True)
    def test_emits_submitted_events_on_a_daemon_thread(self, mock_emit):
        emitter = _AssetWatcherEventEmitter(max_queue_size=10)
        asset_event = _build_listener_asset_event()
        emitted_on: list[threading.Thread] = []
        done = threading.Event()

        def _record(*_):
            emitted_on.append(threading.current_thread())
            done.set()

        mock_emit.side_effect = _record

        emitter.submit(asset_event, self.EVENT_TIME)
        assert done.wait(timeout=10)
        mock_emit.assert_called_once_with(emitter, asset_event, self.EVENT_TIME)
        assert emitted_on[0] is not threading.main_thread()
        assert emitted_on[0].daemon

    @patch.object(_AssetWatcherEventEmitter, "_emit", autospec=True)
    def test_idle_thread_waits_for_the_next_event_without_a_timeout(self, mock_emit):
        emitter = _AssetWatcherEventEmitter(max_queue_size=10)
        get_spy = MagicMock(wraps=emitter._queue.get)
        emitter._queue.get = get_spy

        emitter.submit(_build_listener_asset_event(), self.EVENT_TIME)

        deadline = time.monotonic() + 10
        while not get_spy.called and time.monotonic() < deadline:
            time.sleep(0.01)
        mock_emit.assert_called_once()
        get_spy.assert_called_once_with(timeout=None)

    @patch.object(_AssetWatcherEventEmitter, "DROPPED_EVENTS_LOG_INTERVAL", 0.05)
    @patch.object(_AssetWatcherEventEmitter, "_emit", autospec=True)
    def test_counts_dropped_events_and_logs_them_from_the_thread(self, mock_emit):
        emitter = _AssetWatcherEventEmitter(max_queue_size=1)
        emitter.log = MagicMock(spec=logging.Logger)
        asset_event = _build_listener_asset_event()
        started, release, logged = threading.Event(), threading.Event(), threading.Event()
        emitter.log.warning.side_effect = lambda *_, **__: logged.set()

        def _block_first(*_):
            if mock_emit.call_count == 1:
                started.set()
                release.wait(timeout=10)

        mock_emit.side_effect = _block_first
        try:
            emitter.submit(asset_event, self.EVENT_TIME)
            assert started.wait(timeout=10)
            for _ in range(3):
                emitter.submit(asset_event, self.EVENT_TIME)
            emitter.log.warning.assert_not_called()
        finally:
            release.set()

        assert logged.wait(timeout=10)
        emitter.log.warning.assert_called_once()
        assert emitter.log.warning.call_args.args[1:] == (2, 1)

    @patch.object(_AssetWatcherEventEmitter, "_emit", autospec=True)
    def test_logs_unsent_events(self, mock_emit):
        emitter = _AssetWatcherEventEmitter(max_queue_size=2)
        emitter.log = MagicMock(spec=logging.Logger)
        started, release = threading.Event(), threading.Event()

        def _block(*_):
            started.set()
            release.wait(timeout=10)

        mock_emit.side_effect = _block
        try:
            for _ in range(4):
                emitter.submit(_build_listener_asset_event(), self.EVENT_TIME)
                started.wait(timeout=10)

            emitter.log_unsent_events()
        finally:
            release.set()

        assert [log_call.args[1] for log_call in emitter.log.warning.mock_calls] == [1, 2]

    @patch.object(_AssetWatcherEventEmitter, "_emit", autospec=True)
    def test_keeps_emitting_after_an_emission_fails(self, mock_emit):
        emitter = _AssetWatcherEventEmitter(max_queue_size=10)
        emitter.log = MagicMock(spec=logging.Logger)
        asset_event = _build_listener_asset_event()
        done = threading.Event()

        def _fail_then_succeed(*_):
            if mock_emit.call_count == 1:
                raise SystemExit("transport down")
            done.set()

        mock_emit.side_effect = _fail_then_succeed

        emitter.submit(asset_event, self.EVENT_TIME)
        emitter.submit(asset_event, self.EVENT_TIME)

        assert done.wait(timeout=10)
        emitter.log.warning.assert_called_once()
        assert "transport down" in [str(arg) for arg in emitter.log.warning.call_args.args]
        emitter.log.debug.assert_called_once_with("Exception details:", exc_info=True)

    @patch(
        "airflow.providers.openlineage.plugins.listener.get_asset_event_output_datasets",
        autospec=True,
        return_value=[OpenLineageDataset(namespace="file://host", name="/orders.csv")],
    )
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageAdapter", autospec=True)
    def test_emit_sends_asset_watcher_event_pair(self, mock_adapter_cls, _):
        emitter = _AssetWatcherEventEmitter(max_queue_size=10)
        asset_event = _build_listener_asset_event()

        emitter._emit(asset_event, self.EVENT_TIME)

        mock_adapter_cls.return_value.asset_event.assert_called_once_with(
            asset_event=asset_event,
            source_type="ASSET_WATCHER",
            run_id=mock.ANY,
            job_name="asset_watcher.orders",
            event_time=self.EVENT_TIME,
            outputs=[self.ASSET_DATASET],
        )
        run_id = mock_adapter_cls.return_value.asset_event.call_args.kwargs["run_id"]
        assert uuid.UUID(run_id).version == 7

    @patch(
        "airflow.providers.openlineage.plugins.listener.get_asset_event_output_datasets",
        autospec=True,
        return_value=[OpenLineageDataset(namespace="file://host", name="/orders.csv")],
    )
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageAdapter", autospec=True)
    def test_emit_skips_events_of_excluded_dataset(self, mock_adapter_cls, _):
        emitter = _AssetWatcherEventEmitter(max_queue_size=10)
        emitter.log = MagicMock(spec=logging.Logger)
        rule = {"scope": {}, "controls": {"exclude_datasets": ["file://host/orders.csv"]}}

        with conf_vars({("openlineage", "emission_policy"): json.dumps([rule])}):
            emitter._emit(_build_listener_asset_event(), self.EVENT_TIME)

        mock_adapter_cls.return_value.asset_event.assert_not_called()
        emitter.log.info.assert_called_once()

    @patch(
        "airflow.providers.openlineage.plugins.listener.get_asset_event_output_datasets",
        autospec=True,
        return_value=[],
    )
    @patch("airflow.providers.openlineage.plugins.listener.OpenLineageAdapter", autospec=True)
    def test_emit_sends_events_of_untranslatable_asset_despite_exclusions(self, mock_adapter_cls, _):
        emitter = _AssetWatcherEventEmitter(max_queue_size=10)
        rule = {"scope": {}, "controls": {"exclude_datasets": [".*"]}}

        with conf_vars({("openlineage", "emission_policy"): json.dumps([rule])}):
            emitter._emit(_build_listener_asset_event(), self.EVENT_TIME)

        assert mock_adapter_cls.return_value.asset_event.call_args.kwargs["outputs"] == []


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 tests")
class TestManualStateChangeEmissionPolicy:
    @pytest.mark.parametrize(
        ("task", "state", "error", "expected_manual"),
        [
            pytest.param(
                None,
                State.FAILED,
                "TaskInstance's state was manually set to `failed`.",
                True,
                id="api-server-failure",
            ),
            pytest.param(
                None, State.FAILED, "Executor reported a mismatch", False, id="scheduler-failure-no-task"
            ),
            pytest.param(
                EmptyOperator(task_id="my_task"),
                State.FAILED,
                "Executor reported a mismatch",
                False,
                id="scheduler-failure-with-task",
            ),
            pytest.param(None, State.SUCCESS, None, True, id="api-server-success"),
            pytest.param(None, State.SKIPPED, None, True, id="api-server-skip"),
            pytest.param(
                EmptyOperator(task_id="my_task"), State.SUCCESS, None, False, id="success-with-task"
            ),
        ],
    )
    @patch(
        "airflow.providers.openlineage.plugins.listener.resolve_task_emission_policy",
        autospec=True,
        return_value=replace(EmissionPolicy.defaults(), emit=False),
    )
    def test_state_change_applies_emission_policy(self, mock_resolve, task, state, error, expected_manual):
        listener = OpenLineageListener()
        ti = MagicMock(spec=TaskInstance, task=task, dag_id="my_dag", task_id="my_task")

        with patch.object(listener, "submit_callable", autospec=True) as mock_submit:
            listener._on_task_instance_manual_state_change(ti, ti.dag_run, state, error=error)

        mock_resolve.assert_called_once_with(
            operator=task, dag_id="my_dag", task_id="my_task", manual_state_change=expected_manual
        )
        mock_submit.assert_not_called()

    @pytest.mark.parametrize("hook", ["on_dag_run_success", "on_dag_run_failed"])
    @pytest.mark.parametrize(
        ("msg", "expected_manual"),
        [
            pytest.param("Dag Run's state was manually set to `success`.", True, id="manual"),
            pytest.param("success", False, id="scheduler"),
        ],
    )
    @patch(
        "airflow.providers.openlineage.plugins.listener.resolve_dag_emission_policy",
        autospec=True,
        return_value=replace(EmissionPolicy.defaults(), emit=False),
    )
    def test_dag_run_hooks_flag_manual_state_changes(self, mock_resolve, hook, msg, expected_manual):
        listener = OpenLineageListener()
        dag_run = MagicMock(spec=DagRun, dag_id="my_dag")

        getattr(listener, hook)(dag_run, msg)

        mock_resolve.assert_called_once_with("my_dag", dag=dag_run.dag, manual_state_change=expected_manual)
