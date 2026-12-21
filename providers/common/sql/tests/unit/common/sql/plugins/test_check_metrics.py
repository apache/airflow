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

import importlib.metadata
from types import SimpleNamespace
from unittest import mock

import pytest

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.common.sql.get_provider_info import get_provider_info
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from airflow.providers.common.sql.plugins import check_metrics
from airflow.providers.common.sql.plugins.check_metrics import (
    CheckMetricsListener,
    CommonSQLCheckMetricsPlugin,
)
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS


@pytest.fixture
def operator():
    """A check operator whose checks ran in this process, with the sending patched out."""
    task = SQLCheckOperator(task_id="rule", sql="SELECT 1")
    task._check_metrics_pending = True
    with mock.patch.object(task, "_emit_check_metrics", autospec=True):
        yield task


class TestCheckMetricsListener:
    def test_success_is_a_final_attempt(self, operator):
        CheckMetricsListener().on_task_instance_success(
            previous_state=TaskInstanceState.RUNNING, task_instance=SimpleNamespace(task=operator)
        )

        operator._emit_check_metrics.assert_called_once_with(final_attempt=True)

    @pytest.mark.parametrize(
        ("state", "final_attempt"),
        [
            pytest.param(TaskInstanceState.UP_FOR_RETRY, False, id="up_for_retry"),
            pytest.param(TaskInstanceState.FAILED, True, id="failed"),
            pytest.param("up_for_retry", False, id="up_for_retry-as-str"),
            pytest.param("failed", True, id="failed-as-str"),
        ],
    )
    def test_failure_takes_final_attempt_from_the_state(self, operator, state, final_attempt):
        CheckMetricsListener().on_task_instance_failed(
            previous_state=TaskInstanceState.RUNNING,
            task_instance=SimpleNamespace(task=operator, state=state),
        )

        operator._emit_check_metrics.assert_called_once_with(final_attempt=final_attempt)

    def test_sends_only_once(self, operator):
        listener = CheckMetricsListener()
        task_instance = SimpleNamespace(task=operator, state=TaskInstanceState.FAILED)

        listener.on_task_instance_failed(
            previous_state=TaskInstanceState.RUNNING, task_instance=task_instance
        )
        listener.on_task_instance_failed(
            previous_state=TaskInstanceState.RUNNING, task_instance=task_instance
        )

        operator._emit_check_metrics.assert_called_once_with(final_attempt=True)
        assert operator._check_metrics_pending is False

    def test_nothing_sent_when_the_checks_did_not_run(self, operator):
        # e.g. the task failed before its checks ran, or BranchSQLOperator
        operator._check_metrics_pending = False

        CheckMetricsListener().on_task_instance_failed(
            previous_state=TaskInstanceState.RUNNING,
            task_instance=SimpleNamespace(task=operator, state=TaskInstanceState.FAILED),
        )

        operator._emit_check_metrics.assert_not_called()

    @pytest.mark.parametrize(
        "task_instance",
        [
            pytest.param(SimpleNamespace(state=TaskInstanceState.FAILED), id="no-task"),
            pytest.param(SimpleNamespace(task=None, state=TaskInstanceState.FAILED), id="task-none"),
            pytest.param(SimpleNamespace(task=object(), state=TaskInstanceState.FAILED), id="not-a-check"),
        ],
    )
    def test_task_instances_without_checks_are_ignored(self, task_instance):
        """The listener also runs on the API server when a state is changed by hand, with no task."""
        CheckMetricsListener().on_task_instance_failed(
            previous_state=TaskInstanceState.RUNNING, task_instance=task_instance
        )
        CheckMetricsListener().on_task_instance_success(
            previous_state=TaskInstanceState.RUNNING, task_instance=task_instance
        )

    @mock.patch.object(check_metrics.log, "warning", autospec=True)
    def test_error_while_sending_is_logged_and_not_raised(self, warning, operator):
        operator._emit_check_metrics.side_effect = RuntimeError("boom")
        task_instance = SimpleNamespace(task=operator)

        CheckMetricsListener().on_task_instance_success(
            previous_state=TaskInstanceState.RUNNING, task_instance=task_instance
        )

        warning.assert_called_once_with(
            "Failed to send the check metrics of %s", task_instance, exc_info=True
        )
        # Reset before sending, so a later call cannot send the same results again.
        assert operator._check_metrics_pending is False

    def test_plugin_registers_the_listener(self):
        assert CommonSQLCheckMetricsPlugin.name == "common_sql_check_metrics"
        assert [type(listener) for listener in CommonSQLCheckMetricsPlugin.listeners] == [
            CheckMetricsListener
        ]

    def test_plugin_is_discovered_through_its_entry_point(self):
        """Airflow loads provider plugins from the airflow.plugins entry points of installed packages."""
        entry_points = [
            entry_point
            for entry_point in importlib.metadata.entry_points(group="airflow.plugins")
            if entry_point.name == "common_sql"
        ]

        assert [entry_point.load() for entry_point in entry_points] == [CommonSQLCheckMetricsPlugin]
        assert get_provider_info()["plugins"] == [
            {
                "name": "common_sql",
                "plugin-class": "airflow.providers.common.sql.plugins.check_metrics.CommonSQLCheckMetricsPlugin",
            }
        ]


class TestCheckMetricsOnRepeatedRuns:
    @mock.patch.object(SQLCheckOperator, "get_db_hook", autospec=True)
    @mock.patch("airflow.providers.common.sql.operators.sql.Stats", spec_set=["incr", "gauge"])
    def test_failed_run_then_passed_run_of_one_operator(self, stats, mock_get_db_hook):
        """Each run marks its own results again, and only those are sent."""
        operator = SQLCheckOperator(task_id="rule", sql="SELECT ok")
        listener = CheckMetricsListener()

        mock_get_db_hook.return_value.get_first.return_value = [False]
        with pytest.raises(AirflowException, match="Test failed"):
            operator.execute(context={})
        listener.on_task_instance_failed(
            previous_state=TaskInstanceState.RUNNING,
            task_instance=SimpleNamespace(task=operator, state=TaskInstanceState.UP_FOR_RETRY),
        )
        first_run = stats.mock_calls[:]
        stats.reset_mock()

        mock_get_db_hook.return_value.get_first.return_value = [True]
        operator.execute(context={})
        assert operator._check_metrics_pending is True
        listener.on_task_instance_success(
            previous_state=TaskInstanceState.RUNNING, task_instance=SimpleNamespace(task=operator)
        )

        def counted(calls):
            return [
                (c.kwargs["tags"]["outcome"], c.kwargs["tags"]["final_attempt"])
                for c in calls
                if c[0] == "incr" and c.kwargs["count"] == 1
            ]

        assert counted(first_run) == [("failed", "false")]
        assert counted(stats.mock_calls) == [("passed", "true")]
        assert len(operator.check_results) == 1
        assert operator._check_metrics_pending is False


@pytest.mark.db_test
@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Runs the Airflow 3 task runner")
class TestCheckMetricsWithTheTaskRunner:
    """Run a check operator through Airflow's task runner, which decides whether it is retried."""

    @pytest.fixture
    def mock_stats(self):
        with mock.patch(
            "airflow.providers.common.sql.operators.sql.Stats", new=mock.Mock(spec_set=["incr", "gauge"])
        ) as stats:
            yield stats

    @pytest.fixture
    def run_attempt(self, create_runtime_ti, mock_supervisor_comms, listener_manager):
        import structlog

        from airflow.sdk.execution_time.task_runner import finalize, run

        listener_manager(CheckMetricsListener())

        def _run_attempt(task, try_number=1):
            ti = create_runtime_ti(task=task, try_number=try_number)
            context = ti.get_template_context()
            log = structlog.get_logger(logger_name="task")
            state, _, error = run(ti, context, log)
            finalize(ti, state, context, log, error)
            return state

        return _run_attempt

    @staticmethod
    def _counted(mock_stats):
        return [
            (kwargs["tags"]["outcome"], kwargs["tags"]["final_attempt"])
            for name, args, kwargs in mock_stats.mock_calls
            if name == "incr" and kwargs["count"] == 1
        ]

    @pytest.mark.parametrize(
        ("first", "retries", "try_number", "expected_state", "counted"),
        [
            pytest.param([False], 1, 1, TaskInstanceState.UP_FOR_RETRY, ("failed", "false"), id="will-retry"),
            pytest.param([False], 1, 2, TaskInstanceState.FAILED, ("failed", "true"), id="no-retry-left"),
            pytest.param([False], 0, 1, TaskInstanceState.FAILED, ("failed", "true"), id="no-retries"),
            pytest.param([True], 1, 1, TaskInstanceState.SUCCESS, ("passed", "true"), id="passed"),
        ],
    )
    @mock.patch.object(SQLCheckOperator, "get_db_hook", autospec=True)
    def test_final_attempt_is_airflows_decision(
        self, get_db_hook, run_attempt, mock_stats, first, retries, try_number, expected_state, counted
    ):
        get_db_hook.return_value.get_first.return_value = first
        task = SQLCheckOperator(task_id="rule", sql="SELECT ok", retries=retries)

        state = run_attempt(task, try_number=try_number)

        assert state == expected_state
        assert self._counted(mock_stats) == [counted]

    @mock.patch.object(SQLCheckOperator, "get_db_hook", autospec=True)
    def test_retry_on_failure_off(self, get_db_hook, run_attempt, mock_stats):
        """retry_on_failure=False raises AirflowFailException: Airflow does not retry."""
        get_db_hook.return_value.get_first.return_value = [False]
        task = SQLCheckOperator(task_id="rule", sql="SELECT ok", retries=2, retry_on_failure=False)

        state = run_attempt(task)

        assert state == TaskInstanceState.FAILED
        assert self._counted(mock_stats) == [("failed", "true")]

    @mock.patch.object(SQLCheckOperator, "get_db_hook", autospec=True)
    def test_retry_policy_that_fails_the_task(self, get_db_hook, run_attempt, mock_stats):
        """Retries are left, but the retry policy fails the task: the attempt is final."""
        get_db_hook.return_value.get_first.return_value = [False]
        retry_policy = pytest.importorskip("airflow.sdk.definitions.retry_policy")
        task = SQLCheckOperator(
            task_id="rule",
            sql="SELECT ok",
            retries=3,
            retry_policy=retry_policy.ExceptionRetryPolicy(
                rules=[
                    retry_policy.RetryRule(
                        exception=f"{AirflowException.__module__}.{AirflowException.__qualname__}",
                        action=retry_policy.RetryAction.FAIL,
                    )
                ]
            ),
        )

        state = run_attempt(task)

        assert state == TaskInstanceState.FAILED
        assert self._counted(mock_stats) == [("failed", "true")]
