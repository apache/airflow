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

import asyncio
import sys
from types import SimpleNamespace
from unittest import mock

import pytest

from airflow.providers.amazon.aws.hooks.emr import EmrContainerHook, EmrServerlessHook
from airflow.providers.amazon.aws.triggers.emr import (
    EmrAddStepsTrigger,
    EmrContainerTrigger,
    EmrCreateJobFlowTrigger,
    EmrServerlessCancelJobsTrigger,
    EmrServerlessCreateApplicationTrigger,
    EmrServerlessDeleteApplicationTrigger,
    EmrServerlessJobSensorTrigger,
    EmrServerlessSessionTrigger,
    EmrServerlessStartApplicationTrigger,
    EmrServerlessStartJobTrigger,
    EmrServerlessStopApplicationTrigger,
    EmrServerlessStopSessionTrigger,
    EmrStepSensorTrigger,
    EmrTerminateJobFlowTrigger,
)
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS


class TestEmrAddStepsTrigger:
    def test_serialization(self):
        job_flow_id = "test_job_flow_id"
        step_ids = ["step1", "step2"]
        waiter_delay = 10
        waiter_max_attempts = 5

        trigger = EmrAddStepsTrigger(
            job_flow_id=job_flow_id,
            step_ids=step_ids,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrAddStepsTrigger"
        assert kwargs == {
            "job_flow_id": "test_job_flow_id",
            "step_ids": ["step1", "step2"],
            "waiter_delay": 10,
            "waiter_max_attempts": 5,
            "aws_conn_id": "aws_default",
        }


class TestEmrCreateJobFlowTrigger:
    def test_serialization(self):
        job_flow_id = "test_job_flow_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrCreateJobFlowTrigger(
            job_flow_id=job_flow_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrCreateJobFlowTrigger"
        assert kwargs == {
            "job_flow_id": "test_job_flow_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrTerminateJobFlowTrigger:
    def test_serialization(self):
        job_flow_id = "test_job_flow_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrTerminateJobFlowTrigger(
            job_flow_id=job_flow_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrTerminateJobFlowTrigger"
        assert kwargs == {
            "job_flow_id": "test_job_flow_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrContainerTrigger:
    def test_serialization(self):
        virtual_cluster_id = "test_virtual_cluster_id"
        job_id = "test_job_id"
        waiter_delay = 30
        waiter_max_attempts = 600
        aws_conn_id = "aws_default"

        trigger = EmrContainerTrigger(
            virtual_cluster_id=virtual_cluster_id,
            job_id=job_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrContainerTrigger"
        assert kwargs == {
            "virtual_cluster_id": "test_virtual_cluster_id",
            "job_id": "test_job_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 600,
            "aws_conn_id": "aws_default",
            "cancel_on_kill": True,
        }

    def test_serialization_default_max_attempts(self):
        virtual_cluster_id = "test_virtual_cluster_id"
        job_id = "test_job_id"
        waiter_delay = 30
        aws_conn_id = "aws_default"

        trigger = EmrContainerTrigger(
            virtual_cluster_id=virtual_cluster_id,
            job_id=job_id,
            waiter_delay=waiter_delay,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrContainerTrigger"
        assert kwargs == {
            "virtual_cluster_id": "test_virtual_cluster_id",
            "job_id": "test_job_id",
            "waiter_delay": 30,
            "waiter_max_attempts": sys.maxsize,
            "aws_conn_id": "aws_default",
            "cancel_on_kill": True,
        }

    def test_serialization_cancel_on_kill_false(self):
        """Test that cancel_on_kill=False is correctly serialized."""
        trigger = EmrContainerTrigger(
            virtual_cluster_id="test_cluster",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=False,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrContainerTrigger"
        assert kwargs["cancel_on_kill"] is False

    @pytest.mark.asyncio
    async def test_on_kill_cancels_job(self):
        """on_kill() stops the EMR container job when enabled and job_id is set."""
        trigger = EmrContainerTrigger(
            virtual_cluster_id="test_cluster",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=True,
        )
        mock_hook = mock.MagicMock(spec=EmrContainerHook)
        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            await trigger.on_kill()
        mock_hook.stop_query.assert_called_once_with("test_job")

    @pytest.mark.asyncio
    async def test_on_kill_noop_when_cancel_on_kill_false(self):
        """on_kill() is a no-op when cancel_on_kill=False."""
        trigger = EmrContainerTrigger(
            virtual_cluster_id="test_cluster",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=False,
        )
        mock_hook = mock.MagicMock(spec=EmrContainerHook)
        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            await trigger.on_kill()
        mock_hook.stop_query.assert_not_called()

    @pytest.mark.asyncio
    async def test_on_kill_swallows_stop_query_error(self):
        """on_kill() logs and swallows exceptions raised by stop_query."""
        trigger = EmrContainerTrigger(
            virtual_cluster_id="test_cluster",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=True,
        )
        mock_hook = mock.MagicMock(spec=EmrContainerHook)
        mock_hook.stop_query.side_effect = Exception("AWS API error")
        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            await trigger.on_kill()
        mock_hook.stop_query.assert_called_once_with("test_job")


class TestEmrStepSensorTrigger:
    def test_serialization(self):
        job_flow_id = "test_job_flow_id"
        step_id = "test_step_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrStepSensorTrigger(
            job_flow_id=job_flow_id,
            step_id=step_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrStepSensorTrigger"
        assert kwargs == {
            "job_flow_id": "test_job_flow_id",
            "step_id": "test_step_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrServerlessCreateApplicationTrigger:
    def test_serialization(self):
        application_id = "test_application_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrServerlessCreateApplicationTrigger(
            application_id=application_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessCreateApplicationTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrServerlessStartApplicationTrigger:
    def test_serialization(self):
        application_id = "test_application_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrServerlessStartApplicationTrigger(
            application_id=application_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessStartApplicationTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrServerlessStopApplicationTrigger:
    def test_serialization(self):
        application_id = "test_application_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrServerlessStopApplicationTrigger(
            application_id=application_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessStopApplicationTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrServerlessJobSensorTrigger:
    @staticmethod
    def build_trigger(**kwargs):
        trigger_kwargs = {
            "application_id": "test_application_id",
            "job_run_id": "test_job_run_id",
            "target_states": {"RUNNING"},
            "waiter_delay": 10,
            "aws_conn_id": "aws_default",
            **kwargs,
        }
        return EmrServerlessJobSensorTrigger(**trigger_kwargs)

    def test_serialization(self):
        trigger = self.build_trigger(
            target_states=frozenset({"SUCCESS", "RUNNING"}),
            region_name="eu-west-1",
            verify=False,
            botocore_config={"read_timeout": 42},
        )

        classpath, kwargs = trigger.serialize()

        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessJobSensorTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "job_run_id": "test_job_run_id",
            "target_states": {"RUNNING", "SUCCESS"},
            "waiter_delay": 10,
            "waiter_max_attempts": sys.maxsize,
            "aws_conn_id": "aws_default",
            "region_name": "eu-west-1",
            "verify": False,
            "botocore_config": {"read_timeout": 42},
        }
        recreated_trigger = EmrServerlessJobSensorTrigger(**kwargs)
        waiter_config_overrides = trigger.waiter_config_overrides
        recreated_waiter_config_overrides = recreated_trigger.waiter_config_overrides
        assert waiter_config_overrides is not None
        assert recreated_waiter_config_overrides is not None
        assert {
            (acceptor["expected"], acceptor["state"])
            for acceptor in recreated_waiter_config_overrides["acceptors"]
        } == {(acceptor["expected"], acceptor["state"]) for acceptor in waiter_config_overrides["acceptors"]}

        assert trigger.waiter_name == "serverless_job_completed"
        assert trigger.waiter_args == {
            "applicationId": "test_application_id",
            "jobRunId": "test_job_run_id",
        }
        assert trigger.attempts == sys.maxsize
        assert trigger.status_queries == ["jobRun.state", "jobRun.stateDetails"]
        hook = trigger.hook()
        assert hook.aws_conn_id == "aws_default"
        assert hook._region_name == "eu-west-1"
        assert hook._verify is False
        assert hook._config.read_timeout == 42

    def test_failure_acceptors_precede_success_acceptors(self):
        trigger = self.build_trigger(target_states={"FAILED", "RUNNING"})

        waiter_config_overrides = trigger.waiter_config_overrides
        assert waiter_config_overrides is not None
        acceptors = waiter_config_overrides["acceptors"]
        failure_acceptors = [acceptor for acceptor in acceptors if acceptor["state"] == "failure"]
        success_acceptors = [acceptor for acceptor in acceptors if acceptor["state"] == "success"]

        assert acceptors == [*failure_acceptors, *success_acceptors]
        assert len(failure_acceptors) == len(EmrServerlessHook.JOB_FAILURE_STATES)
        assert {acceptor["expected"] for acceptor in failure_acceptors} == (
            EmrServerlessHook.JOB_FAILURE_STATES
        )
        assert len(success_acceptors) == 2
        assert {acceptor["expected"] for acceptor in success_acceptors} == {"FAILED", "RUNNING"}
        assert all(
            acceptor["matcher"] == "path" and acceptor["argument"] == "jobRun.state" for acceptor in acceptors
        )


class TestEmrServerlessStartJobTrigger:
    def test_serialization(self):
        application_id = "test_application_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        job_id = "job_id"
        aws_conn_id = "aws_default"

        trigger = EmrServerlessStartJobTrigger(
            application_id=application_id,
            waiter_delay=waiter_delay,
            job_id=job_id,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessStartJobTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "job_id": "job_id",
            "aws_conn_id": "aws_default",
            "cancel_on_kill": True,
        }

    def test_serialization_cancel_on_kill_false(self):
        """Test that cancel_on_kill=False is correctly serialized."""
        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=False,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessStartJobTrigger"
        assert kwargs["cancel_on_kill"] is False

    @pytest.mark.asyncio
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="The task state is read through the task SDK")
    @pytest.mark.parametrize(
        ("map_index", "state_key"), [(-1, "test_task"), (3, "test_task_3")], ids=["unmapped", "mapped"]
    )
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    async def test_get_task_state_uses_map_index_key(self, mock_get_task_states, map_index, state_key):
        """The execution API keys a mapped task instance as ``<task_id>_<map_index>``."""
        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app", job_id="test_job", waiter_delay=30, waiter_max_attempts=60
        )
        trigger.task_instance = SimpleNamespace(
            dag_id="test_dag", task_id="test_task", run_id="test_run", map_index=map_index
        )
        mock_get_task_states.return_value = {"test_run": {state_key: TaskInstanceState.DEFERRED}}

        assert await trigger.get_task_state() == TaskInstanceState.DEFERRED

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.emr.async_wait")
    @mock.patch("airflow.providers.amazon.aws.triggers.emr.EmrServerlessStartJobTrigger.safe_to_cancel")
    async def test_emr_serverless_trigger_cancellation(self, mock_safe_to_cancel, mock_async_wait):
        """
        Test that EmrServerlessStartJobTrigger cancels the job when task is killed
        and safe_to_cancel returns True.
        """
        mock_safe_to_cancel.return_value = True
        mock_async_wait.side_effect = asyncio.CancelledError()

        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=True,
        )

        mock_hook = mock.MagicMock()
        mock_hook.get_waiter.return_value = mock.MagicMock()
        mock_hook.conn.cancel_job_run.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

        mock_client = mock.MagicMock()
        mock_async_cm = mock.MagicMock()
        mock_async_cm.__aenter__ = mock.AsyncMock(return_value=mock_client)
        mock_async_cm.__aexit__ = mock.AsyncMock(return_value=None)
        mock_hook.get_async_conn = mock.AsyncMock(return_value=mock_async_cm)

        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            with pytest.raises(asyncio.CancelledError):
                async for _ in trigger.run():
                    pass

        mock_hook.conn.cancel_job_run.assert_called_once_with(applicationId="test_app", jobRunId="test_job")

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.emr.async_wait")
    @mock.patch("airflow.providers.amazon.aws.triggers.emr.EmrServerlessStartJobTrigger.safe_to_cancel")
    async def test_emr_serverless_trigger_no_cancellation_when_unsafe(
        self, mock_safe_to_cancel, mock_async_wait
    ):
        """
        Test that EmrServerlessStartJobTrigger does NOT cancel the job when
        safe_to_cancel returns False (e.g., triggerer shutdown).
        """
        mock_safe_to_cancel.return_value = False
        mock_async_wait.side_effect = asyncio.CancelledError()

        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=True,
        )

        mock_hook = mock.MagicMock()
        mock_hook.get_waiter.return_value = mock.MagicMock()

        mock_client = mock.MagicMock()
        mock_async_cm = mock.MagicMock()
        mock_async_cm.__aenter__ = mock.AsyncMock(return_value=mock_client)
        mock_async_cm.__aexit__ = mock.AsyncMock(return_value=None)
        mock_hook.get_async_conn = mock.AsyncMock(return_value=mock_async_cm)

        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            with pytest.raises(asyncio.CancelledError):
                async for _ in trigger.run():
                    pass

        mock_hook.conn.cancel_job_run.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.emr.async_wait")
    @mock.patch("airflow.providers.amazon.aws.triggers.emr.EmrServerlessStartJobTrigger.safe_to_cancel")
    async def test_emr_serverless_trigger_no_cancellation_when_disabled(
        self, mock_safe_to_cancel, mock_async_wait
    ):
        """
        Test that EmrServerlessStartJobTrigger does NOT cancel the job when
        cancel_on_kill=False.
        """
        mock_safe_to_cancel.return_value = True
        mock_async_wait.side_effect = asyncio.CancelledError()

        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=False,  # Disabled
        )

        mock_hook = mock.MagicMock()
        mock_hook.get_waiter.return_value = mock.MagicMock()

        mock_client = mock.MagicMock()
        mock_async_cm = mock.MagicMock()
        mock_async_cm.__aenter__ = mock.AsyncMock(return_value=mock_client)
        mock_async_cm.__aexit__ = mock.AsyncMock(return_value=None)
        mock_hook.get_async_conn = mock.AsyncMock(return_value=mock_async_cm)

        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            with pytest.raises(asyncio.CancelledError):
                async for _ in trigger.run():
                    pass

        mock_hook.conn.cancel_job_run.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.amazon.aws.triggers.emr.async_wait")
    async def test_run_failure_event_includes_job_details(self, mock_async_wait):
        """Test that a failed job run yields an event with job_details so execute_complete can cancel it."""
        mock_async_wait.side_effect = Exception("Job failed")

        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
        )

        mock_hook = mock.MagicMock()
        mock_hook.get_waiter.return_value = mock.MagicMock()
        mock_async_cm = mock.MagicMock()
        mock_async_cm.__aenter__ = mock.AsyncMock(return_value=mock.MagicMock())
        mock_async_cm.__aexit__ = mock.AsyncMock(return_value=None)
        mock_hook.get_async_conn = mock.AsyncMock(return_value=mock_async_cm)

        events = []
        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            async for event in trigger.run():
                events.append(event)

        assert len(events) == 1
        payload = events[0].payload
        assert payload["status"] == "failure"
        assert payload["job_details"] == {"application_id": "test_app", "job_id": "test_job"}

    @pytest.mark.asyncio
    async def test_on_kill_cancels_job(self):
        """Test that on_kill() cancels the EMR Serverless job via the hook."""
        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=True,
        )

        mock_hook = mock.MagicMock()
        mock_hook.conn.cancel_job_run.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            await trigger.on_kill()

        mock_hook.conn.cancel_job_run.assert_called_once_with(applicationId="test_app", jobRunId="test_job")

    @pytest.mark.asyncio
    async def test_on_kill_skips_when_cancel_disabled(self):
        """Test that on_kill() does nothing when cancel_on_kill=False."""
        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id="test_job",
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=False,
        )

        mock_hook = mock.MagicMock()

        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            await trigger.on_kill()

        mock_hook.conn.cancel_job_run.assert_not_called()

    @pytest.mark.asyncio
    async def test_on_kill_skips_when_no_job_id(self):
        """Test that on_kill() does nothing when job_id is None."""
        trigger = EmrServerlessStartJobTrigger(
            application_id="test_app",
            job_id=None,
            waiter_delay=30,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
            cancel_on_kill=True,
        )

        mock_hook = mock.MagicMock()

        with mock.patch.object(trigger, "hook", return_value=mock_hook):
            await trigger.on_kill()

        mock_hook.conn.cancel_job_run.assert_not_called()


class TestEmrServerlessDeleteApplicationTrigger:
    def test_serialization(self):
        application_id = "test_application_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrServerlessDeleteApplicationTrigger(
            application_id=application_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessDeleteApplicationTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrServerlessCancelJobsTrigger:
    def test_serialization(self):
        application_id = "test_application_id"
        waiter_delay = 30
        waiter_max_attempts = 60
        aws_conn_id = "aws_default"

        trigger = EmrServerlessCancelJobsTrigger(
            application_id=application_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessCancelJobsTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "waiter_delay": 30,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }


class TestEmrServerlessSessionTrigger:
    def test_serialization(self):
        trigger = EmrServerlessSessionTrigger(
            application_id="test_application_id",
            session_id="test_session_id",
            waiter_delay=10,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessSessionTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "session_id": "test_session_id",
            "waiter_delay": 10,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }

    def test_serialization_with_hook_configuration(self):
        trigger = EmrServerlessSessionTrigger(
            application_id="test_application_id",
            session_id="test_session_id",
            region_name="eu-west-1",
            verify="/path/to/ca.pem",
            botocore_config={"retries": {"max_attempts": 7}},
        )

        _, kwargs = trigger.serialize()

        assert kwargs["region_name"] == "eu-west-1"
        assert kwargs["verify"] == "/path/to/ca.pem"
        assert kwargs["botocore_config"] == {"retries": {"max_attempts": 7}}

    def test_hook_class(self):
        assert EmrServerlessSessionTrigger.aws_hook_class is EmrServerlessHook

    def test_hook_receives_configuration(self):
        trigger = EmrServerlessSessionTrigger(
            application_id="test_application_id",
            session_id="test_session_id",
            aws_conn_id="test_conn",
            region_name="eu-west-1",
            verify="/path/to/ca.pem",
            botocore_config={"retries": {"max_attempts": 7}},
        )

        with mock.patch.object(EmrServerlessSessionTrigger, "aws_hook_class") as hook_class:
            hook = trigger.hook()

        assert hook is hook_class.return_value
        hook_class.assert_called_once_with(
            aws_conn_id="test_conn",
            region_name="eu-west-1",
            verify="/path/to/ca.pem",
            config={"retries": {"max_attempts": 7}},
        )


class TestEmrServerlessStopSessionTrigger:
    def test_serialization(self):
        trigger = EmrServerlessStopSessionTrigger(
            application_id="test_application_id",
            session_id="test_session_id",
            waiter_delay=10,
            waiter_max_attempts=60,
            aws_conn_id="aws_default",
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.emr.EmrServerlessStopSessionTrigger"
        assert kwargs == {
            "application_id": "test_application_id",
            "session_id": "test_session_id",
            "waiter_delay": 10,
            "waiter_max_attempts": 60,
            "aws_conn_id": "aws_default",
        }

    def test_serialization_with_hook_configuration(self):
        trigger = EmrServerlessStopSessionTrigger(
            application_id="test_application_id",
            session_id="test_session_id",
            region_name="eu-west-1",
            verify="/path/to/ca.pem",
            botocore_config={"retries": {"max_attempts": 7}},
        )

        _, kwargs = trigger.serialize()

        assert kwargs["region_name"] == "eu-west-1"
        assert kwargs["verify"] == "/path/to/ca.pem"
        assert kwargs["botocore_config"] == {"retries": {"max_attempts": 7}}

    def test_hook_class(self):
        assert EmrServerlessStopSessionTrigger.aws_hook_class is EmrServerlessHook

    def test_hook_receives_configuration(self):
        trigger = EmrServerlessStopSessionTrigger(
            application_id="test_application_id",
            session_id="test_session_id",
            aws_conn_id="test_conn",
            region_name="eu-west-1",
            verify="/path/to/ca.pem",
            botocore_config={"retries": {"max_attempts": 7}},
        )

        with mock.patch.object(EmrServerlessStopSessionTrigger, "aws_hook_class") as hook_class:
            hook = trigger.hook()

        assert hook is hook_class.return_value
        hook_class.assert_called_once_with(
            aws_conn_id="test_conn",
            region_name="eu-west-1",
            verify="/path/to/ca.pem",
            config={"retries": {"max_attempts": 7}},
        )
