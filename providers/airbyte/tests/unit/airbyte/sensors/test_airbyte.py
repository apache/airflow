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

from unittest import mock

import pytest
from airbyte_api.api import GetJobRequest, GetJobResponse
from airbyte_api.models import JobResponse, JobStatusEnum, JobTypeEnum

from airflow.models import Connection
from airflow.providers.airbyte.sensors.airbyte import AirbyteJobSensor
from airflow.providers.airbyte.triggers.airbyte import AirbyteSyncTrigger
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred


class TestAirbyteJobSensor:
    task_id = "task-id"
    airbyte_conn_id = "airbyte-conn-test"
    job_id = 1
    timeout = 120

    def get_job(self, status):
        response = mock.Mock(spec=GetJobResponse)
        response.job_response = JobResponse(
            connection_id="connection-mock",
            job_id=self.job_id,
            start_time="today",
            job_type=JobTypeEnum.SYNC,
            status=status,
        )
        return response

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(conn_id=self.airbyte_conn_id, conn_type="airbyte", host="http://test-airbyte")
        )

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_done(self, mock_get_job):
        mock_get_job.return_value = self.get_job(JobStatusEnum.SUCCEEDED)

        sensor = AirbyteJobSensor(
            task_id=self.task_id,
            airbyte_job_id=self.job_id,
            airbyte_conn_id=self.airbyte_conn_id,
        )
        ret = sensor.poke(context={})
        mock_get_job.assert_called_once_with(mock.ANY, request=GetJobRequest(job_id=self.job_id))
        assert ret

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_failed(self, mock_get_job):
        mock_get_job.return_value = self.get_job(JobStatusEnum.FAILED)

        sensor = AirbyteJobSensor(
            task_id=self.task_id,
            airbyte_job_id=self.job_id,
            airbyte_conn_id=self.airbyte_conn_id,
        )
        with pytest.raises(AirflowException, match="Job failed"):
            sensor.poke(context={})

        mock_get_job.assert_called_once_with(mock.ANY, request=GetJobRequest(job_id=self.job_id))

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_running(self, mock_get_job):
        mock_get_job.return_value = self.get_job(JobStatusEnum.RUNNING)

        sensor = AirbyteJobSensor(
            task_id=self.task_id,
            airbyte_job_id=self.job_id,
            airbyte_conn_id=self.airbyte_conn_id,
        )
        ret = sensor.poke(context={})

        mock_get_job.assert_called_once_with(mock.ANY, request=GetJobRequest(job_id=self.job_id))

        assert not ret

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_cancelled(self, mock_get_job):
        mock_get_job.return_value = self.get_job(JobStatusEnum.CANCELLED)

        sensor = AirbyteJobSensor(
            task_id=self.task_id,
            airbyte_job_id=self.job_id,
            airbyte_conn_id=self.airbyte_conn_id,
        )
        with pytest.raises(AirflowException, match="Job was cancelled"):
            sensor.poke(context={})

        mock_get_job.assert_called_once_with(mock.ANY, request=GetJobRequest(job_id=self.job_id))

    def test_airbyte_job_sensor_init(self):
        """Test initializing AirbyteJobSensor with `poke_interval`."""
        sensor = AirbyteJobSensor(
            task_id="test_sensor",
            airbyte_job_id=1,
            deferrable=True,
            poke_interval=10,
            timeout=3600,
        )
        assert sensor.poke_interval == 10
        assert sensor.timeout == 3600

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_execute_deferrable_passes_poke_interval_to_trigger(self, mock_get_job):
        """The deferred trigger must poll at the sensor's ``poke_interval``."""
        mock_get_job.return_value = self.get_job(JobStatusEnum.RUNNING)
        sensor = AirbyteJobSensor(
            task_id=self.task_id,
            airbyte_job_id=self.job_id,
            airbyte_conn_id=self.airbyte_conn_id,
            deferrable=True,
            poke_interval=10,
        )

        with pytest.raises(TaskDeferred) as exc:
            sensor.execute(context={})

        assert isinstance(exc.value.trigger, AirbyteSyncTrigger)
        assert exc.value.trigger.poll_interval == 10

    @pytest.mark.parametrize(
        ("status", "message"),
        [
            pytest.param("error", "Job run 1 has failed.", id="error"),
            pytest.param("cancelled", "Job run 1 has been cancelled.", id="cancelled"),
            pytest.param("unmapped_status", "Job run 1 did something unexpected.", id="fail-closed"),
        ],
    )
    def test_execute_complete_fails_when_job_did_not_succeed(self, status, message):
        """A deferred sensor must fail on a non-success event, matching the poke() behavior."""
        sensor = AirbyteJobSensor(
            task_id=self.task_id,
            airbyte_job_id=self.job_id,
            airbyte_conn_id=self.airbyte_conn_id,
            deferrable=True,
        )
        with pytest.raises(RuntimeError, match=message):
            sensor.execute_complete(context={}, event={"status": status, "message": message, "job_id": 1})

    def test_execute_complete_succeeds_on_success_event(self):
        sensor = AirbyteJobSensor(
            task_id=self.task_id,
            airbyte_job_id=self.job_id,
            airbyte_conn_id=self.airbyte_conn_id,
            deferrable=True,
        )
        assert (
            sensor.execute_complete(
                context={},
                event={"status": "success", "message": "Job run 1 has completed successfully.", "job_id": 1},
            )
            is None
        )
