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
from unittest import mock

import pytest

from airflow.providers.cncf.kubernetes.hooks.kubernetes import AsyncKubernetesHook
from airflow.providers.cncf.kubernetes.triggers.spark_kubernetes_sensor import SparkKubernetesSensorTrigger
from airflow.triggers.base import TriggerEvent

TRIGGER_CLASS = (
    "airflow.providers.cncf.kubernetes.triggers.spark_kubernetes_sensor.SparkKubernetesSensorTrigger"
)


@pytest.fixture
def trigger():
    return SparkKubernetesSensorTrigger(
        application_name="spark-pi",
        namespace="default",
        kubernetes_conn_id="kubernetes_default",
        api_group="sparkoperator.k8s.io",
        api_version="v1beta2",
        poke_interval=5,
    )


class TestSparkKubernetesSensorTrigger:
    def test_serialize(self, trigger):
        classpath, kwargs = trigger.serialize()

        assert classpath == TRIGGER_CLASS
        assert kwargs == {
            "application_name": "spark-pi",
            "namespace": "default",
            "kubernetes_conn_id": "kubernetes_default",
            "api_group": "sparkoperator.k8s.io",
            "api_version": "v1beta2",
            "poke_interval": 5,
        }

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.hook", spec=AsyncKubernetesHook)
    async def test_run_success(self, mock_hook, trigger):
        mock_hook.get_custom_object.return_value = {
            "metadata": {"namespace": "default"},
            "status": {
                "applicationState": {"state": "COMPLETED"},
                "driverInfo": {"podName": "spark-pi-driver"},
            },
        }

        event = await trigger.run().asend(None)

        assert event == TriggerEvent(
            {
                "status": "success",
                "message": "Spark application ended successfully",
                "application_state": "COMPLETED",
                "application": {
                    "metadata": {"namespace": "default"},
                    "status": {"driverInfo": {"podName": "spark-pi-driver"}},
                },
            }
        )
        mock_hook.get_custom_object.assert_awaited_once_with(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            plural="sparkapplications",
            name="spark-pi",
            namespace="default",
        )

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.hook", spec=AsyncKubernetesHook)
    async def test_run_failed(self, mock_hook, trigger):
        mock_hook.get_custom_object.return_value = {
            "metadata": {"namespace": "default"},
            "status": {
                "applicationState": {"state": "FAILED"},
                "driverInfo": {"podName": "spark-pi-driver"},
            },
        }

        event = await trigger.run().asend(None)

        assert event.payload["status"] == "error"
        assert event.payload["application_state"] == "FAILED"
        assert event.payload["message"] == "Spark application failed with state: FAILED"

    @pytest.mark.asyncio
    @mock.patch(f"{TRIGGER_CLASS}.hook", spec=AsyncKubernetesHook)
    async def test_run_waits_for_terminal_state(self, mock_hook, trigger):
        mock_hook.get_custom_object.side_effect = [
            {"status": {"applicationState": {"state": "RUNNING"}}},
            {"status": {"applicationState": {"state": "COMPLETED"}}},
        ]
        with mock.patch(
            "airflow.providers.cncf.kubernetes.triggers.spark_kubernetes_sensor.asyncio.sleep",
            new_callable=mock.AsyncMock,
        ) as sleep:
            event = await trigger.run().asend(None)

        assert event.payload["status"] == "success"
        assert mock_hook.get_custom_object.await_count == 2
        sleep.assert_awaited_once_with(5)

