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

import asyncio
from collections.abc import AsyncIterator
from functools import cached_property
from typing import Any

from airflow.providers.cncf.kubernetes.hooks.kubernetes import AsyncKubernetesHook
from airflow.triggers.base import BaseTrigger, TriggerEvent


class SparkKubernetesSensorTrigger(BaseTrigger):
    """Wait asynchronously for a SparkApplication to reach a terminal state."""

    def __init__(
        self,
        *,
        application_name: str,
        namespace: str,
        kubernetes_conn_id: str,
        api_group: str,
        api_version: str,
        poke_interval: float,
    ) -> None:
        super().__init__()
        self.application_name = application_name
        self.namespace = namespace
        self.kubernetes_conn_id = kubernetes_conn_id
        self.api_group = api_group
        self.api_version = api_version
        self.poke_interval = poke_interval

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "airflow.providers.cncf.kubernetes.triggers.spark_kubernetes_sensor.SparkKubernetesSensorTrigger",
            {
                "application_name": self.application_name,
                "namespace": self.namespace,
                "kubernetes_conn_id": self.kubernetes_conn_id,
                "api_group": self.api_group,
                "api_version": self.api_version,
                "poke_interval": self.poke_interval,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        while True:
            self.log.info("Poking SparkApplication: %s", self.application_name)
            response = await self.hook.get_custom_object(
                group=self.api_group,
                version=self.api_version,
                plural="sparkapplications",
                name=self.application_name,
                namespace=self.namespace,
            )

            status = response.get("status") or {}
            driver_info = status.get("driverInfo") or {}
            metadata = response.get("metadata") or {}
            application_state = (status.get("applicationState") or {}).get("state")
            application = {"metadata": {"namespace": metadata.get("namespace", self.namespace)}, "status": {}}
            if driver_info.get("podName"):
                application["status"]["driverInfo"] = {"podName": driver_info["podName"]}

            if application_state in ("FAILED", "UNKNOWN"):
                yield TriggerEvent(
                    {
                        "status": "error",
                        "message": f"Spark application failed with state: {application_state}",
                        "application_state": application_state,
                        "application": application,
                    }
                )
                return

            if application_state == "COMPLETED":
                yield TriggerEvent(
                    {
                        "status": "success",
                        "message": "Spark application ended successfully",
                        "application_state": application_state,
                        "application": application,
                    }
                )
                return

            self.log.info("Spark application is still in state: %s", application_state)
            await asyncio.sleep(self.poke_interval)

    @cached_property
    def hook(self) -> AsyncKubernetesHook:
        return AsyncKubernetesHook(conn_id=self.kubernetes_conn_id)

    async def cleanup(self) -> None:
        """Release the hook's cached API client when the trigger exits."""
        await super().cleanup()
        await self.hook.close()
