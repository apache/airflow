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
import logging
import warnings
from collections.abc import AsyncIterator
from functools import cached_property
from typing import TYPE_CHECKING, Any

from kubernetes.client.exceptions import ApiException

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.cncf.kubernetes.hooks.kubernetes import AsyncKubernetesHook, KubernetesHook
from airflow.providers.cncf.kubernetes.utils.container import (
    container_is_completed,
    container_is_running,
    container_is_succeeded,
)
from airflow.providers.cncf.kubernetes.utils.pod_manager import PodCommandException, PodManager
from airflow.providers.cncf.kubernetes.utils.xcom_sidecar import PodDefaults
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from kubernetes_asyncio.client import V1Job


async def wait_and_extract_xcom_for_job(
    *,
    hook: AsyncKubernetesHook,
    pod_manager: PodManager,
    job_name: str,
    job_namespace: str,
    pod_namespace: str,
    base_container_name: str,
    poll_interval: float,
    log: logging.Logger,
) -> tuple[V1Job, list[Any]]:
    """
    Follow a Kubernetes Job until it completes, extracting XCom from succeeded pods.

    For each pod belonging to the Job:
    - If the base container exited with 0, wait for the XCom sidecar container to start and extract XCom.
    - If the base container failed (non-zero exit), stop the XCom sidecar container so the Job can retry.
    - Continue until the Job reaches Complete or Failed, covering both retries and multi-pod Jobs.
    """
    label_selector = f"job-name={job_name}"
    processed_pods: set[str] = set()
    xcom_results: list[Any] = []
    loop = asyncio.get_running_loop()

    while True:
        job: V1Job = await hook.get_job_status(name=job_name, namespace=job_namespace)
        pods = await hook.list_pods(namespace=pod_namespace, label_selector=label_selector)

        for pod in pods:
            pod_name = pod.metadata.name if pod.metadata else None
            if not pod_name or pod_name in processed_pods:
                continue

            if container_is_succeeded(pod, base_container_name):
                log.info("Checking if xcom sidecar container is started for pod %s.", pod_name)
                await hook.wait_until_container_started(
                    name=pod_name,
                    namespace=pod_namespace,
                    container_name=PodDefaults.SIDECAR_CONTAINER_NAME,
                    poll_interval=poll_interval,
                )
                log.info("Extracting result from xcom sidecar container for pod %s.", pod_name)
                xcom_result = await loop.run_in_executor(None, pod_manager.extract_xcom, pod)
                xcom_results.append(xcom_result)
                processed_pods.add(pod_name)
            elif container_is_completed(pod, base_container_name):
                if container_is_running(pod, PodDefaults.SIDECAR_CONTAINER_NAME):
                    log.info(
                        "Base container failed in pod %s; stopping xcom sidecar so the Job can retry.",
                        pod_name,
                    )
                    try:
                        await loop.run_in_executor(None, pod_manager.extract_xcom_kill, pod)
                    except (PodCommandException, ApiException) as e:
                        log.warning(
                            "Failed to kill xcom sidecar container in pod %s: %s",
                            pod_name,
                            e,
                        )
                processed_pods.add(pod_name)
            elif pod.status and pod.status.phase == "Failed":
                processed_pods.add(pod_name)

        if hook.is_job_complete(job=job):
            return job, xcom_results

        log.info("The job '%s' is incomplete. Sleeping for %s sec.", job_name, poll_interval)
        await asyncio.sleep(poll_interval)


class KubernetesJobTrigger(BaseTrigger):
    """
    KubernetesJobTrigger run on the trigger worker to check the state of Job.

    :param job_name: The name of the job.
    :param job_namespace: The namespace of the job.
    :param pod_name: The name of the Pod. Parameter is deprecated, please use pod_names instead.
    :param pod_names: The name of the Pods.
    :param pod_namespace: The namespace of the Pod.
    :param base_container_name: The name of the base container in the pod.
    :param kubernetes_conn_id: The :ref:`kubernetes connection id <howto/connection:kubernetes>`
        for the Kubernetes cluster.
    :param cluster_context: Context that points to kubernetes cluster.
    :param config_file: Path to kubeconfig file.
    :param poll_interval: Polling period in seconds to check for the status.
    :param in_cluster: run kubernetes client with in_cluster configuration.
    :param get_logs: get the stdout of the base container as logs of the tasks.
    :param do_xcom_push: If True, the content of the file
        /airflow/xcom/return.json in the container will also be pushed to an
        XCom when the container completes.
    """

    def __init__(
        self,
        job_name: str,
        job_namespace: str,
        pod_names: list[str],
        pod_namespace: str,
        base_container_name: str,
        pod_name: str | None = None,
        kubernetes_conn_id: str | None = None,
        poll_interval: float = 10.0,
        cluster_context: str | None = None,
        config_file: str | None = None,
        in_cluster: bool | None = None,
        get_logs: bool = True,
        do_xcom_push: bool = False,
    ):
        super().__init__()
        self.job_name = job_name
        self.job_namespace = job_namespace
        if pod_name is not None:
            self._pod_name = pod_name
            self.pod_names = [
                self.pod_name,
            ]
        else:
            self.pod_names = pod_names
        self.pod_namespace = pod_namespace
        self.base_container_name = base_container_name
        self.kubernetes_conn_id = kubernetes_conn_id
        self.poll_interval = poll_interval
        self.cluster_context = cluster_context
        self.config_file = config_file
        self.in_cluster = in_cluster
        self.get_logs = get_logs
        self.do_xcom_push = do_xcom_push

    @property
    def pod_name(self):
        warnings.warn(
            "`pod_name` parameter is deprecated, please use `pod_names`",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return self._pod_name

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize KubernetesCreateJobTrigger arguments and classpath."""
        return (
            "airflow.providers.cncf.kubernetes.triggers.job.KubernetesJobTrigger",
            {
                "job_name": self.job_name,
                "job_namespace": self.job_namespace,
                "pod_names": self.pod_names,
                "pod_namespace": self.pod_namespace,
                "base_container_name": self.base_container_name,
                "kubernetes_conn_id": self.kubernetes_conn_id,
                "poll_interval": self.poll_interval,
                "cluster_context": self.cluster_context,
                "config_file": self.config_file,
                "in_cluster": self.in_cluster,
                "get_logs": self.get_logs,
                "do_xcom_push": self.do_xcom_push,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Get current job status and yield a TriggerEvent."""
        if self.do_xcom_push:
            job, xcom_results = await wait_and_extract_xcom_for_job(
                hook=self.hook,
                pod_manager=self.pod_manager,
                job_name=self.job_name,
                job_namespace=self.job_namespace,
                pod_namespace=self.pod_namespace,
                base_container_name=self.base_container_name,
                poll_interval=self.poll_interval,
                log=self.log,
            )
        else:
            xcom_results = None
            job = await self.hook.wait_until_job_complete(
                name=self.job_name, namespace=self.job_namespace, poll_interval=self.poll_interval
            )
        job_dict = job.to_dict()
        error_message = self.hook.is_job_failed(job=job)
        yield TriggerEvent(
            {
                "name": job.metadata.name,
                "namespace": job.metadata.namespace,
                "pod_names": list(self.pod_names),
                "pod_namespace": self.pod_namespace,
                "status": "error" if error_message else "success",
                "message": f"Job failed with error: {error_message}"
                if error_message
                else "Job completed successfully",
                "job": job_dict,
                "xcom_result": xcom_results if self.do_xcom_push else None,
            }
        )

    @cached_property
    def hook(self) -> AsyncKubernetesHook:
        return AsyncKubernetesHook(
            conn_id=self.kubernetes_conn_id,
            in_cluster=self.in_cluster,
            config_file=self.config_file,
            cluster_context=self.cluster_context,
        )

    @cached_property
    def pod_manager(self) -> PodManager:
        sync_hook = KubernetesHook(
            conn_id=self.kubernetes_conn_id,
            in_cluster=self.in_cluster,
            config_file=self.config_file,
            cluster_context=self.cluster_context,
        )
        return PodManager(kube_client=sync_hook.core_v1_client)

    async def cleanup(self) -> None:
        """Release the hook's cached API client when the trigger exits."""
        await super().cleanup()
        await self.hook.close()
