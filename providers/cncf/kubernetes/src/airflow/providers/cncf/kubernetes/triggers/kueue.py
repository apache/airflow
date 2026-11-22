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
"""Wait for a Kubernetes Job run through Kueue."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Iterable
from enum import Enum
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

from kubernetes.client.rest import ApiException
from kubernetes_asyncio import client as async_client

from airflow.providers.cncf.kubernetes.hooks.kubernetes import (
    JOB_FINAL_STATUS_CONDITION_TYPES,
    AsyncKubernetesHook,
    KubernetesHook,
)
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import generic_api_retry
from airflow.providers.cncf.kubernetes.utils.container import container_is_running, container_is_terminated
from airflow.providers.cncf.kubernetes.utils.pod_manager import OnKillAction, PodManager, XComRetrievalError
from airflow.providers.cncf.kubernetes.utils.xcom_sidecar import PodDefaults
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from kubernetes.client import CoreV1Api, models as k8s
    from kubernetes_asyncio.client import models as async_k8s


class KueueJobState(str, Enum):
    """State of a Job run through Kueue."""

    SUSPENDED = "suspended"
    RUNNING = "running"
    FINISHED = "finished"


JOB_STATE_MESSAGES = {
    KueueJobState.SUSPENDED: "is suspended: waiting for admission by Kueue, or preempted by Kueue",
    KueueJobState.RUNNING: "is admitted by Kueue: its pods are starting or running",
    KueueJobState.FINISHED: "is finished",
}


def get_job_state(job: k8s.V1Job | async_k8s.V1Job) -> KueueJobState:
    """Return the state of a Job run through Kueue; finished means Complete or Failed."""
    conditions = (job.status.conditions if job.status else None) or []
    if any(c.type in JOB_FINAL_STATUS_CONDITION_TYPES and c.status == "True" for c in conditions):
        return KueueJobState.FINISHED
    # The Job is created suspended; Kueue resumes it on admission and suspends it again on preemption
    if job.spec and job.spec.suspend:
        return KueueJobState.SUSPENDED
    return KueueJobState.RUNNING


def build_pod_label_selector(job: k8s.V1Job | async_k8s.V1Job) -> str:
    """
    Return the label selector of the pods of the Job, built from its ``spec.selector``.

    Kubernetes adds the ``batch.kubernetes.io/job-name`` label to the pods only without ``manualSelector``,
    while ``spec.selector`` matches them in both modes.
    """
    spec = cast("k8s.V1JobSpec | async_k8s.V1JobSpec", job.spec)
    selector = cast("k8s.V1LabelSelector | async_k8s.V1LabelSelector", spec.selector)
    requirements = [f"{key}={value}" for key, value in sorted((selector.match_labels or {}).items())]
    for expression in selector.match_expressions or []:
        values = ",".join(expression.values or [])
        requirements.append(
            {
                "In": f"{expression.key} in ({values})",
                "NotIn": f"{expression.key} notin ({values})",
                "Exists": expression.key,
                "DoesNotExist": f"!{expression.key}",
            }[expression.operator]
        )
    return ",".join(requirements)


def build_job_event(job: k8s.V1Job | async_k8s.V1Job, xcom_results: dict[str, str]) -> dict[str, Any]:
    """
    Build the event of a finished Job, as passed to ``KubernetesStartKueueJobOperator.execute_complete``.

    :param job: the finished Job.
    :param xcom_results: the raw XComs read from the pods, by pod name.
    """
    error_message = KubernetesHook.is_job_failed(job=job)
    metadata = cast("k8s.V1ObjectMeta | async_k8s.V1ObjectMeta", job.metadata)
    return {
        "name": metadata.name,
        "namespace": metadata.namespace,
        "status": "error" if error_message else "success",
        "message": f"Job failed with error: {error_message}"
        if error_message
        else "Job completed successfully",
        "job": job.to_dict(),
        "pod_label_selector": build_pod_label_selector(job),
        "xcom_result": xcom_results,
    }


def get_succeeded_pod_xcoms(pods: Iterable[k8s.V1Pod], xcom_results: dict[str, str]) -> list[str]:
    """Return the XComs read from the pods that succeeded, skipping failed and preempted pods."""
    return [
        xcom_results[pod.metadata.name]
        for pod in pods
        if pod.metadata
        and pod.metadata.name is not None
        and pod.metadata.name in xcom_results
        and pod.status
        and pod.status.phase == "Succeeded"
    ]


@generic_api_retry
def list_job_pods(client: CoreV1Api, namespace: str, label_selector: str, job_uid: str) -> list[k8s.V1Pod]:
    """
    Return the pods the Job has now: those matched by ``build_pod_label_selector`` that the Job owns.

    With ``manualSelector``, the selector may also match the pods of other Jobs, such as the same task
    in another Dag run; the Job controller tells them apart by owner too.
    """
    pods = client.list_namespaced_pod(namespace=namespace, label_selector=label_selector).items
    return [
        pod
        for pod in pods
        if pod.metadata and any(owner.uid == job_uid for owner in pod.metadata.owner_references or [])
    ]


@generic_api_retry
def is_pod_deleted(client: CoreV1Api, pod: k8s.V1Pod) -> bool:
    """Return whether the pod no longer exists or is being deleted, e.g. gracefully by a preemption."""
    metadata = cast("k8s.V1ObjectMeta", pod.metadata)
    try:
        pod = client.read_namespaced_pod(
            name=cast("str", metadata.name), namespace=cast("str", metadata.namespace)
        )
    except ApiException as e:
        if e.status == 404:
            return True
        raise
    return cast("k8s.V1ObjectMeta", pod.metadata).deletion_timestamp is not None


def collect_xcom_results(
    client: CoreV1Api,
    pod_manager: PodManager,
    job: k8s.V1Job | async_k8s.V1Job,
    base_container_name: str,
    xcom_results: dict[str, str],
) -> None:
    """
    Read into ``xcom_results`` the XCom of each pod of the Job whose base container has ended.

    Reading the XCom also stops the XCom sidecar: until then the pod, and so the Job, cannot finish.
    Pods already read are skipped, so this is called at each poll.
    """
    metadata = cast("k8s.V1ObjectMeta | async_k8s.V1ObjectMeta", job.metadata)
    for pod in list_job_pods(
        client, cast("str", metadata.namespace), build_pod_label_selector(job), cast("str", metadata.uid)
    ):
        if (
            pod.metadata.name in xcom_results
            or not container_is_terminated(pod, base_container_name)
            or not container_is_running(pod, PodDefaults.SIDECAR_CONTAINER_NAME)
        ):
            continue
        try:
            xcom_results[pod.metadata.name] = pod_manager.extract_xcom(pod, ignore_kill_failure=False)
        except XComRetrievalError as e:
            pod_manager.log.warning("Cannot read the XCom of the pod %s: %s", pod.metadata.name, e)
        except ApiException as e:
            # Skip a pod deleted meanwhile, e.g. by a preemption: kubernetes.stream reports any failed
            # exec with status 0, so check that the pod is gone or terminating. Raise other failures,
            # such as a forbidden exec: skipped, the sidecar would keep the Job running forever.
            if e.status != 404 and not (e.status == 0 and is_pod_deleted(client, pod)):
                raise
            pod_manager.log.warning("The pod %s was deleted before its XCom was read", pod.metadata.name)
        except json.JSONDecodeError as e:
            # The sidecar is stopped anyway, so the pod is not read again. If the pod succeeded, the task
            # fails once the Job is finished, as its XCom is missing.
            pod_manager.log.warning("The XCom of the pod %s is not valid JSON: %s", pod.metadata.name, e)


class KubernetesKueueJobTrigger(BaseTrigger):
    """
    Wait until a Job run through Kueue is finished, even if Kueue preempts it several times.

    Unlike :class:`~airflow.providers.cncf.kubernetes.triggers.job.KubernetesJobTrigger`, it polls the Job
    rather than the pods found when the Job started, and reads the XComs from the pods the Job has at
    each poll.

    :param job_name: The name of the job.
    :param job_namespace: The namespace of the job.
    :param base_container_name: The name of the base container in the pod.
    :param kubernetes_conn_id: The :ref:`kubernetes connection id <howto/connection:kubernetes>`
        for the Kubernetes cluster.
    :param cluster_context: Context that points to kubernetes cluster.
    :param config_file: Path to kubeconfig file.
    :param poll_interval: Polling period in seconds to check for the status.
    :param in_cluster: run kubernetes client with in_cluster configuration.
    :param do_xcom_push: If True, the content of the file
        /airflow/xcom/return.json in the container will also be pushed to an
        XCom when the container completes.
    :param on_kill_propagation_policy: The propagation policy used to delete the Job in ``on_kill``.
    :param termination_grace_period: The grace period, in seconds, used to delete the Job in ``on_kill``.
    :param on_kill_action: What ``on_kill`` does with the Job: "delete_pod" deletes it, "keep_pod" keeps it.
    """

    def __init__(
        self,
        job_name: str,
        job_namespace: str,
        base_container_name: str,
        kubernetes_conn_id: str | None = None,
        poll_interval: float = 10.0,
        cluster_context: str | None = None,
        config_file: str | None = None,
        in_cluster: bool | None = None,
        do_xcom_push: bool = False,
        on_kill_propagation_policy: str = "Foreground",
        termination_grace_period: int | None = None,
        on_kill_action: str = "delete_pod",
    ):
        super().__init__()
        self.job_name = job_name
        self.job_namespace = job_namespace
        self.base_container_name = base_container_name
        self.kubernetes_conn_id = kubernetes_conn_id
        self.poll_interval = poll_interval
        self.cluster_context = cluster_context
        self.config_file = config_file
        self.in_cluster = in_cluster
        self.do_xcom_push = do_xcom_push
        self.on_kill_propagation_policy = on_kill_propagation_policy
        self.termination_grace_period = termination_grace_period
        self.on_kill_action = OnKillAction(on_kill_action)
        # The uid of the Job once run() read it, not serialized: see on_kill
        self._job_uid: str | None = None

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize KubernetesKueueJobTrigger arguments and classpath."""
        return (
            "airflow.providers.cncf.kubernetes.triggers.kueue.KubernetesKueueJobTrigger",
            {
                "job_name": self.job_name,
                "job_namespace": self.job_namespace,
                "base_container_name": self.base_container_name,
                "kubernetes_conn_id": self.kubernetes_conn_id,
                "poll_interval": self.poll_interval,
                "cluster_context": self.cluster_context,
                "config_file": self.config_file,
                "in_cluster": self.in_cluster,
                "do_xcom_push": self.do_xcom_push,
                "on_kill_propagation_policy": self.on_kill_propagation_policy,
                "termination_grace_period": self.termination_grace_period,
                "on_kill_action": self.on_kill_action.value,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Poll the Job until it is finished and yield a TriggerEvent."""
        state: KueueJobState | None = None
        xcom_results: dict[str, str] = {}
        while True:
            job = await self.hook.get_job_status(name=self.job_name, namespace=self.job_namespace)
            self._job_uid = self._job_uid or job.metadata.uid
            if (new_state := get_job_state(job)) != state:
                state = new_state
                self.log.info("The job '%s' %s", self.job_name, JOB_STATE_MESSAGES[state])
            if state == KueueJobState.FINISHED:
                yield TriggerEvent(build_job_event(job, xcom_results))
                return
            if state == KueueJobState.RUNNING and self.do_xcom_push:
                await asyncio.to_thread(self._collect_xcom_results, job, xcom_results)
            await asyncio.sleep(self.poll_interval)

    def _collect_xcom_results(self, job: async_k8s.V1Job, xcom_results: dict[str, str]) -> None:
        # Run in a thread: the sync client loads its connection and kube config on first use
        collect_xcom_results(
            self.sync_hook.core_v1_client, self.pod_manager, job, self.base_container_name, xcom_results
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
    def sync_hook(self) -> KubernetesHook:
        return KubernetesHook(
            conn_id=self.kubernetes_conn_id,
            in_cluster=self.in_cluster,
            config_file=self.config_file,
            cluster_context=self.cluster_context,
        )

    @cached_property
    def pod_manager(self) -> PodManager:
        return PodManager(kube_client=self.sync_hook.core_v1_client)

    async def on_kill(self) -> None:
        """
        Delete the Job when a user marks the deferred task failed or success, or clears it.

        With ``on_kill_action="keep_pod"``, the Job is kept: it stays in its queue, and Kueue may still run it.
        """
        if self.on_kill_action == OnKillAction.KEEP_POD:
            self.log.info(
                "Keeping the job '%s' since on_kill_action is set to %r",
                self.job_name,
                self.on_kill_action.value,
            )
            return
        self.log.info("Deleting the job '%s': the task was killed by a user", self.job_name)
        await self._delete_job()

    @generic_api_retry
    async def _delete_job(self) -> None:
        # Once the task is cleared, its next try may already have created another Job with the same name
        # (random_name_suffix=False): the uid precondition keeps that one
        preconditions = async_client.V1Preconditions(uid=self._job_uid) if self._job_uid else None
        async with self.hook.get_conn() as connection:
            try:
                await async_client.BatchV1Api(connection).delete_namespaced_job(
                    name=self.job_name,
                    namespace=self.job_namespace,
                    body=async_client.V1DeleteOptions(
                        propagation_policy=self.on_kill_propagation_policy,
                        grace_period_seconds=self.termination_grace_period,
                        preconditions=preconditions,
                    ),
                )
            except async_client.ApiException as e:
                if e.status == 404:
                    self.log.info("The job '%s' was already deleted", self.job_name)
                elif e.status == 409:
                    self.log.info(
                        "Not deleting the job '%s': it was replaced by another job with the same name",
                        self.job_name,
                    )
                else:
                    raise

    async def cleanup(self) -> None:
        """Release the hook's cached API client when the trigger exits."""
        await super().cleanup()
        await self.hook.close()
