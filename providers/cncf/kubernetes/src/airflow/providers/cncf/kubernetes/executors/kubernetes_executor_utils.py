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
import contextlib
import json
import multiprocessing
import time
from queue import Empty, Queue
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import UUID

from kubernetes import client, watch
from kubernetes.client.rest import ApiException
from kubernetes_asyncio import client as async_client
from urllib3.exceptions import ReadTimeoutError

from airflow.executors.base_executor import BaseExecutor
from airflow.providers.cncf.kubernetes.backcompat import get_logical_date_key
from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_types import (
    ADOPTED,
    ALL_NAMESPACES,
    CALLBACK_POD_ANNOTATION_KEY,
    CONNECTION_TEST_POD_ANNOTATION_KEY,
    POD_EXECUTOR_DONE_KEY,
    POD_REVOKED_KEY,
    TASK_INSTANCE_ID_ANNOTATION,
    TASK_INSTANCE_ID_LABEL,
    FailureDetails,
    KubernetesJob,
    KubernetesResults,
    KubernetesWatch,
    get_callback_id,
    get_connection_test_id,
    task_instance_id_from_pod,
)
from airflow.providers.cncf.kubernetes.kube_client import (
    _get_executor_async_kube_client,
    _get_executor_kube_client,
)
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import (
    annotations_for_logging_task_metadata,
    annotations_to_key,
    create_unique_id,
)
from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator, workload_to_command_args
from airflow.providers.cncf.kubernetes.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_3_PLUS,
)
from airflow.providers.common.compat.sdk import AirflowException, Stats
from airflow.utils.helpers import prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.state import TaskInstanceState

if AIRFLOW_V_3_1_PLUS:
    from airflow._shared.secrets_masker import redact
else:
    from airflow.utils.log.secrets_masker import redact

if hasattr(BaseExecutor, "get_task_key"):
    from airflow.executors.workloads.types import TaskInstanceUuid

if AIRFLOW_V_3_0_PLUS:
    from airflow.executors.workloads import ExecuteTask

if AIRFLOW_V_3_3_PLUS:
    from airflow.executors.workloads import ExecuteCallback, TestConnection
    from airflow.models.callback import CallbackKey
    from airflow.models.connection_test import ConnectionTestKey, ConnectionTestState
    from airflow.utils.state import CallbackState

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from kubernetes.client import models as k8s

    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_types import (
        WorkloadKey,
        WorkloadState,
    )
    from airflow.providers.cncf.kubernetes.kube_config import KubeConfig


class ResourceVersion:
    """Singleton for tracking resourceVersion from Kubernetes."""

    _instance: ResourceVersion | None = None
    resource_version: dict[str, str] = {}

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance


class KubernetesJobWatcher(multiprocessing.Process, LoggingMixin):
    """Watches for Kubernetes jobs."""

    def __init__(
        self,
        namespace: str,
        watcher_queue: Queue[KubernetesWatch],
        resource_version: str | None,
        scheduler_job_id: str,
        kube_config: KubeConfig,
        supports_task_instance_uuid: bool = False,
        team_name: str | None = None,
        client_factory: str | None = None,
    ):
        super().__init__()
        self.namespace = namespace
        self.scheduler_job_id = scheduler_job_id
        self.watcher_queue = watcher_queue
        self.resource_version = resource_version
        self.kube_config = kube_config
        self.supports_task_instance_uuid = supports_task_instance_uuid
        # Strings survive the spawn start method, so the watcher can build its team's client in its
        # own process.
        self.team_name = team_name
        self.client_factory = client_factory

    def run(self) -> None:
        """Perform watching."""
        if TYPE_CHECKING:
            assert self.scheduler_job_id

        kube_client: client.CoreV1Api = _get_executor_kube_client(
            team_name=self.team_name, executor_client_factory=self.client_factory
        )
        while True:
            try:
                self.resource_version = self._run(
                    kube_client, self.resource_version, self.scheduler_job_id, self.kube_config
                )
            except ReadTimeoutError:
                self.log.info("Kubernetes watch timed out waiting for events. Restarting watch.")
                time.sleep(1)
            except Exception:
                self.log.exception("Unknown error in KubernetesJobWatcher. Failing")
                self.resource_version = "0"
                ResourceVersion().resource_version[self.namespace] = "0"
                raise
            else:
                self.log.warning(
                    "Watch died gracefully, starting back up with: last resource_version: %s",
                    self.resource_version,
                )

    def _pod_events(self, kube_client: client.CoreV1Api, query_kwargs: dict):
        watcher = watch.Watch()
        try:
            if self.namespace == ALL_NAMESPACES:
                return watcher.stream(kube_client.list_pod_for_all_namespaces, **query_kwargs)
            return watcher.stream(kube_client.list_namespaced_pod, self.namespace, **query_kwargs)
        except ApiException as e:
            if str(e.status) == "410":  # Resource version is too old
                if self.namespace == ALL_NAMESPACES:
                    pods = kube_client.list_pod_for_all_namespaces(watch=False)
                else:
                    pods = kube_client.list_namespaced_pod(namespace=self.namespace, watch=False)
                resource_version = cast("client.V1ListMeta", pods.metadata).resource_version
                query_kwargs["resource_version"] = resource_version
                return self._pod_events(kube_client=kube_client, query_kwargs=query_kwargs)
            raise

    def _run(
        self,
        kube_client: client.CoreV1Api,
        resource_version: str | None,
        scheduler_job_id: str,
        kube_config: Any,
    ) -> str | None:
        self.log.info("Event: and now my watch begins starting at resource_version: %s", resource_version)

        kwargs: dict[str, Any] = {
            "label_selector": f"airflow-worker={scheduler_job_id},{POD_EXECUTOR_DONE_KEY}!=True",
        }
        if resource_version:
            kwargs["resource_version"] = resource_version
        if kube_config.kube_client_request_args:
            for key, value in kube_config.kube_client_request_args.items():
                kwargs[key] = value

        last_resource_version: str | None = None

        # For info about k8s timeout settings see
        # https://github.com/kubernetes-client/python/blob/v29.0.0/examples/watch/timeout-settings.md
        # and https://github.com/kubernetes-client/python/blob/v29.0.0/kubernetes/client/api_client.py#L336-L339
        if "_request_timeout" not in kwargs:
            kwargs["_request_timeout"] = 30
        if "timeout_seconds" not in kwargs:
            kwargs["timeout_seconds"] = 3600

        logical_date_key = get_logical_date_key()
        for event in self._pod_events(kube_client=kube_client, query_kwargs=kwargs):
            task = event["object"]
            self.log.debug("Event: %s had an event of type %s", task.metadata.name, event["type"])
            if event["type"] == "ERROR":
                return self.process_error(event)
            annotations = task.metadata.annotations
            if callback_id := get_callback_id(annotations):
                # Callback pods don't carry task coordinates.
                workload_related_annotations = {CALLBACK_POD_ANNOTATION_KEY: callback_id}
            elif connection_test_id := get_connection_test_id(annotations):
                workload_related_annotations = {CONNECTION_TEST_POD_ANNOTATION_KEY: connection_test_id}
            else:
                workload_related_annotations = {
                    "dag_id": annotations["dag_id"],
                    "task_id": annotations["task_id"],
                    logical_date_key: annotations.get(logical_date_key),
                    "run_id": annotations.get("run_id"),
                    "try_number": annotations["try_number"],
                }
                if TASK_INSTANCE_ID_ANNOTATION in annotations:
                    workload_related_annotations[TASK_INSTANCE_ID_ANNOTATION] = annotations[
                        TASK_INSTANCE_ID_ANNOTATION
                    ]
                elif self.supports_task_instance_uuid:
                    if identity := task_instance_id_from_pod(task):
                        workload_related_annotations[TASK_INSTANCE_ID_ANNOTATION] = str(identity)
                map_index = annotations.get("map_index")
                if map_index is not None:
                    workload_related_annotations["map_index"] = map_index

            self.process_status(
                pod_name=task.metadata.name,
                namespace=task.metadata.namespace,
                status=task.status.phase,
                annotations=workload_related_annotations,
                resource_version=task.metadata.resource_version,
                event=event,
            )
            last_resource_version = task.metadata.resource_version

        return last_resource_version

    def process_error(self, event: Any) -> str:
        """Process error response."""
        self.log.error("Encountered Error response from k8s list namespaced pod stream => %s", event)
        raw_object = event["raw_object"]
        if raw_object["code"] == 410:
            self.log.info(
                "Kubernetes resource version is too old, must reset to 0 => %s", (raw_object["message"],)
            )
            # Return resource version 0
            return "0"
        raise AirflowException(
            f"Kubernetes failure for {raw_object['reason']} with code {raw_object['code']} and message: "
            f"{raw_object['message']}"
        )

    def process_status(
        self,
        pod_name: str,
        namespace: str,
        status: str,
        annotations: dict[str, str],
        resource_version: str,
        event: Any,
    ) -> None:
        """Process status response."""
        pod = event["object"]

        if POD_REVOKED_KEY in pod.metadata.labels.keys():
            return

        annotations_string = annotations_for_logging_task_metadata(annotations)
        failure_state: WorkloadState
        if get_callback_id(annotations):
            failure_state = CallbackState.FAILED
        elif get_connection_test_id(annotations):
            failure_state = ConnectionTestState.FAILED
        else:
            failure_state = TaskInstanceState.FAILED
        if event["type"] == "DELETED" and not pod.metadata.deletion_timestamp:
            # This will happen only when the task pods are adopted by another executor.
            # So, there is no change in the pod state.
            # However, need to free the executor slot from the current executor.
            self.log.info("Event: pod %s adopted, annotations: %s", pod_name, annotations_string)
            self.watcher_queue.put(
                KubernetesWatch(pod_name, namespace, ADOPTED, annotations, resource_version, None)
            )
        elif hasattr(pod.status, "reason") and pod.status.reason == "ProviderFailed":
            # Most likely this happens due to Kubernetes setup (virtual kubelet, virtual nodes, etc.)
            task_key_str = _format_pod_log_key(annotations)
            self.log.warning(
                "Event: %s failed to start with reason ProviderFailed, task: %s, annotations: %s",
                pod_name,
                task_key_str,
                annotations_string,
            )
            self.watcher_queue.put(
                KubernetesWatch(
                    pod_name,
                    namespace,
                    failure_state,
                    annotations,
                    resource_version,
                    None,
                )
            )
        elif status == "Pending":
            # deletion_timestamp is set by kube server when a graceful deletion is requested.
            if event["type"] == "DELETED" and pod.metadata.deletion_timestamp:
                self.log.info("Event: Failed to start pod %s, annotations: %s", pod_name, annotations_string)
            elif (
                self.kube_config.worker_pod_pending_fatal_container_state_reasons
                and "status" in event["raw_object"]
            ):
                # Init containers and base container statuses to check.
                # Skipping the other containers statuses check.
                container_statuses_to_check = []
                if "initContainerStatuses" in event["raw_object"]["status"]:
                    container_statuses_to_check.extend(event["raw_object"]["status"]["initContainerStatuses"])
                if "containerStatuses" in event["raw_object"]["status"]:
                    container_statuses_to_check.append(event["raw_object"]["status"]["containerStatuses"][0])
                for container_status in container_statuses_to_check:
                    container_status_state = container_status["state"]
                    if "waiting" in container_status_state:
                        waiting_reason = container_status_state["waiting"].get("reason")
                        waiting_message = container_status_state["waiting"].get("message")
                        if (
                            waiting_reason
                            in self.kube_config.worker_pod_pending_fatal_container_state_reasons
                        ):
                            if waiting_reason == "ErrImagePull" and waiting_message == "pull QPS exceeded":
                                continue
                            task_key_str = _format_pod_log_key(annotations)
                            self.log.warning(
                                "Event: %s has container %s with fatal reason %s, task: %s",
                                pod_name,
                                container_status["name"],
                                waiting_reason,
                                task_key_str,
                            )
                            self.watcher_queue.put(
                                KubernetesWatch(
                                    pod_name,
                                    namespace,
                                    failure_state,
                                    annotations,
                                    resource_version,
                                    None,
                                )
                            )
                            break
                else:
                    self.log.info("Event: %s Pending, annotations: %s", pod_name, annotations_string)
            else:
                self.log.debug("Event: %s Pending, annotations: %s", pod_name, annotations_string)
        elif status == "Failed":
            # Collect failure details for failed pods
            try:
                failure_details = collect_pod_failure_details(pod, self.log)
            except Exception as e:
                self.log.warning(
                    "Failed to collect pod failure details for %s/%s: %s", namespace, pod_name, e
                )

            task_key_str = _format_pod_log_key(annotations)
            self.log.warning(
                "Event: %s Failed, task: %s, annotations: %s", pod_name, task_key_str, annotations_string
            )
            self.watcher_queue.put(
                KubernetesWatch(
                    pod_name,
                    namespace,
                    failure_state,
                    annotations,
                    resource_version,
                    failure_details,
                )
            )
        elif status == "Succeeded":
            self.log.info("Event: %s Succeeded, annotations: %s", pod_name, annotations_string)
            self.watcher_queue.put(
                KubernetesWatch(pod_name, namespace, None, annotations, resource_version, None)
            )
        elif status == "Running":
            # deletion_timestamp is set by kube server when a graceful deletion is requested.
            # since kube server have received request to delete pod set TI state failed
            if event["type"] == "DELETED" and pod.metadata.deletion_timestamp:
                self.log.info(
                    "Event: Pod %s deleted before it could complete, annotations: %s",
                    pod_name,
                    annotations_string,
                )
                self.watcher_queue.put(
                    KubernetesWatch(
                        pod_name,
                        namespace,
                        failure_state,
                        annotations,
                        resource_version,
                        None,
                    )
                )
            else:
                self.log.info("Event: %s is Running, annotations: %s", pod_name, annotations_string)
        else:
            self.log.warning(
                "Event: Invalid state: %s on pod: %s in namespace %s with annotations: %s with "
                "resource_version: %s",
                status,
                pod_name,
                namespace,
                annotations,
                resource_version,
            )


def _format_pod_log_key(annotations: dict[str, str]) -> str:
    if callback_id := get_callback_id(annotations):
        return f"callback:{callback_id}"
    if connection_test_id := get_connection_test_id(annotations):
        return f"connection-test:{connection_test_id}"
    key = annotations_to_key(annotations=annotations)
    return f"{key.dag_id}.{key.task_id}.{key.try_number}" if key else "unknown"


def collect_pod_failure_details(pod: k8s.V1Pod, logger) -> FailureDetails | None:
    """
    Collect detailed failure information from a failed pod.

    Analyzes both init containers and main containers to determine the root cause
    of pod failure, prioritizing terminated containers with non-zero exit codes.

    Args:
        pod: The Kubernetes V1Pod object to analyze
        logger: Logger instance to use for error logging

    Returns:
        FailureDetails dict with failure information, or None if no failure details found
    """
    if not pod.status or pod.status.phase != "Failed":
        return None

    try:
        # Basic pod-level information
        failure_details: FailureDetails = {
            "pod_status": getattr(pod.status, "phase", None),
            "pod_reason": getattr(pod.status, "reason", None),
            "pod_message": getattr(pod.status, "message", None),
        }

        # Check init containers first (they run before main containers)
        container_failure = _analyze_init_containers(pod.status)

        # If no init container failure found, check main containers
        if not container_failure:
            container_failure = _analyze_main_containers(pod.status)

        # Merge container failure details
        if container_failure:
            failure_details.update(container_failure)

        return failure_details

    except Exception:
        # Log unexpected exception for debugging
        logger.exception(
            "Unexpected error while collecting pod failure details for pod %s",
            getattr(pod.metadata, "name", "unknown"),
        )
        # Return basic pod info if container analysis fails
        return {
            "pod_status": getattr(pod.status, "phase", None),
            "pod_reason": getattr(pod.status, "reason", None),
            "pod_message": getattr(pod.status, "message", None),
        }


def format_pod_failure_message(failure_details: FailureDetails) -> str:
    """
    Missing fields are omitted so a pod with no reason does not render as ``None``.

    The result is redacted with the scheduler secret masker. Secrets registered only
    inside the worker process are not known to that masker.
    """
    parts: list[str] = []

    pod_bits: list[str] = []
    if pod_status := failure_details.get("pod_status"):
        pod_bits.append(f"phase={pod_status}")
    if pod_reason := failure_details.get("pod_reason"):
        pod_bits.append(f"reason={pod_reason}")
    if pod_message := failure_details.get("pod_message"):
        pod_bits.append(f"message={pod_message}")
    if pod_bits:
        parts.append("Pod " + " ".join(pod_bits))

    container_bits: list[str] = []
    container_name = failure_details.get("container_name")
    container_type = failure_details.get("container_type")
    if container_name or container_type:
        label = container_name or "unknown"
        if container_type:
            label = f"{label} ({container_type})"
        container_bits.append(label)
    if container_state := failure_details.get("container_state"):
        container_bits.append(f"state={container_state}")
    if container_reason := failure_details.get("container_reason"):
        container_bits.append(f"reason={container_reason}")
    exit_code = failure_details.get("exit_code")
    if exit_code is not None:
        container_bits.append(f"exit_code={exit_code}")
    if container_message := failure_details.get("container_message"):
        container_bits.append(f"message={container_message}")
    if container_bits:
        parts.append("Container " + " ".join(container_bits))

    message = ". ".join(parts) if parts else "Pod failed"
    return cast("str", redact(message))


def _analyze_containers(
    container_statuses: list[k8s.V1ContainerStatus] | None, container_type: Literal["init", "main"]
) -> FailureDetails | None:
    """Analyze container statuses for failure details."""
    if not container_statuses:
        return None

    waiting_info: FailureDetails | None = None

    for cs in container_statuses:
        state_obj = cs.state
        if state_obj is None:
            continue
        if state_obj.terminated:
            terminated_reason = getattr(state_obj.terminated, "reason", None)
            exit_code = getattr(state_obj.terminated, "exit_code", 0)

            # Only treat as failure if exit code != 0 AND reason is not "Completed"
            if exit_code != 0 and terminated_reason != "Completed":
                return cast(
                    "FailureDetails",
                    {
                        "container_state": "terminated",
                        "container_reason": terminated_reason,
                        "container_message": getattr(state_obj.terminated, "message", None),
                        "exit_code": exit_code,
                        "container_type": container_type,
                        "container_name": getattr(cs, "name", "unknown"),
                    },
                )
        elif state_obj.waiting:
            # Record waiting state but continue looking for terminated containers
            waiting_info = cast(
                "FailureDetails",
                {
                    "container_state": "waiting",
                    "container_reason": getattr(state_obj.waiting, "reason", None),
                    "container_message": getattr(state_obj.waiting, "message", None),
                    "container_type": container_type,
                    "container_name": getattr(cs, "name", "unknown"),
                },
            )

    # If we only found waiting containers, return the last one
    return waiting_info


def _analyze_init_containers(pod_status: k8s.V1PodStatus) -> FailureDetails | None:
    """Analyze init container statuses for failure details."""
    init_container_statuses = getattr(pod_status, "init_container_statuses", None)
    return _analyze_containers(init_container_statuses, "init")


def _analyze_main_containers(pod_status: k8s.V1PodStatus) -> FailureDetails | None:
    """Analyze main container statuses for failure details."""
    container_statuses = getattr(pod_status, "container_statuses", None)
    return _analyze_containers(container_statuses, "main")


class AirflowKubernetesScheduler(LoggingMixin):
    """Airflow Scheduler for Kubernetes."""

    def __init__(
        self,
        kube_config: Any,
        result_queue: Queue[KubernetesResults],
        kube_client: client.CoreV1Api,
        scheduler_job_id: str,
        team_name: str | None = None,
        supports_task_instance_uuid: bool = False,
        client_factory: str | None = None,
        async_client_factory: str | None = None,
    ):
        super().__init__()
        self.log.debug("Creating Kubernetes executor")
        self.kube_config = kube_config
        self.result_queue = result_queue
        self.supports_task_instance_uuid = supports_task_instance_uuid
        self.namespace = self.kube_config.kube_namespace
        self.log.debug("Kubernetes using namespace %s", self.namespace)
        self.kube_client = kube_client
        self._manager = multiprocessing.Manager()
        self.watcher_queue = self._manager.Queue()
        self.scheduler_job_id = scheduler_job_id
        # Set before the watchers are built, since they are told which team they are watching for.
        self.team_name = team_name
        self.client_factory = client_factory
        self.async_client_factory = async_client_factory
        self.kube_watchers = self._make_kube_watchers()
        # Async pod-creation state; populated lazily, only used when async_pod_creation is enabled.
        self._async_loop: asyncio.AbstractEventLoop | None = None
        self._async_pod_client: async_client.CoreV1Api | None = None
        self.pod_creation_max_concurrency = (
            self.kube_config.pod_creation_max_concurrency or self.kube_config.worker_pods_creation_batch_size
        )

    def run_pod_async(self, pod: k8s.V1Pod, **kwargs):
        """Run POD asynchronously."""
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        sanitized_pod = self.kube_client.api_client.sanitize_for_serialization(pod)
        json_pod = json.dumps(sanitized_pod, indent=2)

        self.log.debug("Pod Creation Request: \n%s", json_pod)
        try:
            with Stats.timer(
                "kubernetes_executor.pod_creation", tags=prune_dict({"team_name": self.team_name})
            ):
                resp = self.kube_client.create_namespaced_pod(
                    body=sanitized_pod, namespace=cast("str", metadata.namespace), **kwargs
                )
            Stats.incr(
                "kubernetes_executor.pod_creation_status",
                tags=prune_dict({"status": "200", "team_name": self.team_name}),
            )
            self.log.debug("Pod Creation Response: %s", resp)
        except ApiException as e:
            Stats.incr(
                "kubernetes_executor.pod_creation_status",
                tags=prune_dict({"status": str(e.status), "team_name": self.team_name}),
            )
            self.log.exception("Exception when attempting to create Namespaced Pod: %s", json_pod)
            raise
        except Exception as e:
            Stats.incr(
                "kubernetes_executor.pod_creation_status",
                tags=prune_dict({"status": "error", "team_name": self.team_name}),
            )
            self.log.exception("Exception when attempting to create Namespaced Pod: %s", json_pod)
            raise e
        return resp

    def _make_kube_watcher(self, namespace) -> KubernetesJobWatcher:
        resource_version = ResourceVersion().resource_version.get(namespace, "0")
        watcher = KubernetesJobWatcher(
            watcher_queue=self.watcher_queue,
            namespace=namespace,
            resource_version=resource_version,
            scheduler_job_id=self.scheduler_job_id,
            kube_config=self.kube_config,
            supports_task_instance_uuid=self.supports_task_instance_uuid,
            team_name=self.team_name,
            client_factory=self.client_factory,
        )
        watcher.start()
        return watcher

    def _make_kube_watchers(self) -> dict[str, KubernetesJobWatcher]:
        watchers = {}
        if self.kube_config.multi_namespace_mode:
            namespaces_to_watch = (
                self.kube_config.multi_namespace_mode_namespace_list
                if self.kube_config.multi_namespace_mode_namespace_list
                else [ALL_NAMESPACES]
            )
        else:
            namespaces_to_watch = [self.kube_config.kube_namespace]

        for namespace in namespaces_to_watch:
            watchers[namespace] = self._make_kube_watcher(namespace)
        return watchers

    def _health_check_kube_watchers(self):
        for namespace, kube_watcher in self.kube_watchers.items():
            if kube_watcher.is_alive():
                self.log.debug("KubeJobWatcher for namespace %s alive, continuing", namespace)
            else:
                self.log.error(
                    (
                        "Error while health checking kube watcher process for namespace %s. "
                        "Process died for unknown reasons"
                    ),
                    namespace,
                )
                ResourceVersion().resource_version[namespace] = "0"
                self.kube_watchers[namespace] = self._make_kube_watcher(namespace)

    def run_next(self, next_job: KubernetesJob) -> None:
        """Receives the next job to run, builds the pod, and creates it."""
        pod = self._build_pod_request(next_job)
        # the watcher will monitor pods, so we do not block.
        self.run_pod_async(pod, **self.kube_config.kube_client_request_args)
        self.log.debug("Kubernetes Job created!")

    def _build_pod_request(self, next_job: KubernetesJob) -> k8s.V1Pod:
        """
        Build the worker pod request object for a job.

        Performs no API calls. May raise ``PodMutationHookException`` or
        ``PodReconciliationError`` from the pod-mutation hook / reconciliation.
        """
        key = next_job.key
        command = next_job.command
        kube_executor_config = next_job.kube_executor_config
        pod_template_file = next_job.pod_template_file
        kube_image = next_job.kube_image or self.kube_config.kube_image

        coordinates = cast("TaskInstanceKey", key)
        if len(command) == 1:
            if AIRFLOW_V_3_3_PLUS and isinstance(command[0], ExecuteCallback):
                return self._build_callback_pod_request(command[0], pod_template_file, kube_image)
            if AIRFLOW_V_3_3_PLUS and isinstance(command[0], TestConnection):
                return self._build_connection_test_pod_request(command[0], pod_template_file, kube_image)

            if isinstance(command[0], ExecuteTask):
                workload = command[0]
                coordinates = workload.ti.key
                command = workload_to_command_args(workload)
            else:
                raise ValueError(
                    f"KubernetesExecutor doesn't know how to handle workload of type: {type(command[0])}"
                )
        elif command[0:3] != ["airflow", "tasks", "run"]:
            raise ValueError('The command must start with ["airflow", "tasks", "run"].')

        dag_id, task_id, run_id, try_number, map_index = coordinates
        base_worker_pod = self._get_base_worker_pod(pod_template_file)

        pod = PodGenerator.construct_pod(
            namespace=self.namespace,
            scheduler_job_id=self.scheduler_job_id,
            pod_id=create_unique_id(dag_id, task_id),
            dag_id=dag_id,
            task_id=task_id,
            kube_image=kube_image,
            try_number=try_number,
            map_index=map_index,
            date=None,
            run_id=run_id,
            args=list(cast("Sequence[str]", command)),
            pod_override_object=kube_executor_config,
            base_worker_pod=base_worker_pod,
            with_mutation_hook=True,
        )
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        annotations = cast("dict[str, str]", metadata.annotations)
        if self.supports_task_instance_uuid and isinstance(key, TaskInstanceUuid):
            annotations[TASK_INSTANCE_ID_ANNOTATION] = str(key)
            cast("dict[str, str]", metadata.labels)[TASK_INSTANCE_ID_LABEL] = str(key)
        # Reconcile the pod generated by the Operator and the Pod
        # generated by the .cfg file
        self.log.info(
            "Creating kubernetes pod for job is %s, with pod name %s, annotations: %s",
            key,
            metadata.name,
            annotations_for_logging_task_metadata(annotations),
        )
        self.log.debug("Kubernetes running for command %s", command)
        self.log.debug("Kubernetes launching image %s", cast("k8s.V1PodSpec", pod.spec).containers[0].image)
        return pod

    def _get_base_worker_pod(self, pod_template_file: str | None) -> k8s.V1Pod:
        base_worker_pod = get_base_pod_from_template(pod_template_file, self.kube_config)
        if not base_worker_pod:
            raise AirflowException(
                f"could not find a valid worker template yaml at {self.kube_config.pod_template_file}"
            )
        return base_worker_pod

    def _build_callback_pod_request(
        self, workload: ExecuteCallback, pod_template_file: str | None, kube_image: str
    ) -> k8s.V1Pod:
        pod = PodGenerator.construct_callback_pod(
            namespace=self.namespace,
            scheduler_job_id=self.scheduler_job_id,
            callback_id=str(workload.callback.id),
            kube_image=kube_image,
            args=workload_to_command_args(workload),
            base_worker_pod=self._get_base_worker_pod(pod_template_file),
            with_mutation_hook=True,
        )
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        self.log.info(
            "Creating kubernetes pod for callback %s, with pod name %s, annotations: %s",
            workload.callback.key,
            metadata.name,
            annotations_for_logging_task_metadata(metadata.annotations),
        )
        return pod

    def _build_connection_test_pod_request(
        self, workload: TestConnection, pod_template_file: str | None, kube_image: str
    ) -> k8s.V1Pod:
        pod = PodGenerator.construct_connection_test_pod(
            namespace=self.namespace,
            scheduler_job_id=self.scheduler_job_id,
            connection_test_id=str(workload.connection_test_id),
            kube_image=kube_image,
            args=workload_to_command_args(workload),
            base_worker_pod=self._get_base_worker_pod(pod_template_file),
            with_mutation_hook=True,
        )
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        self.log.info(
            "Creating kubernetes pod for connection test %s, with pod name %s, annotations: %s",
            workload.key,
            metadata.name,
            annotations_for_logging_task_metadata(metadata.annotations),
        )
        return pod

    def run_next_batch(self, next_jobs: list[KubernetesJob]) -> list[tuple[KubernetesJob, Exception | None]]:
        """
        Build pod requests synchronously, then create them concurrently via the async client.

        Bounded by ``pod_creation_max_concurrency``. Returns one ``(job, exception)`` per job —
        build and create failures are returned, not raised, so the caller handles them like the
        sequential path.
        """
        built: list[tuple[KubernetesJob, k8s.V1Pod | None, Exception | None]] = []
        for job in next_jobs:
            try:
                built.append((job, self._build_pod_request(job), None))
            except Exception as e:
                built.append((job, None, e))

        to_create: list[tuple[KubernetesJob, k8s.V1Pod]] = [
            (job, pod) for job, pod, build_err in built if build_err is None and pod is not None
        ]
        create_errors: list[Exception | None] = self._run_pods_async(to_create) if to_create else []

        # create_errors aligns 1:1 with to_create (gather preserves order); walk it as we
        # re-emit one (job, error) per built entry, pairing build failures with their own error.
        create_iter: Iterator[Exception | None] = iter(create_errors)
        results: list[tuple[KubernetesJob, Exception | None]] = []
        for job, _, build_err in built:
            results.append((job, build_err if build_err is not None else next(create_iter)))
        return results

    def _run_pods_async(self, jobs_and_pods: list[tuple[KubernetesJob, k8s.V1Pod]]) -> list[Exception | None]:
        """Create the given pods concurrently on a dedicated event loop; one error (or None) per pod, in order."""
        if self._async_loop is None:
            self._async_loop = asyncio.new_event_loop()
        return self._async_loop.run_until_complete(self._create_pods_async(jobs_and_pods))

    async def _create_pods_async(
        self, jobs_and_pods: list[tuple[KubernetesJob, k8s.V1Pod]]
    ) -> list[Exception | None]:
        """Issue create_namespaced_pod calls concurrently, bounded by a semaphore; one result per pod, in order."""
        if self._async_pod_client is None:
            self._async_pod_client = await _get_executor_async_kube_client(
                team_name=self.team_name, executor_client_factory=self.async_client_factory
            )
        api = self._async_pod_client
        semaphore = asyncio.Semaphore(self.pod_creation_max_concurrency)
        request_kwargs: dict[str, Any] = self.kube_config.kube_client_request_args or {}

        async def _create(pod: k8s.V1Pod) -> None:
            metadata = cast("k8s.V1ObjectMeta", pod.metadata)
            # Sanitize with the sync client (identical to run_pod_async) to guarantee the
            # request body matches the sequential path exactly.
            sanitized_pod = self.kube_client.api_client.sanitize_for_serialization(pod)
            async with semaphore:
                try:
                    with Stats.timer("kubernetes_executor.pod_creation"):
                        await api.create_namespaced_pod(
                            body=sanitized_pod, namespace=cast("str", metadata.namespace), **request_kwargs
                        )
                    Stats.incr("kubernetes_executor.pod_creation_status", tags={"status": "200"})
                except async_client.exceptions.ApiException as e:
                    Stats.incr("kubernetes_executor.pod_creation_status", tags={"status": str(e.status)})
                    raise
                except Exception:
                    Stats.incr("kubernetes_executor.pod_creation_status", tags={"status": "error"})
                    raise

        outcomes: list[BaseException | None] = await asyncio.gather(
            *(_create(pod) for _, pod in jobs_and_pods), return_exceptions=True
        )
        return [outcome if isinstance(outcome, Exception) else None for outcome in outcomes]

    def _close_async_pod_client(self) -> None:
        """Close the async pod client and its event loop, if they were created."""
        if self._async_loop is None:
            return
        if self._async_pod_client is not None:
            try:
                # CoreV1Api sets self.api_client in __init__, but kubernetes_asyncio's
                # swagger-codegen stubs don't expose it at the class level.
                api_client = self._async_pod_client.api_client  # type: ignore[attr-defined]
                self._async_loop.run_until_complete(api_client.close())
            except Exception:
                self.log.warning("Error while closing async pod client", exc_info=True)
        self._async_loop.close()
        self._async_loop = None
        self._async_pod_client = None

    def delete_pod(self, pod_name: str, namespace: str) -> None:
        """Delete Pod from a namespace; does not raise if it does not exist."""
        try:
            self.log.info("Deleting pod %s in namespace %s", pod_name, namespace)
            with Stats.timer(
                "kubernetes_executor.pod_deletion", tags=prune_dict({"team_name": self.team_name})
            ):
                self.kube_client.delete_namespaced_pod(
                    pod_name,
                    namespace,
                    body=client.V1DeleteOptions(**self.kube_config.delete_option_kwargs),
                    **self.kube_config.kube_client_request_args,
                )
            Stats.incr(
                "kubernetes_executor.pod_deletion_status",
                tags=prune_dict({"status": "200", "team_name": self.team_name}),
            )
        except ApiException as e:
            Stats.incr(
                "kubernetes_executor.pod_deletion_status",
                tags=prune_dict({"status": str(e.status), "team_name": self.team_name}),
            )
            # If the pod is already deleted
            if str(e.status) != "404":
                raise

    def patch_pod_revoked(self, *, pod_name: str, namespace: str):
        """
        Patch the pod with a label that ensures it's ignored by the kubernetes watcher.

        :meta private:
        """
        self.log.info(
            "Patching pod %s in namespace %s to note that we are revoking the task.",
            pod_name,
            namespace,
        )
        try:
            with Stats.timer(
                "kubernetes_executor.pod_patching", tags=prune_dict({"team_name": self.team_name})
            ):
                self.kube_client.patch_namespaced_pod(
                    name=pod_name,
                    namespace=namespace,
                    body={"metadata": {"labels": {POD_REVOKED_KEY: "True"}}},
                )
            Stats.incr(
                "kubernetes_executor.pod_patching_status",
                tags=prune_dict({"status": "200", "team_name": self.team_name}),
            )
        except ApiException as e:
            Stats.incr(
                "kubernetes_executor.pod_patching_status",
                tags=prune_dict({"status": str(e.status), "team_name": self.team_name}),
            )
            self.log.warning("Failed to patch pod %s with pod revoked key.", pod_name, exc_info=True)

    def patch_pod_executor_done(self, *, pod_name: str, namespace: str):
        """Add a "done" annotation to ensure we don't continually adopt pods."""
        self.log.debug("Patching pod %s in namespace %s to mark it as done", pod_name, namespace)
        try:
            with Stats.timer(
                "kubernetes_executor.pod_patching", tags=prune_dict({"team_name": self.team_name})
            ):
                self.kube_client.patch_namespaced_pod(
                    name=pod_name,
                    namespace=namespace,
                    body={"metadata": {"labels": {POD_EXECUTOR_DONE_KEY: "True"}}},
                )
            Stats.incr(
                "kubernetes_executor.pod_patching_status",
                tags=prune_dict({"status": "200", "team_name": self.team_name}),
            )
        except ApiException as e:
            Stats.incr(
                "kubernetes_executor.pod_patching_status",
                tags=prune_dict({"status": str(e.status), "team_name": self.team_name}),
            )
            self.log.info("Failed to patch pod %s with done annotation. Reason: %s", pod_name, e)

    def sync(self) -> None:
        """
        Check the status of all currently running kubernetes jobs.

        If a job is completed, its status is placed in the result queue to be sent back to the scheduler.
        """
        self.log.debug("Syncing KubernetesExecutor")
        self._health_check_kube_watchers()
        with contextlib.suppress(Empty):
            while True:
                task = self.watcher_queue.get_nowait()
                try:
                    self.log.debug("Processing task %s", task)
                    self.process_watcher_task(task)
                finally:
                    self.watcher_queue.task_done()

    def process_watcher_task(self, task: KubernetesWatch) -> None:
        """Process the task by watcher."""
        self.log.debug(
            "Attempting to finish pod; pod_name: %s; state: %s; annotations: %s",
            task.pod_name,
            task.state,
            annotations_for_logging_task_metadata(task.annotations),
        )
        key: WorkloadKey | None
        if callback_id := get_callback_id(task.annotations):
            key = CallbackKey(id=callback_id)
        elif connection_test_id := get_connection_test_id(task.annotations):
            key = ConnectionTestKey(id=connection_test_id)
        elif self.supports_task_instance_uuid and TASK_INSTANCE_ID_ANNOTATION in task.annotations:
            try:
                key = TaskInstanceUuid(UUID(task.annotations[TASK_INSTANCE_ID_ANNOTATION]))
            except ValueError:
                self.log.warning("Ignoring pod %s with invalid task instance UUID", task.pod_name)
                return
        else:
            key = annotations_to_key(annotations=task.annotations)
        if key:
            self.log.debug("finishing job %s - %s (%s)", key, task.state, task.pod_name)
            self.result_queue.put(
                KubernetesResults(
                    key,
                    task.state,
                    task.pod_name,
                    task.namespace,
                    task.resource_version,
                    task.failure_details,
                )
            )

    def _flush_watcher_queue(self) -> None:
        self.log.debug("Executor shutting down, watcher_queue approx. size=%d", self.watcher_queue.qsize())
        with contextlib.suppress(Empty):
            while True:
                task = self.watcher_queue.get_nowait()
                # Ignoring it since it can only have either FAILED or SUCCEEDED pods
                self.log.warning("Executor shutting down, IGNORING watcher task=%s", task)
                self.watcher_queue.task_done()

    def terminate(self) -> None:
        """Terminates the watcher."""
        self._close_async_pod_client()
        self.log.debug("Terminating kube_watchers...")
        for kube_watcher in self.kube_watchers.values():
            kube_watcher.terminate()
            self.log.debug("kube_watcher=%s", kube_watcher)

        # for now 20 seconds is max wait time for kube watchers to terminate.
        max_wait_time = 20
        start_time = time.time()
        for kube_watcher in self.kube_watchers.values():
            kube_watcher.join(timeout=max(int(max_wait_time - (time.time() - start_time)), 0))
            if kube_watcher.is_alive():
                self.log.warning("kube_watcher didn't terminate in time=%s", kube_watcher)
                kube_watcher.kill()
                kube_watcher.join()
            self.log.debug("kube_watcher=%s", kube_watcher)
        self.log.debug("Flushing watcher_queue...")
        self._flush_watcher_queue()
        # Queue should be empty...
        self.watcher_queue.join()
        self.log.debug("Shutting down manager...")
        self._manager.shutdown()


def get_base_pod_from_template(pod_template_file: str | None, kube_config: Any) -> k8s.V1Pod:
    """
    Get base pod from template.

    Reads either the pod_template_file set in the executor_config or the base pod_template_file
    set in the airflow.cfg to craft a "base pod" that will be used by the KubernetesExecutor

    :param pod_template_file: absolute path to a pod_template_file.yaml or None
    :param kube_config: The KubeConfig class generated by airflow that contains all kube metadata
    :return: a V1Pod that can be used as the base pod for k8s tasks
    """
    if pod_template_file:
        return PodGenerator.deserialize_model_file(pod_template_file)
    return PodGenerator.deserialize_model_file(kube_config.pod_template_file)
