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
"""
KubernetesExecutor.

.. seealso::
    For more information on how the KubernetesExecutor works, take a look at the guide:
    :doc:`/kubernetes_executor`
"""

from __future__ import annotations

import contextlib
import json
import logging
import multiprocessing
import time
from collections import Counter, defaultdict
from collections.abc import Iterable
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from http import HTTPStatus
from itertools import chain
from queue import Empty, Queue
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

from kubernetes.client.rest import ApiException
from kubernetes.dynamic import DynamicClient
from sqlalchemy import select

from airflow.exceptions import AirflowConfigException
from airflow.executors.base_executor import BaseExecutor
from airflow.providers.cncf.kubernetes.exceptions import PodMutationHookException, PodReconciliationError
from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_types import (
    ADOPTED,
    CONNECTION_TEST_POD_ANNOTATION_KEY,
    POD_EXECUTOR_DONE_KEY,
    TASK_INSTANCE_ID_ANNOTATION,
    TASK_INSTANCE_ID_LABEL,
    FailureDetails,
    KubernetesJob,
    KubernetesResults,
    get_callback_id,
    get_connection_test_id,
    task_instance_id_from_pod,
)
from airflow.providers.cncf.kubernetes.kube_config import KubeConfig
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import (
    TRANSIENT_CONNECTION_ERRORS,
    annotations_to_key,
)
from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator
from airflow.providers.cncf.kubernetes.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_PLUS,
    AIRFLOW_V_3_3_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from airflow.providers.common.compat.sdk import Stats, conf
from airflow.utils.helpers import prune_dict
from airflow.utils.log.logging_mixin import remove_escape_codes
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import TaskInstanceState

if hasattr(BaseExecutor, "get_task_key"):
    from airflow.executors.workloads.types import TaskInstanceUuid

if AIRFLOW_V_3_0_PLUS:
    from airflow.executors.workloads import ExecuteTask

if AIRFLOW_V_3_3_PLUS:
    from airflow.executors.workloads import ExecuteCallback, TestConnection
    from airflow.models.callback import CallbackKey
    from airflow.models.connection_test import ConnectionTestKey, ConnectionTestState
    from airflow.utils.state import CallbackState

if AIRFLOW_V_3_4_PLUS:
    from airflow.executors.workloads.base import WorkloadType

if TYPE_CHECKING:
    from collections.abc import Sequence
    from multiprocessing.managers import SyncManager

    from kubernetes import client
    from kubernetes.client import models as k8s
    from sqlalchemy.orm import Session
    from urllib3.response import HTTPResponse

    from airflow._shared.logging.remote import RawLogStream, StreamingLogResponse
    from airflow.cli.cli_config import GroupCommand
    from airflow.executors import workloads
    from airflow.models.taskinstance import TaskInstance
    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_types import (
        WorkloadCommand,
        WorkloadKey,
        WorkloadState,
    )
    from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils import (
        AirflowKubernetesScheduler,
    )


@dataclass
class _PodLaunchAttempt:
    """
    Executor-side requeue state for a task whose worker pod may fail before the task process starts.

    ``requeued_for_pod`` records the pod a requeue was last issued for, so the duplicate
    ``Failed`` events Kubernetes can emit for a single pod don't each trigger another requeue.
    """

    job: KubernetesJob
    attempts: int = 0
    requeued_for_pod: str | None = None


class KubernetesExecutor(BaseExecutor):
    """Executor for Kubernetes."""

    RUNNING_POD_LOG_LINES = 100
    supports_ad_hoc_ti_run: bool = True
    # Import paths of the factories building a subclass's own sync and async clients, called with
    # ``team_name``. They take precedence over [kubernetes_executor] client_factory and
    # async_client_factory, which stay free for a KubernetesExecutor running alongside.
    client_factory: str | None = None
    async_client_factory: str | None = None
    supports_multi_team: bool = True
    supports_task_instance_uuid = hasattr(BaseExecutor, "get_task_key")

    if AIRFLOW_V_3_4_PLUS:
        supported_workload_types: frozenset[WorkloadType] = frozenset(
            {WorkloadType.EXECUTE_TASK, WorkloadType.EXECUTE_CALLBACK, WorkloadType.TEST_CONNECTION}
        )
    elif AIRFLOW_V_3_3_PLUS:
        supports_callbacks: bool = True
        supports_connection_test: bool = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        # Check if self has the ExecutorConf set on the self.conf attribute with all required methods.
        # In older Airflow versions, ExecutorConf exists but lacks methods like getint, getboolean, etc.
        # In such cases, fall back to the global configuration object.
        # This allows the changes to be backwards compatible with older versions of Airflow.
        # Can be removed when minimum supported provider version is equal to the version of core airflow
        # which introduces multi-team configuration (3.2+).
        if not hasattr(self, "conf") or not hasattr(self.conf, "getint"):
            self.conf = conf

        self.kube_config = KubeConfig(executor_conf=self.conf)
        # Override parallelism with team-aware config value
        self.parallelism = self.kube_config.parallelism

        # The multiprocessing.Manager() (and the queues it backs) is only needed once the
        # scheduler actually runs the executor, so it is created lazily in start(). Constructing
        # the executor without starting it -- as the API server does to call get_task_log() for a
        # RUNNING task -- must not spawn a Manager process, otherwise that serve_forever child is
        # orphaned and leaks (one per API-server worker).
        self._manager: SyncManager | None = None
        self.task_queue: Queue[KubernetesJob] | None = None
        self.result_queue: Queue[KubernetesResults] | None = None
        self.kube_scheduler: AirflowKubernetesScheduler | None = None
        self.kube_client: client.CoreV1Api | None = None
        self.scheduler_job_id: str | None = None
        self._last_completed_pod_adoption = 0.0
        self.kubernetes_queue: str | None = None
        self.task_publish_retries: Counter[WorkloadKey] = Counter()
        self.task_publish_max_retries = self.conf.getint(
            "kubernetes_executor", "task_publish_max_retries", fallback=0
        )
        self.pod_launch_failure_max_retries = self.conf.getint(
            "kubernetes_executor", "pod_launch_failure_retries", fallback=1
        )
        excluded_reasons = self.conf.get(
            "kubernetes_executor", "pod_launch_failure_excluded_container_reasons", fallback="Error"
        )
        self.pod_launch_failure_excluded_container_reasons = frozenset(
            reason.strip() for reason in excluded_reasons.split(",") if reason.strip()
        )
        # Per-key state for requeuing pods that fail before the task process starts (job spec,
        # requeue count, and the pod a requeue was last issued for), so the failure is never
        # observed by the scheduler and no task-level retry is consumed.
        # Intentionally in-memory and not persisted (like task_publish_retries): if this scheduler
        # dies the state is lost, and adoption by another scheduler is a safe no-op for it -- an
        # adopted pod has no entry here, so a pre-execution failure falls through to a normal fail
        # instead of requeuing. The orphaned task instance itself is still recovered by the
        # scheduler's adopt_or_reset_orphaned_tasks(), which re-queues it with a fresh attempt.
        self.pod_launch_attempts: dict[WorkloadKey, _PodLaunchAttempt] = {}
        self.RUNNING_POD_LOG_LINES = self.conf.getint(
            "kubernetes_executor", "running_pod_log_lines", fallback=KubernetesExecutor.RUNNING_POD_LOG_LINES
        )
        if self.RUNNING_POD_LOG_LINES <= 0:
            raise ValueError(
                "The [kubernetes_executor] running_pod_log_lines configuration must be greater than 0, "
                f"got {self.RUNNING_POD_LOG_LINES}."
            )
        self.completed: dict[tuple[str, str], KubernetesResults] = {}
        self.create_pods_after: datetime | None = None

        # Maintain compatibility with older Airflow releases that do not define team_name.
        if not hasattr(self, "team_name"):
            self.team_name = None

    def _list_pods(self, query_kwargs):
        query_kwargs = {**self.kube_config.kube_client_request_args, **query_kwargs}
        query_kwargs["header_params"] = {
            "Accept": "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"
        }
        dynamic_client = DynamicClient(self.kube_client.api_client)
        pod_resource = dynamic_client.resources.get(api_version="v1", kind="Pod")
        if self.kube_config.multi_namespace_mode:
            if self.kube_config.multi_namespace_mode_namespace_list:
                namespaces = self.kube_config.multi_namespace_mode_namespace_list
            else:
                namespaces = [None]
        else:
            namespaces = [self.kube_config.kube_namespace]

        pods = []
        for namespace in namespaces:
            pods.extend(dynamic_client.get(resource=pod_resource, namespace=namespace, **query_kwargs).items)

        return pods

    def _task_instance_id_from_pod(self, pod, kube_client: client.CoreV1Api) -> UUID | None:
        if (pod.metadata.annotations or {}).get(TASK_INSTANCE_ID_ANNOTATION) is not None:
            return task_instance_id_from_pod(pod)
        try:
            full_pod = kube_client.read_namespaced_pod(
                name=pod.metadata.name,
                namespace=pod.metadata.namespace,
                **self.kube_config.kube_client_request_args,
            )
        except ApiException as error:
            if error.status == HTTPStatus.NOT_FOUND:
                return None
            raise
        return task_instance_id_from_pod(full_pod)

    def _make_safe_label_value(self, input_value: str | datetime) -> str:
        """
        Normalize a provided label to be of valid length and characters.

        See airflow.providers.cncf.kubernetes.pod_generator.make_safe_label_value for more details.
        """
        # airflow.providers.cncf.kubernetes is an expensive import, locally import it here to
        # speed up load times of the kubernetes_executor module.
        from airflow.providers.cncf.kubernetes import pod_generator

        if isinstance(input_value, datetime):
            return pod_generator.datetime_to_label_safe_datestring(input_value)
        return pod_generator.make_safe_label_value(input_value)

    def get_pod_combined_search_str_to_pod_map(self) -> dict[str, k8s.V1Pod]:
        """
        List the worker pods owned by this scheduler and create a map containing pod combined search str -> pod.

        For every pod, it creates two below entries in the map
        dag_id={dag_id},task_id={task_id},airflow-worker={airflow_worker},<map_index={map_index}>,run_id={run_id}
        """
        # airflow worker label selector batch call
        kwargs = {"label_selector": f"airflow-worker={self._make_safe_label_value(str(self.job_id))}"}
        if self.kube_config.kube_client_request_args:
            kwargs.update(self.kube_config.kube_client_request_args)
        pod_list = self._list_pods(kwargs)

        # create a set against pod query label fields
        pod_combined_search_str_to_pod_map = {}
        for pod in pod_list:
            dag_id = pod.metadata.annotations.get("dag_id", None)
            task_id = pod.metadata.annotations.get("task_id", None)
            map_index = pod.metadata.annotations.get("map_index", None)
            run_id = pod.metadata.annotations.get("run_id", None)
            if dag_id is None or task_id is None:
                continue
            search_base_str = f"dag_id={dag_id},task_id={task_id}"
            if map_index is not None:
                search_base_str += f",map_index={map_index}"
            if run_id is not None:
                search_str = f"{search_base_str},run_id={run_id}"
                pod_combined_search_str_to_pod_map[search_str] = pod
        return pod_combined_search_str_to_pod_map

    def start(self) -> None:
        """Start the executor."""
        self.log.info("Start Kubernetes executor")
        self._manager = multiprocessing.Manager()
        self.task_queue = self._manager.JoinableQueue()
        self.result_queue = self._manager.JoinableQueue()
        self.scheduler_job_id = str(self.job_id)
        self.log.debug("Start with scheduler_job_id: %s", self.scheduler_job_id)
        from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils import (
            AirflowKubernetesScheduler,
        )
        from airflow.providers.cncf.kubernetes.kube_client import _get_executor_kube_client

        if self.kube_config.async_pod_creation:
            if self.client_factory and not self.async_client_factory:
                raise AirflowConfigException(
                    f"{type(self).__name__} sets client_factory but not async_client_factory, "
                    "which is required when async_pod_creation is enabled."
                )
            if (
                not self.client_factory
                and self.conf.get("kubernetes_executor", "client_factory", fallback=None)
                and not self.conf.get("kubernetes_executor", "async_client_factory", fallback=None)
            ):
                raise AirflowConfigException(
                    "In the [kubernetes_executor] Airflow config, async_client_factory is required "
                    "when client_factory is set and async_pod_creation is enabled."
                )
        self.kube_client = _get_executor_kube_client(
            team_name=self.team_name, executor_client_factory=self.client_factory
        )
        self.kube_scheduler = AirflowKubernetesScheduler(
            kube_config=self.kube_config,
            result_queue=self.result_queue,
            kube_client=self.kube_client,
            scheduler_job_id=self.scheduler_job_id,
            team_name=self.team_name,
            supports_task_instance_uuid=self.supports_task_instance_uuid,
            client_factory=self.client_factory,
            async_client_factory=self.async_client_factory,
        )

    def _coordinator_extra(self, queue: str | None) -> dict[str, Any] | None:
        """
        Return the ``extra`` mapping a coordinator declares for *queue*, if any.

        Read from the coordinator's declarative ``[sdk]`` config without importing
        or instantiating the coordinator. The coordinator manager only exists on
        Airflow 3.3+; on older Task SDKs the import fails and we fall back to no
        extra. A malformed ``[sdk] coordinators`` / ``queue_to_coordinator`` config
        must not crash the scheduler on this first lookup either, so an invalid
        config also falls back to no extra. The exception types are imported from
        ``airflow.sdk`` so they match whatever Task SDK actually raised them.
        """
        if not queue:
            return None
        try:
            from airflow.sdk.exceptions import AirflowConfigException
            from airflow.sdk.execution_time.coordinator import get_coordinator_manager
        except ImportError:
            return None
        try:
            return get_coordinator_manager().extra_for_queue(queue)
        except (AirflowConfigException, ValueError):
            self.log.warning(
                "Ignoring coordinator config for queue %s: invalid [sdk] coordinator config",
                queue,
                exc_info=True,
            )
            return None

    def _coordinator_pod_template_file(self, extra: dict[str, Any]) -> str | None:
        """
        Return the pod template declared in a coordinator's *extra* mapping, if any.

        Lets a queue routed to a non-Python coordinator (via ``[sdk]
        queue_to_coordinator``) launch its worker pod from a coordinator-specific
        template — for example an image carrying the JVM for a Java coordinator.
        """
        return extra.get("pod_template_file")

    def _coordinator_kube_image(self, extra: dict[str, Any]) -> str | None:
        """
        Return the worker base image declared in a coordinator's *extra* mapping, if any.

        The base container image is never taken from a pod template; it comes
        from ``kube_image`` (``worker_container_repository:worker_container_tag``)
        or a per-task ``pod_override``. A coordinator may declare its own
        ``worker_container_repository`` and ``worker_container_tag`` in ``extra``
        (e.g. a JRE-bearing image for a Java coordinator); both are required to
        compose an override, otherwise the executor default applies.
        """
        if (repo := extra.get("worker_container_repository")) and (tag := extra.get("worker_container_tag")):
            return f"{repo}:{tag}"
        return None

    def execute_async(
        self,
        key: WorkloadKey,
        command: WorkloadCommand,
        queue: str | None = None,
        executor_config: Any | None = None,
    ) -> None:
        """Execute task asynchronously."""
        if TYPE_CHECKING:
            assert self.task_queue

        if self.log.isEnabledFor(logging.DEBUG):
            self.log.debug("Add task %s with command %s, executor_config %s", key, command, executor_config)
        else:
            self.log.info("Add task %s with command %s", key, command)

        try:
            kube_executor_config = PodGenerator.from_obj(executor_config)
        except Exception:
            self.log.error("Invalid executor_config for %s. Executor_config: %s", key, executor_config)
            self.fail(key=key, info="Invalid executor_config passed")
            return

        if executor_config:
            pod_template_file = executor_config.get("pod_template_file", None)
        else:
            pod_template_file = None

        coordinator_kube_image: str | None = None
        if (coordinator_extra := self._coordinator_extra(queue)) is not None:
            # A coordinator-level pod_template wins (e.g. a JVM image for JavaCoordinator)
            coordinator_pod_template_file = self._coordinator_pod_template_file(coordinator_extra)
            if coordinator_pod_template_file is not None:
                self.log.debug(
                    "Using coordinator-declared pod template %s for task %s in queue %s",
                    coordinator_pod_template_file,
                    key,
                    queue,
                )
                pod_template_file = coordinator_pod_template_file

            # The base image is not carried by a pod template, so a coordinator routes
            # its worker base image separately (e.g. a JRE image for a Java queue).
            if (coordinator_kube_image := self._coordinator_kube_image(coordinator_extra)) is not None:
                self.log.debug(
                    "Using coordinator-declared base image %s for task %s in queue %s",
                    coordinator_kube_image,
                    key,
                    queue,
                )

        if self._is_task_key(key):
            self.event_buffer[key] = (TaskInstanceState.QUEUED, self.scheduler_job_id)
        job = KubernetesJob(key, command, kube_executor_config, pod_template_file, coordinator_kube_image)
        # Requeuing after a pre-execution failure checks the TaskInstance row, which callbacks and
        # connection tests don't have.
        if self._is_task_key(key):
            self.pod_launch_attempts[key] = _PodLaunchAttempt(job=job)
        self.task_queue.put(job)

    # TODO: Remove this once the minimum supported Airflow version is 3.1+ and defer to BaseExecutor.queue_workload.
    if not AIRFLOW_V_3_1_PLUS:

        def queue_workload(self, workload: workloads.All, session: Session | None) -> None:
            from airflow.executors import workloads

            if not isinstance(workload, workloads.ExecuteTask):
                raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")
            self.queued_tasks[workload.ti.key] = workload

    @staticmethod
    def _is_callback_key(key: WorkloadKey) -> bool:
        return AIRFLOW_V_3_3_PLUS and isinstance(key, CallbackKey)

    @staticmethod
    def _is_connection_test_key(key: WorkloadKey) -> bool:
        return AIRFLOW_V_3_3_PLUS and isinstance(key, ConnectionTestKey)

    @classmethod
    def _is_task_key(cls, key: WorkloadKey) -> bool:
        return not (cls._is_callback_key(key) or cls._is_connection_test_key(key))

    def _process_workloads(self, workload_items: Sequence[workloads.All]) -> None:
        for workload in workload_items:
            key: WorkloadKey
            command: WorkloadCommand
            if isinstance(workload, ExecuteTask):
                # TODO: AIP-72 handle populating tokens once https://github.com/apache/airflow/issues/45107 is handled.
                command = [workload]
                key = self.get_task_key(workload.ti) if self.supports_task_instance_uuid else workload.ti.key
                queue = workload.ti.queue
                executor_config = workload.ti.executor_config or {}

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.EXECUTE_TASK][key]
                else:
                    del self.queued_tasks[key]
            elif AIRFLOW_V_3_3_PLUS and isinstance(workload, ExecuteCallback):
                command = [workload]
                key = workload.callback.key
                queue = None
                executor_config = {}

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.EXECUTE_CALLBACK][key]
                else:
                    del self.queued_callbacks[key]
            elif AIRFLOW_V_3_3_PLUS and isinstance(workload, TestConnection):
                command = [workload]
                key = workload.key
                # The queue only selects a coordinator image, and the test needs the Airflow worker image.
                queue = None
                executor_config = {}

                if AIRFLOW_V_3_4_PLUS:
                    del self.executor_queues[WorkloadType.TEST_CONNECTION][key]
                else:
                    del self.queued_connection_tests[key]  # type: ignore[attr-defined]
            else:
                raise RuntimeError(f"{type(self)} cannot handle workloads of type {type(workload)}")

            # Add to running before execute_async: it may fail() the task, which must remove the key again.
            self.running.add(key)
            self.execute_async(key=key, command=command, queue=queue, executor_config=executor_config)

    def _should_create_pod_for_job(self, task: KubernetesJob) -> bool:
        """
        Check whether an executor job still represents the current queued task instance.

        The scheduler creates an ``ExecuteTask`` workload while the task instance is queued, but the
        Kubernetes pod may be created much later, for example after API-server throttling or quota
        failures. In an HA scheduler deployment, the task instance may have been retried, cleared, or
        otherwise replaced before this executor gets another chance to create the pod. Revalidating the
        immutable task instance id and launch ownership here prevents an obsolete workload from creating
        a stale worker pod.
        """
        if self._is_connection_test_key(task.key):
            # ``fail_connection_test`` takes a reaped test out of ``running`` but cannot take its job
            # out of ``task_queue``.
            return task.key in self.running

        if not AIRFLOW_V_3_0_PLUS or not task.command or not isinstance(task.command[0], ExecuteTask):
            return True

        return self._should_create_pod_for_execute_task(task, task.command[0])

    @provide_session
    def _should_create_pod_for_execute_task(
        self,
        task: KubernetesJob,
        workload: ExecuteTask,
        *,
        session: Session = NEW_SESSION,
    ) -> bool:
        """Check that an ``ExecuteTask`` workload still owns the queued task instance row."""
        from airflow.models.taskinstance import TaskInstance

        workload_ti = workload.ti
        try:
            scheduler_job_id = int(self.scheduler_job_id) if self.scheduler_job_id is not None else None
        except ValueError:
            self.log.debug(
                "Skipping stale Kubernetes workload check because scheduler_job_id %r is not numeric",
                self.scheduler_job_id,
            )
            return True

        # Bind the id as the mapped column's own Python type so the predicate stays sargable and
        # uses the primary-key index. The column is a native ``Uuid`` on Airflow 3.2+ but a ``String``
        # on older versions exercised by provider compatibility jobs, and SQLite rejects binding a
        # ``UUID`` object against a string column.
        try:
            ti_id_python_type = TaskInstance.id.type.python_type
        except NotImplementedError:
            ti_id_python_type = str
        ti_id = ti_id_python_type(str(workload_ti.id))

        query = select(
            TaskInstance.id,
            TaskInstance.state,
            TaskInstance.try_number,
            TaskInstance.queued_by_job_id,
        ).where(TaskInstance.id == ti_id)
        if AIRFLOW_V_3_4_PLUS:
            query = query.where(TaskInstance.working_set.is_(True))
        ti = session.execute(query).one_or_none()
        if ti is None:
            self.log.info(
                "Dropping stale Kubernetes workload for %s because task instance id %s no longer exists",
                task.key,
                workload_ti.id,
            )
            return False

        _, state, try_number, queued_by_job_id = ti
        if (
            state == TaskInstanceState.QUEUED
            and try_number == workload_ti.try_number
            and queued_by_job_id == scheduler_job_id
        ):
            return True

        self.log.info(
            "Dropping stale Kubernetes workload for %s because current task instance state does not "
            "match the queued workload. task_instance_id=%s, state=%s, try_number=%s, "
            "queued_by_job_id=%s, workload_try_number=%s, scheduler_job_id=%s",
            task.key,
            workload_ti.id,
            state,
            try_number,
            queued_by_job_id,
            workload_ti.try_number,
            scheduler_job_id,
        )
        return False

    def _discard_stale_pod_creation_task(self, task: KubernetesJob) -> None:
        """Remove executor bookkeeping for a stale job that will not create a pod."""
        self.running.discard(task.key)
        if self.event_buffer.get(task.key) == (TaskInstanceState.QUEUED, self.scheduler_job_id):
            self.event_buffer.pop(task.key, None)

    def sync(self) -> None:
        """Synchronize task state."""
        if TYPE_CHECKING:
            assert self.scheduler_job_id
            assert self.kube_scheduler
            assert self.kube_config
            assert self.result_queue
            assert self.task_queue
            assert self.kube_client

        adoption_interval = conf.getfloat("scheduler", "orphaned_tasks_check_interval", fallback=300.0)
        now = time.monotonic()
        if now - self._last_completed_pod_adoption >= adoption_interval:
            self._last_completed_pod_adoption = now
            self._adopt_completed_pods(self.kube_client)

        if self.running:
            self.log.debug("self.running: %s", self.running)
        if AIRFLOW_V_3_4_PLUS:
            if any(self.executor_queues.values()):
                self.log.debug("self.queued: %s", self.executor_queues)
        elif self.queued_tasks:
            self.log.debug("self.queued: %s", self.queued_tasks)
        self.kube_scheduler.sync()

        last_resource_version: dict[str, str] = defaultdict(lambda: "0")
        with contextlib.suppress(Empty):
            while True:
                results = self.result_queue.get_nowait()
                try:
                    last_resource_version[results.namespace] = results.resource_version
                    self.log.info("Changing state of %s to %s", results, results.state)
                    try:
                        self._change_state(results)
                    except Exception as e:
                        self.log.exception(
                            "Exception: %s when attempting to change state of %s to %s, re-queueing.",
                            e,
                            results,
                            results.state,
                        )
                        self.result_queue.put(results)
                finally:
                    self.result_queue.task_done()

        if self.completed:
            still_pending: dict[tuple[str, str], KubernetesResults] = {}
            for pod_key, result in self.completed.items():
                try:
                    self._change_state(result)
                except Exception:
                    self.log.exception(
                        "Exception when attempting to change state of adopted completed pod %s, will retry.",
                        result,
                    )
                    still_pending[pod_key] = result
            self.completed = still_pending

        from airflow.providers.cncf.kubernetes.executors.kubernetes_executor_utils import ResourceVersion

        resource_instance = ResourceVersion()
        for ns in resource_instance.resource_version:
            resource_instance.resource_version[ns] = (
                last_resource_version[ns] or resource_instance.resource_version[ns]
            )

        if self.create_pods_after and self.create_pods_after > datetime.now():
            self.log.warning("Skipping pod creation due to kubernetes rate limit")
            return

        self.create_pods_after = None

        if self.kube_config.async_pod_creation:
            self._create_pods_concurrently()
        else:
            self._create_pods_sequentially()

    def _create_pods_sequentially(self) -> None:
        """Dequeue a batch and create worker pods one at a time (default behavior)."""
        if TYPE_CHECKING:
            assert self.kube_scheduler
            assert self.task_queue
        created: int = 0
        start: float = time.monotonic()
        with contextlib.suppress(Empty):
            for _ in range(self.kube_config.worker_pods_creation_batch_size):
                task: KubernetesJob = self.task_queue.get_nowait()
                created += 1
                try:
                    if not self._should_create_pod_for_job(task):
                        self._discard_stale_pod_creation_task(task)
                        continue
                    self.kube_scheduler.run_next(task)
                    self.task_publish_retries.pop(task.key, None)
                except (
                    PodReconciliationError,
                    ApiException,
                    PodMutationHookException,
                ) + TRANSIENT_CONNECTION_ERRORS as e:
                    if self._handle_pod_publish_error(task, e):
                        # Rate limited: stop creating further pods this loop.
                        break
                finally:
                    self.task_queue.task_done()
        if created:
            self._record_pod_creation_batch(created, time.monotonic() - start)

    def _create_pods_concurrently(self) -> None:
        """
        Dequeue a batch and create worker pods concurrently via the async client.

        The whole batch is in flight before any response returns, so (unlike the sequential
        path) a mid-batch 429 cannot stop the burst — it is bounded only by
        ``pod_creation_max_concurrency``, and a 429 still suppresses the next loop via
        ``create_pods_after``.
        """
        if TYPE_CHECKING:
            assert self.kube_scheduler
            assert self.task_queue
        jobs: list[KubernetesJob] = []
        with contextlib.suppress(Empty):
            for _ in range(self.kube_config.worker_pods_creation_batch_size):
                task = self.task_queue.get_nowait()
                if not self._should_create_pod_for_job(task):
                    self._discard_stale_pod_creation_task(task)
                    self.task_queue.task_done()
                    continue
                jobs.append(task)
        if not jobs:
            return
        start: float = time.monotonic()
        try:
            results: list[tuple[KubernetesJob, Exception | None]] = self.kube_scheduler.run_next_batch(jobs)
        except Exception:
            # Catastrophic failure (e.g. async client setup): keep queue accounting correct
            # by marking every dequeued task done before surfacing the error.
            for _ in jobs:
                self.task_queue.task_done()
            raise
        self._record_pod_creation_batch(len(jobs), time.monotonic() - start)
        for task, error in results:
            try:
                if error is None:
                    self.task_publish_retries.pop(task.key, None)
                else:
                    self._handle_pod_publish_error(task, error)
            finally:
                self.task_queue.task_done()

    def _record_pod_creation_batch(self, count: int, duration_seconds: float) -> None:
        """Emit per-loop pod-creation batch metrics (duration, size); both paths use the same names."""
        Stats.timing("kubernetes_executor.pod_creation_batch_duration", timedelta(seconds=duration_seconds))
        Stats.gauge("kubernetes_executor.pod_creation_batch_size", count)

    def _handle_pod_publish_error(self, task: KubernetesJob, e: Exception) -> bool:
        """
        Handle a build/create failure for a worker pod; shared by both creation paths.

        The sync and async clients' ApiExceptions expose the same fields, so they are handled
        uniformly. Returns True if pod creation should stop for the rest of this scheduler loop
        (rate limit), else False.
        """
        from kubernetes_asyncio.client.exceptions import ApiException as AsyncApiException

        if TYPE_CHECKING:
            assert self.task_queue
        key = task.key
        if isinstance(e, PodReconciliationError):
            self.log.exception(
                "Pod reconciliation failed, likely due to kubernetes library upgrade. "
                "Try clearing the task to re-run.",
            )
            self.fail(key, e)
            return False
        if isinstance(e, PodMutationHookException):
            self.log.error(
                "Pod Mutation Hook failed for the task %s. Failing task. Details: %s",
                key,
                e.__cause__,
            )
            self.fail(key, e)
            return False
        if isinstance(e, (ApiException, AsyncApiException)):
            body: dict[str, Any]
            try:
                if e.body:
                    body = json.loads(e.body)
                else:
                    # If no body content, use reason as the message
                    body = {"message": e.reason}
            except (json.JSONDecodeError, ValueError, TypeError):
                # If the body is a string (e.g., in a 429 error), it can't be parsed as JSON.
                # Use the body directly as the message instead.
                body = {"message": e.body}

            headers = e.headers or {}
            retries: int = self.task_publish_retries[key]
            # Requeue transient failures (exceeded-quota / stale-version conflicts and the api
            # server's 429 / 5xx) up to task_publish_max_retries; anything else fails immediately.
            can_retry_publish = self.task_publish_max_retries == -1 or retries < self.task_publish_max_retries
            message: str = body.get("message", "")
            # Retry-After (seconds): the apiserver sets it on 429 (APF throttling) and on 503 while
            # shutting down. Ignore a malformed value rather than crashing the scheduler loop.
            retry_after = headers.get("Retry-After")
            try:
                retry_after_seconds: int | None = int(retry_after) if retry_after is not None else None
            except (TypeError, ValueError):
                retry_after_seconds = None
            transient_5xx = (
                HTTPStatus.INTERNAL_SERVER_ERROR,
                HTTPStatus.BAD_GATEWAY,
                HTTPStatus.SERVICE_UNAVAILABLE,
                HTTPStatus.GATEWAY_TIMEOUT,
            )
            if (
                (e.status == HTTPStatus.FORBIDDEN and "exceeded quota" in message)
                or (e.status == HTTPStatus.CONFLICT and "object has been modified" in message)
                or (e.status == HTTPStatus.GONE and "too old resource version" in message)
                or e.status == HTTPStatus.TOO_MANY_REQUESTS
                or e.status in transient_5xx
            ) and can_retry_publish:
                self.log.warning(
                    "[Try %s of %s] Kube ApiException for Task: (%s). Reason: %r. Message: %s",
                    self.task_publish_retries[key] + 1,
                    self.task_publish_max_retries,
                    key,
                    e.reason,
                    message,
                )

                self.task_queue.put(task)
                self.task_publish_retries[key] = retries + 1

                # Pause the loop until Retry-After when the server told us to back off (429, or 503
                # on apiserver shutdown); other transient 5xx retry on the next loop.
                if e.status == HTTPStatus.TOO_MANY_REQUESTS or retry_after_seconds is not None:
                    self.create_pods_after = datetime.now() + timedelta(seconds=retry_after_seconds or 0)
                    self.log.warning(
                        "Backing off pod creation until %s after status %s from k8s api",
                        self.create_pods_after,
                        e.status,
                    )
                    # stop pod creation to stop api requests
                    return True
            else:
                self.log.error("Pod creation failed with reason %r. Failing task", e.reason)
                self.fail(key, e)
                self.task_publish_retries.pop(key, None)
            return False
        if isinstance(e, TRANSIENT_CONNECTION_ERRORS):
            # Connection-level failure talking to the api server (reset / DNS blip / read timeout) —
            # the category generic_api_retry treats as transient. Re-queue rather than fail; the
            # create may not have reached the server, so a later loop retries.
            retries = self.task_publish_retries[key]
            if self.task_publish_max_retries == -1 or retries < self.task_publish_max_retries:
                self.log.warning(
                    "[Try %s of %s] Transient connection error creating pod for Task %s: %r",
                    retries + 1,
                    self.task_publish_max_retries,
                    key,
                    e,
                )
                self.task_queue.put(task)
                self.task_publish_retries[key] = retries + 1
            else:
                self.log.error(
                    "Connection error creating pod, retries exhausted. Failing task %s: %r", key, e
                )
                self.fail(key, e)
                self.task_publish_retries.pop(key, None)
            return False
        # Unknown exception type: fail the task rather than silently dropping it.
        self.fail(key, e)
        return False

    @provide_session
    def _change_state(
        self,
        results: KubernetesResults,
        *,
        session: Session = NEW_SESSION,
    ) -> None:
        """Change state of the task based on KubernetesResults."""
        if TYPE_CHECKING:
            assert self.kube_scheduler

        key = results.key
        state = results.state
        pod_name = results.pod_name
        namespace = results.namespace
        failure_details = results.failure_details
        if (
            self.supports_task_instance_uuid
            and not isinstance(key, TaskInstanceUuid)
            and self._is_task_key(key)
            and state != "completed"
        ):
            self.log.warning("Ignoring pod %s/%s without a task instance UUID", namespace, pod_name)
            return

        termination_reason: str | None = None

        if state == TaskInstanceState.FAILED:
            # Use pre-collected failure details from the watcher to avoid additional API calls
            if failure_details:
                pod_status = failure_details.get("pod_status")
                pod_reason = failure_details.get("pod_reason")
                pod_message = failure_details.get("pod_message")
                container_state = failure_details.get("container_state")
                container_reason = failure_details.get("container_reason")
                container_message = failure_details.get("container_message")
                exit_code = failure_details.get("exit_code")
                container_type = failure_details.get("container_type")
                container_name = failure_details.get("container_name")

                termination_reason = f"Pod failed because of {pod_reason}"

                task_key_str = str(key)
                self.log.warning(
                    "Task %s failed in pod %s/%s. Pod phase: %s, reason: %s, message: %s, "
                    "container_type: %s, container_name: %s, container_state: %s, container_reason: %s, "
                    "container_message: %s, exit_code: %s",
                    task_key_str,
                    namespace,
                    pod_name,
                    pod_status,
                    pod_reason,
                    pod_message,
                    container_type,
                    container_name,
                    container_state,
                    container_reason,
                    container_message,
                    exit_code,
                )
            else:
                task_key_str = str(key)
                self.log.warning(
                    "Task %s failed in pod %s/%s (no details available)", task_key_str, namespace, pod_name
                )

        if state == ADOPTED:
            # When the task pod is adopted by another executor,
            # then remove the task from the current executor running queue.
            self.pod_launch_attempts.pop(key, None)
            try:
                self.running.remove(key)
            except KeyError:
                self.log.debug("TI key not in running: %s", key)
            return

        if state == TaskInstanceState.RUNNING:
            self.event_buffer[key] = state, None
            return

        if self.kube_config.delete_worker_pods:
            if state != TaskInstanceState.FAILED or self.kube_config.delete_worker_pods_on_failure:
                self.kube_scheduler.delete_pod(pod_name=pod_name, namespace=namespace)
                self.log.info(
                    "Deleted pod associated with the TI %s. Pod name: %s. Namespace: %s",
                    key,
                    pod_name,
                    namespace,
                )
        else:
            self.kube_scheduler.patch_pod_executor_done(pod_name=pod_name, namespace=namespace)
            self.log.info("Patched pod %s in namespace %s to mark it as done", key, namespace)

        # Only pods this executor launched and is still tracking can be requeued; checking the
        # in-memory attempt first avoids a metadata-db lookup for adopted or already-finalized pods.
        attempt = self.pod_launch_attempts.get(key)
        if (
            attempt is not None
            and state == TaskInstanceState.FAILED
            and self.pod_launch_failure_max_retries != 0
            and self._is_pre_execution_failure(
                state,
                self._get_task_instance_state(key, session=session),
                failure_details,
                self.pod_launch_failure_excluded_container_reasons,
            )
        ):
            if attempt.requeued_for_pod == pod_name:
                # Kubernetes can emit several Failed events for one pod; we already requeued
                # for this one, so ignore the duplicates instead of requeuing again.
                self.log.debug(
                    "Ignoring duplicate pre-execution failure for already-requeued pod %s/%s",
                    namespace,
                    pod_name,
                )
                return
            if (
                self.pod_launch_failure_max_retries == -1
                or attempt.attempts < self.pod_launch_failure_max_retries
            ):
                attempt.attempts += 1
                attempt.requeued_for_pod = pod_name
                self.log.warning(
                    "[Try %s of %s] Pod %s/%s for task %s failed before the task process started "
                    "(container_reason: %s). Requeuing without consuming a task retry.",
                    attempt.attempts,
                    self.pod_launch_failure_max_retries,
                    namespace,
                    pod_name,
                    key,
                    failure_details.get("container_reason") if failure_details else None,
                )
                # Leave the key in self.running and do not write to event_buffer: the scheduler
                # never observes this failure, so no task-level retry is consumed.
                if TYPE_CHECKING:
                    assert self.task_queue
                self.task_queue.put(attempt.job)
                return

        self.pod_launch_attempts.pop(key, None)

        try:
            self.running.remove(key)
        except KeyError:
            self.log.debug("TI key not in running, not adding to event_buffer: %s", key)
            return

        # If we don't have a TI state, look it up from the db. event_buffer expects the TI state
        if state is None:
            if self._is_callback_key(key):
                # Callbacks don't have a TaskInstance row. The scheduler only applies this result to a
                # callback still QUEUED or RUNNING, so a state the supervisor already reported wins.
                state = CallbackState.SUCCESS
            elif self._is_connection_test_key(key):
                # The supervisor reports the result of the test itself; the scheduler only drains this.
                state = ConnectionTestState.SUCCESS
            else:
                state = self._get_task_instance_state(key, session=session)

        self.event_buffer[key] = state, termination_reason

    def _get_task_instance_state(self, key: WorkloadKey, *, session: Session) -> TaskInstanceState | None:
        """Look up the current task instance state from the metadata database."""
        from airflow.models.taskinstance import TaskInstance

        filter_for_tis = (
            TaskInstance.id == key.id
            if self.supports_task_instance_uuid and isinstance(key, TaskInstanceUuid)
            else TaskInstance.filter_for_tis([cast("TaskInstanceKey", key)])
        )
        if filter_for_tis is None:
            return None
        query = select(TaskInstance.state).where(filter_for_tis)
        if AIRFLOW_V_3_4_PLUS:
            query = query.where(TaskInstance.working_set.is_(True))
        db_state = session.scalar(query)
        return TaskInstanceState(db_state) if db_state else None

    @staticmethod
    def _is_pre_execution_failure(
        state: TaskInstanceState | str | None,
        ti_state: TaskInstanceState | None,
        failure_details: FailureDetails | None,
        excluded_container_reasons: frozenset[str],
    ) -> bool:
        """
        Return ``True`` if a failed pod's task process never started running.

        Both conditions are required:

        - ``state`` is ``FAILED``: the pod actually terminated.
        - ``ti_state`` is ``QUEUED``: the task instance never transitioned to ``running``, so no
          task code ran. This is the authoritative signal and holds regardless of the specific
          container failure reason (node drain, autoscaler scale-down, transient image pull
          error, deferrable resume pod killed before ``execute_complete`` started, etc.).

        Pods whose ``container_reason`` is in ``excluded_container_reasons`` are not treated as
        pre-execution failures. The default exclusion of ``Error`` covers a container that
        started executing but whose worker process exited before writing ``running`` to the
        database, which is most likely an Airflow-specific startup error.
        """
        if state != TaskInstanceState.FAILED or ti_state != TaskInstanceState.QUEUED:
            return False
        if failure_details:
            container_reason = failure_details.get("container_reason")
            if container_reason and container_reason in excluded_container_reasons:
                return False
        return True

    def _get_pod_namespace(self, ti: TaskInstance):
        pod_override = (ti.executor_config or {}).get("pod_override")
        namespace = None
        with suppress(Exception):
            if pod_override is not None:
                namespace = pod_override.metadata.namespace
        return namespace or self.conf.get("kubernetes_executor", "namespace")

    def get_task_log(self, ti: TaskInstance, try_number: int) -> tuple[list[str], list[str]]:
        messages: list[str] = []
        log: list[str] = []
        try:
            messages, log_streams = self.get_streaming_task_log(ti, try_number)
            log = ["\n".join(stream) for stream in log_streams]
        except Exception as e:
            messages.append(f"Reading from k8s pod logs failed: {e}")
        return messages, log or [""]

    @staticmethod
    def _create_log_stream(logs: Iterable[bytes]) -> RawLogStream:
        for line in logs:
            yield remove_escape_codes(line.decode())

    def get_streaming_task_log(self, ti: TaskInstance, try_number: int) -> StreamingLogResponse:
        messages: list[str] = []
        log_streams: list[RawLogStream] = []

        try:
            from airflow.providers.cncf.kubernetes.kube_client import _get_executor_kube_client
            from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator

            client = _get_executor_kube_client(
                team_name=self.team_name, executor_client_factory=self.client_factory
            )

            hostname_desc = f" {ti.hostname}" if ti.hostname else ""
            messages.append(f"Attempting to fetch logs from pod{hostname_desc} through kube API")
            selector = PodGenerator.build_selector_for_k8s_executor_pod(
                dag_id=ti.dag_id,
                task_id=ti.task_id,
                try_number=try_number,
                map_index=ti.map_index,
                run_id=ti.run_id,
                airflow_worker=ti.queued_by_job_id,
            )
            if self.supports_task_instance_uuid:
                selector += f",{TASK_INSTANCE_ID_LABEL}={ti.id}"
            namespace = self._get_pod_namespace(ti)
            pod_list = client.list_namespaced_pod(
                namespace=namespace,
                label_selector=selector,
            ).items
            if not pod_list:
                raise RuntimeError(f"Cannot find pod for ti {ti}")
            if len(pod_list) > 1:
                raise RuntimeError(f"Found multiple pods for ti {ti}: {pod_list}")
            pod_metadata = cast("k8s.V1ObjectMeta", pod_list[0].metadata)
            res = client.read_namespaced_pod_log(
                name=cast("str", pod_metadata.name),
                namespace=namespace,
                container="base",
                follow=False,
                tail_lines=self.RUNNING_POD_LOG_LINES,
                _preload_content=False,
            )

            log_iter = iter(cast("HTTPResponse", res))
            first_line = next(log_iter, None)
            if first_line is not None:
                log_streams.append(self._create_log_stream(chain([first_line], log_iter)))
                messages.append("Found logs through kube API")
        except Exception as e:
            messages.append(f"Reading from k8s pod logs failed: {e}")

        return messages, log_streams

    def try_adopt_task_instances(self, tis: Sequence[TaskInstance]) -> Sequence[TaskInstance]:
        with Stats.timer(
            "kubernetes_executor.adopt_task_instances.duration",
            tags=prune_dict({"team_name": self.team_name}),
        ):
            # Always flush TIs without queued_by_job_id
            tis_to_flush = [ti for ti in tis if not ti.queued_by_job_id]
            scheduler_job_ids = {ti.queued_by_job_id for ti in tis}
            tis_to_flush_by_key = {ti.key: ti for ti in tis if ti.queued_by_job_id}
            kube_client = cast("client.CoreV1Api", self.kube_client)
            for scheduler_job_id in scheduler_job_ids:
                scheduler_job_id_safe_label = self._make_safe_label_value(str(scheduler_job_id))
                # We will look for any pods owned by the no-longer-running scheduler,
                # but will exclude only successful pods, as those TIs will have a terminal state
                # and not be up for adoption!
                # Those workers that failed, however, are okay to adopt here as their TI will
                # still be in queued.
                query_kwargs = {
                    "field_selector": "status.phase!=Succeeded",
                    "label_selector": (
                        "kubernetes_executor=True,"
                        f"airflow-worker={scheduler_job_id_safe_label},{POD_EXECUTOR_DONE_KEY}!=True"
                    ),
                }
                pod_list = self._list_pods(query_kwargs)
                for pod in pod_list:
                    self.adopt_launched_task(kube_client, pod, tis_to_flush_by_key)
            self._adopt_completed_pods(kube_client)
            if self.kube_config.delete_zombie_kpo_pods:
                self._cleanup_zombie_kpo_pods(kube_client)

            # as this method can be retried within a short time frame
            # (wrapped in a run_with_db_retries of scheduler_job_runner,
            # and get retried due to an OperationalError, for example),
            # there is a chance that in second attempt, adopt_launched_task will not be called even once
            # as all pods are already adopted in the first attempt.
            # and tis_to_flush_by_key will contain TIs that are already adopted.
            # therefore, we need to check if the TIs are already adopted by the first attempt and remove them.
            def _iter_tis_to_flush():
                for key, ti in tis_to_flush_by_key.items():
                    if (self.get_task_key(ti) if self.supports_task_instance_uuid else key) in self.running:
                        self.log.info("%s is already adopted, no need to flush.", ti)
                    else:
                        yield ti

            tis_to_flush.extend(_iter_tis_to_flush())
            return tis_to_flush

    def fail_connection_test(self, key) -> None:
        dispatched = key in self.running
        super().fail_connection_test(key)
        self.task_publish_retries.pop(key, None)
        if not dispatched:
            # Another scheduler may be tracking this test, and its watcher does not report a Pending
            # pod that is deleted, so that scheduler would keep the test in ``running``.
            return
        if TYPE_CHECKING:
            assert self.kube_scheduler
        # A pod that is already created would otherwise run a test the scheduler has failed, or
        # wait in Pending with nothing left to time it out.
        try:
            for pod in self._list_pods({"label_selector": f"{CONNECTION_TEST_POD_ANNOTATION_KEY}={key}"}):
                self.kube_scheduler.delete_pod(pod_name=pod.metadata.name, namespace=pod.metadata.namespace)
        except (ApiException,) + TRANSIENT_CONNECTION_ERRORS as e:
            self.log.warning("Failed to delete the pod of reaped connection test %s. Reason: %s", key, e)

    def revoke_task(self, *, ti: TaskInstance):
        """
        Revoke task that may be running.

        :param ti: task instance to revoke
        """
        if TYPE_CHECKING:
            assert self.kube_client
            assert self.kube_scheduler

        key = self.get_task_key(ti) if self.supports_task_instance_uuid else ti.key
        self.running.discard(key)
        self.pod_launch_attempts.pop(key, None)
        self.task_publish_retries.pop(key, None)
        if AIRFLOW_V_3_4_PLUS:
            self.executor_queues[WorkloadType.EXECUTE_TASK].pop(key, None)
        else:
            self.queued_tasks.pop(key, None)
        if self.supports_task_instance_uuid:
            selector = PodGenerator.build_selector_for_k8s_executor_pod(
                dag_id=ti.dag_id,
                task_id=ti.task_id,
                run_id=ti.run_id,
                try_number=ti.try_number,
                map_index=ti.map_index,
                include_version=False,
            )
            for pod in self._list_pods({"label_selector": selector}):
                try:
                    task_id = self._task_instance_id_from_pod(pod, self.kube_client)
                except ApiException as error:
                    self.log.info(
                        "Failed to read pod %s for revocation. Reason: %s", pod.metadata.name, error
                    )
                    continue
                if task_id != ti.id:
                    continue
                self.kube_scheduler.patch_pod_revoked(
                    pod_name=pod.metadata.name, namespace=pod.metadata.namespace
                )
                self.kube_scheduler.delete_pod(pod_name=pod.metadata.name, namespace=pod.metadata.namespace)
            return
        pod_combined_search_str_to_pod_map = self.get_pod_combined_search_str_to_pod_map()
        # Build the pod selector
        base_label_selector = f"dag_id={ti.dag_id},task_id={ti.task_id}"
        if ti.map_index >= 0:
            # Old tasks _couldn't_ be mapped, so we don't have to worry about compat
            base_label_selector += f",map_index={ti.map_index}"

        search_str = f"{base_label_selector},run_id={ti.run_id}"
        pod = pod_combined_search_str_to_pod_map.get(search_str, None)
        if not pod:
            self.log.warning("Cannot find pod for ti %s", ti)
            return

        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        pod_name, namespace = cast("str", metadata.name), cast("str", metadata.namespace)
        self.kube_scheduler.patch_pod_revoked(pod_name=pod_name, namespace=namespace)
        self.kube_scheduler.delete_pod(pod_name=pod_name, namespace=namespace)

    def adopt_launched_task(
        self,
        kube_client: client.CoreV1Api,
        pod: k8s.V1Pod,
        tis_to_flush_by_key: dict[TaskInstanceKey, TaskInstance],
    ) -> None:
        """
        Patch existing pod so that the current KubernetesJobWatcher can monitor it via label selectors.

        :param kube_client: kubernetes client for speaking to kube API
        :param pod: V1Pod spec that we will patch with new label
        :param tis_to_flush_by_key: TIs that will be flushed if they aren't adopted
        """
        if TYPE_CHECKING:
            assert self.scheduler_job_id

        pod_metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        pod_name, namespace = cast("str", pod_metadata.name), cast("str", pod_metadata.namespace)
        if get_callback_id(pod_metadata.annotations):
            # Callbacks are not adopted, matching the other executors that run them.
            self.log.debug("Not adopting callback pod %s", pod_name)
            return
        if get_connection_test_id(pod_metadata.annotations):
            self.log.debug("Not adopting connection-test pod %s", pod_name)
            return
        self.log.info("attempting to adopt pod %s", pod_name)
        ti_key = annotations_to_key(cast("dict[str, str]", pod_metadata.annotations))
        if ti_key not in tis_to_flush_by_key:
            self.log.error("attempting to adopt taskinstance which was not specified by database: %s", ti_key)
            return

        key: TaskInstanceUuid | TaskInstanceKey = ti_key
        metadata = {"labels": {"airflow-worker": self._make_safe_label_value(self.scheduler_job_id)}}
        try:
            if self.supports_task_instance_uuid:
                task_id = self._task_instance_id_from_pod(pod, kube_client)
                if task_id is None or task_id != tis_to_flush_by_key[ti_key].id:
                    self.log.warning("Cannot adopt pod %s without a matching task instance UUID", pod_name)
                    return
                key = self.get_task_key(tis_to_flush_by_key[ti_key])
                metadata["annotations"] = {TASK_INSTANCE_ID_ANNOTATION: str(key)}
            kube_client.patch_namespaced_pod(
                name=pod_name,
                namespace=namespace,
                body={"metadata": metadata},
            )
        except ApiException as e:
            self.log.info("Failed to adopt pod %s. Reason: %s", pod_name, e)
            return

        del tis_to_flush_by_key[ti_key]
        self.running.add(key)

    def _alive_other_scheduler_job_ids(self) -> set[int]:
        """
        Return job IDs of every SchedulerJob that is currently alive — excluding self.

        "Alive" means ``Job.state == RUNNING`` AND its ``latest_heartbeat`` is
        within ``[scheduler] scheduler_health_check_threshold``.

        Used by ``_adopt_completed_pods`` to scope cross-scheduler pod
        adoption to pods owned by no-longer-alive schedulers (#66396).
        With a single scheduler the returned set is always empty — the
        original "exclude self only" behavior is preserved. With multiple
        schedulers each one only adopts pods whose owning scheduler is gone,
        eliminating the relabel-thrash that PR #61839 introduced.

        Returns an empty set on any DB error so the caller falls back to
        the pre-#61839 "exclude self only" selector — a transient DB issue
        must not break completed-pod cleanup.
        """
        if TYPE_CHECKING:
            assert self.scheduler_job_id

        try:
            self_id = int(self.scheduler_job_id)
        except (TypeError, ValueError):
            # Tests sometimes set scheduler_job_id to a non-numeric string.
            # In production it's always Job.id (int), but be defensive.
            return set()

        try:
            from datetime import timedelta

            from sqlalchemy import select

            from airflow.jobs.job import Job
            from airflow.providers.common.compat.sdk import timezone
            from airflow.utils.session import create_session
            from airflow.utils.state import JobState

            timeout = conf.getint("scheduler", "scheduler_health_check_threshold")
            cutoff = timezone.utcnow() - timedelta(seconds=timeout)
            # Must be an *independent* (non-scoped) session. try_adopt_task_instances runs
            # inside the scheduler's own transaction (adopt_or_reset_orphaned_tasks); a scoped
            # session here would resolve to that same thread-local session, and the context
            # manager's commit()/close() on exit would commit the scheduler's in-flight work
            # early (releasing its FOR UPDATE SKIP LOCKED row locks) and detach the orphaned
            # TaskInstances it still holds, crashing the reset path (#67813).
            with create_session(scoped=False) as session:
                # Iterate the scalar cursor straight into the set so we never
                # materialize an intermediate list — keeps the memory
                # footprint flat regardless of how many sibling schedulers
                # are alive
                return {
                    jid
                    for jid in session.scalars(
                        select(Job.id).where(
                            Job.job_type == "SchedulerJob",
                            Job.state == JobState.RUNNING,
                            Job.latest_heartbeat >= cutoff,
                            Job.id != self_id,
                        )
                    )
                }
        except Exception as exc:
            self.log.warning(
                "Could not query alive SchedulerJobs for completed-pod adoption "
                "scoping: %s. Falling back to exclude-self-only.",
                exc,
            )
            return set()

    def _adopt_completed_pods(self, kube_client: client.CoreV1Api) -> None:
        """
        Patch completed pods owned by no-longer-alive schedulers so this scheduler's watcher can delete them.

        Originally this method patched every Succeeded pod that did not carry
        THIS scheduler's ``airflow-worker`` label. With multi-scheduler
        deployments that caused thrashing — every scheduler relabeled every
        other scheduler's completed pods on each interval tick, fighting over
        ownership and burning kube-API and watcher cycles (see #66396).

        The fix scopes the selector to also exclude pods owned by every
        currently-alive sibling scheduler. With one scheduler, behavior is
        unchanged (no siblings → original "exclude self only" selector). With
        multiple schedulers, each one only adopts pods whose owning scheduler
        is gone — preserving the original goal of #61839 (cleanup after a
        scheduler restart) without the multi-scheduler regression.

        :param kube_client: kubernetes client for speaking to kube API
        """
        if TYPE_CHECKING:
            assert self.scheduler_job_id

        self_label = self._make_safe_label_value(self.scheduler_job_id)
        excluded_labels = sorted(
            {
                self_label,
                *(self._make_safe_label_value(str(jid)) for jid in self._alive_other_scheduler_job_ids()),
            }
        )

        if len(excluded_labels) == 1:
            # Equality-based selector — preserves the pre-fix label_selector
            # exactly when no sibling scheduler is alive, so single-scheduler
            # deployments see no behavior change.
            worker_filter = f"airflow-worker!={excluded_labels[0]}"
        else:
            # Set-based requirement: K8s parses `notin (a,b,c)` as "label
            # value is none of these". Mixed with the surrounding
            # equality-based requirements via comma separator.
            worker_filter = f"airflow-worker notin ({','.join(excluded_labels)})"

        query_kwargs = {
            "field_selector": "status.phase=Succeeded",
            "label_selector": (f"kubernetes_executor=True,{worker_filter},{POD_EXECUTOR_DONE_KEY}!=True"),
        }
        pod_list = self._list_pods(query_kwargs)
        for pod in pod_list:
            self.log.info("Attempting to adopt pod %s", pod.metadata.name)
            try:
                kube_client.patch_namespaced_pod(
                    name=pod.metadata.name,
                    namespace=pod.metadata.namespace,
                    body={"metadata": {"labels": {"airflow-worker": self_label}}},
                )
            except ApiException as e:
                self.log.info("Failed to adopt pod %s. Reason: %s", pod.metadata.name, e)
                continue

            ti_id: WorkloadKey
            state: WorkloadState | str = "completed"
            if callback_id := get_callback_id(pod.metadata.annotations):
                ti_id = CallbackKey(id=callback_id)
                # Before the callback supervisor reports its own state, this event is the only record
                # that the callback finished. The scheduler ignores it for a callback already terminal.
                state = CallbackState.SUCCESS
                self.running.add(ti_id)
            elif connection_test_id := get_connection_test_id(pod.metadata.annotations):
                # Only cleaned up: the supervisor in the pod has already reported the result.
                ti_id = ConnectionTestKey(id=connection_test_id)
            else:
                task_id = task_instance_id_from_pod(pod) if self.supports_task_instance_uuid else None
                ti_id = TaskInstanceUuid(task_id) if task_id else annotations_to_key(pod.metadata.annotations)
            pod_name = pod.metadata.name
            namespace = pod.metadata.namespace
            self.completed[(namespace, pod_name)] = KubernetesResults(
                key=ti_id,
                state=state,
                pod_name=pod_name,
                namespace=namespace,
                resource_version=pod.metadata.resource_version,
                failure_details=None,
            )

    def _active_ti_try_numbers(self) -> dict[tuple[str, str, str, str | None], int] | None:
        """
        Return a mapping of normalized active (non-terminal) TI keys to their highest ``try_number``.

        Keys match the normalized pod labels written by ``KubernetesPodOperator._get_ti_pod_labels``:
        ``(dag_id, task_id, run_id, map_index)``, where ``map_index`` is ``None`` for unmapped tasks.

        Uses an independent (non-scoped) DB session so it never commits or detaches rows held by the
        scheduler's in-flight ``adopt_or_reset_orphaned_tasks`` transaction (see #67813). Returns
        ``None`` on any DB error so callers skip pod deletion rather than risking false positives.
        """
        try:
            from sqlalchemy import or_, select

            from airflow.models.taskinstance import TaskInstance
            from airflow.utils.session import create_session
            from airflow.utils.state import State

            active_tis: dict[tuple[str, str, str, str | None], int] = {}
            with create_session(scoped=False) as session:
                rows = session.execute(
                    select(
                        TaskInstance.dag_id,
                        TaskInstance.task_id,
                        TaskInstance.run_id,
                        TaskInstance.map_index,
                        TaskInstance.try_number,
                    ).where(
                        or_(
                            TaskInstance.state.is_(None),
                            TaskInstance.state.notin_(State.finished),
                        )
                    )
                )
                for dag_id, task_id, run_id, map_index, try_number in rows:
                    norm_map_index = (
                        self._make_safe_label_value(str(map_index))
                        if map_index is not None and map_index >= 0
                        else None
                    )
                    key = (
                        self._make_safe_label_value(str(dag_id)),
                        self._make_safe_label_value(str(task_id)),
                        self._make_safe_label_value(str(run_id)),
                        norm_map_index,
                    )
                    current_try = try_number or 0
                    if current_try > active_tis.get(key, -1):
                        active_tis[key] = current_try
            return active_tis
        except Exception as exc:
            self.log.warning(
                "Could not query active TaskInstances for zombie KPO pod cleanup: %s. "
                "Skipping cleanup for this cycle.",
                exc,
            )
            return None

    def _cleanup_zombie_kpo_pods(self, kube_client: client.CoreV1Api) -> None:
        """
        Force-delete running ``KubernetesPodOperator`` pods left behind after their TI finished.

        A running KPO pod (labeled ``kubernetes_pod_operator=True`` and not ``already_checked=True``)
        is treated as a zombie if:
          1. No active (non-terminal) ``TaskInstance`` matches its normalized
             ``(dag_id, task_id, run_id, map_index)`` labels, or
          2. Its ``try_number`` label is strictly less than the matching active TI's ``try_number``.

        :param kube_client: kubernetes client for speaking to kube API
        """
        query_kwargs = {
            "field_selector": "status.phase=Running",
            "label_selector": "kubernetes_pod_operator=True,already_checked!=True",
        }
        pod_list = self._list_pods(query_kwargs)
        if not pod_list:
            return

        active_ti_try_numbers = self._active_ti_try_numbers()
        if active_ti_try_numbers is None:
            return

        from kubernetes.client import V1DeleteOptions

        delete_options = V1DeleteOptions(grace_period_seconds=0)
        for pod in pod_list:
            metadata = pod.metadata
            if not metadata or not metadata.labels:
                continue
            labels = metadata.labels
            dag_id = labels.get("dag_id")
            task_id = labels.get("task_id")
            run_id = labels.get("run_id")
            if not dag_id or not task_id or not run_id:
                continue

            map_index = labels.get("map_index")
            pod_key = (dag_id, task_id, run_id, map_index)

            raw_try_number = labels.get("try_number")
            pod_try_number: int | None = None
            if raw_try_number is not None:
                try:
                    pod_try_number = int(raw_try_number)
                except ValueError:
                    pod_try_number = None

            active_try_number = active_ti_try_numbers.get(pod_key)
            is_zombie = active_try_number is None or (
                pod_try_number is not None and pod_try_number < active_try_number
            )
            if not is_zombie:
                continue

            pod_name = metadata.name
            pod_namespace = metadata.namespace
            self.log.warning(
                "Deleting zombie KubernetesPodOperator pod %s/%s (labels: dag_id=%s, task_id=%s, "
                "run_id=%s, map_index=%s, try_number=%s; active_try_number=%s)",
                pod_namespace,
                pod_name,
                dag_id,
                task_id,
                run_id,
                map_index,
                pod_try_number,
                active_try_number,
            )
            try:
                kube_client.delete_namespaced_pod(
                    name=pod_name,
                    namespace=pod_namespace,
                    body=delete_options,
                )
            except ApiException as e:
                if e.status != HTTPStatus.NOT_FOUND:
                    self.log.warning(
                        "Failed to delete zombie KPO pod %s/%s. Reason: %s",
                        pod_namespace,
                        pod_name,
                        e,
                    )

    def _flush_task_queue(self) -> None:
        if TYPE_CHECKING:
            assert self.task_queue

        self.log.debug("Executor shutting down, task_queue approximate size=%d", self.task_queue.qsize())
        with contextlib.suppress(Empty):
            while True:
                task = self.task_queue.get_nowait()
                # This is a new task to run thus ok to ignore.
                self.log.warning("Executor shutting down, will NOT run task=%s", task)
                self.task_queue.task_done()

    def _flush_result_queue(self) -> None:
        if TYPE_CHECKING:
            assert self.result_queue

        self.log.debug("Executor shutting down, result_queue approximate size=%d", self.result_queue.qsize())
        with contextlib.suppress(Empty):
            while True:
                results = self.result_queue.get_nowait()
                self.log.warning("Executor shutting down, flushing results=%s", results)
                try:
                    self.log.info(
                        "Changing state of %s to %s : resource_version=%s",
                        results,
                        results.state,
                        results.resource_version,
                    )
                    try:
                        self._change_state(results)
                    except Exception as e:
                        self.log.exception(
                            "Ignoring exception: %s when attempting to change state of %s to %s.",
                            e,
                            results,
                            results.state,
                        )
                finally:
                    self.result_queue.task_done()

    def end(self) -> None:
        """Shut down the executor."""
        if self._manager is None:
            # start() was never called (e.g. the executor was only constructed to read task
            # logs), so there is no Manager process or queues to shut down.
            return
        if TYPE_CHECKING:
            assert self.task_queue
            assert self.result_queue
            assert self.kube_scheduler
            assert self._manager

        self.log.info("Shutting down Kubernetes executor")
        try:
            self.log.debug("Flushing task_queue...")
            self._flush_task_queue()
            self.log.debug("Flushing result_queue...")
            self._flush_result_queue()
            # Both queues should be empty...
            self.task_queue.join()
            self.result_queue.join()
        except ConnectionResetError:
            self.log.exception("Connection Reset error while flushing task_queue and result_queue.")
        except Exception:
            self.log.exception("Unknown error while flushing task queue and result queue.")
        if self.kube_scheduler:
            try:
                self.kube_scheduler.terminate()
            except Exception:
                self.log.exception("Unknown error while flushing task queue and result queue.")
        self._manager.shutdown()
        # Return to the unstarted state so a second end() is a no-op (the guard above) and the
        # Manager/queues are recreated cleanly if start() is ever called again.
        self._manager = None
        self.task_queue = None
        self.result_queue = None

    def terminate(self):
        """Terminate the executor is not doing anything."""

    @staticmethod
    def get_cli_commands() -> list[GroupCommand]:
        from airflow.providers.cncf.kubernetes.cli.definition import get_kubernetes_cli_commands

        return get_kubernetes_cli_commands()
