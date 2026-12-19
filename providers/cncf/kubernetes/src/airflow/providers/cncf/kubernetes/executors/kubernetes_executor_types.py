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
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, TypeAlias, TypedDict
from uuid import UUID

from airflow.providers.cncf.kubernetes.version_compat import AIRFLOW_V_3_3_PLUS

if TYPE_CHECKING:
    from collections.abc import Sequence

    from kubernetes.client import models as k8s

    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.utils.state import TaskInstanceState

    if AIRFLOW_V_3_3_PLUS:
        from airflow.executors.workloads import ExecuteCallback, ExecuteTask, TestConnection
        from airflow.executors.workloads.types import (
            WorkloadKey as _WorkloadKey,
            WorkloadState as _WorkloadState,
        )

        WorkloadKey: TypeAlias = _WorkloadKey
        WorkloadState: TypeAlias = _WorkloadState
        WorkloadCommand: TypeAlias = (
            Sequence[str] | Sequence[ExecuteTask] | Sequence[ExecuteCallback] | Sequence[TestConnection]
        )
    else:
        WorkloadKey: TypeAlias = TaskInstanceKey  # type: ignore[no-redef, misc]
        WorkloadState: TypeAlias = TaskInstanceState  # type: ignore[no-redef, misc]
        WorkloadCommand: TypeAlias = Sequence[str]  # type: ignore[no-redef, misc]


ADOPTED = "adopted"


class FailureDetails(TypedDict, total=False):
    """Detailed information about pod/container failure."""

    pod_status: str | None
    pod_reason: str | None
    pod_message: str | None
    container_state: str | None
    container_reason: str | None
    container_message: str | None
    exit_code: int | None
    container_type: Literal["init", "main"] | None
    container_name: str | None


class KubernetesResults(NamedTuple):
    """Results from Kubernetes workload execution."""

    key: WorkloadKey
    state: WorkloadState | str | None
    pod_name: str
    namespace: str
    resource_version: str
    failure_details: FailureDetails | None
    # The pod already had ``metadata.deletionTimestamp`` set when the watcher saw it.
    deletion_requested: bool = False


class KubernetesWatch(NamedTuple):
    """Watch event data from Kubernetes pods."""

    pod_name: str
    namespace: str
    state: WorkloadState | str | None
    annotations: dict[str, str]
    resource_version: str
    failure_details: FailureDetails | None
    # The pod already had ``metadata.deletionTimestamp`` set when the watcher saw it.
    deletion_requested: bool = False


# TODO: Remove after Airflow 2 support is removed
CommandType = "Sequence[str]"


class KubernetesJob(NamedTuple):
    """Job definition for Kubernetes execution."""

    key: WorkloadKey
    command: WorkloadCommand
    kube_executor_config: Any
    pod_template_file: str | None
    kube_image: str | None = None


ALL_NAMESPACES = "ALL_NAMESPACES"
POD_EXECUTOR_DONE_KEY = "airflow_executor_done"

POD_REVOKED_KEY = "airflow_pod_revoked"
"""Label to indicate pod revoked by executor.

When executor the executor revokes a task, the pod deletion is the result of
the revocation.  So we don't want it to process that as an external deletion.
So we want events on a revoked pod to be ignored.

:meta private:
"""

# Label key naming the workload a pod runs when it is not a task instance: a callback or a connection test.
CALLBACK_WORKLOAD_TYPE_KEY = "airflow-workload-type"

# Key of the pod annotation that holds the callback ID; the watcher rebuilds the ``CallbackKey`` from this.
CALLBACK_POD_ANNOTATION_KEY = "callback_id"

# Key of the pod annotation and label that hold the connection-test ID.  The watcher rebuilds the
# ``ConnectionTestKey`` from the annotation; the executor finds the pod of a reaped test by the label.
CONNECTION_TEST_POD_ANNOTATION_KEY = "connection_test_id"

TASK_INSTANCE_ID_ANNOTATION = "task_instance_id"
TASK_INSTANCE_ID_LABEL = "ti_id"


def get_callback_id(annotations: dict[str, str] | None) -> str | None:
    """
    Return the callback ID of a callback pod, or ``None`` for any other pod.

    Always ``None`` before Airflow 3.3, where callback workloads do not exist, so that an annotation of the
    same name on a task pod is not mistaken for one.  Pods from ``_list_pods`` carry a ``ResourceField``, not
    a dict, as annotations, so this reads them with ``.get()``.
    """
    return (annotations or {}).get(CALLBACK_POD_ANNOTATION_KEY) if AIRFLOW_V_3_3_PLUS else None


def get_connection_test_id(annotations: dict[str, str] | None) -> str | None:
    """
    Return the connection-test ID of a connection-test pod, or ``None`` for any other pod.

    Always ``None`` before Airflow 3.3, for the same reason as :func:`get_callback_id`.
    """
    return (annotations or {}).get(CONNECTION_TEST_POD_ANNOTATION_KEY) if AIRFLOW_V_3_3_PLUS else None


def task_instance_id_from_pod(pod: k8s.V1Pod) -> UUID | None:
    """
    Read immutable identity from an annotation or a pre-upgrade workload command.

    Pod templates can split the workload invocation between ``command`` and ``args``.
    An invalid annotation is authoritative; falling back could attach a stale pod to another attempt.
    """
    annotations = pod.metadata.annotations if pod.metadata else None
    task_id = (annotations or {}).get(TASK_INSTANCE_ID_ANNOTATION)
    if task_id is not None:
        try:
            return UUID(task_id)
        except ValueError:
            return None
    if pod.spec is None:
        return None
    for container in pod.spec.containers:
        args = [*(container.command or []), *(container.args or [])]
        if "airflow.sdk.execution_time.execute_workload" not in args or "--json-string" not in args:
            continue
        try:
            payload = json.loads(args[args.index("--json-string") + 1])
            return UUID(payload["ti"]["id"])
        except (IndexError, KeyError, TypeError, ValueError):
            return None
    return None
