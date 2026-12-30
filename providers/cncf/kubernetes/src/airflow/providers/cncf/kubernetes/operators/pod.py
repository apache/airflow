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
"""Executes task in a Kubernetes POD."""

from __future__ import annotations

import asyncio
import datetime
import inspect
import json
import logging
import math
import os
import re
import shlex
import string
import time
import warnings
from collections.abc import Callable, Container, Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, suppress
from enum import Enum
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import kubernetes
import pendulum
import tenacity
from kubernetes.client import CoreV1Api, V1Pod, models as k8s
from kubernetes.client.exceptions import ApiException
from kubernetes.stream import stream
from urllib3.exceptions import HTTPError

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.cncf.kubernetes import pod_generator
from airflow.providers.cncf.kubernetes.backcompat.backwards_compat_converters import (
    convert_affinity,
    convert_configmap,
    convert_env_vars,
    convert_env_vars_or_raise_error,
    convert_image_pull_secrets,
    convert_pod_runtime_info_env,
    convert_port,
    convert_toleration,
    convert_volume,
    convert_volume_mount,
)
from airflow.providers.cncf.kubernetes.callbacks import ExecutionMode, KubernetesPodOperatorCallback
from airflow.providers.cncf.kubernetes.hooks.kubernetes import KubernetesHook
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import (
    POD_NAME_MAX_LENGTH,
    SECRET_NAME_MAX_LENGTH,
    add_unique_suffix,
    create_unique_id,
    generic_api_retry,
)
from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator
from airflow.providers.cncf.kubernetes.triggers.pod import ContainerState, KubernetesPodTrigger
from airflow.providers.cncf.kubernetes.utils import xcom_sidecar
from airflow.providers.cncf.kubernetes.utils.container import (
    container_is_completed,
    container_is_running,
    container_is_succeeded,
    container_is_wait,
    get_container_termination_message,
)
from airflow.providers.cncf.kubernetes.utils.pod_manager import (
    EMPTY_XCOM_RESULT,
    OnFinishAction,
    OnKillAction,
    PodLaunchFailedException,
    PodManager,
    PodNotFoundException,
    PodPhase,
    detect_pod_terminate_early_issues,
)
from airflow.providers.cncf.kubernetes.version_compat import AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_3_PLUS
from airflow.providers.common.compat.sdk import (
    XCOM_RETURN_KEY,
    AirflowSkipException,
    AirflowTaskTimeout,
    Stats,
    TaskDeferred,
    conf,
)

if AIRFLOW_V_3_1_PLUS:
    from airflow.sdk import BaseHook, BaseOperator
else:
    from airflow.hooks.base import BaseHook  # type: ignore[attr-defined, no-redef]
    from airflow.models import BaseOperator

from airflow.providers.common.compat.sdk import AirflowException, AirflowNotFoundException
from airflow.settings import pod_mutation_hook
from airflow.utils import yaml
from airflow.utils.helpers import prune_dict, validate_key
from airflow.version import version as airflow_version

if TYPE_CHECKING:
    import jinja2
    from pendulum import DateTime
    from urllib3 import HTTPResponse

    from airflow.providers.cncf.kubernetes.hooks.kubernetes import PodOperatorHookProtocol
    from airflow.providers.cncf.kubernetes.secret import KubernetesConnectionSecret, Secret
    from airflow.sdk import Context

log = logging.getLogger(__name__)

alphanum_lower = string.ascii_lowercase + string.digits

KUBE_CONFIG_ENV_VAR = "KUBECONFIG"

# Key used to persist/retrieve a submitted pod's identity in task_state_store across retries.
# Renaming this on a deployed operator breaks in flight retries because the old key is already stored.
POD_IDENTIFIER_STATE_KEY = "pod_identifier"


class PodEventType(Enum):
    """Type of Events emitted by kubernetes pod."""

    WARNING = "Warning"
    NORMAL = "Normal"


class PodReattachFailure(AirflowException):
    """When we expect to be able to find a pod but cannot."""


class PodCredentialsExpiredFailure(AirflowException):
    """When pod fails to refresh credentials."""


class FoundMoreThanOnePodFailure(AirflowException):
    """When during reconnect more than one matching pod was found."""


class KubernetesPodOperator(BaseOperator):
    """
    Execute a task in a Kubernetes Pod.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:KubernetesPodOperator`

    .. note::
        If you use `Google Kubernetes Engine <https://cloud.google.com/kubernetes-engine/>`__
        and Airflow is not running in the same cluster, consider using
        :class:`~airflow.providers.google.cloud.operators.kubernetes_engine.GKEStartPodOperator`, which
        simplifies the authorization process.

    :param kubernetes_conn_id: The :ref:`kubernetes connection id <howto/connection:kubernetes>`
        for the Kubernetes cluster. (templated)
    :param namespace: the namespace to run within kubernetes.
    :param image: Container image you wish to launch. Defaults to hub.docker.com,
        but fully qualified URLS will point to custom repositories. (templated)
    :param name: name of the pod in which the task will run, will be used (plus a random
        suffix if random_name_suffix is True) to generate a pod id (DNS-1123 subdomain,
        containing only [a-z0-9.-]). (templated)
    :param random_name_suffix: if True, will generate a random suffix.
    :param cmds: entrypoint of the container.
        The container images's entrypoint is used if this is not provided. (templated)
    :param arguments: arguments of the entrypoint.
        The container image's CMD is used if this is not provided. (templated)
    :param ports: ports for the launched pod.
    :param volume_mounts: volumeMounts for the launched pod. (templated)
    :param volumes: volumes for the launched pod. Includes ConfigMaps and PersistentVolumes. (templated)
    :param env_vars: Environment variables initialized in the container. (templated)
    :param env_from: (Optional) List of sources to populate environment variables in the container. (templated)
    :param secrets: Kubernetes secrets to inject in the container.
        They can be exposed as environment vars or files in a volume.
    :param connection_secrets: Airflow connections to expose to the container as Kubernetes
        secrets. For each :class:`~airflow.providers.cncf.kubernetes.secret.KubernetesConnectionSecret`,
        the operator creates a Kubernetes secret containing the connection's URI immediately before
        the pod is launched, and deletes it once the pod's lifecycle ends (on completion or on kill)
        so the connection's credentials never outlive the task.
    :param in_cluster: run kubernetes client with in_cluster configuration.
    :param cluster_context: context that points to kubernetes cluster.
        Ignored when in_cluster is True. If None, current-context is used. (templated)
    :param reattach_on_restart: deprecated, use ``durable`` instead. If the worker dies while the pod
        is running, reattach and monitor during the next try. If False, always create a new pod for
        each try. Below Airflow 3.3, this remains the only way to control that behavior, since
        ``durable`` has no effect there.
    :param durable: if the worker dies while the pod is running, reattach and monitor during the next
        try instead of creating a duplicate pod. If False, always create a new pod for each try.
        Supersedes ``reattach_on_restart`` on Airflow 3.3+, where the reconnection uses a persisted
        pod identity in task state store instead of a label search. Defaults to ``True`` on Airflow
        3.3+. Below 3.3, ``durable`` has no effect -- setting it explicitly only emits a warning --
        and ``reattach_on_restart`` (default ``True``) is the only lever, using the same
        label-search reattach mechanism it always has.
    :param labels: labels to apply to the Pod. (templated)
    :param startup_timeout_seconds: timeout in seconds to startup the pod after pod was scheduled.
    :param startup_check_interval_seconds: interval in seconds to check if the pod has already started
    :param schedule_timeout_seconds: timeout in seconds to schedule pod in cluster.
    :param get_logs: get the stdout of the base container as logs of the tasks.
    :param init_container_logs: list of init containers whose logs will be published to stdout
        Takes a sequence of containers, a single container name or True. If True,
        all the containers logs are published.
    :param container_logs: list of containers whose logs will be published to stdout
        Takes a sequence of containers, a single container name or True. If True,
        all the containers logs are published. Works in conjunction with get_logs param.
        The default value is the base container.
    :param image_pull_policy: Specify a policy to cache or always pull an image.
    :param annotations: non-identifying metadata you can attach to the Pod.
        Can be a large range of data, and can include characters
        that are not permitted by labels. (templated)
    :param container_resources: resources for the launched pod. (templated)
    :param affinity: affinity scheduling rules for the launched pod.
    :param config_file: The path to the Kubernetes config file. (templated)
        If not specified, default value is ``~/.kube/config``
    :param runtime_class_name: The name of the RuntimeClass to use for all containers in the pod.
    :param node_selector: A dict containing a group of scheduling rules. (templated)
    :param image_pull_secrets: Any image pull secrets to be given to the pod.
        If more than one secret is required, provide a
        comma separated list: secret_a,secret_b
    :param service_account_name: Name of the service account
    :param automount_service_account_token: indicates whether pods running as this service account should have an API token automatically mounted
    :param hostnetwork: If True enable host networking on the pod.
    :param host_aliases: A list of host aliases to apply to the containers in the pod.
    :param tolerations: A list of kubernetes tolerations.
    :param security_context: security options the pod should run with (PodSecurityContext).
    :param container_security_context: security options the container should run with.
    :param xcom_sidecar_container_security_context: security options the xcom sidecar container should
        run with. Overrides the value configured on the Kubernetes connection.
    :param dnspolicy: dnspolicy for the pod.
    :param dns_config: dns configuration (ip addresses, searches, options) for the pod.
    :param hostname: hostname for the pod. (templated)
    :param subdomain: subdomain for the pod.
    :param schedulername: Specify a schedulername for the pod
    :param full_pod_spec: The complete podSpec
    :param init_containers: init container for the launched Pod
    :param log_events_on_failure: Log the pod's events if a failure occurs
    :param log_events_on_startup: Log the pod's Kubernetes events while waiting for it to start. Each poll
        makes the API server read every event in the namespace; disable on very large clusters.
    :param do_xcom_push: If True, the content of the file
        /airflow/xcom/return.json in the container will also be pushed to an
        XCom when the container completes.
    :param pod_template_file: path to pod template file (templated)
    :param pod_template_dict: pod template dictionary (templated)
    :param priority_class_name: priority class name for the launched Pod
    :param pod_runtime_info_envs: (Optional) A list of environment variables,
        to be set in the container.
    :param termination_grace_period: Termination grace period (in seconds) for the pod.
        This sets the pod's ``terminationGracePeriodSeconds`` and is also used as the grace period
        when deleting the pod if the task is killed. If not specified, uses the Kubernetes default (30 seconds).
    :param configmaps: (Optional) A list of names of config maps from which it collects ConfigMaps
        to populate the environment variables with. The contents of the target
        ConfigMap's Data field will represent the key-value pairs as environment variables.
        Extends env_from. (templated)
    :param skip_on_exit_code: If task exits with this exit code, leave the task
        in ``skipped`` state (default: None). If set to ``None``, any non-zero
        exit code will be treated as a failure.
    :param base_container_name: The name of the base container in the pod. This container's logs
        will appear as part of this task's logs if get_logs is True. Defaults to None. If None,
        will consult the class variable BASE_CONTAINER_NAME (which defaults to "base") for the base
        container name to use. (templated)
    :param base_container_status_polling_interval: Polling period in seconds to check for the pod base
        container status. Default to 1s.
    :param deferrable: Run operator in the deferrable mode.
    :param poll_interval: Polling period in seconds to check for the status. Used only in deferrable mode.
    :param log_pod_spec_on_failure: Log the pod's specification if a failure occurs
    :param on_finish_action: What to do when the pod reaches its final state, or the execution is interrupted.
        If "delete_pod", the pod will be deleted regardless its state; if "delete_succeeded_pod",
        only succeeded pod will be deleted. You can set to "keep_pod" to keep the pod. "delete_active_pod" deletes
        pods that are still active (Pending or Running).
    :param on_kill_action: What to do when the task is killed by the user (e.g. manually marked as
        success/failed from the Airflow UI). If "delete_pod" (default), the pod will be deleted.
        If "keep_pod", the pod will not be deleted. In deferrable mode this is forwarded to the
        trigger which controls cleanup when a deferred task is cancelled. In sync mode with ``durable``
        (or ``reattach_on_restart`` below Airflow 3.3), "keep_pod" also keeps the pod when the try is
        interrupted by ``execution_timeout`` and a retry follows, so the retry can reattach to it.
    :param termination_message_policy: The termination message policy of the base container.
        Default value is "File"
    :param active_deadline_seconds: The active_deadline_seconds which translates to active_deadline_seconds
        in V1PodSpec.
    :param callbacks: KubernetesPodOperatorCallback instance contains the callbacks methods on different step
        of KubernetesPodOperator.
    :param logging_interval: max time in seconds that task should be in deferred state before
        resuming to fetch the latest logs. If ``None``, then the task will remain in deferred state until pod
        is done, and no logs will be visible until that time.
    :param trigger_kwargs: additional keyword parameters passed to the trigger
    :param container_name_log_prefix_enabled: if True, will prefix container name to each log line.
        Default to True.
    :param log_formatter: custom log formatter function that takes two string arguments:
        the first string is the container_name and the second string is the message_to_log.
        The function should return a formatted string. If None, the default formatting will be used.
    """

    # !!! Changes in KubernetesPodOperator's arguments should be also reflected in !!!
    #  - airflow-core/src/airflow/decorators/__init__.pyi  (by a separate PR)

    # This operator supports durable execution directly, without ResumableJobMixin --
    # it reconnects via task_state_store on retry instead of resubmitting.
    __supports_durable_execution: ClassVar[bool] = True

    # This field can be overloaded at the instance level via base_container_name
    BASE_CONTAINER_NAME = "base"
    ISTIO_CONTAINER_NAME = "istio-proxy"
    KILL_ISTIO_PROXY_SUCCESS_MSG = "HTTP/1.1 200"
    POD_CHECKED_KEY = "already_checked"
    POST_TERMINATION_TIMEOUT = 120
    MAX_REDEFER_ATTEMPTS = 3

    template_fields: Sequence[str] = (
        "image",
        "name",
        "hostname",
        "cmds",
        "annotations",
        "arguments",
        "env_vars",
        "labels",
        "config_file",
        "pod_template_file",
        "pod_template_dict",
        "namespace",
        "container_resources",
        "volumes",
        "volume_mounts",
        "cluster_context",
        "env_from",
        "configmaps",
        "node_selector",
        "kubernetes_conn_id",
        "base_container_name",
        "trigger_kwargs",
    )
    template_fields_renderers = {"env_vars": "py"}

    def __init__(
        self,
        *,
        kubernetes_conn_id: str | None = KubernetesHook.default_conn_name,
        namespace: str | None = None,
        image: str | None = None,
        name: str | None = None,
        random_name_suffix: bool = True,
        cmds: list[str] | None = None,
        arguments: list[str] | None = None,
        ports: list[k8s.V1ContainerPort] | None = None,
        volume_mounts: list[k8s.V1VolumeMount] | None = None,
        volumes: list[k8s.V1Volume] | None = None,
        env_vars: list[k8s.V1EnvVar] | dict[str, str] | None = None,
        env_from: list[k8s.V1EnvFromSource] | None = None,
        secrets: list[Secret] | None = None,
        connection_secrets: list[KubernetesConnectionSecret] | None = None,
        in_cluster: bool | None = None,
        cluster_context: str | None = None,
        labels: dict | None = None,
        reattach_on_restart: bool | None = None,
        durable: bool | None = None,
        startup_timeout_seconds: int = 120,
        startup_check_interval_seconds: int = 5,
        schedule_timeout_seconds: int | None = None,
        get_logs: bool = True,
        base_container_name: str | None = None,
        base_container_status_polling_interval: float = 1,
        init_container_logs: Iterable[str] | str | Literal[True] | None = None,
        container_logs: Iterable[str] | str | Literal[True] | None = None,
        image_pull_policy: str | None = None,
        annotations: dict | None = None,
        container_resources: k8s.V1ResourceRequirements | None = None,
        affinity: k8s.V1Affinity | None = None,
        config_file: str | None = None,
        runtime_class_name: str | None = None,
        node_selector: dict | None = None,
        image_pull_secrets: list[k8s.V1LocalObjectReference] | None = None,
        service_account_name: str | None = None,
        automount_service_account_token: bool | None = None,
        hostnetwork: bool = False,
        host_aliases: list[k8s.V1HostAlias] | None = None,
        tolerations: list[k8s.V1Toleration] | None = None,
        security_context: k8s.V1PodSecurityContext | dict | None = None,
        container_security_context: k8s.V1SecurityContext | dict | None = None,
        xcom_sidecar_container_security_context: k8s.V1SecurityContext | dict | None = None,
        dnspolicy: str | None = None,
        dns_config: k8s.V1PodDNSConfig | None = None,
        hostname: str | None = None,
        subdomain: str | None = None,
        schedulername: str | None = None,
        full_pod_spec: k8s.V1Pod | None = None,
        init_containers: list[k8s.V1Container] | None = None,
        log_events_on_failure: bool = False,
        log_events_on_startup: bool = True,
        do_xcom_push: bool = False,
        pod_template_file: str | None = None,
        pod_template_dict: dict | None = None,
        priority_class_name: str | None = None,
        pod_runtime_info_envs: list[k8s.V1EnvVar] | None = None,
        termination_grace_period: int | None = None,
        configmaps: list[str] | None = None,
        skip_on_exit_code: int | Container[int] | None = None,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        poll_interval: float = 2,
        log_pod_spec_on_failure: bool = True,
        on_finish_action: str = "delete_pod",
        on_kill_action: str = "delete_pod",
        is_delete_operator_pod: None | bool = None,
        termination_message_policy: str = "File",
        active_deadline_seconds: int | None = None,
        callbacks: (
            list[type[KubernetesPodOperatorCallback]] | type[KubernetesPodOperatorCallback] | None
        ) = None,
        progress_callback: Callable[[str], None] | None = None,
        logging_interval: int | None = None,
        trigger_kwargs: dict | None = None,
        container_name_log_prefix_enabled: bool = True,
        log_formatter: Callable[[str, str], str] | None = None,
        **kwargs,
    ) -> None:
        if reattach_on_restart is not None:
            # Kept as a real named parameter (not **kwargs) so `default_args` still applies correctly.
            warnings.warn(
                "`reattach_on_restart` is deprecated and will be removed once this provider's "
                "minimum supported Airflow version reaches 3.3. "
                + (
                    "Use `durable` instead."
                    if AIRFLOW_V_3_3_PLUS
                    else "On Airflow 3.3+, use `durable` instead."
                ),
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
        if AIRFLOW_V_3_3_PLUS:
            if durable is None:
                # durable takes precedence when set, even against a conflicting
                # reattach_on_restart; reattach_on_restart only fills the gap when durable itself
                # was never touched.
                durable = True if reattach_on_restart is None else reattach_on_restart
        else:
            if durable is not None:
                # durable itself has no effect below 3.3 -- there's no task state store to persist
                # a pod identity to, so only reattach_on_restart's label-search fallback is real
                # there.
                warnings.warn(
                    "`durable` has no effect on Airflow versions below 3.3.",
                    UserWarning,
                    stacklevel=2,
                )
            durable = True if reattach_on_restart is None else reattach_on_restart
        super().__init__(**kwargs)
        self.kubernetes_conn_id = kubernetes_conn_id
        self.do_xcom_push = do_xcom_push
        self.image = image
        self.namespace = namespace
        self.cmds = cmds or []
        self.arguments = arguments or []
        self.labels = labels or {}
        self.startup_timeout_seconds = startup_timeout_seconds
        self.startup_check_interval_seconds = startup_check_interval_seconds
        # New parameter startup_timeout_seconds adds breaking change, to handle this as smooth as possible just reuse startup time
        self.schedule_timeout_seconds = schedule_timeout_seconds or startup_timeout_seconds
        self.env_vars = env_vars or []
        pod_runtime_info_envs = (
            [convert_pod_runtime_info_env(p) for p in pod_runtime_info_envs] if pod_runtime_info_envs else []
        )
        self.pod_runtime_info_envs = pod_runtime_info_envs
        self.env_from = env_from or []
        self.configmaps = configmaps or []
        self.ports = [convert_port(p) for p in ports] if ports else []
        self.volume_mounts = volume_mounts or []
        self.volumes = volumes or []
        self.secrets = secrets or []
        self.connection_secrets = connection_secrets or []
        self._created_connection_secrets: list[tuple[str, str]] = []
        self.in_cluster = in_cluster
        self.cluster_context = cluster_context
        self.durable = durable
        # `reattach_on_restart` is kept as an ordinary attribute (not a deprecated property) so
        # internal reads of it do not themselves emit a deprecation warning; it always mirrors
        # `self.durable`.
        self.reattach_on_restart = durable
        self.get_logs = get_logs
        # Fallback to the class variable BASE_CONTAINER_NAME here instead of via default argument value
        # in the init method signature, to be compatible with subclasses overloading the class variable value.
        self.base_container_name = base_container_name or self.BASE_CONTAINER_NAME
        self.base_container_status_polling_interval = base_container_status_polling_interval
        self.init_container_logs = init_container_logs
        self._container_logs = container_logs
        self.image_pull_policy = image_pull_policy
        self.runtime_class_name = runtime_class_name
        self.node_selector = node_selector or {}
        self.annotations = annotations or {}
        self.affinity: k8s.V1Affinity | dict[str, Any] = convert_affinity(affinity) if affinity else {}
        self.container_resources = container_resources
        self.config_file = config_file
        self.image_pull_secrets = convert_image_pull_secrets(image_pull_secrets) if image_pull_secrets else []
        self.service_account_name = service_account_name
        self.automount_service_account_token = automount_service_account_token
        self.hostnetwork = hostnetwork
        self.host_aliases = host_aliases
        self.tolerations = (
            [convert_toleration(toleration) for toleration in tolerations] if tolerations else []
        )
        self.security_context = security_context or {}
        self.container_security_context = container_security_context
        self.xcom_sidecar_container_security_context = xcom_sidecar_container_security_context
        self.dnspolicy = dnspolicy
        self.dns_config = dns_config
        self.hostname = hostname
        self.subdomain = subdomain
        self.schedulername = schedulername
        self.full_pod_spec = full_pod_spec
        self.init_containers = init_containers or []
        self.log_events_on_failure = log_events_on_failure
        self.log_events_on_startup = log_events_on_startup
        self.priority_class_name = priority_class_name
        self.pod_template_file = pod_template_file
        self.pod_template_dict = pod_template_dict
        self.name = name
        self.random_name_suffix = random_name_suffix
        self.termination_grace_period = termination_grace_period
        self.pod_request_obj: k8s.V1Pod | None = None
        self.pod: k8s.V1Pod | None = None
        self.skip_on_exit_code = (
            skip_on_exit_code
            if isinstance(skip_on_exit_code, Container)
            else [skip_on_exit_code]
            if skip_on_exit_code is not None
            else []
        )
        self.deferrable = deferrable
        self.poll_interval = poll_interval
        self.remote_pod: k8s.V1Pod | None = None
        self.log_pod_spec_on_failure = log_pod_spec_on_failure
        self.on_finish_action = OnFinishAction(on_finish_action)
        self.on_kill_action = OnKillAction(on_kill_action)
        # The `is_delete_operator_pod` parameter should have been removed in provider version 10.0.0.
        # TODO: remove it from here and from the operator's parameters list when the next major version bumped
        self._is_delete_operator_pod = self.on_finish_action == OnFinishAction.DELETE_POD
        self.termination_message_policy = termination_message_policy
        self.active_deadline_seconds = active_deadline_seconds
        self.logging_interval = logging_interval
        self.trigger_kwargs = trigger_kwargs

        self._config_dict: dict | None = None  # TODO: remove it when removing convert_config_file_to_dict
        self._progress_callback = progress_callback
        self.callbacks = [] if not callbacks else callbacks if isinstance(callbacks, list) else [callbacks]
        self._killed: bool = False
        self._keep_pod_after_timeout: bool = False
        self.container_name_log_prefix_enabled = container_name_log_prefix_enabled
        self.log_formatter = log_formatter

    @property
    def container_logs(self) -> Iterable[str] | str | Literal[True]:
        # Falls back lazily rather than in __init__: base_container_name is a template field, so
        # the fallback has to read it once rendering has happened.
        return self._container_logs or self.base_container_name

    @container_logs.setter
    def container_logs(self, value: Iterable[str] | str | Literal[True] | None) -> None:
        self._container_logs = value

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        # A str-str mapping has to become V1EnvVar objects before rendering: rendering a dict
        # covers only its values, whereas an env var name is a template field of V1EnvVar.
        # Hooked here rather than in render_template_fields because a mapped task never calls
        # that one — MappedOperator renders through _do_render_template_fields on the unmapped task.
        if parent is self and isinstance(self.env_vars, dict):
            self.env_vars = convert_env_vars(self.env_vars)
        super()._do_render_template_fields(parent, template_fields, context, jinja_env, seen_oids)

    @cached_property
    def _incluster_namespace(self):
        from pathlib import Path

        path = Path("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
        return path.exists() and path.read_text() or None

    def _render_nested_template_fields(
        self,
        content: Any,
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set,
    ) -> None:
        if id(content) not in seen_oids:
            template_fields: tuple | None

            if isinstance(content, k8s.V1EnvVar):
                template_fields = ("value", "name")
            elif isinstance(content, k8s.V1ResourceRequirements):
                template_fields = ("limits", "requests")
            elif isinstance(content, k8s.V1Volume):
                template_fields = ("name", "persistent_volume_claim", "config_map")
            elif isinstance(content, k8s.V1VolumeMount):
                template_fields = ("name", "sub_path")
            elif isinstance(content, k8s.V1PersistentVolumeClaimVolumeSource):
                template_fields = ("claim_name",)
            elif isinstance(content, k8s.V1ConfigMapVolumeSource):
                template_fields = ("name",)
            elif isinstance(content, k8s.V1EnvFromSource):
                template_fields = ("config_map_ref",)
            elif isinstance(content, k8s.V1ConfigMapEnvSource):
                template_fields = ("name",)
            else:
                template_fields = None

            if template_fields:
                seen_oids.add(id(content))
                self._do_render_template_fields(content, template_fields, context, jinja_env, seen_oids)
                return

        super()._render_nested_template_fields(content, context, jinja_env, seen_oids)

    @staticmethod
    def _get_ti_pod_labels(context: Context | None = None, include_try_number: bool = True) -> dict[str, str]:
        """
        Generate labels for the pod to track the pod in case of Operator crash.

        :param context: task context provided by airflow DAG.
        :param include_try_number: if set to True will add the try number
            from the task context to the pod labels.
        :return: dict
        """
        if not context:
            return {}

        ti = context["ti"]
        run_id = context["run_id"]

        labels = {
            "dag_id": ti.dag_id,
            "task_id": ti.task_id,
            "run_id": run_id,
            "kubernetes_pod_operator": "True",
        }

        map_index = ti.map_index
        if map_index is not None and map_index >= 0:
            labels["map_index"] = str(map_index)

        if include_try_number:
            labels.update(try_number=str(ti.try_number))
        # In the case of sub dags this is just useful
        # TODO: Remove this when the minimum version of Airflow is bumped to 3.0
        if getattr(context["dag"], "parent_dag", False):
            labels["parent_dag_id"] = context["dag"].parent_dag.dag_id  # type: ignore[attr-defined]

        # Ensure that label is valid for Kube,
        # and if not truncate/remove invalid chars and replace with short hash.
        for label_id, label in labels.items():
            safe_label = pod_generator.make_safe_label_value(str(label))
            labels[label_id] = safe_label
        return labels

    @cached_property
    def pod_manager(self) -> PodManager:
        return PodManager(kube_client=self.client, callbacks=self.callbacks)

    @cached_property
    def hook(self) -> PodOperatorHookProtocol:
        hook = KubernetesHook(
            conn_id=self.kubernetes_conn_id,
            in_cluster=self.in_cluster,
            config_file=self.config_file,
            cluster_context=self.cluster_context,
        )
        return hook

    @cached_property
    def client(self) -> CoreV1Api:
        client = self.hook.core_v1_client

        for callback in self.callbacks:
            callback.on_sync_client_creation(client=client, operator=self)
        return client

    @generic_api_retry
    def find_pod(self, namespace: str, context: Context, *, exclude_checked: bool = True) -> k8s.V1Pod | None:
        """Return an already-running pod for this task instance if one exists."""
        label_selector = self._build_find_pod_label_selector(context, exclude_checked=exclude_checked)
        pod_list = self.client.list_namespaced_pod(
            namespace=namespace,
            label_selector=label_selector,
        ).items

        pod = None
        num_pods = len(pod_list)

        if num_pods == 1:
            pod = pod_list[0]
            self.log_matching_pod(pod=pod, context=context)
        elif num_pods > 1:
            if self.reattach_on_restart:
                raise FoundMoreThanOnePodFailure(f"More than one pod running with labels {label_selector}")
            self.log.warning("Found more than one pod running with labels %s, resolving ...", label_selector)
            pod = self.process_duplicate_label_pods(pod_list)
            self.log_matching_pod(pod=pod, context=context)

        return pod

    def log_matching_pod(self, pod: k8s.V1Pod, context: Context) -> None:
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        self.log.info("Found matching pod %s with labels %s", metadata.name, metadata.labels)
        self.log.info("`try_number` of task_instance: %s", context["ti"].try_number)
        self.log.info("`try_number` of pod: %s", cast("dict[str, str]", metadata.labels)["try_number"])

    def _get_pod_from_task_state_store(self, context: Context) -> k8s.V1Pod | None:
        task_state_store = context.get("task_state_store")
        if task_state_store is None:
            return None
        stored = task_state_store.get(POD_IDENTIFIER_STATE_KEY)
        if not isinstance(stored, dict):
            return None
        name, namespace = stored.get("name"), stored.get("namespace")
        if not isinstance(name, str) or not isinstance(namespace, str):
            self.log.warning(
                "Pod identity stored in task state store is malformed (%s), falling back to label search.",
                stored,
            )
            return None
        try:
            pod = self.hook.get_pod(name, namespace)
        except ApiException as e:
            if e.status != 404:
                raise
            self.log.warning(
                "Pod %s/%s from task state store no longer exists, falling back to label search.",
                namespace,
                name,
            )
            return None
        if (cast("k8s.V1ObjectMeta", pod.metadata).labels or {}).get(self.POD_CHECKED_KEY) == "True":
            # A prior attempt already fully processed this pod, it belongs to a previous
            # try_number, not one to reattach to. Fall through to fresh pod creation.
            self.log.info(
                "Pod %s/%s from task state store was already checked by a prior attempt, "
                "creating a fresh pod instead of reattaching.",
                namespace,
                name,
            )
            return None
        self.log.info(
            "Reconnecting to pod %s/%s via identity persisted in task state store.", namespace, name
        )
        self.log_matching_pod(pod=pod, context=context)
        return pod

    def _persist_pod_identity_to_task_state_store(self, context: Context, pod: k8s.V1Pod) -> None:
        task_state_store = context.get("task_state_store")
        if task_state_store is None:
            return
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        task_state_store.set(
            POD_IDENTIFIER_STATE_KEY,
            {"name": metadata.name, "namespace": metadata.namespace},
        )

    def _resume_stats_tags(self, context: Context) -> dict[str, str]:
        ti = context.get("ti")
        return {**(getattr(ti, "stats_tags", None) or {}), "operator": type(self).__name__}

    def get_or_create_pod(self, pod_request_obj: k8s.V1Pod, context: Context) -> k8s.V1Pod:
        if self.reattach_on_restart:
            stats_tags = self._resume_stats_tags(context)
            pod = self._get_pod_from_task_state_store(context)
            if pod is None:
                namespace = cast("str", cast("k8s.V1ObjectMeta", pod_request_obj.metadata).namespace)
                pod = self.find_pod(namespace, context=context)
                if pod is not None:
                    self._persist_pod_identity_to_task_state_store(context, pod)
            if pod:
                metadata = cast("k8s.V1ObjectMeta", pod.metadata)
                Stats.incr("resumable_job.reconnect_attempt", tags=stats_tags)
                # If pod is terminated then delete the pod an create a new as not possible to get xcom
                pod_phase = pod.status.phase if pod.status and pod.status.phase else None
                pod_reason = pod.status.reason.lower() if pod.status and pod.status.reason else ""
                if pod_phase not in (PodPhase.SUCCEEDED, PodPhase.FAILED) and pod_reason != "evicted":
                    Stats.incr("resumable_job.reconnect_success", tags=stats_tags)
                    self.log.info(
                        "Reusing existing pod '%s' (phase=%s, reason=%s) since it is not terminated or evicted.",
                        metadata.name,
                        pod_phase,
                        pod_reason,
                    )
                    return pod

                if pod_phase == PodPhase.SUCCEEDED:
                    Stats.incr("resumable_job.already_succeeded", tags=stats_tags)
                    # Without XCom there is nothing left to read from the pod, so a pod that finished
                    # after its try was interrupted (e.g. a kept pod after a timeout) is this try's run.
                    if not self.do_xcom_push:
                        self.log.info("Reusing pod '%s', which already succeeded.", metadata.name)
                        return pod
                else:
                    Stats.incr("resumable_job.terminal_resubmit", tags=stats_tags)

                self.log.info(
                    "Found terminated old matching pod %s with labels %s",
                    metadata.name,
                    metadata.labels,
                )

                # if not required to delete the pod then keep old logic and not automatically create new pod
                deleted_pod = self.process_pod_deletion(pod)
                if not deleted_pod:
                    return pod

                self.log.info("Deleted pod to handle rerun and create new pod!")
            else:
                Stats.incr("resumable_job.fresh_submit", tags=stats_tags)

        self.log.debug("Starting pod:\n%s", yaml.safe_dump(pod_request_obj.to_dict()))
        created_pod = self.pod_manager.create_pod(pod=pod_request_obj)
        if self.reattach_on_restart:
            self._persist_pod_identity_to_task_state_store(context, created_pod)
        return pod_request_obj

    def await_pod_start(self, pod: k8s.V1Pod) -> None:
        try:

            async def _await_pod_start():
                # Start event stream in background
                events_task = (
                    asyncio.create_task(
                        self.pod_manager.watch_pod_events(pod, self.startup_check_interval_seconds)
                    )
                    if self.log_events_on_startup
                    else None
                )

                # Await pod start completion
                try:
                    await self.pod_manager.await_pod_start(
                        pod=pod,
                        schedule_timeout=self.schedule_timeout_seconds,
                        startup_timeout=self.startup_timeout_seconds,
                        check_interval=self.startup_check_interval_seconds,
                    )
                finally:
                    # Stop watching events
                    if events_task is not None:
                        events_task.cancel()
                        with suppress(asyncio.CancelledError):
                            await events_task

            asyncio.run(_await_pod_start())
        except PodLaunchFailedException:
            if self.log_events_on_failure:
                self._read_pod_container_states(pod, reraise=False)
                self._read_pod_events(pod, reraise=False)
            raise

    def extract_xcom(self, pod: k8s.V1Pod, *, ignore_kill_failure: bool = True) -> dict[Any, Any] | None:
        """
        Retrieve xcom value and kill xcom sidecar container.

        :param pod: the pod to read the XCom result from.
        :param ignore_kill_failure: when True (the default), a failure to kill the sidecar
            container does not discard the XCom value that was already read.
        """
        result = self.pod_manager.extract_xcom(pod, ignore_kill_failure=ignore_kill_failure)
        if isinstance(result, str) and result.rstrip() == EMPTY_XCOM_RESULT:
            self.log.info("xcom result file is empty.")
            return None

        self.log.debug("xcom result: \n%s", result)
        return json.loads(result)

    def execute(self, context: Context):
        """Based on the deferrable parameter runs the pod asynchronously or synchronously."""
        self.name = self._set_name(self.name)
        if not self.deferrable:
            return self.execute_sync(context)

        self.execute_async(context)

    def execute_sync(self, context: Context):
        result = None
        try:
            if self.pod_request_obj is None:
                self.pod_request_obj = self.build_pod_request_obj(context)
            for callback in self.callbacks:
                callback.on_pod_manifest_created(
                    pod_request=self.pod_request_obj,
                    client=self.client,
                    mode=ExecutionMode.SYNC,
                    context=context,
                    operator=self,
                )
            if self.pod is None:
                self.pod = self.get_or_create_pod(  # must set `self.pod` for `on_kill`
                    pod_request_obj=self.pod_request_obj,
                    context=context,
                )
            # push to xcom now so that if there is an error we still have the values
            ti = context["ti"]
            metadata = cast("k8s.V1ObjectMeta", self.pod.metadata)
            ti.xcom_push(key="pod_name", value=metadata.name)
            ti.xcom_push(key="pod_namespace", value=metadata.namespace)

            # get remote pod for use in cleanup methods
            self.remote_pod = self.find_pod(cast("str", metadata.namespace), context=context)
            for callback in self.callbacks:
                callback.on_pod_creation(
                    pod=self.remote_pod,
                    client=self.client,
                    mode=ExecutionMode.SYNC,
                    context=context,
                    operator=self,
                )

            self.await_pod_start(pod=self.pod)

            self.await_init_containers_completion(pod=self.pod)
            if self.callbacks:
                pod = self.find_pod(
                    cast("str", cast("k8s.V1ObjectMeta", self.pod.metadata).namespace), context=context
                )
                for callback in self.callbacks:
                    callback.on_pod_starting(
                        pod=pod,
                        client=self.client,
                        mode=ExecutionMode.SYNC,
                        context=context,
                        operator=self,
                    )

            self.await_pod_completion(pod=self.pod)
            if self.callbacks:
                pod = self.find_pod(
                    cast("str", cast("k8s.V1ObjectMeta", self.pod.metadata).namespace), context=context
                )
                for callback in self.callbacks:
                    callback.on_pod_completion(
                        pod=pod,
                        client=self.client,
                        mode=ExecutionMode.SYNC,
                        context=context,
                        operator=self,
                    )
                for callback in self.callbacks:
                    callback.on_pod_teardown(
                        pod=pod,
                        client=self.client,
                        mode=ExecutionMode.SYNC,
                        context=context,
                        operator=self,
                    )

            if self.do_xcom_push:
                self.pod_manager.await_xcom_sidecar_container_start(pod=self.pod)
                result = self.extract_xcom(pod=self.pod)
            istio_enabled = self.is_istio_enabled(self.pod)
            self.remote_pod = self.pod_manager.await_pod_completion(
                self.pod, istio_enabled, self.base_container_name, self.do_xcom_push
            )
        except AirflowTaskTimeout:
            # The task runner calls on_kill only after this propagates, so cleanup has to know now
            # that the pod must be left running for the next try to reattach. A retry_policy (Airflow
            # 3.3+) can fail the task with tries left, which would leave the kept pod running forever.
            ti = context["ti"]
            if self.on_kill_action == OnKillAction.KEEP_POD:
                if not self.reattach_on_restart:
                    keep_declined_because = "durable execution is off"
                elif ti.try_number > ti.max_tries:
                    keep_declined_because = "this is the last try"
                elif getattr(self, "retry_policy", None) is not None:
                    keep_declined_because = "a retry_policy is set and may not retry"
                else:
                    keep_declined_because = None
                self._keep_pod_after_timeout = keep_declined_because is None
                if keep_declined_because:
                    self.log.info(
                        "on_kill_action is keep_pod, but the pod is cleaned up after execution_timeout "
                        "because %s.",
                        keep_declined_because,
                    )
            raise
        finally:
            pod_to_clean = self.pod or self.pod_request_obj
            self.post_complete_action(
                pod=pod_to_clean, remote_pod=self.remote_pod, context=context, result=result
            )

        if self.do_xcom_push:
            return result

    @tenacity.retry(
        wait=tenacity.wait_exponential(max=15),
        retry=tenacity.retry_if_exception_type(PodCredentialsExpiredFailure),
        reraise=True,
    )
    def await_init_containers_completion(self, pod: k8s.V1Pod):
        try:
            if self.init_container_logs:
                self.pod_manager.fetch_requested_init_container_logs(
                    pod=pod,
                    init_containers=self.init_container_logs,
                    follow_logs=True,
                    container_name_log_prefix_enabled=self.container_name_log_prefix_enabled,
                    log_formatter=self.log_formatter,
                )
        except kubernetes.client.exceptions.ApiException as exc:
            self._handle_api_exception(exc, pod)

    @tenacity.retry(
        wait=tenacity.wait_exponential(max=15),
        retry=tenacity.retry_if_exception_type(PodCredentialsExpiredFailure),
        reraise=True,
    )
    def await_pod_completion(self, pod: k8s.V1Pod):
        try:
            if self.get_logs:
                self.pod_manager.fetch_requested_container_logs(
                    pod=pod,
                    containers=self.container_logs,
                    follow_logs=True,
                    container_name_log_prefix_enabled=self.container_name_log_prefix_enabled,
                    log_formatter=self.log_formatter,
                )
            followed_containers = (
                [self.container_logs] if isinstance(self.container_logs, str) else self.container_logs
            )
            if not self.get_logs or (
                followed_containers is not True and self.base_container_name not in followed_containers
            ):
                self.pod_manager.await_container_completion(
                    pod=pod,
                    container_name=self.base_container_name,
                    polling_time=self.base_container_status_polling_interval,
                )
        except kubernetes.client.exceptions.ApiException as exc:
            self._handle_api_exception(exc, pod)

    def _handle_api_exception(
        self,
        exc: kubernetes.client.exceptions.ApiException,
        pod: k8s.V1Pod,
    ):
        if exc.status and str(exc.status) == "401":
            self.log.warning(
                "Failed to check container status due to permission error. Refreshing credentials and retrying."
            )
            self._refresh_cached_properties()
            self.pod_manager.read_pod(pod=pod)  # attempt using refreshed credentials, raises if still invalid
            raise PodCredentialsExpiredFailure("Kubernetes credentials expired, retrying after refresh.")
        raise exc

    def _refresh_cached_properties(self):
        del self.hook
        del self.client
        del self.pod_manager

    def execute_async(self, context: Context) -> None:
        try:
            if self.pod_request_obj is None:
                self.pod_request_obj = self.build_pod_request_obj(context)
            for callback in self.callbacks:
                callback.on_pod_manifest_created(
                    pod_request=self.pod_request_obj,
                    client=self.client,
                    mode=ExecutionMode.SYNC,
                    context=context,
                    operator=self,
                )
            if self.pod is None:
                self.pod = self.get_or_create_pod(  # must set `self.pod` for `on_kill`
                    pod_request_obj=self.pod_request_obj,
                    context=context,
                )

            if self.callbacks:
                pod = self.find_pod(
                    cast("str", cast("k8s.V1ObjectMeta", self.pod.metadata).namespace), context=context
                )
                for callback in self.callbacks:
                    callback.on_pod_creation(
                        pod=pod,
                        client=self.client,
                        mode=ExecutionMode.SYNC,
                        context=context,
                        operator=self,
                    )
            ti = context["ti"]
            metadata = cast("k8s.V1ObjectMeta", self.pod.metadata)
            ti.xcom_push(key="pod_name", value=metadata.name)
            ti.xcom_push(key="pod_namespace", value=metadata.namespace)

            # Check if invoke_defer_method accepts context parameter
            # This might happen if the KPO is extended by for example old Google
            # provider where invoke_defer_method does not accept context parameter
            sig = inspect.signature(self.invoke_defer_method)
            if "context" in sig.parameters:
                self.invoke_defer_method(context=context)
            else:
                self.invoke_defer_method()
        except TaskDeferred:
            raise
        except Exception:
            # No cleanup() runs when execute_async fails before deferring, so remove any
            # connection-derived secrets created while building the pod.
            self._delete_connection_secrets()
            raise

    def convert_config_file_to_dict(self):
        """Convert passed config_file to dict representation."""
        config_file = self.config_file if self.config_file else os.environ.get(KUBE_CONFIG_ENV_VAR)
        if config_file:
            with open(config_file) as f:
                self._config_dict = yaml.safe_load(f)
        else:
            self._config_dict = None

    def invoke_defer_method(
        self, last_log_time: DateTime | None = None, context: Context | None = None
    ) -> None:
        """Redefine triggers which are being used in child classes."""
        self.convert_config_file_to_dict()

        connection_extras = None
        if self.kubernetes_conn_id:
            try:
                conn = BaseHook.get_connection(self.kubernetes_conn_id)
            except AirflowNotFoundException:
                self.log.warning(
                    "Could not resolve connection extras for deferral: connection `%s` not found. "
                    "Triggerer will try to resolve it from its own environment.",
                    self.kubernetes_conn_id,
                )
            else:
                connection_extras = conn.extra_dejson
                self.log.info("Successfully resolved connection extras for deferral.")

        trigger_start_time = datetime.datetime.now(tz=datetime.UTC)

        # Translate ``execution_timeout`` into an absolute deadline plumbed to
        # the trigger via ``trigger_kwargs["_execution_deadline"]``. Anchoring
        # on ``ti.start_date`` keeps the deadline stable across re-deferrals
        # (``logging_interval`` re-entries), since Airflow preserves the
        # original ``start_date`` when a task resumes from defer.
        trigger_kwargs = dict(self.trigger_kwargs or {})
        if self._created_connection_secrets:
            trigger_kwargs["_connection_secrets"] = [
                {"namespace": namespace, "name": name} for namespace, name in self._created_connection_secrets
            ]
        defer_timeout: datetime.timedelta | None = None
        if self.execution_timeout is not None and context is not None:
            ti_start_date = context["ti"].start_date
            execution_deadline = int(ti_start_date.timestamp() + self.execution_timeout.total_seconds())
            trigger_kwargs["_execution_deadline"] = execution_deadline
            # Pad ``defer.timeout`` past the deadline so the framework
            # backstop doesn't preempt the trigger's ``status="timeout"``
            # emission and orphan the pod via the ``__fail__`` path.
            remaining = execution_deadline - time.time()
            poll_buffer = max(60, int(self.poll_interval * 2))
            defer_timeout = datetime.timedelta(seconds=max(remaining, 0) + poll_buffer)

        metadata = cast("k8s.V1ObjectMeta", cast("k8s.V1Pod", self.pod).metadata)
        trigger = KubernetesPodTrigger(
            pod_name=cast("str", metadata.name),
            pod_namespace=cast("str", metadata.namespace),
            trigger_start_time=trigger_start_time,
            kubernetes_conn_id=self.kubernetes_conn_id,
            connection_extras=connection_extras,
            cluster_context=self.cluster_context,
            config_dict=self._config_dict,
            in_cluster=self.in_cluster,
            poll_interval=self.poll_interval,
            get_logs=self.get_logs,
            startup_timeout=self.startup_timeout_seconds,
            startup_check_interval=self.startup_check_interval_seconds,
            log_events_on_startup=self.log_events_on_startup,
            schedule_timeout=self.schedule_timeout_seconds,
            base_container_name=self.base_container_name,
            on_finish_action=self.on_finish_action.value,
            on_kill_action=self.on_kill_action.value,
            termination_grace_period=self.termination_grace_period,
            last_log_time=last_log_time,
            logging_interval=self.logging_interval,
            trigger_kwargs=trigger_kwargs,
        )
        pod_container_state = trigger.define_pod_container_state(self.pod) if self.pod else None
        if context and (
            pod_container_state == ContainerState.TERMINATED or pod_container_state == ContainerState.FAILED
        ):
            self.log.info("Skipping deferral as pod is already in a terminal state")
            self.trigger_reentry(
                context=context,
                event={
                    "status": "failed" if pod_container_state == ContainerState.FAILED else "success",
                    "namespace": trigger.pod_namespace,
                    "name": trigger.pod_name,
                    "message": "Container failed"
                    if pod_container_state == ContainerState.FAILED
                    else "Container succeeded",
                    "last_log_time": last_log_time,
                    **(self.trigger_kwargs or {}),
                },
            )
        else:
            self.defer(trigger=trigger, method_name="trigger_reentry", timeout=defer_timeout)

    def trigger_reentry(self, context: Context, event: dict[str, Any]) -> Any:
        """
        Point of re-entry from trigger.

        If ``logging_interval`` is None, then at this point, the pod should be done, and we'll just fetch
        the logs and exit.

        If ``logging_interval`` is not None, it could be that the pod is still running, and we'll just
        grab the latest logs and defer back to the trigger again.
        """
        connection_secrets = event.get("_connection_secrets")
        if connection_secrets:
            self._created_connection_secrets = [
                (cast("str", item["namespace"]), cast("str", item["name"])) for item in connection_secrets
            ]
        self.pod = None
        xcom_sidecar_output = None
        pod_name = event["name"]
        pod_namespace = event["namespace"]

        try:
            self.pod = self.hook.get_pod(pod_name, pod_namespace)
        except ApiException as e:
            if e.status != 404:
                self._delete_connection_secrets()
                raise
            # Pod was GC'd between trigger firing and re-entry. This is common
            # when the cluster reclaims completed pods aggressively or a
            # higher-priority workload (e.g. daemonset) preempts the node.
            self.log.warning(
                "Pod %s/%s not found after resuming from deferral — already GC'd.",
                pod_namespace,
                pod_name,
            )
            if event["status"] == "success" and not self.do_xcom_push:
                # Trigger already observed the pod completed successfully and no
                # XCom was expected; logs are unrecoverable but the task itself succeeded.
                self._delete_connection_secrets()
                return
            self._delete_connection_secrets()
            # The pod (and its XCom sidecar) is gone. When XCom was expected, silently
            # succeeding would mark the task SUCCESS with no return_value XCom, breaking
            # downstream tasks. Fail instead so retries recreate the pod and its result.
            raise PodNotFoundException(
                f"Pod {pod_namespace}/{pod_name} not found after resuming from deferral"
            ) from e

        if not self.pod:
            # Defensive: get_pod is documented to raise on missing pods, but
            # keep this for any subclass override that returns None instead.
            self._delete_connection_secrets()
            raise PodNotFoundException("Could not find pod after resuming from deferral")

        # Must stay ahead of the re-defer branch below so every resume is observable,
        # including the ones that defer again (``_redefer_count``) -- those carry the
        # only record of why the trigger reported an error for a still-live pod.
        for callback in self.callbacks:
            callback.on_operator_resuming(
                pod=self.pod,
                event=event,
                client=self.client,
                mode=ExecutionMode.SYNC,
                context=context,
                operator=self,
            )

        follow = self.logging_interval is None
        last_log_time = event.get("last_log_time")

        pod_is_not_done = (
            not container_is_completed(self.pod, self.base_container_name)
            and (
                container_is_running(self.pod, self.base_container_name)
                or container_is_wait(self.pod, self.base_container_name)
                or (self.pod.status and self.pod.status.phase == "Pending")
            )
            and not detect_pod_terminate_early_issues(self.pod)
        )
        redefer_count = event.get("_redefer_count", 0)

        if event["status"] == "error" and pod_is_not_done and redefer_count < self.MAX_REDEFER_ATTEMPTS:
            self.log.warning(
                "Trigger returned but pod %s is still in phase %s. "
                "Re-deferring to continue monitoring (attempt %d/%d). Trigger event: %s",
                event["name"],
                self.pod.status.phase if self.pod.status else "Unknown",
                redefer_count + 1,
                self.MAX_REDEFER_ATTEMPTS,
                event,
            )
            self.trigger_kwargs = dict(self.trigger_kwargs or {})
            self.trigger_kwargs["_redefer_count"] = redefer_count + 1
            # Re-pass ``context`` so ``invoke_defer_method`` can recompute the
            # ``execution_deadline`` for this re-deferral. ``ti.start_date`` is
            # preserved across resumes, so the deadline stays anchored to the
            # original task start.
            try:
                self.invoke_defer_method(
                    last_log_time=last_log_time,
                    context=context,
                )
            except TaskDeferred:
                raise
            except Exception:
                self._delete_connection_secrets()
                raise
            # invoke_defer_method raises TaskDeferred, execution does not continue here

        if event["status"] == "error" and pod_is_not_done:
            self.log.error(
                "Pod %s is still in phase %s but maximum re-defer attempts (%d) exceeded.",
                event["name"],
                self.pod.status.phase if self.pod.status else "Unknown",
                self.MAX_REDEFER_ATTEMPTS,
            )

        try:
            if event["status"] in ("error", "failed", "timeout", "success"):
                if self.get_logs:
                    try:
                        self._write_logs(self.pod, follow=follow, since_time=last_log_time)
                    except (HTTPError, ApiException) as e:
                        self.log.warning(
                            "Reading of logs interrupted with error %r. "
                            "Set log level to DEBUG for traceback.",
                            e if not isinstance(e, ApiException) else e.reason,
                        )

                for callback in self.callbacks:
                    callback.on_pod_completion(
                        pod=self.pod,
                        client=self.client,
                        mode=ExecutionMode.SYNC,
                        context=context,
                        operator=self,
                    )
                for callback in self.callbacks:
                    callback.on_pod_teardown(
                        pod=self.pod,
                        client=self.client,
                        mode=ExecutionMode.SYNC,
                        context=context,
                        operator=self,
                    )

                xcom_sidecar_output = self.extract_xcom(pod=self.pod) if self.do_xcom_push else None

                if event["status"] == "error" and container_is_succeeded(self.pod, self.base_container_name):
                    self.log.warning(
                        "Base container terminated successfully but trigger emitted an error event. "
                        "Treating as success. Event: %s, Message: %s",
                        event.get("status"),
                        event.get("message"),
                    )
                elif event["status"] != "success":
                    self.log.error(
                        "Trigger emitted an %s event, failing the task: %s", event["status"], event["message"]
                    )
                    message = event.get("stack_trace", event["message"])
                    if self.do_xcom_push:
                        self._push_xcom_with_fan_out(context["ti"], xcom_sidecar_output)
                    raise AirflowException(message)
        finally:
            self._clean(event=event, context=context, result=xcom_sidecar_output)

        if self.do_xcom_push:
            return xcom_sidecar_output

    def _clean(self, event: dict[str, Any], result: dict | None, context: Context) -> None:
        cleaned_up = False
        try:
            if self.pod is None:
                return

            istio_enabled = self.is_istio_enabled(self.pod)
            # Skip await_pod_completion when the event is 'timeout' due to the pod can hang
            # on the ErrImagePull or ContainerCreating step and it will never complete
            if event["status"] != "timeout":
                try:
                    self.pod = self.pod_manager.await_pod_completion(
                        self.pod, istio_enabled, self.base_container_name, self.do_xcom_push
                    )
                except ApiException as e:
                    if e.status == 404:
                        self.pod = None
                        self.log.warning(
                            "Pod not found while waiting for completion. The last status was %r",
                            event["status"],
                        )
                    else:
                        raise e
            if self.pod is not None:
                self.post_complete_action(
                    pod=self.pod,
                    remote_pod=self.pod,
                    context=context,
                    result=result,
                )
                cleaned_up = True
        finally:
            if not cleaned_up:
                self._delete_connection_secrets()

    def _push_xcom_with_fan_out(self, ti: Any, value: Any) -> None:
        """
        Push ``return_value`` and, when ``multiple_outputs`` is set, also fan a dict out per key.

        Mirrors the task runner's ``_push_xcom_if_needed`` so the failure-path manual pushes
        in ``cleanup`` (sync) and ``trigger_reentry`` (async) honour ``multiple_outputs`` —
        previously they pushed only ``return_value``, silently dropping per-key fan-out.
        On success both paths return the value and let the runner perform the push instead.
        """
        if value is None:
            return
        if self.multiple_outputs:
            if not isinstance(value, Mapping):
                raise TypeError(
                    f"Returned output was type {type(value)} expected dictionary for multiple_outputs"
                )
            for key in value:
                if not isinstance(key, str):
                    raise TypeError(
                        "Returned dictionary keys must be strings when using "
                        f"multiple_outputs, found {key} ({type(key)}) instead"
                    )
            for k, v in value.items():
                ti.xcom_push(k, v)
        ti.xcom_push(XCOM_RETURN_KEY, value)

    @tenacity.retry(
        stop=tenacity.stop_after_attempt(3),
        wait=tenacity.wait_exponential(max=15),
        retry=tenacity.retry_if_exception_type((HTTPError, ApiException)),
        before_sleep=tenacity.before_sleep_log(log, logging.WARNING),
        reraise=True,
    )
    def _write_logs(self, pod: k8s.V1Pod, follow: bool = False, since_time: DateTime | None = None) -> None:
        since_seconds = None
        if since_time:
            try:
                if isinstance(since_time, str):  # against interface spec but accept string as safeguard
                    since_time = pendulum.parse(since_time.replace("Z", "+00:00"))
                since_seconds = math.ceil(
                    (datetime.datetime.now(tz=datetime.UTC) - since_time).total_seconds()
                )
            except (TypeError, ValueError):
                self.log.warning(
                    "Error calculating since_seconds with since_time %s. Using None instead.",
                    since_time,
                )
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        logs = cast(
            "HTTPResponse",
            self.client.read_namespaced_pod_log(
                name=cast("str", metadata.name),
                namespace=cast("str", metadata.namespace),
                container=self.base_container_name,
                follow=follow,
                timestamps=False,
                since_seconds=since_seconds,
                _preload_content=False,
            ),
        )
        for raw_line in logs:
            line = raw_line.decode("utf-8", errors="backslashreplace").rstrip("\n")
            if line:
                self.log.info("[%s] logs: %s", self.base_container_name, line)

    def post_complete_action(
        self,
        *,
        pod: k8s.V1Pod | None,
        remote_pod: k8s.V1Pod | None,
        context: Context,
        result: dict | None,
        **kwargs,
    ) -> None:
        """Actions that must be done after operator finishes logic of the deferrable_execution."""
        self.cleanup(
            pod=pod,
            remote_pod=remote_pod,
            xcom_result=result,
            context=context,
        )
        # A pod kept after execution_timeout is still running for the retry to reattach to, so the
        # cleanup callbacks wait for the try that actually cleans it up.
        if self._keep_pod_after_timeout:
            return
        for callback in self.callbacks:
            callback.on_pod_cleanup(
                pod=pod, client=self.client, mode=ExecutionMode.SYNC, operator=self, context=context
            )

    def cleanup(
        self,
        pod: k8s.V1Pod | None,
        remote_pod: k8s.V1Pod | None,
        xcom_result: dict | None = None,
        context: Context | None = None,
    ) -> None:
        # Connection-derived secrets must be removed even when the pod was never created (e.g.
        # pod creation failed) or cleanup already ran in on_kill(); the tracking list makes this
        # idempotent.
        self._delete_connection_secrets()

        # Skip cleaning the pod in the following scenarios.
        # 1. If a task got marked as failed, "on_kill" method would be called and the pod will be cleaned up
        # there. Cleaning it up again will raise an exception (which might cause retry).
        # 2. remote pod is null (ex: pod creation failed)
        if self._killed or not remote_pod:
            return

        if self._keep_pod_after_timeout:
            self.log.info(
                "Task interrupted by execution_timeout and on_kill_action is %r, keeping pod %s "
                "so the next try can reattach.",
                self.on_kill_action.value,
                cast("k8s.V1ObjectMeta", remote_pod.metadata).name,
            )
            return

        istio_enabled = self.is_istio_enabled(remote_pod)
        pod_phase = (
            cast("k8s.V1PodStatus", remote_pod.status).phase if hasattr(remote_pod, "status") else None
        )

        should_keep = self.on_finish_action in {
            OnFinishAction.KEEP_POD,
            OnFinishAction.DELETE_ACTIVE_POD,
        }

        # if the pod fails or success, but we don't want to delete it
        if pod_phase != PodPhase.SUCCEEDED or should_keep:
            self.patch_already_checked(remote_pod, reraise=False)

        if istio_enabled or self.do_xcom_push:
            failed = not container_is_succeeded(remote_pod, self.base_container_name)
        else:
            failed = pod_phase != PodPhase.SUCCEEDED

        if failed:
            if self.do_xcom_push and context:
                # Ensure that existing XCom is pushed even in case of failure
                self._push_xcom_with_fan_out(context["ti"], xcom_result)

            if self.log_events_on_failure:
                self._read_pod_container_states(pod, reraise=False)
                self._read_pod_events(pod, reraise=False)

        self.process_pod_deletion(remote_pod, reraise=False)

        if self.skip_on_exit_code:
            container_statuses = (
                remote_pod.status.container_statuses if remote_pod and remote_pod.status else None
            ) or []
            base_container_status = next(
                (x for x in container_statuses if x.name == self.base_container_name), None
            )
            exit_code = (
                base_container_status.state.terminated.exit_code
                if base_container_status
                and base_container_status.state
                and base_container_status.state.terminated
                else None
            )
            if exit_code in self.skip_on_exit_code:
                raise AirflowSkipException(
                    f"Pod {pod and cast('k8s.V1ObjectMeta', pod.metadata).name} returned exit code {exit_code}. Skipping."
                )

        if failed:
            error_message = get_container_termination_message(remote_pod, self.base_container_name)
            raise AirflowException(
                "\n".join(
                    filter(
                        None,
                        [
                            f"Pod {pod and cast('k8s.V1ObjectMeta', pod.metadata).name} returned a failure.",
                            error_message if isinstance(error_message, str) else None,
                            f"remote_pod: {remote_pod}" if self.log_pod_spec_on_failure else None,
                        ],
                    )
                )
            )

    def _read_pod_events(self, pod, *, reraise=True) -> None:
        """Will fetch and emit events from pod."""
        with _optionally_suppress(reraise=reraise):
            for event in self.pod_manager.read_pod_events(pod).items:
                if event.type == PodEventType.WARNING.value:
                    self.log.warning("Pod Event: %s - %s", event.reason, event.message)
                else:
                    # events.k8s.io/v1 at this stage will always be Normal
                    self.log.info("Pod Event: %s - %s", event.reason, event.message)

    def _read_pod_container_states(self, pod, *, reraise=True) -> None:
        """Log detailed container states of pod for debugging."""
        with _optionally_suppress(reraise=reraise):
            remote_pod = self.pod_manager.read_pod(pod)
            pod_phase = getattr(remote_pod.status, "phase", None)
            pod_reason = getattr(remote_pod.status, "reason", None)
            self.log.info("Pod phase: %s, reason: %s", pod_phase, pod_reason)

            container_statuses = [
                *(getattr(remote_pod.status, "init_container_statuses", None) or []),
                *(getattr(remote_pod.status, "container_statuses", None) or []),
            ]
            for status in container_statuses:
                name = status.name
                state = status.state
                if state.terminated:
                    level = self.log.error if state.terminated.exit_code != 0 else self.log.info
                    level(
                        "Container '%s': state='TERMINATED', reason='%s', exit_code=%s, message='%s'",
                        name,
                        state.terminated.reason,
                        state.terminated.exit_code,
                        state.terminated.message,
                    )
                elif state.waiting:
                    self.log.warning(
                        "Container '%s': state='WAITING', reason='%s', message='%s'",
                        name,
                        state.waiting.reason,
                        state.waiting.message,
                    )
                elif state.running:
                    self.log.info(
                        "Container '%s': state='RUNNING', started_at=%s",
                        name,
                        state.running.started_at,
                    )

    def is_istio_enabled(self, pod: V1Pod) -> bool:
        """Check if istio is enabled for the namespace of the pod by inspecting the namespace labels."""
        if not pod:
            return False

        try:
            remote_pod = self.pod_manager.read_pod(pod)
        except ApiException as e:
            if e.status == 404:
                # Pod was likely GC'd between the trigger firing and re-entry
                metadata = cast("k8s.V1ObjectMeta", pod.metadata)
                log.warning(
                    "Pod %s/%s not found during istio check.",
                    metadata.namespace,
                    metadata.name,
                )
                return False
            raise e

        return any(
            container.name == self.ISTIO_CONTAINER_NAME
            for container in cast("k8s.V1PodSpec", remote_pod.spec).containers
        )

    def kill_istio_sidecar(self, pod: V1Pod) -> None:
        command = "/bin/sh -c 'curl -fsI -X POST http://localhost:15020/quitquitquit'"
        command_to_container = shlex.split(command)
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        resp = stream(
            self.client.connect_get_namespaced_pod_exec,
            name=metadata.name,
            namespace=metadata.namespace,
            container=self.ISTIO_CONTAINER_NAME,
            command=command_to_container,
            stderr=True,
            stdin=True,
            stdout=True,
            tty=False,
            _preload_content=False,
        )
        output = []
        while resp.is_open():
            if resp.peek_stdout():
                output.append(resp.read_stdout())

        resp.close()
        output_str = "".join(output)
        self.log.info("Output of curl command to kill istio: %s", output_str)
        resp.close()
        if self.KILL_ISTIO_PROXY_SUCCESS_MSG not in output_str:
            raise AirflowException(f"Error while deleting istio-proxy sidecar: {output_str}")

    def process_pod_deletion(self, pod: k8s.V1Pod, *, reraise=True) -> bool:
        with _optionally_suppress(reraise=reraise):
            if pod is not None:
                status = cast("k8s.V1PodStatus", pod.status)
                should_delete_pod = (
                    (self.on_finish_action == OnFinishAction.DELETE_POD)
                    or (
                        self.on_finish_action == OnFinishAction.DELETE_SUCCEEDED_POD
                        and (
                            status.phase == PodPhase.SUCCEEDED
                            or container_is_succeeded(pod, self.base_container_name)
                        )
                    )
                    or (
                        self.on_finish_action == OnFinishAction.DELETE_ACTIVE_POD
                        and (status.phase == PodPhase.RUNNING or status.phase == PodPhase.PENDING)
                    )
                )

                if should_delete_pod:
                    self.log.info("Deleting pod: %s", cast("k8s.V1ObjectMeta", pod.metadata).name)
                    self.pod_manager.delete_pod(pod)
                    return True
                self.log.info("Skipping deleting pod: %s", cast("k8s.V1ObjectMeta", pod.metadata).name)

        return False

    def _build_find_pod_label_selector(self, context: Context | None = None, *, exclude_checked=True) -> str:
        labels = {
            **self.labels,
            **self._get_ti_pod_labels(context, include_try_number=False),
        }
        labels = _normalize_labels_dict(labels)
        label_strings = [f"{label_id}={label}" for label_id, label in sorted(labels.items())]
        labels_value = ",".join(label_strings)
        if exclude_checked:
            labels_value = f"{labels_value},{self.POD_CHECKED_KEY}!=True"
        labels_value = f"{labels_value},!airflow-worker"
        return labels_value

    @staticmethod
    def _set_name(name: str | None) -> str | None:
        if name is not None:
            validate_key(name, max_length=220)
            return re.sub(r"[^a-z0-9-]+", "-", name.lower())
        return None

    def patch_already_checked(self, pod: k8s.V1Pod, *, reraise=True):
        """Add an "already checked" label to ensure we don't reattach on retries."""
        with _optionally_suppress(reraise=reraise):

            @generic_api_retry
            def _patch_with_retry():
                metadata = cast("k8s.V1ObjectMeta", pod.metadata)
                self.client.patch_namespaced_pod(
                    name=cast("str", metadata.name),
                    namespace=cast("str", metadata.namespace),
                    body={"metadata": {"labels": {self.POD_CHECKED_KEY: "True"}}},
                )

            _patch_with_retry()

    def on_kill(self) -> None:
        self._killed = True
        self._delete_connection_secrets()
        if self.on_kill_action == OnKillAction.KEEP_POD:
            self.log.info(
                "Skipping pod deletion since on_kill_action is set to %r.", self.on_kill_action.value
            )
            return
        if self.pod:
            pod = self.pod
            metadata = cast("k8s.V1ObjectMeta", pod.metadata)
            kwargs: dict[str, Any] = {
                "name": metadata.name,
                "namespace": metadata.namespace,
            }
            if self.termination_grace_period is not None:
                kwargs.update(grace_period_seconds=self.termination_grace_period)

            @generic_api_retry
            def _delete_with_retry():
                self.client.delete_namespaced_pod(**kwargs)

            try:
                _delete_with_retry()
            except kubernetes.client.exceptions.ApiException:
                self.log.exception(
                    "Unable to delete pod %s", cast("k8s.V1ObjectMeta", self.pod.metadata).name
                )

    def _materialize_connection_secret(
        self, connection_secret: KubernetesConnectionSecret, *, namespace: str, dry_run: bool
    ) -> None:
        """
        Create the Kubernetes secret backing a single ``KubernetesConnectionSecret``.

        The generated secret is named like the pod (dag id, task id and a random suffix) and its
        name is set on ``connection_secret`` so it can be attached to the pod like any other
        ``Secret``. Unless this is a dry run, the connection is read and the secret is created,
        and its name is tracked so it can be deleted when the pod's lifecycle ends.

        :param connection_secret: The connection-backed secret to materialize.
        :param namespace: Namespace in which to create the Kubernetes secret.
        :param dry_run: If True, only generate the secret name without calling the Kubernetes API.
        """
        secret_name = create_unique_id(
            dag_id=self.dag_id, task_id=self.task_id, max_length=SECRET_NAME_MAX_LENGTH
        )
        connection_secret.secret = secret_name
        if dry_run:
            return

        connection = BaseHook.get_connection(connection_secret.conn_id)
        k8s_secret = k8s.V1Secret(
            metadata=k8s.V1ObjectMeta(name=secret_name, namespace=namespace),
            string_data={connection_secret.key: connection.get_uri()},
        )

        @generic_api_retry
        def _create_with_retry():
            self.client.create_namespaced_secret(namespace=namespace, body=k8s_secret)

        _create_with_retry()
        self._created_connection_secrets.append((namespace, secret_name))

    def _delete_connection_secrets(self) -> None:
        """Delete the Kubernetes secrets created for this task's connection secrets."""
        for namespace, secret_name in self._created_connection_secrets:

            @generic_api_retry
            def _delete_with_retry(namespace=namespace, secret_name=secret_name):
                self.client.delete_namespaced_secret(name=secret_name, namespace=namespace)

            try:
                _delete_with_retry()
            except ApiException:
                self.log.exception(
                    "Unable to delete Kubernetes secret %s generated from a connection", secret_name
                )
        self._created_connection_secrets.clear()

    def build_pod_request_obj(self, context: Context | None = None, *, dry_run: bool = False) -> k8s.V1Pod:
        """
        Return V1Pod object based on pod template file, full pod spec, and other operator parameters.

        The V1Pod attributes are derived (in order of precedence) from operator params, full pod spec, pod
        template file.

        :param dry_run: if True, skip anything that requires a live Kubernetes API client
            (e.g. determining whether the hook is running in-cluster), since dry runs must not
            require kube credentials or config to be available.
        """
        self.log.debug("Creating pod for KubernetesPodOperator task %s", self.task_id)

        self.env_vars = convert_env_vars_or_raise_error(self.env_vars) if self.env_vars else []
        if self.pod_runtime_info_envs:
            self.env_vars.extend(self.pod_runtime_info_envs)
        env_from = [*self.env_from, *(convert_configmap(c) for c in self.configmaps)]
        volume_mounts = [convert_volume_mount(v) for v in self.volume_mounts]
        volumes = [convert_volume(volume) for volume in self.volumes]

        if self.pod_template_file:
            self.log.debug("Pod template file found, will parse for base pod")
            pod_template = pod_generator.PodGenerator.deserialize_model_file(self.pod_template_file)
            if self.full_pod_spec:
                pod_template = PodGenerator.reconcile_pods(pod_template, self.full_pod_spec)
        elif self.pod_template_dict:
            self.log.debug("Pod template dict found, will parse for base pod")
            pod_template = pod_generator.PodGenerator.deserialize_model_dict(self.pod_template_dict)
            if self.full_pod_spec:
                pod_template = PodGenerator.reconcile_pods(pod_template, self.full_pod_spec)
        elif self.full_pod_spec:
            pod_template = self.full_pod_spec
        else:
            pod_template = k8s.V1Pod(metadata=k8s.V1ObjectMeta())

        pod = k8s.V1Pod(
            api_version="v1",
            kind="Pod",
            metadata=k8s.V1ObjectMeta(
                namespace=self.namespace,
                labels=_normalize_labels_dict(self.labels),
                name=self.name,
                annotations=self.annotations,
            ),
            spec=k8s.V1PodSpec(
                runtime_class_name=self.runtime_class_name,
                node_selector=self.node_selector,
                affinity=k8s.V1Affinity.model_validate(self.affinity) if self.affinity else None,
                tolerations=self.tolerations,
                init_containers=self.init_containers,
                host_aliases=self.host_aliases,
                containers=[
                    k8s.V1Container(
                        image=self.image,
                        name=self.base_container_name,
                        command=self.cmds,
                        ports=self.ports,
                        image_pull_policy=self.image_pull_policy,
                        resources=self.container_resources,
                        volume_mounts=volume_mounts,
                        args=self.arguments,
                        env=self.env_vars,
                        env_from=env_from,
                        security_context=(
                            k8s.V1SecurityContext.model_validate(self.container_security_context)
                            if self.container_security_context
                            else None
                        ),
                        termination_message_policy=self.termination_message_policy,
                    )
                ],
                image_pull_secrets=self.image_pull_secrets,
                service_account_name=self.service_account_name,
                automount_service_account_token=self.automount_service_account_token,
                host_network=self.hostnetwork,
                hostname=self.hostname,
                subdomain=self.subdomain,
                security_context=(
                    k8s.V1PodSecurityContext.model_validate(self.security_context)
                    if self.security_context
                    else None
                ),
                dns_policy=self.dnspolicy,
                dns_config=self.dns_config,
                scheduler_name=self.schedulername,
                restart_policy="Never",
                priority_class_name=self.priority_class_name,
                volumes=volumes,
                active_deadline_seconds=self.active_deadline_seconds,
                termination_grace_period_seconds=self.termination_grace_period,
            ),
        )

        pod = PodGenerator.reconcile_pods(pod_template, pod)

        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        if not metadata.name:
            metadata.name = create_unique_id(
                task_id=self.task_id, unique=self.random_name_suffix, max_length=POD_NAME_MAX_LENGTH
            )
        elif self.random_name_suffix:
            # user has supplied pod name, we're just adding suffix
            metadata.name = add_unique_suffix(name=metadata.name)

        if not metadata.namespace:
            hook_namespace = self.hook.get_namespace()
            pod_namespace = self.namespace or hook_namespace or self._incluster_namespace or "default"
            metadata.namespace = pod_namespace

        for secret in self.secrets:
            self.log.debug("Adding secret to task %s", self.task_id)
            pod = secret.attach_to_pod(pod)
        for connection_secret in self.connection_secrets:
            self.log.debug("Adding connection-derived secret to task %s", self.task_id)
            self._materialize_connection_secret(
                connection_secret, namespace=cast("str", metadata.namespace), dry_run=dry_run
            )
            pod = connection_secret.attach_to_pod(pod)
        if self.do_xcom_push:
            self.log.debug("Adding xcom sidecar to task %s", self.task_id)
            pod = xcom_sidecar.add_xcom_sidecar(
                pod,
                sidecar_container_image=self.hook.get_xcom_sidecar_container_image(),
                sidecar_container_resources=self.hook.get_xcom_sidecar_container_resources(),
                sidecar_container_security_context=(
                    self.xcom_sidecar_container_security_context
                    if self.xcom_sidecar_container_security_context is not None
                    else self.hook.get_xcom_sidecar_container_security_context()
                ),
            )

        labels = self._get_ti_pod_labels(context)
        metadata = cast("k8s.V1ObjectMeta", pod.metadata)
        self.log.info("Building pod %s with labels: %s", metadata.name, labels)

        # Merge Pod Identifying labels with labels passed to operator
        pod_labels = cast("dict[str, str]", metadata.labels)
        pod_labels.update(labels)
        # Add Airflow Version to the label
        # And a label to identify that pod is launched by KubernetesPodOperator
        pod_labels.update({"airflow_version": airflow_version.replace("+", "-")})
        if not dry_run:
            # self.hook.is_in_cluster instantiates a Kubernetes API client, which requires
            # kube credentials/config to be available and must be skipped during a dry run.
            pod_labels["airflow_kpo_in_cluster"] = str(self.hook.is_in_cluster)
        pod_mutation_hook(pod)
        return pod

    def dry_run(self) -> None:
        """
        Print out the pod definition that would be created by this operator.

        Does not include labels specific to the task instance (since there isn't
        one in a dry_run) and excludes all empty elements.
        """
        pod = self.build_pod_request_obj(dry_run=True)
        print(yaml.dump(prune_dict(pod.to_dict(), mode="strict")))

    def process_duplicate_label_pods(self, pod_list: list[k8s.V1Pod]) -> k8s.V1Pod:
        """
        Patch or delete the existing pod with duplicate labels.

        This is to handle an edge case that can happen only if reattach_on_restart
        flag is False, and the previous run attempt has failed because the task
        process has been killed externally by the cluster or another process.

        If the task process is killed externally, it breaks the code execution and
        immediately exists the task. As a result the pod created in the previous attempt
        will not be properly deleted or patched by cleanup() method.

        Return the newly created pod to be used for the next run attempt.
        """
        new_pod = pod_list.pop(self._get_most_recent_pod_index(pod_list))
        old_pod = pod_list[0]
        self.patch_already_checked(old_pod, reraise=False)
        if self.on_finish_action == OnFinishAction.DELETE_POD:
            self.process_pod_deletion(old_pod)
        return new_pod

    def _get_most_recent_pod_index(self, pod_list: list[k8s.V1Pod]) -> int:
        """Loop through a list of V1Pod objects and get the index of the most recent one."""
        pod_start_times: list[datetime.datetime | None] = [
            cast("dict[str, Any]", pod.to_dict().get("status")).get("start_time") for pod in pod_list
        ]
        if not all(pod_start_times):
            self.log.info(
                "Unable to determine most recent pod using start_time (some pods have not started yet). Falling back to creation_timestamp from pod metadata."
            )
            pod_start_times = [
                pod.to_dict()
                .get("metadata", {})
                .get("creation_timestamp", datetime.datetime.now(tz=datetime.UTC))
                for pod in pod_list
            ]
        most_recent_start_time = max(cast("list[datetime.datetime]", pod_start_times))
        return pod_start_times.index(most_recent_start_time)


class _optionally_suppress(AbstractContextManager):
    """
    Returns context manager that will swallow and log exceptions.

    By default swallows descendents of Exception, but you can provide other classes through
    the vararg ``exceptions``.

    Suppression behavior can be disabled with reraise=True.

    :meta private:
    """

    def __init__(self, *exceptions, reraise: bool = False) -> None:
        self._exceptions = exceptions or (Exception,)
        self.reraise = reraise
        self.exception = None

    def __enter__(self):
        return self

    def __exit__(self, exctype, excinst, exctb) -> bool:
        error = exctype is not None
        matching_error = error and issubclass(exctype, self._exceptions)
        if (error and not matching_error) or (matching_error and self.reraise):
            return False
        if matching_error:
            self.exception = excinst
            logger = logging.getLogger(__name__)
            logger.exception(excinst)
        return True


def _normalize_labels_dict(labels: dict) -> dict:
    """Return a copy of the labels dict with all None values replaced by empty strings."""
    return {k: ("" if v is None else v) for k, v in labels.items()}
