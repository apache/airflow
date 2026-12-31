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
import os
import tempfile
from collections.abc import AsyncGenerator
from functools import cached_property, wraps
from time import sleep
from typing import TYPE_CHECKING, Any, Protocol, cast

import aiofiles
import requests
from kubernetes import client, config, utils, watch
from kubernetes.client.models import V1Deployment
from kubernetes.config import ConfigException
from kubernetes_asyncio import client as async_client, config as async_config, watch as async_watch
from kubernetes_asyncio.client.rest import RESTResponse

from airflow.models import Connection
from airflow.providers.cncf.kubernetes.exceptions import KubernetesApiPermissionError
from airflow.providers.cncf.kubernetes.kube_client import (
    _disable_verify_ssl,
    _TimeoutAsyncK8sApiClient,
    _TimeoutK8sApiClient,
)
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import (
    API_RETRIES,
    API_RETRY_WAIT_MAX,
    API_RETRY_WAIT_MIN,
    TRANSIENT_CONNECTION_ERRORS,
    _get_retry_after_seconds,
    _should_retry_api,
    generic_api_retry,
)
from airflow.providers.cncf.kubernetes.utils.container import (
    container_is_completed,
    container_is_running,
)
from airflow.providers.common.compat.connection import get_async_connection
from airflow.providers.common.compat.sdk import AirflowException, AirflowNotFoundException, BaseHook
from airflow.utils import yaml

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator

    from aiohttp import ClientResponse
    from kubernetes.client import V1JobList
    from kubernetes.client.models import V1Job, V1Pod
    from pydantic import BaseModel

LOADING_KUBE_CONFIG_FILE_RESOURCE = "Loading Kubernetes configuration file kube_config from {}..."

JOB_FINAL_STATUS_CONDITION_TYPES = {
    "Complete",
    "Failed",
}

JOB_STATUS_CONDITION_TYPES = JOB_FINAL_STATUS_CONDITION_TYPES | {"Suspended"}

# Hoisted out of the ``except`` clause in watch_pod_events: mypy rejects star-unpacking a tuple
# of exception types inside an except expression.
WATCH_RETRYABLE_ERRORS: tuple[type[Exception], ...] = (
    async_client.exceptions.ApiException,
    *TRANSIENT_CONNECTION_ERRORS,
)


def _raise_for_watch_status(list_func):
    """
    Wrap a list call for ``Watch.stream`` so a non-2xx response raises with its own headers.

    ``Watch.stream`` passes ``_preload_content=False``, which skips the client's status check, and
    ``Watch`` then raises an ``ApiException`` built from the Status body alone. That exception has
    no headers, so a 429's ``Retry-After`` would never reach the reconnect loop.

    ``wraps`` is required: ``Watch`` reads the list call's docstring to find its return type.
    """

    @wraps(list_func)
    async def call(*args, **kwargs):
        response = await list_func(*args, **kwargs)
        if not 200 <= response.status <= 299:
            body = await response.read()
            response.release()
            raise async_client.ApiException(http_resp=RESTResponse(response, body))
        return response

    return call


def _load_body_to_dict(body: str) -> dict:
    try:
        body_dict = yaml.safe_load(body)
    except yaml.YAMLError as e:
        raise AirflowException(f"Exception when loading resource definition: {e}\n")
    return body_dict


class PodOperatorHookProtocol(Protocol):
    """
    Protocol to define methods relied upon by KubernetesPodOperator.

    Subclasses of KubernetesPodOperator, such as GKEStartPodOperator, may use
    hooks that don't extend KubernetesHook.  We use this protocol to document the
    methods used by KPO and ensure that these methods exist on such other hooks.
    """

    @property
    def core_v1_client(self) -> client.CoreV1Api:
        """Get authenticated client object."""

    @property
    def is_in_cluster(self) -> bool:
        """Expose whether the hook is configured with ``load_incluster_config`` or not."""

    def get_pod(self, name: str, namespace: str) -> V1Pod:
        """Read pod object from kubernetes API."""

    def get_namespace(self) -> str | None:
        """Return the namespace that defined in the connection."""

    def get_xcom_sidecar_container_image(self) -> str | None:
        """Return the xcom sidecar image that defined in the connection."""

    def get_xcom_sidecar_container_resources(self) -> dict | None:
        """Return the xcom sidecar resources that defined in the connection."""

    def get_xcom_sidecar_container_security_context(self) -> dict | None:
        """Return the xcom sidecar security context that defined in the connection."""


class KubernetesHook(BaseHook, PodOperatorHookProtocol):
    """
    Creates Kubernetes API connection.

    - use in cluster configuration by using extra field ``in_cluster`` in connection
    - use custom config by providing path to the file using extra field ``kube_config_path`` in connection
    - use custom configuration by providing content of kubeconfig file via
        extra field ``kube_config`` in connection
    - use default config by providing no extras

    This hook check for configuration option in the above order. Once an option is present it will
    use this configuration.

    .. seealso::
        For more information about Kubernetes connection:
        :doc:`/connections/kubernetes`

    :param conn_id: The :ref:`kubernetes connection <howto/connection:kubernetes>`
        to Kubernetes cluster.
    :param client_configuration: Optional dictionary of client configuration params.
        Passed on to kubernetes client.
    :param cluster_context: Optionally specify a context to use (e.g. if you have multiple
        in your kubeconfig.
    :param config_file: Path to kubeconfig file.
    :param config_dict: Takes the config file as a dict.
    :param in_cluster: Set to ``True`` if running from within a kubernetes cluster.
    :param disable_verify_ssl: Set to ``True`` if SSL verification should be disabled.
    :param disable_tcp_keepalive: Set to ``True`` if you want to disable keepalive logic.
    """

    conn_name_attr = "kubernetes_conn_id"
    default_conn_name = "kubernetes_default"
    conn_type = "kubernetes"
    hook_name = "Kubernetes Cluster Connection"

    DEFAULT_NAMESPACE = "default"

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """Return connection widgets to add to connection form."""
        from flask_appbuilder.fieldwidgets import BS3PasswordFieldWidget, BS3TextFieldWidget
        from flask_babel import lazy_gettext
        from wtforms import BooleanField, PasswordField, StringField

        return {
            "in_cluster": BooleanField(lazy_gettext("In cluster configuration")),
            "kube_config_path": StringField(lazy_gettext("Kube config path"), widget=BS3TextFieldWidget()),
            "kube_config": PasswordField(
                lazy_gettext("Kube config (JSON format)"), widget=BS3PasswordFieldWidget()
            ),
            "namespace": StringField(lazy_gettext("Namespace"), widget=BS3TextFieldWidget()),
            "cluster_context": StringField(lazy_gettext("Cluster context"), widget=BS3TextFieldWidget()),
            "disable_verify_ssl": BooleanField(lazy_gettext("Disable SSL")),
            "disable_tcp_keepalive": BooleanField(lazy_gettext("Disable TCP keepalive")),
            "xcom_sidecar_container_image": StringField(
                lazy_gettext("XCom sidecar image"), widget=BS3TextFieldWidget()
            ),
            "xcom_sidecar_container_resources": StringField(
                lazy_gettext("XCom sidecar resources (JSON format)"), widget=BS3TextFieldWidget()
            ),
            "xcom_sidecar_container_security_context": StringField(
                lazy_gettext("XCom sidecar security context (JSON format)"), widget=BS3TextFieldWidget()
            ),
        }

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom field behaviour."""
        return {
            "hidden_fields": ["host", "schema", "login", "password", "port", "extra"],
            "relabeling": {},
        }

    def __init__(
        self,
        conn_id: str | None = None,
        kubernetes_conn_id: str | None = default_conn_name,
        client_configuration: client.Configuration | None = None,
        cluster_context: str | None = None,
        config_file: str | None = None,
        config_dict: dict | None = None,
        in_cluster: bool | None = None,
        disable_verify_ssl: bool | None = None,
        disable_tcp_keepalive: bool | None = None,
    ) -> None:
        super().__init__()
        self.conn_id = conn_id or kubernetes_conn_id
        self.client_configuration = client_configuration
        self.cluster_context = cluster_context
        self.config_file = config_file
        self.config_dict = config_dict
        self.in_cluster = in_cluster
        self.disable_verify_ssl = disable_verify_ssl
        self.disable_tcp_keepalive = disable_tcp_keepalive
        self._is_in_cluster: bool | None = None

    @staticmethod
    def _coalesce_param(*params):
        for param in params:
            if param is not None:
                return param

    @classmethod
    def get_connection(cls, conn_id: str) -> Connection:
        """
        Return requested connection.

        If missing and conn_id is "kubernetes_default", will return empty connection so that hook will
        default to cluster-derived credentials.
        """
        try:
            return super().get_connection(conn_id)  # type: ignore[return-value]
        except AirflowNotFoundException:
            if conn_id == cls.default_conn_name:
                return Connection(conn_id=cls.default_conn_name)
            raise

    @cached_property
    def conn_extras(self):
        if self.conn_id:
            connection = self.get_connection(self.conn_id)
            extras = connection.extra_dejson
        else:
            extras = {}
        return extras

    def _get_field(self, field_name):
        """
        Handle backcompat for extra fields.

        Prior to Airflow 2.3, in order to make use of UI customizations for extra fields,
        we needed to store them with the prefix ``extra__kubernetes__``. This method
        handles the backcompat, i.e. if the extra dict contains prefixed fields.
        """
        if field_name.startswith("extra__"):
            raise ValueError(
                f"Got prefixed name {field_name}; please remove the 'extra__kubernetes__' prefix "
                f"when using this method."
            )
        if field_name in self.conn_extras:
            return self.conn_extras[field_name] or None
        prefixed_name = f"extra__kubernetes__{field_name}"
        return self.conn_extras.get(prefixed_name) or None

    def get_conn(self) -> client.ApiClient:
        """Return kubernetes api session for use with requests."""
        in_cluster = self._coalesce_param(self.in_cluster, self._get_field("in_cluster"))
        cluster_context = self._coalesce_param(self.cluster_context, self._get_field("cluster_context"))
        kubeconfig_path = self._coalesce_param(self.config_file, self._get_field("kube_config_path"))
        kubeconfig = self._get_field("kube_config")
        num_selected_configuration = sum(
            1 for o in [in_cluster, kubeconfig, kubeconfig_path, self.config_dict] if o
        )

        if num_selected_configuration > 1:
            raise AirflowException(
                "Invalid connection configuration. Options config_file/kube_config_path, "
                "kube_config, in_cluster, and config_dict are mutually exclusive. "
                "You can only use one option at a time."
            )

        disable_verify_ssl = self._coalesce_param(
            self.disable_verify_ssl, _get_bool(self._get_field("disable_verify_ssl"))
        )
        disable_tcp_keepalive = self._coalesce_param(
            self.disable_tcp_keepalive, _get_bool(self._get_field("disable_tcp_keepalive"))
        )

        if disable_verify_ssl is True:
            _disable_verify_ssl()
        enable_tcp_keepalive = disable_tcp_keepalive is not True

        if in_cluster:
            self.log.debug("loading kube_config from: in_cluster configuration")
            self._is_in_cluster = True
            config.load_incluster_config()
            return _TimeoutK8sApiClient(
                configuration=self.client_configuration,
                disable_verify_ssl=disable_verify_ssl is True,
                enable_tcp_keepalive=enable_tcp_keepalive,
            )

        if kubeconfig_path is not None:
            self.log.debug("loading kube_config from: %s", kubeconfig_path)
            self._is_in_cluster = False
            config.load_kube_config(
                config_file=kubeconfig_path,
                client_configuration=self.client_configuration,
                context=cluster_context,
            )
            return _TimeoutK8sApiClient(
                configuration=self.client_configuration,
                disable_verify_ssl=disable_verify_ssl is True,
                enable_tcp_keepalive=enable_tcp_keepalive,
            )

        if kubeconfig is not None:
            with tempfile.NamedTemporaryFile() as temp_config:
                self.log.debug("loading kube_config from: connection kube_config")
                if isinstance(kubeconfig, dict):
                    kubeconfig = json.dumps(kubeconfig)
                temp_config.write(kubeconfig.encode())
                temp_config.flush()
                self._is_in_cluster = False
                config.load_kube_config(
                    config_file=temp_config.name,
                    client_configuration=self.client_configuration,
                    context=cluster_context,
                )
            return _TimeoutK8sApiClient(
                configuration=self.client_configuration,
                disable_verify_ssl=disable_verify_ssl is True,
                enable_tcp_keepalive=enable_tcp_keepalive,
            )

        if self.config_dict:
            self.log.debug(LOADING_KUBE_CONFIG_FILE_RESOURCE.format("config dictionary"))
            self._is_in_cluster = False
            config.load_kube_config_from_dict(
                config_dict=self.config_dict,
                client_configuration=self.client_configuration,
                context=cluster_context,
            )
            return _TimeoutK8sApiClient(
                configuration=self.client_configuration,
                disable_verify_ssl=disable_verify_ssl is True,
                enable_tcp_keepalive=enable_tcp_keepalive,
            )

        return self._get_default_client(
            cluster_context=cluster_context,
            disable_verify_ssl=disable_verify_ssl,
            enable_tcp_keepalive=enable_tcp_keepalive,
        )

    def _get_default_client(
        self,
        *,
        cluster_context: str | None = None,
        disable_verify_ssl: bool | None = None,
        enable_tcp_keepalive: bool = False,
    ) -> client.ApiClient:
        # if we get here, then no configuration has been supplied
        # we should try in_cluster since that's most likely
        # but failing that just load assuming a kubeconfig file
        # in the default location
        try:
            config.load_incluster_config(client_configuration=self.client_configuration)
            self._is_in_cluster = True
        except ConfigException:
            self.log.debug("loading kube_config from: default file")
            self._is_in_cluster = False
            config.load_kube_config(
                client_configuration=self.client_configuration,
                context=cluster_context,
            )
        return _TimeoutK8sApiClient(
            configuration=self.client_configuration,
            disable_verify_ssl=disable_verify_ssl is True,
            enable_tcp_keepalive=enable_tcp_keepalive,
        )

    @property
    def is_in_cluster(self) -> bool:
        """Expose whether the hook is configured with ``load_incluster_config`` or not."""
        if self._is_in_cluster is not None:
            return self._is_in_cluster
        self.api_client  # so we can determine if we are in_cluster or not
        if TYPE_CHECKING:
            assert self._is_in_cluster is not None
        return self._is_in_cluster

    @cached_property
    def api_client(self) -> client.ApiClient:
        """Cached Kubernetes API client."""
        return self.get_conn()

    @cached_property
    def core_v1_client(self) -> client.CoreV1Api:
        return client.CoreV1Api(api_client=self.api_client)

    @cached_property
    def apps_v1_client(self) -> client.AppsV1Api:
        return client.AppsV1Api(api_client=self.api_client)

    @cached_property
    def custom_object_client(self) -> client.CustomObjectsApi:
        return client.CustomObjectsApi(api_client=self.api_client)

    @cached_property
    def batch_v1_client(self) -> client.BatchV1Api:
        return client.BatchV1Api(api_client=self.api_client)

    def create_custom_object(
        self, group: str, version: str, plural: str, body: str | dict, namespace: str | None = None
    ):
        """
        Create custom resource definition object in Kubernetes.

        :param group: api group
        :param version: api version
        :param plural: api plural
        :param body: crd object definition
        :param namespace: kubernetes namespace
        """
        api: client.CustomObjectsApi = self.custom_object_client

        if isinstance(body, str):
            body_dict = _load_body_to_dict(body)
        else:
            body_dict = body

        response = api.create_namespaced_custom_object(
            group=group,
            version=version,
            namespace=namespace or self.get_namespace() or self.DEFAULT_NAMESPACE,
            plural=plural,
            body=body_dict,
        )

        self.log.debug("Response: %s", response)
        return response

    @generic_api_retry
    def get_custom_object(
        self, group: str, version: str, plural: str, name: str, namespace: str | None = None
    ):
        """
        Get custom resource definition object from Kubernetes.

        :param group: api group
        :param version: api version
        :param plural: api plural
        :param name: crd object name
        :param namespace: kubernetes namespace
        """
        api = client.CustomObjectsApi(self.api_client)
        response = api.get_namespaced_custom_object(
            group=group,
            version=version,
            namespace=namespace or self.get_namespace() or self.DEFAULT_NAMESPACE,
            plural=plural,
            name=name,
        )
        return response

    @generic_api_retry
    def delete_custom_object(
        self, group: str, version: str, plural: str, name: str, namespace: str | None = None, **kwargs
    ):
        """
        Delete custom resource definition object from Kubernetes.

        :param group: api group
        :param version: api version
        :param plural: api plural
        :param name: crd object name
        :param namespace: kubernetes namespace
        """
        api = client.CustomObjectsApi(self.api_client)
        return api.delete_namespaced_custom_object(
            group=group,
            version=version,
            namespace=namespace or self.get_namespace() or self.DEFAULT_NAMESPACE,
            plural=plural,
            name=name,
            **kwargs,
        )

    def get_namespace(self) -> str | None:
        """Return the namespace that defined in the connection."""
        if self.conn_id:
            return self._get_field("namespace")
        return None

    def get_xcom_sidecar_container_image(self):
        """Return the xcom sidecar image that defined in the connection."""
        return self._get_field("xcom_sidecar_container_image")

    def get_xcom_sidecar_container_resources(self):
        """Return the xcom sidecar resources that defined in the connection."""
        field = self._get_field("xcom_sidecar_container_resources")
        if not field:
            return None
        return json.loads(field)

    def get_xcom_sidecar_container_security_context(self):
        """Return the xcom sidecar security context that defined in the connection."""
        field = self._get_field("xcom_sidecar_container_security_context")
        if not field:
            return None
        return json.loads(field)

    def get_pod_log_stream(
        self,
        pod_name: str,
        container: str | None = "",
        namespace: str | None = None,
    ) -> tuple[watch.Watch, Generator[str, None, None]]:
        """
        Retrieve a log stream for a container in a kubernetes pod.

        :param pod_name: pod name
        :param container: container name
        :param namespace: kubernetes namespace
        """
        watcher = watch.Watch()
        return (
            watcher,
            watcher.stream(
                self.core_v1_client.read_namespaced_pod_log,
                name=pod_name,
                container=container,
                namespace=namespace or self.get_namespace() or self.DEFAULT_NAMESPACE,
            ),
        )

    def get_pod_logs(
        self,
        pod_name: str,
        container: str | None = "",
        namespace: str | None = None,
    ):
        """
        Retrieve a container's log from the specified pod.

        :param pod_name: pod name
        :param container: container name
        :param namespace: kubernetes namespace
        """
        return self.core_v1_client.read_namespaced_pod_log(
            name=pod_name,
            container=container,
            _preload_content=False,
            namespace=namespace or self.get_namespace() or self.DEFAULT_NAMESPACE,
        )

    def get_pod(self, name: str, namespace: str) -> V1Pod:
        """Read pod object from kubernetes API."""
        return self.core_v1_client.read_namespaced_pod(
            name=name,
            namespace=namespace,
        )

    def get_namespaced_pod_list(
        self,
        label_selector: str | None = "",
        namespace: str | None = None,
        watch: bool = False,
        **kwargs,
    ):
        """
        Retrieve a list of Kind pod which belong default kubernetes namespace.

        :param label_selector: A selector to restrict the list of returned objects by their labels
        :param namespace: kubernetes namespace
        :param watch: Watch for changes to the described resources and return them as a stream
        """
        return self.core_v1_client.list_namespaced_pod(
            namespace=namespace or self.get_namespace() or self.DEFAULT_NAMESPACE,
            watch=watch,
            label_selector=label_selector,
            _preload_content=False,
            **kwargs,
        )

    def get_deployment_status(
        self,
        name: str,
        namespace: str = "default",
        **kwargs,
    ) -> V1Deployment:
        """
        Get status of existing Deployment.

        :param name: Name of Deployment to retrieve
        :param namespace: Deployment namespace
        """
        return self.apps_v1_client.read_namespaced_deployment_status(
            name=name, namespace=namespace, pretty="true", **kwargs
        )

    @generic_api_retry
    def create_job(
        self,
        job: V1Job,
        **kwargs,
    ) -> V1Job:
        """
        Run Job.

        :param job: A kubernetes Job object
        """
        sanitized_job = self.batch_v1_client.api_client.sanitize_for_serialization(job)
        json_job = json.dumps(sanitized_job, indent=2)

        self.log.debug("Job Creation Request: \n%s", json_job)
        metadata = cast("client.V1ObjectMeta", job.metadata)
        try:
            resp = self.batch_v1_client.create_namespaced_job(
                body=sanitized_job, namespace=cast("str", metadata.namespace), **kwargs
            )
            self.log.debug("Job Creation Response: %s", resp)
        except Exception as e:
            self.log.exception(
                "Exception when attempting to create Namespaced Job: %s", str(json_job).replace("\n", " ")
            )
            raise e
        return resp

    @generic_api_retry
    def get_job(self, job_name: str, namespace: str) -> V1Job:
        """
        Get Job of specified name and namespace.

        :param job_name: Name of Job to fetch.
        :param namespace: Namespace of the Job.
        :return: Job object
        """
        return self.batch_v1_client.read_namespaced_job(name=job_name, namespace=namespace, pretty="true")

    @generic_api_retry
    def get_job_status(self, job_name: str, namespace: str) -> V1Job:
        """
        Get job with status of specified name and namespace.

        Reads the Job object rather than the ``jobs/status`` subresource: both return the same ``status``,
        but RBAC checks subresources separately, so this only needs ``get`` on ``jobs``.

        :param job_name: Name of Job to fetch.
        :param namespace: Namespace of the Job.
        :return: Job object
        """
        return self.batch_v1_client.read_namespaced_job(name=job_name, namespace=namespace, pretty="true")

    def wait_until_job_complete(self, job_name: str, namespace: str, job_poll_interval: float = 10) -> V1Job:
        """
        Block job of specified name and namespace until it is complete or failed.

        :param job_name: Name of Job to fetch.
        :param namespace: Namespace of the Job.
        :param job_poll_interval: Interval in seconds between polling the job status
        :return: Job object
        """
        while True:
            self.log.info("Requesting status for the job '%s' ", job_name)
            job: V1Job = self.get_job_status(job_name=job_name, namespace=namespace)
            if self.is_job_complete(job=job):
                return job
            self.log.info("The job '%s' is incomplete. Sleeping for %i sec.", job_name, job_poll_interval)
            sleep(job_poll_interval)

    @generic_api_retry
    def list_jobs_all_namespaces(self) -> V1JobList:
        """
        Get list of Jobs from all namespaces.

        :return: V1JobList object
        """
        return self.batch_v1_client.list_job_for_all_namespaces(pretty="true")

    @generic_api_retry
    def list_jobs_from_namespace(self, namespace: str) -> V1JobList:
        """
        Get list of Jobs from dedicated namespace.

        :param namespace: Namespace of the Job.
        :return: V1JobList object
        """
        return self.batch_v1_client.list_namespaced_job(namespace=namespace, pretty="true")

    def is_job_complete(self, job: V1Job | async_client.V1Job) -> bool:
        """
        Check whether the given job is complete (with success or fail).

        :return: Boolean indicating that the given job is complete.
        """
        if status := job.status:
            if conditions := status.conditions:
                if final_condition_types := list(
                    c for c in conditions if c.type in JOB_FINAL_STATUS_CONDITION_TYPES and c.status
                ):
                    s = "s" if len(final_condition_types) > 1 else ""
                    self.log.info(
                        "The job '%s' state%s: %s",
                        job.metadata.name if job.metadata else None,
                        s,
                        ", ".join(f"{c.type} at {c.last_transition_time}" for c in final_condition_types),
                    )
                    return True
        return False

    @staticmethod
    def is_job_failed(job: V1Job | async_client.V1Job) -> str | bool | None:
        """
        Check whether the given job is failed.

        :return: Error message if the job is failed, and False otherwise.
        """
        if status := job.status:
            conditions = status.conditions or []
            if fail_condition := next((c for c in conditions if c.type == "Failed" and c.status), None):
                return fail_condition.reason
        return False

    @staticmethod
    def is_job_successful(job: V1Job | async_client.V1Job) -> str | bool:
        """
        Check whether the given job is completed successfully..

        :return: Error message if the job is failed, and False otherwise.
        """
        if status := job.status:
            conditions = status.conditions or []
            return bool(next((c for c in conditions if c.type == "Complete" and c.status), None))
        return False

    @generic_api_retry
    def patch_namespaced_job(
        self, job_name: str, namespace: str, body: dict[str, Any] | list[dict[str, Any]] | BaseModel
    ) -> V1Job:
        """
        Update the specified Job.

        :param job_name: name of the Job
        :param namespace: the namespace to run within kubernetes
        :param body: json object with parameters for update
        """
        return self.batch_v1_client.patch_namespaced_job(
            name=job_name,
            namespace=namespace,
            body=body,
        )

    def apply_from_yaml_file(
        self,
        api_client: Any = None,
        yaml_file: str | None = None,
        yaml_objects: list[dict] | None = None,
        verbose: bool = False,
        namespace: str = "default",
    ):
        """
        Perform an action from a yaml file.

        :param api_client: A Kubernetes client application.
        :param yaml_file: Contains the path to yaml file.
        :param yaml_objects: List of YAML objects; used instead of reading the yaml_file.
        :param verbose: If True, print confirmation from create action. Default is False.
        :param namespace: Contains the namespace to create all resources inside. The namespace must
            preexist otherwise the resource creation will fail.
        """
        utils.create_from_yaml(
            k8s_client=api_client or self.api_client,
            yaml_objects=yaml_objects,
            yaml_file=yaml_file,
            verbose=verbose,
            namespace=namespace or self.get_namespace(),
        )

    def check_kueue_deployment_running(
        self, name: str, namespace: str, timeout: float = 300.0, polling_period_seconds: float = 2.0
    ) -> None:
        _timeout = timeout
        while _timeout > 0:
            try:
                deployment = self.get_deployment_status(name=name, namespace=namespace)
            except Exception as e:
                msg = "Exception occurred while checking for Deployment status."
                self.log.exception(msg)
                raise ValueError(msg) from e

            deployment_status = V1Deployment.to_dict(deployment)["status"]
            replicas = deployment_status["replicas"]
            ready_replicas = deployment_status["ready_replicas"]
            unavailable_replicas = deployment_status["unavailable_replicas"]
            if (
                replicas is not None
                and ready_replicas is not None
                and unavailable_replicas is None
                and replicas == ready_replicas
            ):
                return
            self.log.info("Waiting until Deployment will be ready...")
            sleep(polling_period_seconds)

            _timeout -= polling_period_seconds

        raise AirflowException("Deployment timed out")

    @staticmethod
    def get_yaml_content_from_file(kueue_yaml_url) -> list[dict]:
        """Download content of YAML file and separate it into several dictionaries."""
        response = requests.get(kueue_yaml_url, allow_redirects=True)
        if response.status_code != 200:
            raise AirflowException("Was not able to read the yaml file from given URL")

        return list(yaml.safe_load_all(response.text))

    def test_connection(self):
        try:
            conn = self.get_conn()
            version: client.VersionInfo = client.VersionApi(conn).get_code()
            return True, f"Connection successful. Version Info: {version.to_dict()}"
        except Exception as e:
            return False, str(e)


def _get_bool(val) -> bool | None:
    """Convert val to bool if can be done with certainty; if we cannot infer intention we return None."""
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        if val.strip().lower() == "true":
            return True
        if val.strip().lower() == "false":
            return False
    return None


def _split_log_bytes(raw_bytes: bytes) -> list[str]:
    return raw_bytes.decode("utf-8", errors="replace").splitlines()


class AsyncKubernetesHook(KubernetesHook):
    """
    Hook to use Kubernetes SDK asynchronously.

    Non-exec authentication reuses an API client across calls. Call ``await hook.close()``
    when finished to release its connection pool and SSL context. Pod and job triggers
    do this in their cleanup methods.
    """

    def __init__(
        self,
        config_dict: dict | None = None,
        connection_extras: dict | None = None,
        client_configuration: async_client.Configuration | None = None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)

        self.config_dict = config_dict
        self._extras: dict | None = connection_extras
        self._event_polling_fallback = False
        self._client_cacheable = False
        # Override the parent's sync-typed client_configuration with the async type.
        self.client_configuration: async_client.Configuration | None = client_configuration  # type: ignore[assignment]
        # Cached result of exec-auth detection. None means not yet detected.
        # This is to optimise and not calling _uses_exec_auth repeatedly on every _load_config() call.
        self._is_exec_auth: bool | None = None
        self._cached_kube_client: async_client.ApiClient | None = None
        self._exec_loader: async_config.kube_config.KubeConfigLoader | None = None

    def _uses_exec_auth(self, kubeconfig_data: dict, context: str | None = None) -> bool:
        """
        Detect if the active kubeconfig context uses exec-based authentication.

        Exec plugins return short-lived tokens (EKS, GKE, etc). Only the user
        tied to the active context is checked. If the active context or its user
        cannot be resolved, falls back to scanning all users and returns True if
        any use exec auth — erring on the side of not caching.
        """
        active_context = context or kubeconfig_data.get("current-context")

        active_user: str | None = None
        for ctx in kubeconfig_data.get("contexts", []):
            if ctx.get("name") == active_context:
                active_user = (ctx.get("context") or {}).get("user")
                break

        users = kubeconfig_data.get("users", [])
        if active_user is not None:
            for user in users:
                if user.get("name") == active_user:
                    return "exec" in (user.get("user") or {})
            return False

        # fallback to check all users if active context user cannot be resolved; this is a safe fallback since it errs on the side of not caching
        return any("exec" in (u.get("user") or {}) for u in users)

    async def _kubeconfig_file_uses_exec_auth(self, kubeconfig_path: str, context: str | None) -> bool:
        """Detect exec auth in the kubeconfig at ``kubeconfig_path``; an unreadable file counts as exec."""
        try:
            async with aiofiles.open(kubeconfig_path) as f:
                kubeconfig_data = yaml.safe_load(await f.read())
            return self._uses_exec_auth(kubeconfig_data, context=context)
        except Exception as exc:
            self.log.warning(
                "Error while parsing kube_config from %s to detect exec auth; "
                "continuing without caching the config: %s",
                kubeconfig_path,
                exc,
            )
            return True

    @staticmethod
    def _resolve_default_kubeconfig_path() -> str | None:
        """Return the path to the default-location kubeconfig, if it resolves to a single existing file."""
        paths = [
            os.path.expanduser(path)
            for path in async_config.KUBE_CONFIG_DEFAULT_LOCATION.split(os.pathsep)
            if path
        ]
        # kubernetes_asyncio skips the paths that do not exist, so only the surviving ones
        # decide whether the active user can be read from a single file.
        existing = [path for path in paths if os.path.exists(path)]
        if len(existing) != 1:
            return None
        return existing[0]

    async def _default_kubeconfig_uses_exec_auth(self, context: str | None) -> bool:
        """Detect exec auth in the default kubeconfig; anything but one readable file counts as exec."""
        kubeconfig_path = self._resolve_default_kubeconfig_path()
        if kubeconfig_path is None:
            # No single file to read: which user is active is kubernetes_asyncio's to decide,
            # so leave the config uncached rather than reimplementing its merge rules here.
            return True
        return await self._kubeconfig_file_uses_exec_auth(kubeconfig_path, context)

    async def _load_config(self):
        """
        Load Kubernetes configuration.

        Reload credentials on every access while retaining the client for non-exec auth.
        Exec-based auth uses a new client for each access, but keeps its kubeconfig loader, so
        the exec plugin runs again only when its token is about to expire.
        """
        if self._exec_loader is not None:
            await self._exec_loader.load_and_set(self.client_configuration)
            return

        if self.client_configuration is None:
            self.client_configuration = async_client.Configuration()

        in_cluster = self._coalesce_param(self.in_cluster, await self._get_field("in_cluster"))
        cluster_context = self._coalesce_param(self.cluster_context, await self._get_field("cluster_context"))
        kubeconfig_path = self._coalesce_param(self.config_file, await self._get_field("kube_config_path"))
        kubeconfig = await self._get_field("kube_config")

        num_selected_configuration = sum(
            1 for o in [in_cluster, kubeconfig, kubeconfig_path, self.config_dict] if o
        )

        if num_selected_configuration > 1:
            raise AirflowException(
                "Invalid connection configuration. Options config_file/kube_config_path, "
                "kube_config, in_cluster, and config_dict are mutually exclusive. "
                "You can only use one option at a time."
            )

        if in_cluster:
            self.log.debug(LOADING_KUBE_CONFIG_FILE_RESOURCE.format("within a pod"))
            async_config.load_incluster_config(client_configuration=self.client_configuration)
            self._is_in_cluster = True
            self._client_cacheable = True
            return

        self._is_in_cluster = False
        if self.config_dict:
            self.log.debug(LOADING_KUBE_CONFIG_FILE_RESOURCE.format("config dictionary"))

            loader = await async_config.load_kube_config_from_dict(
                self.config_dict,
                context=cluster_context,
                client_configuration=self.client_configuration,
            )

            if self._is_exec_auth is None:
                self._is_exec_auth = self._uses_exec_auth(self.config_dict, context=cluster_context)

            self._cache_client_or_exec_loader(loader)

            return
        if kubeconfig_path is not None:
            self.log.debug("loading kube_config from: %s", kubeconfig_path)

            loader = await async_config.load_kube_config(
                config_file=kubeconfig_path,
                client_configuration=self.client_configuration,
                context=cluster_context,
            )

            if self._is_exec_auth is None:
                self._is_exec_auth = await self._kubeconfig_file_uses_exec_auth(
                    kubeconfig_path, cluster_context
                )

            self._cache_client_or_exec_loader(loader)

            return
        if kubeconfig is not None:
            async with aiofiles.tempfile.NamedTemporaryFile() as temp_config:
                if isinstance(kubeconfig, dict):
                    kubeconfig_data = kubeconfig
                    kubeconfig_str = json.dumps(kubeconfig)
                else:
                    try:
                        kubeconfig_data = _load_body_to_dict(kubeconfig)
                    except AirflowException as exc:
                        self.log.debug(
                            "Could not parse kubeconfig string to detect exec auth; "
                            "config will not be cached: %s",
                            exc,
                        )
                        kubeconfig_data = None
                    kubeconfig_str = kubeconfig

                await temp_config.write(kubeconfig_str.encode())
                await temp_config.flush()

                loader = await async_config.load_kube_config(
                    config_file=temp_config.name,
                    client_configuration=self.client_configuration,
                    context=cluster_context,
                )

                if self._is_exec_auth is None:
                    self._is_exec_auth = (
                        self._uses_exec_auth(kubeconfig_data, context=cluster_context)
                        if kubeconfig_data
                        else True
                    )

                self._cache_client_or_exec_loader(loader)

            return

        try:
            async_config.load_incluster_config(client_configuration=self.client_configuration)
            self._is_in_cluster = True
            self._client_cacheable = True
        except async_config.ConfigException:
            self.log.debug(LOADING_KUBE_CONFIG_FILE_RESOURCE.format("default configuration file"))
            loader = await async_config.load_kube_config(
                client_configuration=self.client_configuration,
                context=cluster_context,
            )

            if self._is_exec_auth is None:
                self._is_exec_auth = await self._default_kubeconfig_uses_exec_auth(cluster_context)

            self._cache_client_or_exec_loader(loader)

    def _cache_client_or_exec_loader(self, loader: async_config.kube_config.KubeConfigLoader | None) -> None:
        """Cache the client for non-exec auth; for exec auth keep the loader so its token is reused until near expiry."""
        if not self._is_exec_auth:
            self._client_cacheable = True
        elif loader is not None:
            self._exec_loader = loader

    async def get_conn_extras(self) -> dict:
        if self._extras is None:
            if self.conn_id:
                try:
                    connection = await get_async_connection(self.conn_id)
                except AirflowNotFoundException:
                    if self.conn_id == self.default_conn_name:
                        connection = Connection(conn_id=self.default_conn_name)
                    else:
                        raise
                self._extras = connection.extra_dejson
            else:
                self._extras = {}
        return self._extras

    async def _get_field(self, field_name):
        if field_name.startswith("extra__"):
            raise ValueError(
                f"Got prefixed name {field_name}; please remove the 'extra__kubernetes__' prefix "
                "when using this method."
            )
        extras = await self.get_conn_extras()
        if field_name in extras:
            return extras.get(field_name)
        prefixed_name = f"extra__kubernetes__{field_name}"
        return extras.get(prefixed_name)

    @contextlib.asynccontextmanager
    async def get_conn(self) -> AsyncGenerator[async_client.ApiClient, None]:  # type: ignore[override]
        await self._load_config()
        if self._client_cacheable:
            # Reuse one client per hook: each construction runs ssl.create_default_context()
            # on the event loop and opens a new connection pool. Owners release it via
            # close(); triggers do so in cleanup().
            if self._cached_kube_client is None:
                self._cached_kube_client = _TimeoutAsyncK8sApiClient(configuration=self.client_configuration)
            yield self._cached_kube_client
            return
        # Exec-based auth is not cacheable: build and close a client per call.
        kube_client = _TimeoutAsyncK8sApiClient(configuration=self.client_configuration)
        try:
            yield kube_client
        finally:
            await kube_client.close()

    async def close(self) -> None:
        """Release the cached API client, if any. Safe to call multiple times."""
        cached, self._cached_kube_client = self._cached_kube_client, None
        if cached is not None:
            await cached.close()

    @generic_api_retry
    async def get_pod(self, name: str, namespace: str) -> async_client.V1Pod:
        """
        Get pod's object.

        :param name: Name of the pod.
        :param namespace: Name of the pod's namespace.
        """
        async with self.get_conn() as connection:
            try:
                v1_api = async_client.CoreV1Api(connection)
                pod: async_client.V1Pod = await v1_api.read_namespaced_pod(
                    name=name,
                    namespace=namespace,
                )
                return pod
            except async_client.ApiException as e:
                if e.status == 403:
                    raise KubernetesApiPermissionError("Permission denied (403) from Kubernetes API.") from e
                # Other statuses stay ApiException: generic_api_retry owns the decision about which
                # ones are transient, and wrapping them here would hide the status from its predicate.
                raise

    @generic_api_retry
    async def delete_pod(self, name: str, namespace: str, grace_period_seconds: int | None = None):
        """
        Delete pod's object.

        :param name: Name of the pod.
        :param namespace: Name of the pod's namespace.
        :param grace_period_seconds: Optional duration in seconds the pod needs to terminate gracefully.
        """
        async with self.get_conn() as connection:
            try:
                v1_api = async_client.CoreV1Api(connection)
                await v1_api.delete_namespaced_pod(
                    name=name,
                    namespace=namespace,
                    body=async_client.V1DeleteOptions(grace_period_seconds=grace_period_seconds),
                )
            except async_client.ApiException as e:
                # If the pod is already deleted
                if str(e.status) != "404":
                    raise

    @generic_api_retry
    async def read_logs(
        self, name: str, namespace: str, container_name: str | None = None, since_seconds: int | None = None
    ) -> list[str]:
        """
        Read logs inside the pod while starting containers inside.

        All the logs will be outputted with its timestamp to track
        the logs after the execution of the pod is completed. The
        method is used for async output of the logs only in the pod
        failed it execution or the task was cancelled by the user.

        :param name: Name of the pod.
        :param namespace: Name of the pod's namespace.
        :param container_name: Name of the container inside the pod.
        :param since_seconds: Only return logs newer than a relative duration in seconds.
        """
        async with self.get_conn() as connection:
            try:
                v1_api = async_client.CoreV1Api(connection)
                # Always retrieve raw bytes and decode with 'replace' to avoid
                # UnicodeDecodeError when pod output contains non-UTF-8 bytes
                # (e.g. binary data, truncated multi-byte sequences).
                # kubernetes_asyncio's default decoding uses strict UTF-8 which
                # crashes the task in those cases.
                kwargs: dict[str, Any] = {
                    "name": name,
                    "namespace": namespace,
                    "follow": False,
                    "timestamps": True,
                    "_preload_content": False,
                }
                if container_name is not None:
                    kwargs["container"] = container_name
                if since_seconds is not None:
                    kwargs["since_seconds"] = since_seconds

                raw_resp: ClientResponse = await v1_api.read_namespaced_pod_log(**kwargs)  # type: ignore  # _preload_content=False makes returning ClientResponse instead of str!
                raw_bytes = await raw_resp.read()
                # CPU-bound decode/split, offloaded so it can't block the triggerer event loop.
                return await asyncio.to_thread(_split_log_bytes, raw_bytes)
            except async_client.ApiException as e:
                if e.status == 403:
                    raise KubernetesApiPermissionError("Permission denied (403) from Kubernetes API.") from e
                raise

    @generic_api_retry
    async def get_pod_events(
        self, name: str, namespace: str, resource_version: str | None = None
    ) -> async_client.CoreV1EventList:
        """
        Get pod events.

        :param name: Pod name to get events for
        :param namespace: Kubernetes namespace
        :param resource_version: Only return events not older than this resource version
        """
        async with self.get_conn() as connection:
            try:
                v1_api = async_client.CoreV1Api(connection)
                kwargs: dict[str, Any] = {
                    "field_selector": f"involvedObject.name={name}",
                    "namespace": namespace,
                }
                if resource_version is not None:
                    kwargs["resource_version"] = resource_version
                    kwargs["resource_version_match"] = "NotOlderThan"

                events: async_client.CoreV1EventList = await v1_api.list_namespaced_event(**kwargs)
                return events
            except async_client.ApiException as e:
                if e.status == 403:
                    raise KubernetesApiPermissionError("Permission denied (403) from Kubernetes API.") from e
                raise

    async def watch_pod_events(
        self,
        name: str,
        namespace: str,
        resource_version: str | None = None,
        timeout_seconds: int = 30,
    ) -> AsyncGenerator[async_client.CoreV1Event]:
        """
        Watch Kubernetes events for a pod.

        Reconnects on watch termination and resumes from the last observed
        resourceVersion. The watch stops when the pod is terminal or deleted,
        and falls back to polling if watch access is denied.

        Transient failures of the watch request are retried by the reconnect loop below rather
        than by ``@generic_api_retry``: that decorator would only wrap the construction of this
        generator, never its iteration, and resuming a stream needs ``last_rv`` anyway. A failed
        ``get_pod`` ends the watch instead, because that call has already used its own retry.

        :param name: Pod name to watch events for
        :param namespace: Kubernetes namespace
        :param resource_version: Only return events not older than this resource version
        :param timeout_seconds: Timeout in seconds for the watch stream. A small additional buffer may be applied internally.
                                This does not limit the total duration of event streaming.
        """
        last_rv = resource_version
        transient_retries = 0

        while True:
            # If watch is known to be unavailable, use polling fallback
            if self._event_polling_fallback:
                async for event_polled in self.watch_pod_events_polling_fallback(
                    name, namespace, last_rv, timeout_seconds
                ):
                    yield event_polled
                return

            # Watch may not be created if pod inspection triggers early return.
            w = None

            try:
                # Pod lifecycle is authoritative; events alone are not.
                pod = await self.get_pod(name=name, namespace=namespace)
                if pod.status and pod.status.phase in ("Succeeded", "Failed"):
                    self.log.info(
                        "Pod '%s' reached terminal phase '%s'; stopping event watch",
                        name,
                        pod.status.phase,
                    )
                    return

                w = async_watch.Watch()
                async with self.get_conn() as connection:
                    v1_api = async_client.CoreV1Api(connection)

                    # Passing timeout_seconds makes Watch re-raise the client's TimeoutError instead
                    # of reconnecting itself, so the except below treats it like a dropped socket.
                    async for event_watched in w.stream(
                        _raise_for_watch_status(v1_api.list_namespaced_event),
                        namespace=namespace,
                        field_selector=f"involvedObject.name={name}",
                        resource_version=last_rv,
                        timeout_seconds=timeout_seconds,
                    ):
                        event = event_watched.get("object")
                        if not event or not event.metadata:
                            continue

                        if event.metadata.resource_version:
                            last_rv = event.metadata.resource_version

                        # A delivered event means the connection works; don't let unrelated
                        # blips add up to an exhausted budget.
                        transient_retries = 0
                        yield event

            # Never swallow cancellation.
            except asyncio.CancelledError:
                raise

            except WATCH_RETRYABLE_ERRORS as e:
                status = getattr(e, "status", None)

                if status == 403:
                    # Permanently fall back to polling when watch is not permitted.
                    self.log.warning(
                        "Kubernetes API does not permit watching events; falling back to polling: %s",
                        str(e),
                    )
                    self._event_polling_fallback = True
                    continue

                if status == 404:
                    # Terminate the watch if pod no longer exists.
                    self.log.info("Pod '%s' no longer exists; stopping event watch", name)
                    return

                if status == 410:
                    # Restart watch from current state if resourceVersion is too old.
                    self.log.info(
                        "resourceVersion too old while watching pod '%s'; restarting watch",
                        name,
                    )
                    last_rv = None
                    continue

                # One short-lived 5xx or dropped socket should not end event logging while the
                # pod starts. The budget matches stop_after_attempt(API_RETRIES), which counts
                # the first try, so API_RETRIES - 1 reconnects follow it.
                # Only the watch request is retried here. A failure from get_pod (w is still
                # None) has already used that call's own @generic_api_retry, so it signals a
                # sustained outage, and retrying it again would multiply the reads per pod.
                if w is not None and _should_retry_api(e) and transient_retries < API_RETRIES - 1:
                    transient_retries += 1
                    delay = _get_retry_after_seconds(e)
                    if delay is None:
                        # Same curve as generic_api_retry's wait_exponential: the configured
                        # minimum is a floor, not a multiplier, so a minimum of 0 still backs off.
                        delay = max(API_RETRY_WAIT_MIN, min(2 ** (transient_retries - 1), API_RETRY_WAIT_MAX))
                    self.log.warning(
                        "Transient error while watching events for pod '%s' (attempt %d/%d), "
                        "reconnecting in %.1fs: %s",
                        name,
                        transient_retries,
                        API_RETRIES - 1,
                        delay,
                        e,
                    )
                    await asyncio.sleep(delay)
                    continue

                # Exhausted the budget, or a configuration/programming error that retrying
                # cannot fix.
                raise

            else:
                # A stream the server ended without an error, usually at its timeout, proves the
                # connection as well as an event does, and it is all a pod with no new events ever
                # produces.
                transient_retries = 0

            finally:
                if w is not None:
                    w.stop()

    async def watch_pod_events_polling_fallback(
        self,
        name: str,
        namespace: str,
        resource_version: str | None = None,
        interval: int = 30,
    ) -> AsyncGenerator[async_client.CoreV1Event]:
        """
        Fallback method to poll pod event at regular intervals.

        This is required when the Airflow triggerer does not have permission to watch events.

        :param name: Pod name to watch events for
        :param namespace: Kubernetes namespace
        :param resource_version: Only return events not older than this resource version
        :param interval: Polling interval in seconds
        """
        events: async_client.CoreV1EventList = await self.get_pod_events(name, namespace, resource_version)
        for event in events.items:
            yield event
        await asyncio.sleep(interval)

    @generic_api_retry
    async def get_job_status(self, name: str, namespace: str) -> async_client.V1Job:
        """
        Get job's status object.

        Reads the Job object, see :meth:`KubernetesHook.get_job_status`.

        :param name: Name of the pod.
        :param namespace: Name of the pod's namespace.
        """
        async with self.get_conn() as connection:
            v1_api = async_client.BatchV1Api(connection)
            job: async_client.V1Job = await v1_api.read_namespaced_job(
                name=name,
                namespace=namespace,
            )
        return job

    async def wait_until_job_complete(  # type: ignore[override]
        self, name: str, namespace: str, poll_interval: float = 10
    ) -> async_client.V1Job:
        """
        Block job of specified name and namespace until it is complete or failed.

        :param name: Name of Job to fetch.
        :param namespace: Namespace of the Job.
        :param poll_interval: Interval in seconds between polling the job status
        :return: Job object
        """
        while True:
            self.log.info("Requesting status for the job '%s' ", name)
            job: async_client.V1Job = await self.get_job_status(name=name, namespace=namespace)
            if self.is_job_complete(job=job):
                return job
            self.log.info("The job '%s' is incomplete. Sleeping for %i sec.", name, poll_interval)
            await asyncio.sleep(poll_interval)

    async def wait_until_container_complete(
        self, name: str, namespace: str, container_name: str, poll_interval: float = 10
    ) -> None:
        """
        Wait for the given container in the given pod to be completed.

        :param name: Name of Pod to fetch.
        :param namespace: Namespace of the Pod.
        :param container_name: name of the container within the pod to monitor
        :param poll_interval: Interval in seconds between polling the container status
        """
        while True:
            pod = await self.get_pod(name=name, namespace=namespace)
            if container_is_completed(pod=pod, container_name=container_name):
                break
            self.log.info("Waiting for container '%s' state to be completed", container_name)
            await asyncio.sleep(poll_interval)

    async def wait_until_container_started(
        self, name: str, namespace: str, container_name: str, poll_interval: float = 10
    ) -> None:
        """
        Wait for the given container in the given pod to be started.

        :param name: Name of Pod to fetch.
        :param namespace: Namespace of the Pod.
        :param container_name: name of the container within the pod to monitor
        :param poll_interval: Interval in seconds between polling the container status
        """
        while True:
            pod = await self.get_pod(name=name, namespace=namespace)
            if container_is_running(pod=pod, container_name=container_name):
                break
            self.log.info("Waiting for container '%s' state to be running", container_name)
            await asyncio.sleep(poll_interval)
