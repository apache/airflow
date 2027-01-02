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
import inspect
import json
import os
import socket
import ssl
import sys
import tempfile
from asyncio import Future
from functools import partial
from unittest import mock
from unittest.mock import MagicMock, PropertyMock, patch

import anyio
import kubernetes
import pytest
import pytest_asyncio
import yaml
from aiohttp import ClientPayloadError, ClientResponse, ServerDisconnectedError, StreamReader
from kubernetes.client import (
    CoreV1Event,
    CoreV1EventList,
    V1Deployment,
    V1DeploymentSpec,
    V1DeploymentStatus,
    V1Job,
    V1JobCondition,
    V1JobStatus,
    V1LabelSelector,
    V1ObjectMeta,
    V1ObjectReference,
    V1Pod,
    V1PodStatus,
    V1PodTemplateSpec,
)
from kubernetes.client.rest import ApiException, RESTResponse
from kubernetes.config import ConfigException
from kubernetes_asyncio import client as async_client, config as async_config, watch as async_watch
from urllib3 import HTTPResponse

from airflow.models import Connection
from airflow.providers.cncf.kubernetes.exceptions import KubernetesApiPermissionError
from airflow.providers.cncf.kubernetes.hooks.kubernetes import (
    AsyncKubernetesHook,
    KubernetesHook,
    _raise_for_watch_status,
    _split_log_bytes,
    _TimeoutAsyncK8sApiClient,
    _TimeoutK8sApiClient,
)
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import (
    API_RETRIES,
    API_RETRY_WAIT_MIN,
    API_TIMEOUT,
    API_TIMEOUT_OFFSET_SERVER_SIDE,
)
from airflow.providers.common.compat.sdk import AirflowException, AirflowNotFoundException

from tests_common.test_utils.db import clear_test_connections
from tests_common.test_utils.providers import get_provider_min_airflow_version

pytestmark = pytest.mark.db_test

KUBE_CONFIG_PATH = os.getenv("KUBECONFIG", "~/.kube/config")
HOOK_MODULE = "airflow.providers.cncf.kubernetes.hooks.kubernetes"

CONN_ID = "kubernetes-test-id"
ASYNC_CONFIG_PATH = "/files/path/to/config/file"
MUTUALLY_EXCLUSIVE_CONFIG_ERROR = (
    "config_file/kube_config_path, kube_config, in_cluster, and config_dict are mutually exclusive"
)
POD_NAME = "test-pod"
NAMESPACE = "test-namespace"
JOB_NAME = "test-job"
CONTAINER_NAME = "test-container"
POLL_INTERVAL = 100


def _build_batch_v1_client_property_mock() -> PropertyMock:
    batch_client = MagicMock(spec=kubernetes.client.BatchV1Api)
    batch_client.api_client = MagicMock(spec=kubernetes.client.ApiClient)
    return PropertyMock(return_value=batch_client)


YAML_URL = "https://test-yaml-url.com"

NOT_READY_DEPLOYMENT = V1Deployment(
    spec=V1DeploymentSpec(selector=V1LabelSelector(), template=V1PodTemplateSpec()),
    status=V1DeploymentStatus(
        observed_generation=1,
        ready_replicas=None,
        replicas=None,
        unavailable_replicas=1,
        updated_replicas=None,
    ),
)
READY_DEPLOYMENT = V1Deployment(
    spec=V1DeploymentSpec(selector=V1LabelSelector(), template=V1PodTemplateSpec()),
    status=V1DeploymentStatus(
        observed_generation=1, ready_replicas=1, replicas=1, unavailable_replicas=None, updated_replicas=1
    ),
)
DEPLOYMENT_NAME = "test-deployment-name"


class DeprecationRemovalRequired(AirflowException): ...


DEFAULT_CONN_ID = "kubernetes_default"


class TestTimeoutK8sApiClient:
    @pytest.mark.parametrize(
        ("kwargs", "expected_timeout"),
        [
            pytest.param({}, API_TIMEOUT, id="default-timeout"),
            # Generated kubernetes client methods always pass _request_timeout=None explicitly,
            # so setdefault() is a no-op. The fix must coerce None to the default timeout.
            pytest.param({"_request_timeout": None}, API_TIMEOUT, id="explicit-none-timeout"),
            pytest.param({"timeout_seconds": 5678, "_request_timeout": 1234}, 1234, id="explicit-timeout"),
            # Log-streaming path passes a (connection, read) tuple; it must not be clobbered.
            pytest.param({"_request_timeout": (1800, 300)}, (1800, 300), id="explicit-tuple-preserved"),
            pytest.param(
                {"timeout_seconds": API_TIMEOUT - API_TIMEOUT_OFFSET_SERVER_SIDE},
                API_TIMEOUT,
                id="server-side-timeout-limit",
            ),
            pytest.param(
                {"timeout_seconds": API_TIMEOUT - API_TIMEOUT_OFFSET_SERVER_SIDE + 1},
                API_TIMEOUT + 1,
                id="server-side-timeout-above-limit",
            ),
        ],
    )
    @mock.patch("kubernetes.client.rest.RESTClientObject.request", autospec=True)
    def test_call_api_timeout_inject(self, mocked_request, kwargs, expected_timeout):
        mocked_request.return_value = RESTResponse(HTTPResponse(body=b'{"items": []}', status=200))
        with _TimeoutK8sApiClient() as cli:
            result = kubernetes.client.CoreV1Api(cli).list_namespaced_pod("default", **kwargs)

        assert result.items == []
        assert mocked_request.call_args.kwargs["_request_timeout"] == expected_timeout


@pytest.mark.non_db_test_override
@pytest.mark.parametrize(
    ("method", "kwargs", "response_body", "expected_type"),
    [
        (
            "get_deployment_status",
            {"name": "test", "namespace": "default"},
            {"spec": {"selector": {}, "template": {}}},
            kubernetes.client.V1Deployment,
        ),
        ("get_job", {"job_name": "test", "namespace": "default"}, {}, kubernetes.client.V1Job),
        ("get_job_status", {"job_name": "test", "namespace": "default"}, {}, kubernetes.client.V1Job),
        ("list_jobs_all_namespaces", {}, {"items": []}, kubernetes.client.V1JobList),
        ("list_jobs_from_namespace", {"namespace": "default"}, {"items": []}, kubernetes.client.V1JobList),
    ],
)
@mock.patch("kubernetes.client.rest.RESTClientObject.request", autospec=True)
def test_hook_reads_with_generated_client(mocked_request, method, kwargs, response_body, expected_type):
    mocked_request.return_value = RESTResponse(
        HTTPResponse(body=json.dumps(response_body).encode(), status=200)
    )
    with _TimeoutK8sApiClient() as cli:
        hook = KubernetesHook()
        hook.api_client = cli
        result = getattr(hook, method)(**kwargs)

    assert isinstance(result, expected_type)
    assert mocked_request.call_count == 1


class TestTimeoutAsyncK8sApiClient:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("kwargs", "expected_timeout"),
        [
            pytest.param({}, API_TIMEOUT, id="default-timeout"),
            # Generated kubernetes_asyncio client methods always pass _request_timeout=None explicitly,
            # so setdefault() is a no-op. The fix must coerce None to the default timeout.
            pytest.param({"_request_timeout": None}, API_TIMEOUT, id="explicit-none-timeout"),
            pytest.param({"timeout_seconds": 5678, "_request_timeout": 1234}, 1234, id="explicit-timeout"),
            # Log-streaming path passes a (connection, read) tuple; it must not be clobbered.
            pytest.param({"_request_timeout": (1800, 300)}, (1800, 300), id="explicit-tuple-preserved"),
            pytest.param(
                {"timeout_seconds": API_TIMEOUT - API_TIMEOUT_OFFSET_SERVER_SIDE},
                API_TIMEOUT,
                id="server-side-timeout-limit",
            ),
            pytest.param(
                {"timeout_seconds": API_TIMEOUT - API_TIMEOUT_OFFSET_SERVER_SIDE + 1},
                API_TIMEOUT + 1,
                id="server-side-timeout-above-limit",
            ),
        ],
    )
    async def test_call_api_timeout_inject(self, kwargs, expected_timeout):
        with mock.patch(
            "kubernetes_asyncio.client.ApiClient.call_api",
            new_callable=mock.AsyncMock,
            spec=async_client.ApiClient.call_api,
        ) as mocked_call_api:
            mocked_call_api.return_value = "ok"
            cli = _TimeoutAsyncK8sApiClient()

            out = await cli.call_api("arg1", kwargs_arg1="fake", **kwargs)

            mocked_call_api.assert_called_once()
            call_args, call_kwargs = mocked_call_api.call_args
            assert call_args[0] == "arg1"
            assert call_kwargs["kwargs_arg1"] == "fake"
            assert call_kwargs["_request_timeout"] == expected_timeout
            assert out == "ok"

    @pytest.mark.asyncio
    async def test_accepts_configuration_parameter(self):
        """Constructor forwards configuration= to ApiClient so each instance is isolated."""
        config = async_client.Configuration()
        config.host = "https://test-cluster.example.com"
        client = _TimeoutAsyncK8sApiClient(configuration=config)
        assert client.configuration is config
        await client.close()

    @pytest.mark.asyncio
    async def test_no_arg_construction_works(self):
        """No-arg construction must still work for backwards compatibility."""
        client = _TimeoutAsyncK8sApiClient()
        assert client is not None
        await client.close()


@pytest.fixture
def remove_default_conn(monkeypatch):
    original_env_var = os.environ.get(f"AIRFLOW_CONN_{DEFAULT_CONN_ID.upper()}")

    # remove the env variable to simulate no default connection
    if original_env_var:
        monkeypatch.delenv(f"AIRFLOW_CONN_{DEFAULT_CONN_ID.upper()}")

    yield

    # restore the original env variable
    if original_env_var:
        monkeypatch.setenv(f"AIRFLOW_CONN_{DEFAULT_CONN_ID.upper()}", original_env_var)


class TestKubernetesHook:
    # TODO: Potential performance issue, converted setup_class to a setup_connections function level fixture
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        """Create test connections for Kubernetes hook tests."""
        import json

        connections = [
            ("in_cluster", {"in_cluster": True}),
            ("in_cluster_empty", {"in_cluster": ""}),
            ("kube_config", {"kube_config": '{"test": "kube"}'}),
            ("kube_config_dict", {"kube_config": {"test": "kube"}}),
            ("kube_config_path", {"kube_config_path": "path/to/file"}),
            ("kube_config_empty", {"kube_config": ""}),
            ("kube_config_path_empty", {"kube_config_path": ""}),
            ("kube_config_empty", {"kube_config": ""}),
            ("kube_config_path_empty", {"kube_config_path": ""}),
            ("context_empty", {"cluster_context": ""}),
            ("context", {"cluster_context": "my-context"}),
            ("with_namespace", {"namespace": "mock_namespace"}),
            ("default_kube_config", {}),
            ("disable_verify_ssl", {"disable_verify_ssl": True}),
            ("disable_verify_ssl_empty", {"disable_verify_ssl": ""}),
            ("disable_tcp_keepalive", {"disable_tcp_keepalive": True}),
            ("disable_tcp_keepalive_empty", {"disable_tcp_keepalive": ""}),
            ("sidecar_container_image", {"xcom_sidecar_container_image": "private.repo.com/alpine:3.16"}),
            ("sidecar_container_image_empty", {"xcom_sidecar_container_image": ""}),
            (
                "sidecar_container_resources",
                {
                    "xcom_sidecar_container_resources": json.dumps(
                        {
                            "requests": {"cpu": "1m", "memory": "10Mi"},
                            "limits": {"cpu": "1m", "memory": "50Mi"},
                        }
                    ),
                },
            ),
            ("sidecar_container_resources_empty", {"xcom_sidecar_container_resources": ""}),
            (
                "sidecar_container_security_context",
                {
                    "xcom_sidecar_container_security_context": json.dumps(
                        {
                            "allowPrivilegeEscalation": False,
                            "readOnlyRootFilesystem": True,
                            "seccompProfile": {"type": "RuntimeDefault"},
                        }
                    ),
                },
            ),
            ("sidecar_container_security_context_empty", {"xcom_sidecar_container_security_context": ""}),
        ]
        for conn_id, extra in connections:
            create_connection_without_db(
                Connection(conn_type="kubernetes", conn_id=conn_id, extra=json.dumps(extra))
            )

    @classmethod
    def teardown_class(cls) -> None:
        clear_test_connections()

    @pytest.mark.parametrize(
        ("in_cluster_param", "conn_id", "in_cluster_called"),
        (
            (True, None, True),
            (None, None, False),
            (False, None, False),
            (None, "in_cluster", True),
            (True, "in_cluster", True),
            (False, "in_cluster", False),
            (None, "in_cluster_empty", False),
            (True, "in_cluster_empty", True),
            (False, "in_cluster_empty", False),
        ),
    )
    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    @patch("kubernetes.config.incluster_config.InClusterConfigLoader", autospec=True)
    @patch(f"{HOOK_MODULE}.KubernetesHook._get_default_client", autospec=True)
    def test_in_cluster_connection(
        self,
        mock_get_default_client,
        mock_in_cluster_loader,
        mock_merger,
        mock_loader,
        in_cluster_param,
        conn_id,
        in_cluster_called,
    ):
        """
        Verifies whether in_cluster is called depending on combination of hook param and connection extra.
        Hook param should beat extra.
        """
        kubernetes_hook = KubernetesHook(conn_id=conn_id, in_cluster=in_cluster_param)
        mock_get_default_client.return_value = kubernetes.client.api_client.ApiClient()
        api_conn = kubernetes_hook.get_conn()
        if in_cluster_called:
            mock_in_cluster_loader.assert_called_once()
            mock_merger.assert_not_called()
            mock_loader.assert_not_called()
        else:
            mock_get_default_client.assert_called()
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)
        if not mock_get_default_client.called:
            # get_default_client is mocked, so only check is_in_cluster if it isn't called
            assert kubernetes_hook.is_in_cluster is in_cluster_called

    @pytest.mark.parametrize("in_cluster_fails", [True, False])
    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    @patch("kubernetes.config.incluster_config.InClusterConfigLoader", autospec=True)
    def test_get_default_client(
        self,
        mock_incluster,
        mock_merger,
        mock_loader,
        in_cluster_fails,
    ):
        """
        Verifies the behavior of the ``_get_default_client`` function.  It should try the "in cluster"
        loader first but if that fails, try to use the default kubeconfig file.
        """
        if in_cluster_fails:
            mock_incluster.side_effect = ConfigException("any")
        kubernetes_hook = KubernetesHook()
        api_conn = kubernetes_hook._get_default_client()
        if in_cluster_fails:
            mock_incluster.assert_called_once()
            mock_merger.assert_called_once_with(KUBE_CONFIG_PATH)
            mock_loader.assert_called_once()
            assert kubernetes_hook.is_in_cluster is False
        else:
            mock_incluster.assert_called_once()
            mock_merger.assert_not_called()
            mock_loader.assert_not_called()
            assert kubernetes_hook.is_in_cluster is True
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)

    @pytest.mark.parametrize(
        ("disable_verify_ssl", "conn_id", "disable_called"),
        (
            (True, None, True),
            (None, None, False),
            (False, None, False),
            (None, "disable_verify_ssl", True),
            (True, "disable_verify_ssl", True),
            (False, "disable_verify_ssl", False),
            (None, "disable_verify_ssl_empty", False),
            (True, "disable_verify_ssl_empty", True),
            (False, "disable_verify_ssl_empty", False),
        ),
    )
    @patch(
        "kubernetes.config.incluster_config.InClusterConfigLoader",
        new=MagicMock(spec=kubernetes.config.incluster_config.InClusterConfigLoader),
    )
    @patch(f"{HOOK_MODULE}._disable_verify_ssl", autospec=True)
    def test_disable_verify_ssl(
        self,
        mock_disable,
        disable_verify_ssl,
        conn_id,
        disable_called,
    ):
        """
        Verifies whether disable verify ssl is called depending on combination of hook param and
        connection extra. Hook param should beat extra.
        """
        kubernetes_hook = KubernetesHook(conn_id=conn_id, disable_verify_ssl=disable_verify_ssl)
        api_conn = kubernetes_hook.get_conn()
        assert mock_disable.called is disable_called
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)

    @pytest.mark.parametrize(
        "config_source",
        [
            pytest.param("kube_config_path", id="kube_config_path"),
            pytest.param("kube_config", id="kube_config"),
            pytest.param("config_dict", id="config_dict"),
            pytest.param("default", id="default_client"),
        ],
    )
    @patch(
        "kubernetes.config.incluster_config.InClusterConfigLoader",
        new=MagicMock(spec=kubernetes.config.incluster_config.InClusterConfigLoader),
    )
    @patch(
        "kubernetes.config.kube_config.KubeConfigLoader",
        new=MagicMock(spec=kubernetes.config.kube_config.KubeConfigLoader),
    )
    @patch(
        "kubernetes.config.kube_config.KubeConfigMerger",
        new=MagicMock(spec=kubernetes.config.kube_config.KubeConfigMerger),
    )
    def test_disable_verify_ssl_applies_to_client_configuration(self, config_source):
        """
        Verifies that when disable_verify_ssl=True, the returned ApiClient has verify_ssl=False.

        Previously, _disable_verify_ssl() only mutated the global default configuration via
        Configuration.set_default(), but config.load_kube_config() would subsequently overwrite
        that default with verify_ssl=True from the kubeconfig file. This test ensures that
        verify_ssl=False is correctly propagated to the returned ApiClient's configuration.
        """
        if config_source == "kube_config_path":
            kubernetes_hook = KubernetesHook(
                conn_id="kube_config_path",
                disable_verify_ssl=True,
            )
        elif config_source == "kube_config":
            kubernetes_hook = KubernetesHook(
                conn_id="kube_config",
                disable_verify_ssl=True,
            )
        elif config_source == "config_dict":
            kubernetes_hook = KubernetesHook(
                config_dict={"apiVersion": "v1", "kind": "Config"},
                disable_verify_ssl=True,
            )
        else:
            kubernetes_hook = KubernetesHook(disable_verify_ssl=True)

        api_conn = kubernetes_hook.get_conn()
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)
        assert api_conn.configuration.verify_ssl is False

    @pytest.mark.parametrize(
        ("disable_tcp_keepalive", "conn_id", "expected"),
        (
            (True, None, False),
            (None, None, True),
            (False, None, True),
            (None, "disable_tcp_keepalive", False),
            (True, "disable_tcp_keepalive", False),
            (False, "disable_tcp_keepalive", True),
            (None, "disable_tcp_keepalive_empty", True),
            (True, "disable_tcp_keepalive_empty", False),
            (False, "disable_tcp_keepalive_empty", True),
        ),
    )
    @patch(
        "kubernetes.config.incluster_config.InClusterConfigLoader",
        new=MagicMock(spec=kubernetes.config.incluster_config.InClusterConfigLoader),
    )
    @patch("airflow.providers.cncf.kubernetes.kube_client.configure_tcp_keepalive", autospec=True)
    def test_disable_tcp_keepalive(
        self,
        mock_enable,
        disable_tcp_keepalive,
        conn_id,
        expected,
    ):
        """
        Verifies whether enable tcp keepalive is called depending on combination of hook
        param and connection extra. Hook param should beat extra.
        """
        kubernetes_hook = KubernetesHook(conn_id=conn_id, disable_tcp_keepalive=disable_tcp_keepalive)
        api_conn = kubernetes_hook.get_conn()
        assert mock_enable.called is expected
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)

    @pytest.mark.platform("linux")
    @pytest.mark.parametrize(
        "config_source",
        [
            pytest.param("config_dict", id="config_dict"),
            pytest.param("default_client", id="default_client"),
        ],
    )
    @pytest.mark.parametrize(
        ("disable_tcp_keepalive", "expected"),
        [(True, False), (False, True)],
    )
    @patch(
        "kubernetes.config.incluster_config.InClusterConfigLoader",
        new=MagicMock(spec=kubernetes.config.incluster_config.InClusterConfigLoader),
    )
    @patch(
        "kubernetes.config.kube_config.KubeConfigLoader",
        new=MagicMock(spec=kubernetes.config.kube_config.KubeConfigLoader),
    )
    @patch(
        "kubernetes.config.kube_config.KubeConfigMerger",
        new=MagicMock(spec=kubernetes.config.kube_config.KubeConfigMerger),
    )
    def test_tcp_keepalive_reaches_client(self, config_source, disable_tcp_keepalive, expected):
        """The keepalive socket options must end up on the client configuration, not only be requested."""
        if config_source == "config_dict":
            kubernetes_hook = KubernetesHook(
                config_dict={"apiVersion": "v1", "kind": "Config"},
                disable_tcp_keepalive=disable_tcp_keepalive,
            )
        else:
            kubernetes_hook = KubernetesHook(disable_tcp_keepalive=disable_tcp_keepalive)

        api_conn = kubernetes_hook.get_conn()

        keepalive = (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        options = api_conn.configuration.socket_options or []
        assert (keepalive in options) is expected

    @pytest.mark.parametrize(
        ("config_path_param", "conn_id", "call_path"),
        (
            (None, None, KUBE_CONFIG_PATH),
            ("/my/path/override", None, "/my/path/override"),
            (None, "kube_config_path", "path/to/file"),
            ("/my/path/override", "kube_config_path", "/my/path/override"),
            (None, "kube_config_path_empty", KUBE_CONFIG_PATH),
            ("/my/path/override", "kube_config_path_empty", "/my/path/override"),
        ),
    )
    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_kube_config_path(
        self, mock_kube_config_merger, mock_kube_config_loader, config_path_param, conn_id, call_path
    ):
        """
        Verifies kube config path depending on combination of hook param and connection extra.
        Hook param should beat extra.
        """
        kubernetes_hook = KubernetesHook(conn_id=conn_id, config_file=config_path_param)
        api_conn = kubernetes_hook.get_conn()
        mock_kube_config_merger.assert_called_once_with(call_path)
        mock_kube_config_loader.assert_called_once()
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)

    @pytest.mark.parametrize(
        ("conn_id", "has_config"),
        (
            (None, False),
            ("kube_config", True),
            ("kube_config_dict", True),
            ("kube_config_empty", False),
        ),
    )
    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    @patch.object(tempfile, "NamedTemporaryFile", autospec=True)
    def test_kube_config_connection(
        self, mock_tempfile, mock_kube_config_merger, mock_kube_config_loader, conn_id, has_config
    ):
        """
        Verifies whether temporary kube config file is created.
        """
        mock_tempfile.return_value.__enter__.return_value.name = "fake-temp-file"
        mock_kube_config_merger.return_value.config = {"fake_config": "value"}
        kubernetes_hook = KubernetesHook(conn_id=conn_id)
        api_conn = kubernetes_hook.get_conn()
        if has_config:
            mock_tempfile.assert_called_once()
            mock_kube_config_loader.assert_called_once()
            mock_kube_config_merger.assert_called_once_with("fake-temp-file")
        else:
            mock_tempfile.assert_not_called()
            mock_kube_config_loader.assert_called_once()
            mock_kube_config_merger.assert_called_once_with(KUBE_CONFIG_PATH)
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)

    @pytest.mark.parametrize(
        ("context_param", "conn_id", "expected_context"),
        (
            ("param-context", None, "param-context"),
            (None, None, None),
            ("param-context", "context", "param-context"),
            (None, "context", "my-context"),
            ("param-context", "context_empty", "param-context"),
            (None, "context_empty", None),
        ),
    )
    @patch("kubernetes.config.load_kube_config", autospec=True)
    def test_cluster_context(self, mock_load_kube_config, context_param, conn_id, expected_context):
        """
        Verifies cluster context depending on combination of hook param and connection extra.
        Hook param should beat extra.
        """
        kubernetes_hook = KubernetesHook(conn_id=conn_id, cluster_context=context_param)
        kubernetes_hook.get_conn()
        mock_load_kube_config.assert_called_with(client_configuration=None, context=expected_context)

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    @patch("kubernetes.config.kube_config.KUBE_CONFIG_DEFAULT_LOCATION", "/mock/config")
    def test_default_kube_config_connection(self, mock_kube_config_merger, mock_kube_config_loader):
        kubernetes_hook = KubernetesHook(conn_id="default_kube_config")
        api_conn = kubernetes_hook.get_conn()
        mock_kube_config_merger.assert_called_once_with("/mock/config")
        mock_kube_config_loader.assert_called_once()
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)

    @pytest.mark.parametrize(
        ("conn_id", "expected"),
        (
            pytest.param(None, None, id="no-conn-id"),
            pytest.param("with_namespace", "mock_namespace", id="conn-with-namespace"),
            pytest.param("default_kube_config", None, id="conn-without-namespace"),
        ),
    )
    def test_get_namespace(self, conn_id, expected):
        hook = KubernetesHook(conn_id=conn_id)
        assert hook.get_namespace() == expected
        if get_provider_min_airflow_version("apache-airflow-providers-cncf-kubernetes") >= (6, 0):
            raise DeprecationRemovalRequired(
                "You must update get_namespace so that if namespace not set "
                "in the connection, then None is returned. To do so, remove get_namespace "
                "and rename _get_namespace to get_namespace."
            )

    @pytest.mark.parametrize(
        ("conn_id", "expected"),
        (
            pytest.param("sidecar_container_image", "private.repo.com/alpine:3.16", id="sidecar-with-image"),
            pytest.param("sidecar_container_image_empty", None, id="sidecar-without-image"),
        ),
    )
    def test_get_xcom_sidecar_container_image(self, conn_id, expected):
        hook = KubernetesHook(conn_id=conn_id)
        assert hook.get_xcom_sidecar_container_image() == expected

    @pytest.mark.parametrize(
        ("conn_id", "expected"),
        (
            pytest.param(
                "sidecar_container_resources",
                {
                    "requests": {"cpu": "1m", "memory": "10Mi"},
                    "limits": {
                        "cpu": "1m",
                        "memory": "50Mi",
                    },
                },
                id="sidecar-with-resources",
            ),
            pytest.param("sidecar_container_resources_empty", None, id="sidecar-without-resources"),
        ),
    )
    def test_get_xcom_sidecar_container_resources(self, conn_id, expected):
        hook = KubernetesHook(conn_id=conn_id)
        assert hook.get_xcom_sidecar_container_resources() == expected

    @pytest.mark.parametrize(
        ("conn_id", "expected"),
        (
            pytest.param(
                "sidecar_container_security_context",
                {
                    "allowPrivilegeEscalation": False,
                    "readOnlyRootFilesystem": True,
                    "seccompProfile": {"type": "RuntimeDefault"},
                },
                id="sidecar-with-security-context",
            ),
            pytest.param(
                "sidecar_container_security_context_empty", None, id="sidecar-without-security-context"
            ),
        ),
    )
    def test_get_xcom_sidecar_container_security_context(self, conn_id, expected):
        hook = KubernetesHook(conn_id=conn_id)
        assert hook.get_xcom_sidecar_container_security_context() == expected

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_client_types(self, mock_kube_config_merger, mock_kube_config_loader):
        hook = KubernetesHook(None)
        assert isinstance(hook.core_v1_client, kubernetes.client.CoreV1Api)
        assert isinstance(hook.api_client, kubernetes.client.ApiClient)
        assert isinstance(hook.get_conn(), kubernetes.client.ApiClient)

    @patch(f"{HOOK_MODULE}.KubernetesHook._get_default_client", autospec=True)
    def test_prefixed_names_still_work(self, mock_get_client):
        conn_uri = "kubernetes://?extra__kubernetes__cluster_context=test&extra__kubernetes__namespace=test"
        with mock.patch.dict("os.environ", AIRFLOW_CONN_KUBERNETES_DEFAULT=conn_uri):
            kubernetes_hook = KubernetesHook(conn_id="kubernetes_default")
            kubernetes_hook.get_conn()
            mock_get_client.assert_called_with(
                kubernetes_hook, cluster_context="test", disable_verify_ssl=None, enable_tcp_keepalive=True
            )
            assert kubernetes_hook.get_namespace() == "test"

    def test_missing_default_connection_is_ok(self, remove_default_conn, sdk_connection_not_found):
        # prove to ourselves that the default conn doesn't exist
        k8s_conn_exists = os.environ.get(f"AIRFLOW_CONN_{DEFAULT_CONN_ID.upper()}")
        assert k8s_conn_exists is None
        # verify K8sHook still works
        hook = KubernetesHook()
        assert hook.conn_extras == {}

        # meanwhile, asking for non-default should still fail if it doesn't exist
        hook = KubernetesHook("some_conn")
        with pytest.raises(AirflowNotFoundException, match="The conn_id `some_conn` isn't defined"):
            hook.conn_extras

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    @patch(f"{HOOK_MODULE}.client.CustomObjectsApi", autospec=True)
    def test_delete_custom_object(
        self, mock_custom_object_api, mock_kube_config_merger, mock_kube_config_loader
    ):
        hook = KubernetesHook()
        hook.delete_custom_object(
            group="group",
            version="version",
            plural="plural",
            name="name",
            namespace="namespace",
            _preload_content="_preload_content",
        )

        mock_custom_object_api.return_value.delete_namespaced_custom_object.assert_called_once_with(
            group="group",
            version="version",
            plural="plural",
            name="name",
            namespace="namespace",
            _preload_content="_preload_content",
        )

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    @patch(
        f"{HOOK_MODULE}.KubernetesHook.batch_v1_client",
        new_callable=_build_batch_v1_client_property_mock,
    )
    def test_get_job_status(self, mock_client, mock_kube_config_merger, mock_kube_config_loader):
        job_expected = mock_client.return_value.read_namespaced_job.return_value

        hook = KubernetesHook()
        job_actual = hook.get_job_status(job_name=JOB_NAME, namespace=NAMESPACE)

        mock_client.return_value.read_namespaced_job.assert_called_once_with(
            name=JOB_NAME, namespace=NAMESPACE, pretty="true"
        )
        assert job_actual == job_expected

    @pytest.mark.parametrize(
        ("conditions", "expected_result"),
        [
            (None, False),
            ([], False),
            ([V1JobCondition(type="Complete", status="True")], False),
            ([V1JobCondition(type="Complete", status="")], False),
            ([V1JobCondition(type="Failed", status="")], False),
            ([V1JobCondition(type="Failed", status="True", reason="test reason 1")], "test reason 1"),
            (
                [
                    V1JobCondition(type="Complete", status=""),
                    V1JobCondition(type="Failed", status="True", reason="test reason 2"),
                ],
                "test reason 2",
            ),
            (
                [
                    V1JobCondition(type="Complete", status="True"),
                    V1JobCondition(type="Failed", status="True", reason="test reason 3"),
                ],
                "test reason 3",
            ),
        ],
    )
    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_is_job_failed(self, mock_merger, mock_loader, conditions, expected_result):
        mock_job = V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE))
        mock_job.status = V1JobStatus(conditions=conditions)

        hook = KubernetesHook()
        actual_result = hook.is_job_failed(mock_job)

        assert actual_result == expected_result

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_is_job_failed_no_status(self, mock_merger, mock_loader):
        mock_job = V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE))
        mock_job.status = None

        hook = KubernetesHook()
        job_failed = hook.is_job_failed(mock_job)

        assert not job_failed

    @pytest.mark.parametrize(
        ("condition_type", "status", "expected_result"),
        [
            ("Complete", False, False),
            ("Complete", True, True),
            ("Failed", False, False),
            ("Failed", True, False),
            ("Suspended", False, False),
            ("Suspended", True, False),
            ("Unknown", False, False),
            ("Unknown", True, False),
        ],
    )
    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_is_job_successful(self, mock_merger, mock_loader, condition_type, status, expected_result):
        mock_job = V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE))
        mock_job.status = V1JobStatus(
            conditions=[V1JobCondition(type=condition_type, status="True" if status else "")]
        )

        hook = KubernetesHook()
        actual_result = hook.is_job_successful(mock_job)

        assert actual_result == expected_result

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_is_job_successful_no_status(self, mock_merger, mock_loader):
        mock_job = V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE))
        mock_job.status = None

        hook = KubernetesHook()
        job_successful = hook.is_job_successful(mock_job)

        assert not job_successful

    @pytest.mark.parametrize(
        ("condition_type", "status", "expected_result"),
        [
            ("Complete", False, False),
            ("Complete", True, True),
            ("Failed", False, False),
            ("Failed", True, True),
            ("Suspended", False, False),
            ("Suspended", True, False),
            ("Unknown", False, False),
            ("Unknown", True, False),
        ],
    )
    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_is_job_complete(self, mock_merger, mock_loader, condition_type, status, expected_result):
        mock_job = V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE))
        mock_job.status = V1JobStatus(
            conditions=[V1JobCondition(type=condition_type, status="True" if status else "")]
        )

        hook = KubernetesHook()
        actual_result = hook.is_job_complete(mock_job)

        assert actual_result == expected_result

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_is_job_complete_no_status(self, mock_merger, mock_loader):
        mock_job = V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE))
        mock_job.status = None

        hook = KubernetesHook()
        job_complete = hook.is_job_complete(mock_job)

        assert not job_complete

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    @patch(f"{HOOK_MODULE}.KubernetesHook.get_job_status", autospec=True)
    def test_wait_until_job_complete(self, mock_job_status, mock_kube_config_merger, mock_kube_config_loader):
        job_expected = V1Job(
            status=V1JobStatus(
                conditions=[
                    V1JobCondition(type="TestType1", status=""),
                    V1JobCondition(type="TestType2", status=""),
                    V1JobCondition(type="Complete", status="True"),
                ]
            )
        )
        mock_job_status.side_effect = [
            V1Job(status=V1JobStatus(conditions=None)),
            V1Job(status=V1JobStatus(conditions=[V1JobCondition(type="TestType", status="")])),
            V1Job(
                status=V1JobStatus(
                    conditions=[
                        V1JobCondition(type="TestType1", status=""),
                        V1JobCondition(type="TestType2", status=""),
                    ]
                )
            ),
            V1Job(
                status=V1JobStatus(
                    conditions=[
                        V1JobCondition(type="TestType1", status=""),
                        V1JobCondition(type="TestType2", status=""),
                        V1JobCondition(type="Complete", status=""),
                    ]
                )
            ),
            job_expected,
        ]

        hook = KubernetesHook()
        with patch(f"{HOOK_MODULE}.sleep", return_value=None, autospec=True) as mock_sleep:
            job_actual = hook.wait_until_job_complete(
                job_name=JOB_NAME, namespace=NAMESPACE, job_poll_interval=POLL_INTERVAL
            )

        mock_job_status.assert_has_calls([mock.call(hook, job_name=JOB_NAME, namespace=NAMESPACE)] * 5)
        mock_sleep.assert_has_calls([mock.call(POLL_INTERVAL)] * 4)
        assert job_actual == job_expected

    @patch(f"{HOOK_MODULE}.json.dumps", autospec=True)
    @patch(
        f"{HOOK_MODULE}.KubernetesHook.batch_v1_client",
        new_callable=_build_batch_v1_client_property_mock,
    )
    def test_create_job_retries_on_500_error(self, mock_client, mock_json_dumps):
        mock_client.return_value.create_namespaced_job.side_effect = [
            ApiException(status=500),
            MagicMock(spec=kubernetes.client.V1Job),
        ]

        hook = KubernetesHook()
        hook.create_job(job=V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE)))

        assert mock_client.return_value.create_namespaced_job.call_count == 2

    @patch(f"{HOOK_MODULE}.json.dumps", autospec=True)
    @patch(
        f"{HOOK_MODULE}.KubernetesHook.batch_v1_client",
        new_callable=_build_batch_v1_client_property_mock,
    )
    def test_create_job_fails_on_other_exception(self, mock_client, mock_json_dumps):
        mock_client.return_value.create_namespaced_job.side_effect = [ApiException(status=404)]

        hook = KubernetesHook()
        with pytest.raises(ApiException):
            hook.create_job(job=V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE)))

    @patch(f"{HOOK_MODULE}.json.dumps", autospec=True)
    @patch(
        f"{HOOK_MODULE}.KubernetesHook.batch_v1_client",
        new_callable=_build_batch_v1_client_property_mock,
    )
    def test_create_job_retries_five_times(self, mock_client, mock_json_dumps):
        mock_client.return_value.create_namespaced_job.side_effect = [
            ApiException(status=500),
            ApiException(status=500),
            ApiException(status=500),
            ApiException(status=500),
            ApiException(status=500),
        ]

        hook = KubernetesHook()
        with pytest.raises(ApiException):
            hook.create_job(job=V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE)))

        assert mock_client.return_value.create_namespaced_job.call_count == 5

    @pytest.mark.parametrize(
        ("given_namespace", "expected_namespace"),
        [
            (None, "default-namespace"),
            ("given-namespace", "given-namespace"),
        ],
    )
    @pytest.mark.parametrize(
        ("given_client", "expected_client"),
        [
            (None, mock.MagicMock(spec=kubernetes.client.ApiClient)),
            (mock_client := mock.MagicMock(spec=kubernetes.client.ApiClient), mock_client),  # type: ignore[name-defined]
        ],
    )
    @patch(f"{HOOK_MODULE}.utils.create_from_yaml", autospec=True)
    @patch(f"{HOOK_MODULE}.KubernetesHook.get_namespace", autospec=True)
    @patch(
        f"{HOOK_MODULE}.KubernetesHook.api_client",
        new_callable=lambda: PropertyMock(return_value=MagicMock(spec=kubernetes.client.ApiClient)),
    )
    def test_apply_from_yaml_file(
        self,
        mock_api_client,
        mock_get_namespace,
        mock_create_from_yaml,
        given_client,
        expected_client,
        given_namespace,
        expected_namespace,
    ):
        initial_kwargs = dict(
            api_client=given_client,
            yaml_objects=mock.MagicMock(spec=list),
            yaml_file=mock.MagicMock(spec=str),
            verbose=mock.MagicMock(spec=bool),
            namespace=given_namespace,
        )
        expected_kwargs = dict(
            k8s_client=expected_client,
            yaml_objects=initial_kwargs["yaml_objects"],
            yaml_file=initial_kwargs["yaml_file"],
            verbose=initial_kwargs["verbose"],
            namespace=expected_namespace,
        )
        mock_api_client.return_value = expected_client
        mock_get_namespace.return_value = expected_namespace

        KubernetesHook().apply_from_yaml_file(**initial_kwargs)

        mock_create_from_yaml.assert_called_once_with(**expected_kwargs)
        if given_client is None:
            mock_api_client.assert_called_once()
        if given_namespace is None:
            mock_get_namespace.assert_called_once()

    @mock.patch(HOOK_MODULE + ".sleep", autospec=True)
    @mock.patch(HOOK_MODULE + ".KubernetesHook.log", autospec=True)
    @mock.patch(HOOK_MODULE + ".KubernetesHook.get_deployment_status", autospec=True)
    def test_check_kueue_deployment_running(self, mock_get_deployment_status, mock_log, mock_sleep):
        mock_get_deployment_status.side_effect = [
            NOT_READY_DEPLOYMENT,
            READY_DEPLOYMENT,
        ]

        KubernetesHook().check_kueue_deployment_running(name=DEPLOYMENT_NAME, namespace=NAMESPACE)

        mock_log.info.assert_called_once_with("Waiting until Deployment will be ready...")
        mock_sleep.assert_called_once_with(2.0)

    @mock.patch(HOOK_MODULE + ".KubernetesHook.log", autospec=True)
    @mock.patch(HOOK_MODULE + ".KubernetesHook.get_deployment_status", autospec=True)
    def test_check_kueue_deployment_raise_exception(self, mock_get_deployment_status, mock_log):
        mock_get_deployment_status.side_effect = ValueError

        with pytest.raises(ValueError, match="Exception occurred while checking for Deployment status"):
            KubernetesHook().check_kueue_deployment_running(name=DEPLOYMENT_NAME, namespace=NAMESPACE)

        mock_log.exception.assert_called_once_with("Exception occurred while checking for Deployment status.")

    @mock.patch(f"{HOOK_MODULE}.yaml", spec=["safe_load_all"])
    @mock.patch(f"{HOOK_MODULE}.requests", autospec=True)
    def test_get_yaml_content_from_file(self, mock_requests, mock_yaml):
        mock_get = mock_requests.get
        mock_response = mock_get.return_value
        expected_response_text = "test response text"
        mock_response.text = expected_response_text
        mock_response.status_code = 200
        expected_result = list(mock_yaml.safe_load_all.return_value)

        result = KubernetesHook().get_yaml_content_from_file(YAML_URL)

        mock_get.assert_called_with(YAML_URL, allow_redirects=True)
        mock_yaml.safe_load_all.assert_called_with(expected_response_text)
        assert result == expected_result

    @mock.patch(f"{HOOK_MODULE}.yaml", spec=["safe_load_all"])
    @mock.patch(f"{HOOK_MODULE}.requests", autospec=True)
    def test_get_yaml_content_from_file_error(self, mock_requests, mock_yaml):
        mock_get = mock_requests.get
        mock_response = mock_get.return_value
        mock_response.status_code = 500
        expected_error_message = "Was not able to read the yaml file from given URL"

        with pytest.raises(AirflowException, match=expected_error_message):
            KubernetesHook().get_yaml_content_from_file(YAML_URL)

        mock_get.assert_called_with(YAML_URL, allow_redirects=True)
        mock_yaml.safe_load_all.assert_not_called()

    @patch("kubernetes.config.kube_config.KubeConfigLoader", autospec=True)
    @patch("kubernetes.config.incluster_config.InClusterConfigLoader", autospec=True)
    @patch("kubernetes.config.kube_config.KubeConfigMerger", autospec=True)
    def test_load_config_with_config_dict(self, kube_config_merger, incluster_config, kube_config_loader):
        hook = KubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_dict={"a": "b"},
            cluster_context=None,
        )
        api_conn = hook.get_conn()
        assert not incluster_config.called
        assert hook._is_in_cluster is False
        kube_config_loader.assert_called_once()
        assert isinstance(api_conn, kubernetes.client.api_client.ApiClient)


class TestKubernetesHookIncorrectConfiguration:
    @pytest.mark.parametrize(
        "conn_uri",
        (
            "kubernetes://?kube_config_path=/tmp/&kube_config=[1,2,3]",
            "kubernetes://?kube_config_path=/tmp/&in_cluster=[1,2,3]",
            "kubernetes://?kube_config=/tmp/&in_cluster=[1,2,3]",
        ),
    )
    def test_should_raise_exception_on_invalid_configuration(self, conn_uri):
        kubernetes_hook = KubernetesHook()
        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_KUBERNETES_DEFAULT=conn_uri),
            pytest.raises(AirflowException, match=MUTUALLY_EXCLUSIVE_CONFIG_ERROR),
        ):
            kubernetes_hook.get_conn()


class TestAsyncKubernetesHook:
    KUBE_CONFIG_MERGER = "kubernetes_asyncio.config.kube_config.KubeConfigMerger"
    INCLUSTER_CONFIG_LOADER = "kubernetes_asyncio.config.incluster_config.InClusterConfigLoader"
    KUBE_LOADER_CONFIG = "kubernetes_asyncio.config.kube_config.KubeConfigLoader"
    KUBE_CONFIG_FROM_DICT = "kubernetes_asyncio.config.kube_config.load_kube_config_from_dict"
    KUBE_API = "kubernetes_asyncio.client.api.core_v1_api.CoreV1Api.{}"
    KUBE_BATCH_API = "kubernetes_asyncio.client.api.batch_v1_api.BatchV1Api.{}"
    KUBE_ASYNC_HOOK = HOOK_MODULE + ".AsyncKubernetesHook.{}"
    SSL_CREATE = "kubernetes_asyncio.client.rest.ssl.create_default_context"

    STATIC_AUTH_CONFIG_DICT = {
        "apiVersion": "v1",
        "kind": "Config",
        "clusters": [{"name": "test", "cluster": {"server": "https://k8s.invalid:6443"}}],
        "users": [{"name": "test", "user": {"token": "static-token"}}],
        "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
        "current-context": "test",
    }

    EXEC_AUTH_CONFIG_DICT = {
        "apiVersion": "v1",
        "kind": "Config",
        "clusters": [{"name": "test", "cluster": {"server": "https://k8s.invalid:6443"}}],
        "users": [
            {
                "name": "test",
                "user": {
                    "exec": {
                        "apiVersion": "client.authentication.k8s.io/v1beta1",
                        "command": "aws",
                    }
                },
            }
        ],
        "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
        "current-context": "test",
    }

    @staticmethod
    def mock_await_result(return_value):
        f = Future()
        f.set_result(return_value)
        return f

    @pytest_asyncio.fixture
    async def kube_config_loader(self):
        with mock.patch(self.KUBE_LOADER_CONFIG, autospec=True) as kube_config_loader:
            kube_config_loader.return_value.load_and_set.return_value = self.mock_await_result(None)
            yield kube_config_loader

    @staticmethod
    @pytest.fixture
    def kubernetes_connection(create_connection_without_db):
        extra = {"kube_config": '{"test": "kube"}'}
        create_connection_without_db(
            Connection(
                conn_type="kubernetes",
                conn_id=CONN_ID,
                extra=json.dumps(extra),
            ),
        )
        yield
        clear_test_connections()

    @pytest_asyncio.fixture
    async def hook(self):
        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )
        yield hook
        await hook.close()

    @pytest.mark.asyncio
    @mock.patch(INCLUSTER_CONFIG_LOADER, autospec=True)
    @mock.patch(KUBE_LOADER_CONFIG, autospec=True)
    @mock.patch(KUBE_CONFIG_MERGER, autospec=True)
    async def test_load_config_with_incluster(self, kube_config_merger, kube_config_loader, incluster_config):
        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=True,
            config_file=None,
            cluster_context=None,
        )
        await hook._load_config()
        incluster_config.assert_called_once()
        assert not kube_config_loader.called
        assert not kube_config_merger.called

    @pytest.mark.asyncio
    @mock.patch(INCLUSTER_CONFIG_LOADER, autospec=True)
    @mock.patch(KUBE_CONFIG_MERGER, autospec=True)
    async def test_load_config_with_config_dict(
        self, kube_config_merger, incluster_config, kube_config_loader
    ):
        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_dict={"a": "b"},
            cluster_context=None,
        )
        await hook._load_config()
        assert not incluster_config.called
        assert hook._is_in_cluster is False
        kube_config_loader.assert_called_once_with(
            config_dict={"a": "b"}, config_base_path=None, active_context=None, temp_file_path=None
        )

    @pytest.mark.asyncio
    @mock.patch(INCLUSTER_CONFIG_LOADER, autospec=True)
    @mock.patch(KUBE_CONFIG_MERGER, autospec=True)
    async def test_load_config_with_config_dict_and_cluster_context(
        self, kube_config_merger, incluster_config, kube_config_loader
    ):
        cluster_context = "some_kubernetes_cluster"
        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_dict={"a": "b"},
            cluster_context=cluster_context,
        )
        await hook._load_config()
        assert not incluster_config.called
        assert hook._is_in_cluster is False
        kube_config_loader.assert_called_once_with(
            config_dict={"a": "b"}, config_base_path=None, active_context=cluster_context, temp_file_path=None
        )

    @pytest.mark.asyncio
    @mock.patch(INCLUSTER_CONFIG_LOADER, autospec=True)
    @mock.patch(KUBE_CONFIG_MERGER, autospec=True)
    async def test_load_config_with_conn_id(
        self,
        kube_config_merger,
        incluster_config,
        kube_config_loader,
        kubernetes_connection,
    ):
        hook = AsyncKubernetesHook(
            conn_id=CONN_ID,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )
        await hook._load_config()
        assert not incluster_config.called
        kube_config_loader.assert_called_once()
        kube_config_merger.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch(INCLUSTER_CONFIG_LOADER, autospec=True)
    @mock.patch(KUBE_CONFIG_MERGER, autospec=True)
    async def test_load_config_with_conn_id_kube_config_path(
        self, kube_config_merger, incluster_config, kube_config_loader, tmp_path, create_connection_without_db
    ):
        file_name = f"{tmp_path}/config"
        extra = {"kube_config_path": file_name}
        try:
            create_connection_without_db(
                Connection(
                    conn_type="kubernetes",
                    conn_id=CONN_ID,
                    extra=json.dumps(extra),
                ),
            )
            async with await anyio.open_file(file_name, "w+") as f:
                yaml.dump({"a": "b"}, f)
            hook = AsyncKubernetesHook(
                conn_id=CONN_ID,
                in_cluster=False,
                config_file=None,
                cluster_context=None,
            )
            await hook._load_config()
            assert not incluster_config.called
            kube_config_loader.assert_called_once()
            kube_config_merger.assert_called_once()
        except:
            raise
        finally:
            clear_test_connections()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("in_cluster_fails", [True, False], ids=["outside-a-pod", "in-a-pod"])
    @mock.patch(INCLUSTER_CONFIG_LOADER, autospec=True)
    @mock.patch(KUBE_CONFIG_MERGER, autospec=True)
    async def test_load_config_with_default_client(
        self,
        kube_config_merger,
        incluster_config,
        kube_config_loader,
        in_cluster_fails,
    ):
        """Without configuration, try the in-cluster configuration first, then the default kubeconfig file."""
        if in_cluster_fails:
            incluster_config.return_value.load_and_set.side_effect = async_config.ConfigException("any")
        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )
        kube_client = await hook._load_config()

        incluster_config.assert_called_once()
        if in_cluster_fails:
            kube_config_loader.assert_called_once()
            kube_config_merger.assert_called_once()
        else:
            kube_config_loader.assert_not_called()
            kube_config_merger.assert_not_called()
            assert hook._client_cacheable is True
        assert hook._is_in_cluster is not in_cluster_fails
        # It should return None in case when default client is used
        assert kube_client is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "connection_extras",
        [
            pytest.param({}, id="no_connection_extras"),
            pytest.param({"kube_config_path": ASYNC_CONFIG_PATH}, id="overrides_connection_kube_config_path"),
        ],
    )
    @mock.patch(f"{HOOK_MODULE}.async_config.load_kube_config", autospec=True)
    async def test_load_config_with_config_file(self, mock_load_kube_config, connection_extras, tmp_path):
        kubeconfig_file = tmp_path / "config"
        kubeconfig_file.write_text("{}")

        hook = AsyncKubernetesHook(connection_extras=connection_extras, config_file=str(kubeconfig_file))
        await hook._load_config()

        mock_load_kube_config.assert_awaited_once_with(
            config_file=str(kubeconfig_file),
            client_configuration=hook.client_configuration,
            context=None,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("competing_kwargs", "connection_extras"),
        [
            pytest.param({"in_cluster": True}, {}, id="in_cluster"),
            pytest.param({"config_dict": {"test": "kube"}}, {}, id="config_dict"),
            pytest.param({}, {"kube_config": '{"test": "kube"}'}, id="kube_config"),
        ],
    )
    async def test_load_config_with_mutually_exclusive_params(self, competing_kwargs, connection_extras):
        hook = AsyncKubernetesHook(
            connection_extras=connection_extras,
            config_file=ASYNC_CONFIG_PATH,
            cluster_context=None,
            **competing_kwargs,
        )
        with pytest.raises(AirflowException, match=MUTUALLY_EXCLUSIVE_CONFIG_ERROR):
            await hook._load_config()

    @pytest.mark.parametrize(
        ("kubeconfig_data", "context", "expected"),
        [
            pytest.param(
                {
                    "current-context": "ctx1",
                    "contexts": [{"name": "ctx1", "context": {"user": "user1"}}],
                    "users": [{"name": "user1", "user": {"exec": {"command": "aws"}}}],
                },
                None,
                True,
                id="active_context_user_has_exec",
            ),
            pytest.param(
                {
                    "current-context": "ctx1",
                    "contexts": [{"name": "ctx1", "context": {"user": "user1"}}],
                    "users": [{"name": "user1", "user": {"token": "abc123"}}],
                },
                None,
                False,
                id="active_context_user_has_static_token",
            ),
            pytest.param(
                {
                    "current-context": "ctx1",
                    "contexts": [{"name": "ctx1", "context": {"user": "user1"}}],
                    "users": [
                        {"name": "user1", "user": {"token": "abc123"}},
                        {"name": "user2", "user": {"exec": {"command": "aws"}}},
                    ],
                },
                None,
                False,
                id="only_inactive_user_has_exec",
            ),
            pytest.param(
                {
                    "users": [{"name": "user1", "user": {"exec": {"command": "aws"}}}],
                },
                None,
                True,
                id="no_contexts_fallback_any_user_has_exec",
            ),
        ],
    )
    def test_uses_exec_auth(self, kubeconfig_data, context, expected):
        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False)
        assert hook._uses_exec_auth(kubeconfig_data, context=context) is expected

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config_from_dict",
        autospec=True,
    )
    async def test_load_config_no_caching_when_exec_auth(self, mock_load):
        mock_load.return_value = None
        exec_config = {
            "current-context": "ctx1",
            "contexts": [{"name": "ctx1", "context": {"user": "user1"}}],
            "users": [{"name": "user1", "user": {"exec": {"command": "aws eks get-token"}}}],
        }
        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False, config_dict=exec_config)
        await hook._load_config()
        assert hook._client_cacheable is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("kubeconfig_content", "expected_cached"),
        [
            pytest.param(
                (
                    "current-context: ctx1\n"
                    "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
                    "users:\n- name: user1\n  user:\n    exec:\n      command: aws eks get-token\n"
                ),
                False,
                id="kube_config_path_with_exec",
            ),
            pytest.param(
                (
                    "current-context: ctx1\n"
                    "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
                    "users:\n- name: user1\n  user:\n    token: static-token\n"
                ),
                True,
                id="kube_config_path_no_exec",
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config", autospec=True
    )
    async def test_load_config_caching_behavior_kube_config_path(
        self, mock_load_file, tmp_path, kubeconfig_content, expected_cached
    ):
        mock_load_file.return_value = None
        kubeconfig_file = tmp_path / "kubeconfig.yaml"
        kubeconfig_file.write_text(kubeconfig_content)

        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False)
        hook._get_field = mock.create_autospec(
            hook._get_field,
            side_effect=lambda field: str(kubeconfig_file) if field == "kube_config_path" else None,
        )
        await hook._load_config()
        assert hook._client_cacheable is expected_cached

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("kubeconfig", "expected_cached"),
        [
            pytest.param(
                {
                    "current-context": "ctx1",
                    "contexts": [{"name": "ctx1", "context": {"user": "user1"}}],
                    "users": [{"name": "user1", "user": {"token": "static-token"}}],
                },
                True,
                id="dict_kubeconfig_no_exec",
            ),
            pytest.param(
                (
                    "current-context: ctx1\n"
                    "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
                    "users:\n- name: user1\n  user:\n    exec:\n      command: aws\n"
                ),
                False,
                id="string_kubeconfig_with_exec",
            ),
            pytest.param(
                (
                    "current-context: ctx1\n"
                    "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
                    "users:\n- name: user1\n  user:\n    token: static-token\n"
                ),
                True,
                id="string_kubeconfig_no_exec",
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config", autospec=True
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config_from_dict",
        autospec=True,
    )
    async def test_load_config_caching_behavior(
        self, mock_load_dict, mock_load_file, kubeconfig, expected_cached
    ):
        mock_load_dict.return_value = None
        mock_load_file.return_value = None
        if isinstance(kubeconfig, dict):
            hook = AsyncKubernetesHook(conn_id=None, in_cluster=False, config_dict=kubeconfig)
        else:
            hook = AsyncKubernetesHook(conn_id=None, in_cluster=False)
            hook._get_field = mock.create_autospec(
                hook._get_field,
                side_effect=lambda field: kubeconfig if field == "kube_config" else None,
            )
        await hook._load_config()
        assert hook._client_cacheable is expected_cached

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("kubeconfig_content", "extra_default_paths", "expected_cached"),
        [
            pytest.param(
                (
                    "current-context: ctx1\n"
                    "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
                    "users:\n- name: user1\n  user:\n    exec:\n      command: aws eks get-token\n"
                ),
                0,
                False,
                id="default_kubeconfig_with_exec",
            ),
            pytest.param(
                (
                    "current-context: ctx1\n"
                    "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
                    "users:\n- name: user1\n  user:\n    token: static-token\n"
                ),
                0,
                True,
                id="default_kubeconfig_no_exec",
            ),
            pytest.param(
                (
                    "current-context: ctx1\n"
                    "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
                    "users:\n- name: user1\n  user:\n    token: static-token\n"
                ),
                1,
                False,
                id="default_kubeconfig_merged_from_several_files",
            ),
        ],
    )
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config", autospec=True
    )
    async def test_load_config_caching_behavior_default_kubeconfig(
        self, mock_load_file, tmp_path, kubeconfig_content, extra_default_paths, expected_cached
    ):
        mock_load_file.return_value = None
        kubeconfig_file = tmp_path / "config"
        kubeconfig_file.write_text(kubeconfig_content)
        extra_files = []
        for index in range(extra_default_paths):
            extra_file = tmp_path / f"extra{index}.yaml"
            extra_file.write_text(kubeconfig_content)
            extra_files.append(str(extra_file))
        default_location = os.pathsep.join([str(kubeconfig_file), *extra_files])

        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False)
        hook._get_field = mock.create_autospec(hook._get_field, return_value=None)
        with mock.patch(f"{HOOK_MODULE}.async_config.KUBE_CONFIG_DEFAULT_LOCATION", default_location):
            await hook._load_config()

        mock_load_file.assert_awaited_once()
        assert hook._client_cacheable is expected_cached

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config", autospec=True
    )
    async def test_load_config_default_kubeconfig_ignores_paths_that_do_not_exist(
        self, mock_load_file, tmp_path
    ):
        mock_load_file.return_value = None
        kubeconfig_file = tmp_path / "config"
        kubeconfig_file.write_text(
            "current-context: ctx1\n"
            "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
            "users:\n- name: user1\n  user:\n    token: static-token\n"
        )
        default_location = os.pathsep.join([str(kubeconfig_file), str(tmp_path / "missing.yaml")])

        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False)
        hook._get_field = mock.create_autospec(hook._get_field, return_value=None)
        with mock.patch(f"{HOOK_MODULE}.async_config.KUBE_CONFIG_DEFAULT_LOCATION", default_location):
            await hook._load_config()

        assert hook._client_cacheable is True

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config", autospec=True
    )
    async def test_load_config_default_kubeconfig_expands_home_directory(
        self, mock_load_file, tmp_path, monkeypatch
    ):
        mock_load_file.return_value = None
        kube_dir = tmp_path / ".kube"
        kube_dir.mkdir()
        (kube_dir / "config").write_text(
            "current-context: ctx1\n"
            "contexts:\n- name: ctx1\n  context:\n    user: user1\n"
            "users:\n- name: user1\n  user:\n    token: static-token\n"
        )
        monkeypatch.setenv("HOME", str(tmp_path))

        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False)
        hook._get_field = mock.create_autospec(hook._get_field, return_value=None)
        with mock.patch(f"{HOOK_MODULE}.async_config.KUBE_CONFIG_DEFAULT_LOCATION", "~/.kube/config"):
            await hook._load_config()

        assert hook._client_cacheable is True

    @pytest.mark.asyncio
    @mock.patch(KUBE_API.format("list_namespaced_event"), autospec=True)
    async def test_async_get_pod_events_with_resource_version(
        self, mock_list_namespaced_event, kube_config_loader, hook
    ):
        """Test getting pod events with resource_version parameter."""
        mock_event = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event.metadata.name = "test-event"
        mock_events = CoreV1EventList(items=[])
        mock_events.items = [mock_event]
        mock_list_namespaced_event.return_value = self.mock_await_result(mock_events)

        result = await hook.get_pod_events(name=POD_NAME, namespace=NAMESPACE, resource_version="12345")

        mock_list_namespaced_event.assert_called_once()
        assert mock_list_namespaced_event.call_args.kwargs == {
            "field_selector": f"involvedObject.name={POD_NAME}",
            "namespace": NAMESPACE,
            "resource_version": "12345",
            "resource_version_match": "NotOlderThan",
        }
        assert result == mock_events

    @pytest.mark.asyncio
    @mock.patch(KUBE_API.format("list_namespaced_event"), autospec=True)
    async def test_async_get_pod_events_without_resource_version(
        self, mock_list_namespaced_event, kube_config_loader, hook
    ):
        """Test getting pod events without resource_version parameter."""
        mock_event = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event.metadata.name = "test-event"
        mock_events = CoreV1EventList(items=[])
        mock_events.items = [mock_event]
        mock_list_namespaced_event.return_value = self.mock_await_result(mock_events)

        result = await hook.get_pod_events(name=POD_NAME, namespace=NAMESPACE)

        mock_list_namespaced_event.assert_called_once()
        assert mock_list_namespaced_event.call_args.kwargs == {
            "field_selector": f"involvedObject.name={POD_NAME}",
            "namespace": NAMESPACE,
        }
        assert result == mock_events

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook.get_pod", autospec=True
    )
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    @mock.patch(KUBE_API.format("list_namespaced_event"), autospec=True)
    async def test_async_watch_pod_events(
        self, mock_list_namespaced_event, mock_watch_class, mock_get_pod, kube_config_loader, hook
    ):
        """Test watching pod events using Watch API."""
        mock_event1 = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event1.metadata.uid = "event-1"
        mock_event2 = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event2.metadata.uid = "event-2"

        async def async_generator(*_, **__):
            yield {"object": mock_event1}
            yield {"object": mock_event2}

        mock_watch = mock.Mock(spec=["stream", "stop"])
        mock_watch_class.return_value = mock_watch
        mock_watch.stream = mock.Mock(spec=["__call__"], side_effect=async_generator)

        mock_pod = V1Pod(status=V1PodStatus(phase="Running"))
        mock_get_pod.return_value = mock_pod

        events = []
        async_event_generator = hook.watch_pod_events(
            name=POD_NAME, namespace=NAMESPACE, resource_version="12345", timeout_seconds=30
        )

        async for event in async_event_generator:
            events.append(event)
            if len(events) == 2:
                break

        await async_event_generator.aclose()

        assert len(events) == 2
        assert events[0] == mock_event1
        assert events[1] == mock_event2
        mock_watch.stop.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook.get_pod", autospec=True
    )
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    @mock.patch(KUBE_API.format("list_namespaced_event"), autospec=True)
    async def test_async_watch_pod_events_permission_error_fallback(
        self, mock_list_namespaced_event, mock_watch_class, mock_get_pod, kube_config_loader, hook
    ):
        """Test fallback to polling when watch permission is denied."""

        # Simulate permission error on watch
        async def async_generator_with_error(*_, **__):
            raise async_client.exceptions.ApiException(status=403)
            yield

        mock_watch = mock.Mock(spec=["stream", "stop"])
        mock_watch_class.return_value = mock_watch
        mock_watch.stream = mock.Mock(spec=["__call__"], side_effect=async_generator_with_error)

        # Setup fallback polling
        mock_event = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event.metadata.uid = "event-1"
        mock_events = CoreV1EventList(items=[])
        mock_events.items = [mock_event]
        mock_list_namespaced_event.return_value = self.mock_await_result(mock_events)

        mock_pod = V1Pod(status=V1PodStatus(phase="Running"))
        mock_get_pod.return_value = mock_pod

        events = []
        async for event in hook.watch_pod_events(
            name=POD_NAME, namespace=NAMESPACE, resource_version="12345", timeout_seconds=30
        ):
            events.append(event)
            break

        assert len(events) == 1
        assert events[0] == mock_event
        assert hook._event_polling_fallback is True

    @staticmethod
    def _failing_stream(exc):
        """A ``Watch.stream`` replacement that raises on first iteration."""

        async def stream(*_, **__):
            raise exc
            yield  # pragma: no cover - makes this an async generator

        return stream()

    @staticmethod
    def _event_stream(*events, then_raise=None):
        """A ``Watch.stream`` replacement that yields ``events``, then ends or raises."""

        async def stream(*_, **__):
            for event in events:
                yield {"object": event}
            if then_raise is not None:
                raise then_raise

        return stream()

    def _watch_returning(self, mock_watch_class, streams):
        mock_watch = mock.Mock(spec=["stream", "stop"])
        mock_watch.stream.side_effect = streams
        mock_watch_class.return_value = mock_watch
        return mock_watch

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "exception",
        [
            pytest.param(async_client.ApiException(status=503), id="transient_status"),
            pytest.param(ServerDisconnectedError("before headers"), id="dropped_connection"),
            pytest.param(ClientPayloadError("stream truncated"), id="truncated_payload"),
            pytest.param(TimeoutError("read timeout"), id="half_open_connection"),
        ],
    )
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    async def test_async_watch_pod_events_reconnects_on_transient_error(
        self, mock_watch_class, mock_get_pod, mock_sleep, exception, kube_config_loader
    ):
        mock_pod = mock.MagicMock(spec=async_client.V1Pod)
        mock_pod.status.phase = "Running"
        mock_get_pod.return_value = mock_pod

        first_event = mock.Mock(spec=async_client.CoreV1Event)
        first_event.metadata.resource_version = "99"
        second_event = mock.Mock(spec=async_client.CoreV1Event)
        second_event.metadata.resource_version = "100"
        mock_watch = self._watch_returning(
            mock_watch_class,
            [
                self._event_stream(first_event, then_raise=exception),
                self._event_stream(second_event),
            ],
        )

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        events = []
        async for event in hook.watch_pod_events(name=POD_NAME, namespace=NAMESPACE):
            events.append(event)
            if event is second_event:
                break

        assert events == [first_event, second_event]
        assert mock_watch.stream.call_count == 2
        mock_sleep.assert_awaited_once_with(max(API_RETRY_WAIT_MIN, 1))
        # The reconnect resumes after the last event delivered, not from the start.
        assert mock_watch.stream.call_args_list[1].kwargs["resource_version"] == "99"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("wait_min", "wait_max", "expected_delays"),
        [
            pytest.param(1, 15, [1, 2, 4, 8], id="default_bounds"),
            pytest.param(0, 15, [1, 2, 4, 8], id="zero_minimum"),
            pytest.param(3, 15, [3, 3, 4, 8], id="minimum_above_first_delays"),
            pytest.param(1, 3, [1, 2, 3, 3], id="maximum_below_last_delays"),
        ],
    )
    @mock.patch(HOOK_MODULE + ".API_RETRIES", 5)
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    async def test_async_watch_pod_events_gives_up_after_retry_budget(
        self,
        mock_watch_class,
        mock_get_pod,
        mock_sleep,
        wait_min,
        wait_max,
        expected_delays,
        kube_config_loader,
    ):
        mock_pod = mock.MagicMock(spec=async_client.V1Pod)
        mock_pod.status.phase = "Running"
        mock_get_pod.return_value = mock_pod

        mock_watch = self._watch_returning(
            mock_watch_class,
            [self._failing_stream(async_client.ApiException(status=503)) for _ in range(5)],
        )

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        with (
            mock.patch(HOOK_MODULE + ".API_RETRY_WAIT_MIN", wait_min),
            mock.patch(HOOK_MODULE + ".API_RETRY_WAIT_MAX", wait_max),
            pytest.raises(async_client.ApiException) as exc_info,
        ):
            async for _ in hook.watch_pod_events(name=POD_NAME, namespace=NAMESPACE):
                pass

        assert exc_info.value.status == 503
        assert mock_watch.stream.call_count == 5
        assert [call.args[0] for call in mock_sleep.await_args_list] == expected_delays

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "proof_of_connection",
        [
            pytest.param("event", id="event_delivered"),
            pytest.param("clean_end", id="stream_ended_without_events"),
        ],
    )
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    async def test_async_watch_pod_events_resets_retry_budget_when_connection_works(
        self, mock_watch_class, mock_get_pod, mock_sleep, proof_of_connection, kube_config_loader
    ):
        """More transient errors than the budget allows are survived when the connection works in between."""
        mock_pod = mock.MagicMock(spec=async_client.V1Pod)
        mock_pod.status.phase = "Running"
        mock_get_pod.return_value = mock_pod

        mock_event = mock.Mock(spec=async_client.CoreV1Event)
        mock_event.metadata.resource_version = "99"
        last_event = mock.Mock(spec=async_client.CoreV1Event)
        last_event.metadata.resource_version = "100"

        streams = []
        for _ in range(API_RETRIES):
            error = async_client.ApiException(status=503)
            if proof_of_connection == "event":
                streams.append(self._event_stream(mock_event, then_raise=error))
            else:
                streams.extend([self._failing_stream(error), self._event_stream()])
        streams.append(self._event_stream(last_event))
        self._watch_returning(mock_watch_class, streams)

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        async for event in hook.watch_pod_events(name=POD_NAME, namespace=NAMESPACE):
            if event is last_event:
                break

        # Every backoff is the first one, so no error was counted on top of an earlier one.
        assert [call.args[0] for call in mock_sleep.await_args_list] == [
            max(API_RETRY_WAIT_MIN, 1)
        ] * API_RETRIES

    @staticmethod
    def _watch_response(status, headers=None):
        """A response to the watch request; an error one carries the Status body the API server sends."""
        body = b""
        if status >= 300:
            body = json.dumps({"kind": "Status", "apiVersion": "v1", "code": status}).encode()
        response = mock.Mock(spec=ClientResponse)
        response.status = status
        response.reason = "reason"
        response.headers = headers or {}
        response.read.return_value = body
        response.content = mock.Mock(spec=["readline"])
        response.content.readline = mock.AsyncMock(
            spec=partial(StreamReader.readline, mock.sentinel.spec_instance), side_effect=[body, b""]
        )
        return response

    @pytest.mark.asyncio
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    @mock.patch.object(async_client.CoreV1Api, "list_namespaced_event", autospec=True)
    async def test_async_watch_pod_events_waits_as_long_as_retry_after_asks(
        self, mock_list_namespaced_event, mock_get_pod, mock_sleep, kube_config_loader
    ):
        """The real Watch drops the headers of a failed watch request, so this runs through it."""
        mock_pod = mock.MagicMock(spec=async_client.V1Pod)
        mock_pod.status.phase = "Running"
        mock_get_pod.return_value = mock_pod
        # The generated client method is a plain function that returns an awaitable.
        # The 404 ends the watch after the one reconnect.
        throttled = self._watch_response(429, {"Retry-After": "7"})
        mock_list_namespaced_event.side_effect = mock.AsyncMock(
            spec=partial(async_client.CoreV1Api.list_namespaced_event, mock.sentinel.spec_instance),
            side_effect=[throttled, self._watch_response(404)],
        )

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        async for _ in hook.watch_pod_events(name=POD_NAME, namespace=NAMESPACE):
            pass

        assert mock_list_namespaced_event.call_count == 2
        mock_sleep.assert_awaited_once_with(7)
        throttled.release.assert_called_once()

    @pytest.mark.asyncio
    async def test_raise_for_watch_status_passes_a_successful_response_through(self):
        response = self._watch_response(200)

        async def list_events(**_):
            return response

        result = await _raise_for_watch_status(list_events)(namespace=NAMESPACE)

        assert result is response
        response.read.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_raise_for_watch_status_keeps_the_return_type_watch_reads(self):
        """Watch finds the event type in the list call's docstring, so the wrapper must keep it."""
        watch = async_watch.Watch()
        try:
            wrapped = _raise_for_watch_status(async_client.CoreV1Api.list_namespaced_event)

            assert watch.get_return_type(wrapped) == "CoreV1Event"
        finally:
            await watch.close()

    @pytest.mark.asyncio
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    async def test_async_watch_pod_events_does_not_retry_failed_pod_read(
        self, mock_watch_class, mock_get_pod, mock_sleep, kube_config_loader
    ):
        """get_pod has its own retry, so its failure ends the watch instead of being retried again."""
        mock_get_pod.side_effect = async_client.ApiException(status=503)
        mock_watch = self._watch_returning(mock_watch_class, [])

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        with pytest.raises(async_client.ApiException) as exc_info:
            async for _ in hook.watch_pod_events(name=POD_NAME, namespace=NAMESPACE):
                pass

        assert exc_info.value.status == 503
        mock_get_pod.assert_awaited_once()
        mock_watch.stream.assert_not_called()
        mock_sleep.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    async def test_async_watch_pod_events_does_not_retry_non_transient_status(
        self, mock_watch_class, mock_get_pod, mock_sleep, kube_config_loader
    ):
        """422 is neither transient nor one of the statuses the loop handles, so it must fail fast."""
        mock_pod = mock.MagicMock(spec=async_client.V1Pod)
        mock_pod.status.phase = "Running"
        mock_get_pod.return_value = mock_pod

        mock_watch = self._watch_returning(
            mock_watch_class, [self._failing_stream(async_client.ApiException(status=422))]
        )

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        with pytest.raises(async_client.ApiException) as exc_info:
            async for _ in hook.watch_pod_events(name=POD_NAME, namespace=NAMESPACE):
                pass

        assert exc_info.value.status == 422
        assert mock_watch.stream.call_count == 1
        mock_sleep.assert_not_awaited()

    @pytest.mark.asyncio
    @mock.patch(KUBE_API.format("list_namespaced_event"), autospec=True)
    @mock.patch("asyncio.sleep", autospec=True)
    async def test_async_watch_pod_events_polling_fallback(
        self, mock_sleep, mock_list_namespaced_event, kube_config_loader, hook
    ):
        """Test polling fallback method."""
        mock_event1 = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event1.metadata.uid = "event-1"
        mock_event2 = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event2.metadata.uid = "event-2"
        mock_events = CoreV1EventList(items=[])
        mock_events.items = [mock_event1, mock_event2]
        mock_list_namespaced_event.return_value = self.mock_await_result(mock_events)

        events = []
        async for event in hook.watch_pod_events_polling_fallback(
            name=POD_NAME, namespace=NAMESPACE, resource_version="12345", interval=10
        ):
            events.append(event)

        assert len(events) == 2
        assert events[0] == mock_event1
        assert events[1] == mock_event2
        mock_list_namespaced_event.assert_called_once()
        assert mock_list_namespaced_event.call_args.kwargs == {
            "field_selector": f"involvedObject.name={POD_NAME}",
            "namespace": NAMESPACE,
            "resource_version": "12345",
            "resource_version_match": "NotOlderThan",
        }
        mock_sleep.assert_called_once_with(10)

    @pytest.mark.asyncio
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    @mock.patch(KUBE_API.format("list_namespaced_event"), autospec=True)
    async def test_async_watch_pod_events_uses_fallback_if_already_set(
        self, mock_list_namespaced_event, mock_watch_class, kube_config_loader, hook
    ):
        """Test that watch uses polling fallback if flag is already set."""
        hook._event_polling_fallback = True

        mock_event = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event.metadata.uid = "event-1"
        mock_events = CoreV1EventList(items=[])
        mock_events.items = [mock_event]
        mock_list_namespaced_event.return_value = self.mock_await_result(mock_events)

        events = []
        async for event in hook.watch_pod_events(name=POD_NAME, namespace=NAMESPACE, timeout_seconds=30):
            events.append(event)
            break

        # Watch API should not be called
        mock_watch_class.assert_not_called()
        # Polling should be used
        assert len(events) == 1
        assert events[0] == mock_event

    @pytest.mark.asyncio
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook.get_pod", autospec=True
    )
    async def test_watch_pod_events_reconnects_after_stream_timeout(
        self,
        mock_get_pod,
        mock_watch_class,
        kube_config_loader,
        hook,
    ):
        """
        The watch should reconnect when the watch stream ends (e.g. timeout)
        and continue yielding events until the pod terminates.
        """

        mock_get_pod.side_effect = [
            V1Pod(status=V1PodStatus(phase="Running")),
            V1Pod(status=V1PodStatus(phase="Running")),
        ]

        mock_event1 = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event1.metadata.uid = "event-1"
        mock_event2 = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event2.metadata.uid = "event-2"

        # Simulate a watch stream ending naturally (e.g. server-side timeout).
        # The hook should reconnect and continue watching.
        async def timed_out_stream(*_, **__):
            yield {"object": mock_event1}
            return

        async def fresh_stream(*_, **__):
            yield {"object": mock_event2}

        watch_instance1 = mock.Mock(spec=["stream", "stop"])
        watch_instance1.stream = mock.Mock(spec=["__call__"], side_effect=timed_out_stream)

        watch_instance2 = mock.Mock(spec=["stream", "stop"])
        watch_instance2.stream = mock.Mock(spec=["__call__"], side_effect=fresh_stream)

        mock_watch_class.side_effect = [watch_instance1, watch_instance2]

        events = []

        async for event in hook.watch_pod_events(
            name=POD_NAME, namespace=NAMESPACE, resource_version="12345", timeout_seconds=1
        ):
            events.append(event)
            if len(events) == 2:
                break

        assert events == [mock_event1, mock_event2]
        assert mock_watch_class.call_count == 2

    @pytest.mark.asyncio
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook.get_pod", autospec=True
    )
    async def test_watch_pod_events_restarts_on_stale_resource_version(
        self,
        mock_get_pod,
        mock_watch_class,
        kube_config_loader,
        hook,
    ):
        """
        When the Kubernetes API reports resourceVersion too old (410),
        the watch should restart from the current state instead of failing.
        """

        mock_get_pod.side_effect = [
            V1Pod(status=V1PodStatus(phase="Running")),
            V1Pod(status=V1PodStatus(phase="Running")),
        ]

        mock_event = CoreV1Event(metadata=V1ObjectMeta(), involved_object=V1ObjectReference())
        mock_event.metadata.uid = "event"
        mock_event.metadata.resource_version = "2"

        # Kubernetes signals a stale resourceVersion with HTTP 410.
        # This should trigger a watch restart instead of failing the generator.
        async def async_generator_with_error(*_, **__):
            raise async_client.exceptions.ApiException(status=410)
            yield

        async def fresh_stream(*_, **__):
            yield {"object": mock_event}

        watch_instance1 = mock.Mock(spec=["stream", "stop"])
        watch_instance1.stream = mock.Mock(spec=["__call__"], side_effect=async_generator_with_error)

        watch_instance2 = mock.Mock(spec=["stream", "stop"])
        watch_instance2.stream = mock.Mock(spec=["__call__"], side_effect=fresh_stream)

        mock_watch_class.side_effect = [watch_instance1, watch_instance2]

        events = []
        async for event in hook.watch_pod_events(
            name=POD_NAME, namespace=NAMESPACE, resource_version="1", timeout_seconds=1
        ):
            events.append(event)
            break

        assert events == [mock_event]
        assert mock_watch_class.call_count == 2

    @pytest.mark.asyncio
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook.get_pod", autospec=True
    )
    async def test_watch_pod_events_stops_on_pod_not_found(
        self,
        mock_get_pod,
        mock_watch_class,
        kube_config_loader,
        hook,
    ):
        """
        Verify that watch_pod_events stops cleanly when the pod no longer exists (404).
        """

        # Pod lifecycle is authoritative; a 404 means the watch must terminate cleanly.
        mock_get_pod.side_effect = async_client.exceptions.ApiException(status=404)

        mock_watch = mock.Mock(spec=["stream", "stop"])
        mock_watch_class.return_value = mock_watch

        events = []
        async for event in hook.watch_pod_events(
            name=POD_NAME,
            namespace=NAMESPACE,
        ):
            events.append(event)

        # No events should be yielded.
        assert events == []

    @pytest.mark.parametrize("pod_status", ("Succeeded", "Failed"))
    @pytest.mark.asyncio
    @mock.patch("kubernetes_asyncio.watch.Watch", autospec=True)
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.AsyncKubernetesHook.get_pod", autospec=True
    )
    async def test_watch_pod_events_stops_on_pod_completion(
        self,
        mock_get_pod,
        mock_watch_class,
        pod_status,
        kube_config_loader,
        hook,
    ):
        """
        Verify that watch_pod_events stops immediately when the pod
        is already in a terminal phase.
        """

        mock_watch = mock.Mock(spec=["stream", "stop"])
        mock_watch_class.return_value = mock_watch

        mock_pod = V1Pod(status=V1PodStatus(phase=pod_status))
        mock_get_pod.return_value = mock_pod

        events = []
        async for event in hook.watch_pod_events(
            name=POD_NAME,
            namespace=NAMESPACE,
        ):
            events.append(event)

        # No events should be yielded.
        assert events == []

    @pytest.mark.asyncio
    @mock.patch(KUBE_API.format("read_namespaced_pod"), autospec=True)
    async def test_get_pod(self, lib_method, kube_config_loader, hook):
        lib_method.return_value = self.mock_await_result(None)

        await hook.get_pod(
            name=POD_NAME,
            namespace=NAMESPACE,
        )

        lib_method.assert_called_once()
        assert lib_method.call_args.kwargs == {"name": POD_NAME, "namespace": NAMESPACE}

    @pytest.mark.asyncio
    @mock.patch(KUBE_API.format("delete_namespaced_pod"), autospec=True)
    async def test_delete_pod(self, lib_method, kube_config_loader, hook):
        lib_method.return_value = self.mock_await_result(None)

        await hook.delete_pod(
            name=POD_NAME,
            namespace=NAMESPACE,
        )

        lib_method.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch(KUBE_API.format("read_namespaced_pod_log"), autospec=True)
    async def test_read_logs(self, lib_method, kube_config_loader, hook):
        mock_raw_resp = mock.create_autospec(ClientResponse, instance=True)
        mock_raw_resp.read.return_value = b"2023-01-11 Some string logs..."
        lib_method.return_value = self.mock_await_result(mock_raw_resp)

        logs = await hook.read_logs(
            name=POD_NAME,
            namespace=NAMESPACE,
            container_name=CONTAINER_NAME,
            since_seconds=10,
        )

        lib_method.assert_called_once()
        assert lib_method.call_args.kwargs == {
            "name": POD_NAME,
            "namespace": NAMESPACE,
            "container": CONTAINER_NAME,
            "follow": False,
            "timestamps": True,
            "since_seconds": 10,
            "_preload_content": False,
        }
        assert len(logs) == 1
        assert "2023-01-11 Some string logs..." in logs

    @pytest.mark.asyncio
    @mock.patch(KUBE_API.format("read_namespaced_pod_log"), autospec=True)
    async def test_read_logs_handles_non_utf8_bytes(self, lib_method, kube_config_loader, hook):
        """Non-UTF-8 bytes in pod logs are replaced instead of raising UnicodeDecodeError."""
        mock_raw_resp = mock.create_autospec(ClientResponse, instance=True)
        mock_raw_resp.read.return_value = b"2023-01-11 valid line\n2023-01-11 broken \x80\x81 bytes"
        lib_method.return_value = self.mock_await_result(mock_raw_resp)

        logs = await hook.read_logs(
            name=POD_NAME,
            namespace=NAMESPACE,
            container_name=CONTAINER_NAME,
        )

        assert len(logs) == 2
        assert "valid line" in logs[0]
        # Non-UTF-8 bytes replaced with U+FFFD
        assert "\ufffd" in logs[1]
        mock_raw_resp.read.assert_awaited_once_with()
        lib_method.assert_called_once()
        assert lib_method.call_args.kwargs.get("_preload_content") is False

    @pytest.mark.asyncio
    @mock.patch("asyncio.to_thread", autospec=True)
    @mock.patch(KUBE_API.format("read_namespaced_pod_log"), autospec=True)
    async def test_read_logs_decodes_off_the_event_loop(
        self, lib_method, mock_to_thread, kube_config_loader, hook
    ):
        """The CPU-bound decode/splitlines is offloaded to a worker thread, not run on the loop."""
        raw_bytes = b"2023-01-11 Some string logs..."
        mock_raw_resp = mock.create_autospec(ClientResponse, instance=True)
        mock_raw_resp.read.return_value = raw_bytes
        lib_method.return_value = self.mock_await_result(mock_raw_resp)
        mock_to_thread.return_value = ["decoded line"]

        logs = await hook.read_logs(name=POD_NAME, namespace=NAMESPACE, container_name=CONTAINER_NAME)

        assert logs == ["decoded line"]
        mock_raw_resp.read.assert_awaited_once_with()
        mock_to_thread.assert_awaited_once_with(_split_log_bytes, raw_bytes)

    # The async hook talks to kubernetes_asyncio, whose ApiException does not derive from urllib3's
    # HTTPError, so these statuses only reach the handlers through the async exception type.
    ASYNC_API_CALLS = [
        pytest.param(
            "get_pod", "read_namespaced_pod", {"name": POD_NAME, "namespace": NAMESPACE}, id="get_pod"
        ),
        pytest.param(
            "read_logs", "read_namespaced_pod_log", {"name": POD_NAME, "namespace": NAMESPACE}, id="read_logs"
        ),
        pytest.param(
            "get_pod_events",
            "list_namespaced_event",
            {"name": POD_NAME, "namespace": NAMESPACE},
            id="get_pod_events",
        ),
    ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("hook_method", "api_method", "call_kwargs"), ASYNC_API_CALLS)
    async def test_async_api_403_raises_permission_error(
        self, hook_method, api_method, call_kwargs, kube_config_loader
    ):
        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        with mock.patch(self.KUBE_API.format(api_method), autospec=True) as lib_method:
            lib_method.side_effect = async_client.ApiException(status=403, reason="Forbidden")

            with pytest.raises(KubernetesApiPermissionError, match="Permission denied \\(403\\)"):
                await getattr(hook, hook_method)(**call_kwargs)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("hook_method", "api_method", "call_kwargs"), ASYNC_API_CALLS)
    async def test_async_api_other_status_stays_api_exception(
        self, hook_method, api_method, call_kwargs, kube_config_loader
    ):
        """Non-403 statuses must reach generic_api_retry unwrapped so it can judge transience itself."""
        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        with mock.patch(self.KUBE_API.format(api_method), autospec=True) as lib_method:
            lib_method.side_effect = async_client.ApiException(status=404, reason="Not Found")

            with pytest.raises(async_client.ApiException) as exc_info:
                await getattr(hook, hook_method)(**call_kwargs)

        assert exc_info.value.status == 404

    @pytest.mark.asyncio
    @mock.patch(KUBE_BATCH_API.format("read_namespaced_job"), autospec=True)
    async def test_get_job_status(self, lib_method, kube_config_loader, hook):
        lib_method.return_value = self.mock_await_result(None)

        await hook.get_job_status(
            name=JOB_NAME,
            namespace=NAMESPACE,
        )

        lib_method.assert_called_once()
        assert lib_method.call_args.kwargs == {"name": JOB_NAME, "namespace": NAMESPACE}

    @pytest.mark.asyncio
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("is_job_complete"), autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_job_status"), autospec=True)
    async def test_wait_until_job_complete(
        self, mock_get_job_status, mock_is_job_complete, mock_sleep, kube_config_loader
    ):
        mock_job_0, mock_job_1 = (
            V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE)),
            V1Job(metadata=V1ObjectMeta(namespace=NAMESPACE)),
        )
        mock_get_job_status.side_effect = [mock_job_0, mock_job_1]
        mock_is_job_complete.side_effect = [False, True]

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        job_actual = await hook.wait_until_job_complete(
            name=JOB_NAME,
            namespace=NAMESPACE,
            poll_interval=10,
        )

        mock_get_job_status.assert_has_awaits(
            [
                mock.call(hook, name=JOB_NAME, namespace=NAMESPACE),
                mock.call(hook, name=JOB_NAME, namespace=NAMESPACE),
            ]
        )
        mock_is_job_complete.assert_has_calls(
            [mock.call(hook, job=mock_job_0), mock.call(hook, job=mock_job_1)]
        )
        mock_sleep.assert_awaited_once_with(10)
        assert job_actual == mock_job_1

    @pytest.mark.asyncio
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(HOOK_MODULE + ".container_is_completed", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    async def test_wait_until_container_complete(
        self, mock_get_pod, mock_container_is_completed, mock_sleep, kube_config_loader
    ):
        mock_pod_0, mock_pod_1 = V1Pod(), V1Pod()
        mock_get_pod.side_effect = [mock_pod_0, mock_pod_1]
        mock_container_is_completed.side_effect = [False, True]

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        await hook.wait_until_container_complete(
            name=POD_NAME,
            namespace=NAMESPACE,
            container_name=CONTAINER_NAME,
            poll_interval=10,
        )

        mock_get_pod.assert_has_awaits(
            [
                mock.call(hook, name=POD_NAME, namespace=NAMESPACE),
                mock.call(hook, name=POD_NAME, namespace=NAMESPACE),
            ]
        )
        mock_container_is_completed.assert_has_calls(
            [
                mock.call(pod=mock_pod_0, container_name=CONTAINER_NAME),
                mock.call(pod=mock_pod_1, container_name=CONTAINER_NAME),
            ]
        )
        mock_sleep.assert_awaited_once_with(10)

    @pytest.mark.asyncio
    @mock.patch(HOOK_MODULE + ".asyncio.sleep", autospec=True)
    @mock.patch(HOOK_MODULE + ".container_is_running", autospec=True)
    @mock.patch(KUBE_ASYNC_HOOK.format("get_pod"), autospec=True)
    async def test_wait_until_container_started(
        self, mock_get_pod, mock_container_is_running, mock_sleep, kube_config_loader
    ):
        mock_pod_0, mock_pod_1 = V1Pod(), V1Pod()
        mock_get_pod.side_effect = [mock_pod_0, mock_pod_1]
        mock_container_is_running.side_effect = [False, True]

        hook = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_file=None,
            cluster_context=None,
        )

        await hook.wait_until_container_started(
            name=POD_NAME,
            namespace=NAMESPACE,
            container_name=CONTAINER_NAME,
            poll_interval=10,
        )

        mock_get_pod.assert_has_awaits(
            [
                mock.call(hook, name=POD_NAME, namespace=NAMESPACE),
                mock.call(hook, name=POD_NAME, namespace=NAMESPACE),
            ]
        )
        mock_container_is_running.assert_has_calls(
            [
                mock.call(pod=mock_pod_0, container_name=CONTAINER_NAME),
                mock.call(pod=mock_pod_1, container_name=CONTAINER_NAME),
            ]
        )
        mock_sleep.assert_awaited_once_with(10)

    # -------------------------------------------------------------------------
    # Tests for the per-instance Configuration isolation fix
    # -------------------------------------------------------------------------

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config_from_dict",
        autospec=True,
    )
    async def test_load_config_initialises_client_configuration(self, mock_load):
        """_load_config allocates a fresh per-instance Configuration when none was supplied."""
        mock_load.return_value = None
        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False, config_dict={"a": "b"})
        assert hook.client_configuration is None

        await hook._load_config()

        assert isinstance(hook.client_configuration, async_client.Configuration)

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_incluster_config", autospec=True
    )
    async def test_load_config_incluster_passes_client_configuration(self, mock_incluster):
        """load_incluster_config is called with the per-instance client_configuration."""
        hook = AsyncKubernetesHook(conn_id=None, in_cluster=True)

        await hook._load_config()

        mock_incluster.assert_called_once_with(client_configuration=hook.client_configuration)
        assert isinstance(hook.client_configuration, async_client.Configuration)

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config_from_dict",
        autospec=True,
    )
    async def test_load_config_config_dict_passes_client_configuration(self, mock_load):
        """load_kube_config_from_dict is called with the per-instance client_configuration."""
        mock_load.return_value = None
        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False, config_dict={"a": "b"})

        await hook._load_config()

        mock_load.assert_called_once()
        _, kwargs = mock_load.call_args
        assert "client_configuration" in kwargs
        assert kwargs["client_configuration"] is hook.client_configuration
        assert isinstance(hook.client_configuration, async_client.Configuration)

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config_from_dict",
        autospec=True,
    )
    async def test_get_conn_passes_client_configuration_to_async_client(self, mock_load):
        """get_conn passes the per-instance configuration= to _TimeoutAsyncK8sApiClient."""
        mock_load.return_value = None
        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False, config_dict={"a": "b"})

        with mock.patch(HOOK_MODULE + "._TimeoutAsyncK8sApiClient", autospec=True) as mock_client_cls:
            mock_client_cls.return_value.close.return_value = None
            async with hook.get_conn():
                pass

        mock_client_cls.assert_called_once_with(configuration=hook.client_configuration)

    @pytest.mark.asyncio
    @mock.patch(
        "airflow.providers.cncf.kubernetes.hooks.kubernetes.async_config.load_kube_config_from_dict",
        autospec=True,
    )
    async def test_concurrent_hooks_have_isolated_configurations(self, mock_load):
        """Two concurrent hooks for different clusters each use an independent Configuration.

        This is the core regression test for the race condition: before the fix,
        load_kube_config_from_dict was called with client_configuration=None, causing it
        to overwrite the global kubernetes_asyncio Configuration via Configuration.set_default().
        Concurrent triggerer coroutines for different clusters would interleave at the await
        inside load_kube_config_from_dict and produce a mixed global state (e.g. cluster-a's
        server URL paired with cluster-b's bearer token).
        """

        async def populate_config(config_dict, context, client_configuration):
            # Yield to the event loop so concurrent coroutines can interleave,
            # simulating the await points inside the real load_kube_config_from_dict.
            await asyncio.sleep(0)
            client_configuration.host = config_dict["server"]

        mock_load.side_effect = populate_config

        hook_a = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_dict={"server": "https://cluster-a.example.com"},
        )
        hook_b = AsyncKubernetesHook(
            conn_id=None,
            in_cluster=False,
            config_dict={"server": "https://cluster-b.example.com"},
        )

        await asyncio.gather(hook_a._load_config(), hook_b._load_config())

        # Each hook must own a separate, non-contaminated Configuration object.
        assert hook_a.client_configuration is not hook_b.client_configuration
        assert hook_a.client_configuration.host == "https://cluster-a.example.com"
        assert hook_b.client_configuration.host == "https://cluster-b.example.com"

    @pytest.mark.asyncio
    @mock.patch(SSL_CREATE, autospec=True, side_effect=ssl.create_default_context)
    async def test_static_auth_reuses_client_and_ssl_context(self, mock_create_ssl, hook):
        hook.config_dict = self.STATIC_AUTH_CONFIG_DICT
        async with hook.get_conn() as first_client:
            pass

        for _ in range(2):
            async with hook.get_conn() as client:
                assert client is first_client

        assert not first_client.rest_client.pool_manager.closed
        mock_create_ssl.assert_called_once()

    @staticmethod
    async def _bearer_auth_headers(kube_client) -> dict[str, str]:
        headers: dict[str, str] = {}
        # update_params_for_auth is sync in kubernetes_asyncio<33 and async from 33 on
        result = kube_client.update_params_for_auth(headers, [], ["BearerToken"])
        if inspect.isawaitable(result):
            await result
        return headers

    @pytest.mark.asyncio
    @pytest.mark.parametrize("source", ["file", "dict"])
    @mock.patch(SSL_CREATE, autospec=True, side_effect=ssl.create_default_context)
    async def test_cached_client_reloads_rotated_kubeconfig_token(
        self, mock_create_ssl, hook, tmp_path, source
    ):
        kubeconfig = tmp_path / "config"
        config_data = json.loads(json.dumps(self.STATIC_AUTH_CONFIG_DICT))
        if source == "file":
            kubeconfig.write_text(yaml.safe_dump(config_data))
            hook._get_field = mock.create_autospec(
                hook._get_field,
                side_effect=lambda field: str(kubeconfig) if field == "kube_config_path" else None,
            )
        else:
            hook.config_dict = config_data

        async with hook.get_conn() as first_client:
            first_headers = await self._bearer_auth_headers(first_client)

        config_data["users"][0]["user"]["token"] = "rotated-token"
        if source == "file":
            kubeconfig.write_text(yaml.safe_dump(config_data))

        async with hook.get_conn() as second_client:
            second_headers = await self._bearer_auth_headers(second_client)

        assert first_client is second_client
        assert first_headers["authorization"] == "Bearer static-token"
        assert second_headers["authorization"] == "Bearer rotated-token"
        mock_create_ssl.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch(SSL_CREATE, autospec=True, side_effect=ssl.create_default_context)
    @mock.patch("kubernetes_asyncio.config.kube_config.google_auth_credentials", autospec=True)
    async def test_cached_client_refreshes_expired_auth_provider_token(
        self, mock_google_credentials, mock_create_ssl, hook, time_machine
    ):
        time_machine.move_to("2026-01-01T00:00:00Z")
        config_data = json.loads(json.dumps(self.STATIC_AUTH_CONFIG_DICT))
        provider_config = {"access-token": "initial-token", "expiry": "2026-01-01T02:00:00Z"}
        config_data["users"][0]["user"] = {"auth-provider": {"name": "gcp", "config": provider_config}}
        hook.config_dict = config_data
        mock_google_credentials.return_value = mock.Mock(
            spec=["token", "expiry"], token="refreshed-token", expiry="2026-01-01T04:00:00Z"
        )

        async with hook.get_conn() as first_client:
            first_headers = await self._bearer_auth_headers(first_client)

        time_machine.move_to("2026-01-01T03:00:00Z")
        async with hook.get_conn() as second_client:
            second_headers = await self._bearer_auth_headers(second_client)

        assert first_client is second_client
        assert first_headers["authorization"] == "Bearer initial-token"
        assert second_headers["authorization"] == "Bearer refreshed-token"
        mock_google_credentials.assert_awaited_once()
        mock_create_ssl.assert_called_once()

    @pytest.mark.asyncio
    @mock.patch(SSL_CREATE, autospec=True, side_effect=ssl.create_default_context)
    @mock.patch(HOOK_MODULE + ".async_config.load_kube_config_from_dict", autospec=True)
    async def test_exec_auth_keeps_per_call_clients(self, mock_load_config, mock_create_ssl, hook):
        hook.config_dict = self.EXEC_AUTH_CONFIG_DICT
        clients = []
        for _ in range(3):
            async with hook.get_conn() as client:
                clients.append(client)
            assert client.rest_client.pool_manager.closed

        assert len({id(client) for client in clients}) == 3
        assert mock_create_ssl.call_count == 3
        # The kubeconfig is parsed once; later calls reuse its loader (and its exec token).
        assert mock_load_config.await_count == 1
        mock_load_config.return_value.load_and_set.assert_awaited_with(hook.client_configuration)
        assert mock_load_config.return_value.load_and_set.await_count == 2
        assert hook._cached_kube_client is None
        assert not hook._client_cacheable

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("third_access_at", "expected_exec_runs"),
        [
            pytest.param("2026-01-01T00:09:00Z", 1, id="token_still_valid"),
            # kubernetes_asyncio refreshes an exec token 5 minutes before it expires.
            pytest.param("2026-01-01T00:11:00Z", 2, id="token_about_to_expire"),
        ],
    )
    async def test_exec_auth_runs_exec_plugin_once_per_token(
        self, tmp_path, time_machine, third_access_at, expected_exec_runs
    ):
        time_machine.move_to("2026-01-01T00:00:00Z", tick=False)
        runs_file = tmp_path / "runs"
        credential = {
            "apiVersion": "client.authentication.k8s.io/v1beta1",
            "kind": "ExecCredential",
            "status": {"token": "exec-token", "expirationTimestamp": "2026-01-01T00:15:00Z"},
        }
        exec_plugin = tmp_path / "get-token"
        exec_plugin.write_text(
            f"#!{sys.executable}\n"
            "import pathlib\n"
            f"runs = pathlib.Path({str(runs_file)!r})\n"
            "runs.write_text(str(int(runs.read_text()) + 1) if runs.exists() else '1')\n"
            f"print({json.dumps(credential)!r})\n"
        )
        exec_plugin.chmod(0o755)
        config = json.loads(json.dumps(self.EXEC_AUTH_CONFIG_DICT))
        config["users"][0]["user"]["exec"]["command"] = str(exec_plugin)
        hook = AsyncKubernetesHook(conn_id=None, in_cluster=False, config_dict=config)

        for access_at in ("2026-01-01T00:00:00Z", "2026-01-01T00:05:00Z", third_access_at):
            time_machine.move_to(access_at, tick=False)
            async with hook.get_conn() as client:
                assert client.configuration.api_key["BearerToken"] == "Bearer exec-token"

        assert int(runs_file.read_text()) == expected_exec_runs

    @pytest.mark.asyncio
    async def test_close_releases_cached_client_and_is_idempotent(self, hook):
        hook.config_dict = self.STATIC_AUTH_CONFIG_DICT
        async with hook.get_conn() as cached:
            pass

        await hook.close()
        assert hook._cached_kube_client is None
        assert cached.rest_client.pool_manager.closed

        await hook.close()

        async with hook.get_conn() as reopened:
            assert reopened is not cached
            assert not reopened.rest_client.pool_manager.closed
