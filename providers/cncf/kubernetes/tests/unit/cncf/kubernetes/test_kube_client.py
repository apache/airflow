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
from unittest import mock

import pytest
import time_machine
import yaml
from kubernetes.client import Configuration
from kubernetes_asyncio.config.kube_config import KubeConfigLoader

from airflow.providers.cncf.kubernetes.kube_client import (
    _get_default_configuration,
    _get_executor_async_kube_client,
    _get_executor_kube_client,
    _get_request_timeout,
    _TimeoutAsyncK8sApiClient,
    _TimeoutK8sApiClient,
    get_async_kube_client,
)
from airflow.providers.cncf.kubernetes.kubernetes_helper_functions import (
    API_TIMEOUT,
    API_TIMEOUT_OFFSET_SERVER_SIDE,
)
from airflow.providers.common.compat.sdk import AirflowConfigException

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS

FACTORY_MARKER = "client-from-factory"
OTHER_MARKER = "client-from-other-factory"


def build_fake_client():
    return FACTORY_MARKER


def build_other_client():
    return OTHER_MARKER


def build_team_client(team_name):
    return FACTORY_MARKER, team_name


def build_client_from_kwargs(**kwargs):
    return FACTORY_MARKER, kwargs


class TestGetExecutorKubeClient:
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", autospec=True)
    def test_without_factory_uses_default_client(self, mock_get_kube_client):
        client = _get_executor_kube_client()

        assert client is mock_get_kube_client.return_value
        mock_get_kube_client.assert_called_once_with(team_name=None)

    @conf_vars({("kubernetes_executor", "client_factory"): f"{__name__}.build_fake_client"})
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", autospec=True)
    def test_factory_replaces_default_client(self, mock_get_kube_client):
        client = _get_executor_kube_client()

        assert client == FACTORY_MARKER
        mock_get_kube_client.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @conf_vars({("kubernetes_executor", "client_factory"): f"{__name__}.build_other_client"})
    def test_team_factory_takes_precedence_over_the_global_one(self, monkeypatch):
        monkeypatch.setenv(
            "AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__CLIENT_FACTORY", f"{__name__}.build_fake_client"
        )

        assert _get_executor_kube_client(team_name="team_a") == FACTORY_MARKER

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @conf_vars({("kubernetes_executor", "client_factory"): f"{__name__}.build_fake_client"})
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_kube_client", autospec=True)
    def test_team_without_factory_does_not_use_the_global_one(self, mock_get_kube_client, monkeypatch):
        """Team config does not inherit the un-prefixed section, so team_b gets neither factory."""
        monkeypatch.setenv(
            "AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__CLIENT_FACTORY", f"{__name__}.build_other_client"
        )

        client = _get_executor_kube_client(team_name="team_b")

        assert client is mock_get_kube_client.return_value
        mock_get_kube_client.assert_called_once_with(team_name="team_b")

    @pytest.mark.parametrize(
        ("factory", "team_name", "expected"),
        [
            pytest.param("build_team_client", None, (FACTORY_MARKER, None), id="no-team"),
            pytest.param("build_team_client", "team_a", (FACTORY_MARKER, "team_a"), id="team"),
            pytest.param(
                "build_client_from_kwargs", "team_a", (FACTORY_MARKER, {"team_name": "team_a"}), id="kwargs"
            ),
        ],
    )
    def test_factory_is_told_the_team(self, factory, team_name, expected, monkeypatch):
        if team_name and not AIRFLOW_V_3_2_PLUS:
            pytest.skip("team config requires Airflow 3.2+")
        team_prefix = f"{team_name.upper()}___" if team_name else ""
        monkeypatch.setenv(
            f"AIRFLOW__{team_prefix}KUBERNETES_EXECUTOR__CLIENT_FACTORY", f"{__name__}.{factory}"
        )

        assert _get_executor_kube_client(team_name=team_name) == expected

    @conf_vars({("kubernetes_executor", "client_factory"): f"{__name__}.build_other_client"})
    def test_executor_factory_takes_precedence_over_the_config(self):
        client = _get_executor_kube_client(
            team_name="team_a", executor_client_factory=f"{__name__}.build_team_client"
        )

        assert client == (FACTORY_MARKER, "team_a")

    @conf_vars({("kubernetes_executor", "client_factory"): "no.such.module.build_client"})
    def test_unimportable_factory_raises(self):
        with pytest.raises(AirflowConfigException):
            _get_executor_kube_client()


class TestGetExecutorAsyncKubeClient:
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_async_kube_client", autospec=True)
    async def test_without_factory_uses_default_client(self, mock_get_async_kube_client):
        client = await _get_executor_async_kube_client()

        assert client is mock_get_async_kube_client.return_value
        mock_get_async_kube_client.assert_awaited_once_with(team_name=None)

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_async_kube_client", autospec=True)
    async def test_team_without_factory_gets_its_own_default_client(self, mock_get_async_kube_client):
        await _get_executor_async_kube_client(team_name="team_b")

        mock_get_async_kube_client.assert_awaited_once_with(team_name="team_b")

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.get_async_kube_client", autospec=True)
    async def test_async_factory_replaces_default_client(self, mock_get_async_kube_client):
        with conf_vars({("kubernetes_executor", "async_client_factory"): f"{__name__}.build_fake_client"}):
            client = await _get_executor_async_kube_client()

        assert client == FACTORY_MARKER
        mock_get_async_kube_client.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @pytest.mark.asyncio
    async def test_team_async_factory_takes_precedence_over_the_global_one(self, monkeypatch):
        monkeypatch.setenv(
            "AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__ASYNC_CLIENT_FACTORY",
            f"{__name__}.build_fake_client",
        )
        with conf_vars({("kubernetes_executor", "async_client_factory"): f"{__name__}.build_other_client"}):
            client = await _get_executor_async_kube_client(team_name="team_a")

        assert client == FACTORY_MARKER

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @pytest.mark.asyncio
    async def test_async_factory_is_told_the_team(self, monkeypatch):
        monkeypatch.setenv(
            "AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__ASYNC_CLIENT_FACTORY", f"{__name__}.build_team_client"
        )

        assert await _get_executor_async_kube_client(team_name="team_a") == (FACTORY_MARKER, "team_a")

    @pytest.mark.asyncio
    async def test_executor_async_factory_takes_precedence_over_the_config(self):
        with conf_vars({("kubernetes_executor", "async_client_factory"): f"{__name__}.build_other_client"}):
            client = await _get_executor_async_kube_client(
                team_name="team_a", executor_client_factory=f"{__name__}.build_team_client"
            )

        assert client == (FACTORY_MARKER, "team_a")


class TestGetAsyncKubeClient:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("request_count", [1, 5])
    @mock.patch("kubernetes_asyncio.config.kube_config.ExecProvider.run", autospec=True)
    async def test_refreshes_exec_token(self, mock_exec_run, request_count, tmp_path):
        with (
            conf_vars(
                {("kubernetes_executor", "verify_ssl"): "True", ("kubernetes_executor", "ssl_ca_cert"): ""}
            ),
            time_machine.travel("2026-01-01T00:00:00Z", tick=False),
        ):
            credentials = iter(
                [
                    {"token": "initial-token", "expirationTimestamp": "2026-01-01T01:00:00Z"},
                    {"token": "refreshed-token", "expirationTimestamp": "2026-01-01T03:00:00Z"},
                ]
            )

            async def run_exec_provider(_provider):
                await asyncio.sleep(0)
                return next(credentials)

            mock_exec_run.side_effect = run_exec_provider
            config_file = tmp_path / "kubeconfig"
            config_file.write_text(
                yaml.safe_dump(
                    {
                        "apiVersion": "v1",
                        "kind": "Config",
                        "current-context": "test",
                        "clusters": [{"name": "test", "cluster": {"server": "https://localhost"}}],
                        "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
                        "users": [
                            {
                                "name": "test",
                                "user": {
                                    "exec": {
                                        "apiVersion": "client.authentication.k8s.io/v1beta1",
                                        "command": "test-exec-plugin",
                                    }
                                },
                            }
                        ],
                    }
                )
            )

            api = await get_async_kube_client(in_cluster=False, config_file=str(config_file))
            try:
                configuration = api.api_client.configuration
                configuration.verify_ssl = False
                configuration.ssl_ca_cert = "/airflow/ca.crt"
                auth = await configuration.auth_settings()
                assert auth["BearerToken"]["value"] == "Bearer initial-token"
                assert mock_exec_run.await_count == 1

                with time_machine.travel("2026-01-01T02:00:00Z", tick=False):
                    auth_settings = await asyncio.gather(
                        *(configuration.auth_settings() for _ in range(request_count))
                    )

                assert all(auth["BearerToken"]["value"] == "Bearer refreshed-token" for auth in auth_settings)
                assert mock_exec_run.await_count == 2
                assert configuration.verify_ssl is False
                assert configuration.ssl_ca_cert == "/airflow/ca.crt"
            finally:
                await api.api_client.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("request_count", [1, 5])
    @mock.patch("kubernetes_asyncio.config.kube_config.ExecProvider.run", autospec=True)
    async def test_exec_token_without_expiry_is_not_refreshed(self, mock_exec_run, request_count, tmp_path):
        with (
            conf_vars(
                {("kubernetes_executor", "verify_ssl"): "True", ("kubernetes_executor", "ssl_ca_cert"): ""}
            ),
            time_machine.travel("2026-01-01T00:00:00Z", tick=False),
        ):

            async def run_exec_provider(_provider):
                await asyncio.sleep(0)
                return {"token": "long-lived-token"}

            mock_exec_run.side_effect = run_exec_provider
            config_file = tmp_path / "kubeconfig"
            config_file.write_text(
                yaml.safe_dump(
                    {
                        "apiVersion": "v1",
                        "kind": "Config",
                        "current-context": "test",
                        "clusters": [{"name": "test", "cluster": {"server": "https://localhost"}}],
                        "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
                        "users": [
                            {
                                "name": "test",
                                "user": {
                                    "exec": {
                                        "apiVersion": "client.authentication.k8s.io/v1beta1",
                                        "command": "test-exec-plugin",
                                    }
                                },
                            }
                        ],
                    }
                )
            )

            api = await get_async_kube_client(in_cluster=False, config_file=str(config_file))
            try:
                configuration = api.api_client.configuration
                assert mock_exec_run.await_count == 1

                with time_machine.travel("2030-01-01T00:00:00Z", tick=False):
                    auth_settings = await asyncio.gather(
                        *(configuration.auth_settings() for _ in range(request_count))
                    )

                assert all(
                    auth["BearerToken"]["value"] == "Bearer long-lived-token" for auth in auth_settings
                )
                assert mock_exec_run.await_count == 1
            finally:
                await api.api_client.close()

    @pytest.mark.asyncio
    @mock.patch("kubernetes_asyncio.config.load_kube_config", autospec=True)
    async def test_refresh_failure_can_be_retried(self, mock_load_kube_config):
        with conf_vars(
            {("kubernetes_executor", "verify_ssl"): "True", ("kubernetes_executor", "ssl_ca_cert"): ""}
        ):
            loader = mock.create_autospec(KubeConfigLoader, instance=True)
            mock_load_kube_config.return_value = loader

            async def refresh(client_configuration):
                client_configuration.api_key["BearerToken"] = "Bearer refreshed-token"

            loader.load_and_set.side_effect = OSError("credential refresh failed")
            api = await get_async_kube_client(in_cluster=False)
            try:
                configuration = api.api_client.configuration
                configuration.api_key["BearerToken"] = "Bearer initial-token"
                with pytest.raises(OSError, match="credential refresh failed"):
                    await configuration.auth_settings()

                loader.load_and_set.side_effect = refresh
                auth = await asyncio.wait_for(configuration.auth_settings(), timeout=1)
                assert auth["BearerToken"]["value"] == "Bearer refreshed-token"
            finally:
                await api.api_client.close()

    @pytest.mark.asyncio
    @mock.patch("kubernetes_asyncio.config.load_incluster_config")
    async def test_wraps_client_with_request_timeout(self, mock_load_incluster):
        """The async client carries the shared client-side request-timeout wrapper."""
        with conf_vars(
            {("kubernetes_executor", "verify_ssl"): "True", ("kubernetes_executor", "ssl_ca_cert"): ""}
        ):
            api = await get_async_kube_client(in_cluster=True)

        assert isinstance(api.api_client, _TimeoutAsyncK8sApiClient)
        mock_load_incluster.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="team config requires Airflow 3.2+")
    @pytest.mark.parametrize(
        ("team_name", "kube_config_kwargs", "ssl_ca_cert", "verify_ssl"),
        [
            pytest.param(
                "team_a",
                {"config_file": "/team-a/kubeconfig", "context": "team-a-context"},
                "/team-a/ca.crt",
                False,
                id="team-settings",
            ),
            pytest.param("team_b", None, None, True, id="no-fallback-to-global"),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client._TimeoutAsyncK8sApiClient", autospec=True)
    @mock.patch("airflow.providers.cncf.kubernetes.kube_client.async_config")
    async def test_team_uses_its_own_connection_settings(
        self,
        mock_async_config,
        mock_api_client,
        team_name,
        kube_config_kwargs,
        ssl_ca_cert,
        verify_ssl,
        monkeypatch,
    ):
        mock_async_config.load_kube_config = mock.AsyncMock()
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__IN_CLUSTER", "False")
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__CONFIG_FILE", "/team-a/kubeconfig")
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__CLUSTER_CONTEXT", "team-a-context")
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__SSL_CA_CERT", "/team-a/ca.crt")
        monkeypatch.setenv("AIRFLOW__TEAM_A___KUBERNETES_EXECUTOR__VERIFY_SSL", "False")

        global_settings = {
            ("kubernetes_executor", "in_cluster"): "False",
            ("kubernetes_executor", "config_file"): "/global/kubeconfig",
            ("kubernetes_executor", "cluster_context"): "global-context",
            ("kubernetes_executor", "ssl_ca_cert"): "/global/ca.crt",
            ("kubernetes_executor", "verify_ssl"): "False",
        }
        with conf_vars(global_settings):
            await get_async_kube_client(team_name=team_name)

        if kube_config_kwargs:
            mock_async_config.load_incluster_config.assert_not_called()
            mock_async_config.load_kube_config.assert_awaited_once_with(
                **kube_config_kwargs, client_configuration=mock.ANY
            )
        else:
            mock_async_config.load_incluster_config.assert_called_once()
            mock_async_config.load_kube_config.assert_not_awaited()
        configuration = mock_api_client.call_args.args[0]
        assert configuration.ssl_ca_cert == ssl_ca_cert
        assert configuration.verify_ssl is verify_ssl


class TestGetRequestTimeout:
    @pytest.mark.parametrize(
        ("timeout_seconds", "expected"),
        [
            (None, API_TIMEOUT),
            (1, API_TIMEOUT),
            (API_TIMEOUT - API_TIMEOUT_OFFSET_SERVER_SIDE, API_TIMEOUT),
            (API_TIMEOUT, API_TIMEOUT + API_TIMEOUT_OFFSET_SERVER_SIDE),
            (600, 600 + API_TIMEOUT_OFFSET_SERVER_SIDE),
        ],
    )
    def test_client_side_timeout_stays_above_server_side_timeout(self, timeout_seconds, expected):
        assert _get_request_timeout(timeout_seconds) == expected


def test_get_default_configuration_returns_fresh_copy():
    configuration = _get_default_configuration()

    assert isinstance(configuration, Configuration)
    assert configuration is not _get_default_configuration()


class TestTimeoutK8sApiClient:
    def test_disable_verify_ssl_turns_off_tls_check_on_given_configuration(self):
        configuration = Configuration()
        configuration.verify_ssl = True

        client = _TimeoutK8sApiClient(configuration, disable_verify_ssl=True)

        assert client.configuration.verify_ssl is False

    def test_verify_ssl_kept_by_default(self):
        configuration = Configuration()
        configuration.verify_ssl = True

        client = _TimeoutK8sApiClient(configuration)

        assert client.configuration.verify_ssl is True

    @mock.patch("kubernetes.client.ApiClient.call_api", autospec=True)
    def test_call_api_replaces_explicit_none_request_timeout(self, mock_call_api):
        _TimeoutK8sApiClient(Configuration()).call_api("/api", "GET", _request_timeout=None)

        assert mock_call_api.call_args.kwargs["_request_timeout"] == API_TIMEOUT

    @mock.patch("kubernetes.client.ApiClient.call_api", autospec=True)
    def test_call_api_keeps_explicit_request_timeout(self, mock_call_api):
        _TimeoutK8sApiClient(Configuration()).call_api("/api", "GET", _request_timeout=42)

        assert mock_call_api.call_args.kwargs["_request_timeout"] == 42
