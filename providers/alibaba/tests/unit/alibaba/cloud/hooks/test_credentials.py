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

from types import SimpleNamespace
from unittest.mock import patch

import pytest
from alibabacloud_credentials.provider.refreshable import Credentials
from odps.accounts import CredentialProviderAccount
from requests import Request

from airflow.providers.alibaba.cloud.hooks import _credentials
from airflow.providers.alibaba.cloud.hooks.maxcompute import MaxComputeHook
from airflow.providers.alibaba.cloud.hooks.oss import OSSHook
from airflow.providers.common.compat.sdk import BaseHook

ENDPOINT = "https://service.example.com/api"


@pytest.fixture
def connection():
    extras = {"project": "example", "endpoint": ENDPOINT, "region": "cn-hangzhou"}
    with patch.object(BaseHook, "get_connection", return_value=SimpleNamespace(extra_dejson=extras)):
        yield extras


@pytest.fixture
def oidc():
    with patch.object(_credentials, "OIDCRoleArnCredentialsProvider", autospec=True) as provider:
        yield provider


def temporary_credentials(index):
    return Credentials(
        access_key_id=f"id{index}", access_key_secret=f"secret{index}", security_token=f"token{index}"
    )


def test_maxcompute_rrsa_refresh(connection, oidc):
    connection.update(auth_type="RRSA", role_arn="worker", oidc_token_file_path="/ignored")
    oidc.return_value.get_credentials.side_effect = [temporary_credentials(1), temporary_credentials(2)]
    with patch("airflow.providers.alibaba.cloud.hooks.maxcompute.ODPS", autospec=True) as odps:
        MaxComputeHook().get_client()
    account = odps.call_args.kwargs["account"]
    oidc.assert_called_once_with(role_arn="worker")
    assert isinstance(account, CredentialProviderAccount)
    for index in (1, 2):
        request = Request("GET", f"{ENDPOINT}/projects/example").prepare()
        account.sign_request(request, ENDPOINT, region_name="cn-hangzhou")
        assert request.headers["authorization-sts-token"] == f"token{index}"
        assert f"id{index}/" in request.headers["Authorization"]


def test_oss_rrsa_refresh(connection, oidc):
    connection.update(auth_type="RRSA")
    oidc.return_value.get_credentials.side_effect = [temporary_credentials(1), temporary_credentials(2)]
    hook = OSSHook()
    assert hook.region == "cn-hangzhou"
    provider = hook.get_credential()
    oidc.assert_called_once_with(role_arn=None)
    for index in (1, 2):
        result = provider.get_credentials()
        assert result.access_key_id == f"id{index}"
        assert result.access_key_secret == f"secret{index}"
        assert result.security_token == f"token{index}"


@pytest.mark.parametrize("hook", [MaxComputeHook, OSSHook])
def test_role_chaining(connection, oidc, hook):
    connection.update(auth_type="RAM_ROLE_ARN", role_arn="target")
    with patch.object(_credentials, "RamRoleArnCredentialsProvider", autospec=True) as role:
        role.return_value.get_credentials.return_value = temporary_credentials(2)
        if hook is MaxComputeHook:
            with patch("airflow.providers.alibaba.cloud.hooks.maxcompute.ODPS", autospec=True) as odps:
                hook().get_client()
            assert odps.call_args.kwargs["account"].provider is role.return_value
        else:
            assert hook().get_credential().get_credentials().security_token == "token2"
        oidc.assert_called_once_with()
        role.assert_called_once_with(credentials_provider=oidc.return_value, role_arn="target")


@pytest.mark.parametrize("hook", [MaxComputeHook, OSSHook])
@pytest.mark.parametrize(
    ("auth_type", "message"), [("RAM_ROLE_ARN", "role_arn is required"), ("typo", "Unsupported auth_type")]
)
def test_invalid_role_config_no_key_fallback(connection, hook, auth_type, message):
    connection.update(auth_type=auth_type, access_key_id="unused", access_key_secret="unused")
    if hook is MaxComputeHook:
        with pytest.raises(ValueError, match=message):
            hook().get_client()
    else:
        with pytest.raises(ValueError, match=message):
            hook().get_credential()


def test_rrsa_failure_no_key_fallback(connection, oidc):
    connection.update(auth_type="RRSA", access_key_id="unused", access_key_secret="unused")
    oidc.return_value.get_credentials.side_effect = PermissionError("Access denied")
    with pytest.raises(PermissionError, match="Access denied"):
        OSSHook().get_credential().get_credentials()


@pytest.mark.parametrize("auth_type", [None, "AK"])
def test_maxcompute_access_key_default(connection, auth_type):
    if auth_type:
        connection["auth_type"] = auth_type
    connection.update(access_key_id="existing", access_key_secret="secret")
    with patch("airflow.providers.alibaba.cloud.hooks.maxcompute.ODPS", autospec=True) as odps:
        MaxComputeHook().get_client()
    odps.assert_called_once_with("existing", "secret", project="example", endpoint=ENDPOINT)
