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

from typing import Any

import pytest

from airflow.providers.cncf.oras.credentials import (
    RegistryCredentialProvider,
    RegistryCredentialRequest,
    RegistryCredentials,
    build_credential_provider,
)


class StaticProvider(RegistryCredentialProvider):
    def __init__(self, token: str = "token") -> None:
        self.token = token

    def get_credentials(self, request: RegistryCredentialRequest) -> RegistryCredentials:
        return RegistryCredentials(identity_token=f"{self.token}-{request.registry}")


class NotAProvider:
    pass


def test_repr_hides_secrets() -> None:
    basic = RegistryCredentials(username="robot", password="secret-password")
    token = RegistryCredentials(identity_token="secret-token")

    assert "secret-password" not in repr(basic)
    assert "robot" in repr(basic)
    assert "secret-token" not in repr(token)


def test_credentials_and_request_are_keyword_only() -> None:
    positional_creds: Any = RegistryCredentials
    positional_req: Any = RegistryCredentialRequest

    with pytest.raises(TypeError):
        positional_creds("robot", "secret")
    with pytest.raises(TypeError):
        positional_req("registry.test", "registry.test/example/dags")


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"username": "robot"},
        {"password": "secret"},
        {"username": "", "password": "secret"},
        {"username": "robot", "password": ""},
        {"username": 1, "password": "secret"},
        {"username": "robot", "password": 1},
        {"username": "robot\n", "password": "secret"},
        {"username": "robot", "password": "secret\n"},
        {"username": "robot", "password": "secret\r"},
        {"identity_token": ""},
        {"identity_token": 1},
        {"identity_token": "tok\nen"},
        {"identity_token": "tok\ren"},
        {"identity_token": "token", "username": "robot"},
        {"identity_token": "token", "password": "secret"},
        {"identity_token": "token", "username": "robot", "password": "secret"},
    ],
)
def test_rejects_invalid_credentials(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="registry credentials"):
        RegistryCredentials(**kwargs)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"registry": "", "repository": "registry.test/example/dags"},
        {"registry": None, "repository": "registry.test/example/dags"},
        {"registry": "registry.test", "repository": ""},
        {"registry": "registry.test", "repository": None},
        {"registry": "registry.test", "repository": "registry.test/example/dags", "ca_file": ""},
        {"registry": "registry.test", "repository": "registry.test/example/dags", "ca_file": 1},
    ],
)
def test_rejects_invalid_request(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="registry credential request"):
        RegistryCredentialRequest(**kwargs)


def test_build_returns_none_or_instance_unchanged() -> None:
    provider = StaticProvider()

    assert build_credential_provider(None) is None
    assert build_credential_provider(provider) is provider


@pytest.mark.parametrize(
    ("spec_kwargs", "expected_token"),
    [
        ({"kwargs": {"token": "configured"}}, "configured-registry.test"),
        ({"kwargs": None}, "token-registry.test"),
        ({}, "token-registry.test"),
    ],
)
def test_build_from_classpath_and_kwargs(spec_kwargs: dict[str, Any], expected_token: str) -> None:
    provider = build_credential_provider({"classpath": f"{__name__}.StaticProvider", **spec_kwargs})

    assert isinstance(provider, StaticProvider)
    creds = provider.get_credentials(
        RegistryCredentialRequest(registry="registry.test", repository="registry.test/example/dags")
    )
    assert creds == RegistryCredentials(identity_token=expected_token)


@pytest.mark.parametrize(
    ("spec", "error", "match"),
    [
        ("azure", TypeError, "must be a RegistryCredentialProvider or a mapping"),
        ({"classpath": "x.Y", "extra": 1}, ValueError, "unknown keys: extra"),
        ({"classpath": "NoDots"}, ValueError, "dotted path"),
        ({"classpath": ".relative.Provider"}, ValueError, "dotted path"),
        ({"classpath": "bad..Provider"}, ValueError, "dotted path"),
        ({}, ValueError, "dotted path"),
        ({"classpath": f"{__name__}.StaticProvider", "kwargs": []}, TypeError, "kwargs must be a mapping"),
        ({"classpath": f"{__name__}.NotAProvider"}, TypeError, "is not a RegistryCredentialProvider"),
        (
            {"classpath": "airflow.providers.cncf.oras.credentials.base.RegistryCredentialProvider"},
            TypeError,
            "is not a RegistryCredentialProvider",
        ),
        ({"classpath": f"{__name__}.Missing"}, ImportError, "Missing"),
    ],
)
def test_build_rejects_invalid_specs(spec: Any, error: type[Exception], match: str) -> None:
    with pytest.raises(error, match=match):
        build_credential_provider(spec)
