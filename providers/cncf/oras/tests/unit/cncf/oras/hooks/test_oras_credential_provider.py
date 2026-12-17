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
import subprocess
from typing import Any

import pytest

import airflow.providers.cncf.oras.hooks.oras as hook_module
from airflow.providers.cncf.oras.credentials import (
    RegistryCredentialProvider,
    RegistryCredentialRequest,
    RegistryCredentials,
)
from airflow.providers.cncf.oras.hooks.oras import OrasHook

DIGEST = "sha256:" + "a" * 64
REPOSITORY = "registry.test/example/dags"


class SequenceProvider(RegistryCredentialProvider):
    def __init__(self, *credentials: Any) -> None:
        self.credentials = list(credentials)
        self.requests: list[RegistryCredentialRequest] = []

    def get_credentials(self, request: RegistryCredentialRequest) -> Any:
        self.requests.append(request)
        return self.credentials.pop(0)


@pytest.fixture
def captured_runs(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    monkeypatch.setattr(hook_module, "get_oras_executable", lambda: "oras")
    runs: list[dict[str, Any]] = []

    def run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        runs.append({"command": command, **kwargs})
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps({"digest": DIGEST}), stderr="")

    monkeypatch.setattr(subprocess, "run", run)
    return runs


def test_fresh_identity_token_is_requested_for_every_command_without_connection_lookup(
    captured_runs: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_if_called(*_: Any) -> None:
        pytest.fail("get_connection should not be called when credential_provider is configured")

    monkeypatch.setattr(OrasHook, "get_connection", fail_if_called)
    provider = SequenceProvider(
        RegistryCredentials(identity_token="token-1"),
        RegistryCredentials(identity_token="token-2"),
    )
    hook = OrasHook(repository=REPOSITORY, credential_provider=provider)

    hook.resolve("latest")
    hook.resolve("stable")

    assert hook.oras_conn_id is None
    assert provider.requests == [
        RegistryCredentialRequest(registry="registry.test", repository=REPOSITORY),
        RegistryCredentialRequest(registry="registry.test", repository=REPOSITORY),
    ]
    assert [run["input"] for run in captured_runs] == ["token-1\n", "token-2\n"]
    for run in captured_runs:
        assert "--identity-token-stdin" in run["command"]
        assert "--username" not in run["command"]
        assert not {"token-1", "token-2"} & set(run["command"])


def test_basic_auth_credentials_use_password_stdin(captured_runs: list[dict[str, Any]]) -> None:
    provider = SequenceProvider(RegistryCredentials(username="robot", password="robot-secret"))
    hook = OrasHook(
        repository=REPOSITORY,
        oras_conn_id=None,
        ca_file="/etc/airflow/registry-ca.pem",
        credential_provider=provider,
    )

    hook.resolve("latest")

    assert provider.requests == [
        RegistryCredentialRequest(
            registry="registry.test",
            repository=REPOSITORY,
            ca_file="/etc/airflow/registry-ca.pem",
        )
    ]
    command = captured_runs[0]["command"]
    assert command[command.index("--username") + 1] == "robot"
    assert "--password-stdin" in command
    assert "robot-secret" not in command
    assert captured_runs[0]["input"] == "robot-secret\n"


def test_pinned_digest_does_not_request_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        subprocess, "run", lambda *_args, **_kwargs: pytest.fail("ORAS should not be invoked")
    )
    provider = SequenceProvider()
    hook = OrasHook(repository=REPOSITORY, credential_provider=provider)

    assert hook.resolve(DIGEST) == DIGEST
    assert provider.requests == []


def test_explicit_connection_and_credential_provider_are_mutually_exclusive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_if_called(*_: Any) -> None:
        pytest.fail("get_connection should not be called when oras_conn_id and credential_provider conflict")

    monkeypatch.setattr(OrasHook, "get_connection", fail_if_called)

    with pytest.raises(ValueError, match="mutually exclusive"):
        OrasHook(
            repository=REPOSITORY,
            oras_conn_id="oras_default",
            credential_provider=SequenceProvider(),
        )


def test_hook_requires_a_provider_instance() -> None:
    configuration: Any = {"classpath": "example.Provider"}

    with pytest.raises(TypeError, match="must be a RegistryCredentialProvider"):
        OrasHook(repository=REPOSITORY, credential_provider=configuration)


def test_provider_must_return_registry_credentials(captured_runs: list[dict[str, Any]]) -> None:
    provider = SequenceProvider({"identity_token": "token"})
    hook = OrasHook(repository=REPOSITORY, credential_provider=provider)

    with pytest.raises(TypeError, match="must return RegistryCredentials"):
        hook.resolve("latest")

    assert captured_runs == []


def test_cli_error_redacts_provider_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hook_module, "get_oras_executable", lambda: "oras")
    monkeypatch.setattr(hook_module, "redact", lambda detail: detail)

    def fail(command: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(command, 1, stdout="", stderr="denied registry-token")

    monkeypatch.setattr(subprocess, "run", fail)
    provider = SequenceProvider(RegistryCredentials(identity_token="registry-token"))
    hook = OrasHook(repository=REPOSITORY, credential_provider=provider)

    with pytest.raises(RuntimeError, match="denied") as raised:
        hook.resolve("latest")

    assert "registry-token" not in str(raised.value)
