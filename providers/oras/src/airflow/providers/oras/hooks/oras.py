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

"""Airflow hook for the ORAS command-line client."""

from __future__ import annotations

import json
import math
import os
import re
import shutil
import subprocess
import tempfile
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import BaseHook, redact
from airflow.providers.oras.exceptions import OrasTimeoutError
from airflow.providers.oras.validators import (
    get_reference_digest,
    is_digest,
    normalize_registry_authority,
    validate_reference,
    validate_repository,
)

if TYPE_CHECKING:
    from collections.abc import Callable

_MINIMUM_ORAS_VERSION = (1, 3, 4)
_VERSION_CHECK_TIMEOUT = 5
DEFAULT_OPERATION_TIMEOUT = 60


def get_oras_executable() -> str:
    """Find a supported ORAS CLI on PATH."""
    minimum = ".".join(map(str, _MINIMUM_ORAS_VERSION))
    executable = shutil.which("oras")
    if executable is None:
        raise FileNotFoundError(f"ORAS CLI executable was not found; install oras {minimum} or newer")

    try:
        result = subprocess.run(
            [executable, "version"],
            capture_output=True,
            text=True,
            check=False,
            timeout=_VERSION_CHECK_TIMEOUT,
        )
    except subprocess.TimeoutExpired as error:
        raise OrasTimeoutError(f"ORAS CLI version check timed out after {_VERSION_CHECK_TIMEOUT}s") from error
    except OSError as error:
        raise OSError("Could not check the ORAS CLI version") from error

    match = re.search(
        r"^Version:[ \t]+v?([0-9]+\.[0-9]+\.[0-9]+)(?:\+[0-9A-Za-z.-]+)?[ \t]*$",
        result.stdout,
        re.MULTILINE,
    )
    if result.returncode != 0 or match is None:
        raise RuntimeError(f"Could not verify the ORAS CLI version; install oras {minimum} or newer")
    if tuple(map(int, match[1].split("."))) < _MINIMUM_ORAS_VERSION:
        raise RuntimeError(f"ORAS CLI {match[1]} is unsupported; install oras {minimum} or newer")
    return executable


class OrasHook(BaseHook):
    """
    Run ORAS CLI operations against a configured OCI repository.

    :param repository: Tagless OCI repository including its registry hostname.
    :param oras_conn_id: Optional Airflow Connection containing registry credentials.
        Pass ``None`` for anonymous access.
    :param plain_http: Use plain HTTP for registry communication.
    :param insecure: Skip TLS certificate verification.
    :param ca_file: Path to a custom certificate authority bundle.
    :param cert_file: Path to a client certificate. Must be used with ``key_file``.
    :param key_file: Path to a client key. Must be used with ``cert_file``.
    :param operation_timeout: Maximum seconds allowed for each registry command.
    """

    conn_name_attr = "oras_conn_id"
    default_conn_name = "oras_default"
    conn_type = "oras"
    hook_name = "ORAS"

    @classmethod
    def _create_with_executable_resolver(
        cls, *, resolve_executable: Callable[[], str], **kwargs: Any
    ) -> OrasHook:
        hook = cls(**kwargs)
        hook._get_executable = resolve_executable
        return hook

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Describe the ORAS Connection fields shown by Airflow."""
        return {
            "hidden_fields": ["schema", "extra"],
            "relabeling": {
                "host": "Registry Authority",
                "login": "Username",
                "password": "Password or identity token",
            },
            "placeholders": {
                "host": "ghcr.io",
                "port": "443",
                "login": "registry-user",
                "password": "registry password or identity token",
            },
        }

    def __init__(
        self,
        *,
        repository: str,
        oras_conn_id: str | None = default_conn_name,
        plain_http: bool = False,
        insecure: bool = False,
        ca_file: str | None = None,
        cert_file: str | None = None,
        key_file: str | None = None,
        operation_timeout: float = DEFAULT_OPERATION_TIMEOUT,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._get_executable: Callable[[], str] = get_oras_executable
        self.oras_conn_id = oras_conn_id
        self.repository, self.registry = validate_repository(repository)
        if isinstance(operation_timeout, bool) or not isinstance(operation_timeout, (int, float)):
            raise TypeError("operation_timeout must be a number of seconds")
        if not math.isfinite(operation_timeout) or operation_timeout <= 0:
            raise ValueError("operation_timeout must be finite and positive")
        self.operation_timeout = operation_timeout

        self.username: str | None = None
        self.password: str | None = None
        self.plain_http = self._validate_bool(plain_http, "plain_http")
        self.insecure = self._validate_bool(insecure, "insecure")
        if self.plain_http and self.insecure:
            raise ValueError("plain_http and insecure are mutually exclusive")
        self.ca_file = self._validate_path(ca_file, "ca_file")
        self.cert_file = self._validate_path(cert_file, "cert_file")
        self.key_file = self._validate_path(key_file, "key_file")
        if (self.cert_file is None) != (self.key_file is None):
            raise ValueError("cert_file and key_file must be provided together")

        if oras_conn_id is not None:
            self._configure_connection(oras_conn_id)

    def resolve(self, reference: str) -> str:
        """Resolve a tag, digest, or ``tag@digest`` reference to an immutable digest."""
        reference = validate_reference(reference)
        digest = get_reference_digest(reference)
        if digest is not None:
            return digest

        output = self._run_oras(
            ["manifest", "fetch", "--descriptor"],
            self._build_target(reference),
            operation="resolve OCI artifact",
        )
        try:
            descriptor = json.loads(output)
            digest = descriptor["digest"]
        except (KeyError, TypeError, json.JSONDecodeError) as error:
            raise ValueError("ORAS returned an invalid manifest descriptor") from error
        if not isinstance(digest, str) or not is_digest(digest):
            raise ValueError("ORAS returned an invalid manifest digest")
        return digest

    def pull(self, reference: str, output_dir: Path) -> None:
        """Pull an OCI artifact into *output_dir* using the ORAS CLI."""
        reference = validate_reference(reference)
        self._run_oras(
            ["pull", "--no-tty", "--allow-path-traversal=false", "--output", os.fspath(output_dir)],
            self._build_target(reference),
            operation="pull OCI artifact",
        )

    def _configure_connection(self, oras_conn_id: str) -> None:
        connection = self.get_connection(oras_conn_id)
        if not connection.host:
            raise ValueError("ORAS Connection host must identify the registry")
        connection_registry = normalize_registry_authority(
            connection.host,
            port=connection.port,
        )
        if connection_registry != self.registry:
            raise ValueError("ORAS Connection host does not match the repository registry")

        self.username = connection.login
        self.password = connection.password
        if self.username and not self.password:
            raise ValueError("ORAS Connection must provide a password when login is configured")

        extras = connection.extra_dejson or {}
        if extras:
            raise ValueError("ORAS Connection must not define extras")

    @staticmethod
    def _validate_bool(value: bool, name: str) -> bool:
        if not isinstance(value, bool):
            raise TypeError(f"{name} must be a boolean")
        return value

    @staticmethod
    def _validate_path(value: str | None, name: str) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise TypeError(f"{name} must be a path string")
        if not value:
            raise ValueError(f"{name} must be a non-empty path")
        return value

    def _build_target(self, reference: str) -> str:
        separator = "@" if is_digest(reference) else ":"
        return f"{self.repository}{separator}{reference}"

    @cached_property
    def _oras_executable(self) -> str:
        return self._get_executable()

    def _run_oras(self, args: list[str], target: str, *, operation: str) -> str:
        executable = self._oras_executable
        with tempfile.TemporaryDirectory(prefix="airflow-oras-") as temporary_directory:
            registry_config = Path(temporary_directory, "config.json")
            descriptor = os.open(registry_config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(descriptor, "w", encoding="utf-8") as config_file:
                json.dump({"auths": {}}, config_file)

            command = [
                executable,
                *args,
                *self._build_connection_args(),
                "--registry-config",
                str(registry_config),
            ]
            command.append(target)
            self.log.debug("Running ORAS command: %s", command)
            try:
                result = subprocess.run(
                    command,
                    input=f"{self.password}\n" if self.password is not None else None,
                    text=True,
                    capture_output=True,
                    check=False,
                    timeout=self.operation_timeout,
                )
            except subprocess.TimeoutExpired as error:
                raise OrasTimeoutError(
                    f"ORAS CLI timed out after {self.operation_timeout}s while attempting to {operation}"
                ) from error
            except OSError as error:
                raise OSError(f"Could not {operation} with the ORAS CLI") from error

            if result.returncode != 0:
                detail = self._sanitize_cli_error(result.stderr)
                message = f"ORAS CLI failed to {operation} (exit code {result.returncode})"
                if detail:
                    message = f"{message}: {detail}"
                raise RuntimeError(message)
            return result.stdout

    def _build_connection_args(self) -> list[str]:
        args: list[str] = []
        if self.username is not None:
            args.extend(["--username", self.username, "--password-stdin"])
        elif self.password is not None:
            args.append("--identity-token-stdin")
        if self.plain_http:
            args.append("--plain-http")
        if self.insecure:
            args.append("--insecure")
        if self.ca_file is not None:
            args.extend(["--ca-file", self.ca_file])
        if self.cert_file is not None and self.key_file is not None:
            args.extend(["--cert-file", self.cert_file, "--key-file", self.key_file])
        return args

    def _sanitize_cli_error(self, stderr: str) -> str:
        if self.password:
            stderr = stderr.replace(self.password, "***")
        return " ".join(str(redact(stderr)).split())[:1000]
