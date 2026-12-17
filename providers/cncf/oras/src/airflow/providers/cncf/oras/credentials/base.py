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

"""Registry credential providers for the ORAS hook."""

from __future__ import annotations

import inspect
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from airflow.providers.common.compat.module_loading import import_string


@dataclass(frozen=True, kw_only=True)
class RegistryCredentialRequest:
    """
    Target registry, repository, and TLS CA bundle for a credential lookup.

    :param registry: Normalized registry authority, such as ``example.azurecr.io``.
    :param repository: Tagless OCI repository including its registry authority.
    :param ca_file: Optional path to a custom certificate authority bundle configured on the hook.
    """

    registry: str
    repository: str
    ca_file: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.registry, str) or not self.registry:
            raise ValueError("registry credential request registry must be a non-empty string")
        if not isinstance(self.repository, str) or not self.repository:
            raise ValueError("registry credential request repository must be a non-empty string")
        if self.ca_file is not None and (not isinstance(self.ca_file, str) or not self.ca_file):
            raise ValueError("registry credential request ca_file must be a non-empty string")


@dataclass(frozen=True, kw_only=True)
class RegistryCredentials:
    """
    Credentials for one ORAS CLI command.

    Provide either ``username`` and ``password`` for basic authentication, or ``identity_token``
    for identity-token authentication.

    :param username: Username for basic authentication.
    :param password: Password for basic authentication.
    :param identity_token: Identity token passed via ``--identity-token-stdin``.
    """

    username: str | None = None
    password: str | None = field(default=None, repr=False)
    identity_token: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if self.identity_token is not None:
            if self.username is not None or self.password is not None:
                raise ValueError(
                    "registry credentials cannot combine identity_token with username or password"
                )
            if not isinstance(self.identity_token, str) or not self.identity_token:
                raise ValueError("registry credentials identity_token must be a non-empty string")
            if "\n" in self.identity_token or "\r" in self.identity_token:
                raise ValueError("registry credentials identity_token must not contain line breaks")
            return

        if not isinstance(self.username, str) or not self.username:
            raise ValueError(
                "registry credentials must include either identity_token or non-empty username and password"
            )
        if "\n" in self.username or "\r" in self.username:
            raise ValueError("registry credentials username must not contain line breaks")
        if not isinstance(self.password, str) or not self.password:
            raise ValueError(
                "registry credentials must include either identity_token or non-empty username and password"
            )
        if "\n" in self.password or "\r" in self.password:
            raise ValueError("registry credentials password must not contain line breaks")


class RegistryCredentialProvider(ABC):
    """
    Supply registry credentials to :class:`~airflow.providers.cncf.oras.hooks.oras.OrasHook`.

    The hook calls :meth:`get_credentials` before every ORAS CLI command, so implementations can
    return short-lived tokens or manage their own caching. The hook passes credentials to ORAS over
    standard input and does not store them.
    """

    @abstractmethod
    def get_credentials(self, request: RegistryCredentialRequest) -> RegistryCredentials:
        """
        Return credentials for *request*.

        :param request: Target registry authority and repository.
        """


def build_credential_provider(
    spec: RegistryCredentialProvider | Mapping[str, Any] | None,
) -> RegistryCredentialProvider | None:
    """
    Return the registry credential provider described by *spec*.

    *spec* is ``None``, a provider instance, or a mapping as used in
    ``[dag_processor] dag_bundle_config_list``: ``classpath`` names a concrete
    :class:`RegistryCredentialProvider` subclass, and the optional ``kwargs`` mapping is passed to
    its constructor.
    """
    if spec is None or isinstance(spec, RegistryCredentialProvider):
        return spec
    if not isinstance(spec, Mapping):
        raise TypeError("credential_provider must be a RegistryCredentialProvider or a mapping")
    unknown_keys = sorted(str(key) for key in spec if key not in ("classpath", "kwargs"))
    if unknown_keys:
        raise ValueError(f"credential_provider has unknown keys: {', '.join(unknown_keys)}")
    classpath = spec.get("classpath")
    if (
        not isinstance(classpath, str)
        or "." not in classpath
        or not all(part.isidentifier() for part in classpath.split("."))
    ):
        raise ValueError("credential_provider classpath must be a dotted path to a class")
    kwargs = spec.get("kwargs")
    if kwargs is None:
        kwargs = {}
    elif not isinstance(kwargs, Mapping):
        raise TypeError("credential_provider kwargs must be a mapping")
    provider_class = import_string(classpath)
    if (
        not isinstance(provider_class, type)
        or not issubclass(provider_class, RegistryCredentialProvider)
        or inspect.isabstract(provider_class)
    ):
        raise TypeError(f"credential_provider classpath {classpath!r} is not a RegistryCredentialProvider")
    return provider_class(**kwargs)
