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

"""Microsoft AD FS auth manager, built on the OpenID Connect auth manager."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow.providers.common.compat.sdk import conf
from airflow.providers.microsoft.identity.auth_manager.oidc import OidcClient
from airflow.providers.microsoft.identity.auth_manager.oidc_auth_manager import OidcAuthManager

CONF_RESOURCE_KEY = "resource"
CONF_ACCESS_TOKEN_ISSUERS_KEY = "access_token_issuers"
CONF_STRIP_DOMAIN_PREFIX_KEY = "strip_domain_prefix"


class AdfsOidcClient(OidcClient):
    """
    OpenID Connect client for AD FS.

    AD FS signs tokens with RS256 only, so the algorithm is pinned rather than read from discovery. AD FS
    issues the claims of the issuance transform rules of a Web API, named with the non-standard
    ``resource`` parameter; its access token is then validated and its claims are used too.

    :param resource: identifier of the AD FS Web API to request an access token for, or ``None``
    :param access_token_issuers: accepted ``iss`` values for access tokens; when empty, the
        ``issuer`` and ``access_token_issuer`` values of the discovery document are accepted
    :param kwargs: arguments of :class:`~airflow.providers.microsoft.identity.auth_manager.oidc.OidcClient`
    """

    def __init__(self, *, resource: str | None, access_token_issuers: Sequence[str], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.resource = resource or None
        self.access_token_issuers = list(access_token_issuers)

    def get_signing_algorithms(self) -> list[str]:
        return ["RS256"]

    def get_extra_authorization_params(self) -> dict[str, str]:
        return {"resource": self.resource} if self.resource else {}

    def get_extra_token_params(self) -> dict[str, str]:
        return {"resource": self.resource} if self.resource else {}

    def get_claims(self, tokens: dict[str, Any], *, nonce: str) -> dict[str, Any]:
        claims = super().get_claims(tokens, nonce=nonce)
        if not self.resource:
            return claims
        # ID token claims take precedence: the ID token is bound to this client and this login.
        return {**self.validate_access_token(tokens.get("access_token", "")), **claims}

    def validate_access_token(self, access_token: str) -> dict[str, Any]:
        """
        Validate an access token issued for :attr:`resource` and return its claims.

        ``sub`` is not required: AD FS access tokens may identify the user with ``unique_name`` or
        ``upn`` only.

        :param access_token: access token returned by the token endpoint
        """
        if not self.resource:
            raise ValueError("An access token can only be validated when a resource is configured")
        return self.decode_token(
            access_token,
            audience=self.resource,
            issuer=self.get_access_token_issuers(),
            required_claims=["exp", "iss", "aud"],
        )

    def get_access_token_issuers(self) -> list[str]:
        """
        Return the accepted ``iss`` values for access tokens.

        AD FS issues access tokens with ``http://<host>/adfs/services/trust``, which differs from the
        OpenID Connect issuer, and advertises it as ``access_token_issuer`` in its discovery document.
        """
        if self.access_token_issuers:
            return self.access_token_issuers
        issuers = [self.metadata["issuer"]]
        if access_token_issuer := self.metadata.get("access_token_issuer"):
            issuers.append(access_token_issuer)
        return issuers


class AdfsAuthManager(OidcAuthManager):
    """
    Microsoft AD FS auth manager.

    The :class:`~airflow.providers.microsoft.identity.auth_manager.oidc_auth_manager.OidcAuthManager`
    with the AD FS defaults, configured in the ``[adfs_auth_manager]`` section. It adds the
    ``resource``, ``access_token_issuers`` and ``strip_domain_prefix`` options.
    """

    conf_section = "adfs_auth_manager"
    cookie_prefix = "_adfs"
    default_scope = "openid profile email allatclaims"
    default_username_claims = "upn,unique_name,email,sub"
    default_roles_claims = (
        "role,roles,group,groups,http://schemas.microsoft.com/ws/2008/06/identity/claims/role"
    )

    def _create_oidc_client(self) -> AdfsOidcClient:
        return AdfsOidcClient(
            **self._get_oidc_client_kwargs(),
            resource=conf.get(self.conf_section, CONF_RESOURCE_KEY, fallback=None),
            access_token_issuers=self._get_list_option(CONF_ACCESS_TOKEN_ISSUERS_KEY, ""),
        )

    def normalize_username(self, username: str) -> str:
        r"""Remove the ``DOMAIN\`` prefix of the user name when ``strip_domain_prefix`` is enabled."""
        if conf.getboolean(self.conf_section, CONF_STRIP_DOMAIN_PREFIX_KEY, fallback=False):
            return username.rpartition("\\")[2]
        return username
