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

"""Test data modelled on the tokens and discovery document of an OpenID Connect provider."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from jwt.algorithms import RSAAlgorithm

from airflow.providers.standard.auth_manager.oidc.constants import (
    CONF_CLIENT_ID_KEY,
    CONF_ISSUER_KEY,
    CONF_ROLE_MAPPING_KEY,
)

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.asymmetric import rsa

ISSUER = "https://idp.example.com/realms/airflow"
OTHER_ISSUER = "https://other.example.com/realms/airflow"
CLIENT_ID = "8a6f0c1e-1d2b-4c3a-9e8f-0123456789ab"
BASE_URL = "https://airflow.example.com"
JWKS_URI = "https://idp.example.com/realms/airflow/protocol/openid-connect/certs"
NONCE = "nonce-from-login"
NOW = 1_800_000_000

METADATA: dict[str, Any] = {
    "issuer": ISSUER,
    "authorization_endpoint": "https://idp.example.com/realms/airflow/protocol/openid-connect/auth",
    "token_endpoint": "https://idp.example.com/realms/airflow/protocol/openid-connect/token",
    "jwks_uri": JWKS_URI,
    "end_session_endpoint": "https://idp.example.com/realms/airflow/protocol/openid-connect/logout",
    "userinfo_endpoint": "https://idp.example.com/realms/airflow/protocol/openid-connect/userinfo",
}

ROLE_MAPPING = json.dumps(
    {
        "Airflow Admins": "ADMIN",
        "Airflow Operators": "OP",
        "Airflow Users": "USER",
        "Airflow Viewers": "VIEWER",
    }
)

OIDC_SECTION = "oidc_auth_manager"


def get_auth_manager_conf(section: str) -> dict[tuple[str, str], str]:
    return {
        (section, CONF_ISSUER_KEY): ISSUER,
        (section, CONF_CLIENT_ID_KEY): CLIENT_ID,
        (section, CONF_ROLE_MAPPING_KEY): ROLE_MAPPING,
    }


AUTH_MANAGER_CONF = get_auth_manager_conf(OIDC_SECTION)


def build_jwk(private_key: rsa.RSAPrivateKey, kid: str) -> dict[str, Any]:
    jwk = json.loads(RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk.update(kid=kid, x5t=kid, use="sig", alg="RS256")
    return jwk
