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

import base64
import importlib.metadata
import json
import sys
from copy import deepcopy
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest
import requests
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from packaging.version import Version
from requests.exceptions import ConnectionError, HTTPError
from snowflake.connector import SnowflakeConnection
from snowflake.connector.cursor import SnowflakeCursor

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, timezone
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook, _is_connector_5_or_later

if TYPE_CHECKING:
    from pathlib import Path

_PASSWORD = "snowflake42"
# snowflake-sqlalchemy 2.0.0 started percent-encoding "?" in the URL password (SNOW-828206).
_URI_QUESTION_MARK = (
    "%3F" if Version(importlib.metadata.version("snowflake-sqlalchemy")) >= Version("2.0.0") else "?"
)

IMPERSONATION_PATH = ["arn:aws:iam::123456789012:role/a", "arn:aws:iam::123456789012:role/b"]

BASE_CONNECTION_KWARGS: dict = {
    "login": "user",
    "conn_type": "snowflake",
    "password": "pw",
    "schema": "public",
    "extra": {
        "database": "db",
        "account": "airflow",
        "warehouse": "af_wh",
        "region": "af_region",
        "role": "af_role",
    },
}

CONN_PARAMS_OAUTH_BASE = {
    "account": "airflow",
    "application": "AIRFLOW",
    "authenticator": "oauth",
    "database": "db",
    "client_id": "test_client_id",
    "client_secret": "test_client_pw",
    "region": "af_region",
    "role": "af_role",
    "schema": "public",
    "session_parameters": None,
    "warehouse": "af_wh",
}

CONN_PARAMS_OAUTH = CONN_PARAMS_OAUTH_BASE | {"refresh_token": "secrettoken"}


@pytest.fixture
def connector_5():
    with mock.patch(
        "airflow.providers.snowflake.hooks.snowflake._is_connector_5_or_later",
        autospec=True,
        return_value=True,
    ):
        yield


@pytest.fixture
def connector_before_5():
    with mock.patch(
        "airflow.providers.snowflake.hooks.snowflake._is_connector_5_or_later",
        autospec=True,
        return_value=False,
    ):
        yield


def _patch_connect():
    # Before connector 5, connect() is wrapped with SnowflakeConnection.__init__'s signature, so
    # autospec=True would demand a ``self`` argument.
    return mock.patch("snowflake.connector.connect", autospec=SnowflakeConnection)


def _create_response(json_body: dict[str, Any]) -> mock.MagicMock:
    response = mock.MagicMock(spec=requests.Response, status_code=200)
    response.json.return_value = json_body
    return response


def _create_cursor(query_ids: list[str]) -> mock.MagicMock:
    """Return a cursor whose ``sfqid`` moves on to the next of ``query_ids`` with every ``execute()``."""
    cur = mock.create_autospec(SnowflakeCursor, instance=True, rowcount=0)
    remaining_query_ids = iter(query_ids)

    def execute(*args, **kwargs):
        cur.sfqid = next(remaining_query_ids)
        return cur

    cur.execute.side_effect = execute
    return cur


def _get_conn_connect_kwargs(extra: dict[str, Any]) -> dict[str, Any]:
    """Return the kwargs ``SnowflakeHook.get_conn`` passes to ``snowflake.connector.connect``."""
    connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
    connection_kwargs["extra"].update(extra)

    with (
        mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
        _patch_connect() as mock_connect,
    ):
        SnowflakeHook(snowflake_conn_id="test_conn").get_conn()

    return dict(mock_connect.call_args.kwargs)


@pytest.fixture
def unencrypted_temporary_private_key(tmp_path: Path) -> Path:
    key = rsa.generate_private_key(backend=default_backend(), public_exponent=65537, key_size=2048)
    private_key = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    test_key_file = tmp_path / "test_key.pem"
    test_key_file.write_bytes(private_key)
    return test_key_file


@pytest.fixture
def base64_encoded_unencrypted_private_key(self, unencrypted_temporary_private_key: Path) -> str:
    return base64.b64encode(unencrypted_temporary_private_key.read_bytes()).decode("utf-8")


@pytest.fixture
def encrypted_temporary_private_key(tmp_path: Path) -> Path:
    key = rsa.generate_private_key(backend=default_backend(), public_exponent=65537, key_size=2048)
    private_key = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.BestAvailableEncryption(_PASSWORD.encode()),
    )
    test_key_file: Path = tmp_path / "test_key.p8"
    test_key_file.write_bytes(private_key)
    return test_key_file


@pytest.fixture
def base64_encoded_encrypted_private_key(encrypted_temporary_private_key: Path) -> str:
    return base64.b64encode(encrypted_temporary_private_key.read_bytes()).decode("utf-8")


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        pytest.param((3, 17, 0, None), False, id="3.17"),
        pytest.param((4, 8, 0, None), False, id="4.8"),
        pytest.param((5, 0, 0, None), True, id="5.0"),
        pytest.param((5, 1, 0, None), True, id="5.1"),
    ],
)
def test_is_connector_5_or_later(version, expected):
    with mock.patch("snowflake.connector.version.VERSION", version):
        assert _is_connector_5_or_later() is expected


class TestPytestSnowflakeHook:
    @pytest.mark.parametrize(
        ("connection_kwargs", "expected_uri", "expected_conn_params"),
        [
            (
                BASE_CONNECTION_KWARGS,
                (
                    "snowflake://user:pw@airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "extra": {
                        "extra__snowflake__database": "db",
                        "extra__snowflake__account": "airflow",
                        "extra__snowflake__warehouse": "af_wh",
                        "extra__snowflake__region": "af_region",
                        "extra__snowflake__role": "af_role",
                    },
                },
                (
                    "snowflake://user:pw@airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "extra": {
                        "extra__snowflake__database": "db",
                        "extra__snowflake__account": "airflow",
                        "extra__snowflake__warehouse": "af_wh",
                        "extra__snowflake__region": "af_region",
                        "extra__snowflake__role": "af_role",
                        "extra__snowflake__insecure_mode": "True",
                        "extra__snowflake__json_result_force_utf8_decoding": "True",
                        "extra__snowflake__client_request_mfa_token": "True",
                        "extra__snowflake__client_store_temporary_credential": "True",
                    },
                },
                (
                    "snowflake://user:pw@airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                    "insecure_mode": True,
                    "json_result_force_utf8_decoding": True,
                    "client_request_mfa_token": True,
                    "client_store_temporary_credential": True,
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "extra": {
                        "extra__snowflake__database": "db",
                        "extra__snowflake__account": "airflow",
                        "extra__snowflake__warehouse": "af_wh",
                        "extra__snowflake__region": "af_region",
                        "extra__snowflake__role": "af_role",
                        "extra__snowflake__insecure_mode": "False",
                        "extra__snowflake__json_result_force_utf8_decoding": "False",
                        "extra__snowflake__client_request_mfa_token": "False",
                        "extra__snowflake__client_store_temporary_credential": "False",
                    },
                },
                (
                    "snowflake://user:pw@airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "extra": {
                        **BASE_CONNECTION_KWARGS["extra"],
                        "region": "",
                    },
                },
                (
                    "snowflake://user:pw@airflow/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "password": ";/?:@&=+$, ",
                },
                (
                    f"snowflake://user:;%2F{_URI_QUESTION_MARK}%3A%40&=+$, @airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": ";/?:@&=+$, ",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "extra": {
                        **BASE_CONNECTION_KWARGS["extra"],
                        "extra__snowflake__insecure_mode": False,
                        "extra__snowflake__json_result_force_utf8_decoding": True,
                        "extra__snowflake__client_request_mfa_token": False,
                        "extra__snowflake__client_store_temporary_credential": False,
                    },
                },
                (
                    "snowflake://user:pw@airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                    "json_result_force_utf8_decoding": True,
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "extra": {
                        **BASE_CONNECTION_KWARGS["extra"],
                        "ocsp_fail_open": True,
                    },
                },
                (
                    "snowflake://user:pw@airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                    "ocsp_fail_open": True,
                },
            ),
            (
                {
                    **BASE_CONNECTION_KWARGS,
                    "extra": {
                        **BASE_CONNECTION_KWARGS["extra"],
                        "ocsp_fail_open": False,
                    },
                },
                (
                    "snowflake://user:pw@airflow.af_region/db/public?"
                    "application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
                ),
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "password": "pw",
                    "region": "af_region",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                    "ocsp_fail_open": False,
                },
            ),
        ],
    )
    def test_hook_should_support_prepare_basic_conn_params_and_uri(
        self, connection_kwargs, expected_uri, expected_conn_params
    ):
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            assert SnowflakeHook(snowflake_conn_id="test_conn").get_uri() == expected_uri
            assert SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params() == expected_conn_params

    def test_plain_text_unencrypted_private_key_is_not_base64_encoded(
        self, unencrypted_temporary_private_key: Path
    ):
        """Test get_private_key function skips base64 encoding if private key is plain text."""
        private_key_content = unencrypted_temporary_private_key.read_text()

        p_key = serialization.load_pem_private_key(
            private_key_content.encode(),
            password=None,
            backend=default_backend(),
        )

        pkb = p_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

        connection_kwargs: Any = {
            **BASE_CONNECTION_KWARGS,
            "password": None,
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "private_key_content": private_key_content,
            },
        }
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()
            assert "private_key" in conn_params
            assert pkb == conn_params["private_key"]

    def test_plain_text_encrypted_private_key_is_not_base64_encoded(
        self, encrypted_temporary_private_key: Path
    ):
        """Test get_private_key function skips base64 encoding if private key is plain text."""
        private_key_content = encrypted_temporary_private_key.read_text()

        p_key = serialization.load_pem_private_key(
            private_key_content.encode(),
            password=_PASSWORD.encode(),
            backend=default_backend(),
        )

        pkb = p_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

        connection_kwargs: Any = {
            **BASE_CONNECTION_KWARGS,
            "password": _PASSWORD,
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "private_key_content": private_key_content,
            },
        }
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()
            assert "private_key" in conn_params
            assert pkb == conn_params["private_key"]

    def test_get_conn_params_should_support_private_auth_in_connection(
        self, base64_encoded_encrypted_private_key: str, encrypted_temporary_private_key: Path
    ):
        private_key_content = encrypted_temporary_private_key.read_text()

        p_key = serialization.load_pem_private_key(
            private_key_content.encode(),
            password=_PASSWORD.encode(),
            backend=default_backend(),
        )

        pkb = p_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

        connection_kwargs: Any = {
            **BASE_CONNECTION_KWARGS,
            "password": _PASSWORD,
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "private_key_content": base64_encoded_encrypted_private_key,
            },
        }
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()
            assert "private_key" in conn_params
            assert conn_params["private_key"] == pkb

    @pytest.mark.parametrize("include_params", [True, False])
    def test_hook_param_beats_extra(self, include_params):
        """When both hook params and extras are supplied, hook params should
        beat extras."""
        hook_params = dict(
            account="account",
            warehouse="warehouse",
            database="database",
            region="region",
            role="role",
            authenticator="authenticator",
            session_parameters="session_parameters",
        )
        extras = {k: f"{v}_extra" for k, v in hook_params.items()}
        with mock.patch.dict(
            "os.environ",
            AIRFLOW_CONN_TEST_CONN=Connection(conn_type="any", extra=json.dumps(extras)).get_uri(),
        ):
            assert hook_params != extras
            assert SnowflakeHook(
                snowflake_conn_id="test_conn", **(hook_params if include_params else {})
            )._get_conn_params() == {
                "user": None,
                "password": "",
                "application": "AIRFLOW",
                "schema": "",
                **(hook_params if include_params else extras),
            }

    @pytest.mark.parametrize("include_unprefixed", [True, False])
    def test_extra_short_beats_long(self, include_unprefixed):
        """When both prefixed and unprefixed values are found in extra (e.g.
        extra__snowflake__account and account), we should prefer the short
        name."""
        extras = dict(
            account="account",
            warehouse="warehouse",
            database="database",
            region="region",
            role="role",
        )
        extras_prefixed = {f"extra__snowflake__{k}": f"{v}_prefixed" for k, v in extras.items()}
        with mock.patch.dict(
            "os.environ",
            AIRFLOW_CONN_TEST_CONN=Connection(
                conn_type="any",
                extra=json.dumps({**(extras if include_unprefixed else {}), **extras_prefixed}),
            ).get_uri(),
        ):
            assert list(extras.values()) != list(extras_prefixed.values())
            assert SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params() == {
                "user": None,
                "password": "",
                "application": "AIRFLOW",
                "schema": "",
                "authenticator": "snowflake",
                "session_parameters": None,
                **(extras if include_unprefixed else dict(zip(extras.keys(), extras_prefixed.values()))),
            }

    def test_get_conn_params_should_support_private_auth_with_encrypted_key(
        self, encrypted_temporary_private_key
    ):
        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "password": _PASSWORD,
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "private_key_file": str(encrypted_temporary_private_key),
            },
        }
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            assert "private_key" in SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

    def test_get_conn_params_should_support_private_auth_with_unencrypted_key(
        self, unencrypted_temporary_private_key
    ):
        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "password": None,
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "private_key_file": str(unencrypted_temporary_private_key),
            },
        }
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            assert "private_key" in SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()
        connection_kwargs["password"] = ""
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            assert "private_key" in SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()
        connection_kwargs["password"] = _PASSWORD
        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            pytest.raises(TypeError, match="Password was given but private key is not encrypted."),
        ):
            SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

    def test_get_conn_params_should_fail_on_invalid_key(self):
        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "password": None,
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "private_key_file": "/dev/urandom",
            },
        }
        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            pytest.raises(ValueError, match="The private_key_file path points to an empty or invalid file."),
        ):
            SnowflakeHook(snowflake_conn_id="test_conn").get_conn()

    @mock.patch("requests.post", autospec=True)
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook._get_conn_params", autospec=True)
    def test_get_conn_params_should_support_oauth(self, mock_get_conn_params, requests_post):
        requests_post.return_value = _create_response(
            {
                "access_token": "supersecretaccesstoken",
                "expires_in": 600,
                "refresh_token": "secrettoken",
                "token_type": "Bearer",
                "username": "test_user",
            }
        )
        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "test_client_id",
            "password": "test_client_secret",
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "refresh_token": "secrettoken",
                "authenticator": "oauth",
            },
        }
        mock_get_conn_params.return_value = connection_kwargs
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

        conn_params_keys = conn_params.keys()
        conn_params_extra = conn_params.get("extra", {})
        conn_params_extra_keys = conn_params_extra.keys()

        assert "authenticator" in conn_params_extra_keys
        assert conn_params_extra["authenticator"] == "oauth"

        assert "user" not in conn_params_keys
        assert "password" in conn_params_keys
        assert "refresh_token" in conn_params_extra_keys
        # Mandatory fields to generate account_identifier `https://<account>.<region>`
        assert "region" in conn_params_extra_keys
        assert "account" in conn_params_extra_keys

    @mock.patch("requests.post", autospec=True)
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook._get_conn_params", autospec=True)
    def test_get_conn_params_should_support_oauth_with_token_endpoint(
        self, mock_get_conn_params, requests_post
    ):
        requests_post.return_value = _create_response(
            {
                "access_token": "supersecretaccesstoken",
                "expires_in": 600,
                "refresh_token": "secrettoken",
                "token_type": "Bearer",
                "username": "test_user",
            }
        )
        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "test_client_id",
            "password": "test_client_secret",
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "refresh_token": "secrettoken",
                "authenticator": "oauth",
                "token_endpoint": "https://www.example.com/oauth/token",
            },
        }
        mock_get_conn_params.return_value = connection_kwargs
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

        conn_params_keys = conn_params.keys()
        conn_params_extra = conn_params.get("extra", {})
        conn_params_extra_keys = conn_params_extra.keys()

        assert "authenticator" in conn_params_extra_keys
        assert conn_params_extra["authenticator"] == "oauth"
        assert conn_params_extra["token_endpoint"] == "https://www.example.com/oauth/token"

        assert "user" not in conn_params_keys
        assert "password" in conn_params_keys
        assert "refresh_token" in conn_params_extra_keys
        # Mandatory fields to generate account_identifier `https://<account>.<region>`
        assert "region" in conn_params_extra_keys
        assert "account" in conn_params_extra_keys

    @mock.patch("requests.post", autospec=True)
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook._get_conn_params", autospec=True)
    def test_get_conn_params_should_support_oauth_with_client_credentials(
        self, mock_get_conn_params, requests_post
    ):
        requests_post.return_value = _create_response(
            {
                "access_token": "supersecretaccesstoken",
                "expires_in": 600,
                "refresh_token": "secrettoken",
                "token_type": "Bearer",
                "username": "test_user",
            }
        )
        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "test_client_id",
            "password": "test_client_secret",
            "extra": {
                "database": "db",
                "account": "airflow",
                "warehouse": "af_wh",
                "region": "af_region",
                "role": "af_role",
                "authenticator": "oauth",
                "token_endpoint": "https://www.example.com/oauth/token",
                "grant_type": "client_credentials",
            },
        }
        mock_get_conn_params.return_value = connection_kwargs
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

        conn_params_keys = conn_params.keys()
        conn_params_extra = conn_params.get("extra", {})
        conn_params_extra_keys = conn_params_extra.keys()

        assert "authenticator" in conn_params_extra_keys
        assert conn_params_extra["authenticator"] == "oauth"
        assert conn_params_extra["grant_type"] == "client_credentials"

        assert "user" not in conn_params_keys
        assert "password" in conn_params_keys
        assert "refresh_token" not in conn_params_extra_keys
        # Mandatory fields to generate account_identifier `https://<account>.<region>`
        assert "region" in conn_params_extra_keys
        assert "account" in conn_params_extra_keys

    def test_get_conn_params_should_support_oauth_with_azure_conn_id(self, mocker):
        azure_conn_id = "azure_test_conn"
        mock_azure_token = "azure_test_token"
        connection_kwargs = {
            "extra": {
                "database": "db",
                "account": "airflow",
                "region": "af_region",
                "warehouse": "af_wh",
                "authenticator": "oauth",
                "azure_conn_id": azure_conn_id,
            },
        }

        mock_connection_class = mocker.patch(
            "airflow.providers.snowflake.hooks.snowflake.Connection", spec=["get"]
        )
        mock_azure_base_hook = mock_connection_class.get.return_value.get_hook.return_value
        mock_azure_base_hook.get_token.return_value.token = mock_azure_token

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

        # Check AzureBaseHook initialization and get_token call args
        mock_connection_class.get.assert_called_once_with(azure_conn_id)
        mock_azure_base_hook.get_token.assert_called_once_with(SnowflakeHook.default_azure_oauth_scope)

        assert "authenticator" in conn_params
        assert conn_params["authenticator"] == "oauth"
        assert "token" in conn_params
        assert conn_params["token"] == mock_azure_token

        assert "user" not in conn_params
        assert "password" not in conn_params
        assert "refresh_token" not in conn_params
        # Mandatory fields to generate account_identifier `https://<account>.<region>`
        assert "region" in conn_params
        assert "account" in conn_params

    @mock.patch("requests.post", autospec=True)
    def test_get_conn_params_include_scope(self, mock_requests_post):
        """
        Verify that `_get_conn_params` includes the `scope` field when it is present
        in the connection extras.
        """
        mock_requests_post.return_value = _create_response(
            {
                "access_token": "dummy",
                "expires_in": 600,
                "token_type": "Bearer",
                "username": "test_user",
            }
        )

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "test_client_id",
            "password": "test_client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "client_credentials",
                "scope": "default",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            params = hook._get_conn_params()
        mock_requests_post.assert_called_once()
        assert "scope" in params
        assert params["scope"] == "default"

    def test_should_add_partner_info(self):
        with mock.patch.dict(
            "os.environ",
            AIRFLOW_CONN_TEST_CONN=Connection(**BASE_CONNECTION_KWARGS).get_uri(),
            AIRFLOW_SNOWFLAKE_PARTNER="PARTNER_NAME",
        ):
            assert (
                SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()["application"]
                == "PARTNER_NAME"
            )

    @pytest.mark.usefixtures("connector_before_5")
    def test_get_conn_should_call_connect(self):
        with (
            mock.patch.dict(
                "os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**BASE_CONNECTION_KWARGS).get_uri()
            ),
            _patch_connect() as mock_connect,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn = hook.get_conn()
            mock_connect.assert_called_once_with(**hook._get_conn_params())
            assert mock_connect.return_value == conn

    @pytest.mark.parametrize(
        ("extra", "expected_account", "expected_host"),
        [
            pytest.param({"region": ""}, "airflow", None, id="no-region"),
            pytest.param(
                {"region": "us-east-2.aws"},
                "airflow",
                "airflow.us-east-2.aws.snowflakecomputing.com",
                id="region",
            ),
            pytest.param(
                {"region": "cn-north-1.aws"},
                "airflow",
                "airflow.cn-north-1.aws.snowflakecomputing.cn",
                id="china-region",
            ),
            pytest.param(
                {"account": "airflow.eu-west-1", "region": "us-east-2.aws"},
                "airflow",
                "airflow.us-east-2.aws.snowflakecomputing.com",
                id="region-replaces-account-region",
            ),
            pytest.param({"region": "us-west-2"}, "airflow", None, id="default-region"),
            pytest.param(
                {"region": "us-east-2.aws", "host": "localhost"},
                "airflow",
                "localhost",
                id="explicit-host-ignores-region",
            ),
        ],
    )
    @pytest.mark.usefixtures("connector_5")
    def test_get_conn_on_connector_5_builds_host_from_region(self, extra, expected_account, expected_host):
        connect_kwargs = _get_conn_connect_kwargs(extra)

        assert "region" not in connect_kwargs
        assert connect_kwargs["account"] == expected_account
        assert connect_kwargs.get("host") == expected_host

    @pytest.mark.usefixtures("connector_5")
    def test_get_conn_on_connector_5_rejects_region_that_changes_host(self):
        with pytest.raises(ValueError, match="Invalid Snowflake region"):
            _get_conn_connect_kwargs({"region": "evil.example/x"})

    @pytest.mark.parametrize(
        ("extra", "expected"),
        [
            pytest.param({}, True, id="unset-keeps-earlier-behaviour"),
            pytest.param({"enable_server_session_keep_alive_auto_detection": False}, False, id="false"),
            pytest.param({"enable_server_session_keep_alive_auto_detection": "false"}, False, id="false-str"),
            pytest.param({"enable_server_session_keep_alive_auto_detection": True}, True, id="true"),
        ],
    )
    @pytest.mark.usefixtures("connector_5")
    def test_get_conn_on_connector_5_sets_logout_auto_detection(self, extra, expected):
        connect_kwargs = _get_conn_connect_kwargs(extra)

        assert connect_kwargs["enable_server_session_keep_alive_auto_detection"] is expected

    @pytest.mark.usefixtures("connector_before_5")
    def test_get_conn_before_connector_5_drops_logout_auto_detection(self):
        connect_kwargs = _get_conn_connect_kwargs({"enable_server_session_keep_alive_auto_detection": False})

        assert "enable_server_session_keep_alive_auto_detection" not in connect_kwargs

    @pytest.mark.parametrize(
        ("extra", "engine_kwargs", "expected"),
        [
            pytest.param({}, None, True, id="unset"),
            pytest.param(
                {"enable_server_session_keep_alive_auto_detection": False}, None, False, id="connection-false"
            ),
            pytest.param(
                {},
                {"connect_args": {"enable_server_session_keep_alive_auto_detection": False}},
                False,
                id="caller-false",
            ),
        ],
    )
    @pytest.mark.usefixtures("connector_5")
    def test_get_sqlalchemy_engine_on_connector_5_passes_logout_auto_detection(
        self, extra, engine_kwargs, expected
    ):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"].update(extra)

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            SnowflakeHook(snowflake_conn_id="test_conn").get_sqlalchemy_engine(engine_kwargs=engine_kwargs)

        mock_create_engine.assert_called_once_with(
            "snowflake://user:pw@airflow.af_region/db/public"
            "?application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh",
            connect_args={"enable_server_session_keep_alive_auto_detection": expected},
        )

    @pytest.mark.usefixtures("connector_before_5")
    def test_get_sqlalchemy_engine_should_support_pass_auth(self):
        with (
            mock.patch.dict(
                "os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**BASE_CONNECTION_KWARGS).get_uri()
            ),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn = hook.get_sqlalchemy_engine()
            mock_create_engine.assert_called_once_with(
                "snowflake://user:pw@airflow.af_region/db/public"
                "?application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh"
            )
            assert mock_create_engine.return_value == conn

    @pytest.mark.usefixtures("connector_before_5")
    def test_get_sqlalchemy_engine_should_support_insecure_mode(self):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["extra__snowflake__insecure_mode"] = "True"

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn = hook.get_sqlalchemy_engine()
            mock_create_engine.assert_called_once_with(
                "snowflake://user:pw@airflow.af_region/db/public"
                "?application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh",
                connect_args={"insecure_mode": True},
            )
            assert mock_create_engine.return_value == conn

    @pytest.mark.usefixtures("connector_before_5")
    def test_get_sqlalchemy_engine_should_support_json_result_force_utf8_decoding(self):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["extra__snowflake__json_result_force_utf8_decoding"] = "True"

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn = hook.get_sqlalchemy_engine()
            mock_create_engine.assert_called_once_with(
                "snowflake://user:pw@airflow.af_region/db/public"
                "?application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh",
                connect_args={"json_result_force_utf8_decoding": True},
            )
            assert mock_create_engine.return_value == conn

    @pytest.mark.usefixtures("connector_before_5")
    def test_get_sqlalchemy_engine_should_support_session_parameters(self):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["session_parameters"] = {"TEST_PARAM": "AA", "TEST_PARAM_B": 123}

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn = hook.get_sqlalchemy_engine()
            mock_create_engine.assert_called_once_with(
                "snowflake://user:pw@airflow.af_region/db/public"
                "?application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh",
                connect_args={"session_parameters": {"TEST_PARAM": "AA", "TEST_PARAM_B": 123}},
            )
            assert mock_create_engine.return_value == conn

    def test_get_sqlalchemy_engine_should_support_private_key_auth(self, unencrypted_temporary_private_key):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["password"] = ""
        connection_kwargs["extra"]["private_key_file"] = str(unencrypted_temporary_private_key)

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn = hook.get_sqlalchemy_engine()
            assert "private_key" in mock_create_engine.call_args.kwargs["connect_args"]
            assert mock_create_engine.return_value == conn

    @pytest.mark.usefixtures("connector_before_5")
    def test_get_sqlalchemy_engine_should_support_ocsp_fail_open(self):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["ocsp_fail_open"] = "False"

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn = hook.get_sqlalchemy_engine()
            mock_create_engine.assert_called_once_with(
                "snowflake://user:pw@airflow.af_region/db/public"
                "?application=AIRFLOW&authenticator=snowflake&role=af_role&warehouse=af_wh",
                connect_args={"ocsp_fail_open": False},
            )
            assert mock_create_engine.return_value == conn

    def test_hook_parameters_should_take_precedence(self):
        with mock.patch.dict(
            "os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**BASE_CONNECTION_KWARGS).get_uri()
        ):
            hook = SnowflakeHook(
                snowflake_conn_id="test_conn",
                account="TEST_ACCOUNT",
                warehouse="TEST_WAREHOUSE",
                database="TEST_DATABASE",
                region="TEST_REGION",
                role="TEST_ROLE",
                schema="TEST_SCHEMA",
                authenticator="TEST_AUTH",
                session_parameters={"AA": "AAA"},
            )
            assert hook._get_conn_params() == {
                "account": "TEST_ACCOUNT",
                "application": "AIRFLOW",
                "authenticator": "TEST_AUTH",
                "database": "TEST_DATABASE",
                "password": "pw",
                "region": "TEST_REGION",
                "role": "TEST_ROLE",
                "schema": "TEST_SCHEMA",
                "session_parameters": {"AA": "AAA"},
                "user": "user",
                "warehouse": "TEST_WAREHOUSE",
            }
            assert hook.get_uri() == (
                "snowflake://user:pw@TEST_ACCOUNT.TEST_REGION/TEST_DATABASE/TEST_SCHEMA"
                "?application=AIRFLOW&authenticator=TEST_AUTH&role=TEST_ROLE&warehouse=TEST_WAREHOUSE"
            )

    @pytest.mark.parametrize(
        ("sql", "expected_sql", "expected_query_ids"),
        [
            ("select * from table", ["select * from table"], ["uuid"]),
            (
                "select * from table;select * from table2",
                ["select * from table;", "select * from table2"],
                ["uuid1", "uuid2"],
            ),
            (["select * from table;"], ["select * from table;"], ["uuid1"]),
            (
                ["select * from table;", "select * from table2;"],
                ["select * from table;", "select * from table2;"],
                ["uuid1", "uuid2"],
            ),
        ],
    )
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_storing_query_ids_extra(self, mock_conn, sql, expected_sql, expected_query_ids):
        hook = SnowflakeHook()
        conn = mock_conn.return_value
        cur = _create_cursor(expected_query_ids)
        conn.cursor.return_value = cur
        mock_params = {"mock_param": "mock_param"}
        hook.run(sql, parameters=mock_params)

        cur.execute.assert_has_calls([mock.call(query, mock_params) for query in expected_sql])
        assert hook.query_ids == expected_query_ids
        cur.close.assert_called()

    @mock.patch(
        "airflow.providers.snowflake.hooks.snowflake.SnowflakeHook._has_autocommit_session_parameter",
        return_value=False,
        autospec=True,
    )
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_resets_descriptions_between_calls(self, mock_conn, mock_has_autocommit):
        hook = SnowflakeHook()
        conn = mock_conn.return_value
        cur = mock.create_autospec(SnowflakeCursor, instance=True, rowcount=0)
        conn.cursor.return_value = cur
        cur.fetchall.return_value = [(1,)]

        first_description = [("first_column", None, None, None, None, None, None)]
        second_description = [("second_column", None, None, None, None, None, None)]

        cur.description = first_description
        hook.run(["SELECT 1 AS first_column"], handler=fetch_all_handler)

        assert hook.descriptions == [first_description]

        cur.description = second_description
        hook.run(["SELECT 1 AS second_column"], handler=fetch_all_handler)

        assert hook.descriptions == [second_description]

    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook.get_first", autospec=True)
    def test_connection_success(self, mock_get_first):
        with mock.patch.dict(
            "os.environ", AIRFLOW_CONN_SNOWFLAKE_DEFAULT=Connection(**BASE_CONNECTION_KWARGS).get_uri()
        ):
            hook = SnowflakeHook()
            mock_get_first.return_value = [{"1": 1}]
            status, msg = hook.test_connection()
            assert status is True
            assert msg == "Connection successfully tested"
            mock_get_first.assert_called_once_with(mock.ANY, "select 1")

    @mock.patch(
        "airflow.providers.common.sql.hooks.sql.DbApiHook.get_first",
        side_effect=Exception("Connection Errors"),
        autospec=True,
    )
    def test_connection_failure(self, mock_get_first):
        with mock.patch.dict(
            "os.environ", AIRFLOW_CONN_SNOWFLAKE_DEFAULT=Connection(**BASE_CONNECTION_KWARGS).get_uri()
        ):
            hook = SnowflakeHook()
            status, msg = hook.test_connection()
            assert status is False
            assert msg == "Connection Errors"
            mock_get_first.assert_called_once_with(mock.ANY, "select 1")

    def test_empty_sql_parameter(self):
        hook = SnowflakeHook()

        for empty_statement in ([], "", "\n"):
            with pytest.raises(ValueError, match="List of SQL statements is empty"):
                hook.run(sql=empty_statement)

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_multi_statement_with_split_statements_false(self, mock_conn):
        """When split_statements=False, cursor.execute() receives num_statements=0."""
        hook = SnowflakeHook()
        conn = mock_conn.return_value
        cur = _create_cursor(["multi_query_id"])
        conn.cursor.return_value = cur

        sql = "BEGIN; CREATE TABLE t(id INT); INSERT INTO t VALUES(1); COMMIT;"
        hook.run(sql, split_statements=False)

        # Entire SQL block sent as one execute with num_statements=0
        cur.execute.assert_called_once_with(
            "BEGIN; CREATE TABLE t(id INT); INSERT INTO t VALUES(1); COMMIT",
            num_statements=0,
        )
        assert hook.query_ids == ["multi_query_id"]

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_split_statements_true_does_not_pass_num_statements(self, mock_conn):
        """When split_statements=True, cursor.execute() does not receive num_statements."""
        hook = SnowflakeHook()
        conn = mock_conn.return_value
        cur = _create_cursor(["id1", "id2"])
        conn.cursor.return_value = cur

        hook.run("SELECT 1; SELECT 2", split_statements=True)

        assert cur.execute.call_count == 2
        for call in cur.execute.call_args_list:
            assert "num_statements" not in call.kwargs

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_sql_list_does_not_pass_num_statements(self, mock_conn):
        """When sql is a list, cursor.execute() does not receive num_statements."""
        hook = SnowflakeHook()
        conn = mock_conn.return_value
        cur = _create_cursor(["id1", "id2"])
        conn.cursor.return_value = cur

        hook.run(["SELECT 1;", "SELECT 2;"])

        assert cur.execute.call_count == 2
        for call in cur.execute.call_args_list:
            assert "num_statements" not in call.kwargs

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_respects_autocommit_session_parameter(self, mock_conn):
        """When session_parameters has AUTOCOMMIT, set_autocommit is skipped and no commit."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["session_parameters"] = {"AUTOCOMMIT": True}
        with mock.patch.dict(
            "os.environ",
            AIRFLOW_CONN_SNOWFLAKE_DEFAULT=Connection(**connection_kwargs).get_uri(),
        ):
            hook = SnowflakeHook()
            conn = mock_conn.return_value
            cur = _create_cursor(["qid"])
            conn.cursor.return_value = cur

            hook.run("SELECT 1", autocommit=False)

            # set_autocommit should NOT have been called
            conn.autocommit.assert_not_called()
            # No manual commit since AUTOCOMMIT session param is in effect
            conn.commit.assert_not_called()

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_respects_autocommit_session_parameter_case_insensitive(self, mock_conn):
        """AUTOCOMMIT check is case-insensitive (Snowflake params are case-insensitive)."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["session_parameters"] = {"autocommit": True}
        with mock.patch.dict(
            "os.environ",
            AIRFLOW_CONN_SNOWFLAKE_DEFAULT=Connection(**connection_kwargs).get_uri(),
        ):
            hook = SnowflakeHook()
            conn = mock_conn.return_value
            cur = _create_cursor(["qid"])
            conn.cursor.return_value = cur

            hook.run("SELECT 1", autocommit=False)

            conn.autocommit.assert_not_called()
            conn.commit.assert_not_called()

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_respects_autocommit_from_hook_session_parameters(self, mock_conn):
        """AUTOCOMMIT from hook constructor session_parameters is respected."""
        hook = SnowflakeHook(session_parameters={"AUTOCOMMIT": True})
        conn = mock_conn.return_value
        cur = _create_cursor(["qid"])
        conn.cursor.return_value = cur

        hook.run("SELECT 1", autocommit=False)

        conn.autocommit.assert_not_called()
        conn.commit.assert_not_called()

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_explicit_autocommit_true_overrides_session_parameter(self, mock_conn):
        """When autocommit=True is explicit, it overrides session_parameters."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["session_parameters"] = {"AUTOCOMMIT": False}
        with mock.patch.dict(
            "os.environ",
            AIRFLOW_CONN_SNOWFLAKE_DEFAULT=Connection(**connection_kwargs).get_uri(),
        ):
            hook = SnowflakeHook()
            conn = mock_conn.return_value
            cur = _create_cursor(["qid"])
            conn.cursor.return_value = cur

            hook.run("SELECT 1", autocommit=True)

            conn.autocommit.assert_called_once_with(True)

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", autospec=True)
    def test_run_default_autocommit_without_session_parameter(self, mock_conn):
        """Without AUTOCOMMIT in session_parameters, default (False) is applied."""
        hook = SnowflakeHook()
        conn = mock_conn.return_value
        cur = _create_cursor(["qid"])
        conn.cursor.return_value = cur

        hook.run("SELECT 1")

        conn.autocommit.assert_called_once_with(False)

    @pytest.mark.parametrize(
        ("hook_kwargs", "extra"),
        [
            pytest.param({"session_parameters": {"QUERY_TAG": "airflow"}}, {}, id="hook"),
            pytest.param({}, {"session_parameters": {"QUERY_TAG": "airflow"}}, id="connection"),
        ],
    )
    @_patch_connect()
    def test_run_keeps_transaction_when_connect_merges_session_parameters(
        self, mock_connect, hook_kwargs, extra
    ):
        """The connector merges the server's AUTOCOMMIT into the session_parameters dict it receives."""
        conn = mock.MagicMock(spec=SnowflakeConnection)
        cur = _create_cursor(["qid1", "qid2"])
        conn.cursor.return_value = cur

        def connect(**kwargs):
            kwargs["session_parameters"].update({"AUTOCOMMIT": True})
            return conn

        mock_connect.side_effect = connect
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"].update(extra)
        with mock.patch.dict(
            "os.environ",
            AIRFLOW_CONN_SNOWFLAKE_DEFAULT=Connection(**connection_kwargs).get_uri(),
        ):
            hook = SnowflakeHook(**hook_kwargs)
            hook.run("DELETE FROM t; INSERT INTO t VALUES (1);", autocommit=False)

        conn.autocommit.assert_called_once_with(False)
        conn.commit.assert_called_once_with()

    def test_get_openlineage_default_schema_with_no_schema_set(self):
        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "schema": "PUBLIC",
        }
        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            assert hook.get_openlineage_default_schema() == "PUBLIC"

    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook.get_first", autospec=True)
    def test_get_openlineage_default_schema_with_schema_set(self, mock_get_first):
        with mock.patch.dict(
            "os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**BASE_CONNECTION_KWARGS).get_uri()
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            assert hook.get_openlineage_default_schema() == BASE_CONNECTION_KWARGS["schema"]
            mock_get_first.assert_not_called()

            hook_with_schema_param = SnowflakeHook(snowflake_conn_id="test_conn", schema="my_schema")
            assert hook_with_schema_param.get_openlineage_default_schema() == "my_schema"
            mock_get_first.assert_not_called()

    @mock.patch(
        "airflow.providers.snowflake.utils.openlineage.emit_openlineage_events_for_snowflake_queries",
        autospec=True,
    )
    def test_get_openlineage_database_specific_lineage_with_no_query_ids(self, mock_emit):
        hook = SnowflakeHook(snowflake_conn_id="test_conn")
        assert hook.query_ids == []

        result = hook.get_openlineage_database_specific_lineage(None)
        mock_emit.assert_not_called()
        assert result is None

    @mock.patch(
        "airflow.providers.snowflake.utils.openlineage.emit_openlineage_events_for_snowflake_queries",
        autospec=True,
    )
    def test_get_openlineage_database_specific_lineage_with_single_query_id(self, mock_emit):
        from airflow.providers.common.compat.openlineage.facet import ExternalQueryRunFacet
        from airflow.providers.openlineage.extractors import OperatorLineage
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        hook = SnowflakeHook(snowflake_conn_id="test_conn")
        hook.query_ids = ["query1"]
        hook.get_connection = mock.create_autospec(hook.get_connection)
        hook.get_openlineage_database_info = lambda connection: DatabaseInfo(
            scheme="scheme", authority="auth", database="mydb"
        )
        hook.get_openlineage_default_schema = lambda: "myschema"

        ti = mock.sentinel.task_instance

        result = hook.get_openlineage_database_specific_lineage(ti)
        mock_emit.assert_called_once_with(
            **{
                "hook": hook,
                "query_ids": ["query1"],
                "query_source_namespace": "scheme://auth",
                "task_instance": ti,
                "query_for_extra_metadata": True,
                "default_database": "mydb",
                "default_schema": "myschema",
            }
        )
        assert result == OperatorLineage(
            run_facets={
                "externalQuery": ExternalQueryRunFacet(externalQueryId="query1", source="scheme://auth")
            }
        )

    @mock.patch(
        "airflow.providers.snowflake.utils.openlineage.emit_openlineage_events_for_snowflake_queries",
        autospec=True,
    )
    def test_get_openlineage_database_specific_lineage_with_multiple_query_ids(self, mock_emit):
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        hook = SnowflakeHook(snowflake_conn_id="test_conn")
        hook.query_ids = ["query1", "query2"]
        hook.get_connection = mock.create_autospec(hook.get_connection)
        hook.get_openlineage_database_info = lambda connection: DatabaseInfo(
            scheme="scheme", authority="auth", database="mydb"
        )
        hook.get_openlineage_default_schema = lambda: "myschema"

        ti = mock.sentinel.task_instance

        result = hook.get_openlineage_database_specific_lineage(ti)
        mock_emit.assert_called_once_with(
            **{
                "hook": hook,
                "query_ids": ["query1", "query2"],
                "query_source_namespace": "scheme://auth",
                "task_instance": ti,
                "query_for_extra_metadata": True,
                "default_database": "mydb",
                "default_schema": "myschema",
            }
        )
        assert result is None

    @mock.patch("importlib.metadata.version", return_value="1.99.0", autospec=True)
    def test_get_openlineage_database_specific_lineage_with_old_openlineage_provider(self, mock_version):
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        hook = SnowflakeHook(snowflake_conn_id="test_conn")
        hook.query_ids = ["query1", "query2"]
        hook.get_connection = mock.create_autospec(hook.get_connection)
        hook.get_openlineage_database_info = lambda connection: DatabaseInfo(
            scheme="scheme", authority="auth"
        )
        hook.get_openlineage_default_schema = lambda: "myschema"

        expected_err = (
            "OpenLineage provider version `1.99.0` is lower than required `2.16.0`, "
            "skipping function `emit_openlineage_events_for_snowflake_queries` execution"
        )
        with pytest.raises(AirflowOptionalProviderFeatureException, match=expected_err):
            hook.get_openlineage_database_specific_lineage(mock.sentinel.task_instance)

    @pytest.mark.skipif(sys.version_info >= (3, 12), reason="Snowpark Python doesn't support Python 3.12 yet")
    @pytest.mark.usefixtures("connector_5")
    @mock.patch("snowflake.snowpark.Session.builder", autospec=True)
    def test_get_snowpark_session(self, mock_session_builder):
        from snowflake.snowpark import Session

        from airflow import __version__ as airflow_version
        from airflow.providers.snowflake import __version__ as provider_version

        mock_session = mock.MagicMock(spec=Session)
        mock_session_builder.configs.return_value.create.return_value = mock_session

        with mock.patch.dict(
            "os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**BASE_CONNECTION_KWARGS).get_uri()
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            session = hook.get_snowpark_session()
            assert session == mock_session

            mock_session_builder.configs.assert_called_once_with(
                {
                    "account": "airflow",
                    "application": "AIRFLOW",
                    "authenticator": "snowflake",
                    "database": "db",
                    "enable_server_session_keep_alive_auto_detection": True,
                    "host": "airflow.af_region.snowflakecomputing.com",
                    "password": "pw",
                    "role": "af_role",
                    "schema": "public",
                    "session_parameters": None,
                    "user": "user",
                    "warehouse": "af_wh",
                }
            )

            # Verify that update_query_tag was called with the expected tag dictionary
            mock_session.update_query_tag.assert_called_once_with(
                {
                    "airflow_version": airflow_version,
                    "airflow_provider_version": provider_version,
                }
            )

    @pytest.mark.parametrize(
        ("grant_type", "expected", "match"),
        [
            ("refresh_token", "refresh_token", None),
            ("client_credentials", "client_credentials", None),
            ("invalid_grant", ValueError, r"Unsupported grant_type"),
            (None, ValueError, r"Grant type must be provided"),
        ],
    )
    def test_validate_grant_type(self, grant_type, expected, match):
        hook = SnowflakeHook(snowflake_conn_id="test")

        if expected is ValueError:
            with pytest.raises(ValueError, match=match):
                hook._oauth.validate_grant_type(grant_type)
        else:
            assert hook._oauth.validate_grant_type(grant_type) == expected

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.HTTPBasicAuth", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_get_oauth_token(self, requests_post, mock_auth):
        """Test get_oauth_token method makes the right http request"""
        basic_auth = {"Authorization": "Basic usernamepassword"}
        requests_post.return_value.status_code = 200
        mock_auth.return_value = basic_auth
        hook = SnowflakeHook(snowflake_conn_id="mock_conn_id")
        hook.get_oauth_token(conn_config=CONN_PARAMS_OAUTH)
        requests_post.assert_called_once_with(
            f"https://{CONN_PARAMS_OAUTH['account']}.snowflakecomputing.com/oauth/token-request",
            data={
                "grant_type": "refresh_token",
                "refresh_token": CONN_PARAMS_OAUTH["refresh_token"],
                "redirect_uri": "https://localhost.com",
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            auth=basic_auth,
            timeout=30,
        )

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.HTTPBasicAuth", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_get_oauth_token_with_token_endpoint(self, requests_post, mock_auth):
        """Test get_oauth_token method makes the right http request"""
        basic_auth = {"Authorization": "Basic usernamepassword"}
        token_endpoint = "https://example.com/oauth/token"
        requests_post.return_value.status_code = 200
        mock_auth.return_value = basic_auth

        hook = SnowflakeHook(snowflake_conn_id="mock_conn_id")
        hook.get_oauth_token(conn_config=CONN_PARAMS_OAUTH, token_endpoint=token_endpoint)

        requests_post.assert_called_once_with(
            token_endpoint,
            data={
                "grant_type": "refresh_token",
                "refresh_token": CONN_PARAMS_OAUTH["refresh_token"],
                "redirect_uri": "https://localhost.com",
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            auth=basic_auth,
            timeout=30,
        )

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.timezone.utcnow", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_get_oauth_token_retries_and_succeeds(self, requests_post, mock_timezone_utcnow):

        # Freeze time to prevent access token expiration.
        t0 = datetime(2025, 1, 1, 12, 0, tzinfo=timezone.utc)
        mock_timezone_utcnow.side_effect = [t0, t0]

        requests_post.side_effect = [
            ConnectionError("temporary network error"),
            _create_response({"access_token": "retry_token", "expires_in": 600}),
        ]

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "refresh_token",
                "refresh_token": "secret_token",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            token = hook.get_oauth_token()

        # Should retry.
        assert token == "retry_token"
        assert requests_post.call_count == 2

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.requests.post", autospec=True)
    def test_get_oauth_token_does_not_retry_on_client_error(self, requests_post):

        response = mock.MagicMock(spec=requests.Response, status_code=401)
        http_error = HTTPError(response=response)

        mock_response = mock.MagicMock(spec=requests.Response)
        mock_response.raise_for_status.side_effect = http_error

        requests_post.return_value = mock_response

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "refresh_token",
                "refresh_token": "secret_token",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")

            with pytest.raises(HTTPError):
                hook.get_oauth_token()

        # Should not retry.
        assert requests_post.call_count == 1

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.requests.post", autospec=True)
    def test_get_oauth_token_fails_after_max_retries(self, requests_post):

        # Always fail with retryable error.
        requests_post.side_effect = ConnectionError("persistent network failure")

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "refresh_token",
                "refresh_token": "secret_token",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")

            with pytest.raises(ConnectionError):
                hook.get_oauth_token()

        # Stop after the third attempt.
        assert requests_post.call_count == 3

    def test_get_azure_oauth_token(self, mocker):
        """Test get_azure_oauth_token method gets token from provided connection id"""
        azure_conn_id = "azure_test_conn"
        mock_azure_token = "azure_test_token"

        mock_connection_class = mocker.patch(
            "airflow.providers.snowflake.hooks.snowflake.Connection", spec=["get"]
        )
        mock_azure_base_hook = mock_connection_class.get.return_value.get_hook.return_value
        mock_azure_base_hook.get_token.return_value.token = mock_azure_token

        hook = SnowflakeHook(snowflake_conn_id="mock_conn_id")
        token = hook.get_azure_oauth_token(azure_conn_id)

        # Check AzureBaseHook initialization and get_token call args
        mock_connection_class.get.assert_called_once_with(azure_conn_id)
        mock_azure_base_hook.get_token.assert_called_once_with(SnowflakeHook.default_azure_oauth_scope)
        assert token == mock_azure_token

    def test_get_azure_oauth_token_expect_failure_on_older_azure_provider_package(self, mocker):
        class MockAzureBaseHookOldVersion:
            """Simulate an old version of AzureBaseHook where sdk_client is required."""

            def __init__(self, sdk_client, conn_id="azure_default"):
                pass

        azure_conn_id = "azure_test_conn"
        mock_connection_class = mocker.patch(
            "airflow.providers.snowflake.hooks.snowflake.Connection", spec=["get"]
        )
        mock_connection_class.get.return_value.get_hook = MockAzureBaseHookOldVersion

        hook = SnowflakeHook(snowflake_conn_id="mock_conn_id")
        with pytest.raises(
            AirflowOptionalProviderFeatureException,
            match=(
                "Getting azure token is not supported.*"
                "Please upgrade apache-airflow-providers-microsoft-azure>="
            ),
        ):
            hook.get_azure_oauth_token(azure_conn_id)

        # Check AzureBaseHook initialization
        mock_connection_class.get.assert_called_once_with(azure_conn_id)

    @mock.patch("requests.post", autospec=True)
    def test_get_oauth_token_with_scope(self, mock_requests_post):
        """
        Verify that `get_oauth_token` returns an access token and includes the
        provided scope in the outgoing OAuth request payload.
        """

        mock_requests_post.return_value = _create_response({"access_token": "dummy_token", "expires_in": 600})

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "client_credentials",
                "scope": "default",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            token = hook.get_oauth_token(grant_type="client_credentials")

        assert token == "dummy_token"

        called_data = mock_requests_post.call_args.kwargs["data"]

        assert called_data["scope"] == "default"
        assert called_data["grant_type"] == "client_credentials"

    @mock.patch("requests.post", autospec=True)
    def test_get_oauth_token_with_password_grant_type(self, mock_requests_post):
        """
        Verify that `get_oauth_token` returns an access token and includes the
        provided required parameters for password type of grant in the outgoing OAuth request payload.
        """

        mock_requests_post.return_value = _create_response({"access_token": "dummy_token", "expires_in": 600})

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "password",
                "token_endpoint": "https://localhost",
                "oauth_username": "user1",
                "oauth_password": "password1",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            token = hook.get_oauth_token(grant_type="password")

        assert token == "dummy_token"

        called_data = mock_requests_post.call_args.kwargs["data"]

        assert called_data["grant_type"] == "password"
        assert called_data["username"] == "user1"
        assert called_data["password"] == "password1"

    @mock.patch("requests.post", autospec=True)
    def test_get_conn_params_removes_oauth_credentials_for_password_grant(self, mock_requests_post):
        """
        Verify that `_get_conn_params` strips oauth_username and oauth_password
        after obtaining the OAuth token (they must not leak into the connector params).
        """
        mock_requests_post.return_value = _create_response({"access_token": "dummy_token", "expires_in": 600})

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "password",
                "token_endpoint": "https://localhost",
                "oauth_username": "user1",
                "oauth_password": "password1",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

        assert "oauth_username" not in conn_params
        assert "oauth_password" not in conn_params
        assert conn_params.get("token") == "dummy_token"

    @pytest.mark.parametrize(
        ("missing_extra", "expected_message"),
        [
            (
                "oauth_password",
                "Resource owner user password must be provided for password grant type",
            ),
            (
                "oauth_username",
                "Resource owner user name must be provided for password grant type",
            ),
            (
                "token_endpoint",
                "Token endpoint must be provided for password grant type",
            ),
        ],
    )
    def test_get_conn_params_should_fail_on_missing_oauth_credential__or_endpoint_for_password_grant(
        self, missing_extra, expected_message
    ):
        extra = {
            "database": "db",
            "account": "airflow",
            "warehouse": "af_wh",
            "region": "af_region",
            "role": "af_role",
            "authenticator": "oauth",
            "grant_type": "password",
            "token_endpoint": "https://localhost",
            "oauth_username": "test1",
            "oauth_password": "pass1",
        }
        extra.pop(missing_extra)

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "password": None,
            "extra": extra,
        }

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            pytest.raises(ValueError, match=expected_message),
        ):
            SnowflakeHook(snowflake_conn_id="test_conn").get_conn()

    @mock.patch("requests.post", autospec=True)
    def test_get_oauth_token_without_scope(self, mock_requests_post):
        """
        Verify that `get_oauth_token` returns an access token`
        when no scope is defined in the connection extras.
        """
        mock_requests_post.return_value = _create_response({"access_token": "dummy_token", "expires_in": 600})

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {"account": "airflow", "authenticator": "oauth", "grant_type": "client_credentials"},
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            token = hook.get_oauth_token(grant_type="client_credentials")

        assert token == "dummy_token"

        called_data = mock_requests_post.call_args.kwargs["data"]

        assert "scope" not in called_data
        assert called_data["grant_type"] == "client_credentials"

    @mock.patch("requests.post", autospec=True)
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.timezone.utcnow", autospec=True)
    def test_oauth_token_refresh_after_expiry(self, mock_timezone_utcnow, mock_requests_post):
        """
        Ensure OAuth tokens are refreshed after expiry for a reused SnowflakeHook,
        without mutating static connection parameters.
        """

        t0 = datetime(2025, 1, 1, 12, 0, tzinfo=timezone.utc)

        # get_valid_oauth_token from _SnowflakeOAuthManager calls utcnow twice per refresh:
        #   1) validity check
        #   2) issued_at
        mock_timezone_utcnow.side_effect = [
            t0,
            t0,
            t0 + timedelta(minutes=11),
            t0 + timedelta(minutes=11),
        ]

        mock_requests_post.side_effect = [
            _create_response({"access_token": "token1", "expires_in": 600}),
            _create_response({"access_token": "token2", "expires_in": 600}),
        ]

        connection_kwargs = {
            **BASE_CONNECTION_KWARGS,
            "login": "client_id",
            "password": "client_secret",
            "extra": {
                "account": "airflow",
                "authenticator": "oauth",
                "grant_type": "refresh_token",
                "refresh_token": "secret_token",
            },
        }

        with mock.patch.dict(
            "os.environ",
            {"AIRFLOW_CONN_TEST_CONN": Connection(**connection_kwargs).get_uri()},
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            # First resolution (initial token)
            conn_params_1 = hook._get_conn_params()

            # Second resolution (after token expiry)
            conn_params_2 = hook._get_conn_params()

        # Token must be refreshed
        assert conn_params_1["token"] == "token1"
        assert conn_params_2["token"] == "token2"

        # Static params must not change
        assert {k: v for k, v in conn_params_1.items() if k != "token"} == {
            k: v for k, v in conn_params_2.items() if k != "token"
        }

        # Ensure refresh actually happened
        assert mock_requests_post.call_count == 2

    def test_get_conn_params_with_proxy_host_only(self):
        """Test proxy configuration with only host specified."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["proxy_host"] = "proxy.example.com"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

            assert conn_params["proxy_host"] == "proxy.example.com"
            assert "proxy_port" not in conn_params
            assert "proxy_user" not in conn_params
            assert "proxy_password" not in conn_params

    def test_get_conn_params_with_proxy_host_and_port(self):
        """Test proxy configuration with host and port."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["proxy_host"] = "proxy.example.com"
        connection_kwargs["extra"]["proxy_port"] = "8080"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

            assert conn_params["proxy_host"] == "proxy.example.com"
            assert conn_params["proxy_port"] == 8080
            assert "proxy_user" not in conn_params
            assert "proxy_password" not in conn_params

    def test_get_conn_params_with_proxy_port_as_int(self):
        """Test proxy configuration with port as integer."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["proxy_host"] = "proxy.example.com"
        connection_kwargs["extra"]["proxy_port"] = 8080  # Integer instead of string

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

            assert conn_params["proxy_host"] == "proxy.example.com"
            assert conn_params["proxy_port"] == 8080
            assert isinstance(conn_params["proxy_port"], int)

    def test_get_conn_params_with_proxy_full_config(self):
        """Test proxy configuration with all parameters."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["proxy_host"] = "proxy.example.com"
        connection_kwargs["extra"]["proxy_port"] = "8080"
        connection_kwargs["extra"]["proxy_user"] = "proxy_username"
        connection_kwargs["extra"]["proxy_password"] = "proxy_password"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

            assert conn_params["proxy_host"] == "proxy.example.com"
            assert conn_params["proxy_port"] == 8080
            assert conn_params["proxy_user"] == "proxy_username"
            assert conn_params["proxy_password"] == "proxy_password"

    def test_get_conn_params_with_proxy_backcompat_prefix(self):
        """Test proxy configuration with backcompat prefix."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["extra__snowflake__proxy_host"] = "proxy.example.com"
        connection_kwargs["extra"]["extra__snowflake__proxy_port"] = "8080"
        connection_kwargs["extra"]["extra__snowflake__proxy_user"] = "proxy_username"
        connection_kwargs["extra"]["extra__snowflake__proxy_password"] = "proxy_password"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            conn_params = hook._get_conn_params()

            assert conn_params["proxy_host"] == "proxy.example.com"
            assert conn_params["proxy_port"] == 8080
            assert conn_params["proxy_user"] == "proxy_username"
            assert conn_params["proxy_password"] == "proxy_password"

    def test_get_conn_with_proxy_should_call_connect(self):
        """Test that proxy parameters are passed to connector.connect()."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["proxy_host"] = "proxy.example.com"
        connection_kwargs["extra"]["proxy_port"] = "8080"
        connection_kwargs["extra"]["proxy_user"] = "proxy_user"
        connection_kwargs["extra"]["proxy_password"] = "proxy_pass"

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            _patch_connect() as mock_connect,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            hook.get_conn()

            call_args = mock_connect.call_args[1]
            assert call_args["proxy_host"] == "proxy.example.com"
            assert call_args["proxy_port"] == 8080
            assert call_args["proxy_user"] == "proxy_user"
            assert call_args["proxy_password"] == "proxy_pass"

    def test_sqlalchemy_uri_excludes_proxy_params(self):
        """Test that proxy parameters are excluded from SQLAlchemy URI."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["proxy_host"] = "proxy.example.com"
        connection_kwargs["extra"]["proxy_port"] = "8080"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            uri = hook.get_uri()

            # Proxy parameters should NOT appear in the URI
            assert "proxy_host" not in uri
            assert "proxy_port" not in uri
            assert "proxy.example.com" not in uri
            assert "8080" not in uri

    def test_get_sqlalchemy_engine_with_proxy(self):
        """Test get_sqlalchemy_engine does not include proxy params in URI but passes to connect_args if needed."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["proxy_host"] = "proxy.example.com"
        connection_kwargs["extra"]["proxy_port"] = "8080"

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch(
                "airflow.providers.snowflake.hooks.snowflake.create_engine", autospec=True
            ) as mock_create_engine,
        ):
            hook = SnowflakeHook(snowflake_conn_id="test_conn")
            hook.get_sqlalchemy_engine()

            # Check that the URI doesn't contain proxy params
            called_uri = mock_create_engine.call_args[0][0]
            assert "proxy_host" not in str(called_uri)

    def test_get_connection_form_widgets_proxy_port_is_optional(self):
        """Proxy Port is an IntegerField and must remain optional.

        Regression test for the Snowflake connection form silently rejecting
        save when `Proxy Port` is left blank. `IntegerField` fails WTForms
        validation on empty input by default, so `Optional()` is required to
        preserve the documented optional semantics.
        """
        pytest.importorskip("flask_appbuilder")
        pytest.importorskip("flask_babel")
        Form = pytest.importorskip("wtforms").Form
        Optional = pytest.importorskip("wtforms.validators").Optional
        MultiDict = pytest.importorskip("werkzeug.datastructures").MultiDict

        widgets = SnowflakeHook.get_connection_form_widgets()
        assert "proxy_port" in widgets

        proxy_port_field = widgets["proxy_port"]
        assert any(isinstance(v, Optional) for v in proxy_port_field.kwargs.get("validators", []))

        form_cls = type("_SnowflakeConnForm", (Form,), dict(widgets))

        empty_form = form_cls(MultiDict([("proxy_port", "")]))
        assert empty_form.validate() is True, empty_form.errors
        assert empty_form.proxy_port.data is None

        populated_form = form_cls(MultiDict([("proxy_port", "8080")]))
        assert populated_form.validate() is True, populated_form.errors
        assert populated_form.proxy_port.data == 8080

        invalid_form = form_cls(MultiDict([("proxy_port", "not-an-int")]))
        assert invalid_form.validate() is False
        assert "proxy_port" in invalid_form.errors

    @pytest.mark.parametrize("provider", ["AWS", "AZURE", "GCP", "OIDC"])
    def test_get_conn_params_forwards_workload_identity_provider(self, provider):
        """When authenticator is workload_identity, workload_identity_provider must reach the connector.

        The connector raises ``251017: workload_identity_provider must be set ...`` if the param is
        dropped, so the hook has to forward it for keyless Workload Identity Federation to work.
        """
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "workload_identity"
        connection_kwargs["extra"]["workload_identity_provider"] = provider

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert conn_params["authenticator"] == "workload_identity"
        assert conn_params["workload_identity_provider"] == provider

    def test_get_conn_params_omits_workload_identity_provider_when_unset(self):
        """workload_identity_provider must not appear in conn params unless configured."""
        with mock.patch.dict(
            "os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**BASE_CONNECTION_KWARGS).get_uri()
        ):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert "workload_identity_provider" not in conn_params

    def test_get_conn_params_workload_identity_provider_backcompat_prefix(self):
        """The backcompat ``extra__snowflake__`` prefix is honored for workload_identity_provider."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "workload_identity"
        connection_kwargs["extra"]["extra__snowflake__workload_identity_provider"] = "GCP"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert conn_params["workload_identity_provider"] == "GCP"

    def test_get_conn_passes_workload_identity_provider_to_connect(self):
        """The forwarded param has to land in the actual ``snowflake.connector.connect()`` call."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "workload_identity"
        connection_kwargs["extra"]["workload_identity_provider"] = "GCP"

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            _patch_connect() as mock_connect,
        ):
            SnowflakeHook(snowflake_conn_id="test_conn").get_conn()

        call_kwargs = mock_connect.call_args[1]
        assert call_kwargs["authenticator"] == "workload_identity"
        assert call_kwargs["workload_identity_provider"] == "GCP"

    def test_get_connection_form_widgets_exposes_workload_identity_provider(self):
        """The connection form must expose a workload_identity_provider field so users can set it in the UI."""
        pytest.importorskip("flask_appbuilder")
        pytest.importorskip("flask_babel")

        widgets = SnowflakeHook.get_connection_form_widgets()

        assert "workload_identity_provider" in widgets

    def test_connection_form_exposes_workload_identity_impersonation_path(self):
        pytest.importorskip("flask_appbuilder")
        pytest.importorskip("flask_babel")

        assert "workload_identity_impersonation_path" in SnowflakeHook.get_connection_form_widgets()
        assert (
            "workload_identity_impersonation_path" in SnowflakeHook.get_ui_field_behaviour()["placeholders"]
        )

    @pytest.mark.parametrize(
        ("extra", "expected"),
        [
            pytest.param({"authenticator": ""}, "snowflake", id="blank-form-field-uses-default"),
            pytest.param(
                {"extra__snowflake__authenticator": "programmatic_access_token"},
                "programmatic_access_token",
                id="backcompat-prefix",
            ),
            pytest.param({"authenticator": "OAUTH"}, "oauth", id="oauth-uppercase"),
            pytest.param(
                {"authenticator": " Programmatic_Access_Token "},
                "programmatic_access_token",
                id="pat-mixed-case-whitespace",
            ),
            pytest.param({"authenticator": "WORKLOAD_IDENTITY"}, "workload_identity", id="wif-uppercase"),
            pytest.param({"authenticator": "   "}, "snowflake", id="whitespace-uses-default"),
        ],
    )
    def test_get_conn_params_authenticator_from_extra(self, extra, expected):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"].update(extra)

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_static_conn_params

        assert conn_params["authenticator"] == expected

    @pytest.mark.parametrize(
        ("argument", "extra", "expected"),
        [
            pytest.param("OAUTH", {}, "oauth", id="oauth-uppercase"),
            pytest.param(
                " Programmatic_Access_Token ", {}, "programmatic_access_token", id="pat-mixed-case-whitespace"
            ),
            pytest.param(
                "WORKLOAD_IDENTITY",
                {"authenticator": "OAuth"},
                "workload_identity",
                id="overrides-extra-with-different-casing",
            ),
        ],
    )
    def test_get_conn_params_authenticator_from_argument(self, argument, extra, expected):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"].update(extra)

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(
                snowflake_conn_id="test_conn", authenticator=argument
            )._get_static_conn_params

        assert conn_params["authenticator"] == expected

    @pytest.mark.parametrize(
        ("field", "value"),
        [("token", "an-oidc-jwt"), ("token_file_path", "/var/run/secrets/oidc/token")],
    )
    def test_get_conn_params_forwards_oidc_token(self, field, value):
        """OIDC WIF needs a caller-supplied token; the connector raises if it is missing.

        Unlike AWS/AZURE/GCP (which fetch the token from cloud metadata), OIDC requires
        ``token`` or ``token_file_path`` to be forwarded.
        """
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "workload_identity"
        connection_kwargs["extra"]["workload_identity_provider"] = "OIDC"
        connection_kwargs["extra"][field] = value

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert conn_params["workload_identity_provider"] == "OIDC"
        assert conn_params[field] == value

    def test_get_conn_params_omits_oidc_token_when_unset(self):
        """token/token_file_path must not appear unless explicitly configured."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "workload_identity"
        connection_kwargs["extra"]["workload_identity_provider"] = "GCP"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert "token" not in conn_params
        assert "token_file_path" not in conn_params

    @pytest.mark.parametrize(
        "impersonation_path",
        [IMPERSONATION_PATH, ", ".join(IMPERSONATION_PATH)],
        ids=["list", "comma-separated"],
    )
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.version", return_value="4.0.0")
    def test_get_conn_params_forwards_workload_identity_impersonation_path(self, _, impersonation_path):
        """A list or a comma-separated string reaches the connector as a list, in order."""
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "WORKLOAD_IDENTITY"
        connection_kwargs["extra"]["workload_identity_provider"] = "AWS"
        connection_kwargs["extra"]["workload_identity_impersonation_path"] = impersonation_path

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert conn_params["workload_identity_impersonation_path"] == IMPERSONATION_PATH

    @pytest.mark.parametrize("impersonation_path", [None, "", " , ", []])
    def test_get_conn_params_omits_workload_identity_impersonation_path_when_empty(self, impersonation_path):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "WORKLOAD_IDENTITY"
        connection_kwargs["extra"]["workload_identity_provider"] = "AWS"
        connection_kwargs["extra"]["workload_identity_impersonation_path"] = impersonation_path

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert "workload_identity_impersonation_path" not in conn_params

    @pytest.mark.parametrize(
        ("impersonation_path", "connector_version", "error"),
        [
            ({"role": "a"}, "4.0.0", ValueError),
            (IMPERSONATION_PATH, "3.17.0", AirflowOptionalProviderFeatureException),
        ],
        ids=["not-a-list", "connector-too-old"],
    )
    def test_get_conn_params_rejects_workload_identity_impersonation_path(
        self, impersonation_path, connector_version, error
    ):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "WORKLOAD_IDENTITY"
        connection_kwargs["extra"]["workload_identity_provider"] = "AWS"
        connection_kwargs["extra"]["workload_identity_impersonation_path"] = impersonation_path

        with (
            mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()),
            mock.patch("airflow.providers.snowflake.hooks.snowflake.version", return_value=connector_version),
            pytest.raises(error, match="workload_identity_impersonation_path"),
        ):
            SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.version", return_value="4.0.0")
    @mock.patch("airflow.providers.snowflake.hooks.snowflake.create_engine")
    def test_get_sqlalchemy_engine_passes_workload_identity_impersonation_path_as_connect_arg(
        self, mock_create_engine, _
    ):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["extra"]["authenticator"] = "WORKLOAD_IDENTITY"
        connection_kwargs["extra"]["workload_identity_provider"] = "AWS"
        connection_kwargs["extra"]["workload_identity_impersonation_path"] = IMPERSONATION_PATH

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            SnowflakeHook(snowflake_conn_id="test_conn").get_sqlalchemy_engine()

        uri, kwargs = mock_create_engine.call_args
        assert "workload_identity_impersonation_path" not in uri[0]
        assert kwargs["connect_args"]["workload_identity_impersonation_path"] == IMPERSONATION_PATH

    def test_get_conn_params_pat_authenticator_passes_password_as_token(self):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["password"] = "pat-value"
        connection_kwargs["extra"]["authenticator"] = "programmatic_access_token"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert conn_params["token"] == "pat-value"
        assert conn_params["password"] == "pat-value"

    def test_get_conn_params_default_authenticator_omits_token(self):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert conn_params["password"] == "pw"
        assert "token" not in conn_params

    def test_get_conn_params_pat_authenticator_without_password_omits_token(self):
        connection_kwargs = deepcopy(BASE_CONNECTION_KWARGS)
        connection_kwargs["password"] = ""
        connection_kwargs["extra"]["authenticator"] = "programmatic_access_token"

        with mock.patch.dict("os.environ", AIRFLOW_CONN_TEST_CONN=Connection(**connection_kwargs).get_uri()):
            conn_params = SnowflakeHook(snowflake_conn_id="test_conn")._get_conn_params()

        assert "token" not in conn_params


class TestAccountIdentifierValidation:
    """``account`` and ``region`` are interpolated into the Snowflake REST URLs.

    Both are therefore restricted to the characters a Snowflake account or region
    identifier is actually made of, so neither can carry URL-significant punctuation
    into the address the request is sent to.
    """

    @staticmethod
    def _identifier(account: str, region: str = "") -> str:
        with mock.patch.object(
            SnowflakeHook,
            "_get_conn_params",
            return_value={"account": account, "region": region},
            autospec=True,
        ):
            return SnowflakeHook(snowflake_conn_id="test_conn").account_identifier

    @pytest.mark.parametrize(
        ("account", "region", "expected"),
        [
            ("airflow", "", "https://airflow"),
            ("airflow", "us-east-1", "https://airflow.us-east-1"),
            ("my_org-my_account", "", "https://my_org-my_account"),
            ("acct.us-east-1.aws", "", "https://acct.us-east-1.aws"),
        ],
    )
    def test_identifiers_are_passed_through(self, account, region, expected):
        assert self._identifier(account, region) == expected

    @pytest.mark.parametrize(
        "account",
        [
            "acct.example.com/x",
            "acct/../other",
            "acct?x=1",
            "acct#fragment",
            "acct:8080",
            "acct@elsewhere",
            "acct\\x",
            "acct x",
        ],
    )
    def test_account_outside_identifier_charset_is_rejected(self, account):
        with pytest.raises(ValueError, match="Invalid Snowflake account"):
            self._identifier(account)

    @pytest.mark.parametrize("region", ["us-east-1/x", "r?x", "r@h", "r:1"])
    def test_region_outside_identifier_charset_is_rejected(self, region):
        with pytest.raises(ValueError, match="Invalid Snowflake region"):
            self._identifier("airflow", region)

    def test_empty_account_is_rejected(self):
        """An empty account produced a meaningless host rather than an error."""
        with pytest.raises(ValueError, match="Invalid Snowflake account"):
            self._identifier("")

    @mock.patch("requests.post", autospec=True)
    def test_oauth_token_url_rejects_account_outside_charset(self, requests_post):
        conn_config = CONN_PARAMS_OAUTH | {"account": "acct.example.com/x"}
        hook = SnowflakeHook(snowflake_conn_id="mock_conn_id")

        with pytest.raises(ValueError, match="Invalid Snowflake account"):
            hook.get_oauth_token(conn_config=conn_config)

        requests_post.assert_not_called()

    @mock.patch("airflow.providers.snowflake.hooks.snowflake.HTTPBasicAuth", autospec=True)
    @mock.patch("requests.post", autospec=True)
    def test_oauth_token_endpoint_bypasses_account_validation(self, requests_post, mock_auth):
        """An explicit ``token_endpoint`` replaces the account-derived URL entirely."""
        conn_config = CONN_PARAMS_OAUTH | {"account": "acct.example.com/x"}
        requests_post.return_value.status_code = 200
        hook = SnowflakeHook(snowflake_conn_id="mock_conn_id")

        hook.get_oauth_token(conn_config=conn_config, token_endpoint="https://example.com/oauth/token")

        assert requests_post.call_args.args[0] == "https://example.com/oauth/token"
