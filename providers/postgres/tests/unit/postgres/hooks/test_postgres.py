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

import json
import logging
import os
from unittest import mock

import pandas as pd
import polars as pl
import pytest
import sqlalchemy

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.postgres.dialects.postgres import PostgresDialect
from airflow.providers.postgres.hooks.postgres import PostgresHook

from tests_common.test_utils.common_sql import mock_db_hook
from tests_common.test_utils.version_compat import NOTSET

INSERT_SQL_STATEMENT = "INSERT INTO connection (id, conn_id, conn_type, description, host, {}, login, password, port, is_encrypted, is_extra_encrypted, extra) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"


USE_PSYCOPG3: bool
try:
    from importlib.util import find_spec

    import sqlalchemy
    from packaging.version import Version

    is_psycopg3 = find_spec("psycopg") is not None
    sqlalchemy_version = Version(sqlalchemy.__version__)
    is_sqla2 = (sqlalchemy_version.major, sqlalchemy_version.minor, sqlalchemy_version.micro) >= (2, 0, 0)

    USE_PSYCOPG3 = is_psycopg3 and is_sqla2
except (ImportError, ModuleNotFoundError):
    USE_PSYCOPG3 = False

if USE_PSYCOPG3:
    import psycopg.rows
else:
    import psycopg2.extras


def test_hooks_postgres_raises_clear_error_without_psycopg2(monkeypatch):
    """PostgresHook must fail loudly (not with a bare ImportError or a real connection attempt)
    when psycopg2-specific functionality is used but psycopg2 isn't installed."""
    import airflow.providers.postgres.hooks.postgres as postgres_module

    monkeypatch.setattr(postgres_module, "USE_PSYCOPG3", False)
    monkeypatch.setattr(postgres_module, "ppg2_connect", None)
    monkeypatch.setattr(postgres_module, "DictCursor", None)
    monkeypatch.setattr(postgres_module, "RealDictCursor", None)
    monkeypatch.setattr(postgres_module, "NamedTupleCursor", None)
    monkeypatch.setattr(postgres_module, "execute_values", None)

    hook = postgres_module.PostgresHook.__new__(postgres_module.PostgresHook)
    with pytest.raises(AirflowOptionalProviderFeatureException, match="psycopg2 is not installed"):
        hook._get_cursor("dictcursor")
    with pytest.raises(AirflowOptionalProviderFeatureException, match="psycopg2 is not installed"):
        hook._create_connection({})
    with pytest.raises(AirflowOptionalProviderFeatureException, match="psycopg2 is not installed"):
        hook.insert_rows(table="t", rows=[(1,)], fast_executemany=True)


@pytest.fixture
def mock_connect(mocker):
    """Mock the connection object according to the correct psycopg version."""
    if USE_PSYCOPG3:
        return mocker.patch("airflow.providers.postgres.hooks.postgres.psycopg.connection.Connection.connect")
    return mocker.patch("airflow.providers.postgres.hooks.postgres.ppg2_connect")


class TestPostgresHookConn:
    """PostgresHookConn tests that are common to psycopg2 and psycopg3."""

    def setup_method(self):
        self.connection = Connection(login="login", password="password", host="host", schema="database")

        class UnitTestPostgresHook(PostgresHook):
            conn_name_attr = "test_conn_id"

        self.db_hook = UnitTestPostgresHook()
        self.db_hook.get_connection = mock.Mock()
        self.db_hook.get_connection.return_value = self.connection

    def test_dialect_is_cached_per_hook(self):
        assert self.db_hook.dialect is self.db_hook.dialect

    def test_generate_insert_sql_looks_the_columns_up_once_per_hook(self):
        columns = [
            ("id", "integer", "NO", None, "NEVER", "NO"),
            ("value", "text", "YES", None, "NEVER", "NO"),
        ]
        self.db_hook._resolve_target_fields = True
        with mock.patch.object(self.db_hook, "get_records", return_value=columns) as get_records:
            first = self.db_hook._generate_insert_sql("public.table", [1, "a"])
            second = self.db_hook._generate_insert_sql("public.table", [2, "b"])

        assert first == second
        get_records.assert_called_once()

    def test_sqlalchemy_url_with_wrong_sqlalchemy_query_value(self):
        conn = Connection(
            login="login-conn",
            password="password-conn",
            host="host",
            schema="database",
            extra=dict(sqlalchemy_query="wrong type"),
        )
        hook = PostgresHook(connection=conn)

        with pytest.raises(TypeError, match="'sqlalchemy_query' must be of type dict"):
            hook.sqlalchemy_url

    @pytest.mark.parametrize("aws_conn_id", [NOTSET, None, "mock_aws_conn"])
    @pytest.mark.parametrize("port", [5432, 5439, None])
    @pytest.mark.parametrize(
        ("host", "conn_cluster_identifier", "expected_host", "raises_exception"),
        [
            (
                "cluster-identifier.ccdfre4hpd39h.us-east-1.redshift.amazonaws.com",
                NOTSET,
                "cluster-identifier.us-east-1",
                False,
            ),
            (
                "cluster-identifier.ccdfre4hpd39h.us-east-1.redshift.amazonaws.com",
                "different-identifier",
                "different-identifier.us-east-1",
                False,
            ),
            (None, NOTSET, None, True),
            (None, "cluster-identifier", "cluster-identifier.us-east-1", False),
        ],
    )
    def test_openlineage_methods_with_redshift(
        self,
        mocker,
        aws_conn_id,
        port,
        host,
        conn_cluster_identifier,
        expected_host,
        raises_exception,
    ):
        mock_aws_hook_class = mocker.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook")

        mock_conn_extra = {
            "iam": True,
            "redshift": True,
        }
        if aws_conn_id is not NOTSET:
            mock_conn_extra["aws_conn_id"] = aws_conn_id
        if conn_cluster_identifier is not NOTSET:
            mock_conn_extra["cluster-identifier"] = conn_cluster_identifier

        self.connection.extra = json.dumps(mock_conn_extra)
        self.connection.host = host
        self.connection.port = port

        # Mock AWS Connection
        mock_aws_hook_instance = mock_aws_hook_class.return_value
        mock_aws_hook_instance.region_name = "us-east-1"
        if raises_exception:
            with pytest.raises(ValueError, match="connection host is required"):
                self.db_hook._get_openlineage_redshift_authority_part(self.connection)
        else:
            assert (
                self.db_hook._get_openlineage_redshift_authority_part(self.connection)
                == f"{expected_host}:{port or 5439}"
            )

    def test_get_conn_non_default_id(self, mock_connect):
        self.db_hook.test_conn_id = "non_default"
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
        )
        self.db_hook.get_connection.assert_called_once_with("non_default")

    def test_get_conn(self, mock_connect):
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
        )

    def test_get_uri(self, mock_connect):
        self.connection.conn_type = "postgres"
        self.connection.port = 5432
        self.db_hook.get_conn()
        assert mock_connect.call_count == 1
        assert (
            self.db_hook.get_uri()
            == f"postgresql{'+psycopg' if USE_PSYCOPG3 else ''}://login:password@host:5432/database"
        )

    @pytest.mark.usefixtures("mock_connect")
    def test_get_conn_with_invalid_cursor(self):
        self.connection.extra = '{"cursor": "mycursor"}'
        with pytest.raises(ValueError, match="Invalid cursor passed mycursor."):
            self.db_hook.get_conn()

    def test_get_conn_from_connection(self, mock_connect):
        conn = Connection(login="login-conn", password="password-conn", host="host", schema="database")
        hook = PostgresHook(connection=conn)
        hook.get_conn()
        mock_connect.assert_called_once_with(
            user="login-conn",
            password="password-conn",
            host="host",
            dbname="database",
            port=None,
        )

    def test_get_conn_from_connection_with_database(self, mock_connect):
        conn = Connection(login="login-conn", password="password-conn", host="host", schema="database")
        hook = PostgresHook(connection=conn, database="database-override")
        hook.get_conn()
        mock_connect.assert_called_once_with(
            user="login-conn",
            password="password-conn",
            host="host",
            dbname="database-override",
            port=None,
        )

    def test_get_conn_from_connection_with_options(self, mock_connect):
        conn = Connection(login="login-conn", password="password-conn", host="host", schema="database")
        hook = PostgresHook(connection=conn, options="-c statement_timeout=3000ms")
        hook.get_conn()
        mock_connect.assert_called_once_with(
            user="login-conn",
            password="password-conn",
            host="host",
            dbname="database",
            port=None,
            options="-c statement_timeout=3000ms",
        )

    @pytest.mark.parametrize("aws_conn_id", [NOTSET, None, "mock_aws_conn"])
    @pytest.mark.parametrize("port", [65432, 5432, None])
    def test_get_conn_rds_iam_postgres(self, mocker, mock_connect, aws_conn_id, port):
        mock_aws_hook_class = mocker.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook")

        mock_conn_extra = {"iam": True}
        if aws_conn_id is not NOTSET:
            mock_conn_extra["aws_conn_id"] = aws_conn_id
        self.connection.extra = json.dumps(mock_conn_extra)
        self.connection.port = port
        mock_db_token = "aws_token"

        # Mock AWS Connection
        mock_aws_hook_instance = mock_aws_hook_class.return_value
        mock_client = mocker.MagicMock()
        mock_client.generate_db_auth_token.return_value = mock_db_token
        type(mock_aws_hook_instance).conn = mocker.PropertyMock(return_value=mock_client)

        self.db_hook.get_conn()
        # Check AwsHook initialization
        mock_aws_hook_class.assert_called_once_with(
            # If aws_conn_id not set than fallback to aws_default
            aws_conn_id=aws_conn_id if aws_conn_id is not NOTSET else "aws_default",
            client_type="rds",
        )
        # Check boto3 'rds' client method `generate_db_auth_token` call args
        mock_client.generate_db_auth_token.assert_called_once_with(
            self.connection.host, (port or 5432), self.connection.login
        )
        # Check expected psycopg2 connection call args
        mock_connect.assert_called_once_with(
            user=self.connection.login,
            password=mock_db_token,
            host=self.connection.host,
            dbname=self.connection.schema,
            port=(port or 5432),
        )

    def test_get_conn_extra(self, mock_connect):
        self.connection.extra = '{"connect_timeout": 3}'
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            user="login", password="password", host="host", dbname="database", port=None, connect_timeout=3
        )

    @pytest.mark.parametrize("aws_conn_id", [NOTSET, None, "mock_aws_conn"])
    @pytest.mark.parametrize("port", [5432, 5439, None])
    @pytest.mark.parametrize(
        ("host", "conn_cluster_identifier", "expected_cluster_identifier", "raises_exception"),
        [
            (
                "cluster-identifier.ccdfre4hpd39h.us-east-1.redshift.amazonaws.com",
                NOTSET,
                "cluster-identifier",
                False,
            ),
            (
                "cluster-identifier.ccdfre4hpd39h.us-east-1.redshift.amazonaws.com",
                "different-identifier",
                "different-identifier",
                False,
            ),
            (None, NOTSET, None, True),
            (None, "cluster-identifier", "cluster-identifier", False),
        ],
    )
    def test_get_conn_rds_iam_redshift(
        self,
        mocker,
        mock_connect,
        aws_conn_id,
        port,
        host,
        conn_cluster_identifier,
        expected_cluster_identifier,
        raises_exception,
    ):
        mock_aws_hook_class = mocker.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook")

        mock_conn_extra = {
            "iam": True,
            "redshift": True,
        }
        if aws_conn_id is not NOTSET:
            mock_conn_extra["aws_conn_id"] = aws_conn_id
        if conn_cluster_identifier is not NOTSET:
            mock_conn_extra["cluster-identifier"] = conn_cluster_identifier

        self.connection.extra = json.dumps(mock_conn_extra)
        self.connection.host = host
        self.connection.port = port
        mock_db_user = f"IAM:{self.connection.login}"
        mock_db_pass = "aws_token"

        # Mock AWS Connection
        mock_aws_hook_instance = mock_aws_hook_class.return_value
        mock_client = mocker.MagicMock()
        mock_client.get_cluster_credentials.return_value = {
            "DbPassword": mock_db_pass,
            "DbUser": mock_db_user,
        }
        type(mock_aws_hook_instance).conn = mocker.PropertyMock(return_value=mock_client)
        if raises_exception:
            with pytest.raises(ValueError, match="connection host is required"):
                self.db_hook.get_conn()
        else:
            self.db_hook.get_conn()
            # Check AwsHook initialization
            mock_aws_hook_class.assert_called_once_with(
                # If aws_conn_id not set than fallback to aws_default
                aws_conn_id=aws_conn_id if aws_conn_id is not NOTSET else "aws_default",
                client_type="redshift",
            )
            # Check boto3 'redshift' client method `get_cluster_credentials` call args
            mock_client.get_cluster_credentials.assert_called_once_with(
                DbUser=self.connection.login,
                DbName=self.connection.schema,
                ClusterIdentifier=expected_cluster_identifier,
                AutoCreate=False,
            )
            # Check expected psycopg2 connection call args
            mock_connect.assert_called_once_with(
                user=mock_db_user,
                password=mock_db_pass,
                host=host,
                dbname=self.connection.schema,
                port=(port or 5439),
            )

    @pytest.mark.parametrize("aws_conn_id", [NOTSET, None, "mock_aws_conn"])
    @pytest.mark.parametrize("port", [5432, 5439, None])
    @pytest.mark.parametrize(
        ("host", "conn_workgroup_name", "expected_workgroup_name", "raises_exception"),
        [
            (
                "serverless-workgroup.ccdfre4hpd39h.us-east-1.redshift.amazonaws.com",
                NOTSET,
                "serverless-workgroup",
                False,
            ),
            (
                "cluster-identifier.ccdfre4hpd39h.us-east-1.redshift.amazonaws.com",
                "different-workgroup",
                "different-workgroup",
                False,
            ),
            (None, NOTSET, None, True),
            (None, "serverless-workgroup", "serverless-workgroup", False),
        ],
    )
    def test_get_conn_rds_iam_redshift_serverless(
        self,
        mocker,
        mock_connect,
        aws_conn_id,
        port,
        host,
        conn_workgroup_name,
        expected_workgroup_name,
        raises_exception,
    ):
        mock_aws_hook_class = mocker.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook")

        mock_conn_extra = {
            "iam": True,
            "redshift-serverless": True,
        }
        if aws_conn_id is not NOTSET:
            mock_conn_extra["aws_conn_id"] = aws_conn_id
        if conn_workgroup_name is not NOTSET:
            mock_conn_extra["workgroup-name"] = conn_workgroup_name

        self.connection.extra = json.dumps(mock_conn_extra)
        self.connection.host = host
        self.connection.port = port
        mock_db_user = f"IAM:{self.connection.login}"
        mock_db_pass = "aws_token"

        # Mock AWS Connection
        mock_aws_hook_instance = mock_aws_hook_class.return_value
        mock_client = mocker.MagicMock()
        mock_client.get_credentials.return_value = {
            "dbPassword": mock_db_pass,
            "dbUser": mock_db_user,
        }
        type(mock_aws_hook_instance).conn = mocker.PropertyMock(return_value=mock_client)
        if raises_exception:
            with pytest.raises(ValueError, match="connection host is required"):
                self.db_hook.get_conn()
        else:
            self.db_hook.get_conn()
            # Check AwsHook initialization
            mock_aws_hook_class.assert_called_once_with(
                # If aws_conn_id not set than fallback to aws_default
                aws_conn_id=aws_conn_id if aws_conn_id is not NOTSET else "aws_default",
                client_type="redshift-serverless",
            )
            # Check boto3 'redshift' client method `get_cluster_credentials` call args
            mock_client.get_credentials.assert_called_once_with(
                dbName=self.connection.schema,
                workgroupName=expected_workgroup_name,
            )
            # Check expected psycopg2 connection call args
            mock_connect.assert_called_once_with(
                user=mock_db_user,
                password=mock_db_pass,
                host=host,
                dbname=self.connection.schema,
                port=(port or 5439),
            )

    def test_get_conn_azure_iam(self, mocker, mock_connect):
        mock_azure_conn_id = "azure_conn1"
        mock_db_token = "azure_token1"
        mock_conn_extra = {"iam": True, "azure_conn_id": mock_azure_conn_id}
        self.connection.extra = json.dumps(mock_conn_extra)

        mock_connection_class = mocker.patch("airflow.providers.postgres.hooks.postgres.Connection")
        mock_azure_base_hook = mock_connection_class.get.return_value.get_hook.return_value
        mock_azure_base_hook.get_token.return_value.token = mock_db_token

        self.db_hook.get_conn()

        # Check AzureBaseHook initialization and get_token call args
        mock_connection_class.get.assert_called_once_with(mock_azure_conn_id)
        mock_azure_base_hook.get_token.assert_called_once_with(PostgresHook.default_azure_oauth_scope)

        # Check expected psycopg2 connection call args
        mock_connect.assert_called_once_with(
            user=self.connection.login,
            password=mock_db_token,
            host=self.connection.host,
            dbname=self.connection.schema,
            port=(self.connection.port or 5432),
        )

        assert mock_db_token in self.db_hook.sqlalchemy_url

    def test_get_azure_iam_token_expect_failure_on_older_azure_provider_package(self, mocker):
        class MockAzureBaseHookOldVersion:
            """Simulate an old version of AzureBaseHook where sdk_client is required."""

            def __init__(self, sdk_client, conn_id="azure_default"):
                pass

        azure_conn_id = "azure_test_conn"
        mock_connection_class = mocker.patch("airflow.providers.postgres.hooks.postgres.Connection")
        mock_connection_class.get.return_value.get_hook = MockAzureBaseHookOldVersion

        self.connection.extra = json.dumps({"iam": True, "azure_conn_id": azure_conn_id})
        with pytest.raises(
            AirflowOptionalProviderFeatureException,
            match=(
                "Getting azure token is not supported.*"
                "Please upgrade apache-airflow-providers-microsoft-azure>="
            ),
        ):
            self.db_hook.get_azure_iam_token(self.connection)

        # Check AzureBaseHook initialization
        mock_connection_class.get.assert_called_once_with(azure_conn_id)

    def test_get_uri_from_connection_without_database_override(self, mocker):
        expected: str = f"postgresql{'+psycopg' if USE_PSYCOPG3 else ''}://login:password@host:1/database"
        self.db_hook.get_connection = mocker.MagicMock(
            return_value=Connection(
                conn_type="postgres",
                host="host",
                login="login",
                password="password",
                schema="database",
                port=1,
            )
        )
        assert self.db_hook.get_uri() == expected

    def test_get_uri_from_connection_with_database_override(self, mocker):
        expected: str = (
            f"postgresql{'+psycopg' if USE_PSYCOPG3 else ''}://login:password@host:1/database-override"
        )
        hook = PostgresHook(database="database-override")
        hook.get_connection = mocker.MagicMock(
            return_value=Connection(
                conn_type="postgres",
                host="host",
                login="login",
                password="password",
                schema="database",
                port=1,
            )
        )
        assert hook.get_uri() == expected


@pytest.mark.skipif(USE_PSYCOPG3, reason="psycopg v3 is available")
class TestPostgresHookConnPPG2:
    """PostgresHookConn tests that are specific to psycopg2."""

    def setup_method(self):
        self.connection = Connection(login="login", password="password", host="host", schema="database")

        class UnitTestPostgresHook(PostgresHook):
            conn_name_attr = "test_conn_id"

        self.db_hook = UnitTestPostgresHook()
        self.db_hook.get_connection = mock.Mock()
        self.db_hook.get_connection.return_value = self.connection

    def test_does_not_support_async_and_readonly_execution(self):
        assert self.db_hook.supports_async_execution is False
        assert self.db_hook.supports_readonly_execution is False

    def test_sqlalchemy_url(self):
        conn = Connection(login="login-conn", password="password-conn", host="host", schema="database")
        hook = PostgresHook(connection=conn)
        expected = "postgresql://login-conn:password-conn@host/database"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_sqlalchemy_url_with_sqlalchemy_query(self):
        conn = Connection(
            login="login-conn",
            password="password-conn",
            host="host",
            schema="database",
            extra=dict(sqlalchemy_query={"gssencmode": "disable"}),
        )
        hook = PostgresHook(connection=conn)

        expected = "postgresql://login-conn:password-conn@host/database?gssencmode=disable"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_get_conn_cursor(self, mock_connect):
        self.connection.extra = '{"cursor": "dictcursor", "sqlalchemy_query": {"gssencmode": "disable"}}'
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            cursor_factory=psycopg2.extras.DictCursor,
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
        )


@pytest.mark.skipif(not USE_PSYCOPG3, reason="psycopg v3 or sqlalchemy v2 not available")
class TestPostgresHookConnPPG3:
    """PostgresHookConn tests that are specific to psycopg3."""

    def setup_method(self):
        self.connection = Connection(login="login", password="password", host="host", schema="database")

        class UnitTestPostgresHook(PostgresHook):
            conn_name_attr = "test_conn_id"

        self.db_hook = UnitTestPostgresHook()
        self.db_hook.get_connection = mock.Mock()
        self.db_hook.get_connection.return_value = self.connection

    def test_supports_async_and_readonly_execution(self):
        assert self.db_hook.supports_async_execution is True
        assert self.db_hook.supports_readonly_execution is True

    def test_sqlalchemy_url(self):
        conn = Connection(login="login-conn", password="password-conn", host="host", schema="database")
        hook = PostgresHook(connection=conn)
        expected = "postgresql+psycopg://login-conn:password-conn@host/database"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_sqlalchemy_url_with_sqlalchemy_query(self):
        conn = Connection(
            login="login-conn",
            password="password-conn",
            host="host",
            schema="database",
            extra=dict(sqlalchemy_query={"gssencmode": "disable"}),
        )
        hook = PostgresHook(connection=conn)

        expected = "postgresql+psycopg://login-conn:password-conn@host/database?gssencmode=disable"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_get_conn_cursor(self, mocker):
        mock_connect = mocker.patch("psycopg.connection.Connection.connect")
        self.connection.extra = '{"cursor": "dictcursor", "sqlalchemy_query": {"gssencmode": "disable"}}'
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            row_factory=psycopg.rows.dict_row,
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
        )

    @pytest.mark.asyncio
    async def test_aget_conn_raises_not_implemented_without_psycopg3(self, mocker):
        mocker.patch("airflow.providers.postgres.hooks.postgres.USE_PSYCOPG3", False)
        with pytest.raises(NotImplementedError, match="Async connections for PostgresHook require psycopg3"):
            await self.db_hook.aget_conn()

    @pytest.mark.asyncio
    async def test_aget_conn(self, mocker):
        mock_async_connect = mocker.patch("psycopg.AsyncConnection.connect", autospec=True)
        mock_register = mocker.patch(
            "airflow.providers.postgres.hooks.postgres.register_default_adapters", autospec=True
        )
        mock_connection = mocker.create_autospec(psycopg.AsyncConnection, instance=True)
        mock_async_connect.return_value = mock_connection

        result = await self.db_hook.aget_conn()

        mock_async_connect.assert_awaited_once_with(
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
        )
        mock_register.assert_called_once_with(mock_connection)
        assert result is mock_connection

    @pytest.mark.asyncio
    async def test_aget_conn_with_cursor(self, mocker):
        self.connection.extra = '{"cursor": "dictcursor"}'
        mock_async_connect = mocker.patch("psycopg.AsyncConnection.connect", autospec=True)
        mocker.patch("airflow.providers.postgres.hooks.postgres.register_default_adapters", autospec=True)

        await self.db_hook.aget_conn()

        mock_async_connect.assert_awaited_once_with(
            row_factory=psycopg.rows.dict_row,
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
        )

    @pytest.mark.asyncio
    async def test_aget_conn_with_invalid_cursor(self, mocker):
        self.connection.extra = '{"cursor": "mycursor"}'

        with pytest.raises(ValueError, match="Invalid cursor passed mycursor"):
            await self.db_hook.aget_conn()

    @pytest.mark.asyncio
    async def test_aget_conn_adds_notice_handler_when_enabled(self, mocker):
        mock_async_connect = mocker.patch("psycopg.AsyncConnection.connect", autospec=True)
        mocker.patch("airflow.providers.postgres.hooks.postgres.register_default_adapters", autospec=True)
        mock_connection = mocker.create_autospec(psycopg.AsyncConnection, instance=True)
        mock_async_connect.return_value = mock_connection

        hook = PostgresHook(enable_log_db_messages=True)
        mocker.patch.object(hook, "get_connection", autospec=True, return_value=self.connection)

        await hook.aget_conn()

        mock_connection.add_notice_handler.assert_called_once_with(hook._notice_handler)

    @pytest.mark.asyncio
    async def test_aget_conn_no_notice_handler_when_disabled(self, mocker):
        mock_async_connect = mocker.patch("psycopg.AsyncConnection.connect", autospec=True)
        mocker.patch("airflow.providers.postgres.hooks.postgres.register_default_adapters", autospec=True)
        mock_connection = mocker.create_autospec(psycopg.AsyncConnection, instance=True)
        mock_async_connect.return_value = mock_connection

        await self.db_hook.aget_conn()

        mock_connection.add_notice_handler.assert_not_called()

    @pytest.mark.asyncio
    async def test_aget_conn_with_namedtuple_cursor(self, mocker):
        self.connection.extra = '{"cursor": "namedtuplecursor"}'
        mock_async_connect = mocker.patch("psycopg.AsyncConnection.connect", autospec=True)
        mocker.patch("airflow.providers.postgres.hooks.postgres.register_default_adapters", autospec=True)

        await self.db_hook.aget_conn()

        mock_async_connect.assert_awaited_once_with(
            row_factory=psycopg.rows.namedtuple_row,
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
        )

    @pytest.mark.asyncio
    async def test_aget_conn_with_realdictcursor_raises(self, mocker):
        self.connection.extra = '{"cursor": "realdictcursor"}'
        mocker.patch("psycopg.AsyncConnection.connect", autospec=True)

        with pytest.raises(ValueError, match="realdictcursor is not supported with psycopg3"):
            await self.db_hook.aget_conn()

    @pytest.mark.asyncio
    async def test_aget_conn_with_extra(self, mocker):
        self.connection.extra = '{"connect_timeout": 3}'
        mock_async_connect = mocker.patch("psycopg.AsyncConnection.connect", autospec=True)
        mocker.patch("airflow.providers.postgres.hooks.postgres.register_default_adapters", autospec=True)

        await self.db_hook.aget_conn()

        mock_async_connect.assert_awaited_once_with(
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
            connect_timeout=3,
        )

    @pytest.mark.asyncio
    async def test_aget_conn_with_options(self, mocker):
        mock_async_connect = mocker.patch("psycopg.AsyncConnection.connect", autospec=True)
        mocker.patch("airflow.providers.postgres.hooks.postgres.register_default_adapters", autospec=True)

        hook = PostgresHook(options="-c statement_timeout=3000ms")
        mocker.patch.object(hook, "get_connection", autospec=True, return_value=self.connection)

        await hook.aget_conn()

        mock_async_connect.assert_awaited_once_with(
            user="login",
            password="password",
            host="host",
            dbname="database",
            port=None,
            options="-c statement_timeout=3000ms",
        )

    @pytest.mark.asyncio
    async def test_aclose_conn_awaits_close(self, mocker):
        conn = mocker.create_autospec(psycopg.AsyncConnection, instance=True)

        await self.db_hook._aclose_conn(conn)

        conn.close.assert_awaited_once_with()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("autocommit", [True, False])
    async def test_aset_autocommit_awaits_set_autocommit(self, mocker, autocommit):
        conn = mocker.create_autospec(psycopg.AsyncConnection, instance=True)

        await self.db_hook._aset_autocommit(conn, autocommit)

        conn.set_autocommit.assert_awaited_once_with(autocommit)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("supports_autocommit", "conn_autocommit", "expected"),
        [(True, True, True), (True, False, False), (False, True, False)],
    )
    async def test_aget_autocommit_reads_connection_autocommit(
        self, mocker, supports_autocommit, conn_autocommit, expected
    ):
        conn = mocker.create_autospec(psycopg.AsyncConnection, instance=True)
        conn.autocommit = conn_autocommit
        mocker.patch.object(self.db_hook, "supports_autocommit", supports_autocommit)

        assert await self.db_hook._aget_autocommit(conn) is expected

    @pytest.mark.asyncio
    async def test_acommit_awaits_commit(self, mocker):
        conn = mocker.create_autospec(psycopg.AsyncConnection, instance=True)

        await self.db_hook._acommit(conn)

        conn.commit.assert_awaited_once_with()

    @pytest.mark.asyncio
    async def test_arollback_awaits_rollback(self, mocker):
        conn = mocker.create_autospec(psycopg.AsyncConnection, instance=True)

        await self.db_hook._arollback(conn)

        conn.rollback.assert_awaited_once_with()

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("reset_logging_config")
    @pytest.mark.parametrize(
        ("enabled", "expected_calls"),
        [
            (
                True,
                [
                    mock.call(
                        "With psycopg3, database notices are logged upon creation (via self._notice_handler)."
                    )
                ],
            ),
            (False, []),
        ],
    )
    async def test_aget_db_log_messages_logs_only_when_enabled(self, mocker, enabled, expected_calls):
        conn = mocker.create_autospec(psycopg.AsyncConnection, instance=True)
        mock_logger = mocker.create_autospec(logging.Logger, instance=True)
        mocker.patch.object(self.db_hook, "_log", mock_logger)
        self.db_hook.enable_log_db_messages = enabled

        await self.db_hook._aget_db_log_messages(conn)

        assert mock_logger.debug.call_args_list == expected_calls


class TestPostgresHookSqlalchemyScheme:
    """Tests for overriding the SQLAlchemy ``drivername`` via the sqlalchemy_scheme extra/parameter."""

    @staticmethod
    def get_hook(extra: dict | None = None, **hook_kwargs) -> PostgresHook:
        conn = Connection(
            login="login-conn", password="password-conn", host="host", schema="database", extra=extra
        )
        return PostgresHook(connection=conn, **hook_kwargs)

    @pytest.mark.parametrize("scheme", ["postgresql", "postgresql+psycopg2", "postgresql+psycopg"])
    def test_sqlalchemy_scheme_from_extra(self, scheme):
        hook = self.get_hook(extra=dict(sqlalchemy_scheme=scheme))
        expected = f"{scheme}://login-conn:password-conn@host/database"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_sqlalchemy_scheme_parameter_takes_precedence_over_extra(self):
        hook = self.get_hook(
            extra=dict(sqlalchemy_scheme="postgresql"), sqlalchemy_scheme="postgresql+psycopg2"
        )
        expected = "postgresql+psycopg2://login-conn:password-conn@host/database"
        assert hook.sqlalchemy_url.render_as_string(hide_password=False) == expected

    def test_get_uri_with_sqlalchemy_scheme(self):
        hook = self.get_hook(extra=dict(sqlalchemy_scheme="postgresql+psycopg2"))
        assert hook.get_uri() == "postgresql+psycopg2://login-conn:password-conn@host/database"

    @pytest.mark.parametrize("scheme", ["mysql", "mysql+pymysql", "postgres+psycopg2"])
    def test_sqlalchemy_scheme_with_wrong_dialect(self, scheme):
        hook = self.get_hook(extra=dict(sqlalchemy_scheme=scheme))
        with pytest.raises(
            ValueError, match="'sqlalchemy_scheme' must be 'postgresql' or 'postgresql\\+<driver>'"
        ):
            hook.sqlalchemy_url

    @pytest.mark.parametrize("scheme", ["postgresql+psycopg2://malicious", "postgresql+psycopg2/malicious"])
    def test_sqlalchemy_scheme_with_forbidden_characters(self, scheme):
        hook = self.get_hook(extra=dict(sqlalchemy_scheme=scheme))
        with pytest.raises(ValueError, match="must not contain ':' or '/' characters"):
            hook.sqlalchemy_url


@pytest.mark.backend("postgres")
class TestPostgresHookPandasToSqlUuid:
    """DataFrame.to_sql with string values into a uuid column: fails on psycopg3 because SQLAlchemy
    renders typed bind casts, works when the connection opts back into psycopg2 via sqlalchemy_scheme."""

    table = "test_pandas_to_sql_uuid_table"

    PSYCOPG3_XFAIL_REASON = (
        "The psycopg3 SQLAlchemy dialect renders typed bind casts, so string params fail with "
        "'column is of type uuid but expression is of type character varying' instead of being "
        "implicitly coerced as under psycopg2. Tracked upstream in "
        "https://github.com/pandas-dev/pandas/issues/63511, "
        "https://github.com/apache/arrow/pull/50325, "
        "https://github.com/sqlalchemy/sqlalchemy/discussions/10839 and "
        "https://github.com/sqlalchemy/sqlalchemy/issues/12060"
    )

    def teardown_method(self):
        with PostgresHook().get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {self.table}")

    def insert_string_uuid_df(self, hook: PostgresHook) -> None:
        engine = hook.get_sqlalchemy_engine()
        with engine.begin() as conn:
            conn.execute(sqlalchemy.text(f"CREATE TABLE {self.table} (id UUID PRIMARY KEY, item TEXT)"))
        df = pd.DataFrame({"id": ["b29d6cda-04ca-4073-8ef8-4f70d35e41e2"], "item": ["laptop"]})
        df.to_sql(self.table, engine, if_exists="append", index=False)

    @pytest.mark.skipif(not USE_PSYCOPG3, reason="psycopg v3 or sqlalchemy v2 not available")
    @pytest.mark.xfail(
        raises=(sqlalchemy.exc.ProgrammingError, pd.errors.DatabaseError),
        strict=True,
        reason=PSYCOPG3_XFAIL_REASON,
    )
    def test_to_sql_string_uuid_fails_on_psycopg3(self):
        self.insert_string_uuid_df(PostgresHook())

    def test_to_sql_string_uuid_works_with_psycopg2_scheme(self):
        hook = PostgresHook(sqlalchemy_scheme="postgresql+psycopg2")
        self.insert_string_uuid_df(hook)
        with hook.get_sqlalchemy_engine().connect() as conn:
            assert conn.execute(sqlalchemy.text(f"SELECT COUNT(*) FROM {self.table}")).scalar() == 1


@pytest.mark.backend("postgres")
class TestPostgresHook:
    """Tests that are identical between psycopg2 and psycopg3."""

    table = "test_postgres_hook_table"

    def setup_method(self):
        self.cur = mock.MagicMock(rowcount=0)
        self.conn = conn = mock.MagicMock()
        self.conn.cursor.return_value = self.cur

        class UnitTestPostgresHook(PostgresHook):
            conn_name_attr = "test_conn_id"

            def get_conn(self):
                return conn

        self.db_hook = UnitTestPostgresHook()

    def teardown_method(self):
        with PostgresHook().get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {self.table}")

    def test_bulk_load(self, tmp_path):
        hook = PostgresHook()
        input_data = ["foo", "bar", "baz"]

        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {self.table} (c VARCHAR)")
            conn.commit()

            path = tmp_path / "testfile"
            path.write_text("\n".join(input_data))
            hook.bulk_load(self.table, os.fspath(path))

            cur.execute(f"SELECT * FROM {self.table}")
            results = [row[0] for row in cur.fetchall()]

        assert sorted(input_data) == sorted(results)

    def test_bulk_dump(self, tmp_path):
        hook = PostgresHook()
        input_data = ["foo", "bar", "baz"]

        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {self.table} (c VARCHAR)")
            values = ",".join(f"('{data}')" for data in input_data)
            cur.execute(f"INSERT INTO {self.table} VALUES {values}")
            conn.commit()

        path = tmp_path / "testfile"
        hook.bulk_dump(self.table, os.fspath(path))
        results = [line.rstrip() for line in path.read_text().splitlines()]

        assert sorted(input_data) == sorted(results)

    @pytest.mark.parametrize(
        ("df_type", "expected_type"),
        [
            ("pandas", pd.DataFrame),
            ("polars", pl.DataFrame),
        ],
    )
    def test_get_df_with_df_type(self, mocker, df_type, expected_type):
        mock_polars_df = mocker.patch("airflow.providers.postgres.hooks.postgres.PostgresHook._get_polars_df")
        mock_read_sql = mocker.patch("pandas.io.sql.read_sql")
        mock_get_engine = mocker.patch(
            "airflow.providers.postgres.hooks.postgres.PostgresHook.get_sqlalchemy_engine"
        )

        hook = mock_db_hook(PostgresHook)
        mock_read_sql.return_value = pd.DataFrame()
        mock_polars_df.return_value = pl.DataFrame()
        sql = "SELECT * FROM table"
        if df_type == "pandas":
            mock_conn = mocker.MagicMock()
            mock_engine = mocker.MagicMock()
            mock_engine.connect.return_value.__enter__.return_value = mock_conn
            mock_get_engine.return_value = mock_engine
            df = hook.get_df(sql, df_type="pandas")
            mock_read_sql.assert_called_once_with(sql, con=mock_conn, params=None)
            assert isinstance(df, expected_type)
        elif df_type == "polars":
            df = hook.get_df(sql, df_type="polars")
            mock_polars_df.assert_called_once_with(sql, None)
            assert isinstance(df, expected_type)

    def test_rowcount(self):
        hook = PostgresHook()
        input_data = ["foo", "bar", "baz"]

        with hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"CREATE TABLE {self.table} (c VARCHAR)")
                values = ",".join(f"('{data}')" for data in input_data)
                cur.execute(f"INSERT INTO {self.table} VALUES {values}")
                conn.commit()
                assert cur.rowcount == len(input_data)

    def test_reserved_words(self):
        hook = PostgresHook()
        assert hook.reserved_words == sqlalchemy.dialects.postgresql.base.RESERVED_WORDS

    def test_generate_insert_sql_without_already_escaped_column_name(self):
        values = [
            "1",
            "mssql_conn",
            "mssql",
            "MSSQL connection",
            "localhost",
            "airflow",
            "admin",
            "admin",
            1433,
            False,
            False,
            {},
        ]
        target_fields = [
            "id",
            "conn_id",
            "conn_type",
            "description",
            "host",
            "schema",
            "login",
            "password",
            "port",
            "is_encrypted",
            "is_extra_encrypted",
            "extra",
        ]
        hook = PostgresHook()
        assert hook._generate_insert_sql(
            table="connection", values=values, target_fields=target_fields
        ) == INSERT_SQL_STATEMENT.format("schema")

    def test_generate_insert_sql_with_already_escaped_column_name(self):
        values = [
            "1",
            "mssql_conn",
            "mssql",
            "MSSQL connection",
            "localhost",
            "airflow",
            "admin",
            "admin",
            1433,
            False,
            False,
            {},
        ]
        target_fields = [
            "id",
            "conn_id",
            "conn_type",
            "description",
            "host",
            '"schema"',
            "login",
            "password",
            "port",
            "is_encrypted",
            "is_extra_encrypted",
            "extra",
        ]
        hook = PostgresHook()
        assert hook._generate_insert_sql(
            table="connection", values=values, target_fields=target_fields
        ) == INSERT_SQL_STATEMENT.format('"schema"')


class _BasePostgresHookRuntimeTests:
    """Shared runtime tests for psycopg2 and psycopg3."""

    table = "test_postgres_hook_table"

    def setup_method(self):
        self.cur = mock.MagicMock(rowcount=0)
        self.conn = conn = mock.MagicMock()
        self.conn.cursor.return_value = self.cur

        class UnitTestPostgresHook(PostgresHook):
            conn_name_attr = "test_conn_id"

            def get_conn(self):
                return conn

        self.db_hook = UnitTestPostgresHook()

    def teardown_method(self):
        with PostgresHook().get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(f"DROP TABLE IF EXISTS {self.table}")

    def test_insert_rows(self):
        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows)

        assert self.conn.close.call_count == 1
        assert self.cur.close.call_count == 1
        assert self.conn.commit.call_count == 2

        sql = f"INSERT INTO {table}  VALUES (%s)"
        self.cur.executemany.assert_any_call(sql, rows)

    def test_insert_rows_replace(self):
        table = "table"
        rows = [
            (1, "hello"),
            (2, "world"),
        ]
        fields = ("id", "value")

        self.db_hook.insert_rows(
            table,
            rows,
            fields,
            replace=True,
            replace_index=fields[0],
        )

        assert self.conn.close.call_count == 1
        assert self.cur.close.call_count == 1
        assert self.conn.commit.call_count == 2

        sql = (
            f"INSERT INTO {table} ({fields[0]}, {fields[1]}) VALUES (%s,%s) "
            f"ON CONFLICT ({fields[0]}) DO UPDATE SET {fields[1]} = excluded.{fields[1]}"
        )
        self.cur.executemany.assert_any_call(sql, rows)

    def test_insert_rows_replace_missing_target_field_arg(self):
        table = "table"
        rows = [
            (1, "hello"),
            (2, "world"),
        ]
        fields = ("id", "value")

        with pytest.raises(
            ValueError,
            match="PostgreSQL ON CONFLICT upsert syntax requires column names",
        ):
            self.db_hook.insert_rows(
                table,
                rows,
                replace=True,
                replace_index=fields[0],
            )

    def test_insert_rows_replace_missing_replace_index_arg(self):
        table = "table"
        rows = [
            (1, "hello"),
            (2, "world"),
        ]
        fields = ("id", "value")

        with pytest.raises(
            ValueError,
            match="PostgreSQL ON CONFLICT upsert syntax requires an unique index",
        ):
            self.db_hook.insert_rows(
                table,
                rows,
                fields,
                replace=True,
            )

    def test_insert_rows_replace_all_index(self):
        table = "table"
        rows = [
            (1, "hello"),
            (2, "world"),
        ]
        fields = ("id", "value")

        self.db_hook.insert_rows(
            table,
            rows,
            fields,
            replace=True,
            replace_index=fields,
        )

        assert self.conn.close.call_count == 1
        assert self.cur.close.call_count == 1
        assert self.conn.commit.call_count == 2

        sql = (
            f"INSERT INTO {table} ({', '.join(fields)}) VALUES (%s,%s) "
            f"ON CONFLICT ({', '.join(fields)}) DO NOTHING"
        )
        self.cur.executemany.assert_any_call(sql, rows)

    @mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook.insert_rows")
    def test_upsert_rows(self, mock_insert_rows):
        rows = [(1, "hello")]
        table = "table"

        self.db_hook.upsert_rows(
            table=table,
            rows=rows,
            target_fields=["id", "value"],
            conflict_fields=["id"],
            update_fields=["value"],
            commit_every=123,
            fast_executemany=True,
            autocommit=True,
        )

        mock_insert_rows.assert_called_once_with(
            table=table,
            rows=rows,
            target_fields=["id", "value"],
            replace_index=["id"],
            replace_target=["value"],
            commit_every=123,
            replace=True,
            fast_executemany=True,
            autocommit=True,
        )

    def test_dialect_name(self):
        assert self.db_hook.dialect_name == "postgresql"

    def test_dialect(self):
        assert isinstance(self.db_hook.dialect, PostgresDialect)


@pytest.mark.backend("postgres")
@pytest.mark.skipif(USE_PSYCOPG3, reason="psycopg v3 is available")
class TestPostgresHookPPG2(_BasePostgresHookRuntimeTests):
    """PostgresHook tests that are specific to psycopg2."""

    def test_copy_expert(self, mocker):
        open_mock = mocker.mock_open(read_data='{"some": "json"}')
        mocker.patch("airflow.providers.postgres.hooks.postgres.open", open_mock)

        statement = "SQL"
        filename = "filename"

        self.cur.fetchall.return_value = None

        assert self.db_hook.copy_expert(statement, filename) is None

        assert self.conn.close.call_count == 1
        assert self.cur.close.call_count == 1
        assert self.conn.commit.call_count == 1
        self.cur.copy_expert.assert_called_once_with(statement, open_mock.return_value)
        assert open_mock.call_args.args == (filename, "r+")

    @mock.patch("airflow.providers.postgres.hooks.postgres.send_sql_hook_lineage")
    def test_copy_expert_hook_lineage(self, mock_send_lineage, mocker):
        open_mock = mocker.mock_open(read_data='{"some": "json"}')
        mocker.patch("airflow.providers.postgres.hooks.postgres.open", open_mock)
        statement = "COPY t FROM STDIN"
        filename = "file"

        self.db_hook.copy_expert(statement, filename)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] == (filename,)
        assert call_kw["cur"] is self.cur

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage")
    def test_run_hook_lineage(self, mock_send_lineage):
        statement = "SELECT 1"
        self.cur.fetchall.return_value = []

        self.db_hook.run(statement)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] is None
        assert call_kw["cur"] is self.cur

    @mock.patch("airflow.providers.postgres.hooks.postgres.send_sql_hook_lineage")
    @mock.patch("pandas.io.sql.read_sql", return_value=pd.DataFrame({"a": [1]}))
    @mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook.get_sqlalchemy_engine")
    def test_get_df_hook_lineage(self, mock_engine, mock_read_sql, mock_send_lineage):
        sql = "SELECT 1"
        parameters = ("x",)
        self.db_hook.get_df(sql, parameters=parameters)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage")
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df_by_chunks")
    def test_get_df_by_chunks_hook_lineage(self, mock_get_pandas_df_by_chunks, mock_send_lineage):
        sql = "SELECT 1"
        parameters = ("x",)
        self.db_hook.get_df_by_chunks(sql, parameters=parameters, chunksize=1)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage")
    def test_insert_rows_hook_lineage(self, mock_send_lineage):
        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows)

        mock_send_lineage.assert_called_once()

        call_kw = mock_send_lineage.call_args.kwargs

        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == f"INSERT INTO {table}  VALUES (%s)"
        assert call_kw["row_count"] == 2

    @mock.patch("airflow.providers.postgres.hooks.postgres.execute_values")
    def test_insert_rows_fast_executemany(self, mock_execute_values):
        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows, fast_executemany=True)

        assert self.conn.close.call_count == 1
        assert self.cur.close.call_count == 1

        commit_count = 2  # The first and last commit
        assert self.conn.commit.call_count == commit_count

        mock_execute_values.assert_called_once_with(
            self.cur,
            f"INSERT INTO {table}  VALUES %s",  # expected SQL
            [("hello",), ("world",)],  # expected values
            page_size=1000,
        )

        # executemany should NOT be called in this mode
        self.cur.executemany.assert_not_called()

    @mock.patch("airflow.providers.postgres.hooks.postgres.send_sql_hook_lineage")
    @mock.patch("airflow.providers.postgres.hooks.postgres.execute_values")
    def test_insert_rows_fast_executemany_hook_lineage(self, mock_execute_values, mock_send_lineage):
        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows, fast_executemany=True)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == f"INSERT INTO {table}  VALUES %s"
        assert call_kw["row_count"] == 2

    @mock.patch("airflow.providers.postgres.hooks.postgres.USE_PSYCOPG3", True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook.insert_rows")
    def test_insert_rows_fast_executemany_psycopg3_fallback(self, mock_super_insert_rows):
        """Verify psycopg3 falls back to default implementation even with fast_executemany=True."""
        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows, fast_executemany=True)

        mock_super_insert_rows.assert_called_once_with(
            table,
            rows,
            target_fields=None,
            commit_every=1000,
            replace=False,
            executemany=False,
            autocommit=False,
        )

    @pytest.mark.usefixtures("reset_logging_config")
    def test_get_all_db_log_messages(self, mocker):
        messages = ["a", "b", "c"]

        class FakeLogger:
            notices = messages

        # Mock the logger
        mock_logger = mocker.patch("airflow.providers.postgres.hooks.postgres.PostgresHook.log")

        hook = PostgresHook(enable_log_db_messages=True)
        hook.get_db_log_messages(FakeLogger)

        # Verify that info was called for each message
        for msg in messages:
            assert mocker.call(msg) in mock_logger.info.mock_calls

    @pytest.mark.usefixtures("reset_logging_config")
    def test_log_db_messages_by_db_proc(self, mocker):
        proc_name = "raise_notice"
        notice_proc = f"""
        CREATE PROCEDURE {proc_name} (s text) LANGUAGE PLPGSQL AS
        $$
        BEGIN
            raise notice 'Message from db: %', s;
        END;
        $$;
        """

        # Mock the logger
        mock_logger = mocker.patch("airflow.providers.postgres.hooks.postgres.PostgresHook.log")

        hook = PostgresHook(enable_log_db_messages=True)
        try:
            hook.run(sql=notice_proc)
            hook.run(sql=f"call {proc_name}('42')")

            # Check if the notice message was logged
            assert mocker.call("NOTICE:  Message from db: 42\n") in mock_logger.info.mock_calls
        finally:
            hook.run(sql=f"DROP PROCEDURE {proc_name} (s text)")


@pytest.mark.backend("postgres")
@pytest.mark.skipif(not USE_PSYCOPG3, reason="psycopg v3 or sqlalchemy v2 are not available")
class TestPostgresHookPPG3(_BasePostgresHookRuntimeTests):
    """PostgresHook tests that are specific to psycopg3."""

    def test_copy_expert_from(self, mocker):
        """Tests copy_expert with a 'COPY FROM STDIN' operation."""
        statement = "COPY test_table FROM STDIN"
        filename = "filename"

        m_open = mocker.mock_open()
        mocker.patch("airflow.providers.postgres.hooks.postgres.open", m_open)
        mocker.patch("os.path.isfile", return_value=True)  # Mock file exists

        # Configure the file handle for reading
        m_open.return_value.read.side_effect = [b'{"some": "json"}', b""]

        # Set up the context manager chain properly
        # self.conn needs to support context manager
        self.conn.__enter__ = mocker.Mock(return_value=self.conn)
        self.conn.__exit__ = mocker.Mock(return_value=None)

        # cursor() returns something that also supports context manager
        mock_cursor = mocker.MagicMock()
        mock_cursor.__enter__ = mocker.Mock(return_value=mock_cursor)
        mock_cursor.__exit__ = mocker.Mock(return_value=None)
        self.conn.cursor.return_value = mock_cursor

        # cursor.copy() returns a context manager
        mock_copy = mocker.MagicMock()
        mock_copy.__enter__ = mocker.Mock(return_value=mock_copy)
        mock_copy.__exit__ = mocker.Mock(return_value=None)
        mock_cursor.copy.return_value = mock_copy

        # Call the method under test
        self.db_hook.copy_expert(statement, filename)

        # Assert that the file was opened for reading in binary mode
        m_open.assert_any_call(filename, "rb")

        # Assert write was called with the data
        mock_copy.write.assert_called_once_with(b'{"some": "json"}')
        self.conn.commit.assert_called_once()

    def test_copy_expert_to(self, mocker):
        """Tests copy_expert with a 'COPY TO STDOUT' operation."""
        statement = "COPY test_table TO STDOUT"
        filename = "filename"

        m_open = mocker.mock_open()
        mocker.patch("airflow.providers.postgres.hooks.postgres.open", m_open)

        # Set up the context manager chain properly
        # self.conn needs to support context manager
        self.conn.__enter__ = mocker.Mock(return_value=self.conn)
        self.conn.__exit__ = mocker.Mock(return_value=None)

        # cursor() returns something that also supports context manager
        mock_cursor = mocker.MagicMock()
        mock_cursor.__enter__ = mocker.Mock(return_value=mock_cursor)
        mock_cursor.__exit__ = mocker.Mock(return_value=None)
        self.conn.cursor.return_value = mock_cursor

        # cursor.copy() returns a context manager that is iterable
        mock_copy = mocker.MagicMock()
        mock_copy.__enter__ = mocker.Mock(return_value=mock_copy)
        mock_copy.__exit__ = mocker.Mock(return_value=None)
        mock_copy.__iter__ = mocker.Mock(return_value=iter([b"db_data_1", b"db_data_2"]))
        mock_cursor.copy.return_value = mock_copy

        # Call the method under test
        self.db_hook.copy_expert(statement, filename)

        # Assert that the file was opened for writing in binary mode
        m_open.assert_any_call(filename, "wb")

        # Assert that the data from the DB was written to the file
        handle = m_open.return_value
        handle.write.assert_has_calls(
            [
                mocker.call(b"db_data_1"),
                mocker.call(b"db_data_2"),
            ]
        )
        self.conn.commit.assert_called_once()

    @pytest.mark.usefixtures("reset_logging_config")
    def test_log_db_messages_by_db_proc(self, mocker):
        proc_name = "raise_notice"
        notice_proc = f"""
        CREATE PROCEDURE {proc_name} (s text) LANGUAGE PLPGSQL AS
        $$
        BEGIN
            raise notice 'Message from db: %', s;
        END;
        $$;
        """

        # Mock the logger
        mock_logger = mocker.patch("airflow.providers.postgres.hooks.postgres.PostgresHook.log")

        hook = PostgresHook(enable_log_db_messages=True)
        try:
            hook.run(sql=notice_proc)
            hook.run(sql=f"call {proc_name}('42')")

            # Check if the notice message was logged
            mock_logger.info.assert_any_call("Message from db: 42")
        finally:
            hook.run(sql=f"DROP PROCEDURE {proc_name} (s text)")

    @pytest.mark.usefixtures("reset_logging_config")
    def test_insert_rows_fast_executemany_psycopg3_logs_warning(self, mocker):
        mock_logger = mocker.patch("airflow.providers.postgres.hooks.postgres.PostgresHook.log")

        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows, fast_executemany=True)

        mock_logger.warning.assert_called_once_with(
            "fast_executemany=True has no effect when using psycopg3. "
            "psycopg3's executemany already uses pipelining for optimal performance."
        )


class TestPostgresHookBulkTableName:
    @pytest.mark.parametrize(
        ("table", "expected"),
        [
            ("my_table", "my_table"),
            ("MyTable", "MyTable"),
            ("public.my_table", "public.my_table"),
            ('"MyTable"', '"MyTable"'),
            ('"my.schema"."My Table"', '"my.schema"."My Table"'),
            ('"a""b"', '"a""b"'),
            ("my-table", '"my-table"'),
            ("public.my table", 'public."my table"'),
            (" my_table ", "my_table"),
            ("public . my_table", "public.my_table"),
            ("t TO PROGRAM 'cat'", "\"t TO PROGRAM 'cat'\""),
            ("t; DROP TABLE x", '"t; DROP TABLE x"'),
        ],
    )
    @pytest.mark.parametrize(("method", "suffix"), [("bulk_load", "FROM STDIN"), ("bulk_dump", "TO STDOUT")])
    def test_table_name_in_copy_statement(self, table, expected, method, suffix):
        hook = PostgresHook()
        with mock.patch.object(hook, "copy_expert", autospec=True) as copy_expert:
            getattr(hook, method)(table, "/tmp/file")
        copy_expert.assert_called_once_with(f"COPY {expected} {suffix}", "/tmp/file")

    @pytest.mark.parametrize(
        ("table", "expected"),
        [
            ("my_table (a, b)", "my_table (a, b)"),
            ("public.my_table(a,b)", "public.my_table (a, b)"),
            ('"My Table" ("Col A", b)', '"My Table" ("Col A", b)'),
            ("t (my col, b)", 't ("my col", b)'),
            ("t (a) TO PROGRAM 'cat'", "\"t (a) TO PROGRAM 'cat'\""),
        ],
    )
    @pytest.mark.parametrize(("method", "suffix"), [("bulk_load", "FROM STDIN"), ("bulk_dump", "TO STDOUT")])
    def test_table_with_column_list_in_copy_statement(self, table, expected, method, suffix):
        hook = PostgresHook()
        with mock.patch.object(hook, "copy_expert", autospec=True) as copy_expert:
            getattr(hook, method)(table, "/tmp/file")
        copy_expert.assert_called_once_with(f"COPY {expected} {suffix}", "/tmp/file")

    @pytest.mark.parametrize(
        "query",
        [
            "(SELECT * FROM t)",
            "(SELECT a FROM t WHERE b = 'x)y' AND c IN (1, 2))",
            '(SELECT "a)b" FROM t)',
        ],
    )
    def test_bulk_dump_accepts_query(self, query):
        hook = PostgresHook()
        with mock.patch.object(hook, "copy_expert", autospec=True) as copy_expert:
            hook.bulk_dump(query, "/tmp/file")
        copy_expert.assert_called_once_with(f"COPY {query} TO STDOUT", "/tmp/file")

    @pytest.mark.parametrize(
        "value",
        [
            "(SELECT 1) TO PROGRAM 'cat' WITH (FORMAT text)",
            "(SELECT 1) TO PROGRAM 'cat' --)",
            "(SELECT 1); DROP TABLE t; (SELECT 1)",
            "(SELECT $$)$$)",
            "(SELECT E'\\')')",
            "(SELECT 1",
        ],
    )
    def test_bulk_dump_does_not_pass_other_values_as_query(self, value):
        hook = PostgresHook()
        with mock.patch.object(hook, "copy_expert", autospec=True) as copy_expert:
            try:
                hook.bulk_dump(value, "/tmp/file")
            except ValueError:
                return
        statement = copy_expert.call_args.args[0]
        assert statement.startswith('COPY "')
        assert statement.endswith('" TO STDOUT')

    def test_bulk_load_does_not_accept_query(self):
        hook = PostgresHook()
        with mock.patch.object(hook, "copy_expert", autospec=True) as copy_expert:
            hook.bulk_load("(SELECT * FROM t)", "/tmp/file")
        copy_expert.assert_called_once_with('COPY "(SELECT * FROM t)" FROM STDIN', "/tmp/file")

    @pytest.mark.parametrize(
        "table",
        ["t\" TO PROGRAM 'cat' --", "\"t\" TO PROGRAM 'cat'", "", "public.", '""', 'a"b'],
    )
    @pytest.mark.parametrize("method", ["bulk_load", "bulk_dump"])
    def test_invalid_table_name_rejected(self, table, method):
        hook = PostgresHook()
        with mock.patch.object(hook, "copy_expert", autospec=True) as copy_expert:
            with pytest.raises(ValueError, match="Invalid table name"):
                getattr(hook, method)(table, "/tmp/file")
        copy_expert.assert_not_called()
