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
from unittest import mock

import pytest

from airflow.models import Connection
from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook
from airflow.providers.amazon.version_compat import NOTSET
from airflow.providers.common.compat.sdk import AirflowException, AirflowOptionalProviderFeatureException

LOGIN_USER = "login"
LOGIN_PASSWORD = "password"
LOGIN_HOST = "host"
LOGIN_PORT = 5439
LOGIN_SCHEMA = "dev"
MOCK_REGION_NAME = "eu-north-1"


class TestRedshiftSQLHookConn:
    def setup_method(self):
        self.connection = Connection(
            conn_type="redshift",
            login=LOGIN_USER,
            password=LOGIN_PASSWORD,
            host=LOGIN_HOST,
            port=LOGIN_PORT,
            schema=LOGIN_SCHEMA,
        )

        self.db_hook = RedshiftSQLHook()
        self.db_hook.get_connection = mock.Mock()
        self.db_hook.get_connection.return_value = self.connection

    def test_get_uri(self):
        db_uri = self.db_hook.get_uri()
        expected = "postgresql://login:password@host:5439/dev"
        assert db_uri == expected

    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.create_engine", autospec=True)
    @mock.patch(
        "airflow.providers.amazon.aws.hooks.redshift_sql._is_sqlalchemy_2", return_value=True, autospec=True
    )
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.find_spec", autospec=True)
    def test_get_sqlalchemy_engine_prefers_psycopg3(self, mock_find_spec, mock_is_sqla2, mock_create_engine):
        # Mock create_engine so this doesn't depend on psycopg actually being importable, or on
        # the ambient SQLAlchemy major version matching what _is_sqlalchemy_2 is mocked to return.
        mock_find_spec.return_value = object()
        self.db_hook.get_sqlalchemy_engine()
        engine_url = mock_create_engine.call_args[0][0]
        assert engine_url.drivername == "postgresql+psycopg"

    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.create_engine", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.find_spec", autospec=True)
    def test_get_sqlalchemy_engine_falls_back_to_psycopg2(self, mock_find_spec, mock_create_engine):
        # psycopg2 is optional (see providers/postgres's [psycopg2] extra) and may not be
        # installed here, so mock create_engine instead of letting it actually import the driver.
        mock_find_spec.side_effect = lambda name: None if name == "psycopg" else object()
        self.db_hook.get_sqlalchemy_engine()
        engine_url = mock_create_engine.call_args[0][0]
        assert engine_url.drivername == "postgresql+psycopg2"

    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.create_engine", autospec=True)
    @mock.patch(
        "airflow.providers.amazon.aws.hooks.redshift_sql._is_sqlalchemy_2", return_value=False, autospec=True
    )
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.find_spec", autospec=True)
    def test_get_sqlalchemy_engine_falls_back_to_psycopg2_on_sqlalchemy_1(
        self, mock_find_spec, mock_is_sqla2, mock_create_engine
    ):
        # psycopg (v3) can be importable even when SQLAlchemy is pinned below 2.0 (e.g. compat
        # tests against older released Airflow versions) — SQLAlchemy's native "postgresql+psycopg"
        # dialect only exists from 2.0 onwards, so this must still fall back to psycopg2 rather
        # than let create_engine raise NoSuchModuleError.
        mock_find_spec.return_value = object()
        self.db_hook.get_sqlalchemy_engine()
        engine_url = mock_create_engine.call_args[0][0]
        assert engine_url.drivername == "postgresql+psycopg2"

    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.find_spec", return_value=None, autospec=True)
    def test_get_sqlalchemy_engine_raises_clear_error_without_a_driver(self, mock_find_spec):
        with pytest.raises(AirflowOptionalProviderFeatureException, match="Postgres DB-API driver"):
            self.db_hook.get_sqlalchemy_engine()

    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.redshift_connector.connect", autospec=True)
    def test_get_conn(self, mock_connect):
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            user="login", password="password", host="host", port=5439, database="dev"
        )

    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.redshift_connector.connect", autospec=True)
    def test_get_conn_extra(self, mock_connect):
        self.connection.extra = json.dumps(
            {
                "iam": False,
                "cluster_identifier": "my-test-cluster",
                "profile": "default",
            }
        )
        self.db_hook.get_conn()
        mock_connect.assert_called_once_with(
            user=LOGIN_USER,
            password=LOGIN_PASSWORD,
            host=LOGIN_HOST,
            port=LOGIN_PORT,
            cluster_identifier="my-test-cluster",
            profile="default",
            database=LOGIN_SCHEMA,
            iam=False,
        )

    @mock.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook.conn")
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.redshift_connector.connect", autospec=True)
    @pytest.mark.parametrize("aws_conn_id", [NOTSET, None, "mock_aws_conn"])
    def test_get_conn_iam(self, mock_connect, mock_aws_hook_conn, aws_conn_id):
        mock_conn_extra = {"iam": True, "profile": "default", "cluster_identifier": "my-test-cluster"}
        if aws_conn_id is not NOTSET:
            self.db_hook.aws_conn_id = aws_conn_id
        self.connection.extra = json.dumps(mock_conn_extra)

        mock_db_user = f"IAM:{self.connection.login}"
        mock_db_pass = "aws_token"

        # Mock AWS Connection
        mock_aws_hook_conn.get_cluster_credentials.return_value = {
            "DbPassword": mock_db_pass,
            "DbUser": mock_db_user,
        }

        self.db_hook.get_conn()

        # Check boto3 'redshift' client method `get_cluster_credentials` call args
        mock_aws_hook_conn.get_cluster_credentials.assert_called_once_with(
            DbUser=LOGIN_USER,
            DbName=LOGIN_SCHEMA,
            ClusterIdentifier="my-test-cluster",
            AutoCreate=False,
        )

        mock_connect.assert_called_once_with(
            user=mock_db_user,
            password=mock_db_pass,
            host=LOGIN_HOST,
            port=LOGIN_PORT,
            cluster_identifier="my-test-cluster",
            profile="default",
            database=LOGIN_SCHEMA,
            iam=True,
        )

    @mock.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook.conn")
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.redshift_connector.connect", autospec=True)
    @pytest.mark.parametrize("aws_conn_id", [NOTSET, None, "mock_aws_conn"])
    def test_get_conn_iam_serverless_redshift(self, mock_connect, mock_aws_hook_conn, aws_conn_id):
        mock_work_group = "my-test-workgroup"
        mock_conn_extra = {
            "iam": True,
            "is_serverless": True,
            "profile": "default",
            "serverless_work_group": mock_work_group,
        }
        if aws_conn_id is not NOTSET:
            self.db_hook.aws_conn_id = aws_conn_id
        self.connection.extra = json.dumps(mock_conn_extra)

        mock_db_user = f"IAM:{self.connection.login}"
        mock_db_pass = "aws_token"

        # Mock AWS Connection
        mock_aws_hook_conn.get_credentials.return_value = {
            "dbPassword": mock_db_pass,
            "dbUser": mock_db_user,
        }

        self.db_hook.get_conn()

        # Check boto3 'redshift' client method `get_cluster_credentials` call args
        mock_aws_hook_conn.get_credentials.assert_called_once_with(
            dbName=LOGIN_SCHEMA,
            workgroupName=mock_work_group,
            durationSeconds=3600,
        )

        mock_connect.assert_called_once_with(
            user=mock_db_user,
            password=mock_db_pass,
            host=LOGIN_HOST,
            port=LOGIN_PORT,
            serverless_work_group=mock_work_group,
            profile="default",
            database=LOGIN_SCHEMA,
            iam=True,
            is_serverless=True,
        )

    @pytest.mark.parametrize(
        ("conn_params", "conn_extra", "expected_call_args"),
        [
            ({}, {}, {}),
            ({"login": "test"}, {}, {"user": "test"}),
            ({}, {"user": "test"}, {"user": "test"}),
            ({"login": "original"}, {"user": "overridden"}, {"user": "overridden"}),
            ({"login": "test1"}, {"password": "test2"}, {"user": "test1", "password": "test2"}),
        ],
    )
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.redshift_connector.connect", autospec=True)
    def test_get_conn_overrides_correctly(self, mock_connect, conn_params, conn_extra, expected_call_args):
        with mock.patch(
            "airflow.providers.amazon.aws.hooks.redshift_sql.RedshiftSQLHook.conn",
            Connection(conn_type="redshift", extra=conn_extra, **conn_params),
        ):
            self.db_hook.get_conn()
            mock_connect.assert_called_once_with(**expected_call_args)

    @pytest.mark.parametrize(
        ("connection_host", "connection_extra", "expected_cluster_identifier", "expected_exception_msg"),
        [
            # test without a connection host and without a cluster_identifier in connection extra
            (None, {"iam": True}, None, "Please set cluster_identifier or host in redshift connection."),
            # test without a connection host but with a cluster_identifier in connection extra
            (
                None,
                {"iam": True, "cluster_identifier": "cluster_identifier_from_extra"},
                "cluster_identifier_from_extra",
                None,
            ),
            # test with a connection host and without a cluster_identifier in connection extra
            ("cluster_identifier_from_host.x.y", {"iam": True}, "cluster_identifier_from_host", None),
            # test with both connection host and cluster_identifier in connection extra
            (
                "cluster_identifier_from_host.x.y",
                {"iam": True, "cluster_identifier": "cluster_identifier_from_extra"},
                "cluster_identifier_from_extra",
                None,
            ),
        ],
    )
    @mock.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook.conn")
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.redshift_connector.connect", autospec=True)
    def test_get_iam_token(
        self,
        mock_connect,
        mock_aws_hook_conn,
        connection_host,
        connection_extra,
        expected_cluster_identifier,
        expected_exception_msg,
    ):
        self.connection.host = connection_host
        self.connection.extra = json.dumps(connection_extra)

        mock_db_user = f"IAM:{self.connection.login}"
        mock_db_pass = "aws_token"

        # Mock AWS Connection
        mock_aws_hook_conn.get_cluster_credentials.return_value = {
            "DbPassword": mock_db_pass,
            "DbUser": mock_db_user,
        }
        if expected_exception_msg is not None:
            with pytest.raises(AirflowException, match=expected_exception_msg):
                self.db_hook.get_conn()
        else:
            self.db_hook.get_conn()
            mock_aws_hook_conn.get_cluster_credentials.assert_called_once_with(
                DbUser=LOGIN_USER,
                DbName=LOGIN_SCHEMA,
                ClusterIdentifier=expected_cluster_identifier,
                AutoCreate=False,
            )

    @mock.patch("airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook.conn")
    @mock.patch("airflow.providers.amazon.aws.hooks.redshift_sql.redshift_connector.connect", autospec=True)
    def test_get_conn_iam_does_not_mutate_connection(self, mock_connect, mock_aws_hook_conn):
        self.connection.extra = json.dumps(
            {"iam": True, "profile": "default", "cluster_identifier": "my-test-cluster"}
        )

        mock_db_user = f"IAM:{LOGIN_USER}"
        mock_db_pass = "aws_token"

        mock_aws_hook_conn.get_cluster_credentials.return_value = {
            "DbPassword": mock_db_pass,
            "DbUser": mock_db_user,
        }
        self.db_hook.get_conn()
        self.db_hook.get_conn()
        assert mock_aws_hook_conn.get_cluster_credentials.call_count == 2
        for call in mock_aws_hook_conn.get_cluster_credentials.call_args_list:
            assert call == mock.call(
                DbUser=LOGIN_USER,
                DbName=LOGIN_SCHEMA,
                ClusterIdentifier="my-test-cluster",
                AutoCreate=False,
            )

        assert self.connection.login == LOGIN_USER

    @mock.patch.dict("os.environ", AIRFLOW_CONN_AWS_DEFAULT=f"aws://?region_name={MOCK_REGION_NAME}")
    @pytest.mark.parametrize(
        ("connection_host", "connection_extra", "expected_identity"),
        [
            # test without a connection host but with a cluster_identifier in connection extra
            (
                None,
                {"iam": True, "cluster_identifier": "cluster_identifier_from_extra"},
                f"cluster_identifier_from_extra.{MOCK_REGION_NAME}",
            ),
            # test with a connection host and without a cluster_identifier in connection extra
            (
                "cluster_identifier_from_host.id.my_region.redshift.amazonaws.com",
                {"iam": True},
                "cluster_identifier_from_host.my_region",
            ),
            # test with both connection host and cluster_identifier in connection extra
            (
                "cluster_identifier_from_host.x.y",
                {"iam": True, "cluster_identifier": "cluster_identifier_from_extra"},
                f"cluster_identifier_from_extra.{MOCK_REGION_NAME}",
            ),
            # test when hostname doesn't match pattern
            (
                "1.2.3.4",
                {},
                "1.2.3.4",
            ),
            # test with AWS China region endpoint (provisioned cluster)
            (
                "cluster_identifier_from_host.id.cn-north-1.redshift.amazonaws.com.cn",
                {"iam": True},
                "cluster_identifier_from_host.cn-north-1",
            ),
            # test with AWS China region endpoint (serverless)
            (
                "workgroup-name.account-id.cn-northwest-1.redshift-serverless.amazonaws.com.cn",
                {"iam": True},
                "workgroup-name.cn-northwest-1",
            ),
        ],
    )
    def test_get_openlineage_redshift_authority_part(
        self,
        connection_host,
        connection_extra,
        expected_identity,
    ):
        self.connection.host = connection_host
        self.connection.extra = json.dumps(connection_extra)

        assert f"{expected_identity}:{LOGIN_PORT}" == self.db_hook._get_openlineage_redshift_authority_part(
            self.connection
        )


class TestRedshiftSQLHookPrimaryKey:
    @pytest.mark.parametrize(
        ("schema", "expected_schema_filter", "expected_parameters"),
        [
            pytest.param("schema", "kcu.table_schema = %s", ("schema", "table"), id="schema_given"),
            # With schema=None the bare table name resolves through the search_path, and a NULL
            # bind would never match kcu.table_schema.
            pytest.param(None, "pg_catalog.pg_table_is_visible(c.oid)", ("table",), id="schema_none"),
        ],
    )
    @mock.patch.object(RedshiftSQLHook, "get_records")
    def test_get_table_primary_key(
        self, mock_get_records, schema, expected_schema_filter, expected_parameters
    ):
        mock_get_records.return_value = [("id",), ("tenant",)]

        assert RedshiftSQLHook().get_table_primary_key("table", schema) == ["id", "tenant"]

        sql, parameters = mock_get_records.call_args.args
        assert expected_schema_filter in sql
        assert "kcu.table_name = %s" in sql
        assert parameters == expected_parameters


class TestRedshiftSQLHookLineage:
    def setup_method(self):
        self.cur = mock.MagicMock(rowcount=0)
        self.conn = mock.MagicMock()
        self.conn.cursor.return_value = self.cur
        conn = self.conn

        class UnitTestRedshiftSQLHook(RedshiftSQLHook):
            conn_name_attr = "test_conn_id"

            def get_conn(self):
                return conn

        self.db_hook = UnitTestRedshiftSQLHook()
        self.db_hook.get_connection = mock.Mock(
            return_value=Connection(
                conn_type="redshift",
                login=LOGIN_USER,
                password=LOGIN_PASSWORD,
                host=LOGIN_HOST,
                port=LOGIN_PORT,
                schema=LOGIN_SCHEMA,
            )
        )

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    def test_run_hook_lineage(self, mock_send_lineage):
        statement = "SELECT 1"

        self.db_hook.run(statement)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == statement
        assert call_kw["sql_parameters"] is None
        assert call_kw["cur"] is self.cur

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    def test_insert_rows_hook_lineage(self, mock_send_lineage):
        table = "table"
        rows = [("hello",), ("world",)]

        self.db_hook.insert_rows(table, rows)

        mock_send_lineage.assert_called()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == "INSERT INTO table  VALUES (%s)"
        assert call_kw["row_count"] == 2

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df", autospec=True)
    def test_get_df_hook_lineage(self, mock_get_pandas_df, mock_send_lineage):
        sql = "SELECT 1"
        parameters = ("x",)
        self.db_hook.get_df(sql, parameters=parameters)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters

    @mock.patch("airflow.providers.common.sql.hooks.sql.send_sql_hook_lineage", autospec=True)
    @mock.patch("airflow.providers.common.sql.hooks.sql.DbApiHook._get_pandas_df_by_chunks", autospec=True)
    def test_get_df_by_chunks_hook_lineage(self, mock_get_pandas_df_by_chunks, mock_send_lineage):
        sql = "SELECT 1"
        parameters = ("x",)
        self.db_hook.get_df_by_chunks(sql, parameters=parameters, chunksize=1)

        mock_send_lineage.assert_called_once()
        call_kw = mock_send_lineage.call_args.kwargs
        assert call_kw["context"] is self.db_hook
        assert call_kw["sql"] == sql
        assert call_kw["sql_parameters"] == parameters
