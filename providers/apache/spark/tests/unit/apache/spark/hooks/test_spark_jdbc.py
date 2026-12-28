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

from unittest.mock import patch

import pytest

from airflow.models import Connection
from airflow.providers.apache.spark.hooks.spark_jdbc import SparkJDBCHook


class TestSparkJDBCHook:
    _config = {
        "cmd_type": "spark_to_jdbc",
        "jdbc_table": "tableMcTableFace",
        "jdbc_driver": "org.postgresql.Driver",
        "metastore_table": "hiveMcHiveFace",
        "jdbc_truncate": False,
        "save_mode": "append",
        "save_format": "parquet",
        "batch_size": 100,
        "fetch_size": 200,
        "num_partitions": 10,
        "partition_column": "columnMcColumnFace",
        "lower_bound": "10",
        "upper_bound": "20",
        "create_table_column_types": "columnMcColumnFace INTEGER(100), name CHAR(64),comments VARCHAR(1024)",
    }

    # this config is invalid because if one of [partitionColumn, lowerBound, upperBound]
    # is set, all the options must be enabled (enforced by Spark)
    _invalid_config = {
        "cmd_type": "spark_to_jdbc",
        "jdbc_table": "tableMcTableFace",
        "jdbc_driver": "org.postgresql.Driver",
        "metastore_table": "hiveMcHiveFace",
        "jdbc_truncate": False,
        "save_mode": "append",
        "save_format": "parquet",
        "batch_size": 100,
        "fetch_size": 200,
        "num_partitions": 10,
        "partition_column": "columnMcColumnFace",
        "upper_bound": "20",
        "create_table_column_types": "columnMcColumnFace INTEGER(100), name CHAR(64),comments VARCHAR(1024)",
    }

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="spark-default",
                conn_type="spark",
                host="yarn://yarn-master",
                extra='{"queue": "root.etl", "deploy-mode": "cluster"}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id="spark_other",
                conn_type="spark",
                host="spark://other-master:7077",
            )
        )
        create_connection_without_db(
            Connection(
                conn_id="jdbc-default",
                conn_type="postgres",
                host="localhost",
                schema="default",
                port=5432,
                login="user",
                password="supersecret",
                extra='{"conn_prefix":"jdbc:postgresql://"}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id="jdbc-invalid-host",
                conn_type="postgres",
                host="localhost/test",
                schema="default",
                port=5432,
                login="user",
                password="supersecret",
                extra='{"conn_prefix":"jdbc:postgresql://"}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id="jdbc-invalid-schema",
                conn_type="postgres",
                host="localhost",
                schema="default?test=",
                port=5432,
                login="user",
                password="supersecret",
                extra='{"conn_prefix":"jdbc:postgresql://"}',
            )
        )
        create_connection_without_db(
            Connection(
                conn_id="jdbc-invalid-extra-conn-prefix",
                conn_type="postgres",
                host="localhost",
                schema="default",
                port=5432,
                login="user",
                password="supersecret",
                extra='{"conn_prefix":"jdbc:mysql://some_host:8085/test?some_query_param=true#"}',
            )
        )

    @pytest.mark.db_test
    def test_jdbc_hook_uses_spark_conn_id(self):
        hook = SparkJDBCHook(spark_conn_id="spark_other", jdbc_conn_id="jdbc-default")

        assert hook._connection["master"] == "spark://other-master:7077"
        assert hook._build_spark_common_args()[:2] == ["--master", "spark://other-master:7077"]

    @pytest.mark.db_test
    def test_jdbc_hook_passes_keytab_and_principal(self):
        hook = SparkJDBCHook(
            spark_conn_id="spark-default",
            jdbc_conn_id="jdbc-default",
            keytab="/etc/user.keytab",
            principal="user@EXAMPLE.COM",
        )

        args = hook._build_spark_common_args()
        assert args[args.index("--keytab") + 1] == "/etc/user.keytab"
        assert args[args.index("--principal") + 1] == "user@EXAMPLE.COM"

    @pytest.mark.db_test
    def test_krb5ccache_does_not_resolve_principal_from_config(self, monkeypatch):
        monkeypatch.setenv("KRB5CCNAME", "/tmp/krb5cc_test")
        hook = SparkJDBCHook(jdbc_conn_id="jdbc-default", use_krb5ccache=True)

        assert hook._principal is None
        assert "--principal" not in hook._build_spark_common_args()

    @pytest.mark.db_test
    def test_resolve_jdbc_connection(self):
        # Given
        hook = SparkJDBCHook(jdbc_conn_id="jdbc-default")
        expected_connection = {
            "url": "localhost:5432",
            "schema": "default",
            "conn_prefix": "jdbc:postgresql://",
            "user": "user",
            "password": "supersecret",
        }

        # When
        connection = hook._resolve_jdbc_connection()

        # Then
        assert connection == expected_connection

    @pytest.mark.db_test
    def test_build_jdbc_arguments(self):
        # Given
        hook = SparkJDBCHook(**self._config)

        # When
        cmd = hook._build_jdbc_application_arguments(hook._resolve_jdbc_connection())

        # Then
        expected_jdbc_arguments = [
            "-cmdType",
            "spark_to_jdbc",
            "-url",
            "jdbc:postgresql://localhost:5432/default",
            "-user",
            "user",
            "-password",
            "supersecret",
            "-metastoreTable",
            "hiveMcHiveFace",
            "-jdbcTable",
            "tableMcTableFace",
            "-jdbcDriver",
            "org.postgresql.Driver",
            "-batchsize",
            "100",
            "-fetchsize",
            "200",
            "-numPartitions",
            "10",
            "-partitionColumn",
            "columnMcColumnFace",
            "-lowerBound",
            "10",
            "-upperBound",
            "20",
            "-saveMode",
            "append",
            "-saveFormat",
            "parquet",
            "-createTableColumnTypes",
            "columnMcColumnFace INTEGER(100), name CHAR(64),comments VARCHAR(1024)",
        ]
        assert expected_jdbc_arguments == cmd

    @pytest.mark.db_test
    def test_build_jdbc_arguments_invalid(self):
        # Given
        hook = SparkJDBCHook(**self._invalid_config)

        # Expect Exception
        hook._build_jdbc_application_arguments(hook._resolve_jdbc_connection())

    @pytest.mark.db_test
    def test_invalid_host(self):
        with pytest.raises(ValueError, match="host should not contain a"):
            SparkJDBCHook(jdbc_conn_id="jdbc-invalid-host", **self._config)

    @pytest.mark.db_test
    def test_invalid_schema(self):
        with pytest.raises(ValueError, match="schema should not contain a"):
            SparkJDBCHook(jdbc_conn_id="jdbc-invalid-schema", **self._config)

    @pytest.mark.db_test
    @patch("airflow.providers.apache.spark.hooks.spark_submit.SparkSubmitHook.submit", autospec=True)
    def test_invalid_extra_conn_prefix(self, mock_submit):
        hook = SparkJDBCHook(jdbc_conn_id="jdbc-invalid-extra-conn-prefix", **self._config)
        with pytest.raises(ValueError, match="extra conn_prefix should not contain a"):
            hook.submit_jdbc_job()
