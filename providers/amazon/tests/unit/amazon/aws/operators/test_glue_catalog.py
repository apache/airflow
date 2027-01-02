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

from unittest import mock
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.operators.glue_catalog import (
    GlueCatalogBatchDeletePartitionOperator,
    GlueCatalogCreateDatabaseOperator,
    GlueCatalogCreatePartitionOperator,
    GlueCatalogCreateTableOperator,
    GlueCatalogCreateTableOptimizerOperator,
    GlueCatalogDeleteDatabaseOperator,
    GlueCatalogDeleteTableOperator,
    GlueCatalogUpdateTableOptimizerOperator,
)

from unit.amazon.aws.utils.boto_specs import get_client_class
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

DB_NAME = "test_database"


class TestGlueCatalogCreateDatabaseOperator:
    def test_execute(self):
        op = GlueCatalogCreateDatabaseOperator(
            task_id="create_db",
            database_name=DB_NAME,
        )
        mock_conn = MagicMock(spec=get_client_class("glue"))
        op.hook.conn = mock_conn

        result = op.execute({})

        mock_conn.create_database.assert_called_once_with(DatabaseInput={"Name": DB_NAME})
        assert result == DB_NAME

    def test_execute_with_all_params(self):
        op = GlueCatalogCreateDatabaseOperator(
            task_id="create_db",
            database_name=DB_NAME,
            description="Test database",
            location_uri="s3://my-bucket/db/",
            parameters={"key": "value"},
            catalog_id="123456789012",
            tags={"env": "test"},
        )
        mock_conn = MagicMock(spec=get_client_class("glue"))
        op.hook.conn = mock_conn

        result = op.execute({})

        mock_conn.create_database.assert_called_once_with(
            DatabaseInput={
                "Name": DB_NAME,
                "Description": "Test database",
                "LocationUri": "s3://my-bucket/db/",
                "Parameters": {"key": "value"},
            },
            CatalogId="123456789012",
            Tags={"env": "test"},
        )
        assert result == DB_NAME

    def test_execute_skip_existing(self):
        op = GlueCatalogCreateDatabaseOperator(
            task_id="create_db",
            database_name=DB_NAME,
            if_exists="skip",
        )
        mock_conn = MagicMock(spec=get_client_class("glue"))
        mock_conn.create_database.side_effect = ClientError(
            {"Error": {"Code": "AlreadyExistsException", "Message": "Already exists"}},
            "CreateDatabase",
        )
        op.hook.conn = mock_conn

        result = op.execute({})

        assert result == DB_NAME

    def test_template_fields(self):
        op = GlueCatalogCreateDatabaseOperator(
            task_id="test",
            database_name=DB_NAME,
        )
        validate_template_fields(op)


class TestGlueCatalogDeleteDatabaseOperator:
    def test_execute(self):
        op = GlueCatalogDeleteDatabaseOperator(
            task_id="delete_db",
            database_name=DB_NAME,
        )
        mock_conn = MagicMock(spec=get_client_class("glue"))
        op.hook.conn = mock_conn

        op.execute({})

        mock_conn.delete_database.assert_called_once_with(Name=DB_NAME)

    def test_execute_with_catalog_id(self):
        op = GlueCatalogDeleteDatabaseOperator(
            task_id="delete_db",
            database_name=DB_NAME,
            catalog_id="123456789012",
        )
        mock_conn = MagicMock(spec=get_client_class("glue"))
        op.hook.conn = mock_conn

        op.execute({})

        mock_conn.delete_database.assert_called_once_with(
            Name=DB_NAME,
            CatalogId="123456789012",
        )

    def test_template_fields(self):
        op = GlueCatalogDeleteDatabaseOperator(
            task_id="test",
            database_name=DB_NAME,
        )
        validate_template_fields(op)


TABLE_NAME = "test_table"
TABLE_INPUT = {
    "StorageDescriptor": {
        "Columns": [{"Name": "id", "Type": "int"}, {"Name": "name", "Type": "string"}],
        "Location": "s3://bucket/path/",
        "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
        "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
        "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"},
    },
    "TableType": "EXTERNAL_TABLE",
}


class TestGlueCatalogCreateTableOperator:
    def setup_method(self):
        self.operator = GlueCatalogCreateTableOperator(
            task_id="create_table",
            database_name=DB_NAME,
            table_name=TABLE_NAME,
            table_input=TABLE_INPUT,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute(self, mock_conn):

        result = self.operator.execute({})

        call_kwargs = mock_conn.create_table.call_args[1]
        assert call_kwargs["DatabaseName"] == DB_NAME
        assert call_kwargs["TableInput"]["Name"] == TABLE_NAME
        assert result == TABLE_NAME

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute_skip_existing(self, mock_conn):
        mock_conn.create_table.side_effect = ClientError(
            {"Error": {"Code": "AlreadyExistsException", "Message": "Already exists"}},
            "CreateTable",
        )

        result = self.operator.execute({})
        assert result == TABLE_NAME

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute_fail_on_conflict(self, mock_conn):
        op = GlueCatalogCreateTableOperator(
            task_id="create_table",
            database_name=DB_NAME,
            table_name=TABLE_NAME,
            table_input=TABLE_INPUT,
            if_exists="fail",
        )
        mock_conn.create_table.side_effect = ClientError(
            {"Error": {"Code": "AlreadyExistsException", "Message": "Already exists"}},
            "CreateTable",
        )

        with pytest.raises(ClientError):
            op.execute({})

    def test_template_fields(self):
        validate_template_fields(self.operator)


class TestGlueCatalogDeleteTableOperator:
    def setup_method(self):
        self.operator = GlueCatalogDeleteTableOperator(
            task_id="delete_table",
            database_name=DB_NAME,
            table_name=TABLE_NAME,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute(self, mock_conn):

        self.operator.execute({})

        mock_conn.delete_table.assert_called_once_with(DatabaseName=DB_NAME, Name=TABLE_NAME)

    def test_template_fields(self):
        validate_template_fields(self.operator)


PARTITION_INPUT = {"Values": ["2024-01-01"], "StorageDescriptor": {"Location": "s3://bucket/dt=2024-01-01/"}}


class TestGlueCatalogCreatePartitionOperator:
    def setup_method(self):
        self.operator = GlueCatalogCreatePartitionOperator(
            task_id="create_partition",
            database_name=DB_NAME,
            table_name=TABLE_NAME,
            partition_input=PARTITION_INPUT,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute(self, mock_conn):

        self.operator.execute({})

        mock_conn.create_partition.assert_called_once_with(
            DatabaseName=DB_NAME, TableName=TABLE_NAME, PartitionInput=PARTITION_INPUT
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute_skip_existing(self, mock_conn):
        mock_conn.create_partition.side_effect = ClientError(
            {"Error": {"Code": "AlreadyExistsException", "Message": "exists"}}, "CreatePartition"
        )

        self.operator.execute({})  # Should not raise

    def test_template_fields(self):
        validate_template_fields(self.operator)


PARTITIONS_TO_DELETE = [{"Values": ["2024-01-01"]}, {"Values": ["2024-01-02"]}]


class TestGlueCatalogBatchDeletePartitionOperator:
    def setup_method(self):
        self.operator = GlueCatalogBatchDeletePartitionOperator(
            task_id="batch_delete_partition",
            database_name=DB_NAME,
            table_name=TABLE_NAME,
            partitions_to_delete=PARTITIONS_TO_DELETE,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute(self, mock_conn):
        mock_conn.batch_delete_partition.return_value = {"Errors": []}

        result = self.operator.execute({})

        mock_conn.batch_delete_partition.assert_called_once_with(
            DatabaseName=DB_NAME, TableName=TABLE_NAME, PartitionsToDelete=PARTITIONS_TO_DELETE
        )
        assert result == []

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute_with_not_found_errors(self, mock_conn):
        """EntityNotFoundException is expected (idempotent delete) and should not raise."""
        errors = [
            {"PartitionValues": ["2024-01-01"], "ErrorDetail": {"ErrorCode": "EntityNotFoundException"}}
        ]
        mock_conn.batch_delete_partition.return_value = {"Errors": errors}

        result = self.operator.execute({})
        assert result == errors

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("glue"))
    def test_execute_with_real_errors(self, mock_conn):
        """Non-EntityNotFoundException errors should raise RuntimeError."""
        errors = [
            {"PartitionValues": ["2024-01-01"], "ErrorDetail": {"ErrorCode": "InternalServiceException"}}
        ]
        mock_conn.batch_delete_partition.return_value = {"Errors": errors}

        with pytest.raises(RuntimeError, match="Failed to delete 1 partition"):
            self.operator.execute({})

    def test_template_fields(self):
        validate_template_fields(self.operator)


class TestGlueCatalogCreateTableOptimizerOperator:
    def create_operator(self, optimizer_type="compaction", **kwargs):
        op = GlueCatalogCreateTableOptimizerOperator(
            task_id="create_optimizer",
            catalog_id="123456789012",
            database_name=DB_NAME,
            table_name="events",
            optimizer_type=optimizer_type,
            table_optimizer_configuration={"roleArn": "{{ params.role }}", "enabled": True},
            **kwargs,
        )
        op.hook.conn = MagicMock(spec=get_client_class("glue"))
        return op

    @pytest.mark.parametrize("optimizer_type", ["compaction", "retention", "orphan_file_deletion"])
    def test_execute(self, optimizer_type):
        operator = self.create_operator(optimizer_type)
        role = "arn:aws:iam::123456789012:role/optimizer"
        operator.render_template_fields({"params": {"role": role}})
        assert operator.execute({}) is None
        operator.hook.conn.create_table_optimizer.assert_called_once_with(
            CatalogId="123456789012",
            DatabaseName=DB_NAME,
            TableName="events",
            Type=optimizer_type,
            TableOptimizerConfiguration={"roleArn": role, "enabled": True},
        )

    @pytest.mark.parametrize(
        ("if_exists", "code"), [("fail", "AlreadyExistsException"), ("skip", "AccessDeniedException")]
    )
    def test_propagates_error(self, if_exists, code):
        operator = self.create_operator(if_exists=if_exists)
        operator.hook.conn.create_table_optimizer.side_effect = ClientError(
            {"Error": {"Code": code}}, "CreateTableOptimizer"
        )
        with pytest.raises(ClientError, match=code):
            operator.execute({})

    def test_template_fields(self):
        operator = self.create_operator()
        validate_template_fields(operator)
        assert set(operator.template_fields) == {
            "aws_conn_id",
            "region_name",
            "verify",
            "catalog_id",
            "database_name",
            "table_name",
            "optimizer_type",
            "table_optimizer_configuration",
        }

    def test_skips_existing_optimizer(self):
        operator = self.create_operator()
        operator.hook.conn.create_table_optimizer.side_effect = ClientError(
            {"Error": {"Code": "AlreadyExistsException"}}, "CreateTableOptimizer"
        )
        with mock.patch.object(operator.log, "warning", autospec=True) as warning:
            assert operator.execute({}) is None
        warning.assert_called_once_with(mock.ANY, "compaction", DB_NAME, "events")


class TestGlueCatalogUpdateTableOptimizerOperator:
    @pytest.mark.parametrize("optimizer_type", ["compaction", "retention", "orphan_file_deletion"])
    def test_execute(self, optimizer_type):
        operator = GlueCatalogUpdateTableOptimizerOperator(
            task_id="update_optimizer",
            catalog_id="{{ params.catalog_id }}",
            database_name="{{ params.database }}",
            table_name="{{ params.table }}",
            optimizer_type=optimizer_type,
            table_optimizer_configuration={"roleArn": "{{ params.role }}", "enabled": False},
        )
        operator.hook.conn = MagicMock(spec=get_client_class("glue"))
        role = "arn:aws:iam::123456789012:role/optimizer"
        operator.render_template_fields(
            {"params": {"catalog_id": "123456789012", "database": DB_NAME, "table": "events", "role": role}}
        )

        assert operator.execute({}) is None
        operator.hook.conn.update_table_optimizer.assert_called_once_with(
            CatalogId="123456789012",
            DatabaseName=DB_NAME,
            TableName="events",
            Type=optimizer_type,
            TableOptimizerConfiguration={"roleArn": role, "enabled": False},
        )
