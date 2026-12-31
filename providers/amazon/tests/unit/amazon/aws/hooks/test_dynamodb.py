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

import uuid
from unittest import mock
from unittest.mock import ANY

import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from airflow.providers.amazon.aws.hooks.dynamodb import DynamoDBHook
from airflow.providers.common.compat.sdk import AirflowException

TEST_IMPORT_ARN = "arn:aws:dynamodb:us-east-1:255683865591:table/test-table/import/01662190284205-aa94decf"


class TestDynamoDBHook:
    @mock_aws
    def test_get_conn_returns_a_boto3_connection(self):
        hook = DynamoDBHook(aws_conn_id="aws_default")
        conn = hook.get_conn()
        assert conn is not None
        assert conn.__class__.__name__ == "dynamodb.ServiceResource"

    @mock_aws
    def test_get_client_from_dynamodb_ressource(self):
        hook = DynamoDBHook(aws_conn_id="aws_default")
        client = hook.client
        assert client.__class__.__name__ == "DynamoDB"

    @mock_aws
    def test_insert_batch_items_dynamodb_table(self):
        hook = DynamoDBHook(
            aws_conn_id="aws_default", table_name="test_airflow", table_keys=["id"], region_name="us-east-1"
        )

        # this table needs to be created in production
        hook.get_conn().create_table(
            TableName="test_airflow",
            KeySchema=[
                {"AttributeName": "id", "KeyType": "HASH"},
            ],
            AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
        )

        table = hook.get_conn().Table("test_airflow")

        items = [{"id": str(uuid.uuid4()), "name": "airflow"} for _ in range(10)]

        hook.write_batch_data(items)

        table.meta.client.get_waiter("table_exists").wait(TableName="test_airflow")
        assert table.item_count == 10

    @mock.patch("pathlib.Path.exists", return_value=True, autospec=True)
    def test_waiter_path_generated_from_resource_type(self, _):
        hook = DynamoDBHook(aws_conn_id="aws_default")
        path = hook.waiter_path
        assert path.as_uri().endswith("/airflow/providers/amazon/aws/waiters/dynamodb.json")

    @pytest.mark.parametrize(
        ("response", "status", "error"),
        [
            pytest.param(
                {"ImportTableDescription": {"ImportStatus": "COMPLETED"}}, "COMPLETED", False, id="complete"
            ),
            pytest.param(
                {
                    "ImportTableDescription": {
                        "ImportStatus": "CANCELLING",
                        "FailureCode": "Failure1",
                        "FailureMessage": "Message",
                    }
                },
                "CANCELLING",
                True,
                id="cancel",
            ),
            pytest.param(
                {"ImportTableDescription": {"ImportStatus": "IN_PROGRESS"}},
                "IN_PROGRESS",
                False,
                id="progress",
            ),
        ],
    )
    @mock.patch("botocore.client.BaseClient._make_api_call", autospec=True)
    def test_get_s3_import_status(self, mock_make_api_call, response, status, error):
        mock_make_api_call.return_value = response
        hook = DynamoDBHook(aws_conn_id="aws_default")
        sta, code, msg = hook.get_import_status(import_arn=TEST_IMPORT_ARN)
        mock_make_api_call.assert_called_once_with(ANY, "DescribeImport", {"ImportArn": TEST_IMPORT_ARN})
        assert sta == status
        if error:
            assert code == "Failure1"
            assert msg == "Message"
        else:
            assert code is None
            assert msg is None

    @pytest.mark.parametrize(
        ("effect", "error"),
        [
            pytest.param(
                ClientError(
                    error_response={"Error": {"Message": "Error message", "Code": "GeneralException"}},
                    operation_name="UnitTest",
                ),
                ClientError,
                id="general-exception",
            ),
            pytest.param(
                ClientError(
                    error_response={"Error": {"Message": "Error message", "Code": "ImportNotFoundException"}},
                    operation_name="UnitTest",
                ),
                AirflowException,
                id="not-found-exception",
            ),
        ],
    )
    @mock.patch("botocore.client.BaseClient._make_api_call", autospec=True)
    def test_get_s3_import_status_with_error(self, mock_make_api_call, effect, error):
        mock_make_api_call.side_effect = effect
        hook = DynamoDBHook(aws_conn_id="aws_default")
        with pytest.raises(error):
            hook.get_import_status(import_arn=TEST_IMPORT_ARN)

    def test_hook_has_import_waiters(self):
        hook = DynamoDBHook(aws_conn_id="aws_default")
        waiter = hook.get_waiter("import_table")
        assert waiter is not None

    @mock_aws
    def test_get_item_returns_item(self):
        hook = DynamoDBHook(aws_conn_id="aws_default", region_name="us-east-1")
        hook.get_conn().create_table(
            TableName="test_get",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        hook.get_conn().Table("test_get").put_item(Item={"pk": "abc", "status": "pending"})

        item = hook.get_item("test_get", {"pk": "abc"})
        assert item == {"pk": "abc", "status": "pending"}

    @mock_aws
    def test_get_item_returns_none_when_missing(self):
        hook = DynamoDBHook(aws_conn_id="aws_default", region_name="us-east-1")
        hook.get_conn().create_table(
            TableName="test_get_missing",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        assert hook.get_item("test_get_missing", {"pk": "does-not-exist"}) is None

    @mock_aws
    def test_put_item(self):
        hook = DynamoDBHook(aws_conn_id="aws_default", region_name="us-east-1")
        hook.get_conn().create_table(
            TableName="test_put",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        hook.put_item("test_put", {"pk": "xyz", "value": "hello"})
        item = hook.get_item("test_put", {"pk": "xyz"})
        assert item == {"pk": "xyz", "value": "hello"}

    @mock_aws
    def test_update_item(self):
        hook = DynamoDBHook(aws_conn_id="aws_default", region_name="us-east-1")
        hook.get_conn().create_table(
            TableName="test_update",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        hook.put_item("test_update", {"pk": "u1", "status": "pending"})
        updated = hook.update_item(
            table_name="test_update",
            key={"pk": "u1"},
            update_expression="SET #s = :s",
            expression_attribute_values={":s": "approved"},
            expression_attribute_names={"#s": "status"},
        )
        assert updated["status"] == "approved"

    @mock_aws
    def test_delete_item(self):
        hook = DynamoDBHook(aws_conn_id="aws_default", region_name="us-east-1")
        hook.get_conn().create_table(
            TableName="test_delete",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        hook.put_item("test_delete", {"pk": "d1", "data": "some-value"})
        deleted = hook.delete_item("test_delete", {"pk": "d1"})
        assert deleted == {"pk": "d1", "data": "some-value"}
        assert hook.get_item("test_delete", {"pk": "d1"}) is None

    @mock_aws
    def test_query(self):
        from boto3.dynamodb.conditions import Key

        hook = DynamoDBHook(aws_conn_id="aws_default", region_name="us-east-1")
        hook.get_conn().create_table(
            TableName="test_query",
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
            ],
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )
        table = hook.get_conn().Table("test_query")
        table.put_item(Item={"pk": "p1", "sk": "2024-01", "val": "a"})
        table.put_item(Item={"pk": "p1", "sk": "2024-02", "val": "b"})
        table.put_item(Item={"pk": "p2", "sk": "2024-01", "val": "c"})

        items = hook.query(table_name="test_query", key_condition_expression=Key("pk").eq("p1"))
        assert len(items) == 2
        assert all(i["pk"] == "p1" for i in items)
