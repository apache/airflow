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

from unittest.mock import AsyncMock, MagicMock

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError

from airflow.providers.amazon.aws.exceptions import SqsDeleteMessagesError

from tests_common.test_utils.common_msg_queue import (
    collect_queue_param_deprecation_warning,
    mark_common_msg_queue_test,
)
from unit.amazon.aws.utils.boto_specs import get_client_class

USED_FIXTURES = [collect_queue_param_deprecation_warning]

TEST_SQS_QUEUE = "test-sqs-queue"
TEST_AWS_CONN_ID = "test-aws-conn-id"
TEST_MAX_MESSAGES = 1
TEST_NUM_BATCHES = 1
TEST_WAIT_TIME_SECONDS = 1
TEST_VISIBILITY_TIMEOUT = 1
TEST_MESSAGE_FILTERING_MATCH_VALUES = "test"
TEST_MESSAGE_FILTERING_CONFIG = "test-message-filtering-config"
TEST_DELETE_MESSAGE_ON_RECEPTION = False
TEST_WAITER_DELAY = 1
TEST_REGION_NAME = "eu-central-1"
TEST_VERIFY = True
TEST_BOTOCORE_CONFIG = {"region_name": "us-east-1"}


def _throttled():
    """A delete call that SQS rejects as a whole, so it deleted none of the chunk."""
    return ClientError({"Error": {"Code": "RequestThrottled", "Message": "throttled"}}, "DeleteMessageBatch")


def _retried_then_throttled():
    """A delete call that botocore retried, so an earlier attempt may have deleted the chunk."""
    return ClientError(
        {
            "Error": {"Code": "ThrottlingException", "Message": "throttled"},
            "ResponseMetadata": {"RetryAttempts": 2},
        },
        "DeleteMessageBatch",
    )


class TestSqsTriggers:
    @pytest.fixture(autouse=True)
    def _setup_test_cases(self, cleanup_providers_manager):
        from airflow.providers.amazon.aws.triggers.sqs import SqsSensorTrigger

        self.sqs_trigger = SqsSensorTrigger(
            sqs_queue=TEST_SQS_QUEUE,
            aws_conn_id=TEST_AWS_CONN_ID,
            max_messages=TEST_MAX_MESSAGES,
            num_batches=TEST_NUM_BATCHES,
            wait_time_seconds=TEST_WAIT_TIME_SECONDS,
            visibility_timeout=TEST_VISIBILITY_TIMEOUT,
            message_filtering="literal",
            message_filtering_match_values=TEST_MESSAGE_FILTERING_MATCH_VALUES,
            message_filtering_config=TEST_MESSAGE_FILTERING_CONFIG,
            delete_message_on_reception=TEST_DELETE_MESSAGE_ON_RECEPTION,
            waiter_delay=TEST_WAITER_DELAY,
            region_name=TEST_REGION_NAME,
            verify=TEST_VERIFY,
            botocore_config=TEST_BOTOCORE_CONFIG,
        )

    @pytest.mark.asyncio
    async def test_poke(self):
        mock_client = MagicMock(spec=get_client_class("sqs"))
        message = {
            "MessageId": "test_message_id",
            "Body": "test",
        }
        mock_response = {
            "Messages": [message],
        }
        mock_client.receive_message = AsyncMock(spec=["__call__"], return_value=mock_response)
        messages = await self.sqs_trigger.poke(client=mock_client)
        assert messages[0] == message

    @pytest.mark.asyncio
    async def test_poke_filtered_message(self):
        mock_client = MagicMock(spec=get_client_class("sqs"))
        message = {
            "MessageId": "test_message_id",
            "Body": "This will be filtered out",
        }
        mock_response = {
            "Messages": [message],
        }
        mock_client.receive_message = AsyncMock(spec=["__call__"], return_value=mock_response)
        messages = await self.sqs_trigger.poke(client=mock_client)
        assert len(messages) == 0

    @pytest.mark.asyncio
    async def test_poke_no_messages(self):
        mock_client = MagicMock(spec=get_client_class("sqs"))
        mock_response = {"Messages": []}
        mock_client.receive_message = AsyncMock(spec=["__call__"], return_value=mock_response)
        messages = await self.sqs_trigger.poke(client=mock_client)
        assert len(messages) == 0

    @pytest.mark.asyncio
    async def test_poke_keeps_earlier_batches_when_a_later_receive_fails(self):
        self.sqs_trigger.num_batches = 2
        self.sqs_trigger.delete_message_on_reception = True
        self.sqs_trigger.message_filtering = None
        mock_client = AsyncMock(spec=["receive_message", "delete_message_batch"])
        message = {"MessageId": "1", "ReceiptHandle": "handle-1", "Body": "test"}
        mock_client.receive_message = AsyncMock(
            spec=["__call__"], side_effect=[{"Messages": [message]}, RuntimeError("throttled")]
        )
        mock_client.delete_message_batch = AsyncMock(
            spec=["__call__"], return_value={"Successful": [{"Id": "1"}]}
        )

        with pytest.raises(RuntimeError, match="throttled"):
            await self.sqs_trigger.poke(client=mock_client)

        mock_client.delete_message_batch.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_poke_deletes_unique_messages_with_latest_receipt_handles(self):
        self.sqs_trigger.num_batches = 2
        self.sqs_trigger.delete_message_on_reception = True
        self.sqs_trigger.message_filtering = None
        mock_client = AsyncMock(spec=["receive_message", "delete_message_batch"])
        first = {"MessageId": "1", "ReceiptHandle": "handle-1", "Body": "a"}
        second = {"MessageId": "2", "ReceiptHandle": "handle-2", "Body": "b"}
        redelivered = {**first, "ReceiptHandle": "handle-1-new"}
        mock_client.receive_message = AsyncMock(
            spec=["__call__"], side_effect=[{"Messages": [first]}, {"Messages": [redelivered, second]}]
        )
        mock_client.delete_message_batch = AsyncMock(
            spec=["__call__"], return_value={"Successful": [{"Id": "1"}, {"Id": "2"}], "Failed": []}
        )

        messages = await self.sqs_trigger.poke(client=mock_client)

        assert messages == [redelivered, second]
        assert [call[0] for call in mock_client.mock_calls] == [
            "receive_message",
            "receive_message",
            "delete_message_batch",
        ]
        mock_client.delete_message_batch.assert_awaited_once_with(
            QueueUrl=self.sqs_trigger.sqs_queue,
            Entries=[
                {"Id": "1", "ReceiptHandle": "handle-1-new"},
                {"Id": "2", "ReceiptHandle": "handle-2"},
            ],
        )

    def _client_for(self, received, deletes):
        self.sqs_trigger.num_batches = len(received)
        self.sqs_trigger.delete_message_on_reception = True
        self.sqs_trigger.message_filtering = None
        mock_client = AsyncMock(spec=["receive_message", "delete_message_batch"])
        mock_client.receive_message = AsyncMock(
            spec=["__call__"], side_effect=[{"Messages": batch} for batch in received]
        )
        mock_client.delete_message_batch = AsyncMock(spec=["__call__"], side_effect=deletes)
        return mock_client

    @pytest.mark.asyncio
    async def test_poke_leaves_out_messages_whose_delete_failed(self, caplog):
        messages = [{"MessageId": str(i), "ReceiptHandle": f"handle-{i}", "Body": "test"} for i in range(2)]
        failed = {"Id": "1", "SenderFault": True, "Code": "ReceiptHandleIsInvalid", "Message": "expired"}
        mock_client = self._client_for([messages], [{"Successful": [{"Id": "0"}], "Failed": [failed]}])

        assert await self.sqs_trigger.poke(client=mock_client) == [messages[0]]
        assert "ReceiptHandleIsInvalid" in caplog.text

    @pytest.mark.asyncio
    async def test_poke_keeps_deleted_messages_when_a_later_delete_fails(self, caplog):
        messages = [{"MessageId": str(i), "ReceiptHandle": f"handle-{i}", "Body": "test"} for i in range(11)]
        deleted = {"Successful": [{"Id": str(i)} for i in range(10)], "Failed": []}
        mock_client = self._client_for([messages[:10], messages[10:]], [deleted, _throttled()])

        assert await self.sqs_trigger.poke(client=mock_client) == messages[:10]
        assert "throttled" in caplog.text

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(ReadTimeoutError(endpoint_url=TEST_SQS_QUEUE), id="read-timeout"),
            pytest.param(EndpointConnectionError(endpoint_url=TEST_SQS_QUEUE), id="connection-error"),
            pytest.param(_retried_then_throttled(), id="retried-then-throttled"),
        ],
    )
    @pytest.mark.asyncio
    async def test_poke_keeps_messages_when_the_delete_outcome_is_unknown(self, error, caplog):
        messages = [{"MessageId": str(i), "ReceiptHandle": f"handle-{i}", "Body": "test"} for i in range(11)]
        mock_client = self._client_for(
            [messages[:10], messages[10:]], [error, {"Successful": [{"Id": "10"}], "Failed": []}]
        )

        assert await self.sqs_trigger.poke(client=mock_client) == messages
        assert "SQS may have deleted them" in caplog.text

    @pytest.mark.parametrize(
        "first_delete",
        [
            pytest.param(_throttled(), id="call-raises"),
            pytest.param(
                {
                    "Successful": [],
                    "Failed": [
                        {"Id": str(i), "SenderFault": True, "Code": "ReceiptHandleIsInvalid"}
                        for i in range(10)
                    ],
                },
                id="every-entry-fails",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_poke_still_deletes_later_chunks_when_the_first_delete_fails(self, first_delete):
        messages = [{"MessageId": str(i), "ReceiptHandle": f"handle-{i}", "Body": "test"} for i in range(11)]
        mock_client = self._client_for(
            [messages[:10], messages[10:]], [first_delete, {"Successful": [{"Id": "10"}], "Failed": []}]
        )

        assert await self.sqs_trigger.poke(client=mock_client) == messages[10:]
        assert mock_client.delete_message_batch.call_count == 2

    @pytest.mark.parametrize(
        ("count", "deletes"),
        [
            pytest.param(1, [_throttled()], id="call-raises"),
            pytest.param(
                1,
                [{"Successful": [], "Failed": [{"Id": "0", "SenderFault": True, "Code": "Denied"}]}],
                id="every-entry-fails",
            ),
            pytest.param(
                11,
                [_throttled(), {"Successful": [], "Failed": [{"Id": "10", "Code": "Denied"}]}],
                id="every-chunk-fails",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_poke_raises_when_no_message_is_deleted(self, count, deletes):
        messages = [
            {"MessageId": str(i), "ReceiptHandle": f"handle-{i}", "Body": "test"} for i in range(count)
        ]
        mock_client = self._client_for([messages], deletes)

        with pytest.raises(SqsDeleteMessagesError, match=f"Could not delete any of the {count} SQS messages"):
            await self.sqs_trigger.poke(client=mock_client)
        assert mock_client.delete_message_batch.call_count == len(deletes)


@mark_common_msg_queue_test
class TestMessageQueueTrigger:
    @pytest.mark.usefixtures("collect_queue_param_deprecation_warning")
    def test_provider_integrations_with_queue_param(self, cleanup_providers_manager):
        queue = "https://sqs.us-east-1.amazonaws.com/0123456789/Test"
        from airflow.providers.amazon.aws.triggers.sqs import SqsSensorTrigger
        from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger

        trigger = MessageQueueTrigger(queue=queue)
        assert isinstance(trigger.trigger, SqsSensorTrigger)

    def test_provider_integrations_with_scheme_param(self, cleanup_providers_manager):
        from airflow.providers.amazon.aws.triggers.sqs import SqsSensorTrigger
        from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger

        trigger = MessageQueueTrigger(
            scheme="sqs", sqs_queue="https://sqs.us-east-1.amazonaws.com/0123456789/Test"
        )
        assert isinstance(trigger.trigger, SqsSensorTrigger)
