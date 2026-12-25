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

import asyncio
from collections.abc import AsyncIterator, Collection
from typing import TYPE_CHECKING, Any

from airflow.providers.amazon.aws.exceptions import SqsDeleteMessagesError
from airflow.providers.amazon.aws.hooks.sqs import SqsHook
from airflow.providers.amazon.aws.utils.sqs import (
    build_delete_entries,
    delete_was_rejected,
    extract_deleted_messages,
    process_response,
)
from airflow.providers.amazon.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.triggers.base import BaseEventTrigger, TriggerEvent
else:
    from airflow.triggers.base import (  # type: ignore
        BaseTrigger as BaseEventTrigger,
        TriggerEvent,
    )

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.base_aws import BaseAwsConnection
    from airflow.providers.amazon.aws.utils.sqs import MessageFilteringType


class SqsSensorTrigger(BaseEventTrigger):
    """
    Asynchronously get messages from an Amazon SQS queue and then delete the messages from the queue.

    :param sqs_queue: The SQS queue url
    :param aws_conn_id: AWS connection id
    :param max_messages: The maximum number of messages to retrieve for each poke (templated)
    :param num_batches: The number of times the sensor will call the SQS API to receive messages (default: 1)
    :param wait_time_seconds: The time in seconds to wait for receiving messages (default: 1 second)
    :param visibility_timeout: Visibility timeout, a period of time during which
        Amazon SQS prevents other consumers from receiving and processing the message.
    :param message_filtering: Specified how received messages should be filtered. Supported options are:
        `None` (no filtering, default), `'literal'` (message Body literal match) or `'jsonpath'`
        (message Body filtered using a JSONPath expression).
        You may add further methods by overriding the relevant class methods.
    :param message_filtering_match_values: Optional value/s for the message filter to match on.
        For example, with literal matching, if a message body matches any of the specified values
        then it is included. For JSONPath matching, the result of the JSONPath expression is used
        and may match any of the specified values.
    :param message_filtering_config: Additional configuration to pass to the message filter.
        For example with JSONPath filtering you can pass a JSONPath expression string here,
        such as `'foo[*].baz'`. Messages with a Body which does not match are ignored.
    :param delete_message_on_reception: Default to `True`, the messages are deleted from the queue
        as soon as being consumed. Otherwise, the messages remain in the queue after consumption and
        should be deleted manually. A message SQS refuses to delete stays in the queue and is left out, so
        it is received again later. If the delete call times out, loses its connection or fails after
        botocore retried it, the message is kept in the output, because SQS may already have deleted it.
    :param waiter_delay: The time in seconds to wait between calls to the SQS API to receive messages.
    """

    def __init__(
        self,
        sqs_queue: str,
        aws_conn_id: str | None = "aws_default",
        max_messages: int = 5,
        num_batches: int = 1,
        wait_time_seconds: int = 1,
        visibility_timeout: int | None = None,
        message_filtering: MessageFilteringType | None = None,
        message_filtering_match_values: Any = None,
        message_filtering_config: Any = None,
        delete_message_on_reception: bool = True,
        waiter_delay: int = 60,
        region_name: str | None = None,
        verify: bool | str | None = None,
        botocore_config: dict | None = None,
    ):
        self.sqs_queue = sqs_queue
        self.max_messages = max_messages
        self.num_batches = num_batches
        self.wait_time_seconds = wait_time_seconds
        self.visibility_timeout = visibility_timeout
        self.message_filtering = message_filtering
        self.delete_message_on_reception = delete_message_on_reception
        self.message_filtering_match_values = message_filtering_match_values
        self.message_filtering_config = message_filtering_config
        self.waiter_delay = waiter_delay

        self.aws_conn_id = aws_conn_id
        self.region_name = region_name
        self.verify = verify
        self.botocore_config = botocore_config

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            self.__class__.__module__ + "." + self.__class__.__qualname__,
            {
                "sqs_queue": self.sqs_queue,
                "aws_conn_id": self.aws_conn_id,
                "max_messages": self.max_messages,
                "num_batches": self.num_batches,
                "wait_time_seconds": self.wait_time_seconds,
                "visibility_timeout": self.visibility_timeout,
                "message_filtering": self.message_filtering,
                "delete_message_on_reception": self.delete_message_on_reception,
                "message_filtering_match_values": self.message_filtering_match_values,
                "message_filtering_config": self.message_filtering_config,
                "waiter_delay": self.waiter_delay,
                "region_name": self.region_name,
                "verify": self.verify,
                "botocore_config": self.botocore_config,
            },
        )

    @property
    def hook(self) -> SqsHook:
        return SqsHook(
            aws_conn_id=self.aws_conn_id,
            region_name=self.region_name,
            verify=self.verify,
            config=self.botocore_config,
        )

    async def poll_sqs(self, client: BaseAwsConnection) -> Collection:
        """
        Asynchronously poll SQS queue to retrieve messages.

        :param client: SQS connection
        :return: A list of messages retrieved from SQS
        """
        self.log.info("SqsSensor checking for message on queue: %s", self.sqs_queue)
        self.log.debug(
            "Polling SQS queue '%s' for up to %d message(s) with %d seconds wait time",
            self.sqs_queue,
            self.max_messages,
            self.wait_time_seconds,
        )

        receive_message_kwargs = {
            "QueueUrl": self.sqs_queue,
            "MaxNumberOfMessages": self.max_messages,
            "WaitTimeSeconds": self.wait_time_seconds,
        }
        if self.visibility_timeout is not None:
            receive_message_kwargs["VisibilityTimeout"] = self.visibility_timeout
            self.log.debug("Using visibility timeout: %d seconds", self.visibility_timeout)

        response = await client.receive_message(**receive_message_kwargs)

        message_count = len(response.get("Messages", []))
        if message_count > 0:
            self.log.debug("Received %d message(s) from SQS API call", message_count)
        else:
            self.log.debug("No messages returned from SQS API call")

        return response

    async def poke(self, client: Any):
        messages_by_id: dict[str, Any] = {}
        self.log.debug(
            "Starting poke operation with %d batch(es) for queue '%s'",
            self.num_batches,
            self.sqs_queue,
        )

        for batch_num in range(self.num_batches):
            self.log.debug("Processing batch %d of %d", batch_num + 1, self.num_batches)
            response = await self.poll_sqs(client=client)
            messages = process_response(
                response,
                self.message_filtering,
                self.message_filtering_match_values,
                self.message_filtering_config,
            )

            if not messages:
                self.log.debug("No messages found in batch %d", batch_num + 1)
                continue

            self.log.info("Found %d message(s) in batch %d", len(messages), batch_num + 1)
            for message in messages:
                messages_by_id[message["MessageId"]] = message

        message_batch = list(messages_by_id.values())

        # Delete only once every batch is received, so a failure in a later batch
        # leaves the earlier ones in the queue instead of losing them.
        if self.delete_message_on_reception:
            # A message SQS refused to delete stays in the queue and comes back later, so it is left out.
            # When the outcome is unknown (timeout, lost connection, a retried call), SQS may already
            # have deleted it, so it goes out: SQS is at-least-once anyway, and a duplicate beats a
            # lost message.
            deleted: list[Any] = []
            delete_error: Exception | None = None
            for start in range(0, len(message_batch), 10):
                messages = message_batch[start : start + 10]
                self.log.info("Deleting %d messages from queue '%s'", len(messages), self.sqs_queue)
                try:
                    response = await client.delete_message_batch(
                        QueueUrl=self.sqs_queue, Entries=build_delete_entries(messages)
                    )
                except Exception as e:
                    if not delete_was_rejected(e):
                        self.log.exception(
                            "Could not confirm the delete of %d message(s) from queue '%s'; "
                            "they are kept in the output because SQS may have deleted them",
                            len(messages),
                            self.sqs_queue,
                        )
                        deleted.extend(messages)
                        continue
                    delete_error = e
                    self.log.exception(
                        "Could not delete %d message(s) from queue '%s'; "
                        "they stay in the queue and are left out",
                        len(messages),
                        self.sqs_queue,
                    )
                    continue

                deleted_messages, failed = extract_deleted_messages(messages, response)
                deleted.extend(deleted_messages)
                if failed:
                    self.log.warning(
                        "Could not delete %d message(s) from queue '%s'; "
                        "they stay in the queue and are left out: %s",
                        len(failed),
                        self.sqs_queue,
                        failed,
                    )

                self.log.debug("Successfully deleted %d messages", len(deleted_messages))
            if message_batch and not deleted:
                raise SqsDeleteMessagesError(
                    f"Could not delete any of the {len(message_batch)} SQS messages received from "
                    f"{self.sqs_queue}; they stay in the queue"
                ) from delete_error
            message_batch = deleted

        if message_batch:
            self.log.info("Completed poke operation: collected %d total message(s)", len(message_batch))
        else:
            self.log.debug("Completed poke operation: no messages found across all batches")

        return message_batch

    async def run(self) -> AsyncIterator[TriggerEvent]:
        self.log.info(
            "Starting SQS sensor trigger for queue '%s' with waiter_delay=%d seconds",
            self.sqs_queue,
            self.waiter_delay,
        )

        while True:
            # This loop will run indefinitely until the timeout, which is set in the self.defer
            # method, is reached.
            self.log.debug("Establishing connection to SQS and checking for messages")
            async with await self.hook.get_async_conn() as client:
                result = await self.poke(client=client)
                if result:
                    self.log.info(
                        "Successfully received %d message(s) from SQS queue '%s'",
                        len(result),
                        self.sqs_queue,
                    )
                    yield TriggerEvent({"status": "success", "message_batch": result})
                    break
                else:
                    self.log.info(
                        "No messages found in SQS queue '%s', sleeping for %d seconds before next check",
                        self.sqs_queue,
                        self.waiter_delay,
                    )
                    await asyncio.sleep(self.waiter_delay)
