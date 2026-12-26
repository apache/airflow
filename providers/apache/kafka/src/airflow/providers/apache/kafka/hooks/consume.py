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

import queue
from collections.abc import Callable, Sequence
from time import monotonic

from confluent_kafka import Consumer, KafkaError

from airflow.providers.apache.kafka.hooks.base import KafkaBaseHook


class KafkaAuthenticationError(Exception):
    """Custom exception for Kafka authentication failures."""

    pass


def error_callback(err: KafkaError, error_queue: queue.Queue[str] | None = None) -> None:
    """
    Handle Kafka errors.

    :param err: The Kafka error.
    :param error_queue: Optional queue to put non-auth errors for diagnostic reporting.
        When provided, broker errors are placed on the queue for subscriber logs.
        When None (default), falls back to print() for backward compatibility.
    """
    if err.code() == KafkaError._AUTHENTICATION:
        raise KafkaAuthenticationError(f"Authentication failed: {err}")
    if error_queue is not None:
        try:
            error_queue.put_nowait(f"Kafka broker error: {err}")
        except queue.Full:
            # Queue overflow: fall back to print to avoid crashing the error callback.
            print(f"Kafka broker error (queue full): {err}")
    else:
        print("Exception received: ", err)


def _diagnostic_callback(error_queue: queue.Queue[str]) -> Callable[[KafkaError], None]:
    """Report each broker error code at most once per minute for this consumer."""
    last_reported: dict[int, float] = {}

    def report(err: KafkaError) -> None:
        code = err.code()
        now = monotonic()
        if code in last_reported and now - last_reported[code] < 60:
            return
        error_callback(err, error_queue=error_queue)
        last_reported[code] = now

    return report


class KafkaConsumerHook(KafkaBaseHook):
    """
    A hook for creating a Kafka Consumer.

    :param kafka_config_id: The connection object to use, defaults to "kafka_default"
    :param topics: A list of topics to subscribe to.
    :param error_queue: Optional queue to put non-auth errors for diagnostic reporting.
        When provided, broker errors are placed on the queue for subscriber logs.
    """

    def __init__(
        self,
        topics: Sequence[str],
        kafka_config_id: str = KafkaBaseHook.default_conn_name,
        error_queue: queue.Queue[str] | None = None,
    ) -> None:
        super().__init__(kafka_config_id=kafka_config_id)
        self.topics = topics
        self.error_queue = error_queue

    def _get_client(self, config) -> Consumer:
        config_shallow = config.copy()
        # KafkaBaseHook resolves user-provided callbacks. Set a default if
        # none was provided for ``error_cb``.
        if config_shallow.get("error_cb") is None:
            config_shallow["error_cb"] = (
                error_callback if self.error_queue is None else _diagnostic_callback(self.error_queue)
            )
        return Consumer(config_shallow)

    def get_consumer(self) -> Consumer:
        """Return a Consumer that has been subscribed to topics."""
        consumer = self.get_conn
        consumer.subscribe(self.topics)

        return consumer
