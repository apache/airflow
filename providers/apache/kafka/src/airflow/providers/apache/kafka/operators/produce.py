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

import logging
from collections.abc import Callable, Sequence
from functools import partial
from typing import Any

from airflow.providers.apache.kafka.hooks.produce import KafkaProducerHook
from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import AirflowException, BaseOperator

local_logger = logging.getLogger("airflow")


def acked(err, msg):
    if err is not None:
        local_logger.error("Failed to deliver message: %s", err)
    else:
        local_logger.info(
            "Produced record to topic %s, partition [%s] @ offset %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )


class KafkaMessageDeliveryError(AirflowException):
    """Raised when one or more messages could not be delivered to Kafka."""


class ProduceToTopicOperator(BaseOperator):
    """
    An operator that produces messages to a Kafka topic.

    Registers a producer to a kafka topic and publishes messages to the log.

    :param kafka_config_id: The connection object to use, defaults to "kafka_default"
    :param topic: The topic the producer should produce to, defaults to None
    :param producer_function: The function that generates key/value pairs as messages for production,
        defaults to None
    :param producer_function_args: Additional arguments to be applied to the producer callable,
        defaults to None
    :param producer_function_kwargs: Additional keyword arguments to be applied to the producer callable,
        defaults to None
    :param delivery_callback: The callback to apply after delivery(or failure) of a message, defaults to None
    :param synchronous: If writes to kafka should be fully synchronous, defaults to True
    :param poll_timeout: How long of a delay should be applied when calling poll after production to kafka,
        defaults to 0
    :param raise_on_delivery_failure: Kafka reports delivery outcomes asynchronously through the
        delivery callback, so a message that is rejected by the broker (e.g. too large, unknown
        topic, insufficient permissions) does not make the task fail by default - the error is only
        passed to the delivery callback. Set to True to fail the task with a
        ``KafkaMessageDeliveryError`` when at least one message could not be delivered. Because the
        task fails after the batch has already been partially produced, a retry re-produces the
        whole batch, so messages that were delivered successfully the first time will be produced
        again. Defaults to False to keep backwards compatibility.
    :raises KafkaMessageDeliveryError: If ``raise_on_delivery_failure`` is True and at least one
        message could not be delivered.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:ProduceToTopicOperator`
    """

    template_fields = (
        "topic",
        "producer_function_args",
        "producer_function_kwargs",
        "kafka_config_id",
    )

    def __init__(
        self,
        topic: str,
        producer_function: str | Callable[..., Any],
        kafka_config_id: str = "kafka_default",
        producer_function_args: Sequence[Any] | None = None,
        producer_function_kwargs: dict[Any, Any] | None = None,
        delivery_callback: str | None = None,
        synchronous: bool = True,
        poll_timeout: float = 0,
        raise_on_delivery_failure: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)

        if delivery_callback:
            dc = import_string(delivery_callback)
        else:
            dc = acked

        self.kafka_config_id = kafka_config_id
        self.topic = topic
        self.producer_function = producer_function
        self.producer_function_args = producer_function_args or ()
        self.producer_function_kwargs = producer_function_kwargs or {}
        self.delivery_callback = dc
        self.synchronous = synchronous
        self.poll_timeout = poll_timeout
        self.raise_on_delivery_failure = raise_on_delivery_failure

    def execute(self, context) -> None:
        if not (self.topic and self.producer_function):
            raise AirflowException(
                "topic and producer_function must be provided. Got topic="
                f"{self.topic} and producer_function={self.producer_function}"
            )

        # Get producer and callable
        producer = KafkaProducerHook(kafka_config_id=self.kafka_config_id).get_producer()

        if isinstance(self.producer_function, str):
            self.producer_function = import_string(self.producer_function)

        if self.producer_function is not None and not callable(self.producer_function):
            raise TypeError(
                f"producer_function is not a callable, got {type(self.producer_function)} instead."
            )

        producer_callable = partial(
            self.producer_function,
            *self.producer_function_args,
            **self.producer_function_kwargs,
        )

        # Delivery outcomes are reported asynchronously via the delivery callback, so collect the
        # failures reported by the broker (e.g. message too large, unknown topic, ACL denied) to be
        # able to fail the task once all outstanding deliveries have been resolved. Only collect when
        # raise_on_delivery_failure is set, since that is the only path that consumes them.
        delivery_errors: list[Any] = []

        def on_delivery(err, msg):
            if err is not None and self.raise_on_delivery_failure:
                delivery_errors.append(err)
            self.delivery_callback(err, msg)

        # For each returned k/v in the callable : publish and flush if needed.
        for k, v in producer_callable():
            producer.produce(self.topic, key=k, value=v, on_delivery=on_delivery)
            producer.poll(self.poll_timeout)
            if self.synchronous:
                producer.flush()
                if self.raise_on_delivery_failure and delivery_errors:
                    raise KafkaMessageDeliveryError(
                        f"Failed to deliver {len(delivery_errors)} message(s) to topic {self.topic!r}. "
                        f"First error: {delivery_errors[0]}"
                    )

        producer.flush()

        if self.raise_on_delivery_failure and delivery_errors:
            raise KafkaMessageDeliveryError(
                f"Failed to deliver {len(delivery_errors)} message(s) to topic {self.topic!r}. "
                f"First error: {delivery_errors[0]}"
            )
