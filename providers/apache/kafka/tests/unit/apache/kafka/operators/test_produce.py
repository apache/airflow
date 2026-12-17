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
from collections.abc import Callable
from typing import Any
from unittest import mock

import pendulum
import pytest
from confluent_kafka import KafkaError, Message

from airflow.models import Connection
from airflow.models.dag import DAG
from airflow.providers.apache.kafka.operators.produce import (
    KafkaMessageDeliveryError,
    ProduceToTopicOperator,
)
from airflow.providers.common.compat.sdk import AirflowException

log = logging.getLogger(__name__)

GET_PRODUCER_PATH = "airflow.providers.apache.kafka.hooks.produce.KafkaProducerHook.get_producer"


def _simple_producer(key, value) -> list[tuple[Any, Any]]:
    """simple_producer A function that returns the key,value passed
    in for production via "KafkaProducerOperator"

    :param key: the key for the message
    :param value: the value for the message
    :return: The Key / Value pair for production via the operator
    :rtype: list[tuple[Any, Any]]
    """
    return [(key, value)]


def _multi_message_producer(key, value) -> list[tuple[Any, Any]]:
    """Returns three copies of the key/value pair for multi-message tests."""
    return [(key, value), (key, value), (key, value)]


_custom_delivery_callback_calls: list[Any] = []


def _custom_delivery_callback(err, msg) -> None:
    """A delivery callback recording the errors it was invoked with."""
    _custom_delivery_callback_calls.append(err)


def _setup_delivery_mock(mock_producer: mock.MagicMock, delivery_error, delivery_arg) -> list:
    """Configure a mock producer to accumulate callbacks in produce() and fire them in flush()."""
    pending: list[Callable] = []
    mock_producer.produce.side_effect = lambda topic, key, value, on_delivery: pending.append(on_delivery)

    def flush():
        while pending:
            pending.pop(0)(delivery_error, delivery_arg)

    mock_producer.flush.side_effect = flush
    return pending


class TestProduceToTopic:
    """
    Test ConsumeFromTopic
    """

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="kafka_d",
                conn_type="kafka",
                extra=json.dumps(
                    {
                        "socket.timeout.ms": 10,
                        "message.timeout.ms": 10,
                        "bootstrap.servers": "localhost:9092",
                        "group.id": "test_group",
                    }
                ),
            )
        )

    def test_operator_string(self):
        operator = ProduceToTopicOperator(
            kafka_config_id="kafka_d",
            topic="test_1",
            producer_function="unit.apache.kafka.operators.test_produce._simple_producer",
            producer_function_args=(b"test", b"test"),
            task_id="test",
            synchronous=False,
        )

        operator.execute(context={})

    def test_operator_callable(self):
        operator = ProduceToTopicOperator(
            kafka_config_id="kafka_d",
            topic="test_1",
            producer_function=_simple_producer,
            producer_function_args=(b"test", b"test"),
            task_id="test",
            synchronous=False,
        )

        operator.execute(context={})

    def test_execute_rejects_empty_rendered_topic(self):
        with DAG("kafka_produce", schedule=None, start_date=pendulum.datetime(2020, 1, 1, tz="UTC")):
            operator = ProduceToTopicOperator(
                kafka_config_id="kafka_d",
                topic="{{ params.topic }}",
                producer_function=_simple_producer,
                producer_function_args=(b"test", b"test"),
                task_id="test",
                synchronous=False,
            )
        operator.render_template_fields({"params": {"topic": ""}})
        assert operator.topic == ""
        with pytest.raises(AirflowException, match="topic and producer_function must be provided"):
            operator.execute(context={})

    @pytest.mark.parametrize(
        ("delivery_error", "raise_on_delivery_failure", "synchronous", "expected_exception"),
        [
            pytest.param(
                KafkaError(KafkaError.MSG_SIZE_TOO_LARGE),
                True,
                False,
                KafkaMessageDeliveryError,
                id="raise-on-failure-when-delivery-fails",
            ),
            pytest.param(
                None,
                True,
                False,
                None,
                id="no-raise-when-delivery-succeeds",
            ),
            pytest.param(
                KafkaError(KafkaError.MSG_SIZE_TOO_LARGE),
                False,
                False,
                None,
                id="ignore-failure-by-default",
            ),
            pytest.param(
                KafkaError(KafkaError.MSG_SIZE_TOO_LARGE),
                True,
                True,
                KafkaMessageDeliveryError,
                id="raise-on-failure-synchronous",
            ),
            pytest.param(
                None,
                True,
                True,
                None,
                id="no-raise-when-delivery-succeeds-synchronous",
            ),
        ],
    )
    @mock.patch(GET_PRODUCER_PATH, autospec=True)
    def test_operator_delivery_failure_handling(
        self,
        mock_get_producer,
        delivery_error,
        raise_on_delivery_failure,
        synchronous,
        expected_exception,
    ):
        mock_producer = mock_get_producer.return_value
        delivery_arg = None if delivery_error is not None else mock.MagicMock(spec=Message)
        _setup_delivery_mock(mock_producer, delivery_error, delivery_arg)

        operator = ProduceToTopicOperator(
            kafka_config_id="kafka_d",
            topic="test_1",
            producer_function=_simple_producer,
            producer_function_args=(b"test", b"test"),
            task_id="test",
            synchronous=synchronous,
            raise_on_delivery_failure=raise_on_delivery_failure,
        )

        if expected_exception is None:
            operator.execute(context={})
        else:
            with pytest.raises(expected_exception, match="Failed to deliver 1 message"):
                operator.execute(context={})

    @mock.patch(GET_PRODUCER_PATH, autospec=True)
    def test_operator_raise_on_delivery_failure_custom_callback(self, mock_get_producer):
        _custom_delivery_callback_calls.clear()
        mock_producer = mock_get_producer.return_value
        error = KafkaError(KafkaError.MSG_SIZE_TOO_LARGE)
        _setup_delivery_mock(mock_producer, error, None)

        operator = ProduceToTopicOperator(
            kafka_config_id="kafka_d",
            topic="test_1",
            producer_function=_simple_producer,
            producer_function_args=(b"test", b"test"),
            task_id="test",
            synchronous=False,
            delivery_callback="unit.apache.kafka.operators.test_produce._custom_delivery_callback",
            raise_on_delivery_failure=True,
        )

        with pytest.raises(KafkaMessageDeliveryError, match="Failed to deliver 1 message"):
            operator.execute(context={})

        assert _custom_delivery_callback_calls == [error]

    @pytest.mark.parametrize(
        ("synchronous", "expected_produce_calls"),
        [
            pytest.param(True, 1, id="synchronous-fail-fast-stops-after-first"),
            pytest.param(False, 3, id="async-produces-all-then-fails"),
        ],
    )
    @mock.patch(GET_PRODUCER_PATH, autospec=True)
    def test_fail_fast_produce_call_count(
        self,
        mock_get_producer,
        synchronous,
        expected_produce_calls,
    ):
        mock_producer = mock_get_producer.return_value
        error = KafkaError(KafkaError.MSG_SIZE_TOO_LARGE)
        _setup_delivery_mock(mock_producer, error, None)

        operator = ProduceToTopicOperator(
            kafka_config_id="kafka_d",
            topic="test_1",
            producer_function=_multi_message_producer,
            producer_function_args=(b"test", b"test"),
            task_id="test",
            synchronous=synchronous,
            raise_on_delivery_failure=True,
        )

        with pytest.raises(KafkaMessageDeliveryError):
            operator.execute(context={})

        assert mock_producer.produce.call_count == expected_produce_calls
