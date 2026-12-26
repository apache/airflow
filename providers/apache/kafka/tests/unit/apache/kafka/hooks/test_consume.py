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
import queue
from unittest.mock import patch

import pytest
from confluent_kafka import KafkaError

from airflow.models import Connection

# Import Hook
from airflow.providers.apache.kafka.hooks.consume import (
    KafkaAuthenticationError,
    KafkaConsumerHook,
    error_callback,
)

from tests_common.test_utils.config import conf_vars


class TestConsumerHook:
    """
    Test consumer hook.
    """

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="kafka_d",
                conn_type="kafka",
                extra=json.dumps(
                    {"socket.timeout.ms": 10, "bootstrap.servers": "localhost:9092", "group.id": "test_group"}
                ),
            )
        )

        create_connection_without_db(
            Connection(
                conn_id="kafka_bad",
                conn_type="kafka",
                extra=json.dumps({}),
            )
        )
        self.hook = KafkaConsumerHook(["test_1"], kafka_config_id="kafka_d")

    @patch("airflow.providers.apache.kafka.hooks.consume.Consumer", autospec=True)
    def test_get_consumer(self, mock_consumer):
        assert self.hook.get_consumer() == self.hook.get_conn

    @patch("airflow.providers.apache.kafka.hooks.consume.Consumer", autospec=True)
    def test_default_error_cb(self, mock_consumer):
        consumer = self.hook.get_consumer()
        config = mock_consumer.call_args.args[0]
        assert config["error_cb"] is error_callback
        assert consumer == mock_consumer.return_value
        mock_consumer.return_value.subscribe.assert_called_once_with(["test_1"])

    @conf_vars({("apache_kafka", "callback_allowlist"): "json.loads"})
    @patch("airflow.providers.apache.kafka.hooks.consume.Consumer", autospec=True)
    def test_user_error_cb_from_connection_resolved_and_not_overridden_by_default(
        self, mock_consumer, create_connection_without_db
    ):
        # A dotted-path ``error_cb`` on the connection extras is resolved to the
        # callable and used instead of the hook's default ``error_callback``.
        create_connection_without_db(
            Connection(
                conn_id="kafka_cb",
                conn_type="kafka",
                extra=json.dumps({"bootstrap.servers": "localhost:9092", "error_cb": "json.loads"}),
            )
        )
        hook = KafkaConsumerHook(["test_1"], kafka_config_id="kafka_cb")
        hook.get_consumer()
        config = mock_consumer.call_args.args[0]
        assert config["error_cb"] is json.loads


class TestErrorCallback:
    @pytest.mark.parametrize("code", [KafkaError._ALL_BROKERS_DOWN, KafkaError._TRANSPORT])
    def test_non_auth_error_is_queued(self, code):
        diagnostics: queue.Queue[str] = queue.Queue(maxsize=1)
        error = KafkaError(code, "broker unavailable")

        error_callback(error, error_queue=diagnostics)

        assert diagnostics.get_nowait() == f"Kafka broker error: {error}"
        assert diagnostics.empty()

    def test_auth_error_does_not_enter_queue(self):
        diagnostics: queue.Queue[str] = queue.Queue(maxsize=1)
        with pytest.raises(KafkaAuthenticationError, match="Authentication failed"):
            error_callback(KafkaError(KafkaError._AUTHENTICATION), error_queue=diagnostics)
        assert diagnostics.empty()

    def test_queue_overflow_preserves_authentication_failure(self, capsys):
        diagnostics: queue.Queue[str] = queue.Queue(maxsize=1)
        first_error = KafkaError(KafkaError._TRANSPORT, "first error")
        error_callback(first_error, error_queue=diagnostics)
        error_callback(KafkaError(KafkaError._TRANSPORT, "overflow error"), error_queue=diagnostics)

        assert diagnostics.qsize() == 1
        assert "overflow error" in capsys.readouterr().out
        with pytest.raises(KafkaAuthenticationError, match="Authentication failed"):
            error_callback(KafkaError(KafkaError._AUTHENTICATION), error_queue=diagnostics)
        assert diagnostics.get_nowait() == f"Kafka broker error: {first_error}"
        assert diagnostics.empty()


class TestKafkaConsumerHookWithQueue:
    def test_throttle_per_error_code(self, mocker):
        diagnostics: queue.Queue[str] = queue.Queue()
        factory = mocker.patch("airflow.providers.apache.kafka.hooks.consume.Consumer", spec=True)
        KafkaConsumerHook(["orders"], error_queue=diagnostics)._get_client({})
        callback = factory.call_args.args[0]["error_cb"]
        mocker.patch("airflow.providers.apache.kafka.hooks.consume.monotonic", side_effect=[0, 1, 59, 60])
        first = KafkaError(KafkaError._TRANSPORT, "connection refused")
        other = KafkaError(KafkaError._ALL_BROKERS_DOWN)
        retry = KafkaError(KafkaError._TRANSPORT, "retry failed")

        callback(first)
        callback(other)
        callback(retry)
        callback(retry)

        for error in (first, other, retry):
            assert diagnostics.get_nowait() == f"Kafka broker error: {error}"
        assert diagnostics.empty()

    @pytest.mark.parametrize("custom_callback", [False, True])
    def test_configured_callback_behavior(self, mocker, custom_callback):
        diagnostics: queue.Queue[str] = queue.Queue(maxsize=1)
        callback = mocker.Mock(spec=error_callback)
        config = {"error_cb": callback} if custom_callback else {}
        factory = mocker.patch("airflow.providers.apache.kafka.hooks.consume.Consumer", spec=True)
        hook = KafkaConsumerHook(["orders"], error_queue=diagnostics)
        hook._get_client(config)
        configured_callback = factory.call_args.args[0]["error_cb"]
        error = KafkaError(KafkaError._TRANSPORT, "broker unavailable")

        configured_callback(error)

        if custom_callback:
            assert configured_callback is callback
            callback.assert_called_once_with(error)
            assert diagnostics.empty()
        else:
            callback.assert_not_called()
            assert diagnostics.get_nowait() == f"Kafka broker error: {error}"
            assert diagnostics.empty()
