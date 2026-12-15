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

from typing import Any
from unittest import mock

import pytest

try:
    from azure.servicebus import (
        ServiceBusClient,
        ServiceBusMessage,
        ServiceBusReceivedMessage,
    )
    from azure.servicebus.management import ServiceBusAdministrationClient
except ImportError:
    pytest.skip("Azure Service Bus not available", allow_module_level=True)

from airflow.models import Connection
from airflow.providers.microsoft.azure.hooks.asb import AdminClientHook, MessageHook

from tests_common.test_utils.compat import Context

MESSAGE = "Test Message"
MESSAGE_LIST = [f"{MESSAGE} {n}" for n in range(10)]
MODULE = "airflow.providers.microsoft.azure.hooks.asb"


class TestAdminClientHook:
    @pytest.fixture(autouse=True)
    def setup_test_cases(self, create_mock_connection):
        self.queue_name = "test_queue"
        self.conn_id = "azure_service_bus_default"
        self.connection_string = (
            "Endpoint=sb://test-service-bus-provider.servicebus.windows.net/;"
            "SharedAccessKeyName=Test;SharedAccessKey=1234566acbc"
        )
        self.mock_conn = create_mock_connection(
            Connection(
                conn_id=self.conn_id,
                conn_type="azure_service_bus",
                schema=self.connection_string,
            )
        )
        self.mock_conn_without_schema = Connection(
            conn_id="azure_service_bus_default",
            conn_type="azure_service_bus",
            schema="",
            extra={"fully_qualified_namespace": "fully_qualified_namespace"},
        )

    def test_get_conn(self):
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        assert isinstance(hook.get_conn(), ServiceBusAdministrationClient)

    @mock.patch(f"{MODULE}.ServiceBusAdministrationClient", autospec=True)
    def test_get_conn_reads_connection_string_from_password(self, mock_client, create_mock_connection):
        create_mock_connection(
            Connection(conn_id="asb_password", conn_type="azure_service_bus", password=self.connection_string)
        )
        AdminClientHook(azure_service_bus_conn_id="asb_password").get_conn()
        mock_client.from_connection_string.assert_called_once_with(self.connection_string)

    @mock.patch(f"{MODULE}.ServiceBusAdministrationClient", autospec=True)
    def test_get_conn_warns_when_both_connection_strings_are_set(self, mock_client, create_mock_connection):
        create_mock_connection(
            Connection(
                conn_id="asb_both",
                conn_type="azure_service_bus",
                password=self.connection_string,
                schema="Endpoint=sb://legacy/;SharedAccessKeyName=Old;SharedAccessKey=old",
            )
        )
        hook = AdminClientHook(azure_service_bus_conn_id="asb_both")
        with mock.patch.object(hook.log, "warning", autospec=True) as mock_warning:
            hook.get_conn()
        mock_client.from_connection_string.assert_called_once_with(self.connection_string)
        mock_warning.assert_called_once()

    @mock.patch(f"{MODULE}.get_sync_default_azure_credential", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_conn_fallback_to_default_azure_credential_when_schema_is_not_provided(
        self, mock_connection, mock_default_azure_credential
    ):
        mock_connection.return_value = self.mock_conn_without_schema
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        assert isinstance(hook.get_conn(), ServiceBusAdministrationClient)
        mock_default_azure_credential.assert_called_with(
            managed_identity_client_id=None, workload_identity_tenant_id=None
        )

    @mock.patch("azure.servicebus.management.QueueProperties", autospec=True)
    @mock.patch(f"{MODULE}.AdminClientHook.get_conn", autospec=True)
    def test_create_queue(self, mock_sb_admin_client, mock_queue_properties):
        """
        Test `create_queue` hook function with mocking connection, queue properties value and
        the azure service bus `create_queue` function
        """
        mock_queue_properties.name = self.queue_name
        mock_sb_admin_client.return_value.__enter__.return_value.create_queue.return_value = (
            mock_queue_properties
        )
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        response = hook.create_queue(self.queue_name)
        assert response == mock_queue_properties

    @mock.patch(f"{MODULE}.ServiceBusAdministrationClient", autospec=True)
    def test_create_queue_exception(self, mock_sb_admin_client):
        """Test `create_queue` functionality to raise ValueError by passing queue name as None"""
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        with pytest.raises(TypeError):
            hook.create_queue(None)

    @mock.patch(f"{MODULE}.AdminClientHook.get_conn", autospec=True)
    def test_delete_queue(self, mock_sb_admin_client):
        """
        Test Delete queue functionality by passing queue name, assert the function with values,
        mock the azure service bus function  `delete_queue`
        """
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        hook.delete_queue(self.queue_name)
        expected_calls = [mock.call().__enter__().delete_queue(self.queue_name)]
        mock_sb_admin_client.assert_has_calls(expected_calls)

    @mock.patch(f"{MODULE}.ServiceBusAdministrationClient", autospec=True)
    def test_delete_queue_exception(self, mock_sb_admin_client):
        """Test `delete_queue` functionality to raise ValueError, by passing queue name as None"""
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        with pytest.raises(TypeError):
            hook.delete_queue(None)

    # Test creating a topic using hook method `create_topic`
    @mock.patch("azure.servicebus.management.TopicProperties", autospec=True)
    @mock.patch(f"{MODULE}.AdminClientHook.get_conn", autospec=True)
    def test_create_topic(self, mock_sb_admin_client, mock_topic_properties):
        """
        Test `create_topic` hook function with mocking connection, topic properties value and
        the azure service bus `create_topic` function
        """
        topic_name = "test_topic_name"
        mock_topic_properties.name = topic_name
        mock_sb_admin_client.return_value.__enter__.return_value.create_topic.return_value = (
            mock_topic_properties
        )
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        with mock.patch.object(hook.log, "info", autospec=True) as mock_log_info:
            hook.create_topic(topic_name)
        assert mock_topic_properties.name == topic_name

        mock_log_info.assert_called_with("Created Topic %s", topic_name)

    # Test creating subscription with topic name and subscription name using hook method `create_subscription`
    @mock.patch("azure.servicebus.management.SubscriptionProperties", autospec=True)
    @mock.patch(f"{MODULE}.AdminClientHook.get_conn", autospec=True)
    def test_create_subscription(self, mock_sb_admin_client, mock_subscription_properties):
        """
        Test `create_subscription` hook function with mocking connection, subscription properties value and
        the azure service bus `create_subscription` function
        """
        topic_name = "test_topic_name"
        subscription_name = "test_subscription_name"
        mock_subscription_properties.name = subscription_name
        mock_sb_admin_client.return_value.__enter__.return_value.create_subscription.return_value = (
            mock_subscription_properties
        )
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        hook.create_subscription(topic_name, subscription_name, dead_lettering_on_message_expiration=False)

        mock_sb_admin_client.return_value.__enter__.return_value.create_subscription.assert_called_once_with(
            topic_name=topic_name,
            subscription_name=subscription_name,
            lock_duration=None,
            requires_session=None,
            default_message_time_to_live=None,
            dead_lettering_on_message_expiration=False,
            dead_lettering_on_filter_evaluation_exceptions=None,
            max_delivery_count=10,
            enable_batched_operations=True,
            forward_to=None,
            user_metadata=None,
            forward_dead_lettered_messages_to=None,
            auto_delete_on_idle=None,
        )
        assert mock_subscription_properties.name == subscription_name

    # Test creating subscription with topic name, subscription name, correlation rule and rule naame
    # using hook method `create_subscription`
    @mock.patch("azure.servicebus.management.RuleProperties", autospec=True)
    @mock.patch("azure.servicebus.management.SubscriptionProperties", autospec=True)
    @mock.patch(f"{MODULE}.AdminClientHook.get_conn", autospec=True)
    def test_create_subscription_with_rule(
        self, mock_sb_admin_client, mock_subscription_properties, mock_rule_properties
    ):
        """
        Test `create_subscription` hook function with mocking connection, subscription properties value and
        the azure service bus `create_subscription` function
        """
        subscription_name = "test_subscription_name"
        mock_rule_name = "test_rule_name"
        mock_subscription_properties.name = subscription_name
        mock_rule_properties.name = mock_rule_name
        mock_sb_admin_client.return_value.__enter__.return_value.create_subscription.return_value = (
            mock_subscription_properties
        )
        mock_sb_admin_client.return_value.__enter__.return_value.create_rule.return_value = (
            mock_rule_properties
        )
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        hook.create_subscription("test_topic_name", subscription_name)
        assert mock_subscription_properties.name == subscription_name
        assert mock_rule_properties.name == mock_rule_name

    @mock.patch("azure.servicebus.management.SubscriptionProperties", autospec=True)
    @mock.patch(f"{MODULE}.AdminClientHook.get_conn", autospec=True)
    def test_modify_subscription(self, mock_sb_admin_client, mock_subscription_properties):
        """
        Test modify subscription functionality by ensuring correct data is copied into properties
        and passed to update_subscription method of connection mocking the azure service bus function
        `update_subscription`
        """
        subscription_name = "test_subscription_name"
        topic_name = "test_topic_name"
        mock_subscription_properties.name = subscription_name
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)

        mock_sb_admin_client.return_value.__enter__.return_value.get_subscription.return_value = (
            mock_subscription_properties
        )

        hook.update_subscription(
            topic_name,
            subscription_name,
            max_delivery_count=3,
            dead_lettering_on_message_expiration=True,
            enable_batched_operations=True,
        )

        expected_calls = [
            mock.call().__enter__().get_subscription(topic_name, subscription_name),
            mock.call().__enter__().update_subscription(topic_name, mock_subscription_properties),
            mock.call().__enter__().get_subscription(topic_name, subscription_name),
        ]
        mock_sb_admin_client.assert_has_calls(expected_calls)

    @mock.patch(f"{MODULE}.AdminClientHook.get_conn", autospec=True)
    def test_delete_subscription(self, mock_sb_admin_client):
        """
        Test Delete subscription functionality by passing subscription name and topic name,
        assert the function with values, mock the azure service bus function  `delete_subscription`
        """
        subscription_name = "test_subscription_name"
        topic_name = "test_topic_name"
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        hook.delete_subscription(subscription_name, topic_name)
        expected_calls = [mock.call().__enter__().delete_subscription(topic_name, subscription_name)]
        mock_sb_admin_client.assert_has_calls(expected_calls)

    @pytest.mark.parametrize(
        ("mock_subscription_name", "mock_topic_name"),
        [("subscription_1", None), (None, "topic_1")],
    )
    @mock.patch(f"{MODULE}.AdminClientHook", autospec=True)
    def test_delete_subscription_exception(
        self, mock_sb_admin_client, mock_subscription_name, mock_topic_name
    ):
        """
        Test `delete_subscription` functionality to raise AirflowException,
         by passing subscription name and topic name as None and pytest raise Airflow Exception
        """
        hook = AdminClientHook(azure_service_bus_conn_id=self.conn_id)
        with pytest.raises(TypeError):
            hook.delete_subscription(mock_subscription_name, mock_topic_name)


class TestMessageHook:
    @pytest.fixture(autouse=True)
    def setup_test_cases(self, create_mock_connection):
        self.queue_name = "test_queue"
        self.conn_id = "azure_service_bus_default"
        self.connection_string = (
            "Endpoint=sb://test-service-bus-provider.servicebus.windows.net/;"
            "SharedAccessKeyName=Test;SharedAccessKey=1234566acbc"
        )
        self.mock_conn = create_mock_connection(
            Connection(
                conn_id=self.conn_id,
                conn_type="azure_service_bus",
                schema=self.connection_string,
            )
        )
        self.mock_conn_without_schema = Connection(
            conn_id="azure_service_bus_default",
            conn_type="azure_service_bus",
            schema="",
            extra={"fully_qualified_namespace": "fully_qualified_namespace"},
        )

    def test_get_service_bus_message_conn(self):
        """
        Test get_conn() function and check whether the get_conn() function returns value
        is instance of ServiceBusClient
        """
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)
        assert isinstance(hook.get_conn(), ServiceBusClient)

    @mock.patch(f"{MODULE}.ServiceBusClient", autospec=True)
    def test_get_conn_reads_connection_string_from_password(self, mock_client, create_mock_connection):
        create_mock_connection(
            Connection(conn_id="asb_password", conn_type="azure_service_bus", password=self.connection_string)
        )
        MessageHook(azure_service_bus_conn_id="asb_password").get_conn()
        mock_client.from_connection_string.assert_called_once_with(
            self.connection_string, logging_enable=True
        )

    @mock.patch(f"{MODULE}.get_sync_default_azure_credential", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_conn_fallback_to_default_azure_credential_when_schema_is_not_provided(
        self, mock_connection, mock_default_azure_credential
    ):
        mock_connection.return_value = self.mock_conn_without_schema
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)
        assert isinstance(hook.get_conn(), ServiceBusClient)
        mock_default_azure_credential.assert_called_with(
            managed_identity_client_id=None, workload_identity_tenant_id=None
        )

    @pytest.mark.parametrize(
        ("mock_message", "mock_batch_flag"),
        [
            (MESSAGE, True),
            (MESSAGE, False),
            (MESSAGE_LIST, True),
            (MESSAGE_LIST, False),
        ],
    )
    @mock.patch(f"{MODULE}.MessageHook.send_list_messages", autospec=True)
    @mock.patch(f"{MODULE}.MessageHook.send_batch_message", autospec=True)
    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_send_message(
        self, mock_sb_client, mock_batch_message, mock_list_message, mock_message, mock_batch_flag
    ):
        """
        Test `send_message` hook function with batch flag and message passed as mocked params,
        which can be string or list of string, mock the azure service bus `send_messages` function
        """
        hook = MessageHook(azure_service_bus_conn_id="azure_service_bus_default")
        hook.send_message(
            queue_name=self.queue_name, messages=mock_message, batch_message_flag=mock_batch_flag
        )

        client = mock_sb_client.return_value.__enter__.return_value
        client.get_queue_sender.assert_called_once_with(queue_name=self.queue_name)
        sender = client.get_queue_sender.return_value.__enter__.return_value
        messages = mock_message if isinstance(mock_message, list) else [mock_message]
        used, unused = (
            (mock_batch_message, mock_list_message)
            if mock_batch_flag
            else (mock_list_message, mock_batch_message)
        )
        used.assert_called_once_with(sender, messages, mock.ANY)
        unused.assert_not_called()

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    @mock.patch("azure.servicebus.ServiceBusSender", autospec=True)
    def test_send_message_with_id_reply_to_and_headers(self, mock_q_sender, mock_sb_client):
        """
        Test `send_message` hook function with batch flag and message passed as mocked params,
        which can be string or list of string, mock the azure service bus `send_messages` function
        """
        sent_messages = []

        def mock_send_messages(messages):
            nonlocal sent_messages
            sent_messages.extend(messages)

        mock_sb_client.return_value.__enter__.return_value.get_queue_sender.return_value.__enter__.return_value = mock_q_sender
        mock_q_sender.send_messages.side_effect = mock_send_messages

        MSG_ID = "test_msg_id"
        REPLY_TO = "test_reply_to"
        HEADERS = {"test-key": "test-value"}
        hook = MessageHook(azure_service_bus_conn_id="azure_service_bus_default")
        hook.send_message(
            queue_name="test_queue",
            messages=MESSAGE,
            batch_message_flag=False,
            message_id=MSG_ID,
            reply_to=REPLY_TO,
            message_headers=HEADERS,
        )

        mock_q_sender.send_messages.assert_called_once()

        assert len(sent_messages) == 1
        assert str(sent_messages[0]) == MESSAGE
        assert sent_messages[0].message_id == MSG_ID
        assert sent_messages[0].reply_to == REPLY_TO
        assert sent_messages[0].application_properties == HEADERS

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_send_message_exception(self, mock_sb_client):
        """
        Test `send_message` functionality to raise AirflowException in Azure MessageHook
        by passing queue name as None
        """
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)
        with pytest.raises(TypeError):
            hook.send_message(queue_name=None, messages="", batch_message_flag=False)

    @mock.patch("azure.servicebus.ServiceBusMessage", autospec=True)
    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_receive_message(self, mock_sb_client, mock_service_bus_message):
        """
        Test `receive_message` hook function and assert the function with mock value,
        mock the azure service bus `receive_messages` function
        """
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)
        client = mock_sb_client.return_value.__enter__.return_value
        receiver = client.get_queue_receiver.return_value.__enter__.return_value
        receiver.receive_messages.return_value = [mock_service_bus_message]
        hook.receive_message(self.queue_name, Context())
        client.get_queue_receiver.assert_called_once_with(queue_name=self.queue_name)
        receiver.receive_messages.assert_called_once_with(max_message_count=1, max_wait_time=None)
        receiver.complete_message.assert_called_once_with(mock_service_bus_message)

    @mock.patch("azure.servicebus.ServiceBusReceivedMessage", autospec=True)
    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_receive_message_callback(self, mock_sb_client, mock_service_bus_message):
        """
        Test `receive_message` hook function and assert the function with mock value,
        mock the azure service bus `receive_messages` function
        """
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)

        mock_sb_client.return_value.__enter__.return_value.get_queue_receiver.return_value.__enter__.return_value.receive_messages.return_value = [
            mock_service_bus_message
        ]

        received_messages = []

        def message_callback(msg: Any, context: Context) -> None:
            nonlocal received_messages
            print("received message:", msg)
            assert context is not None
            received_messages.append(msg)

        hook.receive_message(self.queue_name, Context(), message_callback=message_callback)

        assert len(received_messages) == 1
        assert received_messages[0] == mock_service_bus_message

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_receive_message_exception(self, mock_sb_client):
        """
        Test `receive_message` functionality to raise AirflowException in Azure MessageHook
        by passing queue name as None
        """
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)
        with pytest.raises(TypeError):
            hook.receive_message(None)

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_receive_subscription_message(self, mock_sb_client):
        """
        Test `receive_subscription_message` hook function and assert the function with mock value,
        mock the azure service bus `receive_message` function of subscription
        """
        subscription_name = "subscription_1"
        topic_name = "topic_name"
        max_message_count = 10
        max_wait_time = 5
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)
        hook.receive_subscription_message(
            topic_name, subscription_name, Context(), max_message_count, max_wait_time
        )
        client = mock_sb_client.return_value.__enter__.return_value
        client.get_subscription_receiver.assert_called_once_with(topic_name, subscription_name)
        receiver = client.get_subscription_receiver.return_value.__enter__.return_value
        receiver.receive_messages.assert_called_once_with(
            max_message_count=max_message_count, max_wait_time=max_wait_time
        )

    @mock.patch("azure.servicebus.ServiceBusReceivedMessage", autospec=True)
    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_receive_subscription_message_callback(self, mock_sb_client, mock_sb_message):
        """
        Test `receive_subscription_message` hook function and assert the function with mock value,
        mock the azure service bus `receive_message` function of subscription
        """
        subscription_name = "subscription_1"
        topic_name = "topic_name"
        max_message_count = 10
        max_wait_time = 5
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)

        mock_sb_client.return_value.__enter__.return_value.get_subscription_receiver.return_value.__enter__.return_value.receive_messages.return_value = [
            mock_sb_message,
            mock_sb_message,
        ]

        received_messages = []

        def message_callback(msg: ServiceBusMessage, context: Context) -> None:
            nonlocal received_messages
            print("received message:", msg)
            assert context is not None
            received_messages.append(msg)

        hook.receive_subscription_message(
            topic_name,
            subscription_name,
            Context(),
            max_message_count,
            max_wait_time,
            message_callback=message_callback,
        )

        assert len(received_messages) == 2

    @pytest.mark.parametrize(
        ("mock_subscription_name", "mock_topic_name", "mock_max_count", "mock_wait_time"),
        [("subscription_1", None, None, None), (None, "topic_1", None, None)],
    )
    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_receive_subscription_message_exception(
        self, mock_sb_client, mock_subscription_name, mock_topic_name, mock_max_count, mock_wait_time
    ):
        """
        Test `receive_subscription_message` hook function to raise exception
        by sending the subscription and topic name as none
        """
        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)
        with pytest.raises(TypeError):
            hook.receive_subscription_message(
                mock_subscription_name, mock_topic_name, mock_max_count, mock_wait_time
            )

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_read_messages_batch_and_empty(self, mock_sb_client):
        msg_1 = mock.Mock(spec=ServiceBusReceivedMessage)
        msg_2 = mock.Mock(spec=ServiceBusReceivedMessage)
        receiver = mock_sb_client.return_value.__enter__.return_value.get_queue_receiver.return_value.__enter__.return_value
        receiver.receive_messages.side_effect = [[msg_1, msg_2], []]

        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)

        messages = hook.read_messages(self.queue_name, max_message_count=5, max_wait_time=2)
        assert messages == [msg_1, msg_2]
        receiver.receive_messages.assert_called_with(max_message_count=5, max_wait_time=2)
        receiver.complete_message.assert_has_calls([mock.call(msg_1), mock.call(msg_2)])

        assert hook.read_messages(self.queue_name, max_message_count=5, max_wait_time=2) == []

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_read_message_returns_single_or_none(self, mock_sb_client):
        msg = mock.Mock(spec=ServiceBusReceivedMessage)
        receiver = mock_sb_client.return_value.__enter__.return_value.get_queue_receiver.return_value.__enter__.return_value
        receiver.receive_messages.side_effect = [[msg], []]

        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)

        assert hook.read_message(self.queue_name, max_wait_time=3) is msg
        receiver.receive_messages.assert_called_with(max_message_count=1, max_wait_time=3)
        receiver.complete_message.assert_called_once_with(msg)
        assert hook.read_message(self.queue_name, max_wait_time=3) is None

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_read_subscription_messages_batch_and_empty(self, mock_sb_client):
        msg_1 = mock.Mock(spec=ServiceBusReceivedMessage)
        msg_2 = mock.Mock(spec=ServiceBusReceivedMessage)
        receiver = mock_sb_client.return_value.__enter__.return_value.get_subscription_receiver.return_value.__enter__.return_value
        receiver.receive_messages.side_effect = [[msg_1, msg_2], []]

        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)

        messages = hook.read_subscription_messages("topic_1", "sub_1", max_message_count=4, max_wait_time=2)
        assert messages == [msg_1, msg_2]
        receiver.receive_messages.assert_called_with(max_message_count=4, max_wait_time=2)
        receiver.complete_message.assert_has_calls([mock.call(msg_1), mock.call(msg_2)])

        assert hook.read_subscription_messages("topic_1", "sub_1", max_message_count=4, max_wait_time=2) == []

    @mock.patch(f"{MODULE}.MessageHook.get_conn", autospec=True)
    def test_read_subscription_message_returns_single_or_none(self, mock_sb_client):
        msg = mock.Mock(spec=ServiceBusReceivedMessage)
        receiver = mock_sb_client.return_value.__enter__.return_value.get_subscription_receiver.return_value.__enter__.return_value
        receiver.receive_messages.side_effect = [[msg], []]

        hook = MessageHook(azure_service_bus_conn_id=self.conn_id)

        assert hook.read_subscription_message("topic_1", "sub_1", max_wait_time=3) is msg
        receiver.receive_messages.assert_called_with(max_message_count=1, max_wait_time=3)
        receiver.complete_message.assert_called_once_with(msg)
        assert hook.read_subscription_message("topic_1", "sub_1", max_wait_time=3) is None
