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

import struct
from io import BytesIO
from unittest import mock

import puresasl.mechanisms
import pytest
from puresasl import QOP
from thrift.transport.TTransport import TTransportBase
from thrift_sasl import TSaslClientTransport

from airflow.models.connection import Connection
from airflow.providers.apache.hive._sasl import _PureSASLClient, get_gssapi_sasl_client
from airflow.providers.apache.hive.hooks.hive import HiveMetastoreHook

from tests_common.test_utils.config import conf_vars


def _frame(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


class _ScriptedSocket(TTransportBase):
    def __init__(self, incoming: bytes):
        self.sent = BytesIO()
        self.incoming = BytesIO(incoming)

    def isOpen(self):
        return True

    def open(self):
        pass

    def write(self, buf):
        self.sent.write(buf)

    def flush(self):
        pass

    def read(self, size):
        return self.incoming.read(size)


class _FakeMechanism(puresasl.mechanisms.Mechanism):
    name = "FAKE"
    score = 1

    def process(self, challenge=None):
        return b""

    def wrap(self, outgoing):
        return outgoing if self.qop == QOP.AUTH else b"W" + outgoing

    def unwrap(self, incoming):
        if self.qop == QOP.AUTH:
            return incoming
        if not incoming.startswith(b"W"):
            raise ValueError("Invalid token")
        return incoming[1:]


@pytest.mark.parametrize("qop", [QOP.AUTH, QOP.AUTH_INT, QOP.AUTH_CONF])
def test_transport_frames_messages(monkeypatch, qop):
    mechanism = type("Mechanism", (_FakeMechanism,), {"qop": qop})
    monkeypatch.setitem(puresasl.mechanisms.mechanisms, mechanism.name, mechanism)
    protected = qop != QOP.AUTH
    response = b"Wpong" if protected else b"pong"
    handshake_reply = struct.pack(">BI", TSaslClientTransport.COMPLETE, 0)
    socket = _ScriptedSocket(handshake_reply + _frame(response))
    transport = TSaslClientTransport(
        lambda: _PureSASLClient(host="metastore", service="hive"), mechanism.name, socket
    )

    transport.open()
    handshake = socket.sent.getvalue()
    transport.write(b"ping")
    transport.flush()

    assert socket.sent.getvalue()[len(handshake) :] == _frame(b"Wping" if protected else b"ping")
    assert transport.read(4) == b"pong"


@mock.patch("airflow.providers.apache.hive._sasl.get_native_sasl_client", autospec=True)
def test_get_gssapi_sasl_client_prefers_native(mock_native):
    client = get_gssapi_sasl_client(host="metastore", service="hive")

    assert client is mock_native.return_value
    mock_native.assert_called_once_with(host="metastore", sasl_auth="GSSAPI", service="hive")


@mock.patch(
    "airflow.providers.apache.hive._sasl.get_native_sasl_client", side_effect=ImportError, autospec=True
)
def test_get_gssapi_sasl_client_falls_back_to_pure(mock_native):
    client = get_gssapi_sasl_client(host="metastore", service="hive")

    assert isinstance(client, _PureSASLClient)
    assert (client.host, client.service) == ("metastore", "hive")
    mock_native.assert_called_once_with(host="metastore", sasl_auth="GSSAPI", service="hive")


@mock.patch.object(_PureSASLClient, "wrap", autospec=True, side_effect=ValueError("wrap failed"))
def test_encode_reports_error(mock_wrap, monkeypatch):
    mechanism = type("Mechanism", (_FakeMechanism,), {"qop": QOP.AUTH_CONF})
    monkeypatch.setitem(puresasl.mechanisms.mechanisms, mechanism.name, mechanism)
    client = _PureSASLClient(host="metastore", service="hive")
    client.start(mechanism.name)

    assert client.encode(b"ping") == (False, None)
    assert client.getError() == "wrap failed"
    mock_wrap.assert_called_once_with(client, b"ping")


def test_decode_reports_error(monkeypatch):
    mechanism = type("Mechanism", (_FakeMechanism,), {"qop": QOP.AUTH_CONF})
    monkeypatch.setitem(puresasl.mechanisms.mechanisms, mechanism.name, mechanism)
    client = _PureSASLClient(host="metastore", service="hive")
    client.start(mechanism.name)

    assert client.decode(_frame(b"invalid")) == (False, None)
    assert client.getError() == "Invalid token"


@conf_vars({("core", "security"): "kerberos"})
@mock.patch("airflow.providers.apache.hive._sasl.get_gssapi_sasl_client", autospec=True)
@mock.patch("thrift_sasl.TSaslClientTransport", autospec=True)
@mock.patch.object(HiveMetastoreHook, "_find_valid_host", return_value="metastore", autospec=True)
@mock.patch.object(
    HiveMetastoreHook,
    "get_connection",
    return_value=Connection(host="metastore", port=9083, extra={"kerberos_service_name": "custom"}),
    spec=True,
)
def test_hook_uses_sasl_client_factory(mock_connection, mock_host, mock_transport, mock_client):
    HiveMetastoreHook()

    factory, mechanism, _ = mock_transport.call_args.args
    assert mechanism == "GSSAPI"
    assert factory() is mock_client.return_value
    mock_client.assert_called_once_with(host="metastore", service="custom")
