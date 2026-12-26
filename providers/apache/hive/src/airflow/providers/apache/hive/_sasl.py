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
"""SASL client compatibility for the Hive Metastore transport."""

from __future__ import annotations

import struct
from typing import Any

from puresasl import QOP
from pyhive.hive import get_sasl_client as get_native_sasl_client
from pyhive.sasl_compat import PureSASLClient


# TODO: Replace this adapter with a compatible upstream client that fixes
# PyHive's reversed wrap/unwrap calls and missing protected-frame length
# handling, or evaluate Thrift's built-in TSaslClientTransport as an alternative.
class _PureSASLClient(PureSASLClient):
    """
    Adapt pure-sasl's security layer to thrift-sasl's framed interface.

    thrift-sasl frames auth messages itself, but for protected messages expects
    encode to include and decode to consume the four-byte frame length.
    """

    def encode(self, outgoing: bytes) -> tuple[bool, bytes | None]:
        self.error = None
        try:
            if self.qop == QOP.AUTH:
                return True, outgoing
            wrapped = self.wrap(outgoing)
            return True, struct.pack(">I", len(wrapped)) + wrapped
        except Exception as exc:
            self.error = str(exc)
            return False, None

    def decode(self, incoming: bytes) -> tuple[bool, bytes | None]:
        self.error = None
        try:
            return True, self.unwrap(incoming[4:])
        except Exception as exc:
            self.error = str(exc)
            return False, None


def get_gssapi_sasl_client(host: str, service: str) -> Any:
    """Prefer python-sasl and provide a compatible pure-sasl fallback."""
    try:
        return get_native_sasl_client(host=host, sasl_auth="GSSAPI", service=service)
    except ImportError:
        return _PureSASLClient(host=host, service=service)
