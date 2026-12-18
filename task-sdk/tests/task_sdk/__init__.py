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

from typing import TYPE_CHECKING, Any

import httpx2

from airflow.sdk.api.client import Client
from airflow.sdk.execution_time.comms import BundleInfo

if TYPE_CHECKING:
    from pydantic import BaseModel

FAKE_BUNDLE = BundleInfo(name="anything", version="any")


def model_spec(model: type[BaseModel]) -> list[str]:
    """
    Return the names a mock of ``model`` may have: its fields and its class attributes.

    ``spec=model`` misses the fields, which pydantic keeps off the class.
    """
    return [*model.model_fields, *dir(model)]


def make_client(transport: httpx2.MockTransport, **kwargs: Any) -> Client:
    """Get a client with a custom transport."""
    return Client(base_url="test://server", token="", transport=transport, **kwargs)


def make_client_w_dry_run() -> Client:
    """Get a client with dry_run enabled."""
    return Client(base_url=None, dry_run=True, token="")


def make_client_w_responses(responses: list[httpx2.Response]) -> Client:
    """Get a client with custom responses."""

    def handle_request(request: httpx2.Request) -> httpx2.Response:
        return responses.pop(0)

    return Client(
        base_url=None, dry_run=True, token="", mounts={"'http://": httpx2.MockTransport(handle_request)}
    )
