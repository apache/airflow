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

from unittest.mock import patch

import pytest

from airflow.models.connection import Connection
from airflow.providers.common.compat.sdk import BaseHook

from unit.common.ai.hooks.conn_registry import ConnRegistry


@pytest.fixture
def registry():
    """Patch connection and hook lookup onto a registry the test populates."""
    reg = ConnRegistry()
    with (
        patch.object(BaseHook, "get_connection", side_effect=reg.get_connection, autospec=True),
        # autospec binds the Connection as self, so get_hook knows which conn_id called it.
        patch.object(Connection, "get_hook", side_effect=reg.get_hook, autospec=True),
        patch(
            "airflow.providers.common.ai.hooks.pydantic_ai._get_registered_hooks",
            autospec=True,
            return_value=reg.hooks,
        ),
    ):
        yield reg
