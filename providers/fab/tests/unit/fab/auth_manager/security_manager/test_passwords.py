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

import pytest

from airflow.providers.fab.auth_manager.security_manager.passwords import (
    is_empty_password,
    is_valid_password_format,
)


@pytest.mark.parametrize(
    ("password", "expected"),
    [
        pytest.param("", True, id="empty"),
        pytest.param("\x00", True, id="nul"),
        pytest.param("\x00" * 8, True, id="nul-only"),
        pytest.param(" ", False, id="space"),
        pytest.param("a", False, id="plain"),
        pytest.param("\x00a", False, id="leading-nul"),
        pytest.param("a\x00", False, id="trailing-nul"),
    ],
)
def test_is_empty_password(password, expected):
    assert is_empty_password(password) is expected


@pytest.mark.parametrize(
    ("password", "expected"),
    [
        pytest.param("", True, id="empty"),
        pytest.param("a", True, id="plain"),
        pytest.param("\U0001f600", True, id="surrogate-pair-from-json"),
        pytest.param("\ud800", False, id="lone-high-surrogate"),
        pytest.param("a\udc00", False, id="lone-low-surrogate"),
    ],
)
def test_is_valid_password_format(password, expected):
    assert is_valid_password_format(password) is expected
