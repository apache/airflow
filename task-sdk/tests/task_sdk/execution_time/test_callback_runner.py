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

import pytest

from airflow.sdk import Asset, AssetAlias, Metadata
from airflow.sdk.execution_time.callback_runner import (
    create_async_executable_runner,
    create_executable_runner,
)
from airflow.sdk.execution_time.context import OutletEventAccessors

ASSET = Asset("s3://bucket/key")
LOGGER = logging.getLogger(__name__)

PARTITION_KEYS_CASES = [
    pytest.param("us", {"us"}, id="single-key"),
    pytest.param(["us", "eu"], {"us", "eu"}, id="key-list"),
]


@pytest.mark.parametrize(("partition_keys", "expected"), PARTITION_KEYS_CASES)
def test_yielded_metadata_adds_partition_keys(partition_keys, expected):
    def func():
        yield Metadata(ASSET, partition_keys=partition_keys)

    outlet_events = OutletEventAccessors()
    create_executable_runner(func, outlet_events, logger=LOGGER).run()

    assert outlet_events[ASSET].partition_keys == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(("partition_keys", "expected"), PARTITION_KEYS_CASES)
async def test_async_yielded_metadata_adds_partition_keys(partition_keys, expected):
    async def func():
        yield Metadata(ASSET, partition_keys=partition_keys)

    outlet_events = OutletEventAccessors()
    await create_async_executable_runner(func, outlet_events, logger=LOGGER).run()

    assert outlet_events[ASSET].partition_keys == expected


def test_yielded_metadata_rejects_empty_partition_key():
    def func():
        yield Metadata(ASSET, partition_keys="")

    with pytest.raises(ValueError, match="must not be empty"):
        create_executable_runner(func, OutletEventAccessors(), logger=LOGGER).run()


def test_metadata_rejects_partition_keys_with_alias():
    with pytest.raises(TypeError, match="partition_keys cannot be combined with alias"):
        Metadata(ASSET, alias=AssetAlias("alias"), partition_keys="us")
