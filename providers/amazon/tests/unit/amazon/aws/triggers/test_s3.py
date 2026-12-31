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

import asyncio
import itertools
import logging
from contextlib import aclosing, suppress
from datetime import UTC, datetime, timedelta
from unittest import mock as async_mock

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError

from airflow.providers.amazon.aws.triggers.s3 import (
    S3KeysUnchangedTrigger,
    S3KeyTrigger,
    S3KeyUpdateTrigger,
)
from airflow.triggers.base import TriggerEvent


class TestS3KeyTrigger:
    def test_serialization(self):
        """
        Asserts that the TaskStateTrigger correctly serializes its arguments
        and classpath.
        """
        trigger = S3KeyTrigger(
            bucket_key="s3://test_bucket/file",
            bucket_name="test_bucket",
            wildcard_match=True,
            metadata_keys=["Size", "LastModified"],
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.s3.S3KeyTrigger"
        assert kwargs == {
            "bucket_name": "test_bucket",
            "bucket_key": "s3://test_bucket/file",
            "wildcard_match": True,
            "aws_conn_id": "aws_default",
            "hook_params": {},
            "poke_interval": 5.0,
            "should_check_fn": False,
            "use_regex": False,
            "verify": None,
            "region_name": None,
            "botocore_config": None,
            "metadata_keys": ["Size", "LastModified"],
        }

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    async def test_run_success(self, mock_client):
        """
        Test if the task is run is in triggerr successfully.
        """
        mock_client.return_value.return_value.check_key.return_value = True
        trigger = S3KeyTrigger(bucket_key="test_bucket/file", bucket_name="test_bucket")
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)

        assert task.done() is True
        result = await task
        assert result == TriggerEvent({"status": "success"})
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.check_key_async")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    async def test_run_pending(self, mock_client, mock_check_key_async):
        """
        Test if the task is run is in trigger successfully and set check_key to return false.
        """
        mock_check_key_async.return_value = False
        trigger = S3KeyTrigger(bucket_key="test_bucket/file", bucket_name="test_bucket")
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)

        assert task.done() is False
        asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_files_async")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.check_key_async")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    async def test_run_with_metadata(
        self,
        mock_get_async_conn,
        mock_check_key_async,
        mock_get_head_object_async,
        mock_get_files_async,
    ):
        """Test if the task retrieves metadata correctly when should_check_fn is True."""
        mock_check_key_async.return_value = True
        mock_get_files_async.return_value = ["file1.txt", "file2.txt"]

        async def fake_get_head_object_async(*args, **kwargs):
            key = kwargs.get("key")
            if key == "file1.txt":
                return {"ContentLength": 1024, "LastModified": "2023-10-01T12:00:00Z"}
            if key == "file2.txt":
                return {"ContentLength": 2048, "LastModified": "2023-10-02T12:00:00Z"}

        mock_get_head_object_async.side_effect = fake_get_head_object_async
        mock_get_async_conn.return_value.__aenter__.return_value = async_mock.sentinel.client
        trigger = S3KeyTrigger(
            bucket_key="test_bucket/file",
            bucket_name="test_bucket",
            should_check_fn=True,
            metadata_keys=["Size", "LastModified"],
            poke_interval=0.1,  # reduce waiting time
        )
        result = await asyncio.wait_for(trigger.run().__anext__(), timeout=2)
        expected = TriggerEvent(
            {
                "status": "running",
                "files": [
                    {"Size": 1024, "LastModified": "2023-10-01T12:00:00Z", "Key": "file1.txt"},
                    {"Size": 2048, "LastModified": "2023-10-02T12:00:00Z", "Key": "file2.txt"},
                ],
            }
        )

        assert result == expected

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_files_async")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.check_key_async")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    async def test_run_with_all_metadata(
        self, mock_get_async_conn, mock_check_key_async, mock_get_head_object_async, mock_get_files_async
    ):
        """
        Test if the task retrieves all metadata when metadata_keys contains '*'.
        """
        mock_check_key_async.return_value = True
        mock_get_files_async.return_value = ["file1.txt"]

        async def fake_get_head_object_async(*args, **kwargs):
            return {
                "ContentLength": 1024,
                "LastModified": "2023-10-01T12:00:00Z",
                "ETag": "abc123",
            }

        mock_get_head_object_async.side_effect = fake_get_head_object_async
        mock_get_async_conn.return_value.__aenter__.return_value = async_mock.sentinel.client
        trigger = S3KeyTrigger(
            bucket_key="test_bucket/file",
            bucket_name="test_bucket",
            should_check_fn=True,
            metadata_keys=["*"],
            poke_interval=0.1,
        )
        result = await asyncio.wait_for(trigger.run().__anext__(), timeout=2)
        expected = TriggerEvent(
            {
                "status": "running",
                "files": [
                    {
                        "ContentLength": 1024,
                        "LastModified": "2023-10-01T12:00:00Z",
                        "ETag": "abc123",
                        "Key": "file1.txt",
                    }
                ],
            }
        )
        assert result == expected


class TestS3KeysUnchangedTrigger:
    def test_serialization(self):
        """
        Asserts that the S3KeysUnchangedTrigger correctly serializes its arguments
        and classpath.
        """
        trigger = S3KeysUnchangedTrigger(
            bucket_name="test_bucket",
            prefix="test",
            inactivity_period=1,
            min_objects=1,
            inactivity_seconds=0,
            previous_objects=None,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.amazon.aws.triggers.s3.S3KeysUnchangedTrigger"
        assert kwargs == {
            "bucket_name": "test_bucket",
            "prefix": "test",
            "inactivity_period": 1,
            "min_objects": 1,
            "inactivity_seconds": 0,
            "previous_objects": set(),
            "allow_delete": True,
            "aws_conn_id": "aws_default",
            "last_activity_time": None,
            "hook_params": {},
            "verify": None,
            "region_name": None,
            "botocore_config": None,
            "polling_period_seconds": 60,
        }

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    async def test_run_wait(self, mock_client):
        """Test if the task is run in trigger successfully."""
        mock_client.return_value.return_value.check_key.return_value = True
        trigger = S3KeysUnchangedTrigger(bucket_name="test_bucket", prefix="test")
        with mock_client:
            task = asyncio.create_task(trigger.run().__anext__())
            await asyncio.sleep(0.5)

            assert task.done() is True
            asyncio.get_event_loop().stop()

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.asyncio.sleep", new_callable=async_mock.AsyncMock
    )
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.is_keys_unchanged_async")
    async def test_run_waits_between_checks(self, mock_is_keys_unchanged, mock_client, mock_sleep):
        """The trigger sleeps for ``polling_period_seconds`` between two checks of the bucket."""
        mock_is_keys_unchanged.side_effect = [{"status": "pending"}, {"status": "success"}]
        trigger = S3KeysUnchangedTrigger(bucket_name="test_bucket", prefix="test", polling_period_seconds=7)
        actual = [event async for event in trigger.run()]
        assert actual == [TriggerEvent({"status": "success"})]
        mock_sleep.assert_awaited_once_with(7)

    def test_run_raise_value_error(self):
        """
        Test if the S3KeysUnchangedTrigger raises Value error for negative inactivity_period.
        """
        with pytest.raises(ValueError, match="inactivity_period must be non-negative"):
            S3KeysUnchangedTrigger(bucket_name="test_bucket", prefix="test", inactivity_period=-100)

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.is_keys_unchanged_async")
    async def test_run_success(self, mock_is_keys_unchanged, mock_client):
        """
        Test if the task is run in triggerer successfully.
        """
        mock_is_keys_unchanged.return_value = {"status": "success"}
        trigger = S3KeysUnchangedTrigger(bucket_name="test_bucket", prefix="test")
        generator = trigger.run()
        actual = await generator.asend(None)
        assert TriggerEvent({"status": "success"}) == actual

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.is_keys_unchanged_async")
    async def test_run_pending(self, mock_is_keys_unchanged, mock_client):
        """Test if the task is run in triggerer successfully."""
        mock_is_keys_unchanged.return_value = {"status": "pending", "last_activity_time": datetime.now()}
        trigger = S3KeysUnchangedTrigger(bucket_name="test_bucket", prefix="test")
        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)
        # TriggerEvent was not returned
        assert task.done() is False
        asyncio.get_event_loop().stop()


def _head(etag, last_modified=None, size=None):
    """Build a head_object response pointing at ``etag``. ``None`` means the key is absent."""
    if etag is None:
        return None
    return {"ETag": etag, "LastModified": last_modified, "ContentLength": size}


async def _collect(trigger, count):
    """Pull ``count`` payloads off the trigger, giving up after ten seconds."""
    payloads = []
    generator = trigger.run()
    async with aclosing(generator):

        async def pump():
            async for event in generator:
                payloads.append(event.payload)
                if len(payloads) >= count:
                    return

        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(pump(), timeout=10)
    return payloads


class _StopPolling(Exception):
    """Raised from the trigger's sleep to end its endless loop."""


async def _collect_until_sleep(trigger, number):
    """
    Return every payload emitted before the trigger starts its sleep ``number``, without waiting.

    The trigger sleeps after each poll and after each failed read of its state. It saves the state
    of a poll at the start of the next one, so checking that save takes one more sleep.
    """
    payloads = []
    sleeps = itertools.count(1)

    async def sleep(delay):
        if next(sleeps) >= number:
            raise _StopPolling

    with async_mock.patch("airflow.providers.amazon.aws.triggers.s3.asyncio", wraps=asyncio) as mock_asyncio:
        mock_asyncio.sleep.side_effect = sleep
        with suppress(_StopPolling):
            async for event in trigger.run():
                payloads.append(event.payload)
    return payloads


async def _assert_not_saved_until_the_sleep_ends(trigger, store, *, events):
    """
    Take ``events`` events, then let the trigger reach its sleep and check that nothing was saved.

    ``trigger.poke_interval`` must be long enough that the sleep is still running when checked.
    """
    async with aclosing(trigger.run()) as generator:
        for _ in range(events):
            await anext(generator)
        store.aset.assert_not_awaited()
        resumed = asyncio.ensure_future(anext(generator))
        await asyncio.sleep(0)
        store.aset.assert_not_awaited()
        resumed.cancel()
        with suppress(asyncio.CancelledError):
            await resumed


@pytest.fixture
def no_save_delay():
    """Save state on the first poll after an event, so tests need not wait ten seconds."""
    with async_mock.patch("airflow.providers.amazon.aws.triggers.s3._SAVE_DELAY_SECONDS", 0):
        yield


def _client_error(status, code):
    return ClientError({"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "op")


LEGACY_MULTI_ASSET_ERROR = ValueError(
    "Task has 2 concrete inlets and outlets — use context['asset_state_store'][MY_ASSET] to specify which"
)

# The store raises AirflowRuntimeError for an API server error, and a custom
# [workers] state_store_backend can raise anything.
STORE_ERRORS = [
    pytest.param(OSError("backend unreachable"), id="backend_os_error"),
    pytest.param(ValueError("backend refused the value"), id="backend_value_error"),
    pytest.param(RuntimeError("API_SERVER_ERROR: 503"), id="api_server_error"),
]

TRANSIENT_ERRORS = [
    pytest.param(_client_error(503, "SlowDown"), id="5xx"),
    pytest.param(_client_error(400, "RequestTimeout"), id="throttling_code"),
    pytest.param(EndpointConnectionError(endpoint_url="https://s3"), id="connection"),
    pytest.param(ReadTimeoutError(endpoint_url="https://s3"), id="read_timeout"),
]


def _store(stored=None, *, supports_async=True):
    """Build an asset state store accessor; pre-3.3.2 accessors only have get/set."""
    methods = ["get", "set", "aget", "aset"] if supports_async else ["get", "set"]
    store = async_mock.MagicMock(spec=methods)
    store.get.return_value = stored
    if supports_async:
        store.aget = async_mock.AsyncMock(spec=["__call__"], return_value=stored)
        store.aset = async_mock.AsyncMock(spec=["__call__"])
    return store


@pytest.mark.usefixtures("no_save_delay")
@async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
class TestS3KeyUpdateTrigger:
    @staticmethod
    def _conn(mock_get_async_conn):
        client = async_mock.MagicMock(spec=["head_object", "head_bucket"])
        client.head_bucket = async_mock.AsyncMock(spec=["__call__"])
        mock_get_async_conn.return_value.__aenter__.return_value = client

    def test_serialize_round_trip(self, mock_get_async_conn):
        trigger = S3KeyUpdateTrigger(
            bucket_name="my-bucket",
            bucket_key="reports/daily.csv",
            aws_conn_id="my_conn",
            poke_interval=5,
            region_name="eu-west-1",
            verify=False,
            botocore_config={"retries": {"max_attempts": 3}},
            last_seen_etag='"aaa"',
            hook_params={"transfer_config_args": {"use_threads": False}},
        )
        classpath, kwargs = trigger.serialize()

        assert classpath == "airflow.providers.amazon.aws.triggers.s3.S3KeyUpdateTrigger"
        assert kwargs == {
            "bucket_name": "my-bucket",
            "bucket_key": "reports/daily.csv",
            "aws_conn_id": "my_conn",
            "poke_interval": 5,
            "region_name": "eu-west-1",
            "verify": False,
            "botocore_config": {"retries": {"max_attempts": 3}},
            "last_seen_etag": '"aaa"',
            "hook_params": {"transfer_config_args": {"use_threads": False}},
            "max_upload_duration": None,
        }
        assert S3KeyUpdateTrigger(**kwargs).serialize() == (classpath, kwargs)

    def test_serialize_round_trip_for_prefix(self, mock_get_async_conn):
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", max_upload_duration=600)
        classpath, kwargs = trigger.serialize()

        assert kwargs["max_upload_duration"] == 600
        assert S3KeyUpdateTrigger(**kwargs).serialize() == (classpath, kwargs)

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_emits_current_object_on_first_poll(self, mock_head, mock_get_async_conn):
        """With no watermark the current object is itself the first event."""
        self._conn(mock_get_async_conn)
        mock_head.side_effect = [_head('"aaa"')]
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)

        payloads = await _collect(trigger, 1)

        assert [(p["etag"], p["previous_etag"]) for p in payloads] == [('"aaa"', None)]

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_silent_while_etag_unchanged(self, mock_head, mock_get_async_conn):
        """An object that has not changed must not schedule anything."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head('"aaa"')
        trigger = S3KeyUpdateTrigger(
            bucket_name="b", bucket_key="k", poke_interval=0.01, last_seen_etag='"aaa"'
        )

        payloads = await _collect_until_sleep(trigger, 3)

        assert payloads == []
        mock_head.assert_awaited()

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_emits_once_per_update(self, mock_head, mock_get_async_conn):
        """Each new ETag produces exactly one event carrying the ETag it replaced."""
        self._conn(mock_get_async_conn)
        mock_head.side_effect = [_head('"aaa"'), _head('"bbb"'), _head('"bbb"'), _head('"ccc"')]
        trigger = S3KeyUpdateTrigger(
            bucket_name="b", bucket_key="k", poke_interval=0.01, last_seen_etag='"aaa"'
        )

        payloads = await _collect(trigger, 2)

        assert [(p["previous_etag"], p["etag"]) for p in payloads] == [('"aaa"', '"bbb"'), ('"bbb"', '"ccc"')]

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_silent_while_key_absent(self, mock_head, mock_get_async_conn):
        """Watching a key that does not exist yet waits for it rather than failing."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head(None)
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)

        payloads = await _collect_until_sleep(trigger, 3)

        assert payloads == []

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_fires_once_the_key_appears(self, mock_head, mock_get_async_conn):
        self._conn(mock_get_async_conn)
        mock_head.side_effect = [_head(None), _head(None), _head('"aaa"')]
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)

        payloads = await _collect(trigger, 1)

        assert [p["etag"] for p in payloads] == ['"aaa"']

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_event_payload_fields(self, mock_head, mock_get_async_conn):
        """The event reports bucket, key, size and an ISO-8601 last_modified."""
        self._conn(mock_get_async_conn)
        mock_head.side_effect = [_head('"aaa"', last_modified=datetime(2026, 10, 5, 12, 0, 0), size=42)]
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)

        payloads = await _collect(trigger, 1)

        assert payloads == [
            {
                "bucket_name": "b",
                "bucket_key": "k",
                "etag": '"aaa"',
                "previous_etag": None,
                "last_modified": "2026-10-05T12:00:00",
                "size": 42,
            }
        ]

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @pytest.mark.parametrize("supports_async", [True, False], ids=["async", "sync_fallback"])
    async def test_resumes_from_the_stored_watermark(self, mock_head, mock_get_async_conn, supports_async):
        """A restarted triggerer must not re-emit an object it already reported."""
        self._conn(mock_get_async_conn)
        store = _store('"bbb"', supports_async=supports_async)
        mock_head.return_value = _head('"bbb"')
        trigger = S3KeyUpdateTrigger(
            bucket_name="b", bucket_key="k", poke_interval=0.01, last_seen_etag='"aaa"'
        )
        trigger.asset_state_store = store

        payloads = await _collect_until_sleep(trigger, 3)

        assert payloads == []
        if supports_async:
            store.aget.assert_awaited_once_with(trigger._watermark_key)
            store.get.assert_not_called()
        else:
            store.get.assert_called_once_with(trigger._watermark_key)

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @pytest.mark.parametrize("supports_async", [True, False], ids=["async", "sync_fallback"])
    async def test_persists_the_watermark_on_each_event(self, mock_head, mock_get_async_conn, supports_async):
        self._conn(mock_get_async_conn)
        store = _store(supports_async=supports_async)
        mock_head.side_effect = itertools.chain([_head('"aaa"')], itertools.repeat(_head('"bbb"')))
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = store

        payloads = await _collect_until_sleep(trigger, 4)

        assert [p["etag"] for p in payloads] == ['"aaa"', '"bbb"']
        key = trigger._watermark_key
        set_method = store.aset if supports_async else store.set
        assert [c.args for c in set_method.call_args_list] == [(key, '"aaa"'), (key, '"bbb"')]

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.AIRFLOW_V_3_5_PLUS", False)
    @pytest.mark.parametrize("supports_async", [True, False], ids=["async", "sync_fallback"])
    async def test_keeps_the_watermark_in_memory_for_multiple_assets(
        self, mock_head, mock_get_async_conn, supports_async
    ):
        """Before Airflow 3.5.0 the store refuses a trigger shared by several assets."""
        self._conn(mock_get_async_conn)
        store = _store(supports_async=supports_async)
        get_method = store.aget if supports_async else store.get
        set_method = store.aset if supports_async else store.set
        get_method.side_effect = LEGACY_MULTI_ASSET_ERROR
        set_method.side_effect = LEGACY_MULTI_ASSET_ERROR
        mock_head.side_effect = itertools.chain(
            [_head('"aaa"'), _head('"aaa"')], itertools.repeat(_head('"bbb"'))
        )
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = store
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect_until_sleep(trigger, 5)

        assert [(p["previous_etag"], p["etag"]) for p in payloads] == [(None, '"aaa"'), ('"aaa"', '"bbb"')]
        assert set_method.call_count == 2
        trigger._log.warning.assert_called_once()

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @pytest.mark.parametrize("missing_attribute", [True, False])
    async def test_keeps_the_watermark_in_memory_without_store(
        self, mock_head, mock_get_async_conn, missing_attribute
    ):
        self._conn(mock_get_async_conn)
        mock_head.side_effect = [_head('"aaa"'), _head('"bbb"')]
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        if missing_attribute:
            trigger.__dict__.pop("asset_state_store", None)
        else:
            trigger.asset_state_store = None
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect(trigger, 2)

        assert [p["etag"] for p in payloads] == ['"aaa"', '"bbb"']
        trigger._log.warning.assert_called_once()

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_fires_again_after_delete_and_reupload(self, mock_head, mock_get_async_conn):
        """Re-uploading identical content after a delete is a new object, as in prefix mode."""
        self._conn(mock_get_async_conn)
        store = _store()
        mock_head.side_effect = itertools.chain(
            [_head('"aaa"'), _head(None), _head(None)], itertools.repeat(_head('"aaa"'))
        )
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = store

        payloads = await _collect_until_sleep(trigger, 6)

        assert [(p["previous_etag"], p["etag"]) for p in payloads] == [(None, '"aaa"'), (None, '"aaa"')]
        key = trigger._watermark_key
        assert [c.args for c in store.aset.call_args_list] == [(key, '"aaa"'), (key, ""), (key, '"aaa"')]

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_resumes_after_a_stored_deletion(self, mock_head, mock_get_async_conn):
        """A key deleted before a restart reports no previous ETag when it comes back."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head('"aaa"')
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = _store("")

        payloads = await _collect(trigger, 1)

        assert [(p["previous_etag"], p["etag"]) for p in payloads] == [(None, '"aaa"')]

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_saves_the_watermark_only_after_the_sleep(self, mock_head, mock_get_async_conn):
        """The ETag must not be stored before the triggerer has had a poll interval to persist the event."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head('"aaa"')
        store = _store()
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=60)
        trigger.asset_state_store = store

        await _assert_not_saved_until_the_sleep_ends(trigger, store, events=1)

    @pytest.mark.asyncio
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3._SAVE_DELAY_SECONDS", 10)
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.time", autospec=True)
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_waits_the_save_delay_however_short_the_poke_interval(
        self, mock_head, mock_time, mock_get_async_conn
    ):
        """A short poke_interval must not save the state before the triggerer persisted the event."""
        self._conn(mock_get_async_conn)
        clock = [0.0]
        mock_time.monotonic.side_effect = lambda: clock[0]
        polled = asyncio.Event()

        def head(**kwargs):
            polled.set()
            return _head('"aaa"')

        mock_head.side_effect = head
        store = _store()
        saved = asyncio.Event()
        store.aset.side_effect = lambda *args: saved.set()
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = store

        async with aclosing(trigger.run()) as generator:
            await anext(generator)
            clock[0] = 9.0
            polled.clear()
            resumed = asyncio.ensure_future(anext(generator))
            await asyncio.wait_for(polled.wait(), timeout=10)
            store.aset.assert_not_awaited()

            clock[0] = 10.0
            await asyncio.wait_for(saved.wait(), timeout=10)
            resumed.cancel()
            with suppress(asyncio.CancelledError):
                await resumed

        store.aset.assert_awaited_once_with(trigger._watermark_key, '"aaa"')

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @pytest.mark.parametrize("error", TRANSIENT_ERRORS)
    async def test_retries_after_a_transient_error(self, mock_head, mock_get_async_conn, error):
        self._conn(mock_get_async_conn)
        mock_head.side_effect = [error, _head('"aaa"')]
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = _store()
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect(trigger, 1)

        assert [p["etag"] for p in payloads] == ['"aaa"']
        trigger._log.warning.assert_called_once()

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_fails_on_a_persistent_error(self, mock_head, mock_get_async_conn):
        self._conn(mock_get_async_conn)
        mock_head.side_effect = _client_error(403, "AccessDenied")
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)

        with pytest.raises(ClientError, match="AccessDenied"):
            await _collect(trigger, 1)

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_ignores_invalid_stored_state(self, mock_head, mock_get_async_conn):
        """A value the trigger did not write, e.g. through the REST API, must not stop it."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head('"aaa"')
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = _store({"etag": '"aaa"'})
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect(trigger, 1)

        assert [(p["previous_etag"], p["etag"]) for p in payloads] == [(None, '"aaa"')]
        trigger._log.warning.assert_called_once()

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_fails_when_the_bucket_does_not_exist(self, mock_head, mock_get_async_conn):
        """head_object answers 404 for a missing bucket too, so the trigger must not wait forever."""
        self._conn(mock_get_async_conn)
        client = mock_get_async_conn.return_value.__aenter__.return_value
        client.head_bucket.side_effect = _client_error(404, "404")
        mock_head.return_value = None
        trigger = S3KeyUpdateTrigger(bucket_name="typo", bucket_key="k", poke_interval=0.01)

        with pytest.raises(ValueError, match="'typo' does not exist"):
            await _collect(trigger, 1)

        client.head_bucket.assert_awaited_once_with(Bucket="typo")

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @pytest.mark.parametrize(
        ("bucket_errors", "expected_checks"),
        [
            pytest.param([None], 1, id="exists"),
            pytest.param([_client_error(403, "403")], 1, id="forbidden"),
            pytest.param([_client_error(503, "503"), None], 2, id="transient_then_exists"),
        ],
    )
    async def test_checks_the_bucket_until_it_is_known(
        self, mock_head, mock_get_async_conn, bucket_errors, expected_checks
    ):
        """A bucket that exists, or that the connection may not inspect, is only checked once."""
        self._conn(mock_get_async_conn)
        client = mock_get_async_conn.return_value.__aenter__.return_value
        client.head_bucket.side_effect = bucket_errors
        mock_head.side_effect = itertools.chain([None, None, None], itertools.repeat(_head('"aaa"')))
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = _store()

        payloads = await _collect(trigger, 1)

        assert [p["etag"] for p in payloads] == ['"aaa"']
        assert client.head_bucket.await_count == expected_checks

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    async def test_fails_on_not_implemented(self, mock_head, mock_get_async_conn):
        self._conn(mock_get_async_conn)
        mock_head.side_effect = _client_error(501, "NotImplemented")
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)

        with pytest.raises(ClientError, match="NotImplemented"):
            await _collect(trigger, 1)

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @pytest.mark.parametrize("error", STORE_ERRORS)
    async def test_retries_a_failed_load(self, mock_head, mock_get_async_conn, error):
        """Starting without the stored ETag would fire again for an object already reported."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head('"bbb"')
        store = _store()
        store.aget.side_effect = [error, '"bbb"']
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = store
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect_until_sleep(trigger, 3)

        assert payloads == []
        assert store.aget.await_count == 2
        trigger._log.warning.assert_called_once()

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @async_mock.patch("airflow.providers.amazon.aws.triggers.s3.AIRFLOW_V_3_5_PLUS", True)
    async def test_retries_the_multi_asset_error_on_airflow_3_5(self, mock_head, mock_get_async_conn):
        """Airflow 3.5.0+ supports a trigger shared by several assets, so the error is a real failure."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head('"bbb"')
        store = _store()
        store.aget.side_effect = [LEGACY_MULTI_ASSET_ERROR, '"bbb"']
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = store
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect_until_sleep(trigger, 3)

        assert payloads == []
        assert store.aget.await_count == 2

    @pytest.mark.asyncio
    @async_mock.patch(
        "airflow.providers.amazon.aws.triggers.s3.S3Hook.get_head_object_async",
        new_callable=async_mock.AsyncMock,
    )
    @pytest.mark.parametrize("error", STORE_ERRORS)
    async def test_retries_a_failed_save(self, mock_head, mock_get_async_conn, error):
        """A store error must not fail the trigger, which would replay events from the older state."""
        self._conn(mock_get_async_conn)
        mock_head.return_value = _head('"aaa"')
        store = _store()
        store.aset.side_effect = [error, None]
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", poke_interval=0.01)
        trigger.asset_state_store = store
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect_until_sleep(trigger, 4)

        assert [p["etag"] for p in payloads] == ['"aaa"']
        key = trigger._watermark_key
        assert [c.args for c in store.aset.call_args_list] == [(key, '"aaa"'), (key, '"aaa"')]
        trigger._log.warning.assert_called_once()

    @pytest.mark.parametrize(
        "other_kwargs",
        [
            {"bucket_name": "other", "bucket_key": "k"},
            {"bucket_name": "b", "bucket_key": "other"},
            {"bucket_name": "b", "bucket_key": "k", "aws_conn_id": "other"},
            {"bucket_name": "b", "bucket_key": "k", "region_name": "other"},
        ],
    )
    def test_watermark_key_is_unique_per_watched_object(self, mock_get_async_conn, other_kwargs):
        """Watchers on one asset share a state store, so each object needs its own key."""
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="k")

        assert trigger._watermark_key != S3KeyUpdateTrigger(**other_kwargs)._watermark_key


def _obj(key, etag, last_modified=datetime(2026, 10, 5, 12, 0, 0, tzinfo=UTC), size=1):
    return {"Key": key, "ETag": etag, "LastModified": last_modified, "Size": size}


def _paginating_client(*listings):
    """
    Build a client whose ``list_objects_v2`` returns one listing per poll, split over two pages.

    The last listing repeats once the others are used up.
    """

    async def paginate(**kwargs):
        objects = next(remaining, listings[-1])
        middle = len(objects) // 2
        for page in (objects[:middle], objects[middle:]):
            yield {"Contents": page} if page else {}

    remaining = iter(listings)
    paginator = async_mock.MagicMock(spec=["paginate"])
    paginator.paginate.side_effect = paginate
    client = async_mock.MagicMock(spec=["get_paginator"])
    client.get_paginator.return_value = paginator
    return client


@pytest.mark.usefixtures("no_save_delay")
@async_mock.patch("airflow.providers.amazon.aws.triggers.s3.S3Hook.get_async_conn")
class TestS3KeyUpdateTriggerPrefix:
    @staticmethod
    def _conn(mock_get_async_conn, *listings):
        client = _paginating_client(*listings)
        mock_get_async_conn.return_value.__aenter__.return_value = client
        return client

    def test_rejects_last_seen_etag_for_prefix(self, mock_get_async_conn):
        with pytest.raises(ValueError, match="last_seen_etag"):
            S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", last_seen_etag='"aaa"')

    def test_rejects_max_upload_duration_for_a_single_key(self, mock_get_async_conn):
        with pytest.raises(ValueError, match="max_upload_duration"):
            S3KeyUpdateTrigger(bucket_name="b", bucket_key="k", max_upload_duration=600)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("max_upload_duration", "expected"),
        [
            pytest.param(None, ["dir/late.csv", "dir/new.csv"], id="default-hour"),
            pytest.param(600, ["dir/new.csv"], id="ten-minutes"),
        ],
    )
    async def test_skips_objects_older_than_the_window(
        self, mock_get_async_conn, max_upload_duration, expected
    ):
        """An object dated more than max_upload_duration before the newest one is not compared."""
        noon = datetime(2026, 10, 5, 12, 0, 0, tzinfo=UTC)
        self._conn(
            mock_get_async_conn,
            [_obj("dir/a.csv", '"a1"', last_modified=noon)],
            [
                _obj("dir/a.csv", '"a1"', last_modified=noon),
                # A multipart upload started at 11:30 and finished after the first listing.
                _obj("dir/late.csv", '"l1"', last_modified=noon - timedelta(minutes=30)),
                _obj("dir/stale.csv", '"s1"', last_modified=noon - timedelta(hours=2)),
                _obj("dir/new.csv", '"n1"', last_modified=noon + timedelta(minutes=5)),
            ],
        )
        trigger = S3KeyUpdateTrigger(
            bucket_name="b", bucket_key="dir/", poke_interval=0.01, max_upload_duration=max_upload_duration
        )

        payloads = await _collect_until_sleep(trigger, 3)

        assert [p["bucket_key"] for p in payloads] == expected

    @pytest.mark.asyncio
    async def test_saves_a_cutoff_that_moved_without_changing_recent(self, mock_get_async_conn):
        """A restart must not compare again an object reported before the cutoff moved past it."""
        noon = datetime(2026, 10, 5, 12, 0, 0, tzinfo=UTC)
        self._conn(
            mock_get_async_conn,
            [_obj("dir/a.csv", '"a1"', last_modified=noon)],
            [
                # Copied in place: same ETag, newer LastModified.
                _obj("dir/a.csv", '"a1"', last_modified=noon + timedelta(hours=1)),
                _obj("dir/late.csv", '"l1"', last_modified=noon - timedelta(minutes=30)),
            ],
        )
        store = _store()
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)
        trigger.asset_state_store = store

        payloads = await _collect_until_sleep(trigger, 4)

        assert [p["bucket_key"] for p in payloads] == ["dir/late.csv"]
        assert [c.args[1] for c in store.aset.call_args_list] == [
            {"since": "2026-10-05T11:00:00+00:00", "recent": {"dir/a.csv": '"a1"'}},
            {"since": "2026-10-05T12:00:00+00:00", "recent": {"dir/a.csv": '"a1"'}},
        ]

    def test_watermark_key_depends_on_the_window(self, mock_get_async_conn):
        def build_key(**kwargs):
            return S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", **kwargs)._watermark_key

        assert build_key(max_upload_duration=600) != build_key(max_upload_duration=7200)
        assert build_key() == build_key(max_upload_duration=3600)

    @pytest.mark.asyncio
    async def test_fires_for_a_rewrite_after_the_object_left_the_window(self, mock_get_async_conn):
        """The ETag of an object outside the window is not kept, so even a copy in place fires."""
        noon = datetime(2026, 10, 5, 12, 0, 0, tzinfo=UTC)
        self._conn(
            mock_get_async_conn,
            [
                _obj("dir/old.csv", '"o1"', last_modified=noon - timedelta(days=30)),
                _obj("dir/a.csv", '"a1"', last_modified=noon),
            ],
            [
                _obj("dir/old.csv", '"o1"', last_modified=noon + timedelta(minutes=5)),
                _obj("dir/a.csv", '"a1"', last_modified=noon),
            ],
        )
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)

        payloads = await _collect_until_sleep(trigger, 3)

        assert [(p["bucket_key"], p["previous_etag"]) for p in payloads] == [("dir/old.csv", None)]

    @pytest.mark.asyncio
    async def test_stores_only_objects_within_the_window(self, mock_get_async_conn):
        noon = datetime(2026, 10, 5, 12, 0, 0, tzinfo=UTC)
        self._conn(
            mock_get_async_conn,
            [
                _obj("dir/old.csv", '"o1"', last_modified=noon - timedelta(days=30)),
                _obj("dir/a.csv", '"a1"', last_modified=noon),
            ],
        )
        store = _store()
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)
        trigger.asset_state_store = store

        await _collect_until_sleep(trigger, 2)

        assert store.aset.call_args_list[0].args == (
            trigger._watermark_key,
            {"since": "2026-10-05T11:00:00+00:00", "recent": {"dir/a.csv": '"a1"'}},
        )

    @pytest.mark.asyncio
    async def test_records_existing_objects_then_fires_per_new_or_updated_object(self, mock_get_async_conn):
        """The first listing only sets the baseline; later changes fire oldest first."""
        later = datetime(2026, 10, 5, 13, 0, 0, tzinfo=UTC)
        client = self._conn(
            mock_get_async_conn,
            [_obj("dir/a.csv", '"a1"'), _obj("dir/b.csv", '"b1"')],
            [_obj("dir/a.csv", '"a1"'), _obj("dir/b.csv", '"b1"')],
            [
                _obj("dir/a.csv", '"a1"'),
                _obj("dir/b.csv", '"b2"', last_modified=later, size=7),
                _obj("dir/sub/c.csv", '"c1"'),
            ],
        )
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)

        payloads = await _collect(trigger, 2)

        assert payloads == [
            {
                "bucket_name": "b",
                "bucket_key": "dir/sub/c.csv",
                "etag": '"c1"',
                "previous_etag": None,
                "last_modified": "2026-10-05T12:00:00+00:00",
                "size": 1,
            },
            {
                "bucket_name": "b",
                "bucket_key": "dir/b.csv",
                "etag": '"b2"',
                "previous_etag": '"b1"',
                "last_modified": "2026-10-05T13:00:00+00:00",
                "size": 7,
            },
        ]
        client.get_paginator.assert_called_with("list_objects_v2")
        client.get_paginator.return_value.paginate.assert_called_with(Bucket="b", Prefix="dir/")

    @pytest.mark.asyncio
    async def test_ignores_folder_markers_and_deletions(self, mock_get_async_conn):
        """Folder objects never fire; a deleted object fires again as new once re-uploaded."""
        self._conn(
            mock_get_async_conn,
            [_obj("dir/", '"marker"'), _obj("dir/a.csv", '"a1"')],
            [_obj("dir/", '"marker2"')],
            [_obj("dir/", '"marker2"'), _obj("dir/sub/", '"marker3"'), _obj("dir/a.csv", '"a1"')],
        )
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)

        payloads = await _collect_until_sleep(trigger, 4)

        assert [(p["bucket_key"], p["previous_etag"]) for p in payloads] == [("dir/a.csv", None)]

    @pytest.mark.asyncio
    async def test_passes_requester_pays(self, mock_get_async_conn):
        client = self._conn(mock_get_async_conn, [])
        trigger = S3KeyUpdateTrigger(
            bucket_name="b", bucket_key="dir/", poke_interval=0.01, hook_params={"requester_pays": True}
        )

        await _collect_until_sleep(trigger, 1)

        client.get_paginator.return_value.paginate.assert_called_with(
            Bucket="b", Prefix="dir/", RequestPayer="requester"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("supports_async", [True, False], ids=["async", "sync_fallback"])
    async def test_resumes_from_and_persists_the_stored_map(self, mock_get_async_conn, supports_async):
        """A restarted triggerer fires only for objects that changed since the stored map."""
        self._conn(
            mock_get_async_conn,
            [_obj("dir/a.csv", '"a1"'), _obj("dir/b.csv", '"b1"')],
            [_obj("dir/a.csv", '"a1"'), _obj("dir/b.csv", '"b1"')],
            [_obj("dir/b.csv", '"b1"')],
        )
        since = "2026-10-05T11:00:00+00:00"
        store = _store({"since": since, "recent": {"dir/a.csv": '"a1"'}}, supports_async=supports_async)
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)
        trigger.asset_state_store = store

        payloads = await _collect_until_sleep(trigger, 5)

        assert [p["bucket_key"] for p in payloads] == ["dir/b.csv"]
        key = trigger._watermark_key
        set_method = store.aset if supports_async else store.set
        assert [c.args for c in set_method.call_args_list] == [
            (key, {"since": since, "recent": {"dir/a.csv": '"a1"', "dir/b.csv": '"b1"'}}),
            (key, {"since": since, "recent": {"dir/b.csv": '"b1"'}}),
        ]

    @pytest.mark.asyncio
    async def test_saves_the_map_only_after_the_sleep(self, mock_get_async_conn):
        """The map must not be stored before the triggerer has had a poll interval to persist the batch."""
        self._conn(mock_get_async_conn, [_obj("dir/a.csv", '"a1"'), _obj("dir/b.csv", '"b1"')])
        store = _store({"since": None, "recent": {}})
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=60)
        trigger.asset_state_store = store

        await _assert_not_saved_until_the_sleep_ends(trigger, store, events=2)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", TRANSIENT_ERRORS)
    async def test_retries_after_a_transient_error(self, mock_get_async_conn, error):
        client = self._conn(mock_get_async_conn, [], [_obj("dir/a.csv", '"a1"')])
        paginate = client.get_paginator.return_value.paginate
        listings = paginate.side_effect

        def fail_once(**kwargs):
            if paginate.call_count == 2:
                raise error
            return listings(**kwargs)

        paginate.side_effect = fail_once
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)
        trigger.asset_state_store = _store()
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect(trigger, 1)

        assert [p["bucket_key"] for p in payloads] == ["dir/a.csv"]
        trigger._log.warning.assert_called_once()

    @pytest.mark.asyncio
    async def test_fails_on_a_persistent_error(self, mock_get_async_conn):
        client = self._conn(mock_get_async_conn, [])
        client.get_paginator.return_value.paginate.side_effect = _client_error(403, "AccessDenied")
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)

        with pytest.raises(ClientError, match="AccessDenied"):
            await _collect(trigger, 1)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "stored",
        [
            pytest.param('{"dir/a.csv": "x"}', id="string"),
            pytest.param({"dir/a.csv": '"x"'}, id="key-map"),
            pytest.param({"since": "not a date", "recent": {}}, id="bad-since"),
            pytest.param({"since": "2026-10-05T11:00:00", "recent": {}}, id="naive-since"),
            pytest.param({"since": None, "recent": {"dir/a.csv": 1}}, id="bad-etag"),
        ],
    )
    async def test_ignores_invalid_stored_state(self, mock_get_async_conn, stored):
        """A value the trigger did not write records the current objects as a new baseline."""
        self._conn(mock_get_async_conn, [_obj("dir/a.csv", '"a1"')], [_obj("dir/b.csv", '"b1"')])
        trigger = S3KeyUpdateTrigger(bucket_name="b", bucket_key="dir/", poke_interval=0.01)
        trigger.asset_state_store = _store(stored)
        trigger._log = async_mock.MagicMock(spec=logging.Logger)

        payloads = await _collect(trigger, 1)

        assert [p["bucket_key"] for p in payloads] == ["dir/b.csv"]
        trigger._log.warning.assert_called_once()
