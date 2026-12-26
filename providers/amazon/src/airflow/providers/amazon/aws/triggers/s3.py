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
import hashlib
import json
import time
from collections import deque
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from functools import cached_property
from typing import TYPE_CHECKING, Any

from botocore.exceptions import (
    BotoCoreError,
    ClientError,
    ConnectionError as BotoConnectionError,
    HTTPClientError,
)

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.version_compat import AIRFLOW_V_3_5_PLUS
from airflow.providers.common.compat.triggers import BaseEventTrigger
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from aiobotocore.client import AioBaseClient

# Prefix of the asset state store key holding the last-reported ETag (for a watched prefix, the
# cutoff time and the ETag of each object modified since); the full key is
# suffixed per watched object so several watchers on one asset do not overwrite each other.
_WATERMARK_KEY_PREFIX = "s3_key_update_etag"

_DEFAULT_MAX_UPLOAD_DURATION = 3600

# Minimum time between yielding an event and saving the state that marks it reported. The
# triggerer writes a yielded event to the database on a later pass of its loop, about a second
# after the yield, while a store write lands at once; saving sooner lets a crash record an object
# as reported before its event exists. Airflow versions with asset_state_updates on
# AssetTriggerEvent save the state with the event instead:
# https://github.com/apache/airflow/pull/79561
_SAVE_DELAY_SECONDS = 10

# A HEAD error has no body, so botocore reports its code as the bare status ("400"); a
# RequestTimeout on head_object therefore cannot be told apart from a permanent 400 and is not
# retried. list_objects_v2 errors carry the real code.
_THROTTLING_ERROR_CODES = frozenset({"SlowDown", "Throttling", "ThrottlingException", "RequestTimeout"})

# Airflow 3.3.0 to 3.4.x refuse the store for a trigger shared by several assets with a
# ValueError containing this text. Any other ValueError from the store, and any error on 3.5.0+,
# is a real failure.
_LEGACY_MULTI_ASSET_ERROR = "concrete inlets and outlets"


def _is_legacy_multi_asset_error(error: Exception) -> bool:
    return (
        not AIRFLOW_V_3_5_PLUS and isinstance(error, ValueError) and _LEGACY_MULTI_ASSET_ERROR in str(error)
    )


def _get_status_code(error: ClientError) -> int:
    return error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)


def _is_transient_error(error: Exception) -> bool:
    if isinstance(error, (HTTPClientError, BotoConnectionError)):
        return True
    if isinstance(error, ClientError):
        status = _get_status_code(error)
        # 501 Not Implemented is permanent.
        if status >= 500 and status != 501:
            return True
        return error.response.get("Error", {}).get("Code") in _THROTTLING_ERROR_CODES
    return False


class S3KeyTrigger(BaseTrigger):
    """
    S3KeyTrigger is fired as deferred class with params to run the task in trigger worker.

    :param bucket_name: Name of the S3 bucket. Only needed when ``bucket_key``
        is not provided as a full s3:// url.
    :param bucket_key:  The key being waited on. Supports full s3:// style url
        or relative path from root level. When it's specified as a full s3://
        url, please leave bucket_name as `None`.
    :param wildcard_match: whether the bucket_key should be interpreted as a
        Unix wildcard pattern
    :param aws_conn_id: reference to the s3 connection
    :param use_regex: whether to use regex to check bucket
    :param metadata_keys: List of head_object attributes to gather and send to ``check_fn``.
        Acceptable values: Any top level attribute returned by s3.head_object. Specify * to return
        all available attributes.
        Default value: "Size".
        If the requested attribute is not found, the key is still included and the value is None.
    :param hook_params: params for hook its optional
    """

    def __init__(
        self,
        bucket_name: str,
        bucket_key: str | list[str],
        wildcard_match: bool = False,
        aws_conn_id: str | None = "aws_default",
        poke_interval: float = 5.0,
        should_check_fn: bool = False,
        use_regex: bool = False,
        region_name: str | None = None,
        verify: bool | str | None = None,
        botocore_config: dict | None = None,
        metadata_keys: list[str] | None = None,
        **hook_params: Any,
    ):
        super().__init__()
        self.bucket_name = bucket_name
        self.bucket_key = bucket_key
        self.wildcard_match = wildcard_match
        self.aws_conn_id = aws_conn_id
        self.hook_params = hook_params
        self.poke_interval = poke_interval
        self.should_check_fn = should_check_fn
        self.use_regex = use_regex
        self.region_name = region_name
        self.verify = verify
        self.botocore_config = botocore_config
        self.metadata_keys = metadata_keys if metadata_keys else ["Size", "Key"]

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize S3KeyTrigger arguments and classpath."""
        return (
            "airflow.providers.amazon.aws.triggers.s3.S3KeyTrigger",
            {
                "bucket_name": self.bucket_name,
                "bucket_key": self.bucket_key,
                "wildcard_match": self.wildcard_match,
                "aws_conn_id": self.aws_conn_id,
                "hook_params": self.hook_params,
                "poke_interval": self.poke_interval,
                "should_check_fn": self.should_check_fn,
                "use_regex": self.use_regex,
                "region_name": self.region_name,
                "verify": self.verify,
                "botocore_config": self.botocore_config,
                "metadata_keys": self.metadata_keys,
            },
        )

    @cached_property
    def hook(self) -> S3Hook:
        return S3Hook(
            aws_conn_id=self.aws_conn_id,
            region_name=self.region_name,
            verify=self.verify,
            config=self.botocore_config,
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Make an asynchronous connection using S3HookAsync."""
        try:
            async with await self.hook.get_async_conn() as client:
                while True:
                    if await self.hook.check_key_async(
                        client, self.bucket_name, self.bucket_key, self.wildcard_match, self.use_regex
                    ):
                        if self.should_check_fn:
                            raw_objects = await self.hook.get_files_async(
                                client, self.bucket_name, self.bucket_key, self.wildcard_match
                            )
                            files = []
                            for f in raw_objects:
                                metadata = {}
                                obj = await self.hook.get_head_object_async(
                                    client=client, key=f, bucket_name=self.bucket_name
                                )
                                if obj is None:
                                    return

                                if "*" in self.metadata_keys:
                                    metadata = obj
                                else:
                                    for mk in self.metadata_keys:
                                        if mk == "Size":
                                            metadata[mk] = obj.get("ContentLength")
                                        else:
                                            metadata[mk] = obj.get(mk, None)
                                metadata["Key"] = f
                                files.append(metadata)
                            await asyncio.sleep(self.poke_interval)
                            yield TriggerEvent({"status": "running", "files": files})
                        else:
                            yield TriggerEvent({"status": "success"})
                        return

                    self.log.info("Sleeping for %s seconds", self.poke_interval)
                    await asyncio.sleep(self.poke_interval)
        except Exception as e:
            yield TriggerEvent({"status": "error", "message": str(e)})


class S3KeysUnchangedTrigger(BaseTrigger):
    """
    S3KeysUnchangedTrigger is fired as deferred class with params to run the task in trigger worker.

    :param bucket_name: Name of the S3 bucket. Only needed when ``bucket_key``
        is not provided as a full s3:// url.
    :param prefix: The prefix being waited on. Relative path from bucket root level.
    :param inactivity_period: The total seconds of inactivity to designate
        keys unchanged. Note, this mechanism is not real time and
        this operator may not return until a poke_interval after this period
        has passed with no additional objects sensed.
    :param min_objects: The minimum number of objects needed for keys unchanged
        sensor to be considered valid.
    :param inactivity_seconds: reference to the seconds of inactivity
    :param previous_objects: The set of object ids found during the last poke.
    :param allow_delete: Should this sensor consider objects being deleted
    :param aws_conn_id: reference to the s3 connection
    :param last_activity_time: last modified or last active time
    :param polling_period_seconds: Seconds to wait between two checks of the bucket.
    :param verify: Whether or not to verify SSL certificates for S3 connection.
        By default SSL certificates are verified.
    :param hook_params: params for hook its optional
    """

    def __init__(
        self,
        bucket_name: str,
        prefix: str,
        inactivity_period: float = 60 * 60,
        min_objects: int = 1,
        inactivity_seconds: int = 0,
        previous_objects: set[str] | None = None,
        allow_delete: bool = True,
        aws_conn_id: str | None = "aws_default",
        last_activity_time: datetime | None = None,
        region_name: str | None = None,
        verify: bool | str | None = None,
        botocore_config: dict | None = None,
        polling_period_seconds: float = 60,
        **hook_params: Any,
    ):
        super().__init__()
        self.bucket_name = bucket_name
        self.prefix = prefix
        if inactivity_period < 0:
            raise ValueError("inactivity_period must be non-negative")
        if not previous_objects:
            previous_objects = set()
        self.inactivity_period = inactivity_period
        self.min_objects = min_objects
        self.previous_objects = previous_objects
        self.inactivity_seconds = inactivity_seconds
        self.allow_delete = allow_delete
        self.aws_conn_id = aws_conn_id
        self.last_activity_time = last_activity_time
        self.polling_period_seconds = polling_period_seconds
        self.region_name = region_name
        self.verify = verify
        self.botocore_config = botocore_config
        self.hook_params = hook_params

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize S3KeysUnchangedTrigger arguments and classpath."""
        return (
            "airflow.providers.amazon.aws.triggers.s3.S3KeysUnchangedTrigger",
            {
                "bucket_name": self.bucket_name,
                "prefix": self.prefix,
                "inactivity_period": self.inactivity_period,
                "min_objects": self.min_objects,
                "previous_objects": self.previous_objects,
                "inactivity_seconds": self.inactivity_seconds,
                "allow_delete": self.allow_delete,
                "aws_conn_id": self.aws_conn_id,
                "last_activity_time": self.last_activity_time,
                "hook_params": self.hook_params,
                "polling_period_seconds": self.polling_period_seconds,
                "region_name": self.region_name,
                "verify": self.verify,
                "botocore_config": self.botocore_config,
            },
        )

    @cached_property
    def hook(self) -> S3Hook:
        return S3Hook(
            aws_conn_id=self.aws_conn_id,
            region_name=self.region_name,
            verify=self.verify,
            config=self.botocore_config,
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Make an asynchronous connection using S3Hook."""
        try:
            async with await self.hook.get_async_conn() as client:
                while True:
                    result = await self.hook.is_keys_unchanged_async(
                        client=client,
                        bucket_name=self.bucket_name,
                        prefix=self.prefix,
                        inactivity_period=self.inactivity_period,
                        min_objects=self.min_objects,
                        previous_objects=self.previous_objects,
                        inactivity_seconds=self.inactivity_seconds,
                        allow_delete=self.allow_delete,
                        last_activity_time=self.last_activity_time,
                    )
                    if result.get("status") in ("success", "error"):
                        yield TriggerEvent(result)
                        return
                    elif result.get("status") == "pending":
                        self.previous_objects = result.get("previous_objects", set())
                        self.last_activity_time = result.get("last_activity_time")
                        self.inactivity_seconds = result.get("inactivity_seconds", 0)
                    await asyncio.sleep(self.polling_period_seconds)
        except Exception as e:
            yield TriggerEvent({"status": "error", "message": str(e)})


class S3KeyUpdateTrigger(BaseEventTrigger):
    """
    Fire an event whenever an S3 object, or any object under an S3 "directory", is updated.

    ``bucket_key`` selects what is watched:

    * A key such as ``reports/daily.csv`` watches that one object. The trigger polls
      ``head_object`` and emits an event when the object's ``ETag`` differs from the one it last
      reported. With no ``last_seen_etag`` and nothing stored, the current object is the first
      event. Deleting the object does not fire; uploading it again does.
    * A key ending with ``/`` such as ``reports/`` watches every object under that prefix,
      including nested ones. The trigger polls ``list_objects_v2`` and emits one event per
      object that is new or has a new ``ETag``, oldest first. On its first run it records the
      objects already there without firing. Deleting an object does not fire; uploading it
      again does. Folder objects (keys ending with ``/``) are ignored.

      Only objects whose ``LastModified`` is at most ``max_upload_duration`` older than the
      newest object seen are compared, so an object that shows up already dated more than
      ``max_upload_duration`` before the newest one is missed. S3 dates a multipart upload from
      when it started, and a copy made by a tool or service that keeps the source's date, which
      S3 Replication may do, can also arrive old: set ``max_upload_duration`` above the longest
      upload or copy delay into the prefix. The trigger does not remember the ``ETag`` of an
      object that left that window, so rewriting it later fires even when the ``ETag`` is
      unchanged, for example a copy in place to change its metadata, and the event's
      ``previous_etag`` is ``None``.

    What the trigger last reported is saved in the asset state store at the first poll at least
    10 seconds after the event, so a triggerer restart does not fire again for an object already
    reported. A restart before that save fires the event again; an event is only lost if the
    triggerer takes longer than that to write it to the database. Without a
    usable store (Airflow before 3.3.0, or before 3.5.0 when one trigger watches several assets)
    it only lives in memory: on each triggerer restart a single key fires once for the current
    object, and a prefix records its objects again, so an upload made while the triggerer was
    down does not fire.

    For a prefix the stored state holds the key and ``ETag`` of each object modified within
    ``max_upload_duration`` of the newest one, about 100 bytes per object, so its size depends on
    how often objects change, not on how many there are. Past roughly 600 such objects it exceeds
    the default ``[state_store] max_value_storage_bytes`` of 64 KB and each save logs a warning;
    configure ``[workers] state_store_backend`` to store it outside the database. Every poll
    still lists the whole prefix, one request per 1,000 objects; for a large prefix send S3 event
    notifications to SQS and watch the queue instead.

    Errors from the asset state store are logged and retried after ``poke_interval``.
    Throttling, 5xx and connection errors from S3 are logged and the poll is retried after
    ``poke_interval``; any other error, such as a 403 or a bucket that does not exist, fails the
    trigger.

    Watching a single key needs ``s3:GetObject`` on the key. To wait for a key that does not
    exist yet it also needs ``s3:ListBucket`` on the bucket: without it S3 answers a missing key
    with 403 instead of 404, and the trigger fails instead of polling. Watching a prefix needs
    ``s3:ListBucket`` on the bucket.

    :param bucket_name: Name of the S3 bucket.
    :param bucket_key: Key of the object to watch, or a prefix ending with ``/`` to watch every
        object under it.
    :param aws_conn_id: Optional. Reference to the S3 connection. Default: ``"aws_default"``.
    :param poke_interval: Optional. Seconds between polls. Default: ``60``.
    :param region_name: Optional. AWS region for the hook. Default: ``None``.
    :param verify: Optional. Whether to verify SSL certificates for the S3 connection.
        Default: ``None``.
    :param botocore_config: Optional. Configuration dictionary for the underlying botocore
        client. Default: ``None``.
    :param last_seen_etag: Optional. ETag already reported. Leave unset to treat the current
        object as the first event. Only valid for a single key. Default: ``None``.
    :param max_upload_duration: Optional. Seconds before the newest object's ``LastModified``
        that are still compared. Set it above the longest upload into the prefix. Only valid for
        a prefix. Default: ``None``, meaning 3600.
    :param hook_params: Optional. Additional parameters passed to the hook. Default: ``None``.
    """

    def __init__(
        self,
        *,
        bucket_name: str,
        bucket_key: str,
        aws_conn_id: str | None = "aws_default",
        poke_interval: float = 60,
        region_name: str | None = None,
        verify: bool | str | None = None,
        botocore_config: dict | None = None,
        last_seen_etag: str | None = None,
        hook_params: dict | None = None,
        max_upload_duration: float | None = None,
    ) -> None:
        super().__init__()
        if last_seen_etag is not None and bucket_key.endswith("/"):
            raise ValueError("last_seen_etag cannot be set when bucket_key is a prefix ending with '/'")
        if max_upload_duration is not None and not bucket_key.endswith("/"):
            raise ValueError(
                "max_upload_duration can only be set when bucket_key is a prefix ending with '/'"
            )
        self.bucket_name = bucket_name
        self.bucket_key = bucket_key
        self.aws_conn_id = aws_conn_id
        self.poke_interval = poke_interval
        self.region_name = region_name
        self.verify = verify
        self.botocore_config = botocore_config
        self.last_seen_etag = last_seen_etag
        self.hook_params = hook_params or {}
        self.max_upload_duration = max_upload_duration
        self._watermark_warning_logged = False
        self._pending_saves: deque[tuple[float, str | dict[str, Any]]] = deque()
        self._bucket_checked = False

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize S3KeyUpdateTrigger arguments and classpath."""
        return (
            "airflow.providers.amazon.aws.triggers.s3.S3KeyUpdateTrigger",
            {
                "bucket_name": self.bucket_name,
                "bucket_key": self.bucket_key,
                "aws_conn_id": self.aws_conn_id,
                "poke_interval": self.poke_interval,
                "region_name": self.region_name,
                "verify": self.verify,
                "botocore_config": self.botocore_config,
                "last_seen_etag": self.last_seen_etag,
                "hook_params": self.hook_params,
                "max_upload_duration": self.max_upload_duration,
            },
        )

    @cached_property
    def hook(self) -> S3Hook:
        return S3Hook(
            aws_conn_id=self.aws_conn_id,
            region_name=self.region_name,
            verify=self.verify,
            config=self.botocore_config,
            **self.hook_params,
        )

    @property
    def _upload_window(self) -> timedelta:
        if self.max_upload_duration is None:
            return timedelta(seconds=_DEFAULT_MAX_UPLOAD_DURATION)
        return timedelta(seconds=self.max_upload_duration)

    @cached_property
    def _watermark_key(self) -> str:
        identity: dict[str, Any] = {
            "bucket_name": self.bucket_name,
            "bucket_key": self.bucket_key,
            "aws_conn_id": self.aws_conn_id,
            "region_name": self.region_name,
        }
        if self.bucket_key.endswith("/"):
            # The window changes what the stored cutoff means, so watchers with different windows
            # must not share it.
            identity["max_upload_duration"] = self._upload_window.total_seconds()
        encoded = json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
        return f"{_WATERMARK_KEY_PREFIX}:{hashlib.sha256(encoded).hexdigest()}"

    def _log_watermark_warning_once(self, message: str) -> None:
        if self._watermark_warning_logged:
            return
        self.log.warning(message)
        self._watermark_warning_logged = True

    async def _load_watermark(self) -> Any:
        store = getattr(self, "asset_state_store", None)
        if store is None:
            self._log_watermark_warning_once(
                "Asset state store is unavailable; keeping the last-reported ETag in memory, "
                "so it is lost when the triggerer restarts"
            )
            return None
        while True:
            try:
                # aget/aset landed in Airflow 3.3.2; 3.3.0 and 3.3.1 only expose the blocking API.
                if hasattr(store, "aget"):
                    return await store.aget(self._watermark_key)
                return await asyncio.to_thread(store.get, self._watermark_key)
            # The store calls the API server and any configured [workers] state_store_backend,
            # either of which can raise any exception.
            except Exception as error:
                if _is_legacy_multi_asset_error(error):
                    self._log_watermark_warning_once(
                        "Persisting the ETag requires a single watched asset on this Airflow version; "
                        "keeping it in memory, so it is lost when the triggerer restarts"
                    )
                    return None
                # Starting without the stored state would fire again for reported objects, or, for
                # a prefix, miss uploads made while the triggerer was down.
                self._log_store_failure("Reading", error)
                await asyncio.sleep(self.poke_interval)

    async def _save_watermark(self, value: str | dict[str, Any]) -> bool:
        """Save ``value``; return False if the store failed and the save should be retried."""
        store = getattr(self, "asset_state_store", None)
        if store is None:
            return True
        try:
            if hasattr(store, "aset"):
                await store.aset(self._watermark_key, value)
            else:
                await asyncio.to_thread(store.set, self._watermark_key, value)
        except Exception as error:
            if _is_legacy_multi_asset_error(error):
                self._log_watermark_warning_once(
                    "Persisting the ETag requires a single watched asset on this Airflow version; "
                    "keeping it in memory, so it is lost when the triggerer restarts"
                )
                return True
            # Failing the trigger would restart it from the older stored state and fire the same
            # events again, on every poll if the store keeps refusing the value.
            self._log_store_failure("Saving", error)
            return False
        return True

    def _log_store_failure(self, action: str, error: Exception) -> None:
        self.log.warning(
            "%s the stored state for s3://%s/%s failed; retrying in %s seconds: %s",
            action,
            self.bucket_name,
            self.bucket_key,
            self.poke_interval,
            error,
        )

    def _log_invalid_state(self, stored: Any) -> None:
        self.log.warning(
            "Ignoring the stored state for s3://%s/%s: unexpected %s value",
            self.bucket_name,
            self.bucket_key,
            type(stored).__name__,
        )

    def _queue_save(self, value: str | dict[str, Any]) -> None:
        self._pending_saves.append((time.monotonic(), value))

    async def _save_settled_state(self) -> None:
        """Save the newest queued state that is at least ``_SAVE_DELAY_SECONDS`` old."""
        settled = None
        while self._pending_saves and time.monotonic() - self._pending_saves[0][0] >= _SAVE_DELAY_SECONDS:
            settled = self._pending_saves.popleft()
        if settled is not None and not await self._save_watermark(settled[1]):
            self._pending_saves.appendleft(settled)

    def _log_poll_failure(self, error: Exception) -> None:
        self.log.warning(
            "Polling s3://%s/%s failed; retrying in %s seconds: %s",
            self.bucket_name,
            self.bucket_key,
            self.poke_interval,
            error,
        )

    def _build_event(
        self,
        key: str,
        etag: str,
        previous_etag: str | None,
        last_modified: datetime | None,
        size: int | None,
    ) -> TriggerEvent:
        return TriggerEvent(
            {
                "bucket_name": self.bucket_name,
                "bucket_key": key,
                "etag": etag,
                "previous_etag": previous_etag,
                "last_modified": last_modified.isoformat() if last_modified is not None else None,
                "size": size,
            }
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Poll the watched object or prefix and emit an event each time an ETag changes."""
        async with await self.hook.get_async_conn() as client:
            if self.bucket_key.endswith("/"):
                events = self._watch_prefix(client)
            else:
                events = self._watch_key(client)
            async for event in events:
                yield event

    async def _watch_key(self, client: AioBaseClient) -> AsyncIterator[TriggerEvent]:
        # serialize() is captured once when the trigger row is created, so a value mutated on
        # self is lost when the triggerer restarts and the current object would be re-emitted as
        # an update. The watermark survives that; the kwarg only seeds the first run.
        stored = await self._load_watermark()
        if isinstance(stored, str):
            # "" marks a deleted key: the store rejects None, and S3 never returns an empty ETag.
            self.last_seen_etag = stored or None
        elif stored is not None:
            self._log_invalid_state(stored)

        while True:
            await self._save_settled_state()
            try:
                # head_object returns None while the key does not exist yet; keep polling until
                # it appears.
                head = await self.hook.get_head_object_async(
                    client=client, key=self.bucket_key, bucket_name=self.bucket_name
                )
                if head is None and not self._bucket_checked:
                    await self._check_bucket_exists(client)
            except (ClientError, BotoCoreError) as error:
                if not _is_transient_error(error):
                    raise
                self._log_poll_failure(error)
                await asyncio.sleep(self.poke_interval)
                continue
            head = head or {}
            # Re-uploading byte-identical content usually keeps the ETag, so it usually does
            # not fire, even on a versioned bucket where each upload gets a new VersionId.
            # It can fire when the ETag is not an MD5 of the data (SSE-KMS, SSE-C, or a
            # multipart upload with a different part size).
            etag = head.get("ETag")
            if etag is None and self.last_seen_etag is not None:
                # Forget a deleted object so that uploading it again fires, as in prefix mode.
                self._queue_save("")
                self.last_seen_etag = None
            elif etag is not None and etag != self.last_seen_etag:
                previous_etag = self.last_seen_etag
                self._queue_save(etag)
                self.last_seen_etag = etag
                yield self._build_event(
                    self.bucket_key, etag, previous_etag, head.get("LastModified"), head.get("ContentLength")
                )

            await asyncio.sleep(self.poke_interval)

    async def _check_bucket_exists(self, client: AioBaseClient) -> None:
        # head_object answers 404 for a missing bucket as well as a missing key, and a HEAD error
        # has no body to tell them apart, so a misspelled bucket would otherwise wait forever.
        try:
            await client.head_bucket(Bucket=self.bucket_name)
        except ClientError as error:
            if _get_status_code(error) == 404:
                raise ValueError(f"S3 bucket {self.bucket_name!r} does not exist") from error
            if _is_transient_error(error):
                raise
        self._bucket_checked = True

    async def _list_objects(self, client: AioBaseClient, since: datetime | None) -> list[dict[str, Any]]:
        """List the objects last modified at or after ``since``, keeping only the fields used."""
        params: dict[str, Any] = {"Bucket": self.bucket_name, "Prefix": self.bucket_key}
        if self.hook._requester_pays:
            params["RequestPayer"] = "requester"
        objects: list[dict[str, Any]] = []
        async for page in client.get_paginator("list_objects_v2").paginate(**params):
            for obj in page.get("Contents", []):
                # The S3 console creates a zero-byte object, ending with "/", for each folder.
                if obj["Key"].endswith("/") or (since is not None and obj["LastModified"] < since):
                    continue
                objects.append({field: obj[field] for field in ("Key", "ETag", "LastModified", "Size")})
        return objects

    def _read_prefix_state(self, stored: Any) -> tuple[datetime | None, dict[str, str]] | None:
        if stored is None:
            return None
        if isinstance(stored, dict) and stored.keys() == {"since", "recent"}:
            since, recent = stored["since"], stored["recent"]
            if (
                (since is None or isinstance(since, str))
                and isinstance(recent, dict)
                and all(isinstance(key, str) and isinstance(etag, str) for key, etag in recent.items())
            ):
                try:
                    parsed = datetime.fromisoformat(since) if since is not None else None
                except ValueError:
                    parsed = None
                else:
                    # S3 dates are timezone-aware, and a naive one cannot be compared with them.
                    if parsed is None or parsed.tzinfo is not None:
                        return parsed, recent
        self._log_invalid_state(stored)
        return None

    @staticmethod
    def _build_prefix_state(since: datetime | None, recent: dict[str, str]) -> dict[str, Any]:
        return {"since": since.isoformat() if since is not None else None, "recent": recent}

    async def _watch_prefix(self, client: AioBaseClient) -> AsyncIterator[TriggerEvent]:
        # A prefix can already hold many objects, so the first run records them instead of
        # firing once per object.
        window = self._upload_window
        # Objects last modified before ``since`` are not compared; ``recent`` holds the ETag of
        # every listed object modified since, and is None until the first listing.
        since: datetime | None = None
        recent: dict[str, str] | None = None
        if (state := self._read_prefix_state(await self._load_watermark())) is not None:
            since, recent = state
        saved = self._build_prefix_state(since, recent) if recent is not None else None

        while True:
            await self._save_settled_state()
            try:
                candidates = await self._list_objects(client, since)
            except (ClientError, BotoCoreError) as error:
                if not _is_transient_error(error):
                    raise
                self._log_poll_failure(error)
                await asyncio.sleep(self.poke_interval)
                continue
            previous = recent
            if candidates:
                # Only S3's own timestamps move the cutoff, so the triggerer's clock does not matter.
                cutoff = max(obj["LastModified"] for obj in candidates) - window
                since = cutoff if since is None else max(since, cutoff)
            current = {
                obj["Key"]: obj["ETag"] for obj in candidates if since is None or obj["LastModified"] >= since
            }
            recent = current
            # since can move on while recent stays the same, and a restart must not compare again
            # an object that this poll already reported.
            if (new_state := self._build_prefix_state(since, current)) != saved:
                saved = new_state
                self._queue_save(new_state)
            if previous is not None:
                changed = sorted(
                    (obj for obj in candidates if previous.get(obj["Key"]) != obj["ETag"]),
                    key=lambda obj: (obj["LastModified"], obj["Key"]),
                )
                for obj in changed:
                    yield self._build_event(
                        obj["Key"],
                        obj["ETag"],
                        previous.get(obj["Key"]),
                        obj["LastModified"],
                        obj["Size"],
                    )

            await asyncio.sleep(self.poke_interval)
