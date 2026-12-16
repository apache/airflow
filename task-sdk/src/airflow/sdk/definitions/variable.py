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
from collections.abc import Sequence
from typing import Any

import attrs

from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.log import amask_secret, mask_secret

log = logging.getLogger(__name__)


@attrs.define
class Variable:
    """
    A generic way to store and retrieve arbitrary content or settings as a simple key/value store.

    :param key: The variable key.
    :param value: The variable value.
    :param description: The variable description.

    """

    key: str
    # keeping as any for supporting deserialize_json
    value: Any | None = None
    description: str | None = None

    @classmethod
    def get(cls, key: str, default: Any = NOTSET, deserialize_json: bool = False):
        from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
        from airflow.sdk.execution_time.context import _get_variable, hold_off_forks

        with hold_off_forks():
            try:
                return _get_variable(key, deserialize_json=deserialize_json)
            except AirflowRuntimeError as e:
                if e.error.error == ErrorType.VARIABLE_NOT_FOUND and default is not NOTSET:
                    mask_secret(default, name=key)
                    return default
                raise

    @classmethod
    async def aget(cls, key: str, default: Any = NOTSET, deserialize_json: bool = False):
        from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
        from airflow.sdk.execution_time.context import _async_get_variable, hold_off_forks

        with hold_off_forks():
            try:
                return await _async_get_variable(key, deserialize_json=deserialize_json)
            except AirflowRuntimeError as e:
                if e.error.error == ErrorType.VARIABLE_NOT_FOUND and default is not NOTSET:
                    await amask_secret(default, name=key)
                    return default
                raise

    @classmethod
    def set(cls, key: str, value: Any, description: str | None = None, serialize_json: bool = False) -> None:
        from airflow.sdk.execution_time.context import _set_variable

        _set_variable(key, value, description, serialize_json=serialize_json)

    @classmethod
    async def aset(
        cls,
        key: str,
        value: Any,
        description: str | None = None,
        serialize_json: bool = False,
    ) -> None:
        from airflow.sdk.execution_time.context import _async_set_variable

        await _async_set_variable(key, value, description, serialize_json=serialize_json)

    @classmethod
    def keys(cls, prefix: str | None = None) -> Sequence[str]:
        """
        Return Variable keys that start with the given prefix.

        The keys are fetched lazily on first access (iteration, indexing, len, etc.)
        and cached for subsequent access.

        .. note::
            Only keys stored in the metadata database are returned — secrets backends
            are **not** consulted. This asymmetry with :meth:`get` (which does consult
            secrets backends) is a deliberate design decision: most secrets backends
            either do not expose a listing API at all, or do so inefficiently and
            without prefix filtering. See
            https://github.com/apache/airflow/issues/61166 for context.

        :param prefix: Optional key prefix to filter by. If None, all keys are returned.
        """
        import lazy_object_proxy

        from airflow.sdk.execution_time.context import _get_variable_keys

        return lazy_object_proxy.Proxy(lambda: _get_variable_keys(prefix=prefix))

    @classmethod
    async def akeys(cls, prefix: str | None = None) -> Sequence[str]:
        """
        Return Variable keys that start with the given prefix.

        Unlike :meth:`keys`, the result is **not** lazily evaluated — the async
        call is awaited immediately and the resolved list is returned.

        .. note::
            Only keys stored in the metadata database are returned — secrets backends
            are **not** consulted. This asymmetry with :meth:`aget` (which does consult
            secrets backends) is a deliberate design decision: most secrets backends
            either do not expose a listing API at all, or do so inefficiently and
            without prefix filtering. See
            https://github.com/apache/airflow/issues/61166 for context.

        :param prefix: Optional key prefix to filter by. If None, all keys are returned.
        """
        from airflow.sdk.execution_time.context import _async_get_variable_keys

        return await _async_get_variable_keys(prefix=prefix)

    @classmethod
    def delete(cls, key: str) -> None:
        from airflow.sdk.execution_time.context import _delete_variable

        _delete_variable(key=key)

    @classmethod
    async def adelete(cls, key: str) -> None:
        from airflow.sdk.execution_time.context import _async_delete_variable

        await _async_delete_variable(key=key)
