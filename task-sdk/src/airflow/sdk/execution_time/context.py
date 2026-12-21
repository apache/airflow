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
import collections
import contextlib
import functools
import inspect
import itertools
import json
import os
import sys
import warnings
from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from functools import cache
from typing import TYPE_CHECKING, Any, Generic, TypeVar, overload
from uuid import UUID

import attrs
import structlog
from pydantic import AwareDatetime, TypeAdapter

from airflow.sdk._shared.observability.metrics import stats
from airflow.sdk._shared.secrets_backend.base import call_secrets_backend_method
from airflow.sdk._shared.state import AssetScope
from airflow.sdk.configuration import conf
from airflow.sdk.definitions._internal.contextmanager import _CURRENT_CONTEXT, _INDEXED_CONTEXT
from airflow.sdk.definitions._internal.templater import Templater
from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.definitions.asset import (
    Asset,
    AssetAlias,
    AssetAliasEvent,
    AssetAliasUniqueKey,
    AssetNameRef,
    AssetRef,
    AssetUniqueKey,
    AssetUriRef,
    BaseAssetUniqueKey,
)
from airflow.sdk.definitions.context import CallbackMeta, CallbackSource, DeadlineContext
from airflow.sdk.definitions.param import Param, ParamsDict
from airflow.sdk.exceptions import (
    AirflowNotFoundException,
    AirflowRuntimeError,
    AirflowSecretsBackendAccessDenied,
    DeprecatedVariableNoneValueWarning,
    ErrorType,
    ParamValidationError,
)
from airflow.sdk.execution_time.comms import (
    AssetEventDagRunReferenceResult,
    AssetsByAliasResult,
    AssetStateStoreResult,
    ClearAssetStateStoreByName,
    ClearAssetStateStoreByUri,
    ClearTaskStateStore,
    DeleteAssetStateStoreByName,
    DeleteAssetStateStoreByUri,
    DeleteTaskStateStore,
    DeleteVariable,
    ErrorResponse,
    GetAssetByName,
    GetAssetByUri,
    GetAssetEventByAsset,
    GetAssetEventByAssetAlias,
    GetAssetsByAlias,
    GetAssetStateStoreByName,
    GetAssetStateStoreByUri,
    GetPrevSuccessfulDagRun,
    GetTaskStateStore,
    GetVariableKeys,
    PrevSuccessfulDagRunResponse,
    PrevSuccessfulDagRunResult,
    PutVariable,
    SetAssetStateStoreByName,
    SetAssetStateStoreByUri,
    SetTaskStateStore,
    TaskStateStoreResult,
    ToSupervisor,
    VariableKeysResult,
)
from airflow.sdk.log import amask_secret, mask_secret
from airflow.sdk.timezone import coerce_datetime

if TYPE_CHECKING:
    from typing import Self

    from pydantic.types import JsonValue

    from airflow.sdk._shared.state import TaskScope
    from airflow.sdk.bases.operator import BaseOperator
    from airflow.sdk.bases.secrets_backend import BaseSecretsBackend
    from airflow.sdk.definitions.connection import Connection
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.dag import DAG
    from airflow.sdk.execution_time.comms import (
        AssetEventResult,
        AssetEventsResult,
        AssetResult,
        ConnectionResult,
        OKResponse,
        ReceiveMsgType,
    )
    from airflow.sdk.state import BaseStoreBackend
    from airflow.sdk.types import DagRunProtocol, OutletEventAccessorsProtocol, RuntimeTaskInstanceProtocol


DEFAULT_FORMAT_PREFIX = "airflow.ctx."
ENV_VAR_FORMAT_PREFIX = "AIRFLOW_CTX_"

AIRFLOW_VAR_NAME_FORMAT_MAPPING = {
    "AIRFLOW_CONTEXT_DAG_ID": {
        "default": f"{DEFAULT_FORMAT_PREFIX}dag_id",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}DAG_ID",
    },
    "AIRFLOW_CONTEXT_TASK_ID": {
        "default": f"{DEFAULT_FORMAT_PREFIX}task_id",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}TASK_ID",
    },
    "AIRFLOW_CONTEXT_LOGICAL_DATE": {
        "default": f"{DEFAULT_FORMAT_PREFIX}logical_date",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}LOGICAL_DATE",
    },
    "AIRFLOW_CONTEXT_TRY_NUMBER": {
        "default": f"{DEFAULT_FORMAT_PREFIX}try_number",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}TRY_NUMBER",
    },
    "AIRFLOW_CONTEXT_DAG_RUN_ID": {
        "default": f"{DEFAULT_FORMAT_PREFIX}dag_run_id",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}DAG_RUN_ID",
    },
    "AIRFLOW_CONTEXT_DAG_OWNER": {
        "default": f"{DEFAULT_FORMAT_PREFIX}dag_owner",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}DAG_OWNER",
    },
    "AIRFLOW_CONTEXT_DAG_EMAIL": {
        "default": f"{DEFAULT_FORMAT_PREFIX}dag_email",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}DAG_EMAIL",
    },
    "AIRFLOW_CONTEXT_TEAM_NAME": {
        "default": f"{DEFAULT_FORMAT_PREFIX}team_name",
        "env_var_format": f"{ENV_VAR_FORMAT_PREFIX}TEAM_NAME",
    },
}

log = structlog.get_logger(logger_name="task")

#: Pass as ``retention`` to ``task_state_store.set()`` to store a key that never expires,
#: regardless of the global ``[state_store] default_retention_days`` config.
#: Example: ``context["task_state_store"].set("job_id", job_id, retention=NEVER_EXPIRE)``
NEVER_EXPIRE: timedelta = timedelta.max

_EXTERNAL_STATE_REF_KEY = "__airflow_state_ref__"

_AWARE_DATETIME_ADAPTER = TypeAdapter(AwareDatetime)


def _wrap_external_ref(ref: str) -> dict[str, JsonValue]:
    return {_EXTERNAL_STATE_REF_KEY: ref}


def _unwrap_external_ref(stored: JsonValue) -> str | None:
    """Return the reference inside a ``{marker: ref}`` wrapper, or ``None`` for any other value."""
    if isinstance(stored, dict) and stored.keys() == {_EXTERNAL_STATE_REF_KEY}:
        ref = stored[_EXTERNAL_STATE_REF_KEY]
        if isinstance(ref, str):
            return ref
    return None


def _validate_state_store_value(value: JsonValue) -> None:
    if value is None:
        raise ValueError("Cannot set value as None")
    # get() reads the exact wrapper as a reference, and older SDKs read any dict holding this key as one.
    if isinstance(value, dict) and _EXTERNAL_STATE_REF_KEY in value:
        raise ValueError(
            f"{_EXTERNAL_STATE_REF_KEY!r} is reserved and cannot be a top-level key of the value"
        )


def _json_size_exceeds(value: JsonValue, limit: int) -> bool:
    """
    Whether ``len(json.dumps(value))`` exceeds ``limit``.

    Encoding stops at the first piece that crosses the limit, so a large list or dict is never
    encoded in full. Each string is still escaped whole before it is counted.
    """
    size = 0
    for chunk in json.JSONEncoder().iterencode(value):
        size += len(chunk)
        if size > limit:
            return True
    return False


def _warn_if_oversized(kind: str, key: str, stored: JsonValue) -> None:
    limit = conf.getint("state_store", "max_value_storage_bytes")
    if limit > 0 and _json_size_exceeds(stored, limit):
        log.warning(
            "%s state store value for key %r exceeds configured max_value_storage_bytes=%d. "
            "Consider configuring [workers] state_store_backend to offload large payloads.",
            kind,
            key,
            limit,
        )


T = TypeVar("T")


def _process_connection_result_conn(conn_result: ReceiveMsgType | None) -> Connection:
    from airflow.sdk.definitions.connection import Connection

    if isinstance(conn_result, ErrorResponse):
        raise AirflowRuntimeError(conn_result)

    if TYPE_CHECKING:
        assert isinstance(conn_result, ConnectionResult)

    # `by_alias=True` is used to convert the `schema` field to `schema_` in the Connection model
    return Connection(**conn_result.model_dump(exclude={"type"}, by_alias=True))


def _mask_connection_secrets(conn: Connection) -> None:
    """Mask sensitive connection fields from logs."""
    if conn.password:
        mask_secret(conn.password)
    if conn.extra:
        mask_secret(conn.extra)


async def _amask_connection_secrets(conn: Connection) -> None:
    """Async version: mask sensitive connection fields from logs."""
    if conn.password:
        await amask_secret(conn.password)
    if conn.extra:
        await amask_secret(conn.extra)


_preset_connections: ContextVar[dict[str, Connection] | None] = ContextVar(
    "_preset_connections", default=None
)

# A plain global rather than a ContextVar, so threads started by task code see it too.
# Also exported to the environment, so child interpreters such as virtualenv tasks can
# restore it in reinit_supervisor_comms.
_current_team_name: str | None = None
_CURRENT_TEAM_NAME_ENV_VAR = "_AIRFLOW__CURRENT_TEAM_NAME"


def set_current_team_name(team_name: str | None) -> None:
    """Set the team that Connection and Variable lookups in this process and its children belong to."""
    global _current_team_name
    _current_team_name = team_name
    if team_name:
        os.environ[_CURRENT_TEAM_NAME_ENV_VAR] = team_name
    else:
        os.environ.pop(_CURRENT_TEAM_NAME_ENV_VAR, None)


# airflow-core's metadata database backend, matched by its path because the SDK cannot import core.
_METASTORE_BACKEND = "airflow.secrets.metastore.MetastoreBackend"


def _is_backend_failure(secrets_backend: BaseSecretsBackend, error: Exception) -> bool:
    """
    Return True when the Execution API or the metadata database failed to answer a lookup.

    That says nothing about whether the secret exists. The Execution API backend reports a missing secret
    by returning None, so whatever else it raises counts, including a supervisor socket that closed. Errors
    from any other backend are handled as a missing secret.
    """
    from airflow.sdk.execution_time.secrets.execution_api import ExecutionAPISecretsBackend

    if isinstance(secrets_backend, ExecutionAPISecretsBackend):
        return True
    if "sqlalchemy" not in sys.modules:
        return False
    try:
        from sqlalchemy.exc import SQLAlchemyError
    except ImportError:
        return False
    return isinstance(error, SQLAlchemyError) and any(
        f"{cls.__module__}.{cls.__qualname__}" == _METASTORE_BACKEND for cls in type(secrets_backend).__mro__
    )


def _get_connection(conn_id: str) -> Connection:
    preset = _preset_connections.get()
    if preset is not None and conn_id in preset:
        conn = preset[conn_id]
        _mask_connection_secrets(conn)
        return conn

    from airflow.sdk.execution_time.cache import SecretCache
    from airflow.sdk.execution_time.supervisor import ensure_secrets_backend_loaded

    # Check cache first (optional; only on dag processor)
    try:
        uri = SecretCache.get_connection_uri(conn_id, team_name=_current_team_name)
        from airflow.sdk.definitions.connection import Connection

        conn = Connection.from_uri(uri, conn_id=conn_id)
        _mask_connection_secrets(conn)
        return conn
    except SecretCache.NotPresentException:
        pass  # continue to backends

    # Iterate over configured backends (which may include SupervisorCommsSecretsBackend
    # in worker contexts or MetastoreBackend in API server contexts)
    backends = ensure_secrets_backend_loaded()
    backend_error: Exception | None = None
    for secrets_backend in backends:
        try:
            conn = call_secrets_backend_method(
                secrets_backend.get_connection, team_name=_current_team_name, conn_id=conn_id
            )
            if conn:
                SecretCache.save_connection_uri(conn_id, conn.get_uri(), team_name=_current_team_name)
                _mask_connection_secrets(conn)
                return conn
        except AirflowSecretsBackendAccessDenied:
            # Authoritative deny — must NOT fall through to a less-restrictive backend.
            raise
        except Exception as error:
            if _is_backend_failure(secrets_backend, error):
                # The Execution API or metastore failed to answer, which says nothing about whether
                # the secret exists.
                backend_error = error
            log.debug(
                "Unable to retrieve connection from secrets backend (%s). "
                "Checking subsequent secrets backend.",
                type(secrets_backend).__name__,
                exc_info=True,
            )

    if backend_error is not None:
        raise backend_error
    # If no backend found the connection, raise an error
    raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined")


async def _async_get_connection(conn_id: str) -> Connection:
    preset = _preset_connections.get()
    if preset is not None and conn_id in preset:
        conn = preset[conn_id]
        await _amask_connection_secrets(conn)
        return conn

    from asgiref.sync import sync_to_async

    from airflow.sdk.execution_time.cache import SecretCache

    # Check cache first
    try:
        uri = SecretCache.get_connection_uri(conn_id, team_name=_current_team_name)
        from airflow.sdk.definitions.connection import Connection

        conn = Connection.from_uri(uri, conn_id=conn_id)
        await _amask_connection_secrets(conn)
        return conn
    except SecretCache.NotPresentException:
        pass  # continue to backends

    from airflow.sdk.execution_time.supervisor import ensure_secrets_backend_loaded

    # Try secrets backends
    backends = ensure_secrets_backend_loaded()
    backend_error: Exception | None = None
    for secrets_backend in backends:
        try:
            # Use async method if available, otherwise wrap sync method
            # getattr avoids triggering AsyncMock coroutine creation under Python 3.13
            async_method = getattr(secrets_backend, "aget_connection", None)
            if async_method is not None:
                maybe_awaitable = call_secrets_backend_method(
                    async_method, team_name=_current_team_name, conn_id=conn_id
                )
                conn = await maybe_awaitable if inspect.isawaitable(maybe_awaitable) else maybe_awaitable
            else:
                conn = await sync_to_async(call_secrets_backend_method)(
                    secrets_backend.get_connection, team_name=_current_team_name, conn_id=conn_id
                )

            if conn:
                # Use aget_uri if the returned connection object supports it (the SDK's own
                # Connection class does); otherwise fall back to the sync get_uri, since backends
                # can hand back other connection-shaped objects (e.g. MetastoreBackend returns
                # airflow.models.Connection, which has no aget_uri).
                aget_uri = getattr(conn, "aget_uri", None)
                if aget_uri is not None:
                    uri = await aget_uri()
                else:
                    uri = await sync_to_async(conn.get_uri)()
                SecretCache.save_connection_uri(conn_id, uri, team_name=_current_team_name)
                await _amask_connection_secrets(conn)
                return conn
        except AirflowSecretsBackendAccessDenied:
            # Authoritative deny — must NOT fall through to a less-restrictive backend.
            raise
        except Exception as error:
            if _is_backend_failure(secrets_backend, error):
                # The Execution API or metastore failed to answer, which says nothing about whether
                # the secret exists.
                backend_error = error
            # If one backend fails, try the next one
            log.debug(
                "Unable to retrieve connection from secrets backend (%s). "
                "Checking subsequent secrets backend.",
                type(secrets_backend).__name__,
                exc_info=True,
            )

    if backend_error is not None:
        raise backend_error
    # If no backend found the connection, raise an error
    raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined")


def _mask_and_deserialize_variable(raw: str, key: str, deserialize_json: bool) -> Any:
    mask_secret(raw, key)
    if not deserialize_json:
        return raw
    val = json.loads(raw)
    if isinstance(val, str):
        mask_secret(val, key)
    elif isinstance(val, dict):
        # Masked by the dict's own inner key names, which is what ``add_mask`` uses.
        mask_secret(val)
    elif isinstance(val, list):
        # Pass the Variable's key so list elements inherit the Variable's sensitivity
        # instead of being added to the global mask patterns.
        mask_secret(val, key)
    return val


async def _async_mask_and_deserialize_variable(raw: str, key: str, deserialize_json: bool) -> Any:
    await amask_secret(raw, key)
    if not deserialize_json:
        return raw
    val = json.loads(raw)
    if isinstance(val, str):
        await amask_secret(val, key)
    elif isinstance(val, dict):
        # Masked by the dict's own inner key names, which is what ``add_mask`` uses.
        await amask_secret(val)
    elif isinstance(val, list):
        # Pass the Variable's key so list elements inherit the Variable's sensitivity
        # instead of being added to the global mask patterns.
        await amask_secret(val, key)
    return val


def _get_variable(key: str, deserialize_json: bool) -> Any:
    from airflow.sdk.execution_time.cache import SecretCache
    from airflow.sdk.execution_time.supervisor import ensure_secrets_backend_loaded

    # Check cache first
    try:
        var_val = SecretCache.get_variable(key, team_name=_current_team_name)
        if var_val is not None:
            return _mask_and_deserialize_variable(var_val, key, deserialize_json)
    except SecretCache.NotPresentException:
        pass  # Continue to check backends

    backends = ensure_secrets_backend_loaded()
    backend_error: Exception | None = None

    # Iterate over backends if not in cache (or expired)
    for secrets_backend in backends:
        try:
            var_val = call_secrets_backend_method(
                secrets_backend.get_variable, team_name=_current_team_name, key=key
            )
            if var_val is not None:
                # Save raw value before deserialization to maintain cache consistency
                SecretCache.save_variable(key, var_val, team_name=_current_team_name)
                return _mask_and_deserialize_variable(var_val, key, deserialize_json)
        except AirflowSecretsBackendAccessDenied:
            # Authoritative deny — must NOT fall through to a less-restrictive backend.
            raise
        except Exception as error:
            if _is_backend_failure(secrets_backend, error):
                # The Execution API or metastore failed to answer, which says nothing about whether
                # the secret exists.
                backend_error = error
            log.exception(
                "Unable to retrieve variable from secrets backend (%s). Checking subsequent secrets backend.",
                type(secrets_backend).__name__,
            )

    if backend_error is not None:
        raise backend_error

    # If no backend found the variable, raise a not found error (mirrors _get_connection)
    raise AirflowRuntimeError(
        ErrorResponse(error=ErrorType.VARIABLE_NOT_FOUND, detail={"message": f"Variable {key} not found"})
    )


async def _async_get_variable(key: str, deserialize_json: bool) -> Any:
    from airflow.sdk.execution_time.cache import SecretCache
    from airflow.sdk.execution_time.supervisor import ensure_secrets_backend_loaded

    # Check cache first
    try:
        var_val = SecretCache.get_variable(key, team_name=_current_team_name)
        if var_val is not None:
            return await _async_mask_and_deserialize_variable(var_val, key, deserialize_json)
    except SecretCache.NotPresentException:
        pass  # Continue to check backends

    backends = ensure_secrets_backend_loaded()
    backend_error: Exception | None = None

    # Iterate over backends if not in cache (or expired)
    for secrets_backend in backends:
        try:
            async_method = getattr(secrets_backend, "aget_variable", None)
            if async_method is not None:
                var_val = await call_secrets_backend_method(
                    async_method, team_name=_current_team_name, key=key
                )
            else:
                var_val = await asyncio.to_thread(
                    call_secrets_backend_method,
                    secrets_backend.get_variable,
                    team_name=_current_team_name,
                    key=key,
                )
            if var_val is not None:
                # Save raw value before deserialization to maintain cache consistency
                SecretCache.save_variable(key, var_val, team_name=_current_team_name)
                return await _async_mask_and_deserialize_variable(var_val, key, deserialize_json)
        except AirflowSecretsBackendAccessDenied:
            # Authoritative deny — must NOT fall through to a less-restrictive backend.
            raise
        except Exception as error:
            if _is_backend_failure(secrets_backend, error):
                # The Execution API or metastore failed to answer, which says nothing about whether
                # the secret exists.
                backend_error = error
            log.exception(
                "Unable to retrieve variable from secrets backend (%s). Checking subsequent secrets backend.",
                type(secrets_backend).__name__,
            )

    if backend_error is not None:
        raise backend_error

    # If no backend found the variable, raise a not found error (mirrors _get_connection)
    raise AirflowRuntimeError(
        ErrorResponse(
            error=ErrorType.VARIABLE_NOT_FOUND,
            detail={"message": f"Variable {key} not found"},
        )
    )


_VARIABLE_KEYS_PAGE_SIZE = 1000


def _get_variable_keys(prefix: str | None = None) -> list[str]:
    from airflow.sdk.exceptions import AirflowRuntimeError
    from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

    all_keys: list[str] = []
    offset = 0
    while True:
        msg = SUPERVISOR_COMMS.send(
            GetVariableKeys(prefix=prefix, limit=_VARIABLE_KEYS_PAGE_SIZE, offset=offset)
        )
        if isinstance(msg, ErrorResponse):
            raise AirflowRuntimeError(msg)
        if not isinstance(msg, VariableKeysResult):
            raise TypeError(f"Unexpected response type for GetVariableKeys: {type(msg).__name__}")
        all_keys.extend(msg.keys)
        if len(msg.keys) < _VARIABLE_KEYS_PAGE_SIZE:
            break
        offset += len(msg.keys)
    return all_keys


async def _async_get_variable_keys(prefix: str | None = None) -> list[str]:
    from airflow.sdk.exceptions import AirflowRuntimeError
    from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

    all_keys: list[str] = []
    offset = 0
    while True:
        msg = await SUPERVISOR_COMMS.asend(
            GetVariableKeys(prefix=prefix, limit=_VARIABLE_KEYS_PAGE_SIZE, offset=offset)
        )
        if isinstance(msg, ErrorResponse):
            raise AirflowRuntimeError(msg)
        if not isinstance(msg, VariableKeysResult):
            raise TypeError(f"Unexpected response type for GetVariableKeys: {type(msg).__name__}")
        all_keys.extend(msg.keys)
        if len(msg.keys) < _VARIABLE_KEYS_PAGE_SIZE:
            break
        offset += len(msg.keys)
    return all_keys


_SET_VARIABLE_NONE_DEPRECATION = (
    "Setting a Variable to None is deprecated and will be an error in a future release. "
    "It stores the string 'None'. Pass that string explicitly to keep this behavior, "
    "or use serialize_json=True to store a JSON null."
)


def _set_variable(key: str, value: Any, description: str | None = None, serialize_json: bool = False) -> None:
    # TODO: This should probably be moved to a separate module like `airflow.sdk.execution_time.comms`
    #   or `airflow.sdk.execution_time.variable`
    #   A reason to not move it to `airflow.sdk.execution_time.comms` is that it
    #   will make that module depend on Task SDK, which is not ideal because we intend to
    #   keep Task SDK as a separate package than execution time mods.
    import json

    from airflow.sdk.execution_time.cache import SecretCache
    from airflow.sdk.execution_time.secrets.execution_api import ExecutionAPISecretsBackend
    from airflow.sdk.execution_time.supervisor import ensure_secrets_backend_loaded
    from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

    # check for write conflicts on the worker
    for secrets_backend in ensure_secrets_backend_loaded():
        if isinstance(secrets_backend, ExecutionAPISecretsBackend):
            continue
        try:
            var_val = call_secrets_backend_method(
                secrets_backend.get_variable, team_name=_current_team_name, key=key
            )
            if var_val is not None:
                _backend_name = type(secrets_backend).__name__
                log.warning(
                    "The variable %s is defined in the %s secrets backend, which takes "
                    "precedence over reading from the API Server. The value from the API Server will be "
                    "updated, but to read it you have to delete the conflicting variable "
                    "from %s",
                    key,
                    _backend_name,
                    _backend_name,
                )
        except Exception:
            log.exception(
                "Unable to retrieve variable from secrets backend (%s). Checking subsequent secrets backend.",
                type(secrets_backend).__name__,
            )

    try:
        if serialize_json:
            value = json.dumps(value, indent=2)
    except Exception as e:
        log.exception(e)

    if value is None:
        warnings.warn(_SET_VARIABLE_NONE_DEPRECATION, DeprecatedVariableNoneValueWarning, stacklevel=3)
        value = str(value)  # Keep storing "None", as Airflow always has.

    SUPERVISOR_COMMS.send(PutVariable(key=key, value=value, description=description))

    # Invalidate cache after setting the variable
    SecretCache.invalidate_variable(key, team_name=_current_team_name)


async def _async_set_variable(
    key: str,
    value: Any,
    description: str | None = None,
    serialize_json: bool = False,
) -> None:
    # TODO: This should probably be moved to a separate module like `airflow.sdk.execution_time.comms`
    #   or `airflow.sdk.execution_time.variable`
    #   A reason to not move it to `airflow.sdk.execution_time.comms` is that it
    #   will make that module depend on Task SDK, which is not ideal because we intend to
    #   keep Task SDK as a separate package than execution time mods.
    from airflow.sdk.execution_time.cache import SecretCache
    from airflow.sdk.execution_time.secrets.execution_api import (
        ExecutionAPISecretsBackend,
    )
    from airflow.sdk.execution_time.supervisor import ensure_secrets_backend_loaded
    from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

    # check for write conflicts on the worker
    for secrets_backend in ensure_secrets_backend_loaded():
        if isinstance(secrets_backend, ExecutionAPISecretsBackend):
            continue
        try:
            var_val = await asyncio.to_thread(
                call_secrets_backend_method,
                secrets_backend.get_variable,
                team_name=_current_team_name,
                key=key,
            )
            if var_val is not None:
                _backend_name = type(secrets_backend).__name__
                log.warning(
                    "The variable %s is defined in the %s secrets backend, which takes "
                    "precedence over reading from the API Server. The value from the API Server will be "
                    "updated, but to read it you have to delete the conflicting variable "
                    "from %s",
                    key,
                    _backend_name,
                    _backend_name,
                )
        except Exception:
            log.exception(
                "Unable to retrieve variable from secrets backend (%s). Checking subsequent secrets backend.",
                type(secrets_backend).__name__,
            )

    try:
        if serialize_json:
            value = json.dumps(value, indent=2)
    except Exception as e:
        log.exception(e)

    if value is None:
        warnings.warn(_SET_VARIABLE_NONE_DEPRECATION, DeprecatedVariableNoneValueWarning, stacklevel=3)
        value = str(value)  # Keep storing "None", as Airflow always has.

    await SUPERVISOR_COMMS.asend(PutVariable(key=key, value=value, description=description))

    # Invalidate cache after setting the variable
    SecretCache.invalidate_variable(key, team_name=_current_team_name)


def _delete_variable(key: str) -> None:
    # TODO: This should probably be moved to a separate module like `airflow.sdk.execution_time.comms`
    #   or `airflow.sdk.execution_time.variable`
    #   A reason to not move it to `airflow.sdk.execution_time.comms` is that it
    #   will make that module depend on Task SDK, which is not ideal because we intend to
    #   keep Task SDK as a separate package than execution time mods.
    from airflow.sdk.execution_time.cache import SecretCache
    from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

    msg = SUPERVISOR_COMMS.send(DeleteVariable(key=key))
    if TYPE_CHECKING:
        assert isinstance(msg, OKResponse)

    # Invalidate cache after deleting the variable
    SecretCache.invalidate_variable(key, team_name=_current_team_name)


async def _async_delete_variable(key: str) -> None:
    # TODO: This should probably be moved to a separate module like `airflow.sdk.execution_time.comms`
    #   or `airflow.sdk.execution_time.variable`
    #   A reason to not move it to `airflow.sdk.execution_time.comms` is that it
    #   will make that module depend on Task SDK, which is not ideal because we intend to
    #   keep Task SDK as a separate package than execution time mods.
    from airflow.sdk.execution_time.cache import SecretCache
    from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

    msg = await SUPERVISOR_COMMS.asend(DeleteVariable(key=key))
    if TYPE_CHECKING:
        assert isinstance(msg, OKResponse)

    # Invalidate cache after deleting the variable
    SecretCache.invalidate_variable(key, team_name=_current_team_name)


class ConnectionAccessor:
    """Wrapper to access Connection entries in template."""

    def __getattr__(self, conn_id: str) -> Any:
        from airflow.sdk.definitions.connection import Connection

        return Connection.get(conn_id)

    def __repr__(self) -> str:
        return "<ConnectionAccessor (dynamic access)>"

    def __eq__(self, other):
        if not isinstance(other, ConnectionAccessor):
            return False
        # All instances of ConnectionAccessor are equal since it is a stateless dynamic accessor
        return True

    def __hash__(self):
        return hash(self.__class__.__name__)

    def get(self, conn_id: str, default_conn: Any = None) -> Any:
        try:
            return _get_connection(conn_id)
        except AirflowRuntimeError as e:
            if e.error.error == ErrorType.CONNECTION_NOT_FOUND:
                return default_conn
            raise
        except AirflowNotFoundException:
            return default_conn


class VariableAccessor:
    """Wrapper to access Variable values in template."""

    def __init__(self, deserialize_json: bool) -> None:
        self._deserialize_json = deserialize_json

    def __eq__(self, other):
        if not isinstance(other, VariableAccessor):
            return False
        # All instances of VariableAccessor are equal since it is a stateless dynamic accessor
        return True

    def __hash__(self):
        return hash(self.__class__.__name__)

    def __repr__(self) -> str:
        return "<VariableAccessor (dynamic access)>"

    def __getattr__(self, key: str) -> Any:
        return _get_variable(key, self._deserialize_json)

    def get(self, key, default: Any = NOTSET) -> Any:
        try:
            return _get_variable(key, self._deserialize_json)
        except AirflowRuntimeError as e:
            if e.error.error == ErrorType.VARIABLE_NOT_FOUND:
                return default
            raise


@cache
def _get_worker_state_store_backend() -> BaseStoreBackend | None:
    """Return the configured worker-side state backend, instantiated once and cached."""
    class_name = conf.get("workers", "state_store_backend", fallback="")
    if not class_name:
        return None
    from airflow.sdk._shared.module_loading import import_string

    try:
        return import_string(class_name)()
    except (ImportError, AttributeError) as e:
        raise ValueError(
            f"Could not load worker state backend {class_name!r}. "
            f"Check the [workers] state_backend config value. Error: {e}"
        ) from e


class TaskStateStoreAccessor:
    """Accessor for task store scoped to the current task instance. Available as ``context['task_state_store']`` at task execution time."""

    def __init__(self, ti_id: UUID, scope: TaskScope, stats_tags: dict[str, str] | None = None) -> None:
        self._ti_id = ti_id
        self._scope = scope
        self._stats_tags = stats_tags or {}

    def _incr(self, event: str) -> None:
        stats.incr(f"task_state_store.{event}", tags=self._stats_tags)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TaskStateStoreAccessor):
            return False
        return self._ti_id == other._ti_id

    def __hash__(self) -> int:
        return hash(self._ti_id)

    def __repr__(self) -> str:
        return f"<TaskStateStoreAccessor ti_id={self._ti_id}>"

    # TODO: ``__getattr__`` for jinja template access like ``{{ task_store.job_id }}``
    # is not implemented yet cos it's unclear whether task state values will be
    # used in templates.

    def get(self, key: str, default: JsonValue = None) -> JsonValue:
        """
        Return the stored value, or ``default`` if the key does not exist.

        Supported types: ``str``, ``int``, ``float``, ``bool``, ``list``, ``dict``.
        ``datetime`` is not JSON-serializable; store it as ``value.isoformat()`` and
        parse it back with ``datetime.fromisoformat(result)``.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        resp = SUPERVISOR_COMMS.send(GetTaskStateStore(ti_id=self._ti_id, key=key))
        return self._extract_get_response(resp, default)

    async def aget(self, key: str, default: JsonValue = None) -> JsonValue:
        """Async version of :meth:`get` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        resp = await SUPERVISOR_COMMS.asend(GetTaskStateStore(ti_id=self._ti_id, key=key))
        return self._extract_get_response(resp, default)

    def _extract_get_response(self, resp: Any, default: JsonValue) -> JsonValue:
        if isinstance(resp, ErrorResponse) and resp.error != ErrorType.TASK_STORE_NOT_FOUND:
            raise AirflowRuntimeError(resp)
        self._incr("read_found" if isinstance(resp, TaskStateStoreResult) else "read_absent")
        if isinstance(resp, TaskStateStoreResult):
            stored = resp.value
            backend = _get_worker_state_store_backend()
            if backend is not None and (ref := _unwrap_external_ref(stored)) is not None:
                # unwrap the marker to get the ref, and retrieve the actual value from the backend using the ref
                return backend.deserialize_task_state_store_from_ref(ref)
            # no marker: the value was kept inline in the DB (or written through the REST API)
            return stored
        return default

    def set(self, key: str, value: JsonValue, *, retention: timedelta | None = None) -> None:
        """
        Write or overwrite the value for the given key.

        ``value`` must not be ``None``.

        ``retention`` is an optional key that controls when this key expires:

        - ``timedelta(...)`` — expire after the given duration (e.g. ``timedelta(hours=6)``).
        - ``NEVER_EXPIRE`` — key never expires, regardless of the global config and is skipped by garbage collection.
        - ``None`` (default) — use the global ``[state_store] default_retention_days`` config.
        """
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        SUPERVISOR_COMMS.send(self._build_set_message(key, value, retention))
        self._incr("write")

    async def aset(self, key: str, value: JsonValue, *, retention: timedelta | None = None) -> None:
        """Async version of :meth:`set` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        await SUPERVISOR_COMMS.asend(self._build_set_message(key, value, retention))
        self._incr("write")

    def _build_set_message(
        self, key: str, value: JsonValue, retention: timedelta | None
    ) -> SetTaskStateStore:
        _validate_state_store_value(value)

        # expires_at is always resolved on the worker in UTC before being sent.
        now = datetime.now(tz=UTC)
        if retention is NEVER_EXPIRE:
            expires_at = None
        elif retention is not None:
            expires_at = now + retention
        else:
            days = conf.getint("state_store", "default_retention_days")
            if days < 0:
                raise ValueError(
                    f"[state_store] default_retention_days must be >= 0, got {days}. "
                    "Set to 0 to disable expiry."
                )
            expires_at = None if days == 0 else now + timedelta(days=days)

        # if a custom backend is configured, it may store the value externally and return a reference to keep
        # in the DB, or return None to keep the value inline
        backend = _get_worker_state_store_backend()
        stored: JsonValue = value
        if backend is not None:
            ref = backend.serialize_task_state_store_to_ref(value=value, key=key, scope=self._scope)
            if ref is not None:
                # wrap the ref with a marker so get() knows to resolve it through the backend
                stored = _wrap_external_ref(ref)

        msg = SetTaskStateStore(ti_id=self._ti_id, key=key, value=stored, expires_at=expires_at)

        _warn_if_oversized("Task", key, stored)

        return msg

    def delete(self, key: str) -> None:
        """Delete a single key. No-op if the key does not exist."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        # cleanup the DB ref first, if backend cleanup fails after this, the ref is gone and
        # deterministic keys are recoverable on next set().
        SUPERVISOR_COMMS.send(DeleteTaskStateStore(ti_id=self._ti_id, key=key))
        self._incr("delete")
        backend = _get_worker_state_store_backend()
        if backend is not None:
            backend.delete(self._scope, key)

    async def adelete(self, key: str) -> None:
        """Async version of :meth:`delete` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        await SUPERVISOR_COMMS.asend(DeleteTaskStateStore(ti_id=self._ti_id, key=key))
        self._incr("delete")
        backend = _get_worker_state_store_backend()
        if backend is not None:
            await backend.adelete(self._scope, key)

    def clear(self) -> None:
        """Delete all keys for this task instance."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        # cleanup the DB ref first, if backend cleanup fails after this, the ref is gone and
        # deterministic keys are recoverable on next set().
        SUPERVISOR_COMMS.send(ClearTaskStateStore(ti_id=self._ti_id))
        self._incr("clear")
        backend = _get_worker_state_store_backend()
        if backend is not None:
            backend.clear(self._scope)

    async def aclear(self) -> None:
        """Async version of :meth:`clear` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        await SUPERVISOR_COMMS.asend(ClearTaskStateStore(ti_id=self._ti_id))
        self._incr("clear")
        backend = _get_worker_state_store_backend()
        if backend is not None:
            await backend.aclear(self._scope)


class IndexedTaskStateStoreAccessor(TaskStateStoreAccessor):
    """
    The parent task instance's state store as seen from one iteration of an iterated task.

    Every iteration runs under the same task instance, so a key written from inside one would be
    overwritten by its siblings. This view suffixes each key with the iteration's index, exactly as
    ``IndexedTaskInstance.xcom_push`` does for XComs, so ``task_state_store.set("last_offset", 3)``
    in iteration 2 lands under ``last_offset_2``. Clearing is refused: it would wipe the siblings'
    state and the operator's own checkpoints; an iteration deletes its own keys instead. Keys
    starting with ``_iterable`` are refused as well: the operator keeps its checkpoints in this
    store under ``_iterable_batch_<n>``, which is what ``_iterable_batch`` would become once suffixed.

    The view wraps the parent's accessor instead of being one: it has no ``_ti_id`` or ``_scope``
    of its own, so every inherited member that reads them is overridden here.
    """

    # The namespace of CheckpointBatch.KEY_PREFIX and Checkpoints.COMPLETION_KEY.
    RESERVED_PREFIX = "_iterable"

    def __init__(self, store: TaskStateStoreAccessor, index: int) -> None:
        self._store = store
        self._index = index

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, IndexedTaskStateStoreAccessor):
            return False
        return self._store == other._store and self._index == other._index

    def __hash__(self) -> int:
        return hash((self._store, self._index))

    def __repr__(self) -> str:
        return f"<IndexedTaskStateStoreAccessor index={self._index} store={self._store!r}>"

    def _indexed(self, key: str) -> str:
        if key.startswith(self.RESERVED_PREFIX):
            raise ValueError(
                f"task_state_store keys starting with {self.RESERVED_PREFIX!r} are reserved for the "
                f"checkpoints of the iterated task, got {key!r}"
            )
        return f"{key}_{self._index}"

    def get(self, key: str, default: JsonValue = None) -> JsonValue:
        return self._store.get(self._indexed(key), default)

    async def aget(self, key: str, default: JsonValue = None) -> JsonValue:
        return await self._store.aget(self._indexed(key), default)

    def set(self, key: str, value: JsonValue, *, retention: timedelta | None = None) -> None:
        self._store.set(self._indexed(key), value, retention=retention)

    async def aset(self, key: str, value: JsonValue, *, retention: timedelta | None = None) -> None:
        await self._store.aset(self._indexed(key), value, retention=retention)

    def delete(self, key: str) -> None:
        self._store.delete(self._indexed(key))

    async def adelete(self, key: str) -> None:
        await self._store.adelete(self._indexed(key))

    def clear(self) -> None:
        raise RuntimeError(
            "task_state_store.clear() is not available inside an iterated task: the store is shared "
            "with the other iterations and the operator's checkpoints; delete your own keys instead"
        )

    async def aclear(self) -> None:
        self.clear()


@attrs.define(kw_only=True, unsafe_hash=True)
class AssetStateStoreAccessor:
    """
    Accessor for asset store scoped to a single asset.

    Obtained via ``context['asset_state_store'][MY_ASSET]`` or, as sugar for single-inlet
    tasks, directly as ``context['asset_state_store']``.
    """

    _name: str | None = None
    _uri: str | None = None
    _stats_tags: dict[str, str] = attrs.field(factory=dict, eq=False)

    def __attrs_post_init__(self) -> None:
        if not self._name and not self._uri:
            raise ValueError("Either `name` or `uri` must be provided")

    def _incr(self, event: str) -> None:
        stats.incr(f"asset_state_store.{event}", tags=self._stats_tags)

    def __repr__(self) -> str:
        if self._name is not None:
            return f"<AssetStateStoreAccessor name={self._name!r}>"
        return f"<AssetStateStoreAccessor uri={self._uri!r}>"

    def get(self, key: str, default: JsonValue = None) -> JsonValue:
        """Return the stored value, or ``default`` if the key does not exist."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        resp = SUPERVISOR_COMMS.send(self._build_get_message(key))
        return self._extract_get_response(resp, default)

    async def aget(self, key: str, default: JsonValue = None) -> JsonValue:
        """Async version of `get` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        resp = await SUPERVISOR_COMMS.asend(self._build_get_message(key))
        return self._extract_get_response(resp, default)

    def _build_get_message(self, key: str) -> ToSupervisor:
        msg: ToSupervisor
        if self._name:
            msg = GetAssetStateStoreByName(name=self._name, key=key)
        elif self._uri:
            msg = GetAssetStateStoreByUri(uri=self._uri, key=key)
        return msg

    def _extract_get_response(self, resp: Any, default: JsonValue) -> JsonValue:
        if isinstance(resp, ErrorResponse) and resp.error != ErrorType.ASSET_STORE_NOT_FOUND:
            raise AirflowRuntimeError(resp)
        self._incr("read_found" if isinstance(resp, AssetStateStoreResult) else "read_absent")
        if isinstance(resp, AssetStateStoreResult):
            stored = resp.value
            backend = _get_worker_state_store_backend()
            if backend is not None and (ref := _unwrap_external_ref(stored)) is not None:
                # unwrap the marker to get the ref, and retrieve the actual value from the backend using the ref
                return backend.deserialize_asset_state_store_from_ref(ref)
            # no marker: the value was kept inline in the DB (or written through the REST API)
            return stored
        return default

    def set(self, key: str, value: JsonValue) -> None:
        """Write or overwrite the value for the given key. ``value`` must not be ``None``."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        SUPERVISOR_COMMS.send(self._build_set_message(key, value))
        self._incr("write")

    async def aset(self, key: str, value: JsonValue) -> None:
        """Async version of `set` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        await SUPERVISOR_COMMS.asend(self._build_set_message(key, value))
        self._incr("write")

    def _build_set_message(self, key: str, value: JsonValue) -> ToSupervisor:
        _validate_state_store_value(value)

        # if a custom backend is configured, it may store the value externally and return a reference to keep
        # in the DB, or return None to keep the value inline
        backend = _get_worker_state_store_backend()
        stored: JsonValue = value
        if backend is not None:
            scope = AssetScope(name=self._name, uri=self._uri)
            ref = backend.serialize_asset_state_store_to_ref(value=value, key=key, scope=scope)
            if ref is not None:
                # wrap the ref with a marker so get() knows to resolve it through the backend
                stored = _wrap_external_ref(ref)

        _warn_if_oversized("Asset", key, stored)

        msg: ToSupervisor
        if self._name:
            msg = SetAssetStateStoreByName(name=self._name, key=key, value=stored)
        elif self._uri:
            msg = SetAssetStateStoreByUri(uri=self._uri, key=key, value=stored)
        return msg

    def delete(self, key: str) -> None:
        """Delete a single key. No-op if the key does not exist."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        # DB ref first: if backend cleanup fails after this, the ref is gone and
        # deterministic keys are recoverable on next set().
        SUPERVISOR_COMMS.send(self._build_delete_message(key))
        self._incr("delete")
        backend = _get_worker_state_store_backend()
        if backend is not None:
            backend.delete(AssetScope(name=self._name, uri=self._uri), key)

    async def adelete(self, key: str) -> None:
        """Async version of `delete` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        await SUPERVISOR_COMMS.asend(self._build_delete_message(key))
        self._incr("delete")
        backend = _get_worker_state_store_backend()
        if backend is not None:
            await backend.adelete(AssetScope(name=self._name, uri=self._uri), key)

    def _build_delete_message(self, key: str) -> ToSupervisor:
        msg: ToSupervisor
        if self._name:
            msg = DeleteAssetStateStoreByName(name=self._name, key=key)
        elif self._uri:
            msg = DeleteAssetStateStoreByUri(uri=self._uri, key=key)
        return msg

    def clear(self) -> None:
        """Delete all state keys for this asset."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        # DB ref first, same ordering rationale as delete().
        SUPERVISOR_COMMS.send(self._build_clear_message())
        backend = _get_worker_state_store_backend()
        if backend is not None:
            backend.clear(AssetScope(name=self._name, uri=self._uri))

    async def aclear(self) -> None:
        """Async version of `clear` that awaits instead of blocking the event loop."""
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        await SUPERVISOR_COMMS.asend(self._build_clear_message())
        backend = _get_worker_state_store_backend()
        if backend is not None:
            await backend.aclear(AssetScope(name=self._name, uri=self._uri))

    def _build_clear_message(self) -> ToSupervisor:
        msg: ToSupervisor
        if self._name:
            msg = ClearAssetStateStoreByName(name=self._name)
        elif self._uri:
            msg = ClearAssetStateStoreByUri(uri=self._uri)
        return msg


@attrs.define
class AssetStateStoreAccessors:
    """
    Mapping of asset state accessors for all concrete inlets and outlets of a task.

    Available as ``context['asset_state_store']``. Subscript by asset to get a per asset
    accessor as: ``context['asset_state_store'][MY_ASSET].get('watermark')``.

    For tasks with exactly one concrete inlet or outlet, the accessor methods (``get``,
    ``set``, ``delete``, ``clear``, and their async counterparts ``aget``, ``aset``,
    ``adelete``, ``aclear``) can be called directly without subscripting.

    The accessors are built on first use, or by :meth:`build_lookups`. Building resolves
    alias inlets through a blocking supervisor call, so the task runner calls
    :meth:`build_lookups` before the task executes.
    """

    @attrs.frozen
    class _Lookups:
        by_name: dict[str, AssetStateStoreAccessor]
        by_uri: dict[str, AssetStateStoreAccessor]

    _inlets: list
    _outlets: list = attrs.field(factory=list)
    _stats_tags: dict[str, str] = attrs.field(factory=dict)
    _lookups: _Lookups | None = attrs.field(default=None, init=False, eq=False)

    def build_lookups(self) -> AssetStateStoreAccessors._Lookups:
        """Build the accessors if they are not built yet, and return them."""
        if self._lookups is not None:
            return self._lookups

        by_name: dict[str, AssetStateStoreAccessor] = {}
        by_uri: dict[str, AssetStateStoreAccessor] = {}

        for inlet in self._inlets:
            if isinstance(inlet, (Asset, AssetNameRef)):
                by_name[inlet.name] = AssetStateStoreAccessor(name=inlet.name, stats_tags=self._stats_tags)
            elif isinstance(inlet, AssetUriRef):
                by_uri[inlet.uri] = AssetStateStoreAccessor(uri=inlet.uri, stats_tags=self._stats_tags)
            elif isinstance(inlet, AssetAlias):
                from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

                resp = SUPERVISOR_COMMS.send(GetAssetsByAlias(alias_name=inlet.name))
                if isinstance(resp, AssetsByAliasResult):
                    for asset in resp.assets:
                        by_name[asset.name] = AssetStateStoreAccessor(
                            name=asset.name, stats_tags=self._stats_tags
                        )

        for outlet in self._outlets:
            # AssetAlias outlets are for dynamic event emission, not state access, so skip them
            if isinstance(outlet, (Asset, AssetNameRef)) and outlet.name not in by_name:
                by_name[outlet.name] = AssetStateStoreAccessor(name=outlet.name, stats_tags=self._stats_tags)
            elif isinstance(outlet, AssetUriRef) and outlet.uri not in by_uri:
                by_uri[outlet.uri] = AssetStateStoreAccessor(uri=outlet.uri, stats_tags=self._stats_tags)

        self._lookups = self._Lookups(by_name, by_uri)
        return self._lookups

    @property
    def _by_name(self) -> dict[str, AssetStateStoreAccessor]:
        return self.build_lookups().by_name

    @property
    def _by_uri(self) -> dict[str, AssetStateStoreAccessor]:
        return self.build_lookups().by_uri

    @property
    def _total(self) -> int:
        return len(self._by_name) + len(self._by_uri)

    def __getitem__(self, key: Asset | AssetNameRef | AssetUriRef) -> AssetStateStoreAccessor:
        try:
            if isinstance(key, (Asset, AssetNameRef)):
                return self._by_name[key.name]
            if isinstance(key, AssetUriRef):
                return self._by_uri[key.uri]
        except KeyError:
            raise KeyError(f"{key!r} is not in this task's inlets or outlets")
        raise TypeError(f"Expected Asset, AssetNameRef, or AssetUriRef; got {type(key).__name__}")

    def _single_accessor(self) -> AssetStateStoreAccessor:
        if self._total != 1:
            raise ValueError(
                f"Task has {self._total} concrete inlets and outlets — use context['asset_state_store'][MY_ASSET] to specify which"
            )
        if self._by_name:
            return next(iter(self._by_name.values()))
        return next(iter(self._by_uri.values()))

    def get(self, key: str, default: JsonValue = None) -> JsonValue:
        """Return the stored value for the single-inlet or single-outlet task, or ``default`` if not found."""
        return self._single_accessor().get(key, default)

    async def aget(self, key: str, default: JsonValue = None) -> JsonValue:
        """Async version of `get` that awaits instead of blocking the event loop."""
        return await self._single_accessor().aget(key, default)

    def set(self, key: str, value: JsonValue) -> None:
        """Write or overwrite the value for the single-inlet task."""
        self._single_accessor().set(key, value)

    async def aset(self, key: str, value: JsonValue) -> None:
        """Async version of `set` that awaits instead of blocking the event loop."""
        await self._single_accessor().aset(key, value)

    def delete(self, key: str) -> None:
        """Delete a single key for the single-inlet task."""
        self._single_accessor().delete(key)

    async def adelete(self, key: str) -> None:
        """Async version of `delete` that awaits instead of blocking the event loop."""
        await self._single_accessor().adelete(key)

    def clear(self) -> None:
        """Delete all state keys for the single-inlet task."""
        self._single_accessor().clear()

    async def aclear(self) -> None:
        """Async version of `clear` that awaits instead of blocking the event loop."""
        await self._single_accessor().aclear()

    def __repr__(self) -> str:
        parts = [f"name={k!r}" for k in self._by_name] + [f"uri={k!r}" for k in self._by_uri]
        return f"<AssetStateStoreAccessors [{', '.join(parts)}]>"


@attrs.define
class _TriggerAssetStateStoreAccessors(AssetStateStoreAccessors):
    """
    Accessors for watcher triggers.

    A shared trigger keeps one value across its assets. Writes go to every asset, and reads use
    the first asset by name that has the key.
    """

    def _build_sorted_accessors(self) -> list[AssetStateStoreAccessor]:
        # Sorted so reads pick the same asset on every triggerer, whatever order the assets were loaded in.
        return [self._by_name[n] for n in sorted(self._by_name)] + [
            self._by_uri[u] for u in sorted(self._by_uri)
        ]

    def _single_accessor(self) -> AssetStateStoreAccessor:
        if self._total != 1:
            raise ValueError(
                f"clear() needs exactly one watched asset, but this trigger watches {self._total}; "
                "use delete() for this trigger's keys"
            )
        return super()._single_accessor()

    def get(self, key: str, default: JsonValue = None) -> JsonValue:
        """Return the value from the first asset (by name) holding ``key``, or ``default`` if none does."""
        for accessor in self._build_sorted_accessors():
            # set() rejects None, so None means the asset does not hold the key.
            if (value := accessor.get(key)) is not None:
                return value
        return default

    async def aget(self, key: str, default: JsonValue = None) -> JsonValue:
        """Async version of `get` that awaits instead of blocking the event loop."""
        for accessor in self._build_sorted_accessors():
            if (value := await accessor.aget(key)) is not None:
                return value
        return default

    def set(self, key: str, value: JsonValue) -> None:
        """Write the value for ``key`` to every asset the trigger watches."""
        for accessor in self._build_sorted_accessors():
            accessor.set(key, value)

    async def aset(self, key: str, value: JsonValue) -> None:
        """Async version of `set` that awaits instead of blocking the event loop."""
        for accessor in self._build_sorted_accessors():
            await accessor.aset(key, value)

    def delete(self, key: str) -> None:
        """Delete ``key`` from every asset the trigger watches."""
        for accessor in self._build_sorted_accessors():
            accessor.delete(key)

    async def adelete(self, key: str) -> None:
        """Async version of `delete` that awaits instead of blocking the event loop."""
        for accessor in self._build_sorted_accessors():
            await accessor.adelete(key)


class MacrosAccessor:
    """Wrapper to access Macros module lazily."""

    _macros_module = None
    # Class-level defaults so a plain ``MacrosAccessor()`` keeps working and attribute
    # lookup never falls through to ``__getattr__`` (which would recurse).
    _team_name: str | None = None
    _multi_team: bool = False

    def __init__(self, team_name: str | None = None, multi_team: bool = False) -> None:
        self._team_name = team_name
        self._multi_team = multi_team

    def __getattr__(self, item: str) -> Any:
        # Lazily load Macros module
        if not self._macros_module:
            import airflow.sdk.execution_time.macros

            self._macros_module = airflow.sdk.execution_time.macros

        if self._multi_team:
            from airflow.sdk.plugins_manager import get_macro_plugin_teams

            owning_team = get_macro_plugin_teams().get(item)
            # ``None`` covers both a global plugin and an attribute that is not a plugin
            # module at all, such as a built-in macro.
            if owning_team is not None and owning_team != self._team_name:
                raise AttributeError(
                    f"Macros of plugin {item!r} belong to team {owning_team!r} and are not "
                    f"available to this task."
                )

        return getattr(self._macros_module, item)

    def __repr__(self) -> str:
        return "<MacrosAccessor (dynamic access to macros)>"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, MacrosAccessor):
            return False
        return True

    def __hash__(self):
        return hash(self.__class__.__name__)


class _AssetRefResolutionMixin:
    _asset_ref_cache: dict[AssetRef, tuple[AssetUniqueKey, dict[str, JsonValue]]] = {}

    def _resolve_asset_ref(self, ref: AssetRef) -> tuple[AssetUniqueKey, dict[str, JsonValue]]:
        with contextlib.suppress(KeyError):
            return self._asset_ref_cache[ref]

        refs_to_cache: list[AssetRef]
        if isinstance(ref, AssetNameRef):
            asset = self._get_asset_from_db(name=ref.name)
            refs_to_cache = [ref, AssetUriRef(asset.uri)]
        elif isinstance(ref, AssetUriRef):
            asset = self._get_asset_from_db(uri=ref.uri)
            refs_to_cache = [ref, AssetNameRef(asset.name)]
        else:
            raise TypeError(f"Unimplemented asset ref: {type(ref)}")
        unique_key = AssetUniqueKey.from_asset(asset)
        for ref in refs_to_cache:
            self._asset_ref_cache[ref] = (unique_key, asset.extra)
        return (unique_key, asset.extra)

    # TODO: This is temporary to avoid code duplication between here & airflow/models/taskinstance.py
    @staticmethod
    def _get_asset_from_db(name: str | None = None, uri: str | None = None) -> Asset:
        from airflow.sdk.definitions.asset import Asset
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        msg: ToSupervisor
        if name:
            msg = GetAssetByName(name=name)
        elif uri:
            msg = GetAssetByUri(uri=uri)
        else:
            raise ValueError("Either name or uri must be provided")

        resp = SUPERVISOR_COMMS.send(msg)
        if isinstance(resp, ErrorResponse):
            raise AirflowRuntimeError(resp)

        if TYPE_CHECKING:
            assert isinstance(resp, AssetResult)
        return Asset(**resp.model_dump(exclude={"type"}))


@attrs.define
class OutletEventAccessor(_AssetRefResolutionMixin):
    """Wrapper to access an outlet asset event in template."""

    key: BaseAssetUniqueKey
    extra: dict[str, JsonValue] = attrs.Factory(dict)
    asset_alias_events: list[AssetAliasEvent] = attrs.field(factory=list)
    partition_keys: set[str] = attrs.field(factory=set)

    # Maximum length mirrors the StringID column width used in the metadata database
    # (airflow.models.base.ID_LEN = 250).
    _PARTITION_KEY_MAX_LENGTH: int = 250

    def add_partitions(self, keys: str | list[str]) -> None:
        """
        Add one or more partition keys to :attr:`partition_keys`.

        :raises ValueError: If any key is empty/whitespace-only or longer than
            ``_PARTITION_KEY_MAX_LENGTH`` characters.
        :raises TypeError: If this accessor is for an asset alias, since partition
            keys are only attached to concrete asset events, not alias events.
        """
        if isinstance(self.key, AssetAliasUniqueKey):
            raise TypeError(
                "add_partitions() is not supported on asset alias outlet events; "
                "partition keys can only be attached to a concrete asset."
            )
        if isinstance(keys, str):
            keys = [keys]
        for key in keys:
            if not key.strip():
                raise ValueError(f"partition_key must not be empty or whitespace-only; got {key!r}.")
            if len(key) > self._PARTITION_KEY_MAX_LENGTH:
                raise ValueError(
                    f"partition_key must be at most {self._PARTITION_KEY_MAX_LENGTH} characters; "
                    f"got {len(key)}."
                )
        self.partition_keys.update(keys)

    def add(self, asset: Asset | AssetRef, extra: dict[str, JsonValue] | None = None) -> None:
        """Add an AssetEvent to an existing Asset."""
        if not isinstance(self.key, AssetAliasUniqueKey):
            return

        if isinstance(asset, AssetRef):
            asset_key, asset_extra = self._resolve_asset_ref(asset)
        else:
            asset_key = AssetUniqueKey.from_asset(asset)
            asset_extra = asset.extra

        asset_alias_name = self.key.name
        event = AssetAliasEvent(
            source_alias_name=asset_alias_name,
            dest_asset_key=asset_key,
            dest_asset_extra=asset_extra,
            extra=extra or {},
        )
        self.asset_alias_events.append(event)


class _AssetEventAccessorsMixin(Generic[T]):
    @overload
    def for_asset(self, *, name: str, uri: str) -> T: ...

    @overload
    def for_asset(self, *, name: str) -> T: ...

    @overload
    def for_asset(self, *, uri: str) -> T: ...

    def for_asset(self, *, name: str | None = None, uri: str | None = None) -> T:
        if name and uri:
            return self[Asset(name=name, uri=uri)]
        if name:
            return self[Asset.ref(name=name)]
        if uri:
            return self[Asset.ref(uri=uri)]

        raise ValueError("name and uri cannot both be None")

    def for_asset_alias(self, *, name: str) -> T:
        return self[AssetAlias(name=name)]

    def __getitem__(self, key: Asset | AssetAlias | AssetRef) -> T:
        raise NotImplementedError


class OutletEventAccessors(
    _AssetRefResolutionMixin,
    Mapping["Asset | AssetAlias", OutletEventAccessor],
    _AssetEventAccessorsMixin[OutletEventAccessor],
):
    """Lazy mapping of outlet asset event accessors."""

    def __init__(self) -> None:
        self._dict: dict[BaseAssetUniqueKey, OutletEventAccessor] = {}

    def __str__(self) -> str:
        return f"OutletEventAccessors(_dict={self._dict})"

    def __iter__(self) -> Iterator[Asset | AssetAlias]:
        return (
            key.to_asset() if isinstance(key, AssetUniqueKey) else key.to_asset_alias() for key in self._dict
        )

    def __len__(self) -> int:
        return len(self._dict)

    def __getitem__(self, key: Asset | AssetAlias | AssetRef) -> OutletEventAccessor:
        hashable_key: BaseAssetUniqueKey
        if isinstance(key, Asset):
            hashable_key = AssetUniqueKey.from_asset(key)
        elif isinstance(key, AssetAlias):
            hashable_key = AssetAliasUniqueKey.from_asset_alias(key)
        elif isinstance(key, AssetRef):
            hashable_key, _ = self._resolve_asset_ref(key)
        else:
            raise TypeError(f"Key should be either an asset or an asset alias, not {type(key)}")

        if hashable_key not in self._dict:
            self._dict[hashable_key] = OutletEventAccessor(extra={}, key=hashable_key)
        return self._dict[hashable_key]


@attrs.define(init=False)
class InletEventsAccessor(Sequence["AssetEventResult"]):
    _after: datetime | None
    _before: datetime | None
    _ascending: bool
    _limit: int | None
    _partition_key: str | None
    _partition_key_regexp_pattern: str | None
    _extra: dict[str, str]
    _asset_name: str | None
    _asset_uri: str | None
    _alias_name: str | None

    def __init__(
        self, asset_name: str | None = None, asset_uri: str | None = None, alias_name: str | None = None
    ):
        self._asset_name = asset_name
        self._asset_uri = asset_uri
        self._alias_name = alias_name
        self._after = None
        self._before = None
        self._ascending = True
        self._limit = None
        self._partition_key = None
        self._partition_key_regexp_pattern = None
        self._extra: dict[str, str] = {}

    def after(self, after: datetime | str) -> Self:
        self._after = _AWARE_DATETIME_ADAPTER.validate_python(after)
        self._reset_cache()
        return self

    def before(self, before: datetime | str) -> Self:
        self._before = _AWARE_DATETIME_ADAPTER.validate_python(before)
        self._reset_cache()
        return self

    def ascending(self, ascending: bool = True) -> Self:
        self._ascending = ascending
        self._reset_cache()
        return self

    def limit(self, limit: int) -> Self:
        self._limit = limit
        self._reset_cache()
        return self

    def partition_key(self, key: str) -> Self:
        """Filter by exact partition key match."""
        self._partition_key = key
        self._reset_cache()
        return self

    def partition_key_regexp_pattern(self, pattern: str) -> Self:
        """Filter by partition key regexp pattern."""
        self._partition_key_regexp_pattern = pattern
        self._reset_cache()
        return self

    def extra(self, key: str, value: str) -> Self:
        self._extra[key] = value
        self._reset_cache()
        return self

    @functools.cached_property
    def _asset_events(self) -> list[AssetEventResult]:
        from airflow.sdk.execution_time.task_runner import SUPERVISOR_COMMS

        query_dict: dict[str, Any] = {
            "after": self._after,
            "before": self._before,
            "ascending": self._ascending,
            "limit": self._limit,
            "partition_key": self._partition_key,
            "partition_key_regexp_pattern": self._partition_key_regexp_pattern,
            "extra": self._extra or None,
        }

        msg: ToSupervisor
        if self._alias_name is not None:
            msg = GetAssetEventByAssetAlias(alias_name=self._alias_name, **query_dict)
        else:
            if self._asset_name is None and self._asset_uri is None:
                raise ValueError("Either asset_name or asset_uri must be provided")
            msg = GetAssetEventByAsset(name=self._asset_name, uri=self._asset_uri, **query_dict)
        resp = SUPERVISOR_COMMS.send(msg)
        if isinstance(resp, ErrorResponse):
            raise AirflowRuntimeError(resp)

        if TYPE_CHECKING:
            assert isinstance(resp, AssetEventsResult)

        return list(resp.iter_asset_event_results())

    def _reset_cache(self) -> None:
        with contextlib.suppress(AttributeError):
            del self._asset_events

    def __iter__(self) -> Iterator[AssetEventResult]:
        return iter(self._asset_events)

    def __len__(self) -> int:
        return len(self._asset_events)

    @overload
    def __getitem__(self, key: int) -> AssetEventResult: ...

    @overload
    def __getitem__(self, key: slice) -> Sequence[AssetEventResult]: ...

    def __getitem__(self, key: int | slice) -> AssetEventResult | Sequence[AssetEventResult]:
        return self._asset_events[key]


@attrs.define
class InletEventsAccessors(
    Mapping["int | Asset | AssetAlias | AssetRef", Any],
    _AssetEventAccessorsMixin[Sequence["AssetEventResult"]],
):
    """
    Lazy mapping of inlet asset event accessors.

    The lookups are built on first use, or by :meth:`build_lookups`. Building resolves
    asset references through a blocking supervisor call, so the task runner
    calls :meth:`build_lookups` before the task executes.
    """

    @attrs.frozen
    class _Lookups:
        assets: dict[AssetUniqueKey, Asset]
        asset_aliases: dict[AssetAliasUniqueKey, AssetAlias]

    _inlets: list[Any]
    _lookups: _Lookups | None = attrs.field(default=None, init=False, eq=False)

    def build_lookups(self) -> InletEventsAccessors._Lookups:
        """Build the lookups if they are not built yet, and return them."""
        if self._lookups is not None:
            return self._lookups

        assets: dict[AssetUniqueKey, Asset] = {}
        asset_aliases: dict[AssetAliasUniqueKey, AssetAlias] = {}
        for inlet in self._inlets:
            if isinstance(inlet, Asset):
                assets[AssetUniqueKey.from_asset(inlet)] = inlet
            elif isinstance(inlet, AssetAlias):
                asset_aliases[AssetAliasUniqueKey.from_asset_alias(inlet)] = inlet
            elif isinstance(inlet, AssetNameRef):
                asset = OutletEventAccessors._get_asset_from_db(name=inlet.name)
                assets[AssetUniqueKey.from_asset(asset)] = asset
            elif isinstance(inlet, AssetUriRef):
                asset = OutletEventAccessors._get_asset_from_db(uri=inlet.uri)
                assets[AssetUniqueKey.from_asset(asset)] = asset

        self._lookups = self._Lookups(assets, asset_aliases)
        return self._lookups

    @property
    def _assets(self) -> dict[AssetUniqueKey, Asset]:
        return self.build_lookups().assets

    @property
    def _asset_aliases(self) -> dict[AssetAliasUniqueKey, AssetAlias]:
        return self.build_lookups().asset_aliases

    def __iter__(self) -> Iterator[Asset | AssetAlias]:
        return iter(self._inlets)

    def __len__(self) -> int:
        return len(self._inlets)

    def __getitem__(
        self,
        key: int | Asset | AssetAlias | AssetRef,
    ) -> InletEventsAccessor:
        from airflow.sdk.definitions.asset import Asset

        if isinstance(key, int):  # Support index access; it's easier for trivial cases.
            obj = self._inlets[key]
            if not isinstance(obj, (Asset, AssetAlias, AssetRef)):
                raise IndexError(key)
        else:
            obj = key

        if isinstance(obj, Asset):
            asset = self._assets[AssetUniqueKey.from_asset(obj)]
            return InletEventsAccessor(asset_name=asset.name, asset_uri=asset.uri)
        if isinstance(obj, AssetNameRef):
            try:
                asset = next(a for k, a in self._assets.items() if k.name == obj.name)
            except StopIteration:
                raise KeyError(obj) from None
            return InletEventsAccessor(asset_name=asset.name)
        if isinstance(obj, AssetUriRef):
            try:
                asset = next(a for k, a in self._assets.items() if k.uri == obj.uri)
            except StopIteration:
                raise KeyError(obj) from None
            return InletEventsAccessor(asset_uri=asset.uri)
        if isinstance(obj, AssetAlias):
            asset_alias = self._asset_aliases[AssetAliasUniqueKey.from_asset_alias(obj)]
            return InletEventsAccessor(alias_name=asset_alias.name)
        raise TypeError(f"`key` is of unknown type ({type(key).__name__})")


@attrs.define
class TriggeringAssetEventsAccessor(
    _AssetRefResolutionMixin,
    Mapping["Asset | AssetAlias | AssetRef", Sequence["AssetEventDagRunReferenceResult"]],
    _AssetEventAccessorsMixin[Sequence["AssetEventDagRunReferenceResult"]],
):
    """Lazy mapping of triggering asset events."""

    _events: Mapping[BaseAssetUniqueKey, Sequence[AssetEventDagRunReferenceResult]]

    @classmethod
    def build(cls, events: Iterable[AssetEventDagRunReferenceResult]) -> TriggeringAssetEventsAccessor:
        coll: dict[BaseAssetUniqueKey, list[AssetEventDagRunReferenceResult]] = collections.defaultdict(list)
        for event in events:
            coll[AssetUniqueKey(name=event.asset.name, uri=event.asset.uri)].append(event)
            for alias in event.source_aliases:
                coll[AssetAliasUniqueKey(name=alias.name)].append(event)
        return cls(coll)

    def __str__(self) -> str:
        return f"TriggeringAssetEventAccessor(_events={self._events})"

    def __iter__(self) -> Iterator[Asset | AssetAlias]:
        return (
            key.to_asset() if isinstance(key, AssetUniqueKey) else key.to_asset_alias()
            for key in self._events
        )

    def __len__(self) -> int:
        return len(self._events)

    def __getitem__(self, key: Asset | AssetAlias | AssetRef) -> Sequence[AssetEventDagRunReferenceResult]:
        hashable_key: BaseAssetUniqueKey
        if isinstance(key, Asset):
            hashable_key = AssetUniqueKey.from_asset(key)
        elif isinstance(key, AssetRef):
            hashable_key, _ = self._resolve_asset_ref(key)
        elif isinstance(key, AssetAlias):
            hashable_key = AssetAliasUniqueKey.from_asset_alias(key)
        else:
            raise TypeError(f"Key should be either an asset or an asset alias, not {type(key)}")

        return self._events[hashable_key]


@cache  # Prevent multiple API access.
def get_previous_dagrun_success(ti_id: UUID) -> PrevSuccessfulDagRunResponse:
    from airflow.sdk.execution_time import task_runner

    msg = task_runner.SUPERVISOR_COMMS.send(GetPrevSuccessfulDagRun(ti_id=ti_id))

    if TYPE_CHECKING:
        assert isinstance(msg, PrevSuccessfulDagRunResult)
    return PrevSuccessfulDagRunResponse(**msg.model_dump(exclude={"type"}))


@contextlib.contextmanager
def set_current_context(context: Context) -> Generator[Context, None, None]:
    """
    Set the current execution context to the provided context object.

    This method should be called once per Task execution, before calling operator.execute.
    """
    _CURRENT_CONTEXT.append(context)
    try:
        yield context
    finally:
        expected_state = _CURRENT_CONTEXT.pop()
        if expected_state != context:
            log.warning(
                "Current context is not equal to the state at context stack.",
                expected=context,
                got=expected_state,
            )


def build_state_store_stats_tags(ti: RuntimeTaskInstanceProtocol) -> dict[str, str]:
    """
    Build tags for metrics emitted by a task instance's state store accessors.

    These are the task instance's stats tags plus the operator name, attached to
    ``task_state_store.*`` and ``asset_state_store.*`` metrics.

    :meta private:
    """
    return {**ti.stats_tags, "operator": ti.task.task_type}


def create_asset_state_store(ti: RuntimeTaskInstanceProtocol) -> AssetStateStoreAccessors | None:
    """
    Create the asset state store accessors for a task instance's task.

    Return *None* if the task has no asset (or asset reference or alias) in its
    inlets or outlets. This makes no supervisor calls; the accessors are built
    when first used, or by the task runner before the task executes.

    :meta private:
    """
    all_lets = itertools.chain((inlets := ti.task.inlets), (outlets := ti.task.outlets))
    if not any(isinstance(t, (Asset, AssetNameRef, AssetUriRef, AssetAlias)) for t in all_lets):
        return None
    return AssetStateStoreAccessors(inlets, outlets, stats_tags=build_state_store_stats_tags(ti))


@contextlib.contextmanager
def set_indexed_context(context: Context) -> Generator[Context, None, None]:
    """
    Make ``context`` the current context of one iteration of an iterated task, for this block.

    Seen only by the thread or asyncio task that entered the block, so iterations running
    concurrently never see each other's context. Anything else, a thread the iteration starts
    included, sees the task's own context set by :func:`set_current_context`.
    """
    token = _INDEXED_CONTEXT.set((*_INDEXED_CONTEXT.get(), context))
    try:
        yield context
    finally:
        _INDEXED_CONTEXT.reset(token)


def context_update_for_unmapped(context: Context, task: BaseOperator) -> None:
    """
    Update context after task unmapping.

    Since ``get_template_context()`` is called before unmapping, the context
    contains information about the mapped task. We need to do some in-place
    updates to ensure the template context reflects the unmapped task instead.

    This includes the asset accessors, since the operator's ``__init__`` (which
    only runs on unmapping) may add inlets and outlets. Creating them makes no
    supervisor calls; they are built later.

    :meta private:
    """
    from airflow.sdk.definitions.param import process_params

    context["task"] = (ti := context["ti"]).task = task
    context["params"] = process_params(
        context["dag"], task, context["dag_run"].conf, suppress_exception=False
    )

    context.pop("asset_state_store", None)
    context.update(build_asset_context(ti))


def build_asset_context(ti: RuntimeTaskInstanceProtocol) -> Context:
    """
    Return the asset keys of the context for a task instance's task.

    ``inlets`` and ``outlets``, the ``inlet_events`` accessors and, when the task has an asset
    among them, the ``asset_state_store`` accessors. This makes no supervisor calls; the
    accessors are built when first used, or by their ``build_lookups``.

    :meta private:
    """
    task = ti.task
    asset_context: Context = {
        "inlets": task.inlets,
        "outlets": task.outlets,
        "inlet_events": InletEventsAccessors(task.inlets),
    }
    if (asset_state_store := create_asset_state_store(ti)) is not None:
        asset_context["asset_state_store"] = asset_state_store
    return asset_context


def context_to_airflow_vars(context: Mapping[str, Any], in_env_var_format: bool = False) -> dict[str, str]:
    """
    Return values used to externally reconstruct relations between dags, dag_runs, tasks and task_instances.

    Given a context, this function provides a dictionary of values that can be used to
    externally reconstruct relations between dags, dag_runs, tasks and task_instances.
    Default to abc.def.ghi format and can be made to ABC_DEF_GHI format if
    in_env_var_format is set to True.

    :param context: The context for the task_instance of interest.
    :param in_env_var_format: If returned vars should be in ABC_DEF_GHI format.
    :return: task_instance context as dict.
    """
    from datetime import datetime

    from airflow import settings  # noqa: SDK002

    params = {}
    if in_env_var_format:
        name_format = "env_var_format"
    else:
        name_format = "default"

    task = context.get("task")
    task_instance = context.get("task_instance")
    dag_run = context.get("dag_run")

    ops = [
        (task, "email", "AIRFLOW_CONTEXT_DAG_EMAIL"),
        (task, "owner", "AIRFLOW_CONTEXT_DAG_OWNER"),
        (task_instance, "dag_id", "AIRFLOW_CONTEXT_DAG_ID"),
        (task_instance, "task_id", "AIRFLOW_CONTEXT_TASK_ID"),
        (dag_run, "logical_date", "AIRFLOW_CONTEXT_LOGICAL_DATE"),
        (task_instance, "try_number", "AIRFLOW_CONTEXT_TRY_NUMBER"),
        (dag_run, "run_id", "AIRFLOW_CONTEXT_DAG_RUN_ID"),
        (dag_run, "team_name", "AIRFLOW_CONTEXT_TEAM_NAME"),
    ]

    context_params = settings.get_airflow_context_vars(context)
    for key_raw, value in context_params.items():
        if not isinstance(key_raw, str):
            raise TypeError(f"key <{key_raw}> must be string")
        if not isinstance(value, str):
            raise TypeError(f"value of key <{key_raw}> must be string, not {type(value)}")

        if in_env_var_format and not key_raw.startswith(ENV_VAR_FORMAT_PREFIX):
            key = ENV_VAR_FORMAT_PREFIX + key_raw.upper()
        elif not key_raw.startswith(DEFAULT_FORMAT_PREFIX):
            key = DEFAULT_FORMAT_PREFIX + key_raw
        else:
            key = key_raw
        params[key] = value

    for subject, attr, mapping_key in ops:
        _attr = getattr(subject, attr, None)
        if subject and _attr:
            mapping_value = AIRFLOW_VAR_NAME_FORMAT_MAPPING[mapping_key][name_format]
            if isinstance(_attr, str):
                params[mapping_value] = _attr
            elif isinstance(_attr, datetime):
                params[mapping_value] = _attr.isoformat()
            elif isinstance(_attr, list):
                # os env variable value needs to be string
                params[mapping_value] = ",".join(_attr)
            else:
                params[mapping_value] = str(_attr)

    return params


def context_get_outlet_events(context: Context) -> OutletEventAccessorsProtocol:
    try:
        outlet_events = context["outlet_events"]
    except KeyError:
        outlet_events = context["outlet_events"] = OutletEventAccessors()
    return outlet_events


def build_dag_run_context(
    dag_run: DagRunProtocol, dag: DAG | None = None, *, multi_team: bool = False
) -> Context:
    """Build the template context keys that come from the Dag run and, if given, the Dag."""
    from airflow.sdk.plugins_manager import integrate_macros_plugins

    integrate_macros_plugins()

    context: Context = {
        "dag_run": dag_run,
        "run_id": dag_run.run_id,
        "partition_key": dag_run.partition_key,
        "partition_date": coerce_datetime(dag_run.partition_date),
        "triggering_asset_events": TriggeringAssetEventsAccessor.build(
            AssetEventDagRunReferenceResult.from_asset_event_dag_run_reference(event)
            for event in dag_run.consumed_asset_events
        ),
        "macros": MacrosAccessor(team_name=getattr(dag_run, "team_name", None), multi_team=multi_team),
        "var": {
            "json": VariableAccessor(deserialize_json=True),
            "value": VariableAccessor(deserialize_json=False),
        },
        "conn": ConnectionAccessor(),
    }

    if logical_date := coerce_datetime(dag_run.logical_date):
        ds = logical_date.strftime("%Y-%m-%d")
        ts = logical_date.isoformat()
        # logical_date and data_interval either coexist or be None together
        context.update(
            {
                "logical_date": logical_date,
                "ds": ds,
                "ds_nodash": ds.replace("-", ""),
                "ts": ts,
                "ts_nodash": logical_date.strftime("%Y%m%dT%H%M%S"),
                "ts_nodash_with_tz": ts.replace("-", "").replace(":", ""),
                "data_interval_end": coerce_datetime(dag_run.data_interval_end),
                "data_interval_start": coerce_datetime(dag_run.data_interval_start),
            }
        )

    if dag is not None:
        context["dag"] = dag
        context["params"] = _dag_run_params(dag, dag_run.conf)

    return context


def _dag_run_params(dag: DAG, run_conf: dict[str, Any] | None) -> dict[str, Any]:
    """Return the Dag's params with the run's conf applied; unvalidated, with a warning, if they fail."""
    if not conf.getboolean("core", "dag_run_conf_overrides_params"):
        run_conf = None
    # Copied into new Params: a serialized Dag's params dict gives its values without their schemas.
    params = ParamsDict({k: Param(p.value, schema=p.schema) for k, p in dag.params.items()})
    try:
        params.update(run_conf or {})
        return params.validate()
    except ParamValidationError as e:
        # Only callbacks pass the Dag here, and the alert matters more than the params' types.
        log.warning(
            "The Dag's params don't validate for this run, so the callback gets them unvalidated",
            error=str(e),
        )
        defaults = {k: None if p.value is NOTSET else p.value for k, p in dag.params.items()}
        return {**defaults, **(run_conf or {})}


def build_deadline_callback_context(
    dag_run: DagRunProtocol,
    dag: DAG | None = None,
    *,
    deadline_id: str | None,
    deadline_time: str | datetime | None,
    multi_team: bool = False,
) -> Context:
    """Build the context of a deadline callback: a task's context without the task keys."""
    context = build_dag_run_context(dag_run, dag, multi_team=multi_team)
    context["callback"] = CallbackMeta(source=CallbackSource.DEADLINE)
    if deadline_id and deadline_time:
        if isinstance(deadline_time, str):
            deadline_time = datetime.fromisoformat(deadline_time)
        context["deadline"] = DeadlineContext(id=deadline_id, deadline_time=coerce_datetime(deadline_time))
    return context


def convert_stored_callback_context(context: Any) -> Any:
    """Turn the ``deadline`` dict of a context stored before the upgrade into a ``DeadlineContext``."""
    if not isinstance(context, dict) or not isinstance(deadline := context.get("deadline"), dict):
        return context
    # Anything but the dict those versions stored is passed as it is.
    if deadline.keys() != {"id", "deadline_time"}:
        return context
    return {**context, "deadline": DeadlineContext(**deadline)}


class _CallbackKwargsTemplater(Templater):
    template_fields = ()
    template_ext = ()

    def __init__(self, render_template_as_native_obj: bool):
        # Read by Templater._should_render_native(), as on an operator.
        self.render_template_as_native_obj = render_template_as_native_obj


def render_callback_kwargs(kwargs: dict[str, Any], context: Context) -> dict[str, Any]:
    """Render callback kwargs like ``PythonOperator`` ``op_kwargs``; a failing value is passed unrendered."""
    dag = context.get("dag")
    templater = _CallbackKwargsTemplater(bool(getattr(dag, "render_template_as_native_obj", False)))
    jinja_env = templater.get_template_env(dag=dag)

    rendered = dict(kwargs)
    for key, value in kwargs.items():
        if key == "context":
            continue
        try:
            rendered[key] = templater.render_template(value, context, jinja_env)
        except Exception as e:
            log.warning(
                "Could not render the template in callback kwarg, passing it unrendered",
                kwarg=key,
                error=f"{type(e).__name__}: {e}",
            )
    return rendered
