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

import datetime
import functools
import json
import operator
import sys
import types
import typing
from typing import TYPE_CHECKING, Any, TypeVar, cast, get_args, get_origin
from urllib.parse import quote

import httpx
from pydantic import BaseModel, RootModel, ValidationError, create_model
from pydantic.fields import FieldInfo

from airflowctl.api.datamodels.auth_generated import LoginBody, LoginResponse
from airflowctl.api.datamodels.device_authorization import DEVICE_CODE_GRANT_TYPE, DeviceAuthorization
from airflowctl.api.datamodels.generated import (
    AssetAliasCollectionResponse,
    AssetAliasResponse,
    AssetCollectionResponse,
    AssetEventResponse,
    AssetResponse,
    AssetStateStoreBody,
    AssetStateStoreCollectionResponse,
    AssetStateStoreResponse,
    BackfillCollectionResponse,
    BackfillPostBody,
    BackfillResponse,
    BulkBodyConnectionBody,
    BulkBodyPoolBody,
    BulkBodyVariableBody,
    BulkResponse,
    ClearTaskInstancesBody,
    CliLoginMetadataResponse,
    Config,
    ConnectionBody,
    ConnectionCollectionResponse,
    ConnectionResponse,
    ConnectionTestBody,
    ConnectionTestResponse,
    CreateAssetEventsBody,
    DAGCollectionResponse,
    DAGDetailsResponse,
    DAGPatchBody,
    DAGResponse,
    DAGRunCollectionResponse,
    DAGRunResponse,
    DagStatsCollectionResponse,
    DAGTagCollectionResponse,
    DAGVersionCollectionResponse,
    DagVersionResponse,
    DAGWarningCollectionResponse,
    DryRunBackfillCollectionResponse,
    ImportErrorCollectionResponse,
    ImportErrorResponse,
    JobCollectionResponse,
    PluginCollectionResponse,
    PluginImportErrorCollectionResponse,
    PoolBody,
    PoolCollectionResponse,
    PoolPatchBody,
    PoolResponse,
    ProviderCollectionResponse,
    ProviderDetailsResponse,
    QueuedEventCollectionResponse,
    QueuedEventResponse,
    TaskCollectionResponse,
    TaskDependencyCollectionResponse,
    TaskInstanceCollectionResponse,
    TaskInstanceResponse,
    TaskInstancesLogResponse,
    TaskResponse,
    TaskStateStoreBody,
    TaskStateStoreCollectionResponse,
    TaskStateStorePatchBody,
    TaskStateStoreResponse,
    TriggerDAGRunPostBody,
    VariableBody,
    VariableCollectionResponse,
    VariableResponse,
    VersionInfo,
    XComCollectionResponse,
    XComCreateBody,
    XComResponseNative,
    XComUpdateBody,
)
from airflowctl.exceptions import AirflowCtlConnectionException, AirflowCtlException

if TYPE_CHECKING:
    from airflowctl.api.client import Client


T = TypeVar("T", bound=BaseModel)


def _quote_path_param(value: Any) -> str:
    """
    Encode a value for one URL path segment, like the UI does with ``encodeURIComponent``.

    ``.`` and ``..`` are encoded too, because httpx removes them from the path as dot-segments.
    """
    quoted = quote(str(value), safe="")
    return quoted.replace(".", "%2E") if quoted in (".", "..") else quoted


def _serialize_query_param(value: Any) -> Any:
    # datetime.datetime subclasses datetime.date, so this covers both.
    if isinstance(value, datetime.date):
        return value.isoformat()
    return value


def _build_query_params(**values: Any) -> dict[str, Any]:
    return {name: _serialize_query_param(value) for name, value in values.items() if value is not None}


def _has_json_body(response: httpx.Response) -> bool:
    """Check whether a response declares a JSON body."""
    # Kept in sync with airflow.sdk.api.client._has_json_body.
    # Media types are case-insensitive and may carry parameters (RFC 9110).
    media_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
    return media_type == "application/json" or media_type.endswith("+json")


def _parse_json_or_str(value: str) -> Any:
    try:
        return json.loads(value)
    except (ValueError, TypeError):
        return value


def _cap_timeout(default: float | None, cap: float) -> float:
    return cap if default is None else min(default, cap)


# Generic Server Response Error
class ServerResponseError(httpx.HTTPStatusError):
    """Server response error (Generic)."""

    @classmethod
    def from_response(cls, response: httpx.Response) -> ServerResponseError | None:
        if response.status_code < 400:
            return None

        if not _has_json_body(response):
            return None

        # httpx runs response event hooks before it reads the body, so the body has to be
        # pulled in explicitly here or ``.json()`` raises ``httpx.ResponseNotRead``.
        response.read()

        try:
            detail = response.json()
        except ValueError:
            # A JSON content-type does not guarantee a JSON body; leave it to raise_for_status().
            return None

        error_kind = "Client" if response.status_code < 500 else "Server"
        return cls(
            message=f"{error_kind} error message: {detail}",
            request=response.request,
            response=response,
        )


def _check_flag_and_exit_if_server_response_error(func):
    """Return decorator to check for ServerResponseError and exit if the server is not running."""

    def _exit_if_server_response_error(response: Any | ServerResponseError):
        if isinstance(response, ServerResponseError):
            raise response
        return response

    def wrapped(self, *args, **kwargs):
        try:
            if self.exit_in_error:
                return _exit_if_server_response_error(response=func(self, *args, **kwargs))
            return func(self, *args, **kwargs)
        except httpx.ConnectError as e:
            if "Connection refused" in str(e):
                raise AirflowCtlConnectionException("Connection refused. Is the API server running?")
            raise AirflowCtlConnectionException(f"Connection error: {e}")
        except httpx.ConnectTimeout:
            raise AirflowCtlConnectionException("Connection timed out. Is the API server running?")

    return wrapped


# Cache of tolerant twins, keyed by the strict model they were built from.
_TOLERANT_MODELS: dict[type[BaseModel], type[BaseModel]] = {}


def _is_polymorphic_union(annotation: Any) -> bool:
    """
    Return whether ``annotation`` is a union with two or more non-``None`` members.

    E.g. ``AssetExpressionAsset | AssetExpressionAlias``. ``X | None`` (one real member) is a
    plain optional and must still be rewritten. A union of two or more models is different:
    pydantic's smart-union picks whichever member the payload merely *fits*, and every field
    of a tolerant twin fits trivially (they are all optional). Put a twin in such a union and
    a payload shaped for member B can silently validate as an empty member A instead of
    raising -- the wrong-shape response is swallowed rather than surfaced. The cost of
    leaving such a union strict is that a field missing anywhere beneath it is not
    tolerated: it surfaces as a validation error rather than degrading to ``None``.
    """
    if get_origin(annotation) not in (typing.Union, types.UnionType):
        return False
    return len([arg for arg in get_args(annotation) if arg is not type(None)]) >= 2


def _tolerate_missing(annotation: Any) -> Any:
    """Rewrite ``annotation``, swapping any nested response model for its tolerant twin."""
    if _is_polymorphic_union(annotation):
        return annotation
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return _tolerant_model(annotation)
    origin = get_origin(annotation)
    if origin is None:
        return annotation
    args = get_args(annotation)
    rewritten = [_tolerate_missing(arg) for arg in args]
    if all(new_arg is old_arg for new_arg, old_arg in zip(rewritten, args)):
        return annotation
    if origin in (typing.Union, types.UnionType):
        return functools.reduce(operator.or_, rewritten)
    return origin[tuple(rewritten)]


def _tolerant_model(model: type[BaseModel]) -> type[BaseModel]:
    """
    Build (or fetch the cached) tolerant twin of ``model``.

    The twin is a ``pydantic.create_model`` subclass of ``model`` with every required field
    -- including ones nested inside it, recursively -- widened to ``X | None`` defaulting to
    ``None``. A field an older server omits is then left honestly unset instead of being
    synthesized to a type default that would be indistinguishable from a real value. Because
    the twin subclasses the original model, ``isinstance(twin_instance, model)`` still holds.

    A ``RootModel`` wraps a single scalar rather than named fields, so "a field is missing"
    has no meaning for it; it is returned unchanged. Polymorphic unions (see
    ``_is_polymorphic_union``) are never rewritten. The generated datamodels contain mutually
    self-referential schemas (``AssetExpressionAll`` <-> ``AssetExpressionAny``), but every
    path back to a model already being built currently runs through such a union, so the
    recursion terminates; the smoke test over all generated models guards this.
    """
    if model in _TOLERANT_MODELS:
        return _TOLERANT_MODELS[model]
    if issubclass(model, RootModel):
        return model
    overrides: dict[str, Any] = {}
    for field_name, field in model.model_fields.items():
        annotation = _tolerate_missing(field.annotation)
        if field.is_required():
            overrides[field_name] = (annotation | None, FieldInfo.merge_field_infos(field, default=None))
        elif annotation is not field.annotation:
            overrides[field_name] = (annotation, field)
    twin = create_model(f"Partial{model.__name__}", __base__=model, **overrides) if overrides else model
    _TOLERANT_MODELS[model] = twin
    return twin


def validate_response(content: bytes, data_model: type[T]) -> T:
    """
    Validate a server response, tolerating fields an older server does not send.

    The datamodels are generated from the newest Airflow API spec, so a server on an
    older Airflow line can legitimately omit fields the models declare as required. Any
    such field is left ``None`` -- never synthesized to a type default (``False``, ``0``,
    ``""``, ...), which would be indistinguishable from a real value the server actually
    sent. Any other validation error means the response genuinely disagrees with the
    model, which is a defect on one side or the other and must surface instead of being
    papered over.
    """
    try:
        return data_model.model_validate_json(content)
    except ValidationError as validation_error:
        errors = validation_error.errors()
        if any(error["type"] != "missing" for error in errors):
            raise
        tolerant = cast("T", _tolerant_model(data_model).model_validate_json(content))
        # stderr, not the logger: structlog is unconfigured here and would write to stdout,
        # corrupting ``--output json``.
        fields = [".".join(str(part) for part in error["loc"]) for error in errors]
        sys.stderr.write(
            f"Warning: {data_model.__name__} response omitted fields {fields}; leaving them unset (None). "
            "The server is likely on an older Airflow line than these datamodels.\n"
        )
        return tolerant


class BaseOperations:
    """
    Base class for operations.

    This class is used to decorate all callable methods with a check for ServerResponseError.
    Set exit_in_error false to not exit.
    """

    __slots__ = ("client", "response", "exit_in_error")

    def __init__(self, client: Client, response=None, exit_in_error: bool = True):
        self.client = client
        self.response = response
        self.exit_in_error = exit_in_error

    def __init_subclass__(cls, **kwargs):
        """Decorate all callable methods with a check for ServerResponseError and exit if the server is not running."""
        super().__init_subclass__(**kwargs)
        for attr, value in cls.__dict__.items():
            if callable(value):
                setattr(cls, attr, _check_flag_and_exit_if_server_response_error(value))

    def execute_list(self, *, path, data_model, offset=0, limit=50, params=None):
        if limit <= 0:
            raise ValueError(f"limit must be a positive integer, got {limit}")

        shared_params = {"limit": limit, **(params or {})}

        self.response = self.client.get(path, params={**shared_params, "offset": offset})
        first_pass = validate_response(self.response.content, data_model)
        total_entries = first_pass.total_entries
        # An older server that omits total_entries leaves it None; treat that as "no more
        # pages" rather than raising on the comparison below.
        if total_entries is None:
            return first_pass
        found_key = None
        for key, value in first_pass.model_dump().items():
            if key != "total_entries" and isinstance(value, list):
                found_key = key
                break
        if found_key is None:
            return first_pass
        entry_list = getattr(first_pass, found_key)
        # The server may cap ``limit`` (``api.maximum_page_limit``), so advance by the number of
        # entries received rather than by the requested limit, or the capped-off entries are skipped.
        page_size = len(entry_list)
        offset = offset + page_size
        while page_size and offset < total_entries:
            self.response = self.client.get(path, params={**shared_params, "offset": offset})
            page_entries = getattr(validate_response(self.response.content, data_model), found_key)
            entry_list.extend(page_entries)
            page_size = len(page_entries)
            offset = offset + page_size
        return data_model(**{found_key: entry_list, "total_entries": total_entries})


# Login operations
class LoginOperations:
    """Login operations."""

    def __init__(self, client: Client):
        self.client = client

    def login_with_username_and_password(self, login: LoginBody) -> LoginResponse | ServerResponseError:
        """Login to the API server."""
        return LoginResponse.model_validate_json(
            self.client.post("/token/cli", json=login.model_dump(mode="json")).content
        )

    def get_cli_login_metadata(self, api_url: str) -> CliLoginMetadataResponse:
        """Return the login methods the API server offers, or none for servers without CLI login discovery."""
        try:
            response = self.client.get(
                f"{api_url.rstrip('/')}/api/v2/auth/cli/metadata",
                extensions={"airflowctl_suppress_error_log": True},
            )
        except httpx.HTTPStatusError as e:
            if e.response.status_code != 404:
                raise
            return CliLoginMetadataResponse(
                grant_types_supported=[],
                code_challenge_methods_supported=[],
                authorization_endpoint=None,
                device_authorization_endpoint=None,
                token_endpoint=None,
            )
        return CliLoginMetadataResponse.model_validate_json(response.content)

    def login_with_authorization_code(
        self, token_url: str, code: str, code_verifier: str, redirect_uri: str
    ) -> LoginResponse:
        """Redeem an authorization code from the browser login for a CLI token."""
        response = self.client.post(
            token_url,
            json={
                "grant_type": "authorization_code",
                "code": code,
                "code_verifier": code_verifier,
                "redirect_uri": redirect_uri,
            },
        )
        return LoginResponse.model_validate_json(response.content)

    def start_device_authorization(self, device_authorization_url: str) -> DeviceAuthorization:
        """Start a device code login and return the code the user must approve."""
        return DeviceAuthorization.model_validate_json(self.client.post(device_authorization_url).content)

    def login_with_device_code(self, token_url: str, device_code: str, *, timeout: float) -> LoginResponse:
        """
        Redeem an approved device code for a CLI token.

        The request is not retried, and each of its phases (connect, write, read) waits at most
        ``timeout`` seconds.
        """
        default = self.client.timeout
        response = self.client.post(
            token_url,
            json={"grant_type": DEVICE_CODE_GRANT_TYPE, "device_code": device_code},
            timeout=httpx.Timeout(
                connect=_cap_timeout(default.connect, timeout),
                read=_cap_timeout(default.read, timeout),
                write=_cap_timeout(default.write, timeout),
                pool=_cap_timeout(default.pool, timeout),
            ),
            # Polling gets a 400 until the user approves the login.
            extensions={"airflowctl_suppress_error_log": True, "airflowctl_no_retry": True},
        )
        return LoginResponse.model_validate_json(response.content)


# Operations
class AssetsOperations(BaseOperations):
    """Assets operations."""

    def get(self, asset_id: str) -> AssetResponse | ServerResponseError:
        """Get an asset from the API server."""
        self.response = self.client.get(f"assets/{_quote_path_param(asset_id)}")
        return validate_response(self.response.content, AssetResponse)

    def get_alias(self, asset_alias_id: str) -> AssetAliasResponse | ServerResponseError:
        """Get an asset alias by its ID from the API server."""
        self.response = self.client.get(f"assets/aliases/{_quote_path_param(asset_alias_id)}")
        return validate_response(self.response.content, AssetAliasResponse)

    def list(self) -> AssetCollectionResponse | ServerResponseError:
        """List all assets from the API server."""
        return super().execute_list(path="assets", data_model=AssetCollectionResponse)

    def list_aliases(self) -> AssetAliasCollectionResponse | ServerResponseError:
        """List all assets aliases from the API server."""
        return super().execute_list(path="/assets/aliases", data_model=AssetAliasCollectionResponse)

    def create_event(
        self, asset_event_body: CreateAssetEventsBody
    ) -> AssetEventResponse | ServerResponseError:
        """Create an asset event."""
        # Ensure extra is initialised before sent to API
        if asset_event_body.extra is None:
            asset_event_body.extra = {}
        self.response = self.client.post(
            "assets/events", json=asset_event_body.model_dump(mode="json", exclude_none=True)
        )
        return validate_response(self.response.content, AssetEventResponse)

    def materialize(self, asset_id: str) -> DAGRunResponse | ServerResponseError:
        """Materialize an asset."""
        self.response = self.client.post(f"assets/{_quote_path_param(asset_id)}/materialize", json={})
        return validate_response(self.response.content, DAGRunResponse)

    def get_queued_events(self, asset_id: str) -> QueuedEventCollectionResponse | ServerResponseError:
        """Get queued events for an asset."""
        self.response = self.client.get(f"assets/{_quote_path_param(asset_id)}/queuedEvents")
        return validate_response(self.response.content, QueuedEventCollectionResponse)

    def get_dag_queued_events(
        self, dag_id: str, before: str
    ) -> QueuedEventCollectionResponse | ServerResponseError:
        """Get queued events for a dag."""
        self.response = self.client.get(
            f"dags/{_quote_path_param(dag_id)}/assets/queuedEvents", params={"before": before}
        )
        return validate_response(self.response.content, QueuedEventCollectionResponse)

    def get_dag_queued_event(self, dag_id: str, asset_id: str) -> QueuedEventResponse | ServerResponseError:
        """Get a queued event for a dag."""
        self.response = self.client.get(
            f"dags/{_quote_path_param(dag_id)}/assets/{_quote_path_param(asset_id)}/queuedEvents"
        )
        return validate_response(self.response.content, QueuedEventResponse)

    def delete_queued_events(self, asset_id: str) -> str | ServerResponseError:
        """Delete a queued event for an asset."""
        self.client.delete(f"assets/{_quote_path_param(asset_id)}/queuedEvents")
        return asset_id

    def delete_dag_queued_events(self, dag_id: str, before: str) -> str | ServerResponseError:
        """Delete a queued event for a Dag."""
        self.client.delete(f"dags/{_quote_path_param(dag_id)}/assets/queuedEvents", params={"before": before})
        return dag_id

    def delete_queued_event(self, dag_id: str, asset_id: str) -> str | ServerResponseError:
        """Delete a queued event for a Dag."""
        self.client.delete(
            f"dags/{_quote_path_param(dag_id)}/assets/{_quote_path_param(asset_id)}/queuedEvents"
        )
        return asset_id

    def list_state_store(self, asset_id: str) -> AssetStateStoreCollectionResponse | ServerResponseError:
        """List all state store entries for an asset."""
        return super().execute_list(
            path=f"assets/{_quote_path_param(asset_id)}/state-store",
            data_model=AssetStateStoreCollectionResponse,
        )

    def get_state_store(self, asset_id: str, key: str) -> AssetStateStoreResponse | ServerResponseError:
        """Get a single asset state store entry."""
        self.response = self.client.get(
            f"assets/{_quote_path_param(asset_id)}/state-store/{_quote_path_param(key)}"
        )
        return validate_response(self.response.content, AssetStateStoreResponse)

    def set_state_store(self, asset_id: str, key: str, value: str) -> str | ServerResponseError:
        """Set an asset state store value. Creates or overwrites the key."""
        parsed_value = _parse_json_or_str(value)
        self.client.put(
            f"assets/{_quote_path_param(asset_id)}/state-store/{_quote_path_param(key)}",
            json=AssetStateStoreBody(value=parsed_value).model_dump(mode="json"),
        )
        return key

    def delete_state_store(self, asset_id: str, key: str) -> str | ServerResponseError:
        """Delete a single asset state store key."""
        self.client.delete(f"assets/{_quote_path_param(asset_id)}/state-store/{_quote_path_param(key)}")
        return key

    def clear_state_store(self, asset_id: str) -> str | ServerResponseError:
        """Delete all state store keys for an asset."""
        self.client.delete(f"assets/{_quote_path_param(asset_id)}/state-store")
        return asset_id


class BackfillOperations(BaseOperations):
    """Backfill operations."""

    def create(self, backfill: BackfillPostBody) -> BackfillResponse | ServerResponseError:
        """Create a backfill."""
        self.response = self.client.post(
            "backfills", json=backfill.model_dump(mode="json", exclude_none=True, exclude_defaults=True)
        )
        return validate_response(self.response.content, BackfillResponse)

    def create_dry_run(
        self, backfill: BackfillPostBody
    ) -> DryRunBackfillCollectionResponse | ServerResponseError:
        """Create a dry run backfill."""
        self.response = self.client.post(
            "backfills/dry_run",
            json=backfill.model_dump(mode="json", exclude_none=True, exclude_defaults=True),
        )
        return validate_response(self.response.content, DryRunBackfillCollectionResponse)

    def get(self, backfill_id: str) -> BackfillResponse | ServerResponseError:
        """Get a backfill."""
        self.response = self.client.get(f"backfills/{_quote_path_param(backfill_id)}")
        return validate_response(self.response.content, BackfillResponse)

    def list(self, dag_id: str) -> BackfillCollectionResponse | ServerResponseError:
        """List all backfills."""
        params = {"dag_id": dag_id}
        return super().execute_list(path="backfills", data_model=BackfillCollectionResponse, params=params)

    def pause(self, backfill_id: str) -> BackfillResponse | ServerResponseError:
        """Pause a backfill."""
        self.response = self.client.put(f"backfills/{_quote_path_param(backfill_id)}/pause")
        return validate_response(self.response.content, BackfillResponse)

    def unpause(self, backfill_id: str) -> BackfillResponse | ServerResponseError:
        """Unpause a backfill."""
        self.response = self.client.put(f"backfills/{_quote_path_param(backfill_id)}/unpause")
        return validate_response(self.response.content, BackfillResponse)

    def cancel(self, backfill_id: str) -> BackfillResponse | ServerResponseError:
        """Cancel a backfill."""
        self.response = self.client.put(f"backfills/{_quote_path_param(backfill_id)}/cancel")
        return validate_response(self.response.content, BackfillResponse)


class ConfigOperations(BaseOperations):
    """Config operations."""

    def get(self, section: str, option: str) -> Config | ServerResponseError:
        """Get a config from the API server."""
        self.response = self.client.get(
            f"/config/section/{_quote_path_param(section)}/option/{_quote_path_param(option)}"
        )
        return validate_response(self.response.content, Config)

    def list(self) -> Config | ServerResponseError:
        """List all configs from the API server."""
        self.response = self.client.get("/config")
        return validate_response(self.response.content, Config)


class ConnectionsOperations(BaseOperations):
    """Connection operations."""

    def get(self, conn_id: str) -> ConnectionResponse | ServerResponseError:
        """Get a connection from the API server."""
        self.response = self.client.get(f"connections/{_quote_path_param(conn_id)}")
        return validate_response(self.response.content, ConnectionResponse)

    def list(self) -> ConnectionCollectionResponse | ServerResponseError:
        """List all connections from the API server."""
        return super().execute_list(path="connections", data_model=ConnectionCollectionResponse)

    def create(
        self,
        connection: ConnectionBody,
    ) -> ConnectionResponse | ServerResponseError:
        """Create a connection."""
        self.response = self.client.post(
            "connections", json=connection.model_dump(mode="json", by_alias=True, exclude_none=True)
        )
        return validate_response(self.response.content, ConnectionResponse)

    def bulk(self, connections: BulkBodyConnectionBody) -> BulkResponse | ServerResponseError:
        """CRUD multiple connections."""
        self.response = self.client.patch(
            "connections", json=connections.model_dump(mode="json", by_alias=True)
        )
        return validate_response(self.response.content, BulkResponse)

    def create_defaults(self) -> None | ServerResponseError:
        """Create default connections."""
        self.response = self.client.post("connections/defaults")
        return None

    def delete(self, conn_id: str) -> str | ServerResponseError:
        """Delete a connection."""
        self.client.delete(f"connections/{_quote_path_param(conn_id)}")
        return conn_id

    def update(
        self,
        connection: ConnectionBody,
    ) -> ConnectionResponse | ServerResponseError:
        """Update a connection."""
        self.response = self.client.patch(
            f"connections/{_quote_path_param(connection.connection_id)}",
            json=connection.model_dump(mode="json", by_alias=True, exclude_none=True),
        )
        return validate_response(self.response.content, ConnectionResponse)

    def test(
        self,
        connection: ConnectionTestBody,
    ) -> ConnectionTestResponse | ServerResponseError:
        """
        Test a connection.

        With only ``connection_id`` (and maybe ``team_name``) set, the server tests the stored
        connection. Otherwise it tests exactly this connection, so the fields left unset are sent as null.
        """
        body = connection.model_dump(mode="json", by_alias=True, exclude_none=True)
        if "conn_type" in body and body.keys() <= {"connection_id", "team_name", "conn_type"}:
            raise AirflowCtlException(
                "Send only connection_id to test the stored connection, or the full connection to test."
            )
        if not body.keys() <= {"connection_id", "team_name"}:
            body = connection.model_dump(mode="json", by_alias=True)
        self.response = self.client.post("connections/test", json=body)
        return validate_response(self.response.content, ConnectionTestResponse)


class DagsOperations(BaseOperations):
    """Dags operations."""

    def get(self, dag_id: str) -> DAGResponse | ServerResponseError:
        """Get a Dag."""
        self.response = self.client.get(f"dags/{_quote_path_param(dag_id)}")
        return validate_response(self.response.content, DAGResponse)

    def get_details(self, dag_id: str) -> DAGDetailsResponse | ServerResponseError:
        """Get a Dag details."""
        self.response = self.client.get(f"dags/{_quote_path_param(dag_id)}/details")
        return validate_response(self.response.content, DAGDetailsResponse)

    def get_tags(self) -> DAGTagCollectionResponse | ServerResponseError:
        """Get all Dag tags."""
        return super().execute_list(path="dagTags", data_model=DAGTagCollectionResponse)

    def list(self) -> DAGCollectionResponse | ServerResponseError:
        """List DAGs."""
        return super().execute_list(path="dags", data_model=DAGCollectionResponse)

    def update(self, dag_id: str, dag_body: DAGPatchBody) -> DAGResponse | ServerResponseError:
        self.response = self.client.patch(
            f"dags/{_quote_path_param(dag_id)}", json=dag_body.model_dump(mode="json", exclude_none=True)
        )
        return validate_response(self.response.content, DAGResponse)

    def delete(self, dag_id: str) -> str | ServerResponseError:
        self.client.delete(f"dags/{_quote_path_param(dag_id)}")
        return dag_id

    def get_import_error(self, import_error_id: str) -> ImportErrorResponse | ServerResponseError:
        self.response = self.client.get(f"importErrors/{_quote_path_param(import_error_id)}")
        return validate_response(self.response.content, ImportErrorResponse)

    def list_import_errors(self) -> ImportErrorCollectionResponse | ServerResponseError:
        return super().execute_list(path="importErrors", data_model=ImportErrorCollectionResponse)

    def get_stats(self, dag_ids: list) -> DagStatsCollectionResponse | ServerResponseError:  # type: ignore
        self.response = self.client.get("dagStats", params={"dag_ids": dag_ids})
        return validate_response(self.response.content, DagStatsCollectionResponse)

    def get_version(self, dag_id: str, version_number: int) -> DagVersionResponse | ServerResponseError:
        self.response = self.client.get(
            f"dags/{_quote_path_param(dag_id)}/dagVersions/{_quote_path_param(version_number)}"
        )
        return validate_response(self.response.content, DagVersionResponse)

    def list_version(self, dag_id: str) -> DAGVersionCollectionResponse | ServerResponseError:
        return super().execute_list(
            path=f"dags/{_quote_path_param(dag_id)}/dagVersions", data_model=DAGVersionCollectionResponse
        )

    def list_warning(self) -> DAGWarningCollectionResponse | ServerResponseError:
        return super().execute_list(path="dagWarnings", data_model=DAGWarningCollectionResponse)

    def trigger(
        self, dag_id: str, trigger_dag_run: TriggerDAGRunPostBody
    ) -> DAGRunResponse | ServerResponseError:
        """Create a Dag run."""
        if trigger_dag_run.conf is None:
            trigger_dag_run.conf = {}
        self.response = self.client.post(
            f"dags/{_quote_path_param(dag_id)}/dagRuns",
            json=trigger_dag_run.model_dump(mode="json", exclude_defaults=True),
        )
        return validate_response(self.response.content, DAGRunResponse)


class DagRunOperations(BaseOperations):
    """Dag run operations."""

    def get(
        self, dag_id: str, dag_run_id: str, *, suppress_error_log: bool = False
    ) -> DAGRunResponse | ServerResponseError:
        """Get a Dag run."""
        self.response = self.client.get(
            f"/dags/{_quote_path_param(dag_id)}/dagRuns/{_quote_path_param(dag_run_id)}",
            extensions={"airflowctl_suppress_error_log": suppress_error_log},
        )
        return validate_response(self.response.content, DAGRunResponse)

    def list(
        self,
        state: str | None = None,
        limit: int = 100,
        offset: int | None = None,
        start_date: datetime.datetime | None = None,
        end_date: datetime.datetime | None = None,
        dag_id: str | None = None,
        logical_date_gte: datetime.datetime | None = None,
        logical_date_lte: datetime.datetime | None = None,
        partition_date_gte: datetime.date | None = None,
        partition_date_lte: datetime.date | None = None,
        order_by: str | None = None,
        partition_key_pattern: str | None = None,
        *,
        suppress_error_log: bool = False,
    ) -> DAGRunCollectionResponse | ServerResponseError:
        """
        List Dag runs (at most `limit` results).

        Args:
            state: Filter Dag runs by state (optional; no filter applied when omitted)
            start_date: Return only Dag runs that started at or after this time (optional)
            end_date: Return only Dag runs that ended at or before this time (optional)
            limit: Limit the number of results returned
            offset: Offset to start returning results from
            dag_id: The Dag ID to filter by. If None, retrieves Dag runs for all Dags (using "~").
            logical_date_gte: Filter Dag runs with a logical date greater than or equal to this value.
            logical_date_lte: Filter Dag runs with a logical date less than or equal to this value.
            partition_date_gte: Inclusive lower bound of the partition_date window, as a local
                calendar day in the Dag's timetable timezone.
            partition_date_lte: Inclusive upper bound of the partition_date window, as a local
                calendar day in the Dag's timetable timezone.
            order_by: Order the results by the specified field.
            partition_key_pattern: Filter Dag runs by partition key pattern.
            suppress_error_log: Skip client-side error logging, for callers handling the error themselves.
        """
        # Use "~" for all Dags if dag_id is not specified
        if not dag_id:
            dag_id = "~"

        params = _build_query_params(
            limit=limit,
            offset=offset,
            state=str(state) if state is not None else None,
            start_date_gte=start_date,
            end_date_lte=end_date,
            logical_date_gte=logical_date_gte,
            logical_date_lte=logical_date_lte,
            partition_date_gte=partition_date_gte,
            partition_date_lte=partition_date_lte,
            order_by=order_by,
            partition_key_pattern=partition_key_pattern,
        )

        self.response = self.client.get(
            f"/dags/{_quote_path_param(dag_id)}/dagRuns",
            params=params,
            extensions={"airflowctl_suppress_error_log": suppress_error_log},
        )
        return validate_response(self.response.content, DAGRunCollectionResponse)

    def delete(self, dag_id: str, dag_run_id: str) -> str | ServerResponseError:
        """Delete a Dag run."""
        self.client.delete(f"/dags/{_quote_path_param(dag_id)}/dagRuns/{_quote_path_param(dag_run_id)}")
        return dag_run_id


class JobsOperations(BaseOperations):
    """Job operations."""

    def list(
        self,
        job_type: str | None = None,
        hostname: str | None = None,
        is_alive: bool | None = None,
        dag_id: str | None = None,
        state: str | None = None,
        limit: int | None = None,
        offset: int | None = None,
        order_by: str | None = None,
    ) -> JobCollectionResponse | ServerResponseError:
        """List all jobs."""
        params = _build_query_params(
            job_type=job_type or None,
            hostname=hostname or None,
            is_alive=is_alive,
            dag_id=dag_id or None,
            job_state=state or None,
            order_by=order_by or "-start_date",
            limit=limit,
            offset=offset,
        )

        if limit is not None or offset is not None:
            self.response = self.client.get("jobs", params=params)
            return validate_response(self.response.content, JobCollectionResponse)

        return super().execute_list(path="jobs", data_model=JobCollectionResponse, params=params)


class PoolsOperations(BaseOperations):
    """Pool operations."""

    def get(self, pool_name: str) -> PoolResponse | ServerResponseError:
        """Get a pool."""
        self.response = self.client.get(f"pools/{_quote_path_param(pool_name)}")
        return validate_response(self.response.content, PoolResponse)

    def list(self) -> PoolCollectionResponse | ServerResponseError:
        """List all pools."""
        return super().execute_list(path="pools", data_model=PoolCollectionResponse)

    def create(self, pool: PoolBody) -> PoolResponse | ServerResponseError:
        """Create a pool."""
        self.response = self.client.post("pools", json=pool.model_dump(mode="json", exclude_none=True))
        return validate_response(self.response.content, PoolResponse)

    def bulk(self, pools: BulkBodyPoolBody) -> BulkResponse | ServerResponseError:
        """CRUD multiple pools."""
        self.response = self.client.patch("pools", json=pools.model_dump(mode="json"))
        return validate_response(self.response.content, BulkResponse)

    def delete(self, pool: str) -> str | ServerResponseError:
        """Delete a pool."""
        self.client.delete(f"pools/{_quote_path_param(pool)}")
        return pool

    def update(self, pool_body: PoolPatchBody) -> PoolResponse | ServerResponseError:
        """Update a pool."""
        self.response = self.client.patch(
            f"pools/{_quote_path_param(pool_body.pool)}",
            json=pool_body.model_dump(mode="json", exclude_none=True),
        )
        return validate_response(self.response.content, PoolResponse)


class ProvidersOperations(BaseOperations):
    """Provider operations."""

    def get(self, provider_name: str) -> ProviderDetailsResponse | ServerResponseError:
        """Get detailed information for a provider."""
        self.response = self.client.get(f"providers/{_quote_path_param(provider_name)}")
        return validate_response(self.response.content, ProviderDetailsResponse)

    def list(self) -> ProviderCollectionResponse | ServerResponseError:
        """List all providers."""
        return super().execute_list(path="providers", data_model=ProviderCollectionResponse)


def _build_task_instance_path(dag_id: str, dag_run_id: str, task_id: str, map_index: int | None) -> str:
    """Build the task instance API path, addressing a mapped task instance when map_index is given."""
    path = (
        f"dags/{_quote_path_param(dag_id)}/dagRuns/{_quote_path_param(dag_run_id)}"
        f"/taskInstances/{_quote_path_param(task_id)}"
    )
    if map_index is not None and map_index >= 0:
        path = f"{path}/{_quote_path_param(map_index)}"
    return path


class TaskInstancesOperations(BaseOperations):
    """Task instance operations."""

    def get(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        map_index: int | None = None,
        region_id: str | None = None,
        region_index: int | None = None,
        *,
        suppress_error_log: bool = False,
    ) -> TaskInstanceResponse | ServerResponseError:
        """Get a task instance for a Dag run."""
        path = _build_task_instance_path(
            dag_id=dag_id, dag_run_id=dag_run_id, task_id=task_id, map_index=map_index
        )
        if region_id is not None and (map_index is None or map_index < 0):
            # The unmapped endpoint refuses a mapped task instance, which a region alone can select
            # (a mapped task inside a loop). Like the UI, address it through the mapped one with -1.
            path = f"{path}/-1"
        self.response = self.client.get(
            path,
            params=_build_query_params(region_id=region_id, region_index=region_index),
            extensions={"airflowctl_suppress_error_log": suppress_error_log},
        )
        return validate_response(self.response.content, TaskInstanceResponse)

    def get_dependencies(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        map_index: int | None = None,
        region_id: str | None = None,
        region_index: int | None = None,
        *,
        suppress_error_log: bool = False,
    ) -> TaskDependencyCollectionResponse | ServerResponseError:
        """Get unmet scheduler dependencies for a task instance."""
        path = _build_task_instance_path(
            dag_id=dag_id, dag_run_id=dag_run_id, task_id=task_id, map_index=map_index
        )
        self.response = self.client.get(
            f"{path}/dependencies",
            params=_build_query_params(region_id=region_id, region_index=region_index),
            extensions={"airflowctl_suppress_error_log": suppress_error_log},
        )
        return validate_response(self.response.content, TaskDependencyCollectionResponse)

    def logs(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        try_number: int,
        map_index: int | None = None,
        region_id: str | None = None,
        region_index: int | None = None,
        *,
        suppress_error_log: bool = False,
    ) -> TaskInstancesLogResponse | ServerResponseError:
        """Get the logs of a task instance for a given try number."""
        path = _build_task_instance_path(
            dag_id=dag_id, dag_run_id=dag_run_id, task_id=task_id, map_index=None
        )
        # Without full_content the endpoint returns one chunk and a continuation token, so a running or
        # remotely stored log would print only partially.
        params = _build_query_params(
            full_content=True,
            map_index=map_index if map_index is not None and map_index >= 0 else None,
            region_id=region_id,
            region_index=region_index,
        )
        self.response = self.client.get(
            f"{path}/logs/{try_number}",
            params=params,
            extensions={"airflowctl_suppress_error_log": suppress_error_log},
        )
        return TaskInstancesLogResponse.model_validate_json(self.response.content)

    def list(self, dag_id: str, dag_run_id: str) -> TaskInstanceCollectionResponse | ServerResponseError:
        """List task instances for a Dag run."""
        return super().execute_list(
            path=f"dags/{_quote_path_param(dag_id)}/dagRuns/{_quote_path_param(dag_run_id)}/taskInstances",
            data_model=TaskInstanceCollectionResponse,
        )

    def list_state_store(
        self, dag_id: str, dag_run_id: str, task_id: str, map_index: int | None = None
    ) -> TaskStateStoreCollectionResponse | ServerResponseError:
        """List all state store entries for a task instance."""
        return super().execute_list(
            path=f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/state-store",
            data_model=TaskStateStoreCollectionResponse,
            params=_build_query_params(map_index=map_index),
        )

    def get_state_store(
        self, dag_id: str, dag_run_id: str, task_id: str, key: str, map_index: int | None = None
    ) -> TaskStateStoreResponse | ServerResponseError:
        """Get a single task state store entry."""
        self.response = self.client.get(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/state-store/{_quote_path_param(key)}",
            params=_build_query_params(map_index=map_index),
        )
        return validate_response(self.response.content, TaskStateStoreResponse)

    def set_state_store(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        key: str,
        value: str,
        map_index: int | None = None,
    ) -> str | ServerResponseError:
        """Set a task state store value. Creates or overwrites the key."""
        parsed_value = _parse_json_or_str(value)
        self.client.put(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/state-store/{_quote_path_param(key)}",
            json=TaskStateStoreBody(value=parsed_value).model_dump(mode="json"),
            params=_build_query_params(map_index=map_index),
        )
        return key

    def update_state_store(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        key: str,
        value: str,
        map_index: int | None = None,
    ) -> str | ServerResponseError:
        """Update the value of an existing task state store key."""
        parsed_value = _parse_json_or_str(value)
        self.client.patch(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/state-store/{_quote_path_param(key)}",
            json=TaskStateStorePatchBody(value=parsed_value).model_dump(mode="json"),
            params=_build_query_params(map_index=map_index),
        )
        return key

    def delete_state_store(
        self, dag_id: str, dag_run_id: str, task_id: str, key: str, map_index: int | None = None
    ) -> str | ServerResponseError:
        """Delete a single task state store key."""
        self.client.delete(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/state-store/{_quote_path_param(key)}",
            params=_build_query_params(map_index=map_index),
        )
        return key

    def clear_state_store(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        map_index: int | None = None,
        all_map_indices: bool = False,
    ) -> str | ServerResponseError:
        """Delete all task state store keys for a task instance."""
        self.client.delete(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/state-store",
            params=_build_query_params(map_index=map_index, all_map_indices=all_map_indices or None),
        )
        return task_id


class TasksOperations(BaseOperations):
    """Tasks operations."""

    def get(
        self, dag_id: str, task_id: str, version_number: int | None = None
    ) -> TaskResponse | ServerResponseError:
        """Get a task for a Dag."""
        self.response = self.client.get(
            f"dags/{_quote_path_param(dag_id)}/tasks/{_quote_path_param(task_id)}",
            params=_build_query_params(version_number=version_number),
        )
        return validate_response(self.response.content, TaskResponse)

    def list(self, dag_id: str, order_by: str | None = None) -> TaskCollectionResponse | ServerResponseError:
        """List tasks for a Dag."""
        # The server returns every task for the Dag in one response, so this
        # intentionally does not use execute_list's limit/offset pagination.
        self.response = self.client.get(
            f"dags/{_quote_path_param(dag_id)}/tasks",
            params=_build_query_params(order_by=order_by),
        )
        return validate_response(self.response.content, TaskCollectionResponse)

    def clear(
        self, dag_id: str, clear_task_instances: ClearTaskInstancesBody
    ) -> TaskInstanceCollectionResponse | ServerResponseError:
        """Clear task instances of a Dag; with dry_run (the default) only previews the affected task instances."""
        self.response = self.client.post(
            f"dags/{_quote_path_param(dag_id)}/clearTaskInstances",
            json=clear_task_instances.model_dump(mode="json", exclude_defaults=True),
        )
        return validate_response(self.response.content, TaskInstanceCollectionResponse)


class VariablesOperations(BaseOperations):
    """Variable operations."""

    def get(self, variable_key: str) -> VariableResponse | ServerResponseError:
        """Get a variable."""
        self.response = self.client.get(f"variables/{_quote_path_param(variable_key)}")
        return validate_response(self.response.content, VariableResponse)

    def list(self) -> VariableCollectionResponse | ServerResponseError:
        """List all variables."""
        return super().execute_list(path="variables", data_model=VariableCollectionResponse)

    def create(self, variable: VariableBody) -> VariableResponse | ServerResponseError:
        """Create a variable."""
        self.response = self.client.post(
            "variables", json=variable.model_dump(mode="json", exclude_none=True)
        )
        return validate_response(self.response.content, VariableResponse)

    def bulk(self, variables: BulkBodyVariableBody) -> BulkResponse | ServerResponseError:
        """CRUD multiple variables."""
        self.response = self.client.patch("variables", json=variables.model_dump(mode="json"))
        return validate_response(self.response.content, BulkResponse)

    def delete(self, variable_key: str) -> str | ServerResponseError:
        """Delete a variable."""
        self.client.delete(f"variables/{_quote_path_param(variable_key)}")
        return variable_key

    def update(self, variable: VariableBody) -> VariableResponse | ServerResponseError:
        """Update a variable."""
        self.response = self.client.patch(
            f"variables/{_quote_path_param(variable.key)}",
            json=variable.model_dump(mode="json", exclude_none=True),
        )
        return validate_response(self.response.content, VariableResponse)


class VersionOperations(BaseOperations):
    """Version operations."""

    def get(self) -> VersionInfo | ServerResponseError:
        """Get the version."""
        self.response = self.client.get("version")
        return validate_response(self.response.content, VersionInfo)


class XComOperations(BaseOperations):
    """XCom operations."""

    def get(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        key: str,
        map_index: int = None,  # type: ignore
    ) -> XComResponseNative | ServerResponseError:
        """Get an XCom entry."""
        params: dict[str, Any] = {}
        if map_index is not None:
            params["map_index"] = map_index
        self.response = self.client.get(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/xcomEntries/{_quote_path_param(key)}",
            params=params,
        )
        return validate_response(self.response.content, XComResponseNative)

    def list(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        map_index: int = None,  # type: ignore
        key: str = None,  # type: ignore
    ) -> XComCollectionResponse | ServerResponseError:
        """List XCom entries."""
        params: dict[str, Any] = {}
        if map_index is not None:
            params["map_index"] = map_index
        if key is not None:
            params["xcom_key"] = key
        return super().execute_list(
            path=f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/xcomEntries",
            data_model=XComCollectionResponse,
            params=params,
        )

    def add(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        key: str,
        value: str,
        map_index: int = None,  # type: ignore
    ) -> XComResponseNative | ServerResponseError:
        """Add an XCom entry."""
        parsed_value = _parse_json_or_str(value)

        body_dict: dict[str, Any] = {"key": key, "value": parsed_value}
        if map_index is not None:
            body_dict["map_index"] = map_index
        body = XComCreateBody(**body_dict)
        self.response = self.client.post(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/xcomEntries",
            json=body.model_dump(mode="json", exclude_unset=True, exclude_none=True),
        )
        return validate_response(self.response.content, XComResponseNative)

    def edit(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        key: str,
        value: str,
        map_index: int = None,  # type: ignore
    ) -> XComResponseNative | ServerResponseError:
        """Edit an XCom entry."""
        parsed_value = _parse_json_or_str(value)

        body_dict: dict[str, Any] = {"value": parsed_value}
        if map_index is not None:
            body_dict["map_index"] = map_index
        body = XComUpdateBody(**body_dict)
        self.response = self.client.patch(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/xcomEntries/{_quote_path_param(key)}",
            json=body.model_dump(mode="json", exclude_unset=True, exclude_none=True),
        )
        return validate_response(self.response.content, XComResponseNative)

    def delete(
        self,
        dag_id: str,
        dag_run_id: str,
        task_id: str,
        key: str,
        map_index: int = None,  # type: ignore
    ) -> str | ServerResponseError:
        """Delete an XCom entry."""
        params: dict[str, Any] = {}
        if map_index is not None:
            params["map_index"] = map_index
        self.client.delete(
            f"{_build_task_instance_path(dag_id, dag_run_id, task_id, None)}/xcomEntries/{_quote_path_param(key)}",
            params=params,
        )
        return key


class PluginsOperations(BaseOperations):
    """Plugins operations."""

    def list(self) -> PluginCollectionResponse | ServerResponseError:
        """List all plugins from the API server."""
        return super().execute_list(path="plugins", data_model=PluginCollectionResponse)

    def list_import_errors(self) -> PluginImportErrorCollectionResponse | ServerResponseError:
        """List plugin import errors from the API server."""
        self.response = self.client.get("plugins/importErrors")
        return validate_response(self.response.content, PluginImportErrorCollectionResponse)
