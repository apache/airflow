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

import itertools
import json
import logging
from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

import pendulum
from fastapi import Request
from fastapi.dependencies.models import Dependant
from pendulum.parsing.exceptions import ParserError
from pydantic import BaseModel
from sqlalchemy import select

from airflow._shared.secrets_masker import secrets_masker
from airflow.api_fastapi.common.db.common import AsyncSessionDep
from airflow.api_fastapi.core_api.datamodels.connections import ConnectionBody
from airflow.api_fastapi.core_api.datamodels.dag_run import password_conf_keys
from airflow.api_fastapi.core_api.datamodels.pools import PoolBody
from airflow.api_fastapi.core_api.datamodels.variables import VariableBody
from airflow.api_fastapi.core_api.security import TEAM_SCOPED_RESOURCES, GetUserDep
from airflow.configuration import conf
from airflow.models import Log
from airflow.models.asset import TaskOutletAssetReference
from airflow.models.dag_version import DagVersion
from airflow.models.task_coordinates import build_coordinate_filters
from airflow.models.taskinstance import TaskInstance
from airflow.models.team import find_invalid_team_names

if TYPE_CHECKING:
    from collections.abc import Mapping

    from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

# The body field a create names its resource with, keyed by the body model that declares it, and the
# ``TEAM_SCOPED_RESOURCES`` entry that resource is looked up through.
BODY_NAMED_RESOURCES: dict[type[BaseModel], tuple[str, str]] = {
    ConnectionBody: ("connection_id", "connection_id"),
    PoolBody: ("pool", "pool_name"),
    VariableBody: ("key", "variable_key"),
}


def _sanitize_for_stdlib_log(value: str) -> str:
    """
    Strip CR/LF from a user-supplied value before passing it to stdlib's ``%s``-style logging.

    Defends against log injection when the deployment is configured with a non-JSON
    (plain-text) log formatter: a newline in the value would otherwise let an attacker forge
    log lines. ``structlog``-style formatters are unaffected, but the access-log path uses
    the stdlib logger here, so the sanitisation is unconditional.
    """
    return value.replace("\r", " ").replace("\n", " ")


def _mask_bulk_entities(extra_fields, mask_entity):
    """
    Apply per-entity masking to a bulk request body.

    A ``BulkBody`` has exactly one top-level field, ``actions``; the entities carrying the
    secrets sit two levels down, in ``actions[].entities[]``. The per-entity maskers below
    inspect top-level key names, so handing them a bulk body means they see only the key
    ``actions`` and pass its whole payload through untouched. Reach the entities first.

    Returns ``None`` when the body is not bulk-shaped, so callers fall back to flat masking.
    """
    actions = extra_fields.get("actions")
    if not isinstance(actions, list):
        return None

    masked_actions = []
    for action in actions:
        if not isinstance(action, dict):
            masked_actions.append(action)
            continue
        entities = action.get("entities")
        if not isinstance(entities, list):
            masked_actions.append(action)
            continue
        # ``delete`` actions may list bare id/key strings rather than entity objects;
        # those carry no secret and are left as they are.
        masked_actions.append(
            {
                **action,
                "entities": [mask_entity(e) if isinstance(e, dict) else e for e in entities],
            }
        )
    return {**extra_fields, "actions": masked_actions}


def _mask_connection_fields(extra_fields):
    """Mask connection fields, for either a single-entity or a bulk request body."""
    bulk = _mask_bulk_entities(extra_fields, _mask_connection_entity)
    if bulk is not None:
        return bulk
    return _mask_connection_entity(extra_fields)


def _mask_connection_entity(extra_fields):
    """Mask the fields of one connection."""
    result = {}
    for k, v in extra_fields.items():
        if k == "extra" and v:
            try:
                parsed_extra = json.loads(v)
                if isinstance(parsed_extra, dict):
                    # Connection ``extra`` can carry values under arbitrary key names, so the
                    # audit-log entry records only *which* ``extra`` fields were present and masks
                    # every value rather than deciding what to mask from the key name.
                    result[k] = {ek: "***" for ek in parsed_extra}
                else:
                    result[k] = "Expected JSON object in `extra` field, got non-dict JSON"
            except (json.JSONDecodeError, TypeError):
                # ``extra`` is declared as a string, but this runs on the raw body before
                # validation, so it can arrive as any JSON type -- a number or an already-decoded
                # object makes ``json.loads`` raise TypeError rather than JSONDecodeError. Both
                # are recorded without the value, instead of raising out of the audit-log path.
                result[k] = "Encountered non-JSON in `extra` field"
        else:
            result[k] = secrets_masker.redact(v, k)
    return result


def _mask_variable_fields(extra_fields):
    """Mask variable values, for either a single-entity or a bulk request body."""
    bulk = _mask_bulk_entities(extra_fields, _mask_variable_entity)
    if bulk is not None:
        return bulk
    return _mask_variable_entity(extra_fields)


def _mask_variable_entity(extra_fields):
    """
    Mask the variable value.

    The variable requests values and args comes in this form:
    {'key': 'key_content', 'val': 'val_content', 'description': 'description_content'}

    The value is masked unconditionally — the audit log records that a variable
    changed, not its contents, so a secret stored under any key name (not just a
    sensitive-looking one) is never persisted to the log.
    """
    result = {}
    for k, v in extra_fields.items():
        result[k] = "***" if k in ("val", "value") else v
    return result


async def _find_addressed_attempt(
    path_params: Mapping[str, str], params: Mapping, *, session: AsyncSession
) -> UUID | None:
    """
    Return the live attempt of the one task instance a request addresses, or None if it names no single one.

    Bulk requests name task instances only in their body and are left unattributed.
    """
    dag_id, run_id, task_id = (path_params.get(key) for key in ("dag_id", "dag_run_id", "task_id"))
    if not (dag_id and run_id and task_id):
        return None
    region_id = params.get("region_id")
    region_index = params.get("region_index")
    filters = build_coordinate_filters(
        TaskInstance,
        map_index=int(params.get("map_index", -1)),
        region_id=UUID(str(region_id)) if region_id else None,
        region_index=int(region_index) if region_index is not None else None,
    )
    attempt_ids = (
        await session.scalars(
            select(TaskInstance.id)
            .where(
                TaskInstance.dag_id == dag_id, TaskInstance.run_id == run_id, TaskInstance.task_id == task_id
            )
            .where(*filters)
            .limit(2)
        )
    ).all()
    return attempt_ids[0] if len(attempt_ids) == 1 else None


def _mask_xcom_fields(extra_fields):
    """
    Mask the XCom value.

    The XCom create and update requests carry the value under ``value``. As with Variables, the
    audit log records that an XCom was written, not what it holds, so the value is masked
    regardless of its key: a task can write any payload to XCom, and the audit log is readable
    under a different permission than the XCom itself.
    """
    return {k: "***" if k == "value" else v for k, v in extra_fields.items()}


_PASSWORD_CONF_BODY_KEYS = {
    "trigger_dag_run": "conf",
    "materialize_asset": "conf",
    "create_backfill": "dag_run_conf",
}


def _mask_password_conf_values(conf_values: dict, password_keys: frozenset[str]) -> dict:
    return {
        k: "***" if k in password_keys and v is not None and v != "" else v for k, v in conf_values.items()
    }


async def _get_password_conf_keys(
    dag_id: str, *, bundle_version: str | None = None, session: AsyncSession
) -> frozenset[str]:
    dag_version = await session.scalar(
        DagVersion._latest_version_select(dag_id, bundle_version=bundle_version, load_serialized_dag=True)
    )
    if dag_version is None and bundle_version is not None:
        # Unknown bundle_version requests still get logged before the route rejects them.
        dag_version = await session.scalar(
            DagVersion._latest_version_select(dag_id, load_serialized_dag=True)
        )
    if dag_version is None or dag_version.serialized_dag is None:
        return frozenset()
    return password_conf_keys(dag_version.serialized_dag.dag)


async def _mask_event_password_conf(
    event_name: str,
    conf_value: dict,
    request: Request,
    request_body: dict,
    *,
    session: AsyncSession,
) -> dict:
    if event_name == "materialize_asset":
        raw_asset_id = request.path_params.get("asset_id")
        if raw_asset_id is None or isinstance(raw_asset_id, bool):
            return conf_value
        try:
            asset_id = int(raw_asset_id)
        except (TypeError, ValueError):
            return conf_value
        dag_ids = (
            await session.scalars(
                select(TaskOutletAssetReference.dag_id)
                .where(TaskOutletAssetReference.asset_id == asset_id)
                .group_by(TaskOutletAssetReference.dag_id)
                .limit(2)
            )
        ).all()
        if not dag_ids:
            return conf_value
        if len(dag_ids) > 1:
            # Ambiguous asset (route returns 409): mask all conf values rather than guess a Dag.
            return _mask_password_conf_values(conf_value, frozenset(conf_value))
        target_dag_id: str | None = dag_ids[0]
    else:
        raw_dag_id = request.path_params.get("dag_id") or request_body.get("dag_id")
        target_dag_id = raw_dag_id if isinstance(raw_dag_id, str) and raw_dag_id else None

    if not target_dag_id:
        return conf_value

    bundle_version = (
        request_body.get("bundle_version") if event_name in {"trigger_dag_run", "materialize_asset"} else None
    )
    password_keys = await _get_password_conf_keys(
        target_dag_id,
        bundle_version=bundle_version if isinstance(bundle_version, str) else None,
        session=session,
    )
    if not password_keys:
        return conf_value
    return _mask_password_conf_values(conf_value, password_keys)


def _get_body_model(route) -> type | None:
    """Return the model of the route's request body, or None if it declares none."""
    body_field = getattr(route, "body_field", None)
    return getattr(getattr(body_field, "field_info", None), "annotation", None)


def _get_declared_body_fields(body: dict, route) -> dict:
    """
    Return the fields of ``body`` that the route's request body declares.

    The audit row is written before the route validates the body, so a field the route would reject
    with a 422 must not scope the row. A route declaring no body, or a body that is not a model,
    declares no field.
    """
    body_model = _get_body_model(route)
    if not (isinstance(body_model, type) and issubclass(body_model, BaseModel)):
        return {}
    declared = {key for name in body_model.model_fields for key in _get_body_field_keys(body_model, name)}
    return {key: value for key, value in body.items() if key in declared}


def _get_body_field_keys(body_model: type[BaseModel], name: str) -> tuple[str, ...]:
    """
    Return the keys a request body can send the ``name`` field of ``body_model`` under, in the order it reads them.

    The alias comes first; with ``populate_by_name`` the field's own name is accepted too.
    """
    field = body_model.model_fields[name]
    alias = field.validation_alias if isinstance(field.validation_alias, str) else field.alias or name
    if alias != name and body_model.model_config.get("populate_by_name"):
        return alias, name
    return (alias,)


def _get_declared_query_params(request: Request, route) -> dict:
    """Return the query parameters of ``request`` that the route declares, the only ones it reads."""
    dependant = getattr(route, "dependant", None)
    if not isinstance(dependant, Dependant):
        return {}
    declared: set[str] = set()
    dependants = [dependant]
    while dependants:
        current = dependants.pop()
        declared.update(param.alias for param in current.query_params)
        dependants.extend(current.dependencies)
    return {key: value for key, value in request.query_params.items() if key in declared}


async def _resolve_team_name(
    path_params: Mapping, body: dict, body_model: type | None, *, dag_id: str | None, session: AsyncSession
) -> str | None:
    """
    Return the team the audited action belongs to, for the resources that own no Dag.

    The team is the one owning what the action acts on, never the one a request asks for: a patch
    moving a resource to another team is filed under the team it leaves. A Dag-scoped event has its
    team stamped from ``dag_id`` when the row is inserted. A resource named in the
    path is read here rather than in the routes because this dependency runs before the endpoint, so
    the row is still there to read even when the action is about to delete it. A create names its
    resource in the body: when that resource already exists, the action acts on it (a create that
    conflicts with it, or a test of a stored connection), so the row takes its team too. Otherwise the
    body names the team the new resource will belong to.
    """
    if dag_id:
        # Left to the insert-time hook on ``Log``, which covers every writer of an audit row rather
        # than only this one, and resolves a Dag's team through its bundle instead of a column.
        return None
    for param, (team_column, resource_column) in TEAM_SCOPED_RESOURCES.items():
        if (resource_id := path_params.get(param)) is not None:
            if not conf.getboolean("core", "multi_team"):
                return None
            return await session.scalar(select(team_column).where(resource_column == resource_id))
    named = next(
        (
            (model, field, param)
            for model, (field, param) in BODY_NAMED_RESOURCES.items()
            if isinstance(body_model, type) and issubclass(body_model, model)
        ),
        None,
    )
    resource_id = (
        next((body[key] for key in _get_body_field_keys(named[0], named[1]) if key in body), None)
        if named
        else None
    )
    if named and isinstance(resource_id, str) and conf.getboolean("core", "multi_team"):
        team_column, resource_column = TEAM_SCOPED_RESOURCES[named[2]]
        existing = (
            await session.execute(select(team_column).where(resource_column == resource_id).limit(1))
        ).first()
        if existing is not None:
            return existing[0]
    team_name = body.get("team_name")
    if isinstance(team_name, str):
        # The endpoint's own validation rejects a name that is too long or malformed, but this row
        # is committed before that runs, so recording it would fail the insert on a backend that
        # enforces the column width. The value stays visible in ``extra`` either way.
        return None if find_invalid_team_names([team_name]) else team_name
    return None


def action_logging(event: str | None = None):
    async def log_action(
        request: Request,
        # Not the route's sync ``SessionDep``: this dependency runs on the event loop, where a sync
        # pool checkout blocks the requests holding the pooled connections from releasing them.
        session: AsyncSessionDep,
        user: GetUserDep,
    ):
        """Log user actions."""
        event_name = event or request.scope["endpoint"].__name__
        skip_dry_run_events = {"clear_dag_run", "post_clear_task_instances"}

        if not user:
            user_name = "anonymous"
            user_display = ""
        else:
            user_name = user.get_name()
            user_display = user.get_display_name()

        has_json_body = "application/json" in request.headers.get("content-type", "") and await request.body()
        request_body = {}
        masked_body_json = {}

        if has_json_body:
            # This runs before the route so an access is logged whether or not the route succeeds,
            # so it must never fail the request. On a route declaring no body FastAPI parses none,
            # leaving this the only parse, where an error became a 500.
            #
            # Broad like FastAPI's own catch here: ``json.loads`` also raises UnicodeDecodeError,
            # bare ValueError (``int_max_str_digits``) and RecursionError, and enumerating types is
            # how this line collected three fixes that each missed the next shape.
            try:
                parsed_body = await request.json()
            except Exception:
                logger.debug("Audit log could not parse the request body; logging without it")
                parsed_body = None
            # A non-dict body is left to the endpoint, which rejects it where it declares one.
            if isinstance(parsed_body, dict):
                request_body = parsed_body
                masked_body_json = {k: secrets_masker.redact(v, k) for k, v in request_body.items()}

                if event_name in skip_dry_run_events and request_body.get("dry_run", True):
                    return

                if conf_key := _PASSWORD_CONF_BODY_KEYS.get(event_name):
                    conf_value = masked_body_json.get(conf_key)
                    if isinstance(conf_value, dict) and conf_value:
                        masked_body_json[conf_key] = await _mask_event_password_conf(
                            event_name, conf_value, request, request_body, session=session
                        )

        fields_skip_logging = {
            "csrf_token",
            "_csrf_token",
            "is_paused",
            "dag_id",
            "task_id",
            "dag_run_id",
            "run_id",
            "logical_date",
        }

        extra_fields = {
            k: secrets_masker.redact(v, k)
            for k, v in itertools.chain(request.query_params.items(), request.path_params.items())
            if k not in fields_skip_logging
        }
        # ``request_body`` is empty with no body, or one that could not be read. The path/query
        # fallback keeps the target in the row: a delete names it only there, and ``Log`` has no
        # column for it.
        if "variable" in event_name:
            extra_fields = _mask_variable_fields(request_body or extra_fields)
        elif "connection" in event_name:
            extra_fields = _mask_connection_fields(request_body or extra_fields)
        elif "xcom" in event_name:
            # Unlike Variables and Connections, an XCom update names its target only in the path
            # (``xcom_key``) and query, so the body is merged into that context, not swapped for it.
            extra_fields = _mask_xcom_fields({**extra_fields, **masked_body_json})
        elif has_json_body:
            extra_fields = {**extra_fields, **masked_body_json}

        params = {
            **request.query_params,
            **request.path_params,
        }

        if has_json_body:
            params.update(masked_body_json)
        if params and "is_paused" in params:
            extra_fields["is_paused"] = params["is_paused"]

        extra_fields["method"] = request.method

        # The dag_id/task_id/run_id columns scope an audit row to a Dag -- rows with a dag_id are the
        # Dag-scoped ones the per-Dag audit endpoints expose to anyone who can read that Dag. They must
        # name the resource the route acts on: the route path, or the request body of an endpoint that
        # takes one (a backfill names its dag_id in the body). A query parameter must never scope the
        # row, or ``POST /connections?dag_id=x`` would file that connection write among Dag x's rows.
        # The same holds for the row's team, which the team-scoped audit views filter on.
        # The body only scopes the row through the fields its route declares, and never overrides the path.
        route = request.scope.get("route")
        declared_body = _get_declared_body_fields(masked_body_json, route)
        scope = {**declared_body, **request.path_params}
        dag_id = scope.get("dag_id")
        # The run comes from the path when the route names one there, else from the body, which
        # calls it ``run_id`` or ``dag_run_id`` depending on the endpoint.
        if "dag_run_id" in request.path_params:
            run_id = request.path_params["dag_run_id"]
        else:
            run_id = scope.get("run_id") or scope.get("dag_run_id")
        # The attempt's coordinates (map index, region) come from the path, else from the body or the
        # query parameters the route declares, as the route itself reads them.
        coordinates = {**_get_declared_query_params(request, route), **scope}
        try:
            task_instance_id = await _find_addressed_attempt(
                request.path_params, coordinates, session=session
            )
        except (TypeError, ValueError):
            # Malformed coordinates are the route's to reject; the access is still logged.
            task_instance_id = None

        # Create log entry
        log = Log(
            event=event_name,
            task_instance=None,
            task_instance_id=task_instance_id,
            owner=user_name,
            owner_display_name=user_display,
            extra=json.dumps(extra_fields),
            task_id=scope.get("task_id"),
            dag_id=dag_id,
            run_id=run_id,
            team_name=await _resolve_team_name(
                request.path_params, declared_body, _get_body_model(route), dag_id=dag_id, session=session
            ),
        )

        if "logical_date" in request.query_params:
            logical_date_value = request.query_params.get("logical_date")
            if logical_date_value:
                try:
                    logical_date = pendulum.parse(logical_date_value, strict=False)
                    if not isinstance(logical_date, datetime):
                        raise ParserError
                    log.logical_date = logical_date
                except ParserError:
                    logger.exception(
                        "Failed to parse logical_date from the request: %s",
                        _sanitize_for_stdlib_log(logical_date_value),
                    )
            else:
                logger.warning("Logical date is missing or empty")
        session.add(log)
        # Explicit commit to persist the access log independently if the path operation fails or not.
        # Also it cannot be deferred to a 'function' scoped dependency because of the `request` parameter.
        await session.commit()

    return log_action
