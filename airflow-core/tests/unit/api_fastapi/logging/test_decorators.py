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
import json
import re
from unittest.mock import MagicMock, patch, sentinel
from uuid import UUID

import pytest
from fastapi import Request
from fastapi.dependencies.models import Dependant
from fastapi.routing import APIRoute
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from airflow import settings
from airflow.api_fastapi.auth.managers.models.base_user import BaseUser
from airflow.api_fastapi.core_api.datamodels.backfills import BackfillPostBody
from airflow.api_fastapi.core_api.datamodels.connections import ConnectionTestRequestBody
from airflow.api_fastapi.core_api.datamodels.dag_run import (
    ClearPartitionsBody,
    TriggerDAGRunPostBody,
)
from airflow.api_fastapi.core_api.datamodels.pools import PoolBody
from airflow.api_fastapi.core_api.datamodels.task_instances import PatchTaskInstanceBody
from airflow.api_fastapi.core_api.datamodels.variables import VariableBody
from airflow.api_fastapi.logging.decorators import (
    _mask_connection_fields,
    _mask_variable_fields,
    _mask_xcom_fields,
    _sanitize_for_stdlib_log,
    action_logging,
)
from airflow.models import Connection, Log, Pool, Variable
from airflow.models.asset import AssetModel
from airflow.models.dag import DagModel, clear_team_name_cache
from airflow.models.dag_version import DagVersion
from airflow.models.dagbundle import DagBundleModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, Param
from airflow.utils.session import create_session_async

from tests_common.test_utils.api_fastapi import iter_api_routes
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_connections,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_logs,
    clear_db_pools,
    clear_db_runs,
    clear_db_teams,
    clear_db_variables,
)
from tests_common.test_utils.mock_operators import MockOperator


def _run_log_action(event: str, request: Request) -> None:
    """Run ``log_action`` on a real async session, as the API server does."""

    async def _run():
        try:
            async with create_session_async() as session:
                await action_logging(event=event)(request=request, session=session, user=None)
        finally:
            # Pooled async connections are bound to this event loop, which ``asyncio.run`` closes.
            await settings.dispose_async_engine()

    asyncio.run(_run())


def _route_declaring(body_model) -> APIRoute:
    """Return a route whose request body is ``body_model``, built by FastAPI as for a real endpoint."""

    async def endpoint(body): ...

    endpoint.__annotations__ = {"body": body_model}
    return APIRoute("/", endpoint, methods=["POST"])


def _request(*, method="POST", query_string=b"", path_params=None, body=None, body_model=None) -> Request:
    async def receive():
        return {"type": "http.request", "body": json.dumps(body).encode(), "more_body": False}

    return Request(
        {
            "type": "http",
            "method": method,
            "headers": [(b"content-type", b"application/json")] if body is not None else [],
            "query_string": query_string,
            "path_params": path_params or {},
            "route": _route_declaring(body_model)
            if body_model
            else MagicMock(spec=APIRoute, body_field=None),
        },
        receive=receive,
    )


def _logged_row(*, event, **request_fields):
    """Run ``log_action`` for a request, and return the row it adds."""
    session = MagicMock(spec=AsyncSession)
    asyncio.run(action_logging(event=event)(request=_request(**request_fields), session=session, user=None))
    (logged,) = session.add.call_args.args
    return logged


class TestSanitizeForStdlibLog:
    """User input passed to stdlib ``%s``-style logging must have CR/LF stripped.

    On a deployment configured with a non-JSON (plain-text) log formatter, a newline in the
    value would otherwise let an attacker forge log lines (CWE-117). The audit logging path
    in ``action_logging`` passes ``logical_date`` from the request through stdlib's ``logger``,
    so this sanitisation is unconditional regardless of the formatter actually in use.
    """

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"),
            ("bad\ndate", "bad date"),
            ("bad\r\ndate", "bad  date"),
            ("bad\rdate", "bad date"),
            ("a\nb\nc", "a b c"),
            ("", ""),
        ],
    )
    def test_strips_cr_and_lf(self, raw, expected):
        assert _sanitize_for_stdlib_log(raw) == expected


class TestMaskConnectionFields:
    """Connection ``extra`` values must never be recorded verbatim in the audit log.

    Secrets routinely live in connection ``extra`` under key names that are not in the
    masker's sensitive-key list (``sas_url``, ``endpoint``, ``jdbc_url``, …). Masking by
    key name alone therefore lets those values through. ``_mask_connection_fields`` fails
    closed instead: every ``extra`` value is masked and only the key names are kept.
    """

    def test_masks_extra_value_under_non_sensitive_key(self):
        result = _mask_connection_fields(
            {"extra": json.dumps({"sas_url": "SAS_LEAK_value", "account_name": "prodacct"})}
        )
        assert result["extra"] == {"sas_url": "***", "account_name": "***"}

    def test_masks_extra_value_under_sensitive_key(self):
        result = _mask_connection_fields({"extra": json.dumps({"password": "hunter2"})})
        assert result["extra"] == {"password": "***"}

    def test_preserves_extra_key_names(self):
        result = _mask_connection_fields({"extra": json.dumps({"host": "h", "login": "l", "endpoint": "e"})})
        assert set(result["extra"]) == {"host", "login", "endpoint"}
        assert all(v == "***" for v in result["extra"].values())

    @pytest.mark.enable_redact
    def test_top_level_password_is_masked_by_key_name(self):
        # Top-level connection fields keep the existing key-name redaction path
        # (unchanged by this fix); it only masks when the secrets masker is active.
        result = _mask_connection_fields({"connection_id": "c1", "password": "hunter2"})
        assert result["connection_id"] == "c1"
        assert result["password"] == "***"

    def test_non_dict_json_extra_returns_informational_string(self):
        result = _mask_connection_fields({"extra": json.dumps(["not", "a", "dict"])})
        assert result["extra"] == "Expected JSON object in `extra` field, got non-dict JSON"

    def test_non_json_extra_returns_informational_string(self):
        result = _mask_connection_fields({"extra": "this is not json"})
        assert result["extra"] == "Encountered non-JSON in `extra` field"

    def test_empty_extra_passes_through_key_name_redaction(self):
        # falsy ``extra`` skips the JSON branch and goes through key-name redaction
        result = _mask_connection_fields({"extra": ""})
        assert result["extra"] == ""


class TestMaskVariableFields:
    """The variable value is masked unconditionally in the audit log.

    A secret stored as a Variable under an innocuous key name (e.g.
    ``campaign_signing_material``) must not be persisted to the audit log, so the value is
    masked regardless of the key name; the key and description are kept.
    """

    def test_masks_value_under_non_sensitive_key(self):
        result = _mask_variable_fields(
            {"key": "campaign_signing_material", "value": "VARVAL_LEAK_token", "description": "d"}
        )
        assert result == {"key": "campaign_signing_material", "value": "***", "description": "d"}

    def test_masks_value_under_sensitive_key(self):
        result = _mask_variable_fields({"key": "api_secret", "value": "topsecret"})
        assert result == {"key": "api_secret", "value": "***"}

    def test_masks_val_alias(self):
        result = _mask_variable_fields({"key": "k", "val": "secretval"})
        assert result == {"key": "k", "val": "***"}

    def test_value_without_key_is_still_masked(self):
        result = _mask_variable_fields({"value": "secretval"})
        assert result == {"value": "***"}


class TestMaskXComFields:
    """The XCom value is masked unconditionally in the audit log; the key and map index are kept."""

    def test_masks_value(self):
        result = _mask_xcom_fields({"key": "report_rows", "value": "payload", "map_index": -1})
        assert result == {"key": "report_rows", "value": "***", "map_index": -1}

    def test_masks_structured_value(self):
        assert _mask_xcom_fields({"value": {"nested": ["payload"]}}) == {"value": "***"}

    def test_body_without_value_is_unchanged(self):
        assert _mask_xcom_fields({"xcom_key": "k", "map_index": 0}) == {"xcom_key": "k", "map_index": 0}


class TestMaskBulkFields:
    """The bulk endpoints nest their entities, and the masking has to reach them."""

    def test_bulk_variable_values_are_masked(self):
        result = _mask_variable_fields(
            {
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {"key": "campaign_signing_material", "value": "VARVAL_LEAK_token"},
                            {"key": "other", "val": "VARVAL_LEAK_alias"},
                        ],
                        "action_on_existence": "overwrite",
                    }
                ]
            }
        )
        assert result == {
            "actions": [
                {
                    "action": "create",
                    "entities": [
                        {"key": "campaign_signing_material", "value": "***"},
                        {"key": "other", "val": "***"},
                    ],
                    "action_on_existence": "overwrite",
                }
            ]
        }

    def test_bulk_connection_extra_is_masked(self):
        """``extra`` is the load-bearing case for connections.

        Key-name redaction already covered a nested ``password`` -- but only while
        ``hide_sensitive_var_conn_fields`` is enabled, which is a deployment setting and is off
        in this test environment. ``extra`` was never covered by it at all: the name is not a
        recognised sensitive field, and the value is a JSON *string*, which ``redact`` returns
        unchanged. Masking ``extra`` is structural here, so it does not depend on that setting.
        """
        result = _mask_connection_fields(
            {
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {
                                "connection_id": "c1",
                                "conn_type": "http",
                                "password": "CONN_LEAK_pw",
                                "extra": json.dumps({"token": "CONN_LEAK_token", "region": "eu"}),
                            }
                        ],
                    }
                ]
            }
        )
        entity = result["actions"][0]["entities"][0]
        assert entity["extra"] == {"token": "***", "region": "***"}
        assert entity["connection_id"] == "c1"
        # every value is gone, only the key names of ``extra`` remain
        assert "CONN_LEAK_token" not in json.dumps(result)

    @pytest.mark.parametrize(
        ("body", "masker"),
        [
            (
                {"actions": [{"action": "create", "entities": [{"key": "k", "value": "LEAK_v"}]}]},
                _mask_variable_fields,
            ),
            (
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [{"connection_id": "c", "extra": json.dumps({"t": "LEAK_v"})}],
                        }
                    ]
                },
                _mask_connection_fields,
            ),
        ],
        ids=["variables", "connections"],
    )
    def test_no_secret_survives_in_the_serialized_entry(self, body, masker):
        """The audit entry is serialized whole, so assert on the serialization, not one field."""
        assert "LEAK_v" not in json.dumps(masker(body))

    def test_multiple_actions_and_entities_are_all_masked(self):
        result = _mask_variable_fields(
            {
                "actions": [
                    {
                        "action": "create",
                        "entities": [{"key": "a", "value": "s1"}, {"key": "b", "value": "s2"}],
                    },
                    {"action": "update", "entities": [{"key": "c", "value": "s3"}]},
                ]
            }
        )
        values = [e["value"] for a in result["actions"] for e in a["entities"]]
        assert values == ["***", "***", "***"]

    def test_delete_by_key_entities_are_left_alone(self):
        """``delete`` may list bare keys rather than entity objects; those carry no secret."""
        body = {"actions": [{"action": "delete", "entities": ["key_one", "key_two"]}]}
        assert _mask_variable_fields(body) == body

    @pytest.mark.parametrize(
        "body",
        [
            {"key": "k", "value": "secret"},
            {"actions": "not-a-list"},
            {"actions": [{"action": "create"}]},
            {"actions": [{"action": "create", "entities": "not-a-list"}]},
            {"actions": ["not-a-dict"]},
        ],
        ids=["flat-body", "actions-not-list", "no-entities", "entities-not-list", "action-not-dict"],
    )
    def test_non_bulk_and_malformed_shapes_do_not_raise(self, body):
        """The masker runs on request bodies before validation, so it must not add a failure mode."""
        _mask_variable_fields(body)
        _mask_connection_fields(body)

    @pytest.mark.parametrize(
        "extra",
        [
            pytest.param({"token": "CONN_LEAK_token"}, id="already-decoded-object"),
            pytest.param(["CONN_LEAK_token"], id="already-decoded-array"),
            pytest.param(123, id="number"),
            pytest.param(True, id="bool"),
        ],
    )
    def test_non_string_extra_does_not_raise_and_does_not_leak(self, extra):
        """``extra`` reaches this before validation, so it need not be a string.

        ``json.loads`` raises ``TypeError`` rather than ``JSONDecodeError`` for a non-string, which
        would otherwise escape the audit-log decorator.
        """
        body = {"actions": [{"action": "create", "entities": [{"connection_id": "c1", "extra": extra}]}]}

        result = _mask_connection_fields(body)

        assert "CONN_LEAK_token" not in json.dumps(result)
        assert result["actions"][0]["entities"][0]["connection_id"] == "c1"

    def test_flat_body_still_takes_the_single_entity_path(self):
        assert _mask_variable_fields({"key": "k", "value": "secret"}) == {"key": "k", "value": "***"}


class TestActionLoggingUserFields:
    """The audit Log records the raw identifier in ``owner`` and the human-friendly
    ``get_display_name()`` in ``owner_display_name``."""

    def test_owner_and_display_name_use_the_matching_user_methods(self):
        class FakeUser(BaseUser):
            def get_id(self) -> str:
                return "id"

            def get_name(self) -> str:
                return "jdoe"

            def get_display_name(self) -> str:
                return "Jane Doe"

        request = Request({"type": "http", "method": "GET", "headers": [], "query_string": b""})
        session = MagicMock(spec=AsyncSession)

        asyncio.run(action_logging(event="test_event")(request=request, session=session, user=FakeUser()))

        (logged,) = session.add.call_args.args
        assert logged.owner == "jdoe"
        assert logged.owner_display_name == "Jane Doe"


class TestActionLoggingCommit:
    def test_the_commit_is_awaited(self):
        """A blocking commit waits for a pooled connection on the event loop, stalling every request."""
        request = Request({"type": "http", "method": "POST", "headers": [], "query_string": b""})
        session = MagicMock(spec=AsyncSession)

        asyncio.run(action_logging(event="test_event")(request=request, session=session, user=None))

        session.commit.assert_awaited_once()


class TestActionLoggingTeamName:
    """A team-scoped resource that owns no Dag records its team on the Log row itself, since
    there is no ``dag_id`` to resolve one through."""

    @pytest.mark.parametrize(
        ("query_string", "body", "expected_team_name"),
        [
            pytest.param(b"", {"team_name": "payments"}, "payments", id="team-scoped"),
            pytest.param(b"", None, None, id="not-team-scoped"),
            # The team-scoped audit views filter on this column, so a caller must not pick it.
            pytest.param(b"team_name=payments", None, None, id="query-param"),
        ],
    )
    def test_team_name_is_taken_from_the_request_body(self, query_string, body, expected_team_name):
        logged = _logged_row(event="post_pool", query_string=query_string, body=body, body_model=PoolBody)

        assert logged.team_name == expected_team_name

    @pytest.mark.parametrize(
        "team_name",
        [
            pytest.param("a" * 60, id="longer-than-the-column"),
            pytest.param("Payments", id="not-a-name-a-team-can-have"),
        ],
    )
    def test_a_name_no_team_can_have_is_not_recorded(self, team_name):
        """The row is committed before the endpoint validates the request, so a name the column
        cannot hold would fail the insert instead of the request."""
        logged = _logged_row(event="post_pool", body={"team_name": team_name}, body_model=PoolBody)

        assert logged.team_name is None


@pytest.mark.db_test
class TestActionLoggingResourceTeamName:
    """An action that names no team -- a deletion, or a patch leaving ``team_name`` out -- takes the
    team from the resource it acts on, which this dependency can still read because it runs before
    the endpoint."""

    def teardown_method(self):
        clear_db_logs()
        clear_db_pools()
        clear_db_variables()
        clear_db_connections()
        clear_db_dags()
        clear_db_dag_bundles()
        clear_db_teams()

    @staticmethod
    def _create_resources_owned_by_a_team(session, team_name="payments"):
        session.add(Team(name=team_name))
        session.flush()
        session.add(Pool(pool="team_pool", slots=1, include_deferred=False, team_name=team_name))
        session.add(Variable(key="team_var", val="something", team_name=team_name))
        session.add(Connection(conn_id="team_conn", conn_type="http", team_name=team_name))
        session.commit()

    @staticmethod
    def _log_action(session, path_params):
        request = Request(
            {
                "type": "http",
                "method": "DELETE",
                "headers": [],
                "query_string": b"",
                "path_params": path_params,
            }
        )
        _run_log_action("delete_resource", request)
        return session.scalar(select(Log).order_by(Log.id.desc()))

    @pytest.mark.parametrize(
        "path_params",
        [
            pytest.param({"pool_name": "team_pool"}, id="pool"),
            pytest.param({"variable_key": "team_var"}, id="variable"),
            pytest.param({"connection_id": "team_conn"}, id="connection"),
        ],
    )
    @conf_vars({("core", "multi_team"): "True"})
    def test_team_comes_from_the_resource_being_acted_on(self, session, path_params):
        self._create_resources_owned_by_a_team(session)

        assert self._log_action(session, path_params).team_name == "payments"

    @conf_vars({("core", "multi_team"): "True"})
    def test_no_team_is_recorded_for_a_resource_owned_by_none(self, session):
        session.add(Pool(pool="team_pool", slots=1, include_deferred=False))
        session.commit()

        assert self._log_action(session, {"pool_name": "team_pool"}).team_name is None

    def test_the_resource_is_not_read_when_multi_team_is_off(self, session):
        self._create_resources_owned_by_a_team(session)

        assert self._log_action(session, {"pool_name": "team_pool"}).team_name is None

    @conf_vars({("core", "multi_team"): "True"})
    def test_a_dag_scoped_event_keeps_the_team_of_its_dag(self, session):
        """The Dag's team is stamped when the row is inserted, so a resource named alongside it
        must not take precedence."""
        self._create_resources_owned_by_a_team(session)
        bundle = DagBundleModel(name="team-bundle")
        bundle.teams.append(Team(name="infra"))
        session.add(bundle)
        session.flush()
        session.add(DagModel(dag_id="dag_owned_by_infra", bundle_name="team-bundle", is_stale=False))
        session.commit()
        clear_team_name_cache()

        log = self._log_action(session, {"dag_id": "dag_owned_by_infra", "pool_name": "team_pool"})

        assert log.team_name == "infra"

    @conf_vars({("core", "multi_team"): "True"})
    def test_a_query_param_dag_id_does_not_hijack_the_resource_team(self, session):
        """A ``?dag_id=`` query parameter must not scope the row to that Dag, so the team still comes
        from the resource being acted on rather than being deferred to the unrelated Dag."""
        self._create_resources_owned_by_a_team(session)
        request = Request(
            {
                "type": "http",
                "method": "DELETE",
                "headers": [],
                "query_string": b"dag_id=some_unrelated_dag",
                "path_params": {"connection_id": "team_conn"},
            }
        )

        _run_log_action("delete_connection", request)

        log = session.scalar(select(Log).order_by(Log.id.desc()))
        assert log.dag_id is None
        assert log.team_name == "payments"

    @conf_vars({("core", "multi_team"): "True"})
    def test_a_query_param_resource_does_not_set_the_team(self, session):
        """``DELETE /variables/x?pool_name=team_pool`` must not file the delete under the pool's team."""
        self._create_resources_owned_by_a_team(session)
        request = Request(
            {
                "type": "http",
                "method": "DELETE",
                "headers": [],
                "query_string": b"pool_name=team_pool",
                "path_params": {"variable_key": "untouched"},
            }
        )

        _run_log_action("delete_variable", request)

        assert session.scalar(select(Log).order_by(Log.id.desc())).team_name is None

    @conf_vars({("core", "multi_team"): "True"})
    def test_a_body_team_name_does_not_override_the_resource_team(self, session):
        """A patch moving ``team_var`` to another team is filed under the team that owns it."""
        self._create_resources_owned_by_a_team(session)
        request = _request(
            method="PATCH",
            path_params={"variable_key": "team_var"},
            body={"key": "team_var", "value": "1", "team_name": "other_team"},
            body_model=VariableBody,
        )

        _run_log_action("patch_variable", request)

        assert session.scalar(select(Log).order_by(Log.id.desc())).team_name == "payments"

    @conf_vars({("core", "multi_team"): "True"})
    def test_a_body_resource_does_not_set_the_team(self, session):
        self._create_resources_owned_by_a_team(session)
        request = _request(
            path_params={},
            body={"key": "k", "value": "v", "pool_name": "team_pool"},
            body_model=VariableBody,
        )

        _run_log_action("post_variable", request)

        assert session.scalar(select(Log).order_by(Log.id.desc())).team_name is None

    @pytest.mark.parametrize(
        ("event", "body", "body_model"),
        [
            pytest.param(
                "enqueue_connection_test",
                {"connection_id": "team_conn", "conn_type": "http"},
                ConnectionTestRequestBody,
                id="connection-test",
            ),
            pytest.param("post_pool", {"name": "team_pool", "slots": 1}, PoolBody, id="pool"),
            pytest.param("post_pool", {"pool": "team_pool", "slots": 1}, PoolBody, id="pool-by-field-name"),
            pytest.param("post_variable", {"key": "team_var", "value": "v"}, VariableBody, id="variable"),
        ],
    )
    @pytest.mark.parametrize(
        "team_name", [pytest.param("other_team", id="other-team"), pytest.param(None, id="no-team")]
    )
    @conf_vars({("core", "multi_team"): "True"})
    def test_a_create_naming_an_existing_resource_takes_its_team(
        self, session, event, body, body_model, team_name
    ):
        """A create naming a resource that already exists acts on it: it conflicts with it, or tests it."""
        self._create_resources_owned_by_a_team(session)
        request = _request(path_params={}, body={**body, "team_name": team_name}, body_model=body_model)

        _run_log_action(event, request)

        assert session.scalar(select(Log).order_by(Log.id.desc())).team_name == "payments"

    @conf_vars({("core", "multi_team"): "True"})
    def test_a_create_naming_an_existing_resource_without_a_team_takes_no_team(self, session):
        session.add(Pool(pool="shared_pool", slots=1, include_deferred=False, team_name=None))
        session.commit()
        request = _request(
            path_params={},
            body={"name": "shared_pool", "slots": 1, "team_name": "other_team"},
            body_model=PoolBody,
        )

        _run_log_action("post_pool", request)

        assert session.scalar(select(Log).order_by(Log.id.desc())).team_name is None


class TestActionLoggingDagScope:
    """``dag_id``/``task_id``/``run_id`` scope an audit row to a Dag, so a query parameter must not
    set them: a query filter must not file an unrelated write (a connection, a variable) among a
    Dag's audit rows, which the per-Dag audit endpoints then expose to anyone who can read that Dag.

    Scoping from the route path and the request body is unchanged, and stays covered by the endpoint
    tests -- ``test_favorite_dag`` for a path-named dag_id, ``test_create_backfill`` for a body-named
    one.
    """

    def test_query_param_dag_id_does_not_scope_the_row(self):
        # POST /connections?dag_id=victim_dag must not land the connection write among victim_dag's rows.
        logged = _logged_row(event="post_connection", query_string=b"dag_id=victim_dag")
        assert logged.dag_id is None

    def test_query_param_task_id_and_run_id_do_not_scope_the_row(self):
        logged = _logged_row(event="post_connection", query_string=b"task_id=t1&run_id=r1")
        assert logged.task_id is None
        assert logged.run_id is None

    def test_body_does_not_scope_the_row_of_a_route_declaring_no_body(self):
        # DELETE /variables/{variable_key} with a JSON body must not land the delete among a Dag's rows.
        logged = _logged_row(
            event="delete_variable",
            path_params={"variable_key": "some_key"},
            body={"dag_id": "victim_dag", "task_id": "t1", "run_id": "r1"},
        )
        assert (logged.dag_id, logged.task_id, logged.run_id) == (None, None, None)

    def test_path_takes_precedence_over_the_body(self):
        logged = _logged_row(
            event="patch_dag",
            path_params={"dag_id": "target_dag"},
            body={"dag_id": "victim_dag"},
            body_model=BackfillPostBody,
        )
        assert logged.dag_id == "target_dag"

    def test_path_dag_run_id_takes_precedence_over_a_body_run_id(self):
        logged = _logged_row(
            event="patch_dag_run",
            path_params={"dag_id": "target_dag", "dag_run_id": "target_run"},
            body={"run_id": "other_run"},
            body_model=ClearPartitionsBody,
        )
        assert logged.run_id == "target_run"

    def test_a_body_field_the_route_does_not_declare_does_not_scope_the_row(self):
        # The row is written before the route rejects the field with a 422.
        logged = _logged_row(
            event="trigger_dag_run",
            path_params={"dag_id": "target_dag"},
            body={"dag_run_id": "target_run", "run_id": "other_run", "task_id": "other_task"},
            body_model=TriggerDAGRunPostBody,
        )
        assert (logged.run_id, logged.task_id) == ("target_run", None)


class TestActionLoggingUnparsableBody:
    """
    An unparsable body is logged as an access with no body, never raised.

    The dependency runs before the route, so it must never fail the request. On a route
    declaring no body it is the only thing that parses one, where an error became a 500.
    """

    @staticmethod
    def _request(body: bytes) -> Request:
        async def receive():
            return {"type": "http.request", "body": body, "more_body": False}

        return Request(
            {
                "type": "http",
                "method": "DELETE",
                "headers": [(b"content-type", b"application/json")],
                "query_string": b"",
                "path_params": {},
            },
            receive=receive,
        )

    @pytest.mark.parametrize(
        "body",
        [
            pytest.param(b"{bad", id="malformed_json"),
            pytest.param(b'{"a": ', id="truncated_json"),
            pytest.param(b'"\xff"', id="invalid_utf8_in_string"),
            pytest.param(b"\xff\xfe\xfd", id="invalid_utf8_bare"),
        ],
    )
    def test_the_access_is_logged_with_no_body(self, body):
        session = MagicMock(spec=AsyncSession)

        asyncio.run(
            action_logging(event="test_event")(
                request=self._request(body), session=session, user=MagicMock(spec=BaseUser)
            )
        )

        (logged,) = session.add.call_args.args
        assert logged.event == "test_event"


def _has_body_params(dependant: Dependant) -> bool:
    """Return True if the dependant or any of its sub-dependencies declares a body parameter."""
    return bool(dependant.body_params) or any(_has_body_params(dep) for dep in dependant.dependencies)


def _bodyless_action_logging_routes(app) -> list[tuple[str, str]]:
    """Every ``action_logging`` route that declares no request body of its own."""
    found = set()

    def _collect(route):
        uses_logging = any(
            getattr(dep.call, "__qualname__", "").startswith("action_logging")
            for dep in route.dependant.dependencies
        )
        if not uses_logging:
            return
        if _has_body_params(route.dependant):
            return
        for method in route.methods or []:
            found.add((method, route.path))

    for route in iter_api_routes(app.routes):
        _collect(route)
    for mount in app.routes:
        for sub in iter_api_routes(getattr(getattr(mount, "app", None), "routes", []) or []):
            _collect(sub)
    return sorted(found)


@pytest.mark.db_test
class TestNoActionLoggingRouteRejectsAnUnparsableBody:
    """
    No route may turn an unparsable body into a 500, asserted across all of them.

    Three earlier fixes to this line each patched the shape just reported -- an empty body
    (#49035), a list (#62354), then non-dict bodies again -- each covered by a test naming that
    report's endpoint. Enumerating routes from the app, over every shape that makes
    ``json.loads`` raise, is what makes the next one fail here instead of in production.
    """

    # One per exception type: JSONDecodeError, UnicodeDecodeError, bare ValueError
    # (int_max_str_digits) and RecursionError.
    PAYLOADS = {
        "malformed": b"{bad",
        "invalid_utf8": b"\xff\xfe\xfd",
        "oversized_int": b"9" * 4301,
        "deeply_nested": b"[" * 10000 + b"]" * 10000,
    }

    # Authorized before ``action_logging`` and rejected on the placeholder path value, so it never
    # reaches the parse. Listed rather than skipped, since it must still not 500.
    REJECTED_BEFORE_LOGGING = {("PUT", "/api/v2/parseDagFile/{file_token}")}

    @pytest.mark.parametrize("payload_name", list(PAYLOADS))
    def test_every_bodyless_route_tolerates_it(self, test_client, session, payload_name):
        routes = _bodyless_action_logging_routes(test_client.app)
        assert routes, "found no bodyless action_logging routes, so this would pass vacuously"

        failures = []
        for method, path in routes:
            url = re.sub(r"\{[^}]+\}", "does-not-exist", path)
            session.execute(delete(Log))
            session.commit()
            try:
                response = test_client.request(
                    method,
                    url,
                    content=self.PAYLOADS[payload_name],
                    headers={"Content-Type": "application/json"},
                )
            except BaseException as exc:
                # The client re-raises server exceptions (anyio may group them), so catch per
                # route to report every offender instead of stopping at the first.
                failures.append(f"{method} {path} -> raised {type(exc).__name__}")
                continue
            if response.status_code == 500:
                failures.append(f"{method} {path} -> 500")
                continue
            # A route rejected by an earlier dependency never reached the parse, so requiring its
            # audit row keeps it from passing vacuously -- one of them silently did.
            if (method, path) in self.REJECTED_BEFORE_LOGGING:
                continue
            if not session.scalar(select(func.count()).select_from(Log)):
                failures.append(f"{method} {path} -> {response.status_code} but wrote no audit row")

        assert not failures, f"an unparsable body ({payload_name}) must not fail these routes:\n" + "\n".join(
            failures
        )


@pytest.mark.db_test
class TestActionLoggingAddressedAttempt:
    """A request naming one task instance records the attempt it acted on, so that attempt's events list it."""

    def teardown_method(self):
        clear_db_logs()
        clear_db_runs()

    @pytest.fixture
    def task_instances(self, dag_maker, session):
        with dag_maker("audit_dag", serialized=True):
            EmptyOperator(task_id="plain")
            MockOperator.partial(task_id="mapped").expand(arg2=[1, 2])
        dag_run = dag_maker.create_dagrun(run_id="audit_run")
        return {(ti.task_id, ti.region_index): ti for ti in dag_run.get_task_instances(session=session)}

    @staticmethod
    def _route_declaring_the_coordinates() -> APIRoute:
        """Return a route that reads the coordinates from its query, as the HITL detail update does."""

        async def endpoint(
            map_index: int = -1, region_id: UUID | None = None, region_index: int | None = None
        ): ...

        return APIRoute("/", endpoint, methods=["PATCH"])

    def _log_action(self, session, path_params, query_string=b"", route=None):
        request = Request(
            {
                "type": "http",
                "method": "PATCH",
                "headers": [],
                "query_string": query_string,
                "path_params": {"dag_id": "audit_dag", "dag_run_id": "audit_run", **path_params},
                "route": route or self._route_declaring_the_coordinates(),
            }
        )
        _run_log_action("patch_task_instance", request)
        return session.scalar(select(Log).order_by(Log.id.desc()))

    @pytest.mark.parametrize(
        ("path_params", "query", "addressed"),
        [
            pytest.param({"task_id": "plain"}, "", ("plain", -1), id="unmapped"),
            pytest.param({"task_id": "mapped", "map_index": "1"}, "", ("mapped", 1), id="map-index"),
            pytest.param({"task_id": "mapped"}, "region_index=0", ("mapped", 0), id="region"),
        ],
    )
    def test_records_the_attempt_of_the_addressed_task_instance(
        self, session, task_instances, path_params, query, addressed
    ):
        target = task_instances[addressed]
        if query:
            query = f"region_id={target.region_id}&{query}"

        logged = self._log_action(session, path_params, query.encode())

        assert logged.task_instance_id == target.id
        assert logged.map_index == addressed[1]

    @pytest.mark.parametrize(
        "path_params",
        [
            pytest.param({}, id="bulk"),
            pytest.param({"task_id": "mapped"}, id="ambiguous"),
            pytest.param({"task_id": "plain", "map_index": "not-a-number"}, id="malformed"),
        ],
    )
    def test_names_no_attempt_unless_exactly_one_task_instance_is_addressed(
        self, session, task_instances, path_params
    ):
        assert self._log_action(session, path_params).task_instance_id is None

    def test_a_query_param_the_route_does_not_declare_does_not_address_an_attempt(
        self, session, task_instances
    ):
        """The route ignores ``map_index`` here, so it acts on no single attempt of the mapped task."""
        logged = self._log_action(
            session, {"task_id": "mapped"}, b"map_index=1", route=_route_declaring(PatchTaskInstanceBody)
        )

        assert logged.task_instance_id is None

    def test_a_body_field_the_route_does_not_declare_does_not_override_the_path(
        self, session, task_instances
    ):
        request = _request(
            method="PATCH",
            path_params={
                "dag_id": "audit_dag",
                "dag_run_id": "audit_run",
                "task_id": "mapped",
                "map_index": "1",
            },
            body={"new_state": "success", "map_index": 0},
            body_model=PatchTaskInstanceBody,
        )

        _run_log_action("patch_task_instance", request)

        assert (
            session.scalar(select(Log).order_by(Log.id.desc())).task_instance_id
            == task_instances[("mapped", 1)].id
        )


@pytest.mark.db_test
class TestActionLoggingPasswordParams:
    def teardown_method(self):
        clear_db_logs()
        clear_db_runs()
        clear_db_assets()
        clear_db_dags()

    @staticmethod
    def _post_request(*, path_params: dict | None = None, body: dict) -> Request:
        async def receive():
            return {"type": "http.request", "body": json.dumps(body).encode(), "more_body": False}

        return Request(
            {
                "type": "http",
                "method": "POST",
                "headers": [(b"content-type", b"application/json")],
                "query_string": b"",
                "path_params": path_params or {},
                "route": MagicMock(spec=APIRoute, body_field=sentinel.body_field),
            },
            receive=receive,
        )

    @staticmethod
    def _last_log_extra(session) -> dict:
        logged = session.scalar(select(Log).order_by(Log.id.desc()))
        assert logged is not None
        return json.loads(logged.extra)

    def test_trigger_dag_run_masks_password_params(self, session, dag_maker):
        with dag_maker(
            "audit_password_dag",
            serialized=True,
            params={
                "one_time_code": Param("default", type="string", format="password"),
                "empty_secret": Param("default", type="string", format="password"),
                "null_secret": Param(None, type=["string", "null"], format="password"),
                "note": Param("plain", type="string"),
            },
        ):
            EmptyOperator(task_id="task_1")

        _run_log_action(
            "trigger_dag_run",
            self._post_request(
                path_params={"dag_id": "audit_password_dag"},
                body={
                    "conf": {
                        "one_time_code": "s3cr3t-code",
                        "empty_secret": "",
                        "null_secret": None,
                        "note": "hello",
                    }
                },
            ),
        )

        extra = self._last_log_extra(session)
        assert extra["conf"] == {
            "one_time_code": "***",
            "empty_secret": "",
            "null_secret": None,
            "note": "hello",
        }
        assert "s3cr3t-code" not in json.dumps(extra)

    def test_create_backfill_masks_password_params_using_body_dag_id(self, session, dag_maker):
        with dag_maker(
            "audit_backfill_password_dag",
            serialized=True,
            params={
                "one_time_code": Param("default", type="string", format="password"),
                "note": Param("plain", type="string"),
            },
        ):
            EmptyOperator(task_id="task_1")

        _run_log_action(
            "create_backfill",
            self._post_request(
                body={
                    "dag_id": "audit_backfill_password_dag",
                    "dag_run_conf": {"one_time_code": "s3cr3t-backfill", "note": "keep"},
                }
            ),
        )

        extra = self._last_log_extra(session)
        assert extra["dag_run_conf"] == {"one_time_code": "***", "note": "keep"}
        assert "s3cr3t-backfill" not in json.dumps(extra)

    @pytest.mark.parametrize(
        ("bundle_version", "expected_value"),
        [
            pytest.param("v1", "***", id="password-version"),
            pytest.param("v2", "versioned-value", id="plain-version"),
        ],
    )
    def test_trigger_dag_run_uses_requested_bundle_version_schema(
        self, session, dag_maker, bundle_version, expected_value
    ):
        with dag_maker(
            "audit_versioned_password_dag",
            serialized=True,
            bundle_version="v1",
            params={"one_time_code": Param("default", type="string", format="password")},
        ):
            EmptyOperator(task_id="task_1")
        v1 = session.scalar(
            select(DagVersion)
            .where(DagVersion.dag_id == "audit_versioned_password_dag")
            .order_by(DagVersion.version_number.desc())
        )
        v1.bundle_version = "v1"
        session.commit()

        with dag_maker(
            "audit_versioned_password_dag",
            serialized=True,
            bundle_version="v2",
            params={"one_time_code": Param("default", type="string")},
        ):
            EmptyOperator(task_id="task_1")
        v2 = session.scalar(
            select(DagVersion)
            .where(DagVersion.dag_id == "audit_versioned_password_dag")
            .order_by(DagVersion.version_number.desc())
        )
        v2.bundle_version = "v2"
        session.commit()

        _run_log_action(
            "trigger_dag_run",
            self._post_request(
                path_params={"dag_id": "audit_versioned_password_dag"},
                body={"bundle_version": bundle_version, "conf": {"one_time_code": "versioned-value"}},
            ),
        )

        assert self._last_log_extra(session)["conf"]["one_time_code"] == expected_value

    def test_trigger_dag_run_unknown_bundle_version_falls_back_to_latest(self, session, dag_maker):
        with dag_maker(
            "audit_fallback_password_dag",
            serialized=True,
            params={"one_time_code": Param("default", type="string", format="password")},
        ):
            EmptyOperator(task_id="task_1")

        _run_log_action(
            "trigger_dag_run",
            self._post_request(
                path_params={"dag_id": "audit_fallback_password_dag"},
                body={"bundle_version": "missing-version", "conf": {"one_time_code": "s3cr3t-fallback"}},
            ),
        )

        assert self._last_log_extra(session)["conf"]["one_time_code"] == "***"

    @pytest.mark.enable_redact
    def test_missing_dag_or_serialized_dag_keeps_key_name_redaction(self, session, dag_maker):
        _run_log_action(
            "trigger_dag_run",
            self._post_request(
                path_params={"dag_id": "does_not_exist"},
                body={"conf": {"api_key": "sensitive", "note": "visible"}},
            ),
        )
        assert self._last_log_extra(session)["conf"] == {"api_key": "***", "note": "visible"}

        with dag_maker(
            "audit_unserialized_dag",
            serialized=True,
            params={"one_time_code": Param("default", type="string", format="password")},
        ):
            EmptyOperator(task_id="task_1")
        session.execute(
            delete(SerializedDagModel).where(SerializedDagModel.dag_id == "audit_unserialized_dag")
        )
        session.commit()

        _run_log_action(
            "trigger_dag_run",
            self._post_request(
                path_params={"dag_id": "audit_unserialized_dag"},
                body={"conf": {"api_key": "sensitive", "note": "visible"}},
            ),
        )
        assert self._last_log_extra(session)["conf"] == {"api_key": "***", "note": "visible"}

    @pytest.mark.parametrize(
        "conf_value",
        [
            pytest.param({}, id="empty"),
            pytest.param(None, id="none"),
            pytest.param("not-a-dict", id="string"),
        ],
    )
    @patch("airflow.api_fastapi.logging.decorators._get_password_conf_keys", autospec=True)
    def test_empty_or_non_dict_conf_skips_dag_version_lookup(self, mock_get_keys, conf_value):
        session = MagicMock(spec=AsyncSession)
        asyncio.run(
            action_logging(event="trigger_dag_run")(
                request=self._post_request(
                    path_params={"dag_id": "audit_password_dag"},
                    body={"conf": conf_value},
                ),
                session=session,
                user=None,
            )
        )
        mock_get_keys.assert_not_awaited()

    def test_materialize_asset_masks_password_params(self, session, dag_maker):
        asset = Asset(uri="s3://bucket/audit-password-asset")
        with dag_maker(
            "audit_asset_password_dag",
            serialized=True,
            params={
                "one_time_code": Param("default", type="string", format="password"),
                "note": Param("plain", type="string"),
            },
        ):
            EmptyOperator(task_id="task_1", outlets=[asset])
        asset_model = session.scalar(select(AssetModel).where(AssetModel.uri == asset.uri))
        assert asset_model is not None

        _run_log_action(
            "materialize_asset",
            self._post_request(
                path_params={"asset_id": str(asset_model.id)},
                body={
                    "dag_id": "ignored_body_dag",
                    "conf": {"one_time_code": "s3cr3t-asset", "note": "keep"},
                },
            ),
        )

        extra = self._last_log_extra(session)
        assert extra["conf"] == {"one_time_code": "***", "note": "keep"}
        assert "s3cr3t-asset" not in json.dumps(extra)

    def test_materialize_asset_masks_all_conf_when_multiple_dags_share_asset(self, session, dag_maker):
        asset = Asset(uri="s3://bucket/audit-shared-asset")
        with dag_maker("audit_shared_asset_dag_1", serialized=True):
            EmptyOperator(task_id="task_1", outlets=[asset])
        with dag_maker("audit_shared_asset_dag_2", serialized=True):
            EmptyOperator(task_id="task_1", outlets=[asset])
        asset_model = session.scalar(select(AssetModel).where(AssetModel.uri == asset.uri))
        assert asset_model is not None

        _run_log_action(
            "materialize_asset",
            self._post_request(
                path_params={"asset_id": str(asset_model.id)},
                body={"conf": {"one_time_code": "s3cr3t-shared", "empty": "", "null_val": None}},
            ),
        )

        assert self._last_log_extra(session)["conf"] == {
            "one_time_code": "***",
            "empty": "",
            "null_val": None,
        }

    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        "asset_id",
        [
            pytest.param("999999", id="unknown"),
            pytest.param("not-an-int", id="non-numeric"),
            pytest.param(None, id="missing"),
            pytest.param(True, id="bool"),
        ],
    )
    def test_materialize_asset_unresolved_asset_keeps_key_name_redaction(self, session, asset_id):
        path_params = {} if asset_id is None else {"asset_id": asset_id}
        _run_log_action(
            "materialize_asset",
            self._post_request(
                path_params=path_params,
                body={"conf": {"api_key": "sensitive", "note": "visible"}},
            ),
        )

        assert self._last_log_extra(session)["conf"] == {"api_key": "***", "note": "visible"}

    @pytest.mark.enable_redact
    def test_create_backfill_without_dag_id_keeps_key_name_redaction(self, session):
        _run_log_action(
            "create_backfill",
            self._post_request(body={"dag_run_conf": {"api_key": "sensitive", "note": "visible"}}),
        )

        assert self._last_log_extra(session)["dag_run_conf"] == {"api_key": "***", "note": "visible"}

    def test_api_routes_mask_password_params_in_audit_log(self, test_client, session, dag_maker):
        asset = Asset(uri="s3://bucket/audit-route-password-asset")
        with dag_maker(
            "audit_route_password_dag",
            schedule="@daily",
            serialized=True,
            params={"one_time_code": Param("default", type="string", format="password")},
        ):
            EmptyOperator(task_id="task_1", outlets=[asset])
        asset_model = session.scalar(select(AssetModel).where(AssetModel.uri == asset.uri))
        assert asset_model is not None

        trigger_resp = test_client.post(
            "/api/v2/dags/audit_route_password_dag/dagRuns",
            json={"logical_date": "2026-01-01T00:00:00Z", "conf": {"one_time_code": "s3cr3t-trigger"}},
        )
        assert trigger_resp.status_code == 200
        assert self._last_log_extra(session)["conf"]["one_time_code"] == "***"

        materialize_resp = test_client.post(
            f"/api/v2/assets/{asset_model.id}/materialize",
            json={"conf": {"one_time_code": "s3cr3t-materialize"}},
        )
        assert materialize_resp.status_code == 200
        assert self._last_log_extra(session)["conf"]["one_time_code"] == "***"

        backfill_resp = test_client.post(
            "/api/v2/backfills",
            json={
                "dag_id": "audit_route_password_dag",
                "from_date": "2026-01-02T00:00:00Z",
                "to_date": "2026-01-03T00:00:00Z",
                "dag_run_conf": {"one_time_code": "s3cr3t-backfill"},
            },
        )
        assert backfill_resp.status_code == 200
        assert self._last_log_extra(session)["dag_run_conf"]["one_time_code"] == "***"
