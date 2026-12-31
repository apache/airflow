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
from unittest import mock

import pytest
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.routing import Mount
from sqlalchemy import delete, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from airflow.api_fastapi.execution_api.security import get_team_name_dep
from airflow.models.team import Team
from airflow.models.variable import Variable
from airflow.process_context import force_server_context

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_variables

pytestmark = pytest.mark.db_test


# Sent percent-encoded, as the Task SDK client does, so the client does not collapse the dot segments.
DOT_SEGMENT_KEYS = [
    pytest.param("..%2Fconfig%2Fsecret", id="parent"),
    pytest.param("a%2F..%2F..%2Fconfig", id="parent-after-a-segment"),
    pytest.param("%2E%2Fkey", id="current"),
    pytest.param("%2E%2E", id="parent-alone"),
]


@pytest.fixture(autouse=True)
def setup_method():
    clear_db_variables()
    yield
    clear_db_variables()


@pytest.fixture
def access_denied(client):
    from airflow.api_fastapi.execution_api.routes.variables import has_variable_access
    from airflow.api_fastapi.execution_api.security import CurrentTIToken

    last_route = client.app.routes[-1]
    assert isinstance(last_route, Mount)
    assert isinstance(last_route.app, FastAPI)
    exec_app = last_route.app

    async def _(request: Request, variable_key: str, token=CurrentTIToken):
        await has_variable_access(request, variable_key, token)
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "reason": "access_denied",
            },
        )

    exec_app.dependency_overrides[has_variable_access] = _

    yield

    exec_app.dependency_overrides = {}


class TestGetVariable:
    @mock.patch(
        "airflow.api_fastapi.execution_api.routes.variables.resolve_variable",
        autospec=True,
    )
    def test_variable_get_awaits_resolver_with_team_and_session(self, resolve_variable, client, exec_app):
        exec_app.dependency_overrides[get_team_name_dep] = lambda: "analytics"
        resolve_variable.return_value = "value"

        try:
            with conf_vars({("core", "multi_team"): "True"}):
                response = client.get("/execution/variables/key")
        finally:
            exec_app.dependency_overrides.pop(get_team_name_dep)

        assert response.status_code == 200
        resolve_variable.assert_awaited_once()
        assert resolve_variable.call_args.args == ("key",)
        assert resolve_variable.call_args.kwargs["team_name"] == "analytics"
        assert isinstance(resolve_variable.call_args.kwargs["session"], AsyncSession)

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            ("var1", "value"),
            ("var2/with_slash", "slash_value"),
        ],
    )
    def test_variable_get_from_db(self, client, session, key, value):
        Variable.set(key=key, value=value, session=session)
        session.commit()

        response = client.get(f"/execution/variables/{key}")

        assert response.status_code == 200
        assert response.json() == {"key": key, "value": value}

        # Remove connection
        Variable.delete(key=key, session=session)
        session.commit()

    @mock.patch.dict(
        "os.environ",
        {"AIRFLOW_VAR_KEY1": "VALUE"},
    )
    def test_variable_get_from_env_var(self, client, session):
        response = client.get("/execution/variables/key1")

        assert response.status_code == 200
        assert response.json() == {"key": "key1", "value": "VALUE"}

    @mock.patch.dict("os.environ", {"AIRFLOW_VAR_KEY1": "VALUE"})
    @mock.patch.dict(
        "sys.modules",
        {"airflow.sdk.execution_time.task_runner": mock.Mock(spec=["SUPERVISOR_COMMS"])},
    )
    @mock.patch(
        "airflow.sdk.Variable.get",
        side_effect=AssertionError(
            "Execution API should not route through Task SDK Variable.get in server context"
        ),
    )
    def test_variable_get_uses_server_path_when_supervisor_comms_exists(self, mock_sdk_get, client):
        with force_server_context():
            response = client.get("/execution/variables/key1")

        assert response.status_code == 200
        assert response.json() == {"key": "key1", "value": "VALUE"}

    @pytest.mark.parametrize(
        "key",
        [
            "non_existent_var",
            "non/existent/slash/var",
        ],
    )
    def test_variable_get_not_found(self, client, key):
        response = client.get(f"/execution/variables/{key}")

        assert response.status_code == 404
        assert response.json() == {
            "detail": {
                "message": f"Variable with key '{key}' not found",
                "reason": "not_found",
            }
        }

    @pytest.mark.parametrize("encoded_key", DOT_SEGMENT_KEYS)
    @mock.patch(
        "airflow.api_fastapi.execution_api.routes.variables.resolve_variable",
        autospec=True,
    )
    def test_variable_get_rejects_dot_segments(self, resolve_variable, client, encoded_key):
        response = client.get(f"/execution/variables/{encoded_key}")

        assert response.status_code == 422
        assert (
            response.json()["detail"][0]["msg"] == "Value error, must not contain '.' or '..' path segments"
        )
        resolve_variable.assert_not_awaited()

    @pytest.mark.usefixtures("access_denied")
    def test_variable_get_access_denied(self, client, caplog):
        with caplog.at_level(logging.DEBUG):
            response = client.get("/execution/variables/key1")

        # Assert response status code and detail for access denied
        assert response.status_code == 403
        assert response.json() == {
            "detail": {
                "reason": "access_denied",
            }
        }

        assert any(msg.startswith("Checking read access for task instance") for msg in caplog.messages)


class TestPutVariable:
    @pytest.mark.parametrize(
        ("key", "payload"),
        [
            pytest.param("var_create", {"value": "{}", "description": "description"}, id="valid-payload"),
            pytest.param("var_create", {"value": "{}"}, id="missing-description"),
            pytest.param(
                "var_create/with_slash",
                {"value": "slash_value", "description": "Variable with slash"},
                id="slash-key",
            ),
        ],
    )
    def test_should_create_variable(self, client, key, payload, session):
        response = client.put(
            f"/execution/variables/{key}",
            json=payload,
        )
        assert response.status_code == 201, response.json()
        assert response.json()["message"] == "Variable successfully set"

        var_from_db = session.scalars(select(Variable).where(Variable.key == key)).first()
        assert var_from_db is not None
        assert var_from_db.key == key
        assert var_from_db.val == payload["value"]
        if "description" in payload:
            assert var_from_db.description == payload["description"]

    @mock.patch.dict(
        "sys.modules",
        {"airflow.sdk.execution_time.task_runner": mock.Mock(spec=["SUPERVISOR_COMMS"])},
    )
    @mock.patch(
        "airflow.sdk.Variable.set",
        side_effect=AssertionError(
            "Execution API should not route through Task SDK Variable.set in server context"
        ),
    )
    def test_variable_put_uses_server_path_when_supervisor_comms_exists(self, mock_sdk_set, client, session):
        with force_server_context():
            response = client.put("/execution/variables/var_server_only", json={"value": "server_value"})

        assert response.status_code == 201
        assert response.json()["message"] == "Variable successfully set"
        var_from_db = session.scalars(select(Variable).where(Variable.key == "var_server_only")).first()
        assert var_from_db is not None
        assert var_from_db.val == "server_value"

    @pytest.mark.parametrize(
        ("key", "payload", "error_type"),
        [
            pytest.param(
                "", {"value": "{}", "description": "description"}, "string_too_short", id="missing-key"
            ),
            pytest.param("var_create", {"description": "description"}, "missing", id="missing-value"),
        ],
    )
    def test_variable_missing_mandatory_fields(self, client, key, payload, error_type, session):
        response = client.put(
            f"/execution/variables/{key}",
            json=payload,
        )
        assert response.status_code == 422
        assert response.json()["detail"][0]["type"] == error_type
        if error_type == "missing":
            assert response.json()["detail"][0]["msg"] == "Field required"

    @pytest.mark.parametrize(
        ("key", "payload"),
        [
            pytest.param("key", {"key": "key", "value": "{}", "description": "description"}, id="adding-key"),
            pytest.param(
                "key", {"type": "PutVariable", "value": "{}", "description": "description"}, id="adding-type"
            ),
            pytest.param(
                "key",
                {"value": "{}", "description": "description", "lorem": "ipsum", "foo": "bar"},
                id="adding-extra-fields",
            ),
        ],
    )
    def test_variable_adding_extra_fields(self, client, key, payload, session):
        response = client.put(
            f"/execution/variables/{key}",
            json=payload,
        )
        assert response.status_code == 422
        assert response.json()["detail"][0]["type"] == "extra_forbidden"
        assert response.json()["detail"][0]["msg"] == "Extra inputs are not permitted"

    @pytest.mark.parametrize(
        "key",
        [
            "var_create",
            "var_create/with_slash",
        ],
    )
    def test_overwriting_existing_variable(self, client, session, key):
        Variable.set(key=key, value="value", session=session)
        session.commit()

        payload = {"value": "new_value"}
        response = client.put(
            f"/execution/variables/{key}",
            json=payload,
        )
        assert response.status_code == 201
        assert response.json()["message"] == "Variable successfully set"
        # variable should have been updated to the new value
        var_from_db = session.scalars(select(Variable).where(Variable.key == key)).first()
        assert var_from_db is not None
        assert var_from_db.key == key
        assert var_from_db.val == payload["value"]

    @pytest.mark.usefixtures("access_denied")
    def test_post_variable_access_denied(self, client, caplog):
        with caplog.at_level(logging.DEBUG):
            key = "var_create"
            payload = {"value": "{}"}
            response = client.put(
                f"/execution/variables/{key}",
                json=payload,
            )

        # Assert response status code and detail for access denied
        assert response.status_code == 403
        assert response.json() == {
            "detail": {
                "reason": "access_denied",
            }
        }
        assert any(msg.startswith("Checking write access for task instance") for msg in caplog.messages)

    def test_variable_put_rejects_dot_segments(self, client, session):
        response = client.put("/execution/variables/..%2Fescaped", json={"value": "value"})

        assert response.status_code == 422
        assert (
            response.json()["detail"][0]["msg"] == "Value error, must not contain '.' or '..' path segments"
        )
        assert session.scalars(select(Variable)).all() == []


class TestPutVariableTeamIsolation:
    KEY = "team_var"
    URL = f"/execution/variables/{KEY}"

    @pytest.fixture(autouse=True)
    def teams(self, session):
        session.add_all([Team(name="team_a"), Team(name="team_b")])
        session.commit()
        yield
        session.rollback()
        session.execute(delete(Team).where(Team.name.in_(["team_a", "team_b"])))
        session.commit()

    @pytest.fixture
    def put_as_team(self, client, exec_app):
        def _put(team_name):
            exec_app.dependency_overrides[get_team_name_dep] = lambda: team_name
            with conf_vars({("core", "multi_team"): "True"}):
                return client.put(self.URL, json={"value": "new", "description": "new"})

        yield _put
        exec_app.dependency_overrides.pop(get_team_name_dep, None)

    def _create_variable(self, session, team_name):
        session.add(Variable(key=self.KEY, val="old", description="old", team_name=team_name))
        session.commit()

    def _assert_variable(self, session, value, team_name):
        session.expire_all()
        variable = session.scalar(select(Variable).where(Variable.key == self.KEY))
        assert (variable.val, variable.description, variable.team_name) == (value, value, team_name)

    @pytest.mark.parametrize("team_name", ["team_a", None])
    def test_creates_variable_for_caller_team(self, put_as_team, session, team_name):
        response = put_as_team(team_name)

        assert response.status_code == 201
        self._assert_variable(session, "new", team_name)

    @pytest.mark.parametrize("team_name", ["team_a", None])
    def test_overwrites_variable_with_same_owner(self, put_as_team, session, team_name):
        self._create_variable(session, team_name)

        response = put_as_team(team_name)

        assert response.status_code == 201
        self._assert_variable(session, "new", team_name)

    @pytest.mark.parametrize(
        ("caller", "owner"),
        [
            pytest.param("team_b", "team_a", id="other-team"),
            pytest.param("team_b", None, id="global-variable"),
            pytest.param(None, "team_a", id="teamless-caller"),
        ],
    )
    def test_rejects_overwrite_of_variable_with_other_owner(self, put_as_team, session, caller, owner):
        self._create_variable(session, owner)

        response = put_as_team(caller)

        assert response.status_code == 403
        assert response.json()["detail"]["reason"] == "access_denied"
        self._assert_variable(session, "old", owner)

    def test_concurrent_insert_by_same_team_is_updated(self, session):
        begin_nested = session.begin_nested

        def insert_competing_row():
            session.execute(
                insert(Variable).values(key=self.KEY, val="old", is_encrypted=False, team_name="team_a")
            )
            return begin_nested()

        with (
            conf_vars({("core", "multi_team"): "True"}),
            mock.patch.object(session, "begin_nested", autospec=True, side_effect=insert_competing_row),
        ):
            Variable.set(
                key=self.KEY,
                value="new",
                description="new",
                team_name="team_a",
                session=session,
                enforce_team_ownership=True,
            )

        self._assert_variable(session, "new", "team_a")

    def test_overwrite_ignores_owner_without_multi_team(self, client, session):
        self._create_variable(session, "team_a")

        with conf_vars({("core", "multi_team"): "False"}):
            response = client.put(self.URL, json={"value": "new", "description": "new"})

        assert response.status_code == 201
        self._assert_variable(session, "new", "team_a")


class TestGetVariableKeys:
    @pytest.mark.parametrize(
        ("prefix", "expected_keys"),
        [
            pytest.param(
                None,
                {"prod_db_url", "prod_api_key", "dev_debug", "prodXdb", "50%off", "50abc"},
                id="no-prefix",
            ),
            pytest.param("prod_", {"prod_db_url", "prod_api_key"}, id="underscore-is-literal"),
            pytest.param("50%", {"50%off"}, id="percent-is-literal"),
            pytest.param("staging_", set(), id="no-match"),
        ],
    )
    def test_get_variable_keys(self, client, session, prefix, expected_keys):
        Variable.set(key="prod_db_url", value="postgres://...", session=session)
        Variable.set(key="prod_api_key", value="secret", session=session)
        Variable.set(key="dev_debug", value="true", session=session)
        Variable.set(key="prodXdb", value="x", session=session)
        Variable.set(key="50%off", value="x", session=session)
        Variable.set(key="50abc", value="x", session=session)
        session.commit()

        params = {"prefix": prefix} if prefix is not None else {}
        response = client.get("/execution/variables/keys", params=params)

        assert response.status_code == 200
        body = response.json()
        assert set(body["keys"]) == expected_keys
        assert body["total_entries"] == len(expected_keys)

    def test_get_variable_keys_empty_db(self, client):
        response = client.get("/execution/variables/keys")

        assert response.status_code == 200
        assert response.json() == {"keys": [], "total_entries": 0}

    def test_get_variable_keys_paginates_with_limit_and_offset(self, client, session):
        for i in range(5):
            Variable.set(key=f"k{i}", value=str(i), session=session)
        session.commit()

        first = client.get("/execution/variables/keys", params={"limit": 2, "offset": 0})
        second = client.get("/execution/variables/keys", params={"limit": 2, "offset": 2})
        third = client.get("/execution/variables/keys", params={"limit": 2, "offset": 4})

        # Order is stable (sorted by key) so pagination is deterministic.
        assert first.json() == {"keys": ["k0", "k1"], "total_entries": 5}
        assert second.json() == {"keys": ["k2", "k3"], "total_entries": 5}
        assert third.json() == {"keys": ["k4"], "total_entries": 5}

    @pytest.mark.parametrize(
        ("params", "expected_status"),
        [
            pytest.param({"limit": 0}, 422, id="limit-below-min"),
            pytest.param({"limit": 10_001}, 422, id="limit-above-max"),
            pytest.param({"offset": -1}, 422, id="offset-negative"),
        ],
    )
    def test_get_variable_keys_validates_pagination_bounds(self, client, params, expected_status):
        response = client.get("/execution/variables/keys", params=params)
        assert response.status_code == expected_status


class TestDeleteVariable:
    @pytest.mark.parametrize(
        ("keys_to_create", "key_to_delete"),
        [
            (["key1", "key2"], "key1"),
            (["key3/with_slash", "key4"], "key3/with_slash"),
        ],
    )
    def test_should_delete_variable(self, client, session, keys_to_create, key_to_delete):
        for i, key in enumerate(keys_to_create, 1):
            Variable.set(key=key, value=str(i))

        vars = session.scalars(select(Variable)).all()
        assert len(vars) == len(keys_to_create)

        response = client.delete(f"/execution/variables/{key_to_delete}")

        assert response.status_code == 204

        vars = session.scalars(select(Variable)).all()
        assert len(vars) == len(keys_to_create) - 1

    def test_should_not_delete_variable_with_dot_segments(self, client, session):
        Variable.set(key="../escaped", value="value")

        response = client.delete("/execution/variables/..%2Fescaped")

        assert response.status_code == 422
        assert (
            response.json()["detail"][0]["msg"] == "Value error, must not contain '.' or '..' path segments"
        )
        assert [var.key for var in session.scalars(select(Variable))] == ["../escaped"]

    def test_should_not_delete_variable(self, client, session):
        Variable.set(key="key", value="value")

        vars = session.scalars(select(Variable)).all()
        assert len(vars) == 1

        response = client.delete("/execution/variables/non_existent_key")

        assert response.status_code == 204

        vars = session.scalars(select(Variable)).all()
        assert len(vars) == 1

    def test_variable_delete_uses_server_path_when_supervisor_comms_exists(self, client, session):
        # Patched below, not by decorator: this setup must run before ``SUPERVISOR_COMMS`` is visible.
        Variable.set(key="var_server_delete", value="to_delete", session=session)
        session.commit()

        with (
            force_server_context(),
            mock.patch.dict(
                "sys.modules",
                {"airflow.sdk.execution_time.task_runner": mock.Mock(spec=["SUPERVISOR_COMMS"])},
            ),
            mock.patch(
                "airflow.sdk.Variable.delete",
                side_effect=AssertionError(
                    "Execution API should not route through Task SDK Variable.delete in server context"
                ),
            ),
        ):
            response = client.delete("/execution/variables/var_server_delete")

        assert response.status_code == 204
        session.expire_all()
        assert session.scalar(select(Variable).where(Variable.key == "var_server_delete")) is None
