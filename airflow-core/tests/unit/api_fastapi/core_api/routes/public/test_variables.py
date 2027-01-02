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
import json
from unittest import mock
from unittest.mock import ANY

import pytest
import time_machine
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from airflow.api_fastapi.core_api.datamodels.common import BulkBody
from airflow.api_fastapi.core_api.datamodels.variables import VariableBody
from airflow.api_fastapi.core_api.services.public.variables import BulkVariableService
from airflow.models.team import Team
from airflow.models.variable import Variable
from airflow.utils.session import NEW_SESSION, provide_session

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_teams, clear_db_variables
from tests_common.test_utils.logs import check_last_log

pytestmark = pytest.mark.db_test

TEST_VARIABLE_KEY = "test_variable_key"
TEST_VARIABLE_VALUE = "test_variable_value"
TEST_VARIABLE_DESCRIPTION = "Some description for the variable"


TEST_VARIABLE_KEY2 = "password"
TEST_VARIABLE_VALUE2 = "some_password"
TEST_VARIABLE_DESCRIPTION2 = "Some description for the password"


TEST_VARIABLE_KEY3 = "dictionary_password"
TEST_VARIABLE_VALUE3 = '{"password": "some_password"}'
TEST_VARIABLE_DESCRIPTION3 = "Some description for the variable"

TEST_VARIABLE_KEY5 = "nested_dictionary_variable"
TEST_VARIABLE_VALUE5 = '{"config": {"password": "some_password", "next": {"api_key": "some_api_key", "next_again": {"token": "some_token"}}}}'
TEST_VARIABLE_DESCRIPTION5 = "Variable with a nested sensitive key"

TEST_VARIABLE_KEY6 = "db_password"
TEST_VARIABLE_VALUE6 = '{"config": "actual_secret"}'
TEST_VARIABLE_DESCRIPTION6 = "Variable with a sensitive key name and JSON value with non-sensitive inner keys"

TEST_VARIABLE_KEY4 = "test_variable_key/with_slashes"
TEST_VARIABLE_VALUE4 = "test_variable_value"
TEST_VARIABLE_DESCRIPTION4 = "Some description for the variable"


TEST_VARIABLE_SEARCH_KEY = "test_variable_search_key"
TEST_VARIABLE_SEARCH_VALUE = "random search value"
TEST_VARIABLE_SEARCH_DESCRIPTION = "Some description for the variable"


@provide_session
def _create_variables(*, session: Session = NEW_SESSION) -> None:
    team = session.scalars(select(Team).where(Team.name == "test")).one()

    Variable.set(
        key=TEST_VARIABLE_KEY,
        value=TEST_VARIABLE_VALUE,
        description=TEST_VARIABLE_DESCRIPTION,
        session=session,
    )

    Variable.set(
        key=TEST_VARIABLE_KEY2,
        value=TEST_VARIABLE_VALUE2,
        description=TEST_VARIABLE_DESCRIPTION2,
        session=session,
    )

    Variable.set(
        key=TEST_VARIABLE_KEY3,
        value=TEST_VARIABLE_VALUE3,
        description=TEST_VARIABLE_DESCRIPTION3,
        session=session,
    )

    Variable.set(
        key=TEST_VARIABLE_KEY4,
        value=TEST_VARIABLE_VALUE4,
        description=TEST_VARIABLE_DESCRIPTION4,
        team_name=team.name,
        session=session,
    )

    Variable.set(
        key=TEST_VARIABLE_SEARCH_KEY,
        value=TEST_VARIABLE_SEARCH_VALUE,
        description=TEST_VARIABLE_SEARCH_DESCRIPTION,
        session=session,
    )

    Variable.set(
        key=TEST_VARIABLE_KEY5,
        value=TEST_VARIABLE_VALUE5,
        description=TEST_VARIABLE_DESCRIPTION5,
        session=session,
    )

    Variable.set(
        key=TEST_VARIABLE_KEY6,
        value=TEST_VARIABLE_VALUE6,
        description=TEST_VARIABLE_DESCRIPTION6,
        session=session,
    )


@provide_session
def _create_team(*, session: Session = NEW_SESSION) -> None:
    session.add(Team(name="test"))
    session.commit()


class TestVariableEndpoint:
    @pytest.fixture(autouse=True)
    def setup(self):
        clear_db_variables()
        with conf_vars({("core", "multi_team"): "True"}):
            yield

    def teardown_method(self):
        clear_db_variables()
        clear_db_teams()

    def create_variables(self):
        _create_team()
        _create_variables()


class TestDeleteVariable(TestVariableEndpoint):
    def test_delete_should_respond_204(self, test_client, session):
        self.create_variables()
        variables = session.scalars(select(Variable)).all()
        assert len(variables) == 7
        response = test_client.delete(f"/variables/{TEST_VARIABLE_KEY}")
        assert response.status_code == 204
        response = test_client.delete(f"/variables/{TEST_VARIABLE_KEY4}")
        assert response.status_code == 204
        variables = session.scalars(select(Variable)).all()
        assert len(variables) == 5
        check_last_log(session, dag_id=None, event="delete_variable", logical_date=None)

    def test_delete_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.delete(f"/variables/{TEST_VARIABLE_KEY}")
        assert response.status_code == 401

    def test_delete_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.delete(f"/variables/{TEST_VARIABLE_KEY}")
        assert response.status_code == 403

    def test_delete_should_respond_404(self, test_client):
        response = test_client.delete(f"/variables/{TEST_VARIABLE_KEY}")
        assert response.status_code == 404
        body = response.json()
        assert f"The Variable with key: `{TEST_VARIABLE_KEY}` was not found" == body["detail"]


class TestGetVariable(TestVariableEndpoint):
    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("key", "expected_response"),
        [
            (
                TEST_VARIABLE_KEY,
                {
                    "key": TEST_VARIABLE_KEY,
                    "value": TEST_VARIABLE_VALUE,
                    "description": TEST_VARIABLE_DESCRIPTION,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY2,
                {
                    "key": TEST_VARIABLE_KEY2,
                    "value": "***",
                    "description": TEST_VARIABLE_DESCRIPTION2,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY3,
                {
                    "key": TEST_VARIABLE_KEY3,
                    "value": '{"password": "***"}',
                    "description": TEST_VARIABLE_DESCRIPTION3,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY4,
                {
                    "key": TEST_VARIABLE_KEY4,
                    "value": TEST_VARIABLE_VALUE4,
                    "description": TEST_VARIABLE_DESCRIPTION4,
                    "is_encrypted": True,
                    "team_name": ANY,
                },
            ),
            (
                TEST_VARIABLE_SEARCH_KEY,
                {
                    "key": TEST_VARIABLE_SEARCH_KEY,
                    "value": TEST_VARIABLE_SEARCH_VALUE,
                    "description": TEST_VARIABLE_SEARCH_DESCRIPTION,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY5,
                {
                    "key": TEST_VARIABLE_KEY5,
                    "value": '{"config": {"password": "***", "next": {"api_key": "***", "next_again": {"token": "***"}}}}',
                    "description": TEST_VARIABLE_DESCRIPTION5,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY6,
                {
                    "key": TEST_VARIABLE_KEY6,
                    "value": '{"config": "***"}',
                    "description": TEST_VARIABLE_DESCRIPTION6,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
        ],
    )
    def test_get_should_respond_200(self, test_client, session, key, expected_response):
        self.create_variables()
        response = test_client.get(f"/variables/{key}")
        assert response.status_code == 200
        assert response.json() == {**expected_response, "updated_at": mock.ANY, "used_at": None}

    def test_get_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/variables/{TEST_VARIABLE_KEY}")
        assert response.status_code == 401

    def test_get_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/variables/{TEST_VARIABLE_KEY}")
        assert response.status_code == 403

    def test_get_should_respond_404(self, test_client):
        response = test_client.get(f"/variables/{TEST_VARIABLE_KEY}")
        assert response.status_code == 404
        body = response.json()
        assert f"The Variable with key: `{TEST_VARIABLE_KEY}` was not found" == body["detail"]

    def test_get_should_respond_200_with_null_value_when_decryption_fails(self, test_client, session):
        """
        Regression test for https://github.com/apache/airflow/pull/65452.

        If the stored value cannot be decrypted (for example after a Fernet key
        rotation) ``Variable.get_val`` returns ``None``. The endpoint must then
        respond with HTTP 200 and ``"value": null`` instead of failing with an
        HTTP 500 caused by response-schema validation.
        """
        from cryptography.fernet import InvalidToken

        self.create_variables()
        with mock.patch("airflow.models.variable.get_fernet") as mock_get_fernet:
            mock_get_fernet.return_value.decrypt.side_effect = InvalidToken
            response = test_client.get(f"/variables/{TEST_VARIABLE_KEY}")

        assert response.status_code == 200
        body = response.json()
        assert body == {
            "key": TEST_VARIABLE_KEY,
            "value": None,
            "description": TEST_VARIABLE_DESCRIPTION,
            "is_encrypted": True,
            "team_name": None,
            "updated_at": mock.ANY,
            "used_at": None,
        }


class TestGetVariables(TestVariableEndpoint):
    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("query_params", "expected_total_entries", "expected_keys"),
        [
            # Filters
            (
                {},
                7,
                [
                    TEST_VARIABLE_KEY,
                    TEST_VARIABLE_KEY2,
                    TEST_VARIABLE_KEY3,
                    TEST_VARIABLE_KEY4,
                    TEST_VARIABLE_SEARCH_KEY,
                    TEST_VARIABLE_KEY5,
                    TEST_VARIABLE_KEY6,
                ],
            ),
            ({"limit": 1}, 7, [TEST_VARIABLE_KEY]),
            ({"limit": 1, "offset": 1}, 7, [TEST_VARIABLE_KEY2]),
            # Sort
            (
                {"order_by": "id"},
                7,
                [
                    TEST_VARIABLE_KEY,
                    TEST_VARIABLE_KEY2,
                    TEST_VARIABLE_KEY3,
                    TEST_VARIABLE_KEY4,
                    TEST_VARIABLE_SEARCH_KEY,
                    TEST_VARIABLE_KEY5,
                    TEST_VARIABLE_KEY6,
                ],
            ),
            (
                {"order_by": "-id"},
                7,
                [
                    TEST_VARIABLE_KEY6,
                    TEST_VARIABLE_KEY5,
                    TEST_VARIABLE_SEARCH_KEY,
                    TEST_VARIABLE_KEY4,
                    TEST_VARIABLE_KEY3,
                    TEST_VARIABLE_KEY2,
                    TEST_VARIABLE_KEY,
                ],
            ),
            (
                {"order_by": "key"},
                7,
                [
                    TEST_VARIABLE_KEY6,
                    TEST_VARIABLE_KEY3,
                    TEST_VARIABLE_KEY5,
                    TEST_VARIABLE_KEY2,
                    TEST_VARIABLE_KEY,
                    TEST_VARIABLE_KEY4,
                    TEST_VARIABLE_SEARCH_KEY,
                ],
            ),
            (
                {"order_by": "-key"},
                7,
                [
                    TEST_VARIABLE_SEARCH_KEY,
                    TEST_VARIABLE_KEY4,
                    TEST_VARIABLE_KEY,
                    TEST_VARIABLE_KEY2,
                    TEST_VARIABLE_KEY5,
                    TEST_VARIABLE_KEY3,
                    TEST_VARIABLE_KEY6,
                ],
            ),
            # Search
            (
                {"variable_key_pattern": "~"},
                7,
                [
                    TEST_VARIABLE_KEY,
                    TEST_VARIABLE_KEY2,
                    TEST_VARIABLE_KEY3,
                    TEST_VARIABLE_KEY4,
                    TEST_VARIABLE_SEARCH_KEY,
                    TEST_VARIABLE_KEY5,
                    TEST_VARIABLE_KEY6,
                ],
            ),
            ({"variable_key_pattern": "search"}, 1, [TEST_VARIABLE_SEARCH_KEY]),
            ({"variable_key_prefix_pattern": "test_variable_search"}, 1, [TEST_VARIABLE_SEARCH_KEY]),
        ],
    )
    def test_should_respond_200(
        self, session, test_client, query_params, expected_total_entries, expected_keys
    ):
        self.create_variables()
        with assert_queries_count(3):
            response = test_client.get("/variables", params=query_params)

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == expected_total_entries
        assert [variable["key"] for variable in body["variables"]] == expected_keys

    def test_get_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/variables")
        assert response.status_code == 401

    def test_get_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/variables")
        assert response.status_code == 403

    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_variables"
    )
    def test_should_call_get_authorized_variables(self, mock_get_authorized_variables, test_client):
        self.create_variables()
        mock_get_authorized_variables.return_value = {TEST_VARIABLE_KEY, TEST_VARIABLE_KEY2}
        response = test_client.get("/variables")
        mock_get_authorized_variables.assert_called_once_with(user=mock.ANY, method="GET")
        assert response.status_code == 200
        body = response.json()

        assert body["total_entries"] == 2
        assert [variable["key"] for variable in body["variables"]] == [TEST_VARIABLE_KEY, TEST_VARIABLE_KEY2]


class TestPatchVariable(TestVariableEndpoint):
    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("key", "body", "params", "expected_response"),
        [
            (
                TEST_VARIABLE_KEY,
                {
                    "key": TEST_VARIABLE_KEY,
                    "value": "The new value",
                    "description": "The new description",
                },
                None,
                {
                    "key": TEST_VARIABLE_KEY,
                    "value": "The new value",
                    "description": "The new description",
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY,
                {
                    "key": TEST_VARIABLE_KEY,
                    "value": "The new value",
                    "description": "The new description",
                    "team_name": None,
                },
                {"update_mask": ["value"]},
                {
                    "key": TEST_VARIABLE_KEY,
                    "value": "The new value",
                    "description": TEST_VARIABLE_DESCRIPTION,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY4,
                {
                    "key": TEST_VARIABLE_KEY4,
                    "value": "The new value",
                    "description": "The new description",
                },
                {"update_mask": ["value"]},
                {
                    "key": TEST_VARIABLE_KEY4,
                    "value": "The new value",
                    "description": TEST_VARIABLE_DESCRIPTION4,
                    "is_encrypted": True,
                    "team_name": ANY,
                },
            ),
            (
                TEST_VARIABLE_KEY2,
                {
                    "key": TEST_VARIABLE_KEY2,
                    "value": "some_other_value",
                    "description": TEST_VARIABLE_DESCRIPTION2,
                },
                None,
                {
                    "key": TEST_VARIABLE_KEY2,
                    "value": "***",
                    "description": TEST_VARIABLE_DESCRIPTION2,
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                TEST_VARIABLE_KEY3,
                {
                    "key": TEST_VARIABLE_KEY3,
                    "value": '{"password": "new_password"}',
                    "description": "new description",
                },
                {"update_mask": ["value", "description"]},
                {
                    "key": TEST_VARIABLE_KEY3,
                    "value": '{"password": "***"}',
                    "description": "new description",
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
        ],
    )
    def test_patch_should_respond_200(self, test_client, session, key, body, params, expected_response):
        self.create_variables()
        response = test_client.patch(f"/variables/{key}", json=body, params=params)
        assert response.status_code == 200
        assert response.json() == {**expected_response, "updated_at": mock.ANY, "used_at": None}
        check_last_log(session, dag_id=None, event="patch_variable", logical_date=None)

    def test_patch_with_team_should_respond_200(self, test_client, session, testing_team):
        self.create_variables()
        body = {
            "key": TEST_VARIABLE_KEY,
            "value": "The new value",
            "description": "The new description",
            "team_name": str(testing_team.name),
        }
        response = test_client.patch(f"/variables/{TEST_VARIABLE_KEY}", json=body)
        assert response.status_code == 200
        assert response.json() == {
            "key": TEST_VARIABLE_KEY,
            "value": "The new value",
            "description": "The new description",
            "is_encrypted": True,
            "team_name": testing_team.name,
            "updated_at": mock.ANY,
            "used_at": None,
        }
        check_last_log(session, dag_id=None, event="patch_variable", logical_date=None)

    @pytest.mark.parametrize(
        "value",
        [
            ["a", "b"],
            {"name": "test", "id": 123, "active": True},
            42,
            4.2,
            True,
            None,
        ],
        ids=["list", "dict", "int", "float", "bool", "none"],
    )
    def test_patch_non_string_json_value_round_trips(self, test_client, value):
        """Non-string JSON values must be stored as valid JSON, not raise a 500 (issue #71010)."""
        self.create_variables()
        body = {"key": TEST_VARIABLE_KEY, "value": value, "description": TEST_VARIABLE_DESCRIPTION}

        response = test_client.patch(f"/variables/{TEST_VARIABLE_KEY}", json=body)

        assert response.status_code == 200
        assert json.loads(response.json()["value"]) == value
        assert Variable.get(TEST_VARIABLE_KEY, deserialize_json=True) == value

    def test_patch_should_respond_400(self, test_client):
        response = test_client.patch(
            f"/variables/{TEST_VARIABLE_KEY}",
            json={"key": "different_key", "value": "some_value", "description": None},
        )
        assert response.status_code == 400
        body = response.json()
        assert body["detail"] == "Invalid body, key from request body doesn't match uri parameter"

    def test_patch_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch(
            f"/variables/{TEST_VARIABLE_KEY}",
            json={"key": TEST_VARIABLE_KEY, "value": "some_value", "description": None},
        )
        assert response.status_code == 401

    def test_patch_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(
            f"/variables/{TEST_VARIABLE_KEY}",
            json={"key": TEST_VARIABLE_KEY, "value": "some_value", "description": None},
        )
        assert response.status_code == 403

    def test_patch_should_respond_404(self, test_client):
        response = test_client.patch(
            f"/variables/{TEST_VARIABLE_KEY}",
            json={"key": TEST_VARIABLE_KEY, "value": "some_value", "description": None},
        )
        assert response.status_code == 404
        body = response.json()
        assert f"The Variable with key: `{TEST_VARIABLE_KEY}` was not found" == body["detail"]

    @conf_vars({("core", "multi_team"): "False"})
    def test_patch_rejects_team_name_when_multi_team_disabled(self, test_client):
        body = {
            "key": TEST_VARIABLE_KEY,
            "value": "The new value",
            "description": "The new description",
            "team_name": "test_team",
        }
        response = test_client.patch(f"/variables/{TEST_VARIABLE_KEY}", json=body)
        assert response.status_code == 422
        assert (
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in response.json()["detail"][0]["msg"]
        )

    # Only values a uri can carry: the body key has to match the uri parameter to get past the
    # mismatch check, and httpx refuses to put a raw tab or newline in a url.
    @pytest.mark.parametrize("key", ["", " "])
    def test_patch_variable_rejects_blank_key(self, test_client, session, key):
        # PATCH takes the full VariableBody, so it picks up the same constraint as POST. A blank
        # key matched the equally blank `:path` uri parameter, so the update went ahead.
        Variable.set(key=key, value="old value", session=session)
        session.commit()
        response = test_client.patch(f"/variables/{key}", json={"key": key, "value": "new value"})
        assert response.status_code == 422
        assert Variable.get(key, session=session) == "old value"

    @pytest.mark.enable_redact
    @pytest.mark.parametrize("update_mask", [None, ["value"]], ids=["no-mask", "value-mask"])
    @pytest.mark.parametrize(
        ("key", "stored_value"),
        [
            (TEST_VARIABLE_KEY2, TEST_VARIABLE_VALUE2),
            (TEST_VARIABLE_KEY3, TEST_VARIABLE_VALUE3),
            (TEST_VARIABLE_KEY5, TEST_VARIABLE_VALUE5),
            (TEST_VARIABLE_KEY6, TEST_VARIABLE_VALUE6),
        ],
        ids=["sensitive-key", "sensitive-json-field", "nested-sensitive-json-fields", "sensitive-key-json"],
    )
    def test_patch_with_redacted_value_keeps_stored_secrets(
        self, test_client, key, stored_value, update_mask
    ):
        """A value sent back with fields still masked must not write ``***`` over the stored secrets."""
        self.create_variables()
        redacted = test_client.get(f"/variables/{key}").json()["value"]
        assert "***" in redacted

        response = test_client.patch(
            f"/variables/{key}",
            json={"key": key, "value": redacted},
            params={"update_mask": update_mask} if update_mask else None,
        )

        assert response.status_code == 200
        saved = Variable.get(key)
        if stored_value.startswith("{"):
            # A restored JSON value is re-serialized, so compare content rather than layout
            assert json.loads(saved) == json.loads(stored_value)
        else:
            assert saved == stored_value

    @pytest.mark.enable_redact
    @pytest.mark.parametrize("update_mask", [None, ["value"]], ids=["no-mask", "value-mask"])
    def test_patch_with_redacted_value_applies_other_changes(self, test_client, update_mask):
        """
        Editing one field of a JSON value in the UI sends ``value`` with ``update_mask=["value"]``.

        The fields the user did not touch are still ``***`` and get their stored values back.
        """
        self.create_variables()
        edited = json.loads(test_client.get(f"/variables/{TEST_VARIABLE_KEY5}").json()["value"])
        edited["config"]["password"] = "new_password"
        edited["config"]["next"]["added"] = "new_field"

        response = test_client.patch(
            f"/variables/{TEST_VARIABLE_KEY5}",
            json={"key": TEST_VARIABLE_KEY5, "value": json.dumps(edited)},
            params={"update_mask": update_mask} if update_mask else None,
        )

        assert response.status_code == 200
        expected = {
            "config": {
                "password": "new_password",
                "next": {
                    "api_key": "some_api_key",
                    "next_again": {"token": "some_token"},
                    "added": "new_field",
                },
            }
        }
        # Same layout VariableBody uses for a JSON value, whether or not anything was restored
        assert Variable.get(TEST_VARIABLE_KEY5) == json.dumps(expected, indent=2)

    @pytest.mark.enable_redact
    def test_patch_restores_secret_nested_deeper_than_max_depth(self, test_client):
        stored = {"a": {"b": {"c": {"d": {"e": {"f": {"token": "some_token"}}}}}}, "schedule": "0 7 * * *"}
        Variable.set(key="deep", value=stored, serialize_json=True)
        edited = json.loads(test_client.get("/variables/deep").json()["value"])
        assert edited["a"]["b"]["c"]["d"]["e"]["f"]["token"] == "***"
        edited["schedule"] = "0 6 * * *"

        response = test_client.patch(
            "/variables/deep",
            json={"key": "deep", "value": json.dumps(edited)},
            params={"update_mask": ["value"]},
        )

        assert response.status_code == 200
        assert Variable.get("deep", deserialize_json=True) == {**stored, "schedule": "0 6 * * *"}

    @pytest.mark.enable_redact
    def test_patch_with_update_mask_description_only(self, test_client, session):
        """PATCH with update_mask=['description'] should only update description, keeping value unchanged."""
        self.create_variables()
        response = test_client.patch(
            f"/variables/{TEST_VARIABLE_KEY}",
            json={
                "key": TEST_VARIABLE_KEY,
                "value": "ignored_value",
                "description": "updated description",
            },
            params={"update_mask": ["description"]},
        )
        assert response.status_code == 200
        assert response.json()["description"] == "updated description"
        assert response.json()["key"] == TEST_VARIABLE_KEY


class TestPostVariable(TestVariableEndpoint):
    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("body", "expected_response"),
        [
            (
                {
                    "key": "new variable key",
                    "value": "new variable value",
                    "description": "new variable description",
                },
                {
                    "key": "new variable key",
                    "value": "new variable value",
                    "description": "new variable description",
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                {
                    "key": "another_password",
                    "value": "password_value",
                    "description": "another password",
                },
                {
                    "key": "another_password",
                    "value": "***",
                    "description": "another password",
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                {
                    "key": "another value with sensitive information",
                    "value": '{"password": "new_password"}',
                    "description": "some description",
                },
                {
                    "key": "another value with sensitive information",
                    "value": '{"password": "***"}',
                    "description": "some description",
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
            (
                {
                    "key": "empty value variable",
                    "value": "",
                    "description": "some description",
                },
                {
                    "key": "empty value variable",
                    "value": "",
                    "description": "some description",
                    "is_encrypted": True,
                    "team_name": None,
                },
            ),
        ],
    )
    def test_post_should_respond_201(self, test_client, session, body, expected_response):
        self.create_variables()
        response = test_client.post("/variables", json=body)
        assert response.status_code == 201
        assert response.json() == {**expected_response, "updated_at": mock.ANY, "used_at": None}
        check_last_log(session, dag_id=None, event="post_variable", logical_date=None)

    @pytest.mark.parametrize(
        "value",
        [
            ["a", "b"],
            {"name": "test", "id": 123, "active": True},
            42,
            4.2,
            True,
            None,
        ],
        ids=["list", "dict", "int", "float", "bool", "none"],
    )
    def test_post_non_string_json_value_round_trips(self, test_client, value):
        """Non-string JSON values must be stored as valid JSON, not a Python repr (issue #71010)."""
        body = {"key": "non_string_value", "value": value, "description": "non-string JSON value"}

        response = test_client.post("/variables", json=body)

        assert response.status_code == 201
        assert json.loads(response.json()["value"]) == value
        stored_raw = Variable.get("non_string_value")
        assert json.loads(stored_raw) == value
        assert Variable.get("non_string_value", deserialize_json=True) == value

    def test_post_with_team_should_respond_201(self, test_client, testing_team, session):
        self.create_variables()
        body = {
            "key": "new variable key",
            "value": "new variable value",
            "description": "new variable description",
            "team_name": str(testing_team.name),
        }
        response = test_client.post("/variables", json=body)
        assert response.status_code == 201
        assert response.json() == {
            "key": "new variable key",
            "value": "new variable value",
            "description": "new variable description",
            "is_encrypted": True,
            "team_name": str(testing_team.name),
            "updated_at": mock.ANY,
            "used_at": None,
        }
        check_last_log(session, dag_id=None, event="post_variable", logical_date=None)

    def test_post_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post(
            "/variables",
            json={
                "key": "new variable key",
                "value": "new variable value",
                "description": "new variable description",
            },
        )
        assert response.status_code == 401

    def test_post_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post(
            "/variables",
            json={
                "key": "new variable key",
                "value": "new variable value",
                "description": "new variable description",
            },
        )
        assert response.status_code == 403

    def test_post_should_respond_409_when_key_exists(self, test_client, session):
        self.create_variables()
        # Attempting to post a variable with an existing key
        response = test_client.post(
            "/variables",
            json={
                "key": TEST_VARIABLE_KEY,
                "value": "duplicate value",
                "description": "duplicate description",
            },
        )
        assert response.status_code == 409
        body = response.json()
        assert body["detail"] == f"The Variable with key: `{TEST_VARIABLE_KEY}` already exists"

    def test_post_should_respond_422_when_key_too_large(self, test_client):
        large_key = "a" * 251  # Exceeds the maximum length of 250
        body = {
            "key": large_key,
            "value": "some_value",
            "description": "key too large",
        }
        response = test_client.post("/variables", json=body)
        assert response.status_code == 422
        assert response.json() == {
            "detail": [
                {
                    "type": "string_too_long",
                    "loc": ["body", "key"],
                    "msg": "String should have at most 250 characters",
                    "input": large_key,
                    "ctx": {"max_length": 250},
                }
            ]
        }

    @pytest.mark.parametrize(
        "body",
        [[{"key": "new variable key", "value": "new variable value"}], '{"key": "a"}', 42],
        ids=["list", "string", "number"],
    )
    def test_post_should_respond_422_for_non_dict_json_body(self, test_client, session, body):
        """The audit-log dependency reads the body before validation, so a non-object body still gets a 422."""
        response = test_client.post("/variables", json=body)
        assert response.status_code == 422
        assert response.json()["detail"][0]["loc"] == ["body"]
        check_last_log(
            session,
            dag_id=None,
            event="post_variable",
            logical_date=None,
            expected_extra={"method": "POST"},
        )

    @conf_vars({("core", "multi_team"): "False"})
    def test_post_rejects_team_name_when_multi_team_disabled(self, test_client):
        body = {
            "key": "new variable key",
            "value": "new variable value",
            "description": "new variable description",
            "team_name": "test_team",
        }
        response = test_client.post("/variables", json=body)
        assert response.status_code == 422
        assert (
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in response.json()["detail"][0]["msg"]
        )

    @pytest.mark.parametrize("key", ["", " ", "   ", "\t", "\n"])
    def test_post_variable_rejects_blank_key(self, test_client, session, key):
        response = test_client.post("/variables", json={"key": key, "value": "some value"})
        assert response.status_code == 422
        assert session.scalar(select(Variable).filter_by(key=key)) is None

    @pytest.mark.parametrize(
        "body",
        [
            {
                "key": "new variable key",
                "value": "new variable value",
                "description": "new variable description",
            },
        ],
    )
    @mock.patch("airflow.api_fastapi.logging.decorators._mask_variable_fields")
    def test_mask_variable_fields_called(self, mock_mask_variable_fields, test_client, body):
        mock_mask_variable_fields.return_value = {**body, "method": "POST"}
        response = test_client.post("/variables", json=body)
        assert response.status_code == 201

        mock_mask_variable_fields.assert_called_once_with(body)


class TestBulkVariables(TestVariableEndpoint):
    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("actions", "expected_results"),
        [
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {"key": "new_var1", "value": "new_value1", "description": "New variable 1"},
                                {"key": "new_var2", "value": "new_value2", "description": "New variable 2"},
                            ],
                            "action_on_existence": "fail",
                        }
                    ]
                },
                {"create": {"success": ["new_var1", "new_var2"], "errors": []}},
                id="test_successful_create",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value1",
                                    "description": "New variable 1",
                                },
                                {"key": "new_var2", "value": "new_value2", "description": "New variable 2"},
                            ],
                            "action_on_existence": "skip",
                        }
                    ]
                },
                {"create": {"success": ["new_var2"], "errors": []}},
                id="test_successful_create_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value1",
                                    "description": "New variable 1",
                                },
                                {"key": "new_var2", "value": "new_value2", "description": "New variable 2"},
                            ],
                            "action_on_existence": "overwrite",
                        }
                    ]
                },
                {"create": {"success": ["test_variable_key", "new_var2"], "errors": []}},
                id="test_successful_create_with_overwrite",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value",
                                    "description": "Should conflict",
                                }
                            ],
                            "action_on_existence": "fail",
                        }
                    ]
                },
                {
                    "create": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The variables with these keys: {'test_variable_key'} already exist.",
                                "status_code": 409,
                            }
                        ],
                    }
                },
                id="test_create_conflict",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "updated_value",
                                    "description": "Updated variable 1",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {"update": {"success": ["test_variable_key"], "errors": []}},
                id="test_successful_update",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "key_not_present",
                                    "value": "updated_value",
                                    "description": "Updated variable 1",
                                }
                            ],
                            "action_on_non_existence": "skip",
                        }
                    ]
                },
                {"update": {"success": [], "errors": []}},
                id="test_update_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "nonexistent_var",
                                    "value": "updated_value",
                                    "description": "Should fail",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "update": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The variables with these keys: {'nonexistent_var'} were not found.",
                                "status_code": 404,
                            }
                        ],
                    }
                },
                id="test_update_not_found",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "update_mask_value",
                                    "description": "Updated variable 1",
                                }
                            ],
                            "update_mask": ["value"],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {"update": {"success": ["test_variable_key"], "errors": []}},
                id="test_successful_update_mask",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value",
                                    "description": "Updated description",
                                }
                            ],
                            "update_mask": ["value"],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "update": {
                        "success": ["test_variable_key"],
                        "errors": [],
                    }
                },
                id="test_variable_update_with_valid_update_mask",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value",
                                    "description": "Updated description",
                                }
                            ],
                            "update_mask": ["key", "value"],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "update": {
                        "success": [],
                        "errors": [
                            {
                                "error": "Update not allowed: the following fields are immutable and cannot be modified: {'key'}",
                                "status_code": 400,
                            }
                        ],
                    }
                },
                id="test_bulk_update_should_fail_on_restricted_key",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "delete",
                            "entities": ["test_variable_key"],
                            "action_on_non_existence": "skip",
                        }
                    ]
                },
                {"delete": {"success": ["test_variable_key"], "errors": []}},
                id="test_successful_delete",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "delete",
                            "entities": ["key_not_present"],
                            "action_on_non_existence": "skip",
                        }
                    ]
                },
                {"delete": {"success": [], "errors": []}},
                id="test_delete_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "delete",
                            "entities": ["nonexistent_var"],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "delete": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The variables with these keys: {'nonexistent_var'} were not found.",
                                "status_code": 404,
                            }
                        ],
                    }
                },
                id="test_delete_not_found",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {"key": "new_var1", "value": "new_value1"},
                                {"key": "new_var2", "value": ["new_value1"]},
                                {"key": "new_var3", "value": 1},
                                {"key": "new_var4", "value": None},
                                {"key": "new_var5", "value": {"foo": "bar"}},
                            ],
                            "action_on_existence": "skip",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "updated_value",
                                    "description": "Updated variable 1",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "delete",
                            "entities": ["dictionary_password"],
                            "action_on_non_existence": "skip",
                        },
                    ]
                },
                {
                    "create": {
                        "success": ["new_var1", "new_var2", "new_var3", "new_var4", "new_var5"],
                        "errors": [],
                    },
                    "update": {"success": ["test_variable_key"], "errors": []},
                    "delete": {"success": ["dictionary_password"], "errors": []},
                },
                id="test_create_update_delete_combined",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value",
                                    "description": "Should conflict",
                                }
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "dictionary_password",
                                    "value": "updated_value",
                                    "description": "Updated variable 2",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "delete",
                            "entities": ["nonexistent_var"],
                            "action_on_non_existence": "skip",
                        },
                    ]
                },
                {
                    "create": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The variables with these keys: {'test_variable_key'} already exist.",
                                "status_code": 409,
                            }
                        ],
                    },
                    "update": {"success": ["dictionary_password"], "errors": []},
                    "delete": {"success": [], "errors": []},
                },
                id="test_fail_on_conflicting_create_and_handle_others",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value1",
                                    "description": "Should be skipped",
                                }
                            ],
                            "action_on_existence": "skip",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "nonexistent_var",
                                    "value": "updated_value",
                                    "description": "Should be skipped",
                                }
                            ],
                            "action_on_non_existence": "skip",
                        },
                        {
                            "action": "delete",
                            "entities": ["nonexistent_var"],
                            "action_on_non_existence": "skip",
                        },
                    ]
                },
                {
                    "create": {"success": [], "errors": []},
                    "update": {"success": [], "errors": []},
                    "delete": {"success": [], "errors": []},
                },
                id="test_all_skipping_actions",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "new_variable_key",
                                    "value": "new_value1",
                                    "description": "test case description",
                                }
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "new_variable_key",
                                    "value": "updated_value",
                                    "description": "description updated",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "delete",
                            "entities": ["new_variable_key"],
                            "action_on_non_existence": "fail",
                        },
                    ]
                },
                {
                    "create": {"success": ["new_variable_key"], "errors": []},
                    "update": {"success": ["new_variable_key"], "errors": []},
                    "delete": {"success": ["new_variable_key"], "errors": []},
                },
                id="test_dependent_actions",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "new_value1",
                                    "description": "test case description",
                                }
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "test_variable_key",
                                    "value": "updated_value",
                                    "description": "description updated",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "new_key",
                                    "value": "new_value1",
                                    "description": "test case description",
                                }
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "nonexistent_var",
                                    "value": "updated_value",
                                    "description": "description updated",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "delete",
                            "entities": ["dictionary_password"],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "key": "new_variable_key_1",
                                    "value": "new_value1",
                                    "description": "test case description",
                                }
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "key": "new_variable_key",
                                    "value": "updated_value",
                                    "description": "description updated",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        },
                    ]
                },
                {
                    "create": {
                        "success": ["new_key", "new_variable_key_1"],
                        "errors": [
                            {
                                "error": "The variables with these keys: {'test_variable_key'} already exist.",
                                "status_code": 409,
                            }
                        ],
                    },
                    "update": {
                        "success": ["test_variable_key"],
                        "errors": [
                            {
                                "error": "The variables with these keys: {'nonexistent_var'} were not found.",
                                "status_code": 404,
                            },
                            {
                                "error": "The variables with these keys: {'new_variable_key'} were not found.",
                                "status_code": 404,
                            },
                        ],
                    },
                    "delete": {"success": ["dictionary_password"], "errors": []},
                },
                id="test_repeated_actions",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {"key": "var1", "value": "initial", "description": "Initial Description"}
                            ],
                            "action_on_existence": "fail",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {"key": "var1", "value": "updated", "description": "Updated Description"}
                            ],
                            "update_mask": ["value"],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "delete",
                            "entities": ["var1"],
                            "action_on_non_existence": "fail",
                        },
                    ]
                },
                {
                    "create": {"success": ["var1"], "errors": []},
                    "update": {"success": ["var1"], "errors": []},
                    "delete": {"success": ["var1"], "errors": []},
                },
                id="test_variable_dependent_actions_with_update_mask",
            ),
        ],
    )
    def test_bulk_variables(self, test_client, actions, expected_results, session):
        self.create_variables()
        response = test_client.patch("/variables", json=actions)
        response_data = response.json()
        for key, value in expected_results.items():
            assert response_data[key] == value
        check_last_log(session, dag_id=None, event="bulk_variables", logical_date=None)

    @pytest.mark.parametrize(
        ("entity_key", "entity_value", "entity_description"),
        [
            (
                "my_dict_var_param",
                {"name": "Test Dict Param", "id": 123, "active": True},
                "A dict value (param)",
            ),
            ("my_list_var_param", ["alpha", 42, False, {"nested": "item param"}], "A list value (param)"),
            ("my_string_var_param", "plain string param", "A plain string (param)"),
            ("my_bool_var_param", True, "A bool value (param)"),
            ("my_none_var_param", None, "A null value (param)"),
        ],
        ids=[
            "dict_variable",
            "list_variable",
            "string_variable",
            "bool_variable",
            "none_variable",
        ],
    )
    def test_bulk_create_entity_serialization(
        self, test_client, session, entity_key, entity_value, entity_description
    ):
        actions = {
            "actions": [
                {
                    "action": "create",
                    "entities": [
                        {"key": entity_key, "value": entity_value, "description": entity_description},
                    ],
                    "action_on_existence": "fail",
                }
            ]
        }

        response = test_client.patch("/variables", json=actions)
        assert response.status_code == 200

        if isinstance(entity_value, str):
            # Strings are stored verbatim; a plain non-JSON string is not deserializable.
            retrieved_value_raw = Variable.get(entity_key, deserialize_json=False)
            assert retrieved_value_raw == entity_value

            with pytest.raises(json.JSONDecodeError):
                Variable.get(entity_key, deserialize_json=True)
        else:
            retrieved_value_deserialized = Variable.get(entity_key, deserialize_json=True)
            assert retrieved_value_deserialized == entity_value
            retrieved_value_raw_string = Variable.get(entity_key, deserialize_json=False)
            assert retrieved_value_raw_string == json.dumps(entity_value, indent=2)

        check_last_log(session, dag_id=None, event="bulk_variables", logical_date=None)

    def test_bulk_update_non_string_json_value_round_trips(self, test_client):
        """A non-string value in bulk update must not 500 the whole request (issue #71010)."""
        self.create_variables()
        actions = {
            "actions": [
                {
                    "action": "update",
                    "entities": [
                        {
                            "key": TEST_VARIABLE_KEY,
                            "value": {"nested": [1, 2, True, None]},
                            "description": TEST_VARIABLE_DESCRIPTION,
                        }
                    ],
                    "action_on_non_existence": "fail",
                }
            ]
        }

        response = test_client.patch("/variables", json=actions)

        assert response.status_code == 200
        assert response.json()["update"] == {"success": [TEST_VARIABLE_KEY], "errors": []}
        assert Variable.get(TEST_VARIABLE_KEY, deserialize_json=True) == {"nested": [1, 2, True, None]}

    @pytest.mark.enable_redact
    def test_bulk_update_with_redacted_value_keeps_stored_secrets(self, test_client):
        self.create_variables()
        redacted = test_client.get(f"/variables/{TEST_VARIABLE_KEY5}").json()["value"]
        actions = {
            "actions": [
                {
                    "action": "update",
                    "entities": [{"key": TEST_VARIABLE_KEY5, "value": redacted}],
                    "action_on_non_existence": "fail",
                }
            ]
        }

        response = test_client.patch("/variables", json=actions)

        assert response.status_code == 200
        assert response.json()["update"] == {"success": [TEST_VARIABLE_KEY5], "errors": []}
        assert Variable.get(TEST_VARIABLE_KEY5, deserialize_json=True) == json.loads(TEST_VARIABLE_VALUE5)

    def test_bulk_variables_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch("/variables", json={})
        assert response.status_code == 401

    def test_bulk_variables_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(
            "/variables",
            json={
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {"key": "var1", "value": "value1"},
                        ],
                    },
                ]
            },
        )
        assert response.status_code == 403

    @conf_vars({("core", "multi_team"): "False"})
    def test_bulk_rejects_team_name_when_multi_team_is_disabled(self, test_client):
        actions = {
            "actions": [
                {
                    "action": "create",
                    "entities": [
                        {
                            "key": "var_1",
                            "value": "value_1",
                            "description": "description",
                        },
                        {
                            "key": "var_2",
                            "value": "value_2",
                            "description": "description_2",
                            "team_name": "test_team",
                        },
                    ],
                },
                {
                    "action": "update",
                    "entities": [
                        {
                            "key": "var_3",
                            "value": "value_3",
                            "description": "updated_description",
                            "team_name": "test_team",
                        },
                        {
                            "key": "var_4",
                            "value": "value_4",
                            "description": "updated_description_2",
                        },
                    ],
                },
            ]
        }
        response = test_client.patch("/variables", json=actions)

        assert response.status_code == 422
        detail = response.json()["detail"]

        assert all(
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in err["msg"]
            for err in detail
        ), f"Unexpected errors in detail: {detail}"

        expected_error_keys = {err["input"]["key"] for err in detail}
        assert sorted(expected_error_keys) == ["var_2", "var_3"]

    @pytest.mark.parametrize("action", ["create", "update"])
    @pytest.mark.parametrize("key", ["", " ", "\t"])
    def test_bulk_rejects_blank_key(self, test_client, session, action, key):
        # The bulk endpoint validates its entities as VariableBody, so one blank key rejects the
        # whole request before any action runs.
        self.create_variables()
        n_variables = session.scalar(select(func.count()).select_from(Variable))
        response = test_client.patch(
            "/variables",
            json={
                "actions": [
                    {
                        "action": action,
                        "entities": [
                            {"key": TEST_VARIABLE_KEY, "value": "some value"},
                            {"key": key, "value": "some value"},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 422
        assert session.scalar(select(func.count()).select_from(Variable)) == n_variables

    @pytest.mark.parametrize("num_variables", [1, 25])
    def test_bulk_delete_resolves_existence_in_single_query(self, session, num_variables):
        """Bulk delete looks up all targeted variables in one query, not one per key (no N+1)."""
        keys = [f"bulk_delete_var_{i}" for i in range(num_variables)]
        for key in keys:
            Variable.set(key=key, value="value", session=session)
        session.commit()

        request = BulkBody[VariableBody].model_validate(
            {"actions": [{"action": "delete", "entities": keys, "action_on_non_existence": "skip"}]}
        )
        service = BulkVariableService(session=session, request=request)

        # Only the single existence-lookup SELECT runs here; deletes flush later on commit.
        with assert_queries_count(1):
            response = service.handle_request()

        assert response.delete is not None
        assert sorted(response.delete.success) == sorted(keys)

        session.commit()
        assert session.scalars(select(Variable.key).where(Variable.key.in_(keys))).all() == []

    @pytest.mark.parametrize("num_variables", [1, 25])
    def test_bulk_update_resolves_existence_in_single_query(self, session, num_variables):
        """Bulk update looks up all targeted variables in one query, not one per key (no N+1)."""
        keys = [f"bulk_update_var_{i}" for i in range(num_variables)]
        for key in keys:
            Variable.set(key=key, value="old_value", session=session)
        session.commit()

        request = BulkBody[VariableBody].model_validate(
            {
                "actions": [
                    {
                        "action": "update",
                        "entities": [{"key": key, "value": "new_value"} for key in keys],
                        "action_on_non_existence": "skip",
                    }
                ]
            }
        )
        service = BulkVariableService(session=session, request=request)

        with assert_queries_count(1):
            response = service.handle_request()

        assert response.update is not None
        assert sorted(response.update.success) == sorted(keys)

        session.commit()
        updated_variables = session.scalars(select(Variable).where(Variable.key.in_(keys))).all()
        assert {variable.val for variable in updated_variables} == {"new_value"}


T0 = datetime.datetime(2026, 12, 1, 9, 0, tzinfo=datetime.UTC)
T1 = T0 + datetime.timedelta(hours=1)


class TestVariableTimestamps(TestVariableEndpoint):
    def test_post_sets_updated_at_and_leaves_used_at_empty(self, test_client):
        with time_machine.travel(T0, tick=False):
            response = test_client.post("/variables", json={"key": "new_var", "value": "x"})

        assert response.status_code == 201
        body = response.json()
        assert datetime.datetime.fromisoformat(body["updated_at"]) == T0
        assert body["used_at"] is None

    def test_patch_bumps_updated_at_and_keeps_used_at(self, test_client, session):
        with time_machine.travel(T0, tick=False):
            Variable.set(key="patched_var", value="one", session=session)
        session.execute(update(Variable).where(Variable.key == "patched_var").values(used_at=T0))
        session.commit()

        with time_machine.travel(T1, tick=False):
            response = test_client.patch(
                "/variables/patched_var", json={"key": "patched_var", "value": "two"}
            )

        body = response.json()
        assert datetime.datetime.fromisoformat(body["updated_at"]) == T1
        assert datetime.datetime.fromisoformat(body["used_at"]) == T0

    def test_bulk_update_bumps_updated_at(self, test_client, session):
        with time_machine.travel(T0, tick=False):
            Variable.set(key="bulk_var", value="one", session=session)
        session.commit()
        actions = {
            "actions": [{"action": "update", "entities": [{"key": "bulk_var", "value": "two"}]}],
        }

        with time_machine.travel(T1, tick=False):
            assert test_client.patch("/variables", json=actions).status_code == 200

        session.expire_all()
        row = session.scalar(select(Variable).where(Variable.key == "bulk_var"))
        assert row.updated_at == T1

    def test_get_exposes_used_at(self, test_client, session):
        self.create_variables()
        session.execute(update(Variable).where(Variable.key == TEST_VARIABLE_KEY).values(used_at=T0))
        session.commit()

        body = test_client.get(f"/variables/{TEST_VARIABLE_KEY}").json()

        assert datetime.datetime.fromisoformat(body["used_at"]) == T0

    @pytest.mark.parametrize("order_by", ["used_at", "-used_at", "updated_at", "-updated_at"])
    def test_list_sorts_by_updated_at_and_used_at(self, test_client, session, order_by):
        self.create_variables()
        keys = session.scalars(select(Variable.key).order_by(Variable.key)).all()
        for offset, key in enumerate(keys):
            moment = T0 + datetime.timedelta(days=offset)
            session.execute(
                update(Variable).where(Variable.key == key).values(used_at=moment, updated_at=moment)
            )
        session.commit()

        response = test_client.get("/variables", params={"order_by": order_by})

        assert response.status_code == 200
        returned = [v["key"] for v in response.json()["variables"]]
        assert returned == (keys[::-1] if order_by.startswith("-") else keys)
