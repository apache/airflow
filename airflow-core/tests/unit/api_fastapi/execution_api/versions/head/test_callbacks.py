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

from unittest import mock
from uuid import UUID, uuid4

import jwt
import pytest

from airflow.api_fastapi.auth.tokens import JWTValidator
from airflow.api_fastapi.execution_api.app import lifespan
from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.models.callback import CallbackFetchMethod, CallbackState, ExecutorCallback
from airflow.sdk.definitions.callback import SyncCallback

from tests_common.test_utils.db import clear_db_callbacks

pytestmark = pytest.mark.db_test


def sync_callback():
    """Empty (sync) callable used for unit tests"""
    pass


@pytest.fixture(autouse=True)
def clean_callbacks():
    clear_db_callbacks()
    yield
    clear_db_callbacks()


@pytest.fixture
def queued_callback(session):
    callback = ExecutorCallback(
        callback_def=SyncCallback(sync_callback, kwargs={}),
        fetch_method=CallbackFetchMethod.IMPORT_PATH,
    )
    callback.data["dag_id"] = "test_dag"
    callback.state = CallbackState.QUEUED
    session.add(callback)
    session.commit()
    return callback


class TestRunCallback:
    def test_run_is_single_use(self, client, session, queued_callback):
        """First call moves QUEUED -> RUNNING, records attempt metadata, and swaps the token; a replay is rejected with 409."""
        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")

        assert response.status_code == 200
        body = response.json()
        attempt_id = UUID(body["attempt_id"])
        payload = jwt.decode(response.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert payload["scope"] == "execution"
        assert payload["sub"] == str(queued_callback.id)
        assert payload["attempt_id"] == str(attempt_id)

        session.expire_all()
        session.refresh(queued_callback)
        assert queued_callback.state == CallbackState.RUNNING
        assert queued_callback.attempt_id == attempt_id
        assert queued_callback.attempt_number == 1
        assert queued_callback.running_at is not None
        assert queued_callback.started_at is None
        assert queued_callback.reports_start is True

        second = client.patch(f"/execution/callbacks/{queued_callback.id}/run")
        assert second.status_code == 409
        detail = second.json()["detail"]
        assert detail["reason"] == "invalid_state"
        assert detail["previous_state"] == CallbackState.RUNNING

    @pytest.mark.parametrize("state", [CallbackState.SUCCESS, CallbackState.FAILED, CallbackState.PENDING])
    def test_run_rejects_non_queued_state(self, client, session, queued_callback, state):
        """The token can only be exchanged while the callback is QUEUED."""
        queued_callback.state = state
        session.commit()

        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")
        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "invalid_state"

    def test_run_returns_404_for_nonexistent(self, client):
        """Exchanging a token for an unknown callback returns 404."""
        response = client.patch("/execution/callbacks/00000000-0000-0000-0000-000000000000/run")
        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"


@pytest.fixture
def make_running_callback(session):
    """Build a callback already in RUNNING, the only state the state endpoint accepts."""

    def _make():
        callback = ExecutorCallback(
            callback_def=SyncCallback(sync_callback, kwargs={}),
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
        )
        callback.data["dag_id"] = "test_dag"
        callback.state = CallbackState.RUNNING
        session.add(callback)
        session.commit()
        return callback

    return _make


@pytest.fixture
def running_callback(make_running_callback):
    return make_running_callback()


@pytest.fixture
def running_callback_with_attempt(session, running_callback):
    attempt_id = uuid4()
    running_callback.attempt_id = attempt_id
    running_callback.attempt_number = 1
    running_callback.reports_start = True
    session.commit()
    return running_callback


@pytest.fixture
def other_callback(make_running_callback):
    """A second, unrelated callback, so a token can name a real id that is not this one."""
    return make_running_callback()


def _override_auth_with_attempt(exec_app, callback_id: UUID, attempt_id: str | None):
    async def _auth() -> TIToken:
        return TIToken(id=callback_id, claims=TIClaims(scope="execution", attempt_id=attempt_id))

    exec_app.dependency_overrides[require_auth] = _auth


class TestStartCallback:
    def test_start_records_started_at(self, client, exec_app, session, running_callback_with_attempt):
        _override_auth_with_attempt(
            exec_app,
            running_callback_with_attempt.id,
            str(running_callback_with_attempt.attempt_id),
        )

        response = client.patch(f"/execution/callbacks/{running_callback_with_attempt.id}/start")

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback_with_attempt)
        assert running_callback_with_attempt.started_at is not None

    def test_start_is_idempotent_for_same_attempt(
        self, client, exec_app, session, running_callback_with_attempt
    ):
        _override_auth_with_attempt(
            exec_app,
            running_callback_with_attempt.id,
            str(running_callback_with_attempt.attempt_id),
        )

        first = client.patch(f"/execution/callbacks/{running_callback_with_attempt.id}/start")
        assert first.status_code == 204
        session.expire_all()
        session.refresh(running_callback_with_attempt)
        first_started_at = running_callback_with_attempt.started_at

        second = client.patch(f"/execution/callbacks/{running_callback_with_attempt.id}/start")
        assert second.status_code == 204
        session.expire_all()
        session.refresh(running_callback_with_attempt)
        assert running_callback_with_attempt.started_at == first_started_at

    def test_start_rejects_stale_attempt_id(self, client, exec_app, session, running_callback_with_attempt):
        _override_auth_with_attempt(exec_app, running_callback_with_attempt.id, str(uuid4()))

        response = client.patch(f"/execution/callbacks/{running_callback_with_attempt.id}/start")

        assert response.status_code == 409
        session.expire_all()
        session.refresh(running_callback_with_attempt)
        assert running_callback_with_attempt.started_at is None

    def test_start_rejects_missing_attempt_id(self, client, running_callback_with_attempt):
        response = client.patch(f"/execution/callbacks/{running_callback_with_attempt.id}/start")

        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "missing_attempt_id"

    @pytest.mark.parametrize(
        "state",
        [CallbackState.QUEUED, CallbackState.PENDING, CallbackState.SUCCESS, CallbackState.FAILED],
    )
    def test_start_rejects_non_running_state(
        self, client, exec_app, session, running_callback_with_attempt, state
    ):
        running_callback_with_attempt.state = state
        session.commit()
        _override_auth_with_attempt(
            exec_app,
            running_callback_with_attempt.id,
            str(running_callback_with_attempt.attempt_id),
        )

        response = client.patch(f"/execution/callbacks/{running_callback_with_attempt.id}/start")

        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "invalid_state"

    def test_start_returns_404_for_nonexistent(self, client, exec_app):
        missing_id = UUID("00000000-0000-0000-0000-000000000000")
        _override_auth_with_attempt(exec_app, missing_id, str(uuid4()))

        response = client.patch(f"/execution/callbacks/{missing_id}/start")

        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"


class TestUpdateCallbackState:
    @pytest.mark.parametrize(
        ("state", "output"),
        [
            pytest.param("success", None, id="success-without-output"),
            pytest.param("success", "all good", id="success-with-output"),
            pytest.param("failed", "exited with code 3", id="failed-with-output"),
        ],
    )
    def test_running_callback_reaches_its_terminal_state(
        self, client, session, running_callback, state, output
    ):
        body = {"state": state}
        if output is not None:
            body["output"] = output

        response = client.patch(f"/execution/callbacks/{running_callback.id}/state", json=body)

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == state
        assert running_callback.output == output

    def test_output_is_left_alone_when_omitted(self, client, session, running_callback):
        running_callback.output = "captured earlier"
        session.commit()

        response = client.patch(f"/execution/callbacks/{running_callback.id}/state", json={"state": "failed"})

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.output == "captured earlier"

    @pytest.mark.parametrize(
        "state",
        [CallbackState.QUEUED, CallbackState.PENDING, CallbackState.FAILED],
    )
    def test_only_a_running_callback_can_be_reported(self, client, session, running_callback, state):
        """A row that is neither RUNNING nor already in the reported state is refused."""
        running_callback.state = state
        session.commit()

        response = client.patch(
            f"/execution/callbacks/{running_callback.id}/state", json={"state": "success"}
        )

        assert response.status_code == 409
        detail = response.json()["detail"]
        assert detail["reason"] == "invalid_state"
        assert detail["previous_state"] == state

        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == state

    @pytest.mark.parametrize("state", [CallbackState.SUCCESS, CallbackState.FAILED])
    def test_repeat_report_of_the_same_state_is_accepted(self, client, session, running_callback, state):
        """A retry after a lost response must not look like a failure to the supervisor."""
        running_callback.state = state
        running_callback.output = "reported on the first attempt"
        session.commit()

        response = client.patch(
            f"/execution/callbacks/{running_callback.id}/state",
            json={"state": str(state), "output": "reported on the first attempt"},
        )

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == state
        assert running_callback.output == "reported on the first attempt"

    def test_repeat_report_replaces_output_written_by_the_scheduler(self, client, session, running_callback):
        """The scheduler can reach FAILED first with a placeholder; the real output still wins."""
        running_callback.state = CallbackState.FAILED
        running_callback.output = "Execution failed"
        session.commit()

        response = client.patch(
            f"/execution/callbacks/{running_callback.id}/state",
            json={"state": "failed", "output": "exited with code 3"},
        )

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == CallbackState.FAILED
        assert running_callback.output == "exited with code 3"

    def test_returns_404_for_nonexistent(self, client):
        response = client.patch(
            "/execution/callbacks/00000000-0000-0000-0000-000000000000/state",
            json={"state": "success"},
        )
        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"

    @pytest.mark.parametrize(
        "body",
        [
            pytest.param({"state": "running"}, id="non-terminal-state"),
            pytest.param({"state": "success", "extra": "nope"}, id="unknown-field"),
            pytest.param({}, id="missing-state"),
        ],
    )
    def test_rejects_a_malformed_payload(self, client, running_callback, body):
        response = client.patch(f"/execution/callbacks/{running_callback.id}/state", json=body)
        assert response.status_code == 422

    def test_state_accepts_matching_attempt_id(
        self, client, exec_app, session, running_callback_with_attempt
    ):
        _override_auth_with_attempt(
            exec_app,
            running_callback_with_attempt.id,
            str(running_callback_with_attempt.attempt_id),
        )

        response = client.patch(
            f"/execution/callbacks/{running_callback_with_attempt.id}/state",
            json={"state": "success", "output": "done"},
        )

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback_with_attempt)
        assert running_callback_with_attempt.state == CallbackState.SUCCESS
        assert running_callback_with_attempt.output == "done"

    def test_state_idempotent_replay_with_matching_attempt_id(
        self, client, exec_app, session, running_callback_with_attempt
    ):
        _override_auth_with_attempt(
            exec_app,
            running_callback_with_attempt.id,
            str(running_callback_with_attempt.attempt_id),
        )

        first = client.patch(
            f"/execution/callbacks/{running_callback_with_attempt.id}/state",
            json={"state": "success", "output": "done"},
        )
        replay = client.patch(
            f"/execution/callbacks/{running_callback_with_attempt.id}/state",
            json={"state": "success", "output": "done"},
        )

        assert first.status_code == 204
        assert replay.status_code == 204
        session.expire_all()
        session.refresh(running_callback_with_attempt)
        assert running_callback_with_attempt.state == CallbackState.SUCCESS
        assert running_callback_with_attempt.output == "done"

    def test_state_rejects_stale_attempt_id(self, client, exec_app, session, running_callback_with_attempt):
        _override_auth_with_attempt(exec_app, running_callback_with_attempt.id, str(uuid4()))

        response = client.patch(
            f"/execution/callbacks/{running_callback_with_attempt.id}/state",
            json={"state": "failed", "output": "stale"},
        )

        assert response.status_code == 409
        session.expire_all()
        session.refresh(running_callback_with_attempt)
        assert running_callback_with_attempt.state == CallbackState.RUNNING
        assert running_callback_with_attempt.output is None


@pytest.fixture
def _use_real_jwt_bearer(exec_app):
    """Remove the mock require_auth override so the real JWT validation runs end-to-end."""
    exec_app.dependency_overrides.pop(require_auth, None)


@pytest.mark.usefixtures("_use_real_jwt_bearer")
@pytest.mark.parametrize(
    ("token_sub", "token_scope", "expected_status"),
    [
        pytest.param("self", "callback", 200, id="callback-token-matching-sub-accepted"),
        pytest.param(
            "11111111-1111-1111-1111-111111111111",
            "callback",
            403,
            id="callback-token-for-other-callback-rejected",
        ),
        pytest.param("self", "execution", 403, id="execution-scope-token-rejected"),
    ],
)
def test_run_validates_token_scope_and_sub(client, queued_callback, token_sub, token_scope, expected_status):
    """The exchange endpoint only accepts a callback-scope JWT whose sub is this callback's id."""
    sub = str(queued_callback.id) if token_sub == "self" else token_sub
    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": sub,
        "scope": token_scope,
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    resp = client.patch(f"/execution/callbacks/{queued_callback.id}/run")
    assert resp.status_code == expected_status, resp.json()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
@pytest.mark.parametrize(
    ("token_sub", "token_scope", "expected_status"),
    [
        pytest.param("self", "execution", 204, id="execution-token-matching-sub-accepted"),
        pytest.param("other", "execution", 403, id="execution-token-for-other-callback-rejected"),
        pytest.param(
            "00000000-0000-0000-0000-000000000000",
            "execution",
            404,
            id="execution-token-for-unknown-subject-rejected",
        ),
        pytest.param("self", "callback", 403, id="callback-scope-token-rejected"),
    ],
)
def test_state_validates_token_scope_and_sub(
    client, running_callback, other_callback, token_sub, token_scope, expected_status
):
    """
    Reporting state needs the execution token minted by /run, not the admission ticket.

    A callback-scope token is refused here, which is the point of the swap: the single-use
    ticket buys one transition into RUNNING and nothing else.

    The two rejected execution-token cases differ by design. A sub naming another *existing*
    callback clears the live-attempt admission check and is then refused 403 by ``cb:self``,
    while a sub naming nothing at all is refused 404 by the admission check itself, which runs
    first because the parent ``authenticated_router`` declares ``require_auth`` with no scopes
    and FastAPI resolves the outermost dependency before the ``cb:self`` one.
    """
    subs = {"self": str(running_callback.id), "other": str(other_callback.id)}
    sub = subs.get(token_sub, token_sub)
    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": sub,
        "scope": token_scope,
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    resp = client.patch(f"/execution/callbacks/{running_callback.id}/state", json={"state": "success"})
    assert resp.status_code == expected_status, resp.json()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
def test_stale_attempt_token_rejected_on_get_endpoint(client, session, running_callback_with_attempt):
    """A GET endpoint accepts the current attempt_id token and rejects a stale attempt_id token."""
    from airflow.models.variable import Variable

    Variable.set("test_attempt_var", "hello", session=session)
    session.commit()
    try:
        validator = mock.AsyncMock(spec=JWTValidator)
        lifespan.registry.register_value(JWTValidator, validator)
        base_claims = {
            "sub": str(running_callback_with_attempt.id),
            "scope": "execution",
            "exp": 9999999999,
            "iat": 1000000000,
            "nbf": 1000000000,
        }

        validator.avalidated_claims.return_value = {
            **base_claims,
            "attempt_id": str(running_callback_with_attempt.attempt_id),
        }
        live_resp = client.get("/execution/variables/test_attempt_var")
        assert live_resp.status_code == 200, live_resp.json()
        assert live_resp.json()["value"] == "hello"

        validator.avalidated_claims.return_value = {
            **base_claims,
            "attempt_id": str(uuid4()),
        }
        stale_resp = client.get("/execution/variables/test_attempt_var")
        assert stale_resp.status_code == 401, stale_resp.json()
        assert stale_resp.json()["detail"] == {
            "reason": "invalid_token",
            "message": "Callback attempt token is no longer valid",
        }
    finally:
        Variable.delete("test_attempt_var", session=session)
        session.commit()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
def test_stale_attempt_token_rejected_with_older_api_version_header(
    client, session, running_callback_with_attempt
):
    """An older Airflow-API-Version header must not bypass the live callback attempt check."""
    from airflow.models.variable import Variable

    Variable.set("test_attempt_var_old_hdr", "hello", session=session)
    session.commit()
    try:
        validator = mock.AsyncMock(spec=JWTValidator)
        validator.avalidated_claims.return_value = {
            "sub": str(running_callback_with_attempt.id),
            "scope": "execution",
            "attempt_id": str(uuid4()),
            "exp": 9999999999,
            "iat": 1000000000,
            "nbf": 1000000000,
        }
        lifespan.registry.register_value(JWTValidator, validator)

        resp = client.get(
            "/execution/variables/test_attempt_var_old_hdr",
            headers={"Airflow-API-Version": "2026-12-01"},
        )
        assert resp.status_code == 401, resp.json()
        assert resp.json()["detail"] == {
            "reason": "invalid_token",
            "message": "Callback attempt token is no longer valid",
        }
    finally:
        Variable.delete("test_attempt_var_old_hdr", session=session)
        session.commit()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
@pytest.mark.parametrize(
    ("method", "url_template", "json_body"),
    [
        pytest.param("PATCH", "/execution/callbacks/{callback_id}/start", None, id="start-endpoint"),
        pytest.param(
            "PATCH",
            "/execution/callbacks/{callback_id}/state",
            {"state": "success"},
            id="state-endpoint",
        ),
    ],
)
def test_stale_attempt_token_rejected_by_live_attempt_check(
    client, running_callback_with_attempt, method, url_template, json_body
):
    """Once a callback moves to a new attempt_id, a previous attempt's token is rejected by require_auth on all HTTP methods."""
    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": str(running_callback_with_attempt.id),
        "scope": "execution",
        "attempt_id": str(uuid4()),
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    url = url_template.format(callback_id=running_callback_with_attempt.id)
    resp = client.request(method, url, json=json_body)
    assert resp.status_code == 401, resp.json()
    assert resp.json()["detail"] == {
        "reason": "invalid_token",
        "message": "Callback attempt token is no longer valid",
    }


@pytest.mark.usefixtures("_use_real_jwt_bearer")
def test_jwt_reissue_middleware_preserves_attempt_id(client, running_callback_with_attempt, time_machine):
    """When JWTReissueMiddleware refreshes a callback execution token, attempt_id is preserved."""
    moment = 1743451846
    attempt_id = str(running_callback_with_attempt.attempt_id)
    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": str(running_callback_with_attempt.id),
        "scope": "execution",
        "attempt_id": attempt_id,
        "iat": moment,
        "exp": moment + 60,
    }
    time_machine.move_to(moment + 55, tick=False)
    lifespan.registry.register_value(JWTValidator, validator)

    resp = client.patch(
        f"/execution/callbacks/{running_callback_with_attempt.id}/state",
        json={"state": "success"},
    )

    assert resp.status_code == 204, resp.json()
    refreshed = jwt.decode(resp.headers["Refreshed-API-Token"], options={"verify_signature": False})
    assert refreshed["scope"] == "execution"
    assert refreshed["sub"] == str(running_callback_with_attempt.id)
    assert refreshed["attempt_id"] == attempt_id
