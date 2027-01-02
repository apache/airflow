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
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import timedelta
from threading import Barrier, Event
from unittest import mock
from uuid import UUID

import pytest
from fastapi import APIRouter, FastAPI, Request
from sqlalchemy import delete, event, select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session
from uuid6 import uuid7

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.dag_parsing import (
    MAX_PUBLICATION_BYTES,
    DagParseResultBody,
    ProcessorWorkItem,
)
from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun, TaskInstance, TIRunContext
from airflow.api_fastapi.execution_api.datamodels.token import DagProcessorClaims, DagProcessorToken
from airflow.api_fastapi.execution_api.routes.dag_parsing import DagParsingRoute, _validate_job, get_bundles
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.api_fastapi.execution_api.versions import bundle
from airflow.callbacks.callback_requests import (
    DagCallbackRequest,
    DagRunContext,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.dag_processing.bundles.manager import DagBundlesManager, _get_bundle_config_source
from airflow.dag_processing.collection import (
    DagModelOperation,
    reject_dags_owned_by_other_bundles,
    reject_unpublishable_dags,
    update_dag_parsing_results_in_db,
)
from airflow.jobs.job import Job, JobState
from airflow.models.asset import DagScheduleAssetReference
from airflow.models.callback import DagProcessorCallback
from airflow.models.dag import DagModel
from airflow.models.dag_processor_publication_receipt import DagProcessorPublicationReceipt
from airflow.models.dag_processor_work_claim import DagProcessorWorkClaim
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DagPriorityParsingRequest
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagcode import DagCode
from airflow.models.dagwarning import DagWarning
from airflow.models.errors import ParseImportError
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.team import Team
from airflow.sdk import DAG, Asset
from airflow.sdk.api.datamodels._generated import ProcessorWorkItem as SDKProcessorWorkItem
from airflow.serialization.serialized_objects import LazyDeserializedDAG
from airflow.utils.db_cleanup import run_cleanup
from airflow.utils.session import create_session

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_callbacks,
    clear_db_dag_bundles,
    clear_db_dag_parsing_requests,
    clear_db_dags,
    clear_db_import_errors,
    clear_db_jobs,
)

pytestmark = pytest.mark.db_test
SESSION_ID = UUID("00000000-0000-0000-0000-0000000000aa")


@pytest.fixture(autouse=True)
def clean_db(time_machine):
    time_machine.move_to("2026-10-05T12:00:00Z", tick=False)
    clear_db_jobs()
    clear_db_callbacks()
    clear_db_dag_parsing_requests()
    clear_db_dags()
    clear_db_import_errors()
    clear_db_dag_bundles()
    yield
    clear_db_jobs()
    clear_db_callbacks()
    clear_db_dag_parsing_requests()
    clear_db_dags()
    clear_db_import_errors()
    clear_db_dag_bundles()


@pytest.fixture
def job(session, exec_app):
    job = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
    job.session_id = SESSION_ID
    job.registration_id = uuid7()
    job.bundle_names = ["bundle"]
    session.add_all([job, DagBundleModel(name="bundle"), DagBundleModel(name="other")])
    session.commit()

    async def authenticate(request: Request):
        return DagProcessorToken(
            id=SESSION_ID,
            claims=DagProcessorClaims(exp=1, job_id=job.id, dag_bundles=frozenset({"bundle"})),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    return job


@pytest.fixture
def body():
    dag = DAG("published", schedule=None)
    dag.fileloc = "/worker-only/dags/a.py"
    dag.relative_fileloc = "a.py"
    return {
        "attempt_id": str(uuid7()),
        "dispatch_sequence": 1,
        "bundle_name": "bundle",
        "relative_fileloc": "a.py",
        "bundle_version": "v1",
        "version_data": {"ref": "v1"},
        "parse_duration": 0.5,
        "serialized_dags": [LazyDeserializedDAG.from_dag(dag).data],
        "source_codes": [{"source_code": "# captured on worker", "language": "python"}],
        "dag_source_indexes": {dag.dag_id: 0},
    }


@mock.patch.object(
    ParseImportError, "full_file_path", autospec=True, side_effect=AssertionError("Server constructed bundle")
)
@mock.patch("airflow.listeners.listener.get_listener_manager", autospec=True)
def test_import_error_listeners_get_bundle_relative_paths(
    get_listener_manager, full_file_path, client, job, body
):
    hook = get_listener_manager.return_value.hook
    body.update(serialized_dags=[], source_codes=[], dag_source_indexes={}, import_errors={"a.py": "broken"})
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2, import_errors={"a.py": "still broken"})
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200

    hook.on_new_dag_import_error.assert_called_once_with(
        filename="a.py", stacktrace="broken", bundle_name="bundle", relative_fileloc="a.py"
    )
    hook.on_existing_dag_import_error.assert_called_once_with(
        filename="a.py", stacktrace="still broken", bundle_name="bundle", relative_fileloc="a.py"
    )
    full_file_path.assert_not_called()


@pytest.mark.parametrize("source", ["# captured on worker", "", None])
@mock.patch.object(DagCode, "code", autospec=True, side_effect=AssertionError("Server read source"))
def test_publishes_worker_source_without_filesystem_access(mock_code, client, session, job, body, source):
    body["source_codes"][0]["source_code"] = source
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert response.status_code == 200, response.json()
    assert session.get(DagModel, "published").relative_fileloc == "a.py"
    assert session.scalar(select(SerializedDagModel)).dag_id == "published"
    assert session.scalar(select(DagCode)).source_code == (
        source if source is not None else "Source unavailable"
    )
    assert session.scalar(select(DagProcessorPublicationReceipt)).attempt_id == UUID(body["attempt_id"])
    mock_code.assert_not_called()


def test_replay_returns_receipt_without_rewriting_metadata(client, session, job, body, time_machine):
    first = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert first.status_code == 200, first.json()
    parsed_at = session.get(DagModel, "published").last_parsed_time
    time_machine.shift(10)
    replay = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert replay.json() == first.json()
    session.expire_all()
    assert session.get(DagModel, "published").last_parsed_time == parsed_at
    assert len(session.scalars(select(DagProcessorPublicationReceipt)).all()) == 1


@pytest.mark.parametrize("first", ["parse", "inventory"])
def test_parse_and_inventory_receipts_have_separate_namespaces(client, session, exec_app, job, first):
    session.add_all([DagBundleModel(name="inventory"), DagBundleModel(name="a.py")])
    job.bundle_names = ["inventory", "a.py"]
    session.commit()

    async def authenticate(request: Request):
        return DagProcessorToken(
            id=job.session_id,
            claims=DagProcessorClaims(exp=1, job_id=job.id, dag_bundles=frozenset(job.bundle_names)),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    publications = {
        "parse": (
            f"/execution/jobs/{job.id}/parse-results",
            {
                "attempt_id": str(uuid7()),
                "dispatch_sequence": 2,
                "bundle_name": "inventory",
                "relative_fileloc": "a.py",
                "parse_duration": 0.5,
                "serialized_dags": [],
                "source_codes": [],
                "dag_source_indexes": {},
                "import_errors": {"a.py": "Import failed"},
            },
        ),
        "inventory": (
            f"/execution/jobs/{job.id}/bundles/a.py/inventory",
            {
                "attempt_id": str(uuid7()),
                "dispatch_sequence": 2,
                "expected_revision": None,
                "files": [],
            },
        ),
    }
    publications[first][1]["dispatch_sequence"] = 3
    second = "inventory" if first == "parse" else "parse"
    receipts = {}
    for kind in (first, second, first, second):
        url, payload = publications[kind]
        response = client.post(url, json=payload)
        assert response.status_code == 200, response.json()
        if kind in receipts:
            assert response.json() == receipts[kind]
        else:
            receipts[kind] = response.json()

    stored = session.scalars(select(DagProcessorPublicationReceipt)).all()
    assert len(stored) == 2
    assert {receipt.attempt_id for receipt in stored} == {
        UUID(payload["attempt_id"]) for _, payload in publications.values()
    }
    error = session.scalar(select(ParseImportError))
    assert (error.bundle_name, error.filename) == ("inventory", "a.py")


@pytest.mark.parametrize("paused", [True, False])
def test_publication_preserves_pause_on_creation_and_existing_pause_state(client, session, job, body, paused):
    body["serialized_dags"][0]["dag"]["is_paused_upon_creation"] = paused
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    assert session.get(DagModel, "published").is_paused is paused
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2)
    body["serialized_dags"][0]["dag"]["is_paused_upon_creation"] = not paused
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    session.expire_all()
    assert session.get(DagModel, "published").is_paused is paused


@pytest.mark.parametrize(
    ("change", "reason"), [("payload", "publication_conflict"), ("attempt", "publication_superseded")]
)
def test_rejects_conflicting_or_superseded_publication(client, session, job, body, change, reason):
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    if change == "payload":
        body["parse_duration"] = 99
    else:
        body["attempt_id"] = str(uuid7())
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert response.status_code == 409
    assert response.json()["detail"]["reason"] == reason
    assert session.get(DagModel, "published").last_parse_duration == 0.5


@conf_vars({("core", "min_serialized_dag_update_interval"): "0"})
def test_newer_result_supersedes_old_attempt(client, session, job, body):
    original = deepcopy(body)
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2, parse_duration=2.0)
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=original).status_code == 409
    session.expire_all()
    assert session.get(DagModel, "published").last_parse_duration == 2.0
    assert len(session.scalars(select(DagProcessorPublicationReceipt)).all()) == 1


def _get_import_error(session) -> str | None:
    return session.scalar(
        select(ParseImportError.stacktrace).where(
            ParseImportError.bundle_name == "bundle", ParseImportError.filename == "a.py"
        )
    )


def _add_dag(dag_id, relative_fileloc="a.py"):
    dag = DAG(dag_id, schedule=None)
    dag.fileloc = f"/worker-only/dags/{relative_fileloc}"
    dag.relative_fileloc = relative_fileloc
    return LazyDeserializedDAG.from_dag(dag).data


def test_allows_file_relocation_within_a_bundle(client, session, job, body):
    session.add(DagModel(dag_id="published", bundle_name="bundle", relative_fileloc="old.py", is_stale=False))
    session.commit()
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert response.status_code == 200, response.json()
    session.expire_all()
    assert session.get(DagModel, "published").relative_fileloc == "a.py"
    assert _get_import_error(session) is None


@pytest.mark.parametrize(
    ("is_stale", "old_bundle_active", "broken_source", "moves"),
    [
        pytest.param(False, True, None, False, id="live"),
        pytest.param(True, True, "old.zip/old.py", False, id="stale_but_broken"),
        pytest.param(True, True, "old.zip", False, id="stale_but_archive_broken"),
        pytest.param(True, True, None, True, id="stale"),
        pytest.param(True, False, "old.zip/old.py", True, id="stale_in_removed_bundle"),
    ],
)
def test_dag_moves_to_another_bundle_only_once_the_old_one_drops_it(
    client, session, job, body, is_stale, old_bundle_active, broken_source, moves
):
    session.get(DagBundleModel, "other").active = old_bundle_active
    session.add(
        DagModel(
            dag_id="published", bundle_name="other", relative_fileloc="old.zip/old.py", is_stale=is_stale
        )
    )
    session.flush()
    session.add(DagVersion(dag_id="published", bundle_name="other"))
    if broken_source:
        session.add(
            ParseImportError(
                filename=broken_source, bundle_name="other", timestamp=timezone.utcnow(), stacktrace="broken"
            )
        )
    body["serialized_dags"].append(_add_dag("neighbour"))
    body["dag_source_indexes"]["neighbour"] = 0
    session.commit()

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    session.expire_all()
    assert session.get(DagModel, "published").bundle_name == ("bundle" if moves else "other")
    neighbour = session.get(DagModel, "neighbour")
    assert neighbour.bundle_name == "bundle"
    # Unlike an invalid Dag, a refused one does not make the Dags defined beside it stale.
    assert neighbour.is_stale is False
    assert neighbour.has_import_errors is False
    import_error = _get_import_error(session)
    if moves:
        assert import_error is None
    else:
        assert "Dag 'published' belongs to bundle 'other'" in import_error


def test_refused_dags_are_all_reported_beside_an_invalid_one(client, session, job, body):
    session.add_all(
        DagModel(dag_id=dag_id, bundle_name="other", relative_fileloc="old.py", is_stale=False)
        for dag_id in ("published", "also_refused")
    )
    session.commit()
    invalid = _add_dag("invalid")
    invalid["dag"]["tasks"] = "invalid"
    for dag in (_add_dag("also_refused"), invalid, _add_dag("neighbour")):
        body["serialized_dags"].append(dag)
        body["dag_source_indexes"][dag["dag"]["dag_id"]] = 0

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    import_error = _get_import_error(session)
    for expected in (
        "does not match the schema",
        "Dag 'published' belongs to",
        "Dag 'also_refused' belongs to",
    ):
        assert expected in import_error
    # The invalid Dag puts the file in error, whatever was refused beside it.
    assert session.get(DagModel, "neighbour").is_stale is True


@pytest.mark.parametrize(
    ("failure", "status_code", "reason"),
    [
        ("bundle", 403, "bundle_not_granted"),
        ("job", 404, "not_found"),
        ("closed", 403, "job_closed"),
        ("replaced", 403, "job_closed"),
        ("inactive", 409, "bundle_inactive"),
        ("deleted", 403, "job_closed"),
        ("missing_bundle", 409, "bundle_inactive"),
    ],
)
def test_rejects_unauthorized_publication(client, session, job, body, failure, status_code, reason):
    job_id = job.id
    if failure == "bundle":
        body["bundle_name"] = "other"
    elif failure == "job":
        job_id += 1000
    elif failure == "closed":
        job.end_date = job.start_date
    elif failure == "replaced":
        job.session_id = None
    elif failure == "deleted":
        session.delete(job)
    elif failure == "missing_bundle":
        session.delete(session.get(DagBundleModel, "bundle"))
    else:
        session.get(DagBundleModel, "bundle").active = False
    session.commit()
    response = client.post(f"/execution/jobs/{job_id}/parse-results", json=body)
    assert response.status_code == status_code
    assert response.json()["detail"]["reason"] == reason
    assert session.get(DagModel, "published") is None
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None


@pytest.mark.parametrize(
    "failure",
    [
        "source",
        "path",
        "error_path",
        "warning",
        "duplicate",
        "dag_id",
        "relative_fileloc",
        "fileloc",
        "long_path",
        "no_result_with_dags",
        "no_result_without_error",
    ],
)
def test_invalid_result_is_rejected_without_writes(client, session, job, body, failure):
    dag = body["serialized_dags"][0]
    if failure == "source":
        body["source_codes"] = []
    elif failure == "path":
        dag["dag"]["relative_fileloc"] = "../other.py"
    elif failure == "error_path":
        body["import_errors"] = {"other.py": "error"}
    elif failure == "warning":
        body["warnings"] = [{"dag_id": "other", "warning_type": "duplicate dag id", "message": "error"}]
    elif failure == "duplicate":
        body["serialized_dags"].append(deepcopy(dag))
    elif failure == "long_path":
        body["parsed_definitions"] = ["a.py/" + "x" * 2000]
    elif failure == "no_result_with_dags":
        body.update(result_unavailable=True, import_errors={"a.py": "timed out"})
    elif failure == "no_result_without_error":
        body.update(result_unavailable=True, serialized_dags=[], source_codes=[], dag_source_indexes={})
    else:
        dag["dag"].pop(failure)
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert response.status_code == 422, response.json()
    assert session.get(DagModel, "published") is None
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        ("schema", "does not match the schema"),
        ("version", "Unsure how to deserialize version 999"),
        ("timetable", "Failed to load the timetable of Dag 'invalid'"),
        ("unloadable_timetable", "Failed to load the timetable of Dag 'invalid'"),
        ("deadline", "cannot be deserialized"),
        ("stored_deadline", "must list its deadline alert definitions"),
        ("plugin", "provided by a plugin belonging to team_b"),
    ],
)
@mock.patch(
    "airflow.dag_processing.collection.get_scheduling_class_teams",
    autospec=True,
    return_value={"airflow.timetables.simple.OnceTimetable": {"team_b"}},
)
def test_invalid_dag_is_dropped_without_failing_its_container(
    get_teams, client, session, job, body, failure, message
):
    invalid = DAG("invalid", schedule="@once")
    invalid.fileloc = "/worker-only/dags/bundle.zip/b.py"
    invalid.relative_fileloc = "bundle.zip/b.py"
    document = LazyDeserializedDAG.from_dag(invalid).data
    body["relative_fileloc"] = "bundle.zip"
    body["serialized_dags"][0]["dag"]["relative_fileloc"] = "bundle.zip/a.py"
    body["serialized_dags"].append(document)
    body["dag_source_indexes"]["invalid"] = 0
    if failure == "schema":
        document["dag"]["tasks"] = "invalid"
    elif failure == "version":
        document["__version"] = 999
    elif failure == "timetable":
        document["dag"].pop("timetable")
    elif failure == "unloadable_timetable":
        document["dag"]["timetable"]["__type"] = "unregistered.Timetable"
    elif failure == "deadline":
        document["dag"]["deadline"] = [{}]
    elif failure == "stored_deadline":
        document["dag"]["deadline"] = [str(uuid7())]

    with conf_vars({("core", "multi_team"): str(failure == "plugin")}):
        response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    assert session.get(DagModel, "published").is_stale is False
    assert session.get(DagModel, "invalid") is None
    (error,) = session.scalars(select(ParseImportError)).all()
    assert error.filename == "bundle.zip/b.py"
    assert message in error.stacktrace
    assert session.scalar(select(DagProcessorPublicationReceipt)) is not None


def test_invalid_dag_stales_the_dags_defined_beside_it(client, session, job, body):
    invalid = DAG("invalid", schedule=None)
    invalid.fileloc = "/worker-only/dags/a.py"
    invalid.relative_fileloc = "a.py"
    document = LazyDeserializedDAG.from_dag(invalid).data
    document["dag"]["tasks"] = "invalid"
    body["serialized_dags"].append(document)
    body["dag_source_indexes"]["invalid"] = 0

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    # As in DB mode, the import error names the file, so every Dag defined in it goes stale.
    sibling = session.get(DagModel, "published")
    assert sibling.is_stale is True
    assert sibling.has_import_errors is True
    assert session.get(DagModel, "invalid") is None
    (error,) = session.scalars(select(ParseImportError)).all()
    assert error.filename == "a.py"


@pytest.mark.parametrize("relative_fileloc", ["bundle.zip/a.py", "bundle.zip/b.py"], ids=["same", "moved"])
def test_invalid_dag_with_a_stored_row_goes_stale(client, session, job, body, relative_fileloc):
    body["relative_fileloc"] = "bundle.zip"
    document = body["serialized_dags"][0]
    document["dag"]["relative_fileloc"] = "bundle.zip/a.py"
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    stored_hashes = session.scalars(select(SerializedDagModel.dag_hash)).all()

    document["dag"]["relative_fileloc"] = relative_fileloc
    document["dag"]["tasks"] = "invalid"
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2)
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    assert session.get(DagModel, "published").is_stale is True
    assert session.scalars(select(SerializedDagModel.dag_hash)).all() == stored_hashes
    (error,) = session.scalars(select(ParseImportError)).all()
    assert error.filename == relative_fileloc


@mock.patch(
    "airflow.api_fastapi.execution_api.routes.dag_parsing._validate_job",
    autospec=True,
    side_effect=_validate_job,
)
@mock.patch(
    "airflow.api_fastapi.execution_api.routes.dag_parsing.reject_unpublishable_dags",
    autospec=True,
    side_effect=reject_unpublishable_dags,
)
def test_dags_are_checked_before_the_job_is_locked(reject, validate_job, client, job, body):
    calls = mock.Mock()
    calls.attach_mock(reject, "reject")
    calls.attach_mock(validate_job, "validate_job")

    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200

    assert [name for name, *_ in calls.mock_calls] == ["reject", "validate_job"]


@mock.patch("airflow.api_fastapi.execution_api.routes.dag_parsing.MAX_PUBLICATION_BYTES", 10)
@pytest.mark.parametrize("chunked", [False, True], ids=["declared", "chunked"])
@pytest.mark.parametrize("path", ["parse-results", "bundles/bundle/inventory"])
def test_rejects_a_body_over_the_limit_before_reading_it(client, session, job, body, path, chunked):
    content = json.dumps(body).encode()
    response = client.post(
        f"/execution/jobs/{job.id}/{path}",
        content=iter([content]) if chunked else content,
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 413, response.json()
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None


def test_client_disconnect_during_the_body_is_a_bad_request():
    app = FastAPI()
    router = APIRouter(route_class=DagParsingRoute)

    @router.post("/echo")
    def echo(body: dict[str, str]) -> dict[str, str]:
        return body

    app.include_router(router)
    messages = iter(
        [{"type": "http.request", "body": b'{"key":', "more_body": True}, {"type": "http.disconnect"}]
    )
    sent = []

    async def receive():
        return next(messages)

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/echo",
        "root_path": "",
        "query_string": b"",
        "headers": [(b"content-type", b"application/json")],
        "http_version": "1.1",
        "scheme": "http",
        "server": ("testserver", 80),
        "client": ("testclient", 1),
    }

    asyncio.run(app(scope, receive, send))

    assert sent[0]["status"] == 400


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("dag_id", "d" * 251),
        ("dag_id", "nested/dag"),
        ("tags", ["t" * 101]),
        ("fileloc", "/" + "f" * 2000),
    ],
    ids=["long_dag_id", "dag_id_with_slash", "long_tag", "long_fileloc"],
)
def test_rejects_dag_metadata_the_database_cannot_hold(client, session, job, body, field, value):
    body["serialized_dags"][0]["dag"][field] = value
    if field == "dag_id":
        body["dag_source_indexes"] = {value: 0}

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 422, response.json()
    assert session.scalar(select(DagModel)) is None
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None


def test_rejects_non_json_version_metadata(client, session, job, body):
    body["version_data"] = {"invalid": float("nan")}
    response = client.post(f"/execution/jobs/{job.id}/parse-results", content=json.dumps(body))
    assert response.status_code == 422
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None


@mock.patch(
    "airflow.dag_processing.collection._update_import_errors",
    autospec=True,
    side_effect=RuntimeError("write failed"),
)
def test_diagnostic_failure_rolls_back_metadata_and_receipt(mock_update, client, session, job, body):
    with pytest.raises(RuntimeError, match="write failed"):
        client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert session.get(DagModel, "published") is None
    assert session.scalar(select(SerializedDagModel)) is None
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None


def test_empty_result_clears_file_errors_and_has_replay_receipt(client, session, job, body):
    body.update(serialized_dags=[], source_codes=[], dag_source_indexes={}, import_errors={"a.py": "broken"})
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    assert session.scalar(select(ParseImportError)) is not None
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2, import_errors={})
    result = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert result.status_code == 200, result.json()
    assert session.scalar(select(ParseImportError)) is None
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).json() == result.json()


def test_container_result_keeps_member_errors_and_source(client, session, job, body):
    body["relative_fileloc"] = "bundle.zip"
    body["serialized_dags"][0]["dag"]["relative_fileloc"] = "bundle.zip/a.py"
    body["parsed_definitions"] = ["bundle.zip/a.py", "bundle.zip/b.py"]
    body["import_errors"] = {"bundle.zip/b.py": "bad member"}
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert response.status_code == 200, response.json()
    assert session.scalar(select(ParseImportError)).filename == "bundle.zip/b.py"


@pytest.mark.parametrize(
    ("parsed_seconds_ago", "stale"),
    [(10, False), (100, True), (None, False)],
    ids=["within_threshold", "past_threshold", "never_parsed"],
)
@conf_vars({("dag_processor", "stale_dag_threshold"): "50"})
def test_failed_container_stales_members_after_the_threshold(
    client, session, job, body, parsed_seconds_ago, stale
):
    last_parsed_time = None
    if parsed_seconds_ago is not None:
        last_parsed_time = timezone.utcnow() - timedelta(seconds=parsed_seconds_ago)
    session.add(
        DagModel(
            dag_id="member",
            bundle_name="bundle",
            relative_fileloc="bundle.zip/a.py",
            last_parsed_time=last_parsed_time,
            is_stale=False,
        )
    )
    session.commit()
    body.update(
        relative_fileloc="bundle.zip",
        serialized_dags=[],
        source_codes=[],
        dag_source_indexes={},
        import_errors={"bundle.zip": "Cannot open archive"},
    )

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    session.expire_all()
    assert session.get(DagModel, "member").is_stale is stale


@pytest.mark.parametrize(
    ("result_unavailable", "parsed_seconds_ago", "stale", "has_import_errors"),
    [(True, 10, False, False), (True, 100, True, False), (False, 10, True, True)],
    ids=["no_result_within_threshold", "no_result_past_threshold", "import_error"],
)
@conf_vars({("dag_processor", "stale_dag_threshold"): "50"})
def test_file_without_a_result_keeps_its_dags_within_the_threshold(
    client, session, job, body, result_unavailable, parsed_seconds_ago, stale, has_import_errors
):
    session.add(
        DagModel(
            dag_id="existing",
            bundle_name="bundle",
            relative_fileloc="a.py",
            last_parsed_time=timezone.utcnow() - timedelta(seconds=parsed_seconds_ago),
            is_stale=False,
            is_paused=False,
            next_dagrun_create_after=timezone.utcnow() - timedelta(minutes=1),
        )
    )
    session.commit()
    body.update(
        serialized_dags=[],
        source_codes=[],
        dag_source_indexes={},
        import_errors={"a.py": "The parsing result was not published: timed out."},
        result_unavailable=result_unavailable,
    )

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    session.expire_all()
    existing = session.get(DagModel, "existing")
    assert existing.is_stale is stale
    assert existing.has_import_errors is has_import_errors
    scheduled = [dag.dag_id for dag in DagModel.dags_needing_dagruns(session)[0]]
    assert scheduled == ([] if stale else ["existing"])
    assert session.scalar(select(ParseImportError.filename)) == "a.py"


def test_warnings_of_a_dropped_dag_are_not_stored(client, session, job, body):
    body["serialized_dags"][0]["dag"]["tasks"] = "invalid"
    body["warnings"] = [{"dag_id": "published", "warning_type": "non-existent pool", "message": "No pool"}]

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    assert session.get(DagModel, "published") is None
    assert session.scalar(select(DagWarning)) is None


def _validate_job_then_reassign_the_bundle(job_id, token, *, session, for_update=True):
    _validate_job(job_id, token, session=session, for_update=for_update)
    session.get(DagBundleModel, "bundle").teams = [Team(name=f"team_{uuid7().hex}")]
    session.flush()


@mock.patch(
    "airflow.api_fastapi.execution_api.routes.dag_parsing._validate_job",
    autospec=True,
    side_effect=_validate_job_then_reassign_the_bundle,
)
@mock.patch("airflow.dag_processing.collection.get_scheduling_class_teams", autospec=True)
@conf_vars({("core", "multi_team"): "True"})
def test_plugin_team_is_checked_again_under_the_bundle_lock(
    get_teams, validate_job, client, session, job, body
):
    team = Team(name=f"team_{uuid7().hex}")
    session.get(DagBundleModel, "bundle").teams = [team]
    session.commit()
    get_teams.return_value = {"airflow.timetables.simple.NullTimetable": {team.name}}

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    assert session.get(DagModel, "published") is None
    (error,) = session.scalars(select(ParseImportError)).all()
    assert f"provided by a plugin belonging to {team.name}" in error.stacktrace


@mock.patch(
    "airflow.dag_processing.collection.DagSerialization.validate_serialized_dag",
    autospec=True,
)
@mock.patch(
    "airflow.dag_processing.collection._reject_other_teams_plugin_classes",
    autospec=True,
    return_value=[],
)
def test_plugin_refusal_precedes_deserialization(reject, deserialize, client, session, job, body):
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert response.status_code == 200, response.json()
    deserialize.assert_not_called()
    assert session.get(DagModel, "published") is None


@pytest.mark.parametrize(
    ("stage", "error"),
    [
        ("_build_duplicate_dag_id_warnings", ValueError("failed")),
        ("_update_dag_warnings", ValueError("failed")),
        ("SerializedDagModel.write_dag", ValueError("failed")),
        ("SerializedDAG.bulk_write_to_db", OperationalError(None, None, RuntimeError("failed"))),
    ],
)
def test_persistence_errors_do_not_leave_accepted_partial_results(
    stage, error, client, session, job, body, mocker
):
    write = mocker.patch(f"airflow.dag_processing.collection.{stage}", autospec=True, side_effect=error)
    if isinstance(error, OperationalError):
        response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
        assert response.status_code == 500
    else:
        with pytest.raises(type(error), match="failed"):
            client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    write.assert_called_once()
    assert session.get(DagModel, "published") is None
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None


def test_other_job_publication_is_not_overwritten_by_receipt_recovery(client, session, exec_app, job, body):
    first = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert first.status_code == 200
    other = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
    other.session_id = uuid7()
    other.registration_id = uuid7()
    other.bundle_names = ["bundle"]
    session.add(other)
    session.commit()
    identities = {job.id: SESSION_ID, other.id: other.session_id}

    async def authenticate(request: Request):
        job_id = int(request.path_params["job_id"])
        return DagProcessorToken(
            id=identities[job_id],
            claims=DagProcessorClaims(exp=1, job_id=job_id, dag_bundles=frozenset({"bundle"})),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    newer = {**body, "attempt_id": str(uuid7()), "parse_duration": 3.0}
    assert client.post(f"/execution/jobs/{other.id}/parse-results", json=newer).status_code == 200
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).json() == first.json()
    session.expire_all()
    assert session.get(DagModel, "published").last_parse_duration == 3.0
    assert len(session.scalars(select(DagProcessorPublicationReceipt)).all()) == 2


def test_job_cleanup_removes_its_receipt(client, session, job, body):
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    session.delete(job)
    session.commit()
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None
    assert session.get(DagModel, "published") is not None


@pytest.mark.backend("postgres")
def test_concurrent_replay_commits_one_publication(client, session, job, body):
    ready = Barrier(2)
    url = f"/execution/jobs/{job.id}/parse-results"

    def publish():
        ready.wait(timeout=10)
        return client.post(url, json=body)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(publish) for _ in range(2)]
        responses = [future.result(timeout=30) for future in futures]
    assert [response.status_code for response in responses] == [200, 200]
    assert responses[0].json() == responses[1].json()
    assert len(session.scalars(select(DagProcessorPublicationReceipt)).all()) == 1


@pytest.mark.backend("postgres")
def test_publication_locks_do_not_block_foreign_key_inserts(client, session, job, body):
    statements = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(settings.engine, "before_cursor_execute", capture)
    try:
        assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
        inventory_start = len(statements)
        inventory = {
            "attempt_id": str(uuid7()),
            "dispatch_sequence": 2,
            "expected_revision": None,
            "version": "v1",
            "files": [],
        }
        response = client.post(f"/execution/jobs/{job.id}/bundles/bundle/inventory", json=inventory)
        assert response.status_code == 200, response.json()
    finally:
        event.remove(settings.engine, "before_cursor_execute", capture)

    locks = [statement for statement in statements if " FOR " in statement]
    assert any("FROM dag " in lock and "FOR NO KEY UPDATE" in lock for lock in locks)
    assert any("FROM dag_bundle " in lock and "FOR NO KEY UPDATE" in lock for lock in locks)
    assert all("FROM job " in lock for lock in locks if "FOR UPDATE" in lock)
    inventory_dag_locks = [
        statement
        for statement in statements[inventory_start:]
        if " FOR " in statement and "FROM dag " in statement
    ]
    assert inventory_dag_locks
    assert all("dag.dag_id IN" in lock for lock in inventory_dag_locks)


@pytest.mark.backend("postgres", "mysql")
def test_catalog_read_does_not_lock_the_job(client, job):
    statements = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    event.listen(settings.engine, "before_cursor_execute", capture)
    try:
        assert client.get(f"/execution/jobs/{job.id}/bundles").status_code == 200
    finally:
        event.remove(settings.engine, "before_cursor_execute", capture)

    assert any("FROM job " in statement for statement in statements)
    assert not [statement for statement in statements if " FOR " in statement]


@conf_vars({("core", "auth_manager"): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"})
@pytest.mark.parametrize("fail", [False, True])
@mock.patch("airflow.dag_processing.collection._update_import_errors", autospec=True)
def test_fab_permissions_share_publication_transaction(update_errors, client, session, job, body, fail):
    security = pytest.importorskip("airflow.providers.fab.www.security_appless")
    dag_id = f"published_{uuid7().hex}"
    body["serialized_dags"][0]["dag"]["dag_id"] = dag_id
    body["dag_source_indexes"] = {dag_id: 0}
    if fail:
        update_errors.side_effect = RuntimeError("failure after Dag permissions")
        with pytest.raises(RuntimeError, match="failure after Dag permissions"):
            client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    else:
        response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
        assert response.status_code == 200, response.json()
    session.expire_all()
    assert (session.get(DagModel, dag_id) is None) == fail
    assert (session.scalar(select(SerializedDagModel)) is None) == fail
    assert (session.scalar(select(DagProcessorPublicationReceipt)) is None) == fail
    manager = security.ApplessAirflowSecurityManager(session=session)
    assert (manager.get_resource(f"DAG:{dag_id}") is None) == fail


@conf_vars({("core", "auth_manager"): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"})
@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("legacy_exception", [False, True])
@pytest.mark.parametrize(
    ("failure", "resource_actions", "message"),
    [
        ("role", {"DAGs": {"can_read"}}, "role does not exist"),
        ("resource", {"missing_resource": {"can_read"}}, "invalid resource name"),
        ("permission", {"DAGs": {"missing_permission"}}, "invalid permissions"),
    ],
)
def test_invalid_fab_access_control_rejects_and_rolls_back_publication(
    client, session, job, body, existing, legacy_exception, failure, resource_actions, message, monkeypatch
):
    security = pytest.importorskip("airflow.providers.fab.www.security_appless")
    if legacy_exception:
        override = pytest.importorskip("airflow.providers.fab.auth_manager.security_manager.override")
        monkeypatch.setattr(override, "DagAccessControlValidationError", override.FabException, raising=False)
    dag_id = f"published_{uuid7().hex}"
    role_name = f"role_{uuid7().hex}"
    manager = security.ApplessAirflowSecurityManager(session=session)
    role = manager.add_role(role_name) if failure != "role" else None
    body["serialized_dags"][0]["dag"]["dag_id"] = dag_id
    body["dag_source_indexes"] = {dag_id: 0}
    original_attempt = UUID(body["attempt_id"])
    if existing:
        assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    dag = DAG(dag_id, schedule=None, access_control={role_name: resource_actions})
    body["serialized_dags"][0]["dag"]["access_control"] = LazyDeserializedDAG.from_dag(dag).data["dag"][
        "access_control"
    ]
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2, parse_duration=2.0)

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 422
    assert response.json()["detail"]["reason"] == "invalid_dag"
    assert message in response.json()["detail"]["message"]
    assert dag_id in response.json()["detail"]["message"]
    session.expire_all()
    stored_dag = session.get(DagModel, dag_id)
    receipt = session.scalar(select(DagProcessorPublicationReceipt))
    if existing:
        assert stored_dag.last_parse_duration == 0.5
        assert not stored_dag.is_stale
        assert receipt.attempt_id == original_attempt
    else:
        assert stored_dag is None
        assert receipt is None
    assert len(session.scalars(select(SerializedDagModel)).all()) == int(existing)
    assert len(session.scalars(select(DagVersion)).all()) == int(existing)
    assert len(session.scalars(select(DagCode)).all()) == int(existing)
    assert session.scalar(select(ParseImportError)) is None
    assert (manager.get_resource(f"DAG:{dag_id}") is not None) == existing
    if role is not None:
        session.delete(role)
        session.commit()


@conf_vars({("core", "auth_manager"): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"})
@mock.patch.object(Session, "commit", autospec=True)
def test_fab_backend_exception_is_not_reported_as_invalid_dag(commit, client, session, job, body):
    override = pytest.importorskip("airflow.providers.fab.auth_manager.security_manager.override")
    dag_id = f"published_{uuid7().hex}"
    body["serialized_dags"][0]["dag"]["dag_id"] = dag_id
    body["dag_source_indexes"] = {dag_id: 0}
    commit.side_effect = OperationalError(None, None, RuntimeError("temporary database failure"))

    with pytest.raises(override.FabException) as error:
        client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert isinstance(error.value.__cause__, OperationalError)
    commit.assert_called_once()
    assert session.get(DagModel, dag_id) is None
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None
    assert session.scalar(select(ParseImportError)) is None


@conf_vars({("core", "auth_manager"): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"})
def test_transient_permission_failure_remains_server_error(client, session, job, body, mocker):
    fab = pytest.importorskip("airflow.providers.fab.auth_manager.fab_auth_manager")
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    original_attempt = UUID(body["attempt_id"])
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2, parse_duration=2.0)
    sync_permissions = mocker.patch.object(
        fab.FabAuthManager,
        "sync_dag_perms",
        autospec=True,
        side_effect=OperationalError(None, None, RuntimeError("temporary database failure")),
    )

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 500
    sync_permissions.assert_called_once()
    session.expire_all()
    stored_dag = session.get(DagModel, "published")
    assert stored_dag.last_parse_duration == 0.5
    assert not stored_dag.is_stale
    assert session.scalar(select(DagProcessorPublicationReceipt)).attempt_id == original_attempt
    assert session.scalar(select(ParseImportError)) is None


@pytest.mark.parametrize("ineligible", [None, "active_bundle", "active_dag", "version"])
def test_recovers_only_orphaned_legacy_dags(client, session, job, body, ineligible):
    previous_bundle = session.get(DagBundleModel, "other")
    previous_bundle.active = ineligible == "active_bundle"
    session.add(
        DagModel(
            dag_id="published",
            bundle_name="other",
            relative_fileloc=None,
            fileloc="/old-host/dags/a.py",
            is_stale=ineligible != "active_dag",
        )
    )
    session.flush()
    if ineligible == "version":
        session.add(DagVersion(dag_id="published", bundle_name="other"))
    session.commit()
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert response.status_code == 200, response.json()
    session.expire_all()
    dag = session.get(DagModel, "published")
    assert dag.bundle_name == ("other" if ineligible else "bundle")
    assert (_get_import_error(session) is not None) == bool(ineligible)
    if ineligible is None:
        assert dag.relative_fileloc == "a.py"
        assert not dag.is_stale


def _delete_teams(teams, *, session) -> None:
    session.rollback()
    names = [team.name for team in teams]
    for bundle_name in ("bundle", "other"):
        session.get(DagBundleModel, bundle_name).teams = []
    session.flush()
    session.execute(delete(Team).where(Team.name.in_(names)))
    session.commit()


def _remove_other_bundle_from_config(publishing_team: str | None, *, session) -> None:
    config = {
        "name": "bundle",
        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
        "kwargs": {"path": "/dags"},
        "team_name": publishing_team,
    }
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): json.dumps([config]),
        }
    ):
        _get_bundle_config_source.cache_clear()
        DagBundlesManager().sync_bundles_to_db(session=session)
    _get_bundle_config_source.cache_clear()
    session.commit()


@conf_vars({("core", "multi_team"): "True"})
@pytest.mark.parametrize("publishing_team", ["same", "other", None])
@pytest.mark.parametrize("relative_fileloc", [None, "old.py"], ids=["legacy", "versioned"])
def test_dag_move_from_a_removed_bundle_stays_within_a_team(
    client, session, job, body, publishing_team, relative_fileloc
):
    teams = {key: Team(name=f"team_{uuid7().hex}") for key in ("same", "other")}
    session.get(DagBundleModel, "other").teams = [teams["same"]]
    session.add_all(teams.values())
    session.commit()
    _remove_other_bundle_from_config(
        teams[publishing_team].name if publishing_team else None, session=session
    )
    session.add(
        DagModel(
            dag_id="published",
            bundle_name="other",
            relative_fileloc=relative_fileloc,
            fileloc="/old/a.py",
            is_stale=True,
        )
    )
    session.flush()
    if relative_fileloc is not None:
        session.add(DagVersion(dag_id="published", bundle_name="other"))
    session.commit()
    try:
        response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

        assert response.status_code == 200, response.json()
        session.expire_all()
        moves = publishing_team == "same"
        assert session.get(DagModel, "published").bundle_name == ("bundle" if moves else "other")
        if not moves:
            assert "does not share a team with bundle 'bundle'" in _get_import_error(session)
    finally:
        _delete_teams(teams.values(), session=session)


@conf_vars({("core", "multi_team"): "True"})
@pytest.mark.parametrize("state", ["live", "broken", "stale"])
def test_refusal_does_not_describe_another_teams_dag(client, session, job, body, state):
    owner, publisher = Team(name=f"owner_{uuid7().hex}"), Team(name=f"publisher_{uuid7().hex}")
    session.get(DagBundleModel, "other").teams = [owner]
    session.get(DagBundleModel, "bundle").teams = [publisher]
    owner_name = owner.name
    session.add(
        DagModel(
            dag_id="published",
            bundle_name="other",
            relative_fileloc="payroll/old.py",
            is_stale=state != "live",
        )
    )
    if state == "broken":
        session.add(
            ParseImportError(
                filename="payroll", bundle_name="other", timestamp=timezone.utcnow(), stacktrace="broken"
            )
        )
    session.commit()
    try:
        response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

        assert response.status_code == 200, response.json()
        import_error = session.scalar(
            select(ParseImportError.stacktrace).where(ParseImportError.bundle_name == "bundle")
        )
        assert "Dag 'published' belongs to a bundle that does not share a team" in import_error
        for private in ("'other'", "payroll", owner_name):
            assert private not in import_error
    finally:
        _delete_teams([owner, publisher], session=session)


@conf_vars({("core", "auth_manager"): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"})
def test_failed_publication_rolls_back_permissions_when_dag_metadata_is_unchanged(
    client, session, job, body, mocker
):
    security = pytest.importorskip("airflow.providers.fab.www.security_appless")
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    original_attempt = UUID(body["attempt_id"])
    manager = security.ApplessAirflowSecurityManager(session=session)
    role_name = f"publication_{uuid7().hex}"
    role = manager.add_role(role_name)
    dag = DAG("published", schedule=None, access_control={role_name: {"can_read"}})
    body["serialized_dags"][0]["dag"]["access_control"] = LazyDeserializedDAG.from_dag(dag).data["dag"][
        "access_control"
    ]
    body.update(attempt_id=str(uuid7()), dispatch_sequence=2)
    mocker.patch(
        "airflow.dag_processing.collection._update_import_errors",
        autospec=True,
        side_effect=RuntimeError("failure after permissions"),
    )
    with pytest.raises(RuntimeError, match="failure after permissions"):
        client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    session.expire_all()
    assert not role.permissions
    assert session.scalar(select(DagProcessorPublicationReceipt)).attempt_id == original_attempt
    session.delete(role)
    session.commit()


@pytest.mark.backend("postgres")
@pytest.mark.parametrize("race_stage", ["before_persistence", "missing_row"])
def test_concurrent_creation_cannot_overwrite_another_bundle(
    client, session, exec_app, job, body, mocker, race_stage
):
    other = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
    other.session_id = uuid7()
    other.registration_id = uuid7()
    other.bundle_names = ["other"]
    session.add(other)
    session.commit()
    identities = {job.id: (job.session_id, "bundle"), other.id: (other.session_id, "other")}

    async def authenticate(request: Request):
        job_id = int(request.path_params["job_id"])
        session_id, bundle = identities[job_id]
        return DagProcessorToken(
            id=session_id,
            claims=DagProcessorClaims(exp=1, job_id=job_id, dag_bundles=frozenset({bundle})),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    checked_ownership = Event()
    second_published = Event()

    def wait_for_competitor():
        checked_ownership.set()
        assert second_published.wait(timeout=30)

    if race_stage == "before_persistence":

        def persist(**kwargs):
            if kwargs["bundle_name"] == "bundle":
                wait_for_competitor()
            return update_dag_parsing_results_in_db(**kwargs)

        mocker.patch(
            "airflow.api_fastapi.execution_api.routes.dag_parsing.update_dag_parsing_results_in_db",
            autospec=True,
            side_effect=persist,
        )
    else:
        find_orm_dags = DagModelOperation.find_orm_dags

        def find(op, *, session):
            dags = find_orm_dags(op, session=session)
            if op.bundle_name == "bundle" and not dags:
                wait_for_competitor()
            return dags

        mocker.patch.object(DagModelOperation, "find_orm_dags", autospec=True, side_effect=find)

    with ThreadPoolExecutor(max_workers=1) as executor:
        first = executor.submit(client.post, f"/execution/jobs/{job.id}/parse-results", json=body)
        try:
            assert checked_ownership.wait(timeout=30)
            second = client.post(
                f"/execution/jobs/{other.id}/parse-results", json={**body, "bundle_name": "other"}
            )
            assert second.status_code == 200, second.json()
        finally:
            second_published.set()
        first_response = first.result(timeout=30)
    assert first_response.status_code == 409, first_response.json()
    session.expire_all()
    assert session.get(DagModel, "published").bundle_name == "other"
    assert [row.job_id for row in session.scalars(select(DagProcessorPublicationReceipt))] == [other.id]


def _is_waiting_for_a_lock() -> bool:
    with create_session() as probe:
        return probe.scalar(text("SELECT count(*) FROM pg_locks WHERE NOT granted")) > 0


@pytest.mark.backend("postgres")
def test_moves_between_two_bundles_in_opposite_directions_wait_for_each_other(
    client, session, exec_app, job, body, mocker
):
    other = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
    other.session_id = uuid7()
    other.registration_id = uuid7()
    other.bundle_names = ["other"]
    session.add_all(
        [
            other,
            DagModel(dag_id="to_bundle", bundle_name="other", relative_fileloc="x.py", is_stale=True),
            DagModel(dag_id="to_other", bundle_name="bundle", relative_fileloc="y.py", is_stale=True),
        ]
    )
    session.commit()
    identities = {job.id: (job.session_id, "bundle"), other.id: (other.session_id, "other")}

    async def authenticate(request: Request):
        job_id = int(request.path_params["job_id"])
        session_id, bundle = identities[job_id]
        return DagProcessorToken(
            id=session_id,
            claims=DagProcessorClaims(exp=1, job_id=job_id, dag_bundles=frozenset({bundle})),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    reached_check = {"bundle": Event(), "other": Event()}
    release = Event()

    def check_ownership(bundle_name, *args, **kwargs):
        reached_check[bundle_name].set()
        assert release.wait(timeout=30)
        return reject_dags_owned_by_other_bundles(bundle_name, *args, **kwargs)

    mocker.patch(
        "airflow.api_fastapi.execution_api.routes.dag_parsing.reject_dags_owned_by_other_bundles",
        autospec=True,
        side_effect=check_ownership,
    )
    take_from_other = {
        **body,
        "relative_fileloc": "x.py",
        "serialized_dags": [_add_dag("to_bundle", "x.py")],
        "dag_source_indexes": {"to_bundle": 0},
    }
    take_from_bundle = {
        **body,
        "attempt_id": str(uuid7()),
        "bundle_name": "other",
        "relative_fileloc": "y.py",
        "serialized_dags": [_add_dag("to_other", "y.py")],
        "dag_source_indexes": {"to_other": 0},
    }

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(client.post, f"/execution/jobs/{job.id}/parse-results", json=take_from_other)
        assert reached_check["bundle"].wait(timeout=30)
        second = executor.submit(
            client.post, f"/execution/jobs/{other.id}/parse-results", json=take_from_bundle
        )
        try:
            # Locking its own bundle alone, the second would reach the check holding the row the first needs.
            for _ in range(300):
                if reached_check["other"].wait(timeout=0.1) or _is_waiting_for_a_lock():
                    break
            else:
                pytest.fail("The second publication neither reached the check nor waited for a lock")
            assert not reached_check["other"].is_set()
        finally:
            release.set()
        responses = [first.result(timeout=30), second.result(timeout=30)]
    assert [response.status_code for response in responses] == [200, 200]
    session.expire_all()
    assert session.get(DagModel, "to_bundle").bundle_name == "bundle"
    assert session.get(DagModel, "to_other").bundle_name == "other"


def test_complete_inventory_reconciles_only_its_bundle_and_replays(client, session, job, body):
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    session.add(DagModel(dag_id="other_bundle", bundle_name="other", relative_fileloc="a.py", is_stale=False))
    session.commit()
    inventory = {
        "attempt_id": str(uuid7()),
        "dispatch_sequence": 2,
        "expected_revision": None,
        "version": "v2",
        "files": [],
    }
    url = f"/execution/jobs/{job.id}/bundles/bundle/inventory"
    response = client.post(url, json=inventory)
    assert response.status_code == 200, response.json()
    assert client.post(url, json=inventory).json() == response.json()
    session.expire_all()
    assert session.get(DagModel, "published").is_stale
    assert not session.get(DagModel, "other_bundle").is_stale
    body.update(attempt_id=str(uuid7()), dispatch_sequence=3)
    stale = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
    assert stale.status_code == 409
    assert stale.json()["detail"]["reason"] == "source_changed"
    other = client.post(url.replace("bundle/inventory", "other/inventory"), json=inventory)
    assert other.status_code == 403
    assert other.json()["detail"]["reason"] == "bundle_not_granted"


@pytest.fixture
def clean_assets():
    clear_db_assets()
    yield
    clear_db_assets()


@pytest.mark.usefixtures("clean_assets")
@pytest.mark.parametrize("already_stale", [False, True])
def test_inventory_removes_asset_references_of_removed_dags(client, session, job, body, already_stale):
    dag = DAG("published", schedule=[Asset(name="key", uri="s3://bucket/key")])
    dag.fileloc = "/worker-only/dags/a.py"
    dag.relative_fileloc = "a.py"
    body["serialized_dags"] = [LazyDeserializedDAG.from_dag(dag).data]
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    if already_stale:
        body.update(
            attempt_id=str(uuid7()),
            dispatch_sequence=2,
            serialized_dags=[],
            source_codes=[],
            dag_source_indexes={},
        )
        response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)
        assert response.status_code == 200, response.json()
        session.expire_all()
        assert session.get(DagModel, "published").is_stale
    assert session.scalars(select(DagScheduleAssetReference.dag_id)).all() == ["published"]
    inventory = {
        "attempt_id": str(uuid7()),
        "dispatch_sequence": 3,
        "expected_revision": None,
        "version": "v2",
        "files": [],
    }

    response = client.post(f"/execution/jobs/{job.id}/bundles/bundle/inventory", json=inventory)

    assert response.status_code == 200, response.json()
    session.expire_all()
    assert session.get(DagModel, "published").is_stale
    assert session.scalar(select(DagScheduleAssetReference)) is None


def test_inventory_deactivates_dags_never_parsed_since_upgrade(client, session, job):
    session.add(
        DagModel(
            dag_id="legacy", bundle_name="bundle", relative_fileloc=None, fileloc="/old/a.py", is_stale=False
        )
    )
    session.commit()
    inventory = {
        "attempt_id": str(uuid7()),
        "dispatch_sequence": 1,
        "expected_revision": None,
        "files": ["a.py"],
    }

    response = client.post(f"/execution/jobs/{job.id}/bundles/bundle/inventory", json=inventory)

    assert response.status_code == 200, response.json()
    session.expire_all()
    assert session.get(DagModel, "legacy").is_stale


@pytest.mark.parametrize("recovery", ["member_present", "member_removed", "archive_removed"])
def test_failed_archive_inventory_preserves_members(client, session, job, body, recovery):
    body["relative_fileloc"] = "archive.zip"
    body["serialized_dags"][0]["dag"]["relative_fileloc"] = "archive.zip/dag.py"
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    session.add_all(
        [
            DagModel(dag_id="deleted", bundle_name="bundle", relative_fileloc="gone.py", is_stale=False),
            DagModel(
                dag_id="similar_prefix",
                bundle_name="bundle",
                relative_fileloc="archive.zip.other/dag.py",
                is_stale=False,
            ),
            ParseImportError(
                filename="archive.zip/broken.py",
                bundle_name="bundle",
                timestamp=timezone.utcnow(),
                stacktrace="previous error",
            ),
            ParseImportError(
                filename=None, bundle_name="bundle", timestamp=timezone.utcnow(), stacktrace="legacy error"
            ),
        ]
    )
    session.commit()
    url = f"/execution/jobs/{job.id}/bundles/bundle/inventory"
    inventory = dict(
        attempt_id=str(uuid7()),
        dispatch_sequence=2,
        expected_revision=None,
        version="v1",
        files=[],
        failed_sources=["archive.zip"],
    )
    response = client.post(url, json=inventory)
    assert response.status_code == 200, response.json()
    assert client.post(url, json=inventory).json() == response.json()
    conflict = client.post(url, json={**inventory, "failed_sources": []})
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["reason"] == "publication_conflict"
    session.expire_all()
    assert not session.get(DagModel, "published").is_stale
    assert session.get(DagModel, "deleted").is_stale
    assert session.get(DagModel, "similar_prefix").is_stale
    assert session.scalars(select(ParseImportError.filename)).all() == ["archive.zip/broken.py"]

    recovered_files = {
        "member_present": ["archive.zip/dag.py"],
        "member_removed": ["archive.zip/replacement.py"],
        "archive_removed": [],
    }[recovery]
    inventory.update(
        attempt_id=str(uuid7()),
        dispatch_sequence=3,
        expected_revision=response.json()["revision"],
        files=sorted(recovered_files),
        failed_sources=[],
    )
    complete = client.post(url, json=inventory)
    assert complete.status_code == 200, complete.json()
    assert complete.json()["revision"] != response.json()["revision"]
    session.expire_all()
    assert session.get(DagModel, "published").is_stale is (recovery != "member_present")
    assert not session.scalars(select(ParseImportError)).all()


def test_inventory_revision_fences_late_refreshes(client, session, job):
    url = f"/execution/jobs/{job.id}/bundles/bundle/inventory"
    inventory = {
        "attempt_id": str(uuid7()),
        "dispatch_sequence": 1,
        "expected_revision": None,
        "version": "v1",
        "files": ["a.py"],
    }
    first = client.post(url, json=inventory)
    assert first.status_code == 200, first.json()
    retry = {**inventory, "attempt_id": str(uuid7()), "dispatch_sequence": 2, "version": "v0"}
    late = client.post(url, json=retry)
    assert late.status_code == 409
    assert late.json()["detail"]["reason"] == "source_changed"
    retry.update(expected_revision=first.json()["revision"], version="v1")
    current = client.post(url, json=retry)
    assert current.status_code == 200
    assert current.json()["revision"] == first.json()["revision"]
    session.expire_all()
    assert session.get(DagBundleModel, "bundle").version == "v1"


@pytest.mark.parametrize("change", [None, "version", "revision"])
def test_publication_must_match_the_inventory_revision(client, session, job, body, change):
    inventory = client.post(
        f"/execution/jobs/{job.id}/bundles/bundle/inventory",
        json={
            "attempt_id": str(uuid7()),
            "dispatch_sequence": 1,
            "expected_revision": None,
            "version": "v1",
            "files": ["a.py"],
        },
    )
    assert inventory.status_code == 200, inventory.json()
    body["bundle_revision"] = inventory.json()["revision"]
    if change == "version":
        body["bundle_version"] = "v0"
    elif change == "revision":
        del body["bundle_revision"]

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    session.expire_all()
    if change is None:
        assert response.status_code == 200, response.json()
        assert session.get(DagModel, "published").bundle_version == "v1"
    else:
        assert response.status_code == 409, response.json()
        assert response.json()["detail"]["reason"] == "source_changed"
        assert session.get(DagModel, "published") is None


@pytest.mark.parametrize(
    ("failure", "status_code", "reason"),
    [
        ("bundle", 403, "bundle_not_granted"),
        ("job", 404, "not_found"),
        ("closed", 403, "job_closed"),
        ("replaced", 403, "job_closed"),
        ("deleted", 403, "job_closed"),
        ("inactive", 409, "bundle_inactive"),
        ("missing_bundle", 409, "bundle_inactive"),
        ("superseded", 409, "publication_superseded"),
    ],
)
def test_rejects_unauthorized_inventory(client, session, exec_app, job, failure, status_code, reason):
    session.add(DagModel(dag_id="published", bundle_name="bundle", relative_fileloc="a.py", is_stale=False))
    session.commit()
    job_id, bundle_name = job.id, "bundle"
    inventory = {
        "attempt_id": str(uuid7()),
        "dispatch_sequence": 2,
        "expected_revision": None,
        "version": "v1",
        "files": [],
    }
    if failure == "bundle":
        bundle_name = "other"
    elif failure == "job":
        job_id += 1000
    elif failure == "closed":
        job.end_date = job.start_date
    elif failure == "replaced":
        job.session_id = None
    elif failure == "deleted":
        session.delete(job)
    elif failure == "inactive":
        session.get(DagBundleModel, "bundle").active = False
    elif failure == "missing_bundle":
        bundle_name = "unprovisioned"

        async def authenticate(request: Request):
            return DagProcessorToken(
                id=SESSION_ID,
                claims=DagProcessorClaims(exp=1, job_id=job.id, dag_bundles=frozenset({bundle_name})),
            )

        exec_app.dependency_overrides[require_auth] = authenticate
    else:
        newer = {**inventory, "attempt_id": str(uuid7()), "dispatch_sequence": 3, "files": ["a.py"]}
        response = client.post(f"/execution/jobs/{job_id}/bundles/bundle/inventory", json=newer)
        assert response.status_code == 200, response.json()
    session.commit()

    response = client.post(f"/execution/jobs/{job_id}/bundles/{bundle_name}/inventory", json=inventory)

    assert response.status_code == status_code, response.json()
    assert response.json()["detail"]["reason"] == reason
    session.expire_all()
    assert not session.get(DagModel, "published").is_stale
    receipts = session.scalars(select(DagProcessorPublicationReceipt.attempt_id)).all()
    assert UUID(inventory["attempt_id"]) not in receipts


@pytest.mark.parametrize(
    ("failure", "status_code", "reason"),
    [("job", 404, "not_found"), ("closed", 403, "job_closed"), ("replaced", 403, "job_closed")],
)
def test_catalog_rejects_a_closed_or_foreign_job(client, session, job, failure, status_code, reason):
    job_id = job.id
    if failure == "job":
        job_id += 1000
    elif failure == "closed":
        job.end_date = job.start_date
    else:
        job.session_id = None
    session.commit()

    response = client.get(f"/execution/jobs/{job_id}/bundles")

    assert response.status_code == status_code, response.json()
    assert response.json()["detail"]["reason"] == reason


def test_catalog_lists_only_granted_active_bundles(client, exec_app, session, job):
    session.get(DagBundleModel, "other").active = False
    session.add(DagBundleModel(name="not_granted"))
    session.commit()

    async def authenticate(request: Request):
        return DagProcessorToken(
            id=SESSION_ID,
            claims=DagProcessorClaims(exp=1, job_id=job.id, dag_bundles=frozenset({"bundle", "other"})),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    response = client.get(f"/execution/jobs/{job.id}/bundles")

    assert response.status_code == 200, response.json()
    assert [bundle["name"] for bundle in response.json()] == ["bundle"]


@pytest.mark.parametrize("bundle_count", [2, 8])
def test_catalog_loads_teams_with_bounded_queries(session, job, bundle_count):
    bundles = [DagBundleModel(name=f"bundle_{index}") for index in range(bundle_count)]
    team = Team(name="catalog_team")
    bundles[0].teams = [team]
    session.add_all(bundles)
    session.commit()
    token = DagProcessorToken(
        id=SESSION_ID,
        claims=DagProcessorClaims(exp=1, job_id=job.id, dag_bundles=frozenset(b.name for b in bundles)),
    )
    try:
        with create_session() as fresh, assert_queries_count(4, session=fresh):
            result = get_bundles(job.id, session=fresh, token=token)
        assert [item.name for item in result] == [bundle.name for bundle in bundles]
        assert [item.team_name for item in result] == [team.name, *([None] * (bundle_count - 1))]
    finally:
        session.delete(team)
        session.commit()


@pytest.mark.parametrize("field", ["files", "failed_sources"])
@pytest.mark.parametrize("files", [["../a.py"], ["a.py", "a.py"], ["/a.py"]])
def test_invalid_inventory_cannot_remove_dags(client, session, job, body, files, field):
    assert client.post(f"/execution/jobs/{job.id}/parse-results", json=body).status_code == 200
    response = client.post(
        f"/execution/jobs/{job.id}/bundles/bundle/inventory",
        json={
            "attempt_id": str(uuid7()),
            "dispatch_sequence": 2,
            "expected_revision": None,
            "files": [],
            field: files,
        },
    )
    assert response.status_code == 422
    session.expire_all()
    assert not session.get(DagModel, "published").is_stale


@pytest.mark.parametrize("rejected", [False, True])
def test_empty_publication_deactivates_only_after_acceptance(client, session, job, body, rejected):
    url = f"/execution/jobs/{job.id}/parse-results"
    assert client.post(url, json=body).status_code == 200
    body.update(
        attempt_id=str(uuid7()),
        dispatch_sequence=2,
        serialized_dags=[],
        source_codes=[],
        dag_source_indexes={},
    )
    if rejected:
        body["bundle_revision"] = str(uuid7())
    response = client.post(url, json=body)
    assert response.status_code == (409 if rejected else 200)
    session.expire_all()
    assert session.get(DagModel, "published").is_stale is not rejected


def test_catalog_and_inventory_support_granted_bundle_with_slash(client, exec_app, session, job):
    session.add(DagBundleModel(name="team/bundle"))
    session.commit()

    async def authenticate(request: Request):
        return DagProcessorToken(
            id=SESSION_ID,
            claims=DagProcessorClaims(exp=1, job_id=job.id, dag_bundles=frozenset({"team/bundle"})),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    response = client.get(f"/execution/jobs/{job.id}/bundles")
    assert response.status_code == 200
    assert [bundle["name"] for bundle in response.json()] == ["team/bundle"]
    response = client.post(
        f"/execution/jobs/{job.id}/bundles/team%2Fbundle/inventory",
        json={"attempt_id": str(uuid7()), "dispatch_sequence": 1, "expected_revision": None, "files": []},
    )
    assert response.status_code == 200, response.json()


@pytest.mark.parametrize("shared_source", [True, False])
def test_publication_resolves_shared_and_distinct_dag_sources(client, session, job, body, shared_source):
    second = deepcopy(body["serialized_dags"][0])
    second["dag"]["dag_id"] = "second"
    body["serialized_dags"].append(second)
    if not shared_source:
        body["source_codes"].append({"source_code": "# second Dag", "language": "python"})
    body["dag_source_indexes"]["second"] = 0 if shared_source else 1

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    assert dict(session.execute(select(DagCode.dag_id, DagCode.source_code)).all()) == {
        "published": "# captured on worker",
        "second": "# captured on worker" if shared_source else "# second Dag",
    }


def test_factory_publication_carries_source_once(body):
    source = "x" * (42 * 1024)
    body["source_codes"][0]["source_code"] = source
    document = body["serialized_dags"][0]
    body["serialized_dags"] = []
    body["dag_source_indexes"] = {}
    for index in range(400):
        dag_id = f"factory_{index}"
        dag = deepcopy(document)
        dag["dag"]["dag_id"] = dag_id
        body["serialized_dags"].append(dag)
        body["dag_source_indexes"][dag_id] = 0

    publication = DagParseResultBody.model_validate(body)
    encoded = publication.model_dump_json().encode()

    assert len(source.encode()) * len(publication.serialized_dags) > MAX_PUBLICATION_BYTES
    assert len(encoded) < MAX_PUBLICATION_BYTES
    assert encoded.count(source.encode()) == 1


@pytest.mark.parametrize("index", [-1, 1, True, "0", 0.5])
def test_publication_rejects_invalid_source_index(client, session, job, body, index):
    body["dag_source_indexes"]["published"] = index

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 422, response.json()
    assert session.scalar(select(DagProcessorPublicationReceipt)) is None
    assert session.get(DagModel, "published") is None


@pytest.mark.parametrize("shape", ["missing_mapping", "unused_source", "no_sources", "unmapped_dag"])
@mock.patch.object(DagCode, "get_code_from_file", autospec=True)
def test_publication_rejects_incomplete_source_mapping(get_code_from_file, client, session, job, body, shape):
    if shape == "missing_mapping":
        body["dag_source_indexes"] = {}
    elif shape == "unused_source":
        body["source_codes"].append({"source_code": "unused", "language": "python"})
    elif shape == "no_sources":
        body.update(source_codes=[], dag_source_indexes={})
    else:
        second = deepcopy(body["serialized_dags"][0])
        second["dag"]["dag_id"] = "second"
        body["serialized_dags"].append(second)

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 422, response.json()
    get_code_from_file.assert_not_called()
    assert session.get(DagModel, "published") is None


@pytest.mark.parametrize("length", [1024, 1025])
def test_publication_bounds_import_error_paths(client, session, job, body, length):
    path = "a.py/" + "x" * (length - len("a.py/"))
    body.update(serialized_dags=[], source_codes=[], dag_source_indexes={}, import_errors={path: "broken"})

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == (200 if length == 1024 else 422), response.json()
    errors = session.scalars(select(ParseImportError)).all()
    assert [error.filename for error in errors] == ([path] if length == 1024 else [])
    if length > 1024:
        assert "Import-error location exceeds 1024 characters" in response.text


@pytest.mark.parametrize("field", ["relative_fileloc", "parsed_definitions"])
@pytest.mark.parametrize("length", [2000, 2001])
def test_publication_bounds_definition_paths(client, session, job, body, field, length):
    path = "a.py/" + "x" * (length - len("a.py/"))
    if field == "relative_fileloc":
        body["serialized_dags"][0]["dag"]["relative_fileloc"] = path
    else:
        body["parsed_definitions"] = [path]

    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == (200 if length == 2000 else 422), response.json()
    dag = session.get(DagModel, "published")
    if length > 2000:
        assert "Definition location exceeds 2000 characters" in response.text
        assert dag is None
    elif field == "relative_fileloc":
        assert dag.relative_fileloc == path


@mock.patch(
    "airflow.dag_processing.collection.DagSerialization.validate_serialized_dag",
    autospec=True,
    side_effect=ValueError("Dag published contains a cycle"),
)
def test_publication_records_the_validation_failure_reason(validate, client, session, job, body):
    response = client.post(f"/execution/jobs/{job.id}/parse-results", json=body)

    assert response.status_code == 200, response.json()
    assert session.scalar(select(ParseImportError.stacktrace)) == "Dag published contains a cycle"
    assert session.get(DagModel, "published") is None


def test_inventory_cleanup_does_not_load_import_error_stacktraces(client, session, job):
    session.add_all(
        ParseImportError(bundle_name="bundle", filename=path, stacktrace="traceback" * 1000)
        for path in ("a.py", "removed.py")
    )
    session.commit()
    statements = []

    def record_query(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().startswith("SELECT") and "FROM import_error" in statement:
            statements.append(statement)

    event.listen(settings.engine, "before_cursor_execute", record_query)
    try:
        response = client.post(
            f"/execution/jobs/{job.id}/bundles/bundle/inventory",
            json={
                "attempt_id": str(uuid7()),
                "dispatch_sequence": 1,
                "expected_revision": None,
                "version": "v1",
                "files": ["a.py"],
            },
        )
    finally:
        event.remove(settings.engine, "before_cursor_execute", record_query)

    assert response.status_code == 200, response.json()
    assert len(statements) == 1
    assert "stacktrace" not in statements[0]
    assert session.scalars(select(ParseImportError.filename)).all() == ["a.py"]


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
def test_requested_work_claim_survives_response_loss_and_ack_replay(client, session, job, kind):
    if kind == "callbacks":
        work = DagProcessorCallback(
            priority_weight=5,
            callback=DagCallbackRequest(
                filepath="a.py",
                bundle_name="bundle",
                bundle_version="v1",
                dag_id="published",
                run_id="run",
            ),
        )
    else:
        work = DagPriorityParsingRequest(bundle_name="bundle", relative_fileloc="a.py")
    session.add(work)
    session.commit()
    base = f"/execution/jobs/{job.id}/requested-work/{kind}"
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"], "limit": 1}
    first = client.post(f"{base}/claim", json=claim)
    assert first.status_code == 200, first.json()
    assert len(first.json()) == 1
    assert client.post(f"{base}/claim", json=claim).json() == first.json()
    assert client.post(f"{base}/claim", json={**claim, "replay_only": True}).json() == first.json()
    assert (
        client.post(f"{base}/claim", json={**claim, "claim_id": str(uuid7()), "claim_sequence": 2}).json()
        == []
    )
    ack = {"claim_id": claim["claim_id"]}
    key = work.id
    url = f"{base}/{key}/ack"
    assert client.post(url, json={**ack, "claim_id": str(uuid7())}).status_code == 409
    assert client.post(url, json=ack).status_code == 204
    assert client.post(url, json=ack).status_code == 204
    session.expire_all()
    model = DagProcessorCallback if kind == "callbacks" else DagPriorityParsingRequest
    assert session.get(model, key) is None


@pytest.mark.parametrize("retired", [False, True])
def test_priority_claim_preserves_live_owner_and_recovers_retired_owner(client, session, job, retired):
    owner = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
    session.add(owner)
    session.flush()
    work = DagPriorityParsingRequest(bundle_name="bundle", relative_fileloc="recover.py")
    work.processor_job_id = owner.id
    work.processor_claim_id = uuid7()
    if retired:
        owner.end_date = timezone.utcnow()
    session.add(work)
    session.commit()
    response = client.post(
        f"/execution/jobs/{job.id}/requested-work/priority/claim",
        json={
            "claim_id": str(uuid7()),
            "claim_sequence": 1,
            "bundle_names": ["bundle"],
            "limit": 1,
        },
    )
    assert response.status_code == 200, response.json()
    assert len(response.json()) == int(retired)
    session.delete(work)
    session.commit()


@pytest.mark.backend("postgres", "mysql")
@pytest.mark.parametrize("kind", ["callbacks", "priority"])
def test_competing_jobs_claim_requested_work_once(client, exec_app, session, job, kind):
    second = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
    second.session_id = uuid7()
    second.registration_id = uuid7()
    second.bundle_names = ["bundle"]
    session.add(second)
    if kind == "callbacks":
        work = DagProcessorCallback(
            priority_weight=1,
            callback=DagCallbackRequest(
                filepath="a.py", bundle_name="bundle", bundle_version=None, dag_id="dag", run_id="run"
            ),
        )
    else:
        work = DagPriorityParsingRequest(bundle_name="bundle", relative_fileloc="a.py")
    session.add(work)
    session.commit()
    identities = {job.id: job.session_id, second.id: second.session_id}

    async def authenticate(request: Request):
        job_id = int(request.path_params["job_id"])
        return DagProcessorToken(
            id=identities[job_id],
            claims=DagProcessorClaims(exp=1, job_id=job_id, dag_bundles=frozenset({"bundle"})),
        )

    exec_app.dependency_overrides[require_auth] = authenticate
    ready = Barrier(2)

    def claim(job_id):
        ready.wait(timeout=10)
        return client.post(
            f"/execution/jobs/{job_id}/requested-work/{kind}/claim",
            json={"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"]},
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(claim, job_id) for job_id in identities]
        responses = [future.result(timeout=30) for future in futures]
    assert [response.status_code for response in responses] == [200, 200]
    assert sorted(len(response.json()) for response in responses) == [0, 1]


@pytest.fixture
def create_requested_work(session):
    def create(kind, *, filename="a.py", priority=1):
        if kind == "callbacks":
            work = DagProcessorCallback(
                priority_weight=priority,
                callback=DagCallbackRequest(
                    filepath=filename,
                    bundle_name="bundle",
                    bundle_version=None,
                    dag_id="dag",
                    run_id="run",
                ),
            )
        else:
            work = DagPriorityParsingRequest(bundle_name="bundle", relative_fileloc=filename)
        session.add(work)
        session.commit()
        return work

    return create


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
@pytest.mark.parametrize("active", [False, True])
def test_requested_work_claim_respects_limit_and_active_bundle(
    client, session, job, create_requested_work, kind, active
):
    work = [create_requested_work(kind, filename=f"file_{index}.py") for index in range(3)]
    session.get(DagBundleModel, "bundle").active = active
    session.commit()
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"], "limit": 2}
    url = f"/execution/jobs/{job.id}/requested-work/{kind}/claim"

    response = client.post(url, json=claim)

    assert response.status_code == 200, response.json()
    assert len(response.json()) == (2 if active else 0)
    claimed_ids = {item["id"] for item in response.json()}
    session.expire_all()
    for item in work:
        assert item.processor_job_id == (job.id if str(item.id) in claimed_ids else None)
    assert client.post(url, json=claim).json() == response.json()

    remaining = client.post(url, json={**claim, "claim_id": str(uuid7()), "claim_sequence": 2})
    assert remaining.status_code == 200, remaining.json()
    assert {item["id"] for item in remaining.json()} == (
        {str(item.id) for item in work} - claimed_ids if active else set()
    )


@pytest.mark.parametrize("callback_class", [DagCallbackRequest, TaskCallbackRequest, EmailRequest])
def test_callback_claim_returns_typed_request(client, session, job, callback_class):
    ti = TaskInstance(
        id=uuid7(), task_id="task", dag_id="dag", run_id="run", try_number=1, dag_version_id=uuid7()
    )
    dag_run = DagRun(
        dag_id="dag",
        run_id="run",
        logical_date=None,
        data_interval_start=None,
        data_interval_end=None,
        run_after=timezone.utcnow(),
        start_date=timezone.utcnow(),
        end_date=None,
        run_type="manual",
        state="running",
        consumed_asset_events=[],
        partition_key=None,
    )
    if callback_class is DagCallbackRequest:
        kwargs = {
            "dag_id": "dag",
            "run_id": "run",
            "context_from_server": DagRunContext(dag_run=dag_run, last_ti=ti),
        }
    else:
        kwargs = {"ti": ti, "context_from_server": TIRunContext(dag_run=dag_run, max_tries=2)}
    request = callback_class(
        filepath="a.py", bundle_name="bundle", bundle_version="v1", version_data={"ref": "v1"}, **kwargs
    )
    work = DagProcessorCallback(priority_weight=1, callback=request)
    session.add(work)
    session.commit()
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"]}
    url = f"/execution/jobs/{job.id}/requested-work/callbacks/claim"

    response = client.post(url, json=claim)

    assert response.status_code == 200, response.json()
    assert response.json() == [
        {
            "id": str(work.id),
            "claim_id": claim["claim_id"],
            "bundle_name": "bundle",
            "relative_fileloc": "a.py",
            "callback": request.model_dump(mode="json"),
        }
    ]
    for model in (ProcessorWorkItem, SDKProcessorWorkItem):
        decoded = model.model_validate(response.json()[0])
        assert decoded.callback is not None
        assert type(decoded.callback).__name__ == callback_class.__name__
        assert callback_class.model_validate(decoded.callback.model_dump()) == request
    assert client.post(url, json=claim).json() == response.json()


def test_callback_claim_openapi_exposes_nested_request_models(client):
    response = client.get(f"/execution/openapi.json?version={bundle.version_values[0]}")
    assert response.status_code == 200
    schemas = response.json()["components"]["schemas"]
    variants = schemas["ProcessorWorkItem"]["properties"]["callback"]["oneOf"]
    callback_schema = next(variant for variant in variants if "discriminator" in variant)
    assert callback_schema["discriminator"]["propertyName"] == "type"
    mapping = callback_schema["discriminator"]["mapping"]
    assert set(mapping) == {"DagCallbackRequest", "TaskCallbackRequest", "EmailRequest"}
    assert {variant["$ref"] for variant in callback_schema["oneOf"]} == set(mapping.values())
    task_callback = schemas[mapping["TaskCallbackRequest"].rsplit("/", 1)[1]]
    task_instance = schemas[task_callback["properties"]["ti"]["$ref"].rsplit("/", 1)[1]]
    assert "dag_version_id" in task_instance["properties"]
    email_callback = schemas[mapping["EmailRequest"].rsplit("/", 1)[1]]
    context = schemas[email_callback["properties"]["context_from_server"]["$ref"].rsplit("/", 1)[1]]
    assert "dag_run" in context["properties"]


def test_retired_callback_claim_in_inactive_bundle_remains_eligible_for_cleanup(
    client, session, job, create_requested_work, time_machine
):
    work = create_requested_work("callbacks")
    key = work.id
    claim_id = uuid7()
    response = client.post(
        f"/execution/jobs/{job.id}/requested-work/callbacks/claim",
        json={"claim_id": str(claim_id), "claim_sequence": 1, "bundle_names": ["bundle"]},
    )
    assert response.status_code == 200, response.json()
    session.refresh(work)
    assert work.state is None
    assert (work.processor_job_id, work.processor_claim_id) == (job.id, claim_id)
    job.end_date = timezone.utcnow()
    job.state = JobState.FAILED
    session.get(DagBundleModel, "bundle").active = False
    session.commit()
    time_machine.shift(86400)

    run_cleanup(
        clean_before_timestamp=timezone.utcnow(),
        table_names=["callback"],
        confirm=False,
        skip_archive=True,
        error_on_cleanup_failure=True,
    )

    session.expire_all()
    assert session.get(DagProcessorCallback, key) is None


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
@pytest.mark.parametrize("previous_receipt", [False, True])
def test_drain_replay_before_original_claim_leaves_queued_work_unclaimed(
    client, session, job, create_requested_work, kind, previous_receipt
):
    url = f"/execution/jobs/{job.id}/requested-work/{kind}/claim"
    if previous_receipt:
        assert (
            client.post(
                url, json={"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"]}
            ).json()
            == []
        )
    queued = create_requested_work(kind)
    original = {"claim_id": str(uuid7()), "claim_sequence": 2, "bundle_names": ["bundle"]}
    for request in ({**original, "replay_only": True}, original):
        response = client.post(url, json=request)
        assert response.status_code == 200, response.json()
        assert response.json() == []
    session.refresh(queued)
    assert queued.processor_job_id is None
    fresh = client.post(url, json={**original, "claim_id": str(uuid7()), "claim_sequence": 3})
    assert [item["id"] for item in fresh.json()] == [str(queued.id)]


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
@pytest.mark.parametrize("initially_empty", [False, True])
@pytest.mark.parametrize("superseded", [False, True])
def test_completed_claim_replay_cannot_take_new_work(
    client, session, job, create_requested_work, kind, initially_empty, superseded
):
    base = f"/execution/jobs/{job.id}/requested-work/{kind}"
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"]}
    if not initially_empty:
        create_requested_work(kind)
    first = client.post(f"{base}/claim", json=claim)
    assert first.status_code == 200, first.json()
    for item in first.json():
        response = client.post(f"{base}/{item['id']}/ack", json={"claim_id": claim["claim_id"]})
        assert response.status_code == 204, response.text
    if superseded:
        response = client.post(f"{base}/claim", json={**claim, "claim_id": str(uuid7()), "claim_sequence": 2})
        assert response.status_code == 200, response.json()
        assert response.json() == []

    later = create_requested_work(kind)
    delayed = client.post(f"{base}/claim", json=claim)
    assert delayed.status_code == 200, delayed.json()
    assert delayed.json() == []
    fresh = client.post(f"{base}/claim", json={**claim, "claim_id": str(uuid7()), "claim_sequence": 3})
    assert fresh.status_code == 200, fresh.json()
    assert [item["id"] for item in fresh.json()] == [str(later.id)]
    receipts = session.scalars(
        select(DagProcessorWorkClaim).where(DagProcessorWorkClaim.job_id == job.id)
    ).all()
    assert len(receipts) == 1
    assert receipts[0].claim_sequence == 3


@pytest.mark.parametrize("changed_field", ["claim_id", "bundle_names", "limit"])
def test_claim_replay_rejects_different_payload(client, job, changed_field):
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"], "limit": 1}
    url = f"/execution/jobs/{job.id}/requested-work/priority/claim"
    assert client.post(url, json=claim).status_code == 200
    replacement = {"claim_id": str(uuid7()), "bundle_names": ["bundle", "bundle"], "limit": 2}[changed_field]
    response = client.post(url, json={**claim, changed_field: replacement})
    assert response.status_code == 409
    assert response.json()["detail"]["reason"] == "claim_conflict"


def test_claim_sequences_are_tracked_per_kind(client, job, create_requested_work):
    work = {kind: create_requested_work(kind) for kind in ("callbacks", "priority")}
    claims = {
        "callbacks": {"claim_id": str(uuid7()), "claim_sequence": 5, "bundle_names": ["bundle"]},
        "priority": {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"]},
    }
    base = f"/execution/jobs/{job.id}/requested-work"

    responses = {kind: client.post(f"{base}/{kind}/claim", json=claim) for kind, claim in claims.items()}

    for kind, response in responses.items():
        assert response.status_code == 200, response.json()
        assert [item["id"] for item in response.json()] == [str(work[kind].id)]
        assert client.post(f"{base}/{kind}/claim", json=claims[kind]).json() == response.json()


@pytest.mark.parametrize(
    "unreadable_data",
    [
        pytest.param({"req_class": "RetiredCallbackTypeForReview", "req_data": "{}"}, id="unknown-class"),
        pytest.param({"req_class": "DagCallbackRequest", "req_data": "{"}, id="invalid-json"),
        pytest.param({"req_class": "DagCallbackRequest"}, id="missing-data"),
        pytest.param({"req_class": None, "req_data": "{}"}, id="invalid-class-name"),
        pytest.param(
            {
                "req_class": "BaseCallbackRequest",
                "req_data": '{"filepath":"older.py","bundle_name":"bundle","bundle_version":null}',
            },
            id="unsupported-callback-model",
        ),
    ],
)
def test_unreadable_callback_is_preserved_without_blocking_healthy_peer(
    client, session, job, create_requested_work, unreadable_data
):
    unreadable = create_requested_work("callbacks", priority=5)
    healthy = create_requested_work("callbacks", filename="healthy.py", priority=1)
    healthy_id = healthy.id
    unreadable.data = unreadable_data
    session.commit()

    base = f"/execution/jobs/{job.id}/requested-work/callbacks"
    claim_id = uuid7()
    claim = {"claim_id": str(claim_id), "claim_sequence": 1, "bundle_names": ["bundle"], "limit": 2}
    response = client.post(f"{base}/claim", json=claim)
    assert response.status_code == 200, response.text
    [delivered] = response.json()
    assert delivered["id"] == str(healthy_id)
    assert delivered["callback"]["filepath"] == "healthy.py"
    replay = client.post(f"{base}/claim", json={**claim, "replay_only": True})
    assert replay.status_code == 200, replay.text
    assert replay.json() == [delivered]

    ack = client.post(f"{base}/{healthy_id}/ack", json={"claim_id": str(claim_id)})
    assert ack.status_code == 204, ack.text
    session.expire_all()
    assert session.get(DagProcessorCallback, healthy_id) is None
    assert unreadable.processor_job_id == job.id
    assert unreadable.processor_claim_id == claim_id
    assert unreadable.data == unreadable_data


def test_callback_claim_replay_preserves_priority_order(client, session, job, create_requested_work):
    low = create_requested_work("callbacks", priority=1)
    high = create_requested_work("callbacks", priority=100)
    low.id, high.id = UUID(int=1), UUID(int=2)
    session.commit()
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"]}
    url = f"/execution/jobs/{job.id}/requested-work/callbacks/claim"
    first = client.post(url, json=claim)
    replay = client.post(url, json=claim)
    assert first.status_code == replay.status_code == 200
    assert [item["id"] for item in first.json()] == [str(high.id), str(low.id)]
    assert replay.json() == first.json()


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
@pytest.mark.parametrize("replay", [False, True])
def test_claim_rejects_ungranted_bundle(client, session, job, create_requested_work, kind, replay):
    work = create_requested_work(kind)
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"]}
    url = f"/execution/jobs/{job.id}/requested-work/{kind}/claim"
    if replay:
        assert client.post(url, json=claim).status_code == 200
        work.bundle_name = "other"
        session.commit()
    else:
        claim["bundle_names"] = ["other"]
    response = client.post(url, json=claim)
    assert response.status_code == 403
    assert response.json()["detail"]["reason"] == "bundle_not_granted"


@pytest.mark.parametrize("kind", ["callbacks", "priority"])
def test_acknowledgment_rejects_ungranted_bundle(client, session, job, create_requested_work, kind):
    work = create_requested_work(kind)
    work.bundle_name = "other"
    work.processor_job_id = job.id
    work.processor_claim_id = uuid7()
    session.commit()
    response = client.post(
        f"/execution/jobs/{job.id}/requested-work/{kind}/{work.id}/ack",
        json={"claim_id": str(work.processor_claim_id)},
    )
    assert response.status_code == 403
    assert response.json()["detail"]["reason"] == "bundle_not_granted"
    session.expire_all()
    assert session.get(type(work), work.id) is not None


def test_acknowledgment_rejects_invalid_callback_uuid(client, job):
    response = client.post(
        f"/execution/jobs/{job.id}/requested-work/callbacks/not-a-uuid/ack",
        json={"claim_id": str(uuid7())},
    )
    assert response.status_code == 422
    assert response.json()["detail"] == "Invalid callback ID"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("claim_sequence", 0),
        ("claim_sequence", 2**53),
        ("bundle_names", []),
        ("bundle_names", [f"bundle_{index}" for index in range(1001)]),
        ("limit", 0),
        ("limit", 101),
    ],
)
def test_claim_rejects_out_of_range_body(client, session, job, create_requested_work, field, value):
    work = create_requested_work("priority")
    claim = {"claim_id": str(uuid7()), "claim_sequence": 1, "bundle_names": ["bundle"], field: value}

    response = client.post(f"/execution/jobs/{job.id}/requested-work/priority/claim", json=claim)

    assert response.status_code == 422, response.json()
    assert [error["loc"][-1] for error in response.json()["detail"]] == [field]
    session.expire_all()
    assert session.get(DagPriorityParsingRequest, work.id).processor_job_id is None


@pytest.mark.parametrize("action", ["claim", "ack"])
def test_requested_work_rejects_job_closed_after_admission(
    client, session, job, create_requested_work, action
):
    work = create_requested_work("priority")
    claim_id = uuid7()
    owner = (job.id, claim_id) if action == "ack" else (None, None)
    work.processor_job_id, work.processor_claim_id = owner
    # The job fixture bypasses require_auth, which leaves the route's own check to see the closed Job.
    job.end_date = timezone.utcnow()
    session.commit()
    base = f"/execution/jobs/{job.id}/requested-work/priority"

    if action == "claim":
        claim = {"claim_id": str(claim_id), "claim_sequence": 1, "bundle_names": ["bundle"]}
        response = client.post(f"{base}/claim", json=claim)
    else:
        response = client.post(f"{base}/{work.id}/ack", json={"claim_id": str(claim_id)})

    assert response.status_code == 403
    assert response.json()["detail"]["reason"] == "job_closed"
    session.expire_all()
    stored = session.get(DagPriorityParsingRequest, work.id)
    assert (stored.processor_job_id, stored.processor_claim_id) == owner
