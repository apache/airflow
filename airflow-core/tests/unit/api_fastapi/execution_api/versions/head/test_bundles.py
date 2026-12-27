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

from typing import Any
from uuid import UUID

import pytest
from fastapi import Request
from sqlalchemy import delete, select, update
from uuid6 import uuid7

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.token import (
    DagProcessorClaims,
    DagProcessorToken,
    TIClaims,
    TIToken,
)
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.dag_processing.bundles.manifest import build_bundle_version_manifest
from airflow.jobs.job import Job, JobState
from airflow.models.callback import CallbackFetchMethod, ExecutorCallback
from airflow.models.dag import DagModel
from airflow.models.dag_bundle_manifest import DagBundleManifest, DagBundleManifestRef
from airflow.models.dagbundle import DagBundleModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.definitions.callback import SyncCallback

from tests_common.test_utils.db import clear_db_callbacks, clear_db_jobs

pytestmark = pytest.mark.db_test

BACKEND_TYPE = "versioned-objects"
DAG_FILE = "dags/example.py"
SESSION_ID = UUID("00000000-0000-0000-0000-0000000000aa")


def sync_callback():
    """Empty (sync) callable used for unit tests"""


@pytest.fixture(autouse=True)
def clean_tables(session):
    def clear():
        clear_db_callbacks()
        clear_db_jobs()
        session.execute(delete(DagBundleManifestRef))
        session.execute(delete(DagBundleManifest))
        session.commit()

    clear()
    yield
    clear()


@pytest.fixture
def authenticate(exec_app):
    def set_token(token):
        async def authenticate_as(request: Request):
            return token

        exec_app.dependency_overrides[require_auth] = authenticate_as

    return set_token


def _build_manifest(
    bundle_name: str, root, *, version_id: str = "v1", content: str = "print('dag')"
) -> dict[str, Any]:
    (root / DAG_FILE).parent.mkdir(parents=True, exist_ok=True)
    (root / DAG_FILE).write_text(content)
    return build_bundle_version_manifest(
        bundle_name=bundle_name,
        root=root,
        backend_type=BACKEND_TYPE,
        file_version_ids={DAG_FILE: version_id},
    ).manifest


class TestGetManifestAsWorker:
    @pytest.fixture
    def task_instance(self, dag_maker, session):
        with dag_maker("bundle_route_dag", session=session):
            EmptyOperator(task_id="task")
        return dag_maker.create_dagrun(session=session).task_instances[0]

    @pytest.fixture
    def bundle_name(self, task_instance, session):
        return session.scalar(select(DagModel.bundle_name).where(DagModel.dag_id == task_instance.dag_id))

    @pytest.fixture
    def manifest(self, bundle_name, tmp_path):
        return _build_manifest(bundle_name, tmp_path)

    @pytest.fixture
    def pinned_task(self, task_instance, manifest, session, authenticate):
        """The task instance, whose Dag run is pinned to the stored manifest."""
        task_instance.dag_run.bundle_version = manifest["version"]
        session.add(
            DagBundleManifest(
                bundle_name=manifest["bundle_name"], bundle_version=manifest["version"], manifest=manifest
            )
        )
        session.commit()
        authenticate(TIToken(id=task_instance.id, claims=TIClaims(scope="execution")))
        return task_instance

    @staticmethod
    def _url(bundle_name: str, version: str) -> str:
        return f"/execution/bundles/{bundle_name}/manifests/{version}"

    def test_task_gets_the_manifest_it_is_pinned_to(self, client, pinned_task, bundle_name, manifest):
        response = client.get(self._url(bundle_name, manifest["version"]))

        assert response.status_code == 200
        assert response.json() == {"manifest": manifest}

    @pytest.mark.parametrize(
        ("url_bundle", "url_version"),
        [
            pytest.param("other", None, id="another bundle"),
            pytest.param(None, "sha256-other", id="another version of its own bundle"),
        ],
    )
    def test_task_cannot_get_a_manifest_it_is_not_pinned_to(
        self, client, pinned_task, bundle_name, manifest, url_bundle, url_version
    ):
        response = client.get(self._url(url_bundle or bundle_name, url_version or manifest["version"]))

        assert response.status_code == 403
        assert response.json()["detail"] == {"reason": "bundle_version_not_granted"}

    def test_task_of_a_run_without_a_pinned_version_is_refused(
        self, client, pinned_task, session, bundle_name, manifest
    ):
        pinned_task.dag_run.bundle_version = None
        session.commit()

        response = client.get(self._url(bundle_name, manifest["version"]))

        assert response.status_code == 403
        assert response.json()["detail"] == {"reason": "bundle_version_not_granted"}

    def test_the_bundle_a_run_was_created_in_counts_after_the_dag_moves(
        self, client, pinned_task, session, bundle_name, manifest
    ):
        session.add(DagBundleModel(name="moved"))
        session.flush()
        session.execute(
            update(DagModel).where(DagModel.dag_id == pinned_task.dag_id).values(bundle_name="moved")
        )
        session.commit()

        response = client.get(self._url(bundle_name, manifest["version"]))

        assert response.status_code == 200

    def test_callback_gets_any_version_of_its_bundle(
        self, client, authenticate, session, bundle_name, manifest
    ):
        session.add(
            DagBundleManifest(bundle_name=bundle_name, bundle_version=manifest["version"], manifest=manifest)
        )
        callback = ExecutorCallback(
            callback_def=SyncCallback(sync_callback, kwargs={}), fetch_method=CallbackFetchMethod.IMPORT_PATH
        )
        callback.bundle_name = bundle_name
        session.add(callback)
        session.commit()
        authenticate(TIToken(id=callback.id, claims=TIClaims(scope="execution")))

        response = client.get(self._url(bundle_name, manifest["version"]))

        assert response.status_code == 200
        assert response.json() == {"manifest": manifest}

    def test_callback_cannot_get_the_manifest_of_another_bundle(
        self, client, authenticate, session, bundle_name, manifest
    ):
        callback = ExecutorCallback(
            callback_def=SyncCallback(sync_callback, kwargs={}), fetch_method=CallbackFetchMethod.IMPORT_PATH
        )
        callback.bundle_name = "other"
        session.add(callback)
        session.commit()
        authenticate(TIToken(id=callback.id, claims=TIClaims(scope="execution")))

        response = client.get(self._url(bundle_name, manifest["version"]))

        assert response.status_code == 403

    def test_caller_without_a_task_or_callback_is_refused(self, client, bundle_name, manifest):
        response = client.get(self._url(bundle_name, manifest["version"]))

        assert response.status_code == 403


class TestBundleRoutesOfADagProcessor:
    @pytest.fixture
    def job(self, session):
        job = Job(job_type="DagProcessorJob", state=JobState.RUNNING)
        job.session_id = SESSION_ID
        job.registration_id = uuid7()
        job.bundle_names = ["bundle"]
        session.add(job)
        session.commit()
        return job

    @pytest.fixture
    def as_processor(self, authenticate, job):
        def grant(*bundles: str):
            authenticate(
                DagProcessorToken(
                    id=SESSION_ID,
                    claims=DagProcessorClaims(exp=1, job_id=job.id, dag_bundles=frozenset(bundles)),
                )
            )

        return grant

    @pytest.fixture
    def manifest(self, tmp_path):
        return _build_manifest("bundle", tmp_path)

    @pytest.fixture
    def stored_manifest(self, session, manifest):
        session.add(
            DagBundleManifest(bundle_name="bundle", bundle_version=manifest["version"], manifest=manifest)
        )
        session.commit()
        return manifest

    @staticmethod
    def _manifest_url(job: Job, bundle_name: str, version: str) -> str:
        return f"/execution/jobs/{job.id}/bundles/{bundle_name}/manifests/{version}"

    @staticmethod
    def _ref_url(job: Job, bundle_name: str = "bundle") -> str:
        return f"/execution/jobs/{job.id}/bundles/{bundle_name}/ref"

    @pytest.mark.parametrize(("granted", "expected_status"), [("bundle", 200), ("other", 403)])
    def test_gets_the_manifest_of_a_granted_bundle(
        self, client, as_processor, job, stored_manifest, granted, expected_status
    ):
        as_processor(granted)

        response = client.get(self._manifest_url(job, "bundle", stored_manifest["version"]))

        assert response.status_code == expected_status

    @pytest.mark.parametrize(
        ("url_version", "url_bundle", "tamper"),
        [
            pytest.param("sha256-other", None, {}, id="version differs from the manifest's"),
            pytest.param(None, "other", {}, id="manifest is for another bundle"),
            pytest.param(None, None, {"file_count": 99}, id="manifest is inconsistent"),
        ],
    )
    def test_rejects_an_invalid_manifest(
        self, client, as_processor, job, session, manifest, url_version, url_bundle, tamper
    ):
        as_processor("bundle", "other")

        response = client.put(
            self._manifest_url(job, url_bundle or "bundle", url_version or manifest["version"]),
            json={"manifest": {**manifest, **tamper}},
        )

        assert response.status_code == 422
        assert response.json()["detail"]["reason"] == "invalid_manifest"
        assert session.scalar(select(DagBundleManifest.manifest)) is None

    def test_rejects_publishing_to_a_bundle_that_is_not_granted(self, client, as_processor, job, manifest):
        as_processor("other")

        response = client.put(
            self._manifest_url(job, "bundle", manifest["version"]), json={"manifest": manifest}
        )

        assert response.status_code == 403

    @pytest.mark.parametrize("method", ["get", "put"])
    def test_a_ref_of_a_bundle_that_is_not_granted_is_refused(self, client, as_processor, job, method):
        as_processor("other")

        response = getattr(client, method)(
            self._ref_url(job),
            **({"json": {"payload": {}, "expected_revision": None}} if method == "put" else {}),
        )

        assert response.status_code == 403

    @pytest.mark.parametrize("state", [JobState.SUCCESS, JobState.RUNNING])
    def test_a_ref_cannot_be_replaced_once_the_job_has_ended_or_been_replaced(
        self, client, as_processor, job, session, state
    ):
        as_processor("bundle")
        if state == JobState.RUNNING:
            job.session_id = UUID("00000000-0000-0000-0000-0000000000bb")
        else:
            job.state = state
            job.end_date = timezone.utcnow()
        session.commit()

        response = client.put(
            self._ref_url(job),
            json={"payload": {"bundle_name": "bundle", "version": "v2"}, "expected_revision": None},
        )

        assert response.status_code == 403
        assert response.json()["detail"] == {"reason": "job_closed"}
        assert session.scalar(select(DagBundleManifestRef.payload)) is None

    @pytest.mark.parametrize(
        "payload",
        [
            pytest.param({"bundle_name": "bundle"}, id="no version"),
            pytest.param({"bundle_name": "bundle", "version": 5}, id="version is not a string"),
            pytest.param({"bundle_name": "bundle", "version": ""}, id="empty version"),
            pytest.param({"version": "v2"}, id="no bundle name"),
            pytest.param({"bundle_name": "other", "version": "v2"}, id="another bundle's name"),
        ],
    )
    def test_a_ref_must_name_a_version_of_its_own_bundle(self, client, as_processor, job, session, payload):
        as_processor("bundle")

        response = client.put(self._ref_url(job), json={"payload": payload, "expected_revision": None})

        assert response.status_code == 422
        assert response.json()["detail"]["reason"] == "invalid_ref"
        assert session.scalar(select(DagBundleManifestRef.payload)) is None

    def test_a_ref_cannot_name_a_manifest_that_is_not_published(self, client, as_processor, job, session):
        as_processor("bundle")

        response = client.put(
            self._ref_url(job),
            json={"payload": {"bundle_name": "bundle", "version": "v2"}, "expected_revision": None},
        )

        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "manifest_not_published"
        assert session.scalar(select(DagBundleManifestRef.payload)) is None

    def test_put_of_the_stored_payload_succeeds_as_a_retry(
        self, client, as_processor, job, session, stored_manifest
    ):
        payload = {"bundle_name": "bundle", "version": stored_manifest["version"]}
        session.add(
            DagBundleManifestRef(
                bundle_name="bundle", bundle_version=payload["version"], payload=payload, revision=2
            )
        )
        session.commit()
        as_processor("bundle")

        response = client.put(self._ref_url(job), json={"payload": payload, "expected_revision": 1})

        assert response.status_code == 200
        assert response.json() == {"payload": payload, "revision": 2}

    def test_put_of_a_reference_that_was_deleted_conflicts(self, client, as_processor, job, stored_manifest):
        as_processor("bundle")

        response = client.put(
            self._ref_url(job),
            json={
                "payload": {"bundle_name": "bundle", "version": stored_manifest["version"]},
                "expected_revision": 1,
            },
        )

        assert response.status_code == 409

    def test_put_creates_a_reference(self, client, as_processor, job, session, stored_manifest):
        payload = {"bundle_name": "bundle", "version": stored_manifest["version"]}
        as_processor("bundle")

        response = client.put(self._ref_url(job), json={"payload": payload, "expected_revision": None})

        assert response.status_code == 200
        assert response.json() == {"payload": payload, "revision": 1}
        assert session.execute(
            select(DagBundleManifestRef.bundle_version, DagBundleManifestRef.revision)
        ).one() == (stored_manifest["version"], 1)

    def test_put_replaces_a_reference_at_the_expected_revision(
        self, client, as_processor, job, session, stored_manifest, tmp_path
    ):
        second = _build_manifest("bundle", tmp_path, content="print('second')")
        assert second["version"] != stored_manifest["version"]
        session.add(
            DagBundleManifest(bundle_name="bundle", bundle_version=second["version"], manifest=second)
        )
        session.add(
            DagBundleManifestRef(
                bundle_name="bundle",
                bundle_version=stored_manifest["version"],
                payload={"bundle_name": "bundle", "version": stored_manifest["version"]},
                revision=1,
            )
        )
        session.commit()
        payload = {"bundle_name": "bundle", "version": second["version"]}
        as_processor("bundle")

        response = client.put(self._ref_url(job), json={"payload": payload, "expected_revision": 1})

        assert response.status_code == 200
        assert response.json() == {"payload": payload, "revision": 2}
        assert session.execute(
            select(DagBundleManifestRef.bundle_version, DagBundleManifestRef.revision)
        ).one() == (second["version"], 2)

    def test_put_conflicts_when_another_publisher_replaced_the_reference(
        self, client, as_processor, job, session, stored_manifest, tmp_path
    ):
        second = _build_manifest("bundle", tmp_path, content="print('second')")
        other_payload = {"bundle_name": "bundle", "version": second["version"]}
        session.add(
            DagBundleManifest(bundle_name="bundle", bundle_version=second["version"], manifest=second)
        )
        session.add(
            DagBundleManifestRef(
                bundle_name="bundle", bundle_version=second["version"], payload=other_payload, revision=2
            )
        )
        session.commit()
        as_processor("bundle")

        response = client.put(
            self._ref_url(job),
            json={
                "payload": {"bundle_name": "bundle", "version": stored_manifest["version"]},
                "expected_revision": 1,
            },
        )

        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "ref_conflict"
        assert session.scalar(select(DagBundleManifestRef.payload)) == other_payload

    def test_put_of_a_manifest_reports_whether_it_created_it(
        self, client, as_processor, job, session, manifest
    ):
        as_processor("bundle")
        url = self._manifest_url(job, "bundle", manifest["version"])

        first = client.put(url, json={"manifest": manifest})
        repeat = client.put(url, json={"manifest": manifest})

        assert first.status_code == repeat.status_code == 200
        assert first.json() == {"manifest": manifest, "created": True}
        assert repeat.json() == {"manifest": manifest, "created": False}
        assert session.scalar(select(DagBundleManifest.manifest)) == manifest

    def test_a_ref_route_wins_for_a_bundle_named_like_a_manifests_path(
        self, client, as_processor, job, session, tmp_path
    ):
        manifest = _build_manifest("team/manifests", tmp_path)
        session.add(
            DagBundleManifest(
                bundle_name="team/manifests", bundle_version=manifest["version"], manifest=manifest
            )
        )
        session.commit()
        payload = {"bundle_name": "team/manifests", "version": manifest["version"]}
        as_processor("team/manifests")
        url = self._ref_url(job, "team/manifests")

        put = client.put(url, json={"payload": payload, "expected_revision": None})
        get = client.get(url)

        assert put.status_code == 200
        assert get.status_code == 200
        assert get.json() == {"payload": payload, "revision": 1}
