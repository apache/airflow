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

import warnings
from typing import TYPE_CHECKING
from unittest.mock import MagicMock, call

import pytest

from airflow.providers.common.compat import _resumable_job_mixin, sdk
from airflow.providers.common.compat._resumable_job_mixin import (
    ResumeDecision,
    StandInResumableJobMixin,
    StartedJob,
    build_resumable_job_mixin,
)

from tests_common.test_utils.task_state import drop_reserved_task_state_keys
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS


class _Base:
    def __init__(self, **kwargs):
        self.base_kwargs = kwargs


class _JobOperator(StandInResumableJobMixin, _Base):
    external_id_key = "job_id"

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.calls = MagicMock(spec=["submit_job", "poll_until_complete", "get_job_result"])

    def submit_job(self, context):
        self.calls.submit_job(context)
        return "job-1"

    def poll_until_complete(self, external_id, context):
        self.calls.poll_until_complete(external_id, context)

    def get_job_result(self, external_id, context):
        self.calls.get_job_result(external_id, context)
        return "result"


class _SdkMixinWithoutResumeDecision:
    """The SDK ``ResumableJobMixin`` as Airflow 3.3 and 3.4 ship it."""

    external_id_key = "remote_job_id"

    def __init__(self, *, durable: bool = True, **kwargs):
        super().__init__(**kwargs)
        self.durable = durable


class _SdkMixinWithResumeDecision(_SdkMixinWithoutResumeDecision):
    def get_resume_decision(self, context): ...


if TYPE_CHECKING:
    BackportedResumableJobMixin = _SdkMixinWithoutResumeDecision
else:
    BackportedResumableJobMixin = build_resumable_job_mixin(_SdkMixinWithoutResumeDecision)


class _BackportedOperator(BackportedResumableJobMixin, _Base):
    external_id_key = "job_id"

    def __init__(self, *, status="RUNNING", **kwargs):
        super().__init__(**kwargs)
        self.log = MagicMock(spec=["info", "warning", "debug"])
        self.status = status
        self.status_calls = []
        self.submitted = []

    def submit_job(self, context):
        self.submitted.append("job-2")
        return "job-2"

    def get_job_status(self, external_id, context):
        self.status_calls.append(external_id)
        return self.status

    def is_job_active(self, status):
        return status == "RUNNING"

    def is_job_succeeded(self, status):
        return status == "SUCCEEDED"


def test_resumable_job_mixin_types_are_exported():
    assert {"ResumableJobMixin", "ResumeDecision", "StartedJob"} <= set(sdk.__all__)


def test_sdk_hands_out_the_class_built_here():
    assert sdk.ResumableJobMixin is _resumable_job_mixin.ResumableJobMixin


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="ResumableJobMixin arrived in Airflow 3.3")
def test_sdk_class_gets_resume_decision_from_airflow_3_3():
    from airflow.sdk import ResumableJobMixin

    assert issubclass(sdk.ResumableJobMixin, ResumableJobMixin)
    assert hasattr(sdk.ResumableJobMixin, "get_resume_decision")
    assert hasattr(sdk.ResumableJobMixin, "persist_job_id")
    assert hasattr(sdk.ResumableJobMixin, "start_or_reconnect_job")
    assert hasattr(sdk.ResumableJobMixin, "record_deferred_job_outcome")


@pytest.mark.skipif(AIRFLOW_V_3_3_PLUS, reason="The SDK has ResumableJobMixin from Airflow 3.3")
def test_stand_in_is_used_below_airflow_3_3():
    assert sdk.ResumableJobMixin is StandInResumableJobMixin


class TestBuildResumableJobMixin:
    def test_without_sdk_mixin_returns_stand_in(self):
        assert build_resumable_job_mixin(None) is StandInResumableJobMixin

    def test_sdk_mixin_with_resume_decision_is_returned_as_is(self):
        assert build_resumable_job_mixin(_SdkMixinWithResumeDecision) is _SdkMixinWithResumeDecision

    def test_sdk_mixin_without_resume_decision_gets_it_added(self):
        assert issubclass(BackportedResumableJobMixin, _SdkMixinWithoutResumeDecision)
        assert hasattr(BackportedResumableJobMixin, "get_resume_decision")
        assert hasattr(BackportedResumableJobMixin, "persist_job_id")
        assert hasattr(BackportedResumableJobMixin, "start_or_reconnect_job")
        assert hasattr(BackportedResumableJobMixin, "record_deferred_job_outcome")


class _FakeTaskStateStore:
    def __init__(self, values=None):
        self.values = dict(values or {})

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value):
        self.values[key] = value


class _RealOperator(sdk.ResumableJobMixin, sdk.BaseOperator):
    external_id_key = "job_id"

    def __init__(self, *, status="RUNNING", **kwargs):
        super().__init__(**kwargs)
        self.status = status

    def submit_job(self, context):
        return "job-2"

    def get_job_status(self, external_id, context):
        return self.status

    def is_job_active(self, status):
        return status == "RUNNING"

    def is_job_succeeded(self, status):
        return status == "SUCCEEDED"

    def poll_until_complete(self, external_id, context):
        pass

    def get_job_result(self, external_id, context):
        return external_id


@pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="ResumableJobMixin arrived in Airflow 3.3")
class TestRealSdkMixin:
    """Runs the backport on 3.3 and 3.4 and the SDK's own methods from 3.5, so both meet one contract."""

    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            pytest.param("RUNNING", ResumeDecision("reconnect", "job-1"), id="active"),
            pytest.param("SUCCEEDED", ResumeDecision("already_succeeded", "job-1"), id="succeeded"),
            pytest.param("FAILED", ResumeDecision("submit", "job-1"), id="failed"),
        ],
    )
    def test_get_resume_decision(self, status, expected):
        operator = _RealOperator(task_id="t", status=status)
        context = {"task_state_store": _FakeTaskStateStore({"job_id": "job-1"})}

        assert operator.get_resume_decision(context) == expected

    def test_persist_job_id_round_trip(self):
        operator = _RealOperator(task_id="t")
        store = _FakeTaskStateStore()
        context = {"task_state_store": store}

        operator.persist_job_id(context, "job-2")

        assert drop_reserved_task_state_keys(store.values) == {"job_id": "job-2"}
        assert operator.get_resume_decision(context) == ResumeDecision("reconnect", "job-2")


class TestBackportedGetResumeDecision:
    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            pytest.param("RUNNING", ResumeDecision("reconnect", "job-1"), id="active"),
            pytest.param("SUCCEEDED", ResumeDecision("already_succeeded", "job-1"), id="succeeded"),
            pytest.param("FAILED", ResumeDecision("submit", "job-1"), id="failed"),
        ],
    )
    def test_stored_job_decision_follows_its_status(self, status, expected):
        operator = _BackportedOperator(status=status)
        context = {"task_state_store": _FakeTaskStateStore({"job_id": "job-1"})}

        assert operator.get_resume_decision(context) == expected
        assert operator.status_calls == ["job-1"]

    @pytest.mark.parametrize(
        ("durable", "context"),
        [
            pytest.param(
                False, {"task_state_store": _FakeTaskStateStore({"job_id": "job-1"})}, id="not_durable"
            ),
            pytest.param(True, {}, id="no_task_state_store"),
            pytest.param(True, {"task_state_store": _FakeTaskStateStore()}, id="nothing_stored"),
        ],
    )
    def test_submits_without_checking_status(self, durable, context):
        operator = _BackportedOperator(durable=durable)

        assert operator.get_resume_decision(context) == ResumeDecision("submit")
        assert operator.status_calls == []


class TestBackportedPersistJobId:
    def test_stores_external_id(self):
        store = _FakeTaskStateStore()

        _BackportedOperator().persist_job_id({"task_state_store": store}, "job-2")

        assert store.values == {"job_id": "job-2"}

    @pytest.mark.parametrize(
        ("durable", "external_id"),
        [pytest.param(False, "job-2", id="not_durable"), pytest.param(True, None, id="no_external_id")],
    )
    def test_skips_store(self, durable, external_id):
        store = _FakeTaskStateStore()

        _BackportedOperator(durable=durable).persist_job_id({"task_state_store": store}, external_id)

        assert store.values == {}

    def test_without_task_state_store_does_nothing(self):
        _BackportedOperator().persist_job_id({}, "job-2")


class TestBackportedStartOrReconnectJob:
    @pytest.mark.parametrize(
        ("stored", "status", "expected"),
        [
            pytest.param(None, None, StartedJob("submitted", "job-2"), id="fresh"),
            pytest.param("job-1", "RUNNING", StartedJob("reconnected", "job-1"), id="running"),
            pytest.param("job-1", "SUCCEEDED", StartedJob("already_succeeded", "job-1"), id="succeeded"),
            pytest.param("job-1", "FAILED", StartedJob("resubmitted", "job-2", "job-1"), id="failed"),
        ],
    )
    def test_returns_the_job_to_wait_on(self, stored, status, expected):
        operator = _BackportedOperator(status=status)
        store = _FakeTaskStateStore({"job_id": stored} if stored else None)

        assert operator.start_or_reconnect_job({"task_state_store": store}) == expected
        assert store.values["job_id"] == expected.external_id
        assert operator.submitted == (["job-2"] if expected.external_id == "job-2" else [])

    def test_submits_without_store_when_not_durable(self):
        operator = _BackportedOperator(durable=False)
        store = _FakeTaskStateStore()

        assert operator.start_or_reconnect_job({"task_state_store": store}) == StartedJob(
            "submitted", "job-2"
        )
        assert store.values == {}

    def test_record_deferred_job_outcome_writes_nothing(self):
        store = _FakeTaskStateStore({"job_id": "job-1"})

        _BackportedOperator().record_deferred_job_outcome({"task_state_store": store}, succeeded=True)

        assert store.values == {"job_id": "job-1"}


class TestStandIn:
    @pytest.mark.parametrize("durable_kwargs", [{}, {"durable": None}], ids=["omitted", "none"])
    def test_durable_left_at_default_does_not_warn(self, durable_kwargs):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            operator = _JobOperator(task_id="t", **durable_kwargs)

        assert operator.durable is False
        assert operator.base_kwargs == {"task_id": "t"}

    @pytest.mark.parametrize("durable", [True, False])
    def test_explicit_durable_warns_and_is_disabled(self, durable):
        with pytest.warns(UserWarning, match="`durable` has no effect on Airflow versions below 3.3"):
            operator = _JobOperator(task_id="t", durable=durable)

        assert operator.durable is False
        assert operator.base_kwargs == {"task_id": "t"}

    def test_execute_resumable_submits_polls_and_returns_result(self):
        operator = _JobOperator(task_id="t")
        context = {}

        assert operator.execute_resumable(context) == "result"
        assert operator.calls.mock_calls == [
            call.submit_job(context),
            call.poll_until_complete("job-1", context),
            call.get_job_result("job-1", context),
        ]

    def test_never_resumes_or_persists(self):
        operator = _JobOperator(task_id="t")
        store = _FakeTaskStateStore({"job_id": "job-1"})

        assert operator.get_resume_decision({"task_state_store": store}) == ResumeDecision("submit")
        operator.persist_job_id({"task_state_store": store}, "job-2")
        assert store.values == {"job_id": "job-1"}
