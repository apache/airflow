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
"""
Unit tests for :mod:`airflow.sdk.execution_time.schema.migrator`.

These pin the in-process supervisor schema migration path -- both
directions: ``downgrade`` (supervisor head -> foreign-runtime client
version) and ``upgrade`` (foreign-runtime client version -> supervisor
head). The downgrade direction is what coordinators use to hand a
runtime a body shaped for its build; the upgrade direction is what the
supervisor will use to decode runtime-originated frames once the wire
schema diverges from head.
"""

from __future__ import annotations

import datetime
import subprocess
import sys
import uuid
from typing import Annotated, ClassVar, Literal
from uuid import UUID

import pytest
from cadwyn_core import (
    HeadVersion,
    Version,
    VersionBundle,
    VersionChange,
    convert_request_to_next_version_for,
    convert_response_to_previous_version_for,
    enum,
    generate_versioned_models,
    schema,
)
from pydantic import BaseModel, Field, RootModel, ValidationError
from task_sdk.execution_time.schema._mock_version_bundle import (
    MOCK_REGISTRY,
    _LangSdkRequest,
    _SupervisorResponse,
)

from airflow.dag_processing.bundles.base import BundleParseContext
from airflow.dag_processing.processor import DagFileParseRequest
from airflow.sdk import TaskInstanceState
from airflow.sdk.api.datamodels._generated import (
    AssetProfile,
    BundleInfo,
    DagRun,
    DagRunState,
    DagRunType,
    LoopContext,
    PreviousTIResponse,
    TaskArgBinding,
    TaskAssets,
    TaskInstance,
    TaskParam,
    TaskParamSource,
    TIRunContext,
)
from airflow.sdk.definitions.retry_policy import RetryAction
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import (
    ArgBindingsFailed,
    ArgBindingsResult,
    AssetResult,
    DeferTask,
    ErrorResponse,
    EvaluateRetryPolicy,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    GetXComSequenceSlice,
    LangSdkError,
    NormalizeAssetUris,
    NormalizedAssetUris,
    PreviousTIResult,
    PutVariable,
    PythonRetryPolicyRef,
    ResolveArgBindings,
    ResolvedLiteralArgBinding,
    RetryDecisionResult,
    StartupDetails,
    TaskState,
    VariableResult,
    XComResult,
)
from airflow.sdk.execution_time.schema import (
    SchemaVersionMigrator,
    get_schema_version_migrator,
    registered_models_by_name,
    resolve_body_class,
)
from airflow.sdk.execution_time.schema.versions.v2027_02_28 import (
    AddMappedStubArgBindingsToSupervisorTIRunContext,
    is_mapped_arg_binding,
)


class _MockBody(BaseModel):
    """Mock body class used to drive bundle-level migration tests."""

    type: Literal["MockBody"] = "MockBody"
    ti_id: str
    queue_capacity: int | None = None
    sentry_trace_id: str | None = None


@pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30", "2027-02-28"])
def test_parser_bundle_settings_follow_supervisor_version(version):
    message = DagFileParseRequest(
        file="dag.py",
        bundle_path="/bundles/payments",
        bundle_name="payments",
        bundle_config=BundleParseContext(team_name="payments"),
    )
    result = get_schema_version_migrator().downgrade(message, version).model_dump()
    assert result["bundle_name"] == "payments"
    if version != "2027-02-28":
        assert "bundle_config" not in result
    else:
        assert result["bundle_config"] == {"importers": None, "team_name": "payments"}


@pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30"])
def test_previous_ti_response_coordinates_follow_supervisor_version(version):
    message = PreviousTIResult(
        task_instance=PreviousTIResponse(
            dag_id="dag",
            task_id="task",
            run_id="run",
            try_number=1,
            map_index=-1,
            region_id=UUID(int=1),
            region_index=3,
        )
    )
    result = get_schema_version_migrator().downgrade(message, version).model_dump()["task_instance"]
    assert result["map_index"] == -1
    if version == "2026-06-16":
        assert "region_id" not in result
        assert "region_index" not in result
    else:
        assert result["region_id"] == UUID(int=1)
        assert result["region_index"] == 3


@pytest.mark.parametrize(
    ("model", "extra", "field"),
    [
        (GetXCom, {}, "previous_iteration"),
        (GetXComCount, {}, "previous_iteration"),
        (GetXComSequenceItem, {"offset": 0}, "previous_iteration"),
        (GetXComSequenceSlice, {"start": None, "stop": None, "step": None}, "previous_iteration"),
    ],
)
def test_loop_selectors_follow_supervisor_version(model, extra, field):
    message = model(dag_id="dag", run_id="run", task_id="task", key="key", **extra, **{field: True})
    migrator = get_schema_version_migrator()

    assert field not in migrator.downgrade(message, "2026-06-16").model_dump()
    assert migrator.downgrade(message, "2026-10-30").model_dump()[field] is True


def test_xcom_region_follows_supervisor_version():
    message = GetXCom(
        dag_id="dag", run_id="run", task_id="task", key="key", region_id=UUID(int=1), region_index=3
    )
    migrator = get_schema_version_migrator()

    released = migrator.downgrade(message, "2026-10-30").model_dump()
    assert "region_id" not in released
    assert "region_index" not in released
    current = migrator.downgrade(message, "2027-02-28").model_dump()
    assert current["region_id"] == UUID(int=1)
    assert current["region_index"] == 3


def test_put_variable_null_from_older_runtime_is_stored_as_none_string():
    body = {"type": "PutVariable", "key": "key", "value": None, "description": None}

    upgraded = get_schema_version_migrator().upgrade(body, PutVariable, "2026-10-30")

    assert upgraded["value"] == "None"


def test_put_variable_without_value_from_older_runtime_is_rejected():
    body = {"type": "PutVariable", "key": "key", "description": None}

    with pytest.raises(ValidationError):
        get_schema_version_migrator().upgrade(body, PutVariable, "2026-10-30")


def test_put_variable_null_from_current_runtime_is_rejected():
    body = {"type": "PutVariable", "key": "key", "value": None, "description": None}

    with pytest.raises(ValidationError):
        get_schema_version_migrator().upgrade(body, PutVariable, "2027-02-28")


def test_put_variable_value_from_older_runtime_is_kept():
    body = {"type": "PutVariable", "key": "key", "value": "x", "description": None}

    upgraded = get_schema_version_migrator().upgrade(body, PutVariable, "2026-10-30")

    assert upgraded["value"] == "x"


@pytest.mark.parametrize(
    ("trigger_kwargs", "accepted"),
    [
        pytest.param({"key": "value"}, True, id="dict"),
        pytest.param('{"key": "value"}', False, id="string"),
    ],
)
def test_defer_task_trigger_kwargs_from_older_runtime(trigger_kwargs, accepted):
    body = {
        "type": "DeferTask",
        "classpath": "my-classpath",
        "trigger_kwargs": trigger_kwargs,
        "next_method": "execute_callback",
    }

    if accepted:
        upgraded = get_schema_version_migrator().upgrade(body, DeferTask, "2026-10-30")
        assert upgraded["trigger_kwargs"] == trigger_kwargs
    else:
        with pytest.raises(ValidationError):
            get_schema_version_migrator().upgrade(body, DeferTask, "2026-10-30")


def test_defer_task_trigger_kwargs_is_string_only_before_2026_12_01():
    from airflow.sdk.execution_time.schema.versions import bundle

    versioned = generate_versioned_models(bundle)
    fields = {"classpath": "my-classpath", "trigger_kwargs": "{}", "next_method": "execute_callback"}

    assert versioned["2026-10-30"][DeferTask](**fields).trigger_kwargs == "{}"
    with pytest.raises(ValidationError):
        versioned["2026-12-01"][DeferTask](**fields)


@pytest.mark.parametrize(
    ("model", "extra"),
    [
        pytest.param(PutVariable, {"description": None}, id="PutVariable"),
        pytest.param(VariableResult, {}, id="VariableResult"),
    ],
)
def test_variable_value_is_nullable_only_before_2027_02_28(model, extra):
    from airflow.sdk.execution_time.schema.versions import bundle

    versioned = generate_versioned_models(bundle)

    assert versioned["2026-10-30"][model](key="key", value=None, **extra).value is None
    with pytest.raises(ValidationError):
        versioned["2027-02-28"][model](key="key", value=None, **extra)


class _IntroduceQueueCapacity(VersionChange):
    """3026-04-17: introduce queue_capacity."""

    description = __doc__
    instructions_to_migrate_to_previous_version = (schema(_MockBody).field("queue_capacity").didnt_exist,)

    # Upgrade direction: a client on the pre-04-17 wire shape sends no
    # ``queue_capacity``; once the body crosses into 04-17 we backfill
    # the field with a sentinel so the head Pydantic class can validate.
    @convert_request_to_next_version_for(_MockBody)  # type: ignore[arg-type]
    def _backfill_queue_capacity(request):
        request.body.setdefault("queue_capacity", 0)


class _IntroduceSentryTrace(VersionChange):
    """3026-06-16: introduce sentry_trace_id."""

    description = __doc__
    instructions_to_migrate_to_previous_version = (schema(_MockBody).field("sentry_trace_id").didnt_exist,)

    @convert_request_to_next_version_for(_MockBody)  # type: ignore[arg-type]
    def _backfill_sentry_trace(request):
        request.body.setdefault("sentry_trace_id", "")


_BUNDLE = VersionBundle(
    HeadVersion(),
    Version("3026-06-16", _IntroduceSentryTrace),
    Version("3026-04-17", _IntroduceQueueCapacity),
    Version("3025-01-01"),
)

# The latest *dated* entry (Cadwyn puts HeadVersion first but its value
# is not a date string; the first dated entry is at index 0 of the
# non-head versions).
_LATEST_VERSION = "3026-06-16"


class TestSchemaVersionMigratorDowngrade:
    """
    Drive the downgrade direction against a mock bundle so we can pin
    *field-level* migration behaviour independent of the real bundle's
    contents. The real bundle's ``arg_bindings`` migration is covered by
    :class:`TestRealBundleArgBindingsDowngrade` below.
    """

    @pytest.fixture
    def migrator(self) -> SchemaVersionMigrator:
        # ``supervisor_version`` must be supplied explicitly; we pin it
        # to the latest dated entry in the test bundle, mirroring how
        # ``get_schema_version_migrator`` builds the real instance.
        return SchemaVersionMigrator(bundle=_BUNDLE, supervisor_version=_LATEST_VERSION)

    def _body(self) -> _MockBody:
        return _MockBody(
            ti_id="t1",
            queue_capacity=8,
            sentry_trace_id="00-trace-span-00",
        )

    def test_supervisor_version_is_latest_dated_entry(self, migrator):
        # ``_supervisor_version`` is the private attrs attribute; the
        # reimplementation does not expose a public ``supervisor_version``
        # property.
        assert migrator._supervisor_version == _LATEST_VERSION

    def test_head_version_returns_every_field(self, migrator):
        out = migrator.downgrade(self._body(), _LATEST_VERSION).model_dump()
        assert out["ti_id"] == "t1"
        assert out["queue_capacity"] == 8
        assert out["sentry_trace_id"] == "00-trace-span-00"

    def test_middle_version_strips_only_later_fields(self, migrator):
        # 3026-04-17 predates sentry_trace_id but knows about queue_capacity.
        out = migrator.downgrade(self._body(), "3026-04-17").model_dump()
        assert out["queue_capacity"] == 8
        assert "sentry_trace_id" not in out

    def test_baseline_strips_every_later_field(self, migrator):
        out = migrator.downgrade(self._body(), "3025-01-01").model_dump()
        assert out["ti_id"] == "t1"
        assert "queue_capacity" not in out
        assert "sentry_trace_id" not in out

    def test_downgrade_returns_pydantic_model_instance(self, migrator):
        # The reimplementation returns the Cadwyn-versioned Pydantic
        # model, not a plain dict.  Callers (e.g. _serialize_response)
        # call ``.model_dump()`` on the result themselves.
        result = migrator.downgrade(self._body(), "3025-01-01")
        assert isinstance(result, BaseModel)


class TestSchemaVersionMigratorUpgrade:
    """
    Mirror of the downgrade suite for the upgrade direction. The mock
    bundle's ``convert_request_to_next_version_for`` hooks backfill the
    new field at the version that introduces it, so a body off an
    older wire reaches the head with every field present.

    ``upgrade`` returns a plain dict (the result of
    ``versioned_class.model_validate(info.body).model_dump()``).
    """

    @pytest.fixture
    def migrator(self) -> SchemaVersionMigrator:
        return SchemaVersionMigrator(bundle=_BUNDLE, supervisor_version=_LATEST_VERSION)

    def test_baseline_client_payload_is_filled_up_to_head(self, migrator):
        # A client on the very first defined version sends only the
        # always-present field. Both 04-17 and 06-16 must run, each
        # backfilling its own newly-introduced field.
        out = migrator.upgrade({"ti_id": "t1"}, _MockBody, "3025-01-01")
        assert out["ti_id"] == "t1"
        assert out["queue_capacity"] == 0
        assert out["sentry_trace_id"] == ""

    def test_middle_client_payload_only_runs_later_versions(self, migrator):
        # Client built against 04-17 already provides queue_capacity;
        # only the 06-16 backfill should run on top.
        out = migrator.upgrade(
            {"ti_id": "t1", "queue_capacity": 8},
            _MockBody,
            "3026-04-17",
        )
        assert out["queue_capacity"] == 8  # the existing value is preserved
        assert out["sentry_trace_id"] == ""  # backfilled by 06-16

    def test_head_client_payload_is_returned_verbatim(self, migrator):
        # A client already on head needs no upgrade; the only diff from
        # *original* is the discriminator filled in by the final
        # ``model_validate`` round-trip (mirroring ``downgrade``).
        original = {"ti_id": "t1", "queue_capacity": 8, "sentry_trace_id": "00"}
        out = migrator.upgrade(dict(original), _MockBody, _LATEST_VERSION)
        assert out == {**original, "type": "MockBody"}

    def test_upgrade_returns_dict(self, migrator):
        # Unlike ``downgrade``, ``upgrade`` returns a plain dict (the
        # head shape ready for ``model_validate`` by the real decoder).
        out = migrator.upgrade({"ti_id": "t1"}, _MockBody, "3025-01-01")
        assert isinstance(out, dict)


class TestSchemaVersionMigratorVersionStringValidation:
    """``_resolve_version`` requires the version string to be present in the bundle."""

    @pytest.fixture
    def migrator(self) -> SchemaVersionMigrator:
        return SchemaVersionMigrator(bundle=_BUNDLE, supervisor_version=_LATEST_VERSION)

    @pytest.mark.parametrize(
        "bad_version",
        [
            pytest.param("not-a-date", id="freeform-text"),
            pytest.param("2026/04/17", id="slash-separator"),
            pytest.param("26-04-17", id="two-digit-year"),
            pytest.param("2026-4-17", id="single-digit-month"),
            pytest.param("", id="empty-string"),
        ],
    )
    def test_rejects_versions_not_in_bundle(self, migrator, bad_version):
        # The reimplementation validates only bundle membership; there is
        # no regex format check.  Any string absent from the bundle raises
        # ValueError with "not found in supervisor schema bundle".
        with pytest.raises(ValueError, match="not found in supervisor schema bundle"):
            migrator.downgrade(_MockBody(ti_id="t1"), bad_version)

    def test_rejects_well_formed_date_not_in_bundle(self, migrator):
        with pytest.raises(ValueError, match="not found in supervisor schema bundle"):
            migrator.downgrade(_MockBody(ti_id="t1"), "2999-01-01")

    def test_rejects_version_not_in_bundle_for_upgrade(self, migrator):
        with pytest.raises(ValueError, match="not found in supervisor schema bundle"):
            migrator.upgrade({"ti_id": "t1"}, _MockBody, "2999-01-01")


class TestSchemaVersionMigratorConstructorValidation:
    """The ``supervisor_version`` constructor arg must be present in the bundle."""

    def test_rejects_supervisor_version_not_in_bundle(self):
        with pytest.raises(ValueError, match="not found in supervisor schema bundle"):
            SchemaVersionMigrator(bundle=_BUNDLE, supervisor_version="2999-01-01")

    def test_accepts_any_dated_version_in_bundle(self):
        for version in ("3025-01-01", "3026-04-17", _LATEST_VERSION):
            migrator = SchemaVersionMigrator(bundle=_BUNDLE, supervisor_version=version)
            assert migrator._supervisor_version == version


class TestSchemaVersionMigratorRespectsExplicitSupervisorVersion:
    """
    A migrator pinned to an older ``supervisor_version`` must stop walking
    once the chain reaches that anchor. This is the knob a coordinator
    on a non-head build would use to clamp the upgrade walk so that
    transformers above its own version are not applied.

    Only the upgrade direction is asserted here: the downgrade walk
    delegates the final field-shape to ``generate_versioned_models``
    keyed by *target_schema_version*, which is independent of the
    supervisor anchor, so the anchor has no observable effect when the
    inbound body is already shaped for *supervisor_version*.
    """

    def test_upgrade_does_not_apply_changes_above_supervisor_anchor(self):
        migrator = SchemaVersionMigrator(bundle=_BUNDLE, supervisor_version="3026-04-17")
        out = migrator.upgrade({"ti_id": "t1"}, _MockBody, "3025-01-01")
        # The 04-17 backfill ran; the 06-16 backfill did not.
        assert out["queue_capacity"] == 0
        assert "sentry_trace_id" not in out


class TestGetSchemaVersionMigrator:
    def test_returns_singleton(self):
        # The cached factory must return the same instance across calls
        # so callers can share state-free migrator instances cheaply.
        assert get_schema_version_migrator() is get_schema_version_migrator()

    def test_is_bound_to_supervisor_bundle(self):
        # Sanity check: the singleton uses the real supervisor schema
        # bundle, not a mock one and not the execution-API HTTP bundle.
        # A regression here would silently detach the supervisor from
        # its versioning source of truth.
        from airflow.sdk.execution_time.schema.versions import bundle

        assert get_schema_version_migrator()._bundle is bundle

    def test_supervisor_version_defaults_to_real_bundle_head(self):
        # The supervisor anchor must be the latest dated entry in the
        # real bundle -- never the head sentinel, never silently older.
        from airflow.sdk.execution_time.schema.versions import bundle

        assert get_schema_version_migrator()._supervisor_version == bundle.versions[0].value


class TestMappedStubArgBindingsChange:
    @pytest.mark.parametrize(
        "binding",
        [
            pytest.param({"name": "totals", "kind": "sequence", "task_id": "transform"}, id="sequence"),
            pytest.param({"name": "row", "kind": "param"}, id="param"),
            pytest.param({"kind": "kwargs"}, id="kwargs"),
        ],
    )
    def test_is_mapped_arg_binding(self, binding):
        assert is_mapped_arg_binding(binding)

    @pytest.mark.parametrize(
        "binding",
        [
            pytest.param({"name": "row", "kind": "xcom", "task_id": "extract"}, id="xcom"),
            pytest.param({"name": "row", "kind": "literal", "value": 1}, id="literal"),
            pytest.param({"name": "row", "kind": "later"}, id="a-later-kind"),
        ],
    )
    def test_the_kinds_this_version_did_not_add_are_not_mapped_arg_bindings(self, binding):
        assert not is_mapped_arg_binding(binding)

    @pytest.mark.parametrize(
        ("version", "expected"), [("2026-10-30", False), ("2027-02-28", True)], ids=["before", "from"]
    )
    def test_handles(self, version, expected):
        migrator = get_schema_version_migrator()
        assert migrator.handles(version, AddMappedStubArgBindingsToSupervisorTIRunContext) is expected

    def test_handles_rejects_a_version_the_bundle_lacks(self):
        with pytest.raises(ValueError, match="not found in supervisor schema bundle"):
            get_schema_version_migrator().handles(
                "2999-01-01", AddMappedStubArgBindingsToSupervisorTIRunContext
            )

    def test_get_change_version(self):
        migrator = get_schema_version_migrator()
        assert migrator.get_change_version(AddMappedStubArgBindingsToSupervisorTIRunContext) == "2027-02-28"

    def test_get_change_version_rejects_a_change_the_bundle_lacks(self):
        class NotInBundle(VersionChange):
            description = "Not in the bundle."
            instructions_to_migrate_to_previous_version = ()

        with pytest.raises(ValueError, match="NotInBundle is not in the supervisor schema bundle"):
            get_schema_version_migrator().get_change_version(NotInBundle)


class TestArgBindingsMessages:
    @pytest.fixture
    def result(self):
        return ArgBindingsResult(
            bindings=[
                ResolvedLiteralArgBinding(name="a", kind="literal", value=1, fallback=None),
                ResolvedLiteralArgBinding(name="b", kind="literal", value=2),
            ]
        )

    @pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
    def test_a_fallback_of_none_survives_a_hop_between_versions(self, result, version):
        migrated = get_schema_version_migrator().downgrade(result, version)

        assert migrated.model_dump() == result.model_dump()

    def test_the_outcome_is_one_of_the_three_ways_to_end_a_task(self):
        with pytest.raises(ValidationError):
            ArgBindingsFailed(outcome="retry", error="e")

    def test_a_resolve_request_carries_the_serialized_dag(self):
        request = ResolveArgBindings(dag={"dag_id": "d", "tasks": []})

        assert get_schema_version_migrator().upgrade(
            request.model_dump(), ResolveArgBindings, "2027-02-28"
        ) == {"type": "ResolveArgBindings", "dag": {"dag_id": "d", "tasks": []}}


class TestRetryPolicyMessages:
    """Both bodies are new in 2027-02-28, so a version change has nothing to convert."""

    @pytest.mark.parametrize("body_class", [EvaluateRetryPolicy, RetryDecisionResult])
    def test_the_body_is_in_the_registry_under_its_type(self, body_class):
        assert registered_models_by_name()[body_class.__name__] is body_class

    def test_an_evaluate_request_is_upgraded_as_it_is(self):
        request = EvaluateRetryPolicy(
            error=LangSdkError(
                language="typescript", error_types=["RateLimitError", "Error"], message="slow"
            ),
            ref=PythonRetryPolicyRef(path="my_policies.llm", kwargs={"llm_conn_id": "llm"}),
        )

        assert get_schema_version_migrator().upgrade(
            request.model_dump(), EvaluateRetryPolicy, "2027-02-28"
        ) == {
            "type": "EvaluateRetryPolicy",
            "error": {
                "language": "typescript",
                "error_types": ["RateLimitError", "Error"],
                "message": "slow",
                "stack": None,
            },
            "ref": {"path": "my_policies.llm", "kwargs": {"llm_conn_id": "llm"}},
        }

    def test_a_decision_is_downgraded_as_it_is(self):
        result = RetryDecisionResult(
            action=RetryAction.RESCHEDULE, retry_delay_seconds=30.0, max_reschedules=2, reason="no capacity"
        )

        assert (
            get_schema_version_migrator().downgrade(result, "2027-02-28").model_dump() == result.model_dump()
        )


class TestAssetUriMessages:
    """Both bodies are new in 2027-02-28, so a version change has nothing to convert."""

    @pytest.mark.parametrize("body_class", [NormalizeAssetUris, NormalizedAssetUris])
    def test_the_body_is_in_the_registry_under_its_type(self, body_class):
        assert registered_models_by_name()[body_class.__name__] is body_class

    def test_a_normalize_request_is_upgraded_as_it_is(self):
        request = NormalizeAssetUris(uris=["GS://bucket/key/", "plain"])

        assert get_schema_version_migrator().upgrade(
            request.model_dump(), NormalizeAssetUris, "2027-02-28"
        ) == {"type": "NormalizeAssetUris", "uris": ["GS://bucket/key/", "plain"]}

    def test_a_normalize_result_is_downgraded_as_it_is(self):
        result = NormalizedAssetUris(uris={"GS://bucket/key/": "gs://bucket/key"})

        assert (
            get_schema_version_migrator().downgrade(result, "2027-02-28").model_dump() == result.model_dump()
        )


class TestResolveBodyClass:
    """All branches of :func:`resolve_body_class` with the mock registry."""

    @pytest.fixture
    def mock_registry(self, monkeypatch):
        """Swap the real ``registered_models_by_name`` for the mock registry."""
        monkeypatch.setattr(
            "airflow.sdk.execution_time.schema.registered_models_by_name",
            lambda: MOCK_REGISTRY,
        )

    def test_non_dict_returns_none(self, mock_registry):
        assert resolve_body_class("not a dict") is None
        assert resolve_body_class(42) is None
        assert resolve_body_class(None) is None
        assert resolve_body_class(["type", "Foo"]) is None

    def test_missing_type_key_returns_none(self, mock_registry):
        assert resolve_body_class({}) is None
        assert resolve_body_class({"ti_id": "x"}) is None

    def test_non_string_type_value_returns_none(self, mock_registry):
        assert resolve_body_class({"type": 123}) is None
        assert resolve_body_class({"type": None}) is None
        assert resolve_body_class({"type": ["_LangSdkRequest"]}) is None

    def test_unknown_discriminator_returns_none(self, mock_registry):
        assert resolve_body_class({"type": "NoSuchModel"}) is None

    def test_known_discriminator_returns_head_class(self, mock_registry):
        assert resolve_body_class({"type": "_LangSdkRequest"}) is _LangSdkRequest
        assert resolve_body_class({"type": "_SupervisorResponse"}) is _SupervisorResponse

    def test_extra_fields_in_body_do_not_affect_resolution(self, mock_registry):
        body = {"type": "_LangSdkRequest", "ti_id": "t1", "field_a": 7}
        assert resolve_body_class(body) is _LangSdkRequest


class TestLazyCadwynImport:
    """``cadwyn_core`` must stay off the worker import path, and ``cadwyn`` and FastAPI must never load.

    The Task SDK supervisor imports the schema package on every Celery pool worker, but ``cadwyn_core``
    is only needed on the foreign-language-SDK migration path, so its import is deferred. Each check
    runs in a fresh interpreter because ``sys.modules`` is process-global and other tests import Cadwyn.
    """

    @pytest.mark.parametrize(
        "module",
        [
            "airflow.sdk.execution_time.schema",
            "airflow.sdk.execution_time.supervisor",
        ],
    )
    def test_importing_worker_path_does_not_load_cadwyn(self, module):
        code = (
            f"import sys; import {module}; "
            "loaded = sorted(m for m in sys.modules if m.partition('.')[0] in ('cadwyn', 'cadwyn_core')); "
            "assert not loaded, loaded; "
            "assert 'fastapi' not in sys.modules, 'fastapi was imported'"
        )
        subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)

    def test_accessing_bundle_loads_cadwyn_core_only(self):
        # The foreign-SDK migration path does need cadwyn_core; accessing the bundle is where it loads.
        code = (
            "import sys; from airflow.sdk.execution_time.schema import bundle; "
            "assert bundle.versions, 'bundle should be built'; "
            "assert 'cadwyn_core' in sys.modules, 'cadwyn_core should load when the bundle is accessed'; "
            "assert 'cadwyn' not in sys.modules, 'cadwyn was imported'; "
            "assert 'fastapi' not in sys.modules, 'fastapi was imported'"
        )
        subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


class TestRealBundleArgBindingsDowngrade:
    """
    Drive the *real* supervisor bundle through the ``arg_bindings`` migration.

    ``AddArgBindingsToSupervisorTIRunContext`` is the bundle's first ``schema(...)``
    instruction on a model *nested* inside a registered body
    (``StartupDetails.ti_context``); this pins that the downgrade
    re-validation strips the nested field on the wire for a runtime
    pinned to the previous version, and keeps it at head.
    """

    @pytest.fixture
    def startup_details(self):
        import datetime
        import uuid

        from airflow.sdk.api.datamodels._generated import (
            BundleInfo,
            DagRun,
            DagRunState,
            DagRunType,
            TaskInstance,
            TIRunContext,
        )
        from airflow.sdk.execution_time.comms import StartupDetails

        now = datetime.datetime.now(datetime.UTC)
        return StartupDetails(
            ti=TaskInstance(
                id=uuid.uuid4(),
                task_id="transform",
                dag_id="d",
                run_id="r",
                try_number=1,
                dag_version_id=uuid.uuid4(),
                region_id=uuid.uuid4(),
                region_index=7,
                map_index=-1,
            ),
            dag_rel_path="d.py",
            bundle_info=BundleInfo(name="b", version=None),
            start_date=now,
            ti_context=TIRunContext(
                dag_run=DagRun(
                    dag_id="d",
                    run_id="r",
                    logical_date=now,
                    data_interval_start=None,
                    data_interval_end=None,
                    start_date=now,
                    end_date=None,
                    run_type=DagRunType.MANUAL,
                    state=DagRunState.RUNNING,
                    run_after=now,
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=1,
                arg_bindings=[
                    # No value_schema: the unconstrained ("any") case rides through the migrator too.
                    {"name": "country", "kind": "literal", "value": "uk"},
                    {
                        "name": "extracted",
                        "kind": "xcom",
                        "value_schema": {"type": "object"},
                        "task_id": "extract",
                    },
                    {
                        "name": "limit",
                        "kind": "literal",
                        "value_schema": {"type": "integer", "format": "int64"},
                        "value": 10,
                        "from_default": True,
                    },
                ],
            ),
            sentry_integration="",
        )

    @pytest.fixture
    def real_migrator(self) -> SchemaVersionMigrator:
        return get_schema_version_migrator()

    def test_downgrade_strips_arg_bindings_for_previous_version(self, real_migrator, startup_details):
        out = real_migrator.downgrade(startup_details, "2026-06-16").model_dump()
        assert "arg_bindings" not in out["ti_context"]

    @pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30"])
    def test_loop_context_follows_supervisor_version(self, real_migrator, startup_details, version):
        startup_details.ti_context.loop = LoopContext(
            node_id="body",
            index=2,
            max_iterations=4,
            terminal_task_id="body.terminal",
            terminal_is_mapped=True,
            region_id=UUID("0199a8c0-0000-7000-8000-000000000001"),
            trajectory=1,
        )
        startup_details.ti_context.expanded_ti_count = 2
        context = real_migrator.downgrade(startup_details, version).model_dump()["ti_context"]

        if version == "2026-06-16":
            assert "loop" not in context
            assert "expanded_ti_count" not in context
        else:
            assert context["loop"] == startup_details.ti_context.loop.model_dump()
            assert context["expanded_ti_count"] == 2

    @pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30"])
    def test_task_coordinates_follow_supervisor_version(self, real_migrator, startup_details, version):
        ti = real_migrator.downgrade(startup_details, version).model_dump()["ti"]
        assert ti["map_index"] == -1
        if version == "2026-06-16":
            assert "region_id" not in ti
            assert "region_index" not in ti
        else:
            assert ti["region_id"] == startup_details.ti.region_id
            assert ti["region_index"] == 7

    @pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30", "2027-02-28"])
    def test_execution_timeout_follows_supervisor_version(self, real_migrator, startup_details, version):
        startup_details.ti_context.execution_timeout = 90.0
        context = real_migrator.downgrade(startup_details, version).model_dump()["ti_context"]

        if version == "2027-02-28":
            assert context["execution_timeout"] == 90.0
        else:
            assert "execution_timeout" not in context

    @pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30", "2027-02-28"])
    def test_task_assets_follow_supervisor_version(self, real_migrator, startup_details, version):
        startup_details.ti_context.task_assets = TaskAssets(
            outlets=[AssetProfile(name="orders", uri="s3://shop/orders", type="Asset")],
            schedule_assets=[AssetProfile(name="clicks", uri="s3://shop/clicks", type="Asset")],
        )
        context = real_migrator.downgrade(startup_details, version).model_dump()["ti_context"]

        if version == "2027-02-28":
            assert context["task_assets"]["outlets"] == [
                {"name": "orders", "uri": "s3://shop/orders", "type": "Asset"}
            ]
            assert context["task_assets"]["schedule_assets"][0]["name"] == "clicks"
        else:
            assert "task_assets" not in context

    @pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30", "2027-02-28"])
    def test_needs_mapped_length_follows_supervisor_version(self, real_migrator, startup_details, version):
        startup_details.ti_context.needs_mapped_length = True
        context = real_migrator.downgrade(startup_details, version).model_dump()["ti_context"]

        if version == "2027-02-28":
            assert context["needs_mapped_length"] is True
        else:
            assert "needs_mapped_length" not in context

    @pytest.fixture
    def mapped_bindings(self):
        return [
            TaskArgBinding.model_validate(binding)
            for binding in (
                {"name": "totals", "kind": "sequence", "task_id": "transform"},
                {"name": "row", "kind": "param", "default": None},
                {"kind": "kwargs"},
            )
        ]

    def test_mapped_arg_binding_kinds_are_kept_at_the_version_that_added_them(
        self, real_migrator, startup_details, mapped_bindings
    ):
        startup_details.ti_context.arg_bindings = mapped_bindings
        out = real_migrator.downgrade(startup_details, "2027-02-28")

        assert [b.root.kind for b in out.ti_context.arg_bindings] == ["sequence", "param", "kwargs"]
        param = out.ti_context.arg_bindings[1].root
        assert param.model_dump(exclude_unset=True) == {"name": "row", "kind": "param", "default": None}

    def test_mapped_arg_binding_kinds_are_refused_for_an_older_version(
        self, real_migrator, startup_details, mapped_bindings
    ):
        startup_details.ti_context.arg_bindings = mapped_bindings

        with pytest.raises(
            ValidationError, match="does not match any of the expected tags: 'xcom', 'literal'"
        ):
            real_migrator.downgrade(startup_details, "2026-10-30")

    @pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30", "2027-02-28"])
    def test_params_follow_supervisor_version(self, real_migrator, startup_details, version):
        startup_details.ti_context.params = {
            "region": TaskParam(value="us", json_schema={"enum": ["us", "eu"]}, source=TaskParamSource.DAG)
        }
        context = real_migrator.downgrade(startup_details, version).model_dump()["ti_context"]

        if version == "2027-02-28":
            assert context["params"]["region"]["value"] == "us"
            assert context["params"]["region"]["source"] == "dag"
        else:
            assert "params" not in context

    @pytest.mark.parametrize("version", ["2026-06-16", "2026-10-30", "2027-02-28"])
    def test_returns_dag_result_follows_supervisor_version(self, real_migrator, startup_details, version):
        startup_details.ti_context.returns_dag_result = True
        context = real_migrator.downgrade(startup_details, version).model_dump()["ti_context"]

        if version == "2027-02-28":
            assert context["returns_dag_result"] is True
        else:
            assert "returns_dag_result" not in context

    @pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
    def test_arg_bindings_kept_from_version_that_added_them(self, real_migrator, startup_details, version):
        out = real_migrator.downgrade(startup_details, version)
        assert out.ti_context.arg_bindings is not None
        literal, xcom, defaulted = (a.root for a in out.ti_context.arg_bindings)
        assert literal.kind == "literal"
        assert literal.value == "uk"
        assert literal.name == "country"
        assert literal.from_default is False
        assert literal.value_schema is None
        assert xcom.kind == "xcom"
        assert xcom.task_id == "extract"
        assert xcom.name == "extracted"
        assert xcom.value_schema.root == {"type": "object"}
        assert defaulted.kind == "literal"
        assert defaulted.from_default is True
        assert defaulted.value_schema.root == {"type": "integer", "format": "int64"}


class TestRealBundleRetryReason:
    """
    Drive the *real* supervisor bundle through the ``retry_reason`` migration.

    ``TaskState`` flows foreign-runtime -> supervisor, so ``upgrade`` is the direction a
    pinned runtime travels. Only ``downgrade`` re-validates against the versioned class,
    so that is the direction that fails if ``AddRetryReasonToTaskState`` is dropped.
    """

    @pytest.fixture
    def real_migrator(self) -> SchemaVersionMigrator:
        return get_schema_version_migrator()

    def test_downgrade_strips_retry_reason_for_previous_version(self, real_migrator):
        msg = TaskState(state=TaskInstanceState.FAILED, retry_reason="auth error, do not retry")
        out = real_migrator.downgrade(msg, "2026-06-16").model_dump()
        assert "retry_reason" not in out

    def test_downgrade_keeps_retry_reason_at_head(self, real_migrator):
        msg = TaskState(state=TaskInstanceState.FAILED, retry_reason="auth error, do not retry")
        out = real_migrator.downgrade(msg, "2026-10-30").model_dump()
        assert out["retry_reason"] == "auth error, do not retry"

    def test_upgrade_fills_missing_retry_reason_with_none(self, real_migrator):
        body = {"type": "TaskState", "state": "failed", "end_date": None, "rendered_map_index": None}
        out = real_migrator.upgrade(body, TaskState, "2026-06-16")
        assert out["retry_reason"] is None


class TestRealBundleAssetDescription:
    """A runtime on a version before ``AddDescriptionToAssetResult`` gets an asset without a description."""

    @pytest.mark.parametrize(
        ("version", "expected"),
        [("2026-12-01", {}), ("2027-02-28", {"description": "One row per order"})],
    )
    def test_description_follows_supervisor_version(self, version, expected):
        msg = AssetResult(
            name="orders", uri="s3://bucket/orders", group="asset", description="One row per order"
        )

        out = get_schema_version_migrator().downgrade(msg, version).model_dump()

        assert {k: v for k, v in out.items() if k == "description"} == expected


class TestRealBundleXComBackendError:
    """A runtime whose version has no type for an XCom backend failure gets a generic one."""

    @pytest.fixture
    def real_migrator(self) -> SchemaVersionMigrator:
        return get_schema_version_migrator()

    @pytest.mark.parametrize(
        ("version", "expected"),
        [
            pytest.param("2027-02-28", ErrorType.XCOM_BACKEND_ERROR, id="head"),
            pytest.param("2026-10-30", ErrorType.GENERIC_ERROR, id="3.4.0"),
            pytest.param("2026-06-16", ErrorType.GENERIC_ERROR, id="oldest"),
        ],
    )
    def test_downgrade_reports_the_error_the_version_knows(self, real_migrator, version, expected):
        msg = ErrorResponse(error=ErrorType.XCOM_BACKEND_ERROR, detail={"message": "backend refused"})

        out = real_migrator.downgrade(msg, version)

        assert out.error.value == expected.value
        assert out.detail == {"message": "backend refused"}


class TestRealBundleFirstTaskRescheduleStartDate:
    """
    Drive the *real* supervisor bundle through the ``first_task_reschedule_start_date`` migration.

    ``AddFirstTaskRescheduleStartDateToSupervisorTIRunContext`` is ``didnt_exist``-only, so the
    downgrade re-validation is the only place it is visible: dropping it from the bundle, or
    registering it under the wrong version, leaves the field on the wire for a pinned runtime.
    """

    FIRST_RESCHEDULE = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)

    @pytest.fixture
    def startup_details(self):
        now = datetime.datetime.now(datetime.UTC)
        return StartupDetails(
            ti=TaskInstance(
                id=uuid.uuid4(),
                task_id="wait",
                dag_id="d",
                run_id="r",
                try_number=1,
                dag_version_id=uuid.uuid4(),
            ),
            dag_rel_path="d.py",
            bundle_info=BundleInfo(name="b", version=None),
            start_date=now,
            ti_context=TIRunContext(
                dag_run=DagRun(
                    dag_id="d",
                    run_id="r",
                    logical_date=now,
                    data_interval_start=None,
                    data_interval_end=None,
                    start_date=now,
                    end_date=None,
                    run_type=DagRunType.MANUAL,
                    state=DagRunState.RUNNING,
                    run_after=now,
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=1,
                first_task_reschedule_start_date=self.FIRST_RESCHEDULE,
            ),
            sentry_integration="",
        )

    @pytest.fixture
    def real_migrator(self) -> SchemaVersionMigrator:
        return get_schema_version_migrator()

    def test_downgrade_strips_field_for_previous_version(self, real_migrator, startup_details):
        out = real_migrator.downgrade(startup_details, "2026-06-16").model_dump()
        assert "first_task_reschedule_start_date" not in out["ti_context"]

    def test_head_version_keeps_field(self, real_migrator, startup_details):
        out = real_migrator.downgrade(startup_details, "2026-10-30")
        assert out.ti_context.first_task_reschedule_start_date == self.FIRST_RESCHEDULE


class _RequestA(BaseModel):
    type: Literal["RequestA"] = "RequestA"
    key: str


class _RequestB(BaseModel):
    type: Literal["RequestB"] = "RequestB"
    key: str


class _ErrorReply(BaseModel):
    type: Literal["ErrorReply"] = "ErrorReply"
    error: str
    trail: list[str] = Field(default_factory=list)


class _ResultReply(BaseModel):
    type: Literal["ResultReply"] = "ResultReply"
    value: str | None = None
    note: str | None = None
    trail: list[str] = Field(default_factory=list)


class _RequestAReply(RootModel[Annotated[_ResultReply | _ErrorReply, Field(discriminator="type")]]):
    reply_to: ClassVar[type[BaseModel]] = _RequestA


class _Change06(VersionChange):
    """3026-06-16: a member and an envelope converter in one change."""

    description = __doc__
    instructions_to_migrate_to_previous_version = ()

    @convert_response_to_previous_version_for(_ErrorReply)  # type: ignore[arg-type]
    def tag_error(response):
        response.body["trail"].append("error-06")

    @convert_response_to_previous_version_for(_RequestAReply)  # type: ignore[arg-type]
    def tag_envelope(response):
        response.body["trail"].append("envelope-06")


class _Change04(VersionChange):
    """3026-04-17: replies to RequestA turn an error into a result."""

    description = __doc__
    instructions_to_migrate_to_previous_version = ()

    @convert_response_to_previous_version_for(_ErrorReply)  # type: ignore[arg-type]
    def tag_error(response):
        response.body["trail"].append("error-04")

    @convert_response_to_previous_version_for(_ResultReply)  # type: ignore[arg-type]
    def tag_result(response):
        response.body["trail"].append("result-04")

    @convert_response_to_previous_version_for(_RequestAReply)  # type: ignore[arg-type]
    def error_reads_as_result(response):
        if response.body["type"] == "ErrorReply":
            response.body = {
                "type": "ResultReply",
                "note": "converted",
                "trail": [*response.body["trail"], "envelope-04"],
            }


class _Change02(VersionChange):
    """3026-02-01: introduce ResultReply.note."""

    description = __doc__
    instructions_to_migrate_to_previous_version = (schema(_ResultReply).field("note").didnt_exist,)

    @convert_response_to_previous_version_for(_ErrorReply)  # type: ignore[arg-type]
    def tag_error(response):
        response.body["trail"].append("error-02")

    @convert_response_to_previous_version_for(_ResultReply)  # type: ignore[arg-type]
    def tag_result(response):
        response.body["trail"].append("result-02")


_ENVELOPE_BUNDLE = VersionBundle(
    HeadVersion(),
    Version("3026-06-16", _Change06),
    Version("3026-04-17", _Change04),
    Version("3026-02-01", _Change02),
    Version("3025-01-01"),
)


class TestReplyEnvelopes:
    """Drive ``downgrade(request=...)`` for a request whose replies migrate as an envelope."""

    @pytest.fixture
    def migrator(self) -> SchemaVersionMigrator:
        return SchemaVersionMigrator(bundle=_ENVELOPE_BUNDLE, supervisor_version="3026-06-16")

    def test_runs_member_then_envelope_converters_and_follows_type_change(self, migrator):
        out = migrator.downgrade(_ErrorReply(error="missing"), "3025-01-01", request=_RequestA)
        assert out.model_dump() == {
            "type": "ResultReply",
            "value": None,
            "trail": ["error-06", "envelope-06", "error-04", "envelope-04", "result-02"],
        }

    @pytest.mark.parametrize("request_type", [_RequestB, None], ids=["no-envelope", "no-request"])
    def test_runs_only_member_converters_without_envelope(self, migrator, request_type):
        out = migrator.downgrade(_ErrorReply(error="missing"), "3025-01-01", request=request_type)
        assert out.model_dump() == {
            "type": "ErrorReply",
            "error": "missing",
            "trail": ["error-06", "error-04", "error-02"],
        }

    def test_stops_at_target_version(self, migrator):
        out = migrator.downgrade(_ErrorReply(error="missing"), "3026-04-17", request=_RequestA)
        assert out.model_dump() == {
            "type": "ErrorReply",
            "error": "missing",
            "trail": ["error-06", "envelope-06"],
        }

    def test_validates_against_the_target_version_envelope(self, migrator):
        out = migrator.downgrade(_ErrorReply(error="missing"), "3026-02-01", request=_RequestA)
        assert type(out) is generate_versioned_models(_ENVELOPE_BUNDLE)["3026-02-01"][_RequestAReply]
        assert out.model_dump()["note"] == "converted"

    def test_rejects_a_body_that_leaves_the_envelope(self):
        class _LeaveEnvelope(VersionChange):
            """3026-06-16: turn the reply into a request body."""

            description = __doc__
            instructions_to_migrate_to_previous_version = ()

            @convert_response_to_previous_version_for(_RequestAReply)  # type: ignore[arg-type]
            def leave(response):
                response.body = {"type": "RequestB", "key": "k"}

        class _Noop(VersionChange):
            """3026-04-17: nothing."""

            description = __doc__
            instructions_to_migrate_to_previous_version = ()

        bundle = VersionBundle(
            HeadVersion(),
            Version("3026-06-16", _LeaveEnvelope),
            Version("3026-04-17", _Noop),
            Version("3025-01-01"),
        )
        migrator = SchemaVersionMigrator(bundle=bundle, supervisor_version="3026-06-16")
        with pytest.raises(ValueError, match="is not one of its members"):
            migrator.downgrade(_ErrorReply(error="missing"), "3025-01-01", request=_RequestA)

    def test_rejects_two_envelopes_for_one_request(self):
        class _OtherRequestAReply(RootModel[_ErrorReply]):
            reply_to: ClassVar[type[BaseModel]] = _RequestA

        class _ConvertOne(VersionChange):
            """3026-08-01: one envelope for RequestA."""

            description = __doc__
            instructions_to_migrate_to_previous_version = ()

            @convert_response_to_previous_version_for(_RequestAReply)  # type: ignore[arg-type]
            def convert(response):
                pass

        class _ConvertOther(VersionChange):
            """3026-04-01: a second envelope for RequestA."""

            description = __doc__
            instructions_to_migrate_to_previous_version = ()

            @convert_response_to_previous_version_for(_OtherRequestAReply)  # type: ignore[arg-type]
            def convert(response):
                pass

        bundle = VersionBundle(
            HeadVersion(),
            Version("3026-08-01", _ConvertOne),
            Version("3026-04-01", _ConvertOther),
            Version("3025-01-01"),
        )
        migrator = SchemaVersionMigrator(bundle=bundle, supervisor_version="3026-08-01")
        with pytest.raises(
            TypeError, match="_RequestA has more than one reply envelope: _OtherRequestAReply, _RequestAReply"
        ):
            migrator.downgrade(_ErrorReply(error="missing"), "3025-01-01", request=_RequestA)


class _GetXComReply(RootModel[Annotated[XComResult | ErrorResponse, Field(discriminator="type")]]):
    reply_to: ClassVar[type[BaseModel]] = GetXCom


class _BackendErrorReadsAsGeneric(VersionChange):
    """3026-06-16: XCom backend errors, under an envelope for GetXCom."""

    description = __doc__
    instructions_to_migrate_to_previous_version = (enum(ErrorType).didnt_have("XCOM_BACKEND_ERROR"),)

    @convert_response_to_previous_version_for(ErrorResponse)  # type: ignore[arg-type]
    def report_as_a_generic_error(response):
        if response.body.get("error") == ErrorType.XCOM_BACKEND_ERROR.value:
            response.body["error"] = ErrorType.GENERIC_ERROR.value

    @convert_response_to_previous_version_for(_GetXComReply)  # type: ignore[arg-type]
    def envelope_is_used(response):
        pass


def test_reply_keyed_converter_with_a_versioned_enum_runs_inside_an_envelope():
    """The real ``ErrorType`` is a plain enum the bundle versions, as ``AddXComBackendErrorType`` does."""
    bundle = VersionBundle(
        HeadVersion(), Version("3026-06-16", _BackendErrorReadsAsGeneric), Version("3025-01-01")
    )
    migrator = SchemaVersionMigrator(bundle=bundle, supervisor_version="3026-06-16")
    out = migrator.downgrade(ErrorResponse(error=ErrorType.XCOM_BACKEND_ERROR), "3025-01-01", request=GetXCom)
    assert type(out) is generate_versioned_models(bundle)["3025-01-01"][_GetXComReply]
    assert out.model_dump(mode="json")["error"] == "GENERIC_ERROR"
