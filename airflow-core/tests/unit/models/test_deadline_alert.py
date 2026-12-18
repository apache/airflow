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

from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import time_machine
from sqlalchemy import select

from airflow._shared.timezones import timezone
from airflow.exceptions import RemovedInAirflow4Warning
from airflow.models import deadline as deadline_models
from airflow.models.deadline import ReferenceModels
from airflow.models.deadline_alert import DeadlineAlert
from airflow.models.serialized_dag import SerializedDagModel
from airflow.sdk.definitions.deadline import (
    DAGRUN_CREATED_TIMING,
    DAGRUN_QUEUED_TIMING,
    EVALUATION_TIMING_FIELD,
    REFERENCE_TYPE_FIELD,
    BaseDeadlineReference,
    DeadlineReference,
)
from airflow.serialization.definitions.deadline import SerializedReferenceModels
from airflow.serialization.encoders import encode_deadline_reference

from tests_common.test_utils import db
from unit.models import DEFAULT_DATE

DAG_ID = "test_deadline_alert_dag"
DEADLINE_NAME = "Test Alert"
DEADLINE_INTERVAL = 60
DEADLINE_CALLBACK = {"path": "test.callback"}
SERIALIZED_DAG_ID = "serialized_dag_uuid"


class CustomQueuedReference(BaseDeadlineReference):
    """A queued-anchored custom reference which overrides serialize_reference, as the docs suggest."""

    evaluation_timing = DAGRUN_QUEUED_TIMING

    def serialize_reference(self) -> dict:
        return {REFERENCE_TYPE_FIELD: self.reference_name}


def test_core_timing_constants_match_the_sdk():
    """Core cannot import these from the SDK, so guard the copies against drift."""
    assert (
        deadline_models.EVALUATION_TIMING_FIELD,
        deadline_models.DAGRUN_CREATED_TIMING,
        deadline_models.DAGRUN_QUEUED_TIMING,
    ) == (EVALUATION_TIMING_FIELD, DAGRUN_CREATED_TIMING, DAGRUN_QUEUED_TIMING)


def _clean_db():
    db.clear_db_deadline_alert()


@pytest.fixture
def deadline_reference():
    return DeadlineReference.DAGRUN_QUEUED_AT.serialize_reference()


@pytest.fixture
def deadline_alert_orm(dag_maker, session, deadline_reference):
    with dag_maker(DAG_ID, session=session):
        pass

    serialized_dag = session.execute(
        select(SerializedDagModel).where(SerializedDagModel.dag_id == DAG_ID)
    ).scalar_one()

    with time_machine.travel(DEFAULT_DATE, tick=False):
        alert = DeadlineAlert(
            serialized_dag_id=serialized_dag.id,
            name=DEADLINE_NAME,
            reference=deadline_reference,
            interval=DEADLINE_INTERVAL,
            callback_def=DEADLINE_CALLBACK,
        )
        session.add(alert)
        session.flush()
        return alert


@pytest.mark.db_test
class TestDeadlineAlert:
    @staticmethod
    def setup_method():
        _clean_db()

    @staticmethod
    def teardown_method():
        _clean_db()

    def test_deadline_alert_creation(self, deadline_alert_orm):
        assert deadline_alert_orm.id is not None
        assert deadline_alert_orm.created_at == DEFAULT_DATE
        assert deadline_alert_orm.name == DEADLINE_NAME

    def test_minimal_deadline_alert_creation(self, dag_maker, session, deadline_reference):
        with dag_maker(DAG_ID, session=session):
            pass

        serialized_dag = session.execute(
            select(SerializedDagModel).where(SerializedDagModel.dag_id == DAG_ID)
        ).scalar_one()

        with time_machine.travel(DEFAULT_DATE, tick=False):
            deadline_alert = DeadlineAlert(
                serialized_dag_id=serialized_dag.id,
                reference=deadline_reference,
                interval=DEADLINE_INTERVAL,
                callback_def=DEADLINE_CALLBACK,
            )
            session.add(deadline_alert)
            session.flush()

            assert deadline_alert.id is not None
            assert deadline_alert.created_at == DEFAULT_DATE
            assert deadline_alert.name is None

    def test_deadline_alert_repr(self, deadline_alert_orm, deadline_reference):
        repr_str = repr(deadline_alert_orm)
        assert "[DeadlineAlert]" in repr_str
        assert "id=" in repr_str
        assert f"created_at={DEFAULT_DATE}" in repr_str
        assert f"name={DEADLINE_NAME}" in repr_str
        assert f"reference={deadline_reference}" in repr_str
        assert "interval=1m" in repr_str
        assert repr(deadline_alert_orm.callback_def) in repr_str

    @pytest.mark.parametrize(
        ("interval", "expected"),
        [
            # Post-0117 shape: interval is the serialized dict, not a bare number.
            pytest.param(
                {"__classname__": "datetime.timedelta", "__data__": 7200.0}, "interval=2h", id="timedelta_2h"
            ),
            # A corrupted dict without ``__data__`` must still render (no raise) as dynamic.
            pytest.param({"unexpected": "shape"}, "interval=dynamic", id="corrupted_dict_dynamic"),
            # A VariableInterval serializes with a dict ``__data__`` (its key), not a number,
            # so it renders as dynamic rather than a fixed duration.
            pytest.param(
                {
                    "__classname__": "airflow.sdk.definitions.deadline.VariableInterval",
                    "__data__": {"key": "deadline_seconds"},
                },
                "interval=dynamic",
                id="variable_interval_dynamic",
            ),
        ],
    )
    def test_deadline_alert_repr_does_not_raise_on_json_dict_interval(
        self, deadline_alert_orm, interval, expected
    ):
        """``DeadlineAlert.__repr__`` must not raise for the production JSON-dict interval shape."""
        deadline_alert_orm.interval = interval
        repr_str = repr(deadline_alert_orm)  # must not raise
        assert "[DeadlineAlert]" in repr_str
        assert expected in repr_str

    def test_deadline_alert_matches_definition(self, session, deadline_reference):
        alert1 = DeadlineAlert(
            serialized_dag_id=SERIALIZED_DAG_ID,
            reference=deadline_reference,
            interval=DEADLINE_INTERVAL,
            callback_def=DEADLINE_CALLBACK,
        )
        alert2 = DeadlineAlert(
            serialized_dag_id=SERIALIZED_DAG_ID,
            reference=deadline_reference,
            interval=DEADLINE_INTERVAL,
            callback_def=DEADLINE_CALLBACK,
        )
        assert alert1.matches_definition(alert2)

        different_ref = DeadlineAlert(
            serialized_dag_id=SERIALIZED_DAG_ID,
            reference=DeadlineReference.DAGRUN_LOGICAL_DATE.serialize_reference(),
            interval=DEADLINE_INTERVAL,
            callback_def=DEADLINE_CALLBACK,
        )
        assert not alert1.matches_definition(different_ref)

        different_interval = DeadlineAlert(
            serialized_dag_id=SERIALIZED_DAG_ID,
            reference=deadline_reference,
            interval=120,
            callback_def=DEADLINE_CALLBACK,
        )
        assert not alert1.matches_definition(different_interval)

        different_callback = DeadlineAlert(
            serialized_dag_id=SERIALIZED_DAG_ID,
            reference=deadline_reference,
            interval=DEADLINE_INTERVAL,
            callback_def={"path": "different.callback"},
        )
        assert not alert1.matches_definition(different_callback)

        assert alert1.matches_definition("not a deadline alert") is NotImplemented

    def test_deadline_alert_reference_class_property(self, deadline_alert_orm):
        assert deadline_alert_orm.reference_class == SerializedReferenceModels.DagRunQueuedAtDeadline

    def test_deadline_alert_get_by_id(self, deadline_alert_orm, session):
        retrieved_alert = DeadlineAlert.get_by_id(deadline_alert_orm.id, session=session)
        assert retrieved_alert.id == deadline_alert_orm.id
        assert retrieved_alert.matches_definition(deadline_alert_orm)

    def test_deadline_alert_get_by_id_not_found(self, session):
        from sqlalchemy.exc import NoResultFound

        nonexistent_uuid = "00000000-0000-7000-8000-000000000000"
        with pytest.raises(NoResultFound, match="No DeadlineAlert found"):
            DeadlineAlert.get_by_id(nonexistent_uuid, session=session)

    def test_serialized_custom_reference_kwargs_handling(self):
        """Test that SerializedCustomReference properly filters and validates kwargs."""

        class StrictCustomRef(BaseDeadlineReference):
            reference_name = "StrictCustomRef"
            required_kwargs = {"dag_id", "run_id"}

            def _evaluate_with(self, *, dag_id, run_id):
                return timezone.utcnow()

        inner_ref = StrictCustomRef()
        inner_ref._evaluate_with = Mock(return_value=timezone.utcnow())

        wrapper = SerializedReferenceModels.SerializedCustomReference(inner_ref)

        with pytest.warns(RemovedInAirflow4Warning, match="required_kwargs is deprecated"):
            wrapper.evaluate_with(
                interval=timedelta(hours=1),
                dag_id="test_dag",
                run_id="test_run",
                extra_param="should_be_filtered",
            )

        inner_ref._evaluate_with.assert_called_once_with(dag_id="test_dag", run_id="test_run")

        # try calling with missing required parameters
        with pytest.warns(RemovedInAirflow4Warning, match="required_kwargs is deprecated"):
            with pytest.raises(ValueError, match="missing required parameters: run_id"):
                wrapper.evaluate_with(
                    interval=timedelta(hours=1),
                    dag_id="test_dag",
                )

    def test_serialized_custom_reference_receives_dagrun(self):
        class DagRunReference(BaseDeadlineReference):
            def _evaluate_with(self, *, dagrun):
                return dagrun.queued_at

        wrapper = SerializedReferenceModels.SerializedCustomReference(DagRunReference())
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        assert wrapper.evaluate_with(
            interval=timedelta(hours=1),
            dagrun=dagrun,
            dag_id="test_dag",
            run_id="test_run",
            unexpected="ignored",
        ) == DEFAULT_DATE + timedelta(hours=1)

    def test_serialized_custom_reference_receives_dagrun_with_var_keyword_arguments(self):
        class DagRunReference(BaseDeadlineReference):
            def _evaluate_with(self, *, dagrun, **kwargs):
                return dagrun.queued_at

        wrapper = SerializedReferenceModels.SerializedCustomReference(DagRunReference())
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        assert wrapper.evaluate_with(
            interval=timedelta(hours=1),
            dagrun=dagrun,
            dag_id="test_dag",
            run_id="test_run",
        ) == DEFAULT_DATE + timedelta(hours=1)

    def test_serialized_custom_reference_var_keyword_receives_full_context(self):
        class VarKeywordReference(BaseDeadlineReference):
            received_kwargs: dict[str, object]

            def _evaluate_with(self, **kwargs):
                self.received_kwargs = kwargs
                return DEFAULT_DATE

        reference = VarKeywordReference()
        wrapper = SerializedReferenceModels.SerializedCustomReference(reference)
        dagrun = SimpleNamespace()

        assert wrapper.evaluate_with(
            interval=timedelta(hours=1),
            dagrun=dagrun,
            dag_id="test_dag",
            run_id="test_run",
        ) == DEFAULT_DATE + timedelta(hours=1)
        assert reference.received_kwargs == {
            "dagrun": dagrun,
            "dag_id": "test_dag",
            "run_id": "test_run",
        }
        assert "session" not in reference.received_kwargs

    def test_serialized_custom_reference_deprecated_session_parameter(self):
        class LegacySessionReference(BaseDeadlineReference):
            received_session: object = "unset"

            def _evaluate_with(self, *, session, dagrun):
                self.received_session = session
                return dagrun.queued_at

        reference = LegacySessionReference()
        wrapper = SerializedReferenceModels.SerializedCustomReference(reference)
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        with pytest.warns(RemovedInAirflow4Warning, match="`session` parameter in `_evaluate_with\\(\\)`"):
            result = wrapper.evaluate_with(
                interval=timedelta(hours=1),
                dagrun=dagrun,
            )

        assert result == DEFAULT_DATE + timedelta(hours=1)
        assert reference.received_session is None

    def test_serialized_custom_reference_deprecated_session_with_var_kwargs(self):
        class LegacySessionVarKwargsReference(BaseDeadlineReference):
            received_session: object = "unset"

            def _evaluate_with(self, *, session, **kwargs):
                self.received_session = session
                return DEFAULT_DATE

        reference = LegacySessionVarKwargsReference()
        wrapper = SerializedReferenceModels.SerializedCustomReference(reference)
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        with pytest.warns(RemovedInAirflow4Warning, match="`session` parameter in `_evaluate_with\\(\\)`"):
            result = wrapper.evaluate_with(
                interval=timedelta(hours=1),
                dagrun=dagrun,
            )

        assert result == DEFAULT_DATE + timedelta(hours=1)
        assert reference.received_session is None

    def test_serialized_custom_reference_required_kwargs_session(self):
        class LegacyRequiredSessionReference(BaseDeadlineReference):
            required_kwargs = {"session", "dagrun"}
            received_session: object = "unset"

            def _evaluate_with(self, *, session, dagrun):
                self.received_session = session
                return dagrun.queued_at

        reference = LegacyRequiredSessionReference()
        wrapper = SerializedReferenceModels.SerializedCustomReference(reference)
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        with pytest.warns(RemovedInAirflow4Warning, match="`session` parameter in `_evaluate_with\\(\\)`"):
            result = wrapper.evaluate_with(
                interval=timedelta(hours=1),
                dagrun=dagrun,
            )

        assert result == DEFAULT_DATE + timedelta(hours=1)
        assert reference.received_session is None

    def test_serialized_custom_reference_required_kwargs_session_without_session_param(self):
        import warnings

        class RequiredSessionNoParamReference(BaseDeadlineReference):
            required_kwargs = {"session"}

            def _evaluate_with(self, *, dagrun):
                return dagrun.queued_at

        wrapper = SerializedReferenceModels.SerializedCustomReference(RequiredSessionNoParamReference())
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = wrapper.evaluate_with(
                interval=timedelta(hours=1),
                dagrun=dagrun,
            )

        assert result == DEFAULT_DATE + timedelta(hours=1)
        assert sum(1 for w in caught if issubclass(w.category, RemovedInAirflow4Warning)) == 1

    def test_serialized_custom_reference_required_kwargs_session_with_var_kwargs(self):
        import warnings

        class RequiredSessionVarKwargsReference(BaseDeadlineReference):
            required_kwargs = {"session"}
            received_kwargs: dict[str, object]

            def _evaluate_with(self, *, dagrun, **kwargs):
                self.received_kwargs = kwargs
                return dagrun.queued_at

        reference = RequiredSessionVarKwargsReference()
        wrapper = SerializedReferenceModels.SerializedCustomReference(reference)
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = wrapper.evaluate_with(
                interval=timedelta(hours=1),
                dagrun=dagrun,
            )

        assert result == DEFAULT_DATE + timedelta(hours=1)
        assert reference.received_kwargs == {"session": None}
        assert sum(1 for w in caught if issubclass(w.category, RemovedInAirflow4Warning)) == 1

    def test_serialized_custom_reference_required_kwargs_session_with_only_var_kwargs(self):
        import warnings

        class RequiredSessionOnlyVarKwargsReference(BaseDeadlineReference):
            required_kwargs = {"session"}
            received_kwargs: dict[str, object]

            def _evaluate_with(self, **kwargs):
                self.received_kwargs = kwargs
                return kwargs["dagrun"].queued_at

        reference = RequiredSessionOnlyVarKwargsReference()
        wrapper = SerializedReferenceModels.SerializedCustomReference(reference)
        dagrun = SimpleNamespace(queued_at=DEFAULT_DATE)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = wrapper.evaluate_with(
                interval=timedelta(hours=1),
                dagrun=dagrun,
            )

        assert result == DEFAULT_DATE + timedelta(hours=1)
        assert reference.received_kwargs == {"session": None, "dagrun": dagrun}
        assert sum(1 for w in caught if issubclass(w.category, RemovedInAirflow4Warning)) == 1

    @pytest.mark.parametrize(
        ("reference", "expected_timing"),
        [
            pytest.param(DeadlineReference.DAGRUN_QUEUED_AT, DAGRUN_QUEUED_TIMING, id="sdk_queued"),
            pytest.param(DeadlineReference.DAGRUN_LOGICAL_DATE, DAGRUN_CREATED_TIMING, id="sdk_created"),
            pytest.param(CustomQueuedReference(), DAGRUN_QUEUED_TIMING, id="custom_queued"),
            pytest.param(
                SerializedReferenceModels.SerializedCustomReference(CustomQueuedReference()),
                DAGRUN_QUEUED_TIMING,
                id="wrapped_custom_queued",
            ),
            pytest.param(
                SerializedReferenceModels.DagRunQueuedAtDeadline(),
                DAGRUN_QUEUED_TIMING,
                id="serialized_queued",
            ),
            pytest.param(
                ReferenceModels.DagRunQueuedAtDeadline(), DAGRUN_QUEUED_TIMING, id="core_legacy_queued"
            ),
        ],
    )
    def test_encoded_reference_carries_evaluation_timing(self, reference, expected_timing):
        assert encode_deadline_reference(reference)[EVALUATION_TIMING_FIELD] == expected_timing

    def test_core_deadline_reference_treated_as_builtins(self):
        """Test that refs from airflow.models.deadline are still treated as builtins."""
        ref = ReferenceModels.DagRunLogicalDateDeadline()
        serialized = encode_deadline_reference(ref)

        assert "__class_path" not in serialized
        assert serialized["reference_type"] == "DagRunLogicalDateDeadline"

    def test_is_builtin_reference(self):
        """Test that is_builtin_reference correctly identifies built-in vs custom references."""
        assert SerializedReferenceModels.is_builtin_reference("DagRunLogicalDateDeadline") is True
        assert SerializedReferenceModels.is_builtin_reference("DagRunQueuedAtDeadline") is True
        assert SerializedReferenceModels.is_builtin_reference("AverageRuntimeDeadline") is True

        assert SerializedReferenceModels.is_builtin_reference("MyCustomRef") is False
