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

from datetime import UTC, datetime, timedelta

import pytest

from airflow.models.variable import Variable
from airflow.sdk.definitions.deadline import DeadlineReference
from airflow.serialization.decoders import decode_deadline_reference
from airflow.serialization.definitions.deadline import (
    SerializedReferenceModels,
    SerializedVariableInterval,
)
from airflow.serialization.encoders import encode_deadline_reference


class TestVariableInterval:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("3", timedelta(seconds=3)),
            ("10", timedelta(seconds=10)),
            ("05", timedelta(seconds=5)),
            ("0", timedelta(0)),
            ("-5", timedelta(seconds=-5)),
        ],
    )
    def test_resolve_valid(self, mocker, value, expected):
        mocker.patch.object(Variable, "get", return_value=value)

        interval = SerializedVariableInterval(key="test_interval")

        assert interval.resolve() == expected

    def test_resolve_forwards_session(self, mocker):
        """The scheduler resolves intervals while holding an open transaction, so the caller's
        session has to reach ``Variable.get`` rather than open a new session."""
        expected_seconds = 42
        mock_get = mocker.patch.object(Variable, "get", return_value=str(expected_seconds))
        session = mocker.MagicMock()

        interval = SerializedVariableInterval(key="test_interval")

        assert interval.resolve(session=session) == timedelta(seconds=expected_seconds)
        mock_get.assert_called_once_with("test_interval", session=session)

    @pytest.mark.parametrize(
        ("value", "raise_missing", "match"),
        [
            (None, True, "not found"),
            ("abc", False, "must be an integer"),
            ("", False, "must be an integer"),
            ("99999999999999", False, "too large to be a valid interval"),
        ],
    )
    def test_resolve_invalid(self, mocker, value, raise_missing, match):
        if raise_missing:
            mocker.patch.object(
                Variable,
                "get",
                side_effect=KeyError("test_interval"),
            )
        else:
            mocker.patch.object(Variable, "get", return_value=value)

        interval = SerializedVariableInterval(key="test_interval")

        with pytest.raises(ValueError, match=match):
            interval.resolve()


class TestDeadlineReferenceEquality:
    def test_compare_with_other_types(self):
        reference = SerializedReferenceModels.DagRunQueuedAtDeadline()

        assert reference == SerializedReferenceModels.DagRunQueuedAtDeadline()
        assert reference != SerializedReferenceModels.DagRunLogicalDateDeadline()
        assert reference != "DagRunQueuedAtDeadline"
        assert reference != object()


class TestDeadlineReferenceSerialization:
    @pytest.mark.parametrize(
        ("reference", "expected_class", "expected_timing"),
        [
            pytest.param(
                DeadlineReference.DAGRUN_QUEUED_AT,
                SerializedReferenceModels.DagRunQueuedAtDeadline,
                "DAGRUN_QUEUED",
                id="queued",
            ),
            pytest.param(
                DeadlineReference.DAGRUN_EXECUTION_STARTED,
                SerializedReferenceModels.DagRunExecutionStartedDeadline,
                "DAGRUN_EXECUTION_STARTED",
                id="execution_started",
            ),
        ],
    )
    def test_serialization_round_trip_preserves_evaluation_timing(
        self, reference, expected_class, expected_timing
    ):
        encoded = encode_deadline_reference(reference)

        assert encoded["reference_type"] == expected_class.__name__
        assert encoded["evaluation_timing"] == expected_timing

        decoded = decode_deadline_reference(encoded)

        assert isinstance(decoded, expected_class)
        assert decoded.evaluation_timing == expected_timing
        assert encode_deadline_reference(decoded) == encoded


class TestSerializedReferenceModels:
    @pytest.mark.parametrize(
        "ref",
        [
            pytest.param(SerializedReferenceModels.DagRunLogicalDateDeadline(), id="logical_date"),
            pytest.param(SerializedReferenceModels.DagRunQueuedAtDeadline(), id="queued_at"),
            pytest.param(
                SerializedReferenceModels.FixedDatetimeDeadline(datetime(2025, 6, 26, tzinfo=UTC)),
                id="fixed_datetime",
            ),
            pytest.param(
                SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=5),
                id="average_runtime",
            ),
        ],
    )
    @pytest.mark.parametrize("other", [None, "not a reference", 42])
    def test_equality_with_non_reference_returns_false(self, ref, other):
        assert (ref == other) is False
        assert (ref != other) is True

    @pytest.mark.parametrize(
        ("ref1", "ref2", "should_equal"),
        [
            pytest.param(
                SerializedReferenceModels.FixedDatetimeDeadline(datetime(2025, 6, 26, tzinfo=UTC)),
                SerializedReferenceModels.FixedDatetimeDeadline(datetime(2025, 6, 26, tzinfo=UTC)),
                True,
                id="fixed_datetime_same",
            ),
            pytest.param(
                SerializedReferenceModels.FixedDatetimeDeadline(datetime(2025, 6, 26, tzinfo=UTC)),
                SerializedReferenceModels.FixedDatetimeDeadline(datetime(2025, 6, 27, tzinfo=UTC)),
                False,
                id="fixed_datetime_different",
            ),
            pytest.param(
                SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=5),
                SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=5),
                True,
                id="average_runtime_same",
            ),
            pytest.param(
                SerializedReferenceModels.AverageRuntimeDeadline(max_runs=5),
                SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10),
                False,
                id="average_runtime_different_max_runs",
            ),
            pytest.param(
                SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=2),
                SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=5),
                False,
                id="average_runtime_different_min_runs",
            ),
        ],
    )
    def test_parameterized_references_hashable_and_compare_by_value(self, ref1, ref2, should_equal):
        assert (ref1 == ref2) is should_equal
        assert (ref2 == ref1) is should_equal
        assert len({ref1, ref2}) == (1 if should_equal else 2)
        if should_equal:
            assert hash(ref1) == hash(ref2)
