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

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from unittest import mock

import pendulum
import pytest
from task_sdk.definitions.test_callback import TEST_CALLBACK_KWARGS, TEST_CALLBACK_PATH, UNIMPORTABLE_DOT_PATH

from airflow.sdk.definitions.callback import AsyncCallback, SyncCallback
from airflow.sdk.definitions.deadline import (
    BaseDeadlineReference,
    DagRunQueuedAtDeadline,
    DeadlineAlert,
    DeadlineReference,
    VariableInterval,
)
from airflow.sdk.definitions.variable import Variable
from airflow.sdk.exceptions import AirflowRuntimeError, RemovedInAirflow4Warning

DAG_ID = "dag_id_1"
RUN_ID = 1
DEFAULT_DATE = datetime(2025, 6, 26)

REFERENCE_TYPES = [
    pytest.param(DeadlineReference.DAGRUN_LOGICAL_DATE, id="logical_date"),
    pytest.param(DeadlineReference.DAGRUN_QUEUED_AT, id="queued_at"),
    pytest.param(DeadlineReference.FIXED_DATETIME(DEFAULT_DATE), id="fixed_deadline"),
    pytest.param(DeadlineReference.AVERAGE_RUNTIME, id="average_runtime"),
]


TEST_DEADLINE_CALLBACK = AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS)


class TestDeadlineAlert:
    class SubclassedCallback(SyncCallback):
        """Stand-in for a Dag author's own Callback subclass, which DeadlineAlert must reject."""

        ...

    @pytest.mark.parametrize(
        ("test_alert", "should_equal"),
        [
            pytest.param(
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_QUEUED_AT,
                    interval=timedelta(hours=1),
                    callback=TEST_DEADLINE_CALLBACK,
                ),
                True,
                id="same_alert",
            ),
            pytest.param(
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                    interval=timedelta(hours=1),
                    callback=TEST_DEADLINE_CALLBACK,
                ),
                False,
                id="different_reference",
            ),
            pytest.param(
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_QUEUED_AT,
                    interval=timedelta(hours=2),
                    callback=TEST_DEADLINE_CALLBACK,
                ),
                False,
                id="different_interval",
            ),
            pytest.param(
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_QUEUED_AT,
                    interval=timedelta(hours=1),
                    callback=AsyncCallback(UNIMPORTABLE_DOT_PATH, kwargs=TEST_CALLBACK_KWARGS),
                ),
                False,
                id="different_callback",
            ),
            pytest.param(
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_QUEUED_AT,
                    interval=timedelta(hours=1),
                    callback=AsyncCallback(TEST_CALLBACK_PATH, kwargs={"arg2": "value2"}),
                ),
                False,
                id="different_kwargs",
            ),
            pytest.param("not a DeadlineAlert", False, id="non_deadline_alert"),
        ],
    )
    def test_deadline_alert_equality(self, test_alert, should_equal):
        base_alert = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )

        assert (base_alert == test_alert) == should_equal

    def test_deadline_alert_hash(self):
        std_interval = timedelta(hours=1)
        std_callback = TEST_CALLBACK_PATH
        std_kwargs = TEST_CALLBACK_KWARGS

        alert1 = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=std_interval,
            callback=AsyncCallback(std_callback, kwargs=std_kwargs),
        )
        alert2 = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=std_interval,
            callback=AsyncCallback(std_callback, kwargs=std_kwargs),
        )

        assert hash(alert1) == hash(alert1)
        assert hash(alert1) == hash(alert2)

    def test_deadline_alert_in_set(self):
        std_interval = timedelta(hours=1)
        std_callback = TEST_CALLBACK_PATH
        std_kwargs = TEST_CALLBACK_KWARGS

        alert1 = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=std_interval,
            callback=AsyncCallback(std_callback, kwargs=std_kwargs),
        )
        alert2 = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=std_interval,
            callback=AsyncCallback(std_callback, kwargs=std_kwargs),
        )

        alert_set = {alert1, alert2}
        assert len(alert_set) == 1

    @pytest.mark.parametrize(
        ("ref1", "ref2", "should_equal"),
        [
            pytest.param(
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE),
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE),
                True,
                id="fixed_datetime_same",
            ),
            pytest.param(
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE),
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE + timedelta(hours=1)),
                False,
                id="fixed_datetime_different",
            ),
            pytest.param(
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=5),
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=5),
                True,
                id="average_runtime_same",
            ),
            pytest.param(
                DeadlineReference.AVERAGE_RUNTIME(max_runs=5),
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10),
                False,
                id="average_runtime_different_max_runs",
            ),
            pytest.param(
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=2),
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=5),
                False,
                id="average_runtime_different_min_runs",
            ),
        ],
    )
    def test_deadline_alert_equality_and_hash_with_parameterized_references(self, ref1, ref2, should_equal):
        alert1 = DeadlineAlert(
            reference=ref1,
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )
        alert2 = DeadlineAlert(
            reference=ref2,
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )

        assert (alert1 == alert2) is should_equal
        assert (alert2 == alert1) is should_equal
        assert len({alert1, alert2}) == (1 if should_equal else 2)
        if should_equal:
            assert hash(alert1) == hash(alert2)

    def test_deadline_alert_equality_is_symmetric_for_reference_subclasses(self):
        class SubQueuedAtDeadline(DagRunQueuedAtDeadline):
            pass

        base_alert = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )
        sub_alert = DeadlineAlert(
            reference=SubQueuedAtDeadline(),
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )

        assert sub_alert != base_alert
        assert base_alert != sub_alert
        assert len({base_alert, sub_alert}) == 2

    def test_deadline_alert_with_unhashable_custom_dataclass_reference(self):
        @dataclass
        class CustomOffsetDeadline(BaseDeadlineReference):
            offset_minutes: int = 5

        alert1 = DeadlineAlert(
            reference=CustomOffsetDeadline(5),
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )
        alert2 = DeadlineAlert(
            reference=CustomOffsetDeadline(5),
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )
        alert3 = DeadlineAlert(
            reference=CustomOffsetDeadline(10),
            interval=timedelta(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )

        assert alert1 == alert2
        assert hash(alert1) == hash(alert2)
        assert alert1 != alert3
        assert len({alert1, alert2, alert3}) == 2

    @pytest.mark.parametrize(
        ("test_callback", "expected_name", "expected_pass"),
        [
            pytest.param(
                SyncCallback(TEST_CALLBACK_PATH),
                "SyncCallback",
                True,
                id="sync_callback_passes",
            ),
            pytest.param(
                AsyncCallback(TEST_CALLBACK_PATH),
                "AsyncCallback",
                True,
                id="async_callback_passes",
            ),
            pytest.param(
                type(TEST_CALLBACK_PATH),
                "type",
                False,
                id="non_callback_callable_fails",
            ),
            pytest.param(
                SubclassedCallback(TEST_CALLBACK_PATH),
                "SubclassedCallback",
                False,
                id="subclassed_callback_fails",
            ),
            pytest.param(
                "not_a_callback",
                "str",
                False,
                id="non_callback_fails",
            ),
            pytest.param(
                None,
                "NoneType",
                False,
                id="can_not_be_none",
            ),
        ],
    )
    def test_deadline_init_callback_type_checks(self, test_callback, expected_name, expected_pass):
        if expected_pass:
            alert = DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(hours=1),
                callback=test_callback,
            )

            assert alert.callback is test_callback
            assert type(alert.callback).__name__ == expected_name
        else:
            with pytest.raises(
                ValueError,
                match=f"Callbacks must be `AsyncCallback` or `SyncCallback`, received {expected_name}",
            ):
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_QUEUED_AT,
                    interval=timedelta(hours=1),
                    callback=test_callback,
                )

    @pytest.mark.parametrize(
        ("test_interval", "expected_name", "expected_pass"),
        [
            pytest.param(timedelta(1), "timedelta", True, id="positive_timedelta_passes"),
            pytest.param(timedelta(-1), "timedelta", True, id="negative_timedelta_passes"),
            pytest.param(timedelta(0), "timedelta", True, id="zero_timedelta_passes"),
            pytest.param(VariableInterval("var"), "VariableInterval", True, id="VariableInterval_passes"),
            pytest.param(True, "bool", False, id="bool_fails"),
            pytest.param("str", "str", False, id="string_fails"),
            pytest.param(None, "NoneType", False, id="can_not_be_none"),
        ],
    )
    def test_deadline_init_interval_type_checks(self, test_interval, expected_name, expected_pass):
        if expected_pass:
            alert = DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=test_interval,
                callback=TEST_DEADLINE_CALLBACK,
            )

            assert alert.interval == test_interval
            assert type(alert.interval).__name__ == expected_name
        else:
            with pytest.raises(
                ValueError,
                match=f"Interval must be a `timedelta` or a `VariableInterval`, received {expected_name}",
            ):
                DeadlineAlert(
                    reference=DeadlineReference.DAGRUN_QUEUED_AT,
                    interval=test_interval,
                    callback=TEST_DEADLINE_CALLBACK,
                )

    @pytest.mark.parametrize(
        ("test_interval", "expected"),
        [
            pytest.param(3600, timedelta(seconds=3600), id="positive_int"),
            pytest.param(-5, timedelta(seconds=-5), id="negative_int"),
            pytest.param(0, timedelta(0), id="zero"),
            pytest.param(0.1, timedelta(seconds=0.1), id="float"),
        ],
    )
    def test_deadline_init_number_interval_is_deprecated_not_rejected(self, test_interval, expected):
        """A bare number was never a documented interval type, but it parses today, so it is warned about."""
        with pytest.warns(
            RemovedInAirflow4Warning, match="Passing a number as a deadline interval is deprecated"
        ):
            alert = DeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=test_interval,
                callback=TEST_DEADLINE_CALLBACK,
            )

        assert alert.interval == expected
        assert type(alert.interval) is timedelta

    def test_deadline_init_normalizes_timedelta_subclass(self):
        """``pendulum.duration()`` has no serializer of its own, so it is flattened to a ``timedelta``.

        Without this it passes the isinstance check and then fails much later in serde, which
        dispatches on qualified class name and registers only ``datetime.timedelta``.
        """
        alert = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=pendulum.duration(hours=1),
            callback=TEST_DEADLINE_CALLBACK,
        )

        assert alert.interval == timedelta(hours=1)
        assert type(alert.interval) is timedelta


class TestDeadlineReference:
    @pytest.mark.parametrize(
        ("ref1", "ref2", "should_equal"),
        [
            pytest.param(
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE),
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE),
                True,
                id="fixed_datetime_same",
            ),
            pytest.param(
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE),
                DeadlineReference.FIXED_DATETIME(DEFAULT_DATE + timedelta(hours=1)),
                False,
                id="fixed_datetime_different",
            ),
            pytest.param(
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=5),
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=5),
                True,
                id="average_runtime_same",
            ),
            pytest.param(
                DeadlineReference.AVERAGE_RUNTIME(max_runs=5),
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10),
                False,
                id="average_runtime_different_max_runs",
            ),
            pytest.param(
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=2),
                DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=5),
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

        interval = VariableInterval(key="test_interval")

        with pytest.warns(DeprecationWarning, match="VariableInterval.resolve"):
            assert interval.resolve() == expected

    @pytest.mark.parametrize(
        ("value", "raise_runtime", "match"),
        [
            (None, True, "not found"),
            ("abc", False, "must be an integer"),
            ("", False, "must be an integer"),
        ],
    )
    def test_resolve_invalid(self, mocker, value, raise_runtime, match):
        if raise_runtime:
            mock_err = mock.Mock()
            mock_err.error.value = "MISSING"
            mock_err.detail = "missing"

            mocker.patch.object(
                Variable,
                "get",
                side_effect=AirflowRuntimeError(mock_err),
            )
        else:
            mocker.patch.object(Variable, "get", return_value=value)

        interval = VariableInterval(key="test_interval")

        with pytest.warns(DeprecationWarning, match="VariableInterval.resolve"):
            with pytest.raises(ValueError, match=match):
                interval.resolve()


async def _async_noop():
    pass


class TestAssetDeadline:
    def test_valid_cron_and_interval(self):
        from airflow.sdk import Asset, AssetDeadline, AsyncCallback, PartitionedAssetTimetable

        cb = AsyncCallback(_async_noop)
        resolve_cb = AsyncCallback(_async_noop)
        cron_dl = AssetDeadline(cron="0 9 * * *", callback=cb, on_resolve=resolve_cb, name="morning_sla")
        assert cron_dl.cron == "0 9 * * *"
        assert cron_dl.interval is None
        assert cron_dl.on_resolve == resolve_cb
        assert cron_dl.name == "morning_sla"

        interval_dl = AssetDeadline(interval=timedelta(hours=6), callback=cb)
        assert interval_dl.interval == timedelta(hours=6)
        assert interval_dl.cron is None

        asset = Asset("orders_daily", deadline=cron_dl)
        assert asset.deadline == cron_dl

        timetable = PartitionedAssetTimetable(assets=asset, run_deadline=interval_dl)
        assert timetable.run_deadline == interval_dl

    @pytest.mark.parametrize(
        ("kwargs", "match"),
        [
            ({}, "requires exactly one of 'cron' or 'interval'"),
            (
                {"cron": "0 9 * * *", "interval": timedelta(hours=1)},
                "requires exactly one of 'cron' or 'interval'",
            ),
            ({"cron": "not-a-cron"}, "Invalid cron expression"),
            ({"cron": "   "}, "Invalid cron expression"),
            ({"cron": "0 0 30 2 *"}, "never fires"),
            ({"interval": timedelta(0)}, "positive timedelta"),
            ({"interval": timedelta(hours=-2)}, "positive timedelta"),
            ({"interval": "1h"}, "Interval must be a `timedelta`"),
        ],
    )
    def test_validation_errors(self, kwargs, match):
        from airflow.sdk import AssetDeadline, AsyncCallback

        cb = AsyncCallback(_async_noop)
        with pytest.raises(ValueError, match=match):
            AssetDeadline(callback=cb, **kwargs)

    @pytest.mark.parametrize(
        "bad_callback",
        [
            pytest.param(lambda: None, id="callable"),
            pytest.param("sync_cb", id="sync_callback"),
        ],
    )
    def test_invalid_callback_rejected(self, bad_callback: Any):
        from airflow.sdk import AssetDeadline, AsyncCallback, SyncCallback

        cb: Any = SyncCallback(lambda: None) if bad_callback == "sync_cb" else bad_callback
        with pytest.raises(ValueError, match="AssetDeadline callback must be `AsyncCallback`"):
            AssetDeadline(cron="0 9 * * *", callback=cb)

        valid_cb = AsyncCallback(_async_noop)
        with pytest.raises(ValueError, match="AssetDeadline resolution callback must be `AsyncCallback`"):
            AssetDeadline(cron="0 9 * * *", callback=valid_cb, on_resolve=cb)

    def test_deduplication_equality_and_hash(self):
        from airflow.sdk import AssetDeadline, AsyncCallback

        cb1 = AsyncCallback(_async_noop)
        cb2 = AsyncCallback(_async_noop)
        d1 = AssetDeadline(cron="0 9 * * *", callback=cb1, name="producer_name")
        d2 = AssetDeadline(cron="0 9 * * *", callback=cb1, name="consumer_alias")
        d3 = AssetDeadline(cron="0 10 * * *", callback=cb2)

        assert d1 == d2
        assert len({d1, d2, d3}) == 2
