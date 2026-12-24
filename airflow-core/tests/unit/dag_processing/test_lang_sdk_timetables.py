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
"""How the Dag processor stores the ``schedule`` a language SDK writes."""

from __future__ import annotations

import datetime
import selectors
import socket
import uuid
from pathlib import Path
from typing import Any, BinaryIO
from unittest.mock import MagicMock, patch

import pendulum
import pytest
from structlog.typing import FilteringBoundLogger

from airflow import settings
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.processor import DagFileParseRequest, DagFileParsingResult
from airflow.sdk import (
    DAG,
    BaseOperator,
    CronDataIntervalTimetable,
    CronTriggerTimetable,
    DeltaTriggerTimetable,
    EventsTimetable,
    MultipleCronTriggerTimetable,
)
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, OnceTimetable
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.serialization.encoders import encode_timetable
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from tests_common.test_utils.config import conf_vars

BUNDLE_NAME = "testing"
TIMETABLES = "airflow.timetables."


def _make_process() -> LangSDKDagFileProcessorProcess:
    return LangSDKDagFileProcessorProcess(
        id=uuid.uuid4(),
        pid=1,
        process=MagicMock(spec=PsutilTracker),
        logger_filehandle=MagicMock(spec=BinaryIO),
        stdin=MagicMock(spec=socket.socket),
        process_log=MagicMock(spec=FilteringBoundLogger),
        selector=MagicMock(spec=selectors.BaseSelector),
        bundle_name=BUNDLE_NAME,
        dag_file_rel_path="dag.native",
        listeners={},
        parse_request=DagFileParseRequest(
            file="/b/dag.native", bundle_path=Path("/b"), bundle_name=BUNDLE_NAME
        ),
    )


def _parse(*dags: LazyDeserializedDAG) -> LangSDKDagFileProcessorProcess:
    proc = _make_process()
    proc._handle_request(
        DagFileParsingResult(fileloc="/b/dag.native", serialized_dags=list(dags)),
        MagicMock(spec=FilteringBoundLogger),
        1,
    )
    return proc


def _python_data(dag_id: str, schedule: Any = None) -> dict[str, Any]:
    with DAG(dag_id, schedule=schedule) as dag:
        BaseOperator(task_id="produce")
    return DagSerialization.to_dict(dag)


def _stored(proc: LangSDKDagFileProcessorProcess, dag_id: str) -> dict[str, Any]:
    assert proc.parsing_result is not None
    [dag] = [dag for dag in proc.parsing_result.serialized_dags if dag.dag_id == dag_id]
    return dag.data["dag"]


def _timetable_envelope(path: str, **kwargs: Any) -> dict[str, Any]:
    return {"__type": f"{TIMETABLES}{path}", "__kwargs": kwargs}


def _scheduled(dag_id: str, timetable: Any, **dag_fields: Any) -> LazyDeserializedDAG:
    """Return a Dag whose ``timetable`` is *timetable*, as an SDK writes the schedule."""
    data = _python_data(dag_id)
    data["dag"].update({"timetable": timetable, **dag_fields})
    return LazyDeserializedDAG(data=data)


def _python_stored(dag_id: str, schedule: Any) -> dict[str, Any]:
    """Return what a Python Dag with *schedule* stores of itself."""
    return _python_data(dag_id, schedule)["dag"]


CRON = CronTriggerTimetable("0 5 * * *", timezone="UTC")


class TestBuildTimetables:
    @pytest.mark.parametrize("data_intervals", ["False", "True"])
    @pytest.mark.parametrize("schedule", [None, "@once", "@daily", "0 5 * * 1-5", "@weekly"])
    def test_a_schedule_string_is_stored_as_a_python_dag_stores_it(self, schedule, data_intervals):
        with conf_vars({("scheduler", "create_cron_data_intervals"): data_intervals}):
            expected = _python_stored("scheduled", schedule)["timetable"]

            proc = _parse(_scheduled("scheduled", schedule))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == expected

    def test_a_continuous_schedule_is_stored_as_a_python_dag_stores_it(self):
        dag = _scheduled("scheduled", "@continuous", max_active_runs=1)

        proc = _parse(dag)

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == encode_timetable(ContinuousTimetable())

    @pytest.mark.parametrize(
        ("timezone", "stored_timezone"),
        [("Europe/Amsterdam", "Europe/Amsterdam"), ("UTC", "UTC"), (3600, 3600), (0, "UTC")],
    )
    def test_the_timezone_of_the_dag_is_the_one_of_its_cron_expression(self, timezone, stored_timezone):
        with conf_vars({("scheduler", "create_cron_data_intervals"): "False"}):
            proc = _parse(_scheduled("scheduled", "@daily", timezone=timezone))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"]["__var"]["timezone"] == stored_timezone

    def test_a_dag_without_a_timezone_takes_the_one_of_the_config(self):
        dag = _scheduled("scheduled", "@daily")
        del dag.data["dag"]["timezone"]

        with patch.object(settings, "TIMEZONE", pendulum.timezone("Europe/Amsterdam")):
            proc = _parse(dag)

        assert _stored(proc, "scheduled")["timetable"]["__var"]["timezone"] == "Europe/Amsterdam"

    @pytest.mark.parametrize("timezone", ["Not/AZone", True, 1.5, []])
    def test_a_timezone_that_is_not_one_is_an_import_error_for_its_dag_only(self, timezone):
        bad = _scheduled("bad", "@daily", timezone=timezone)

        proc = _parse(bad, _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert proc.parsing_result.import_errors == {
            "dag.native": f"ValueError: Invalid timezone of the Dag: {timezone!r}"
        }

    @pytest.mark.parametrize(
        ("sent", "expected"),
        [
            pytest.param(
                _timetable_envelope("trigger.CronTriggerTimetable", expression="@daily", timezone="UTC"),
                CronTriggerTimetable("@daily", timezone="UTC"),
                id="cron trigger",
            ),
            pytest.param(
                _timetable_envelope(
                    "interval.CronDataIntervalTimetable", expression="@daily", timezone="UTC"
                ),
                CronDataIntervalTimetable("@daily", timezone="UTC"),
                id="cron data interval",
            ),
            pytest.param(
                _timetable_envelope("trigger.DeltaTriggerTimetable", delta=3600, interval=60),
                DeltaTriggerTimetable(datetime.timedelta(hours=1), interval=datetime.timedelta(minutes=1)),
                id="delta trigger",
            ),
            pytest.param(
                _timetable_envelope(
                    "trigger.MultipleCronTriggerTimetable", crons=["@daily", "@hourly"], timezone="UTC"
                ),
                MultipleCronTriggerTimetable("@daily", "@hourly", timezone="UTC"),
                id="multiple crons",
            ),
            pytest.param(
                _timetable_envelope(
                    "events.EventsTimetable",
                    event_dates=["2026-03-02T00:00:00Z", "2026-03-01T00:00:00+01:00"],
                ),
                EventsTimetable(
                    [
                        pendulum.datetime(2026, 3, 2, tz="UTC"),
                        pendulum.datetime(2026, 3, 1, tz="Europe/Paris"),
                    ]
                ),
                id="events",
            ),
            pytest.param(_timetable_envelope("simple.OnceTimetable"), OnceTimetable(), id="once"),
        ],
    )
    def test_a_built_in_timetable_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        python = _python_stored("scheduled", expected)["timetable"]

        proc = _parse(_scheduled("scheduled", sent))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "scheduled")["timetable"] == python

    def test_a_timetable_in_the_stored_form_is_left_as_it_is(self):
        stored = _python_stored("scheduled", CRON)["timetable"]
        legacy = {"__type": f"{TIMETABLES}simple.OnceTimetable", "__var": {}}

        proc = _parse(_scheduled("python", stored), _scheduled("legacy", legacy))

        assert proc.parsing_result.import_errors is None
        assert _stored(proc, "python")["timetable"] == stored
        assert _stored(proc, "legacy")["timetable"] == legacy

    def test_a_dag_that_has_no_timetable_is_still_refused(self):
        dag = _scheduled("scheduled", None)
        del dag.data["dag"]["timetable"]

        proc = _parse(dag)

        assert proc.parsing_result.serialized_dags == []
        assert "scheduled" in proc.parsing_result.import_errors["dag.native"]

    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(
                _timetable_envelope(
                    "trigger.CronTriggerTimetable", expression="@daily", timezone="UTC", other=1
                ),
                "ValueError: Invalid timetable at /timetable/__kwargs/other: Extra inputs are not permitted",
                id="unknown argument",
            ),
            pytest.param(
                _timetable_envelope("trigger.CronTriggerTimetable", expression="@daily"),
                "ValueError: Invalid timetable at /timetable/__kwargs/timezone: Field required",
                id="missing argument",
            ),
            pytest.param(
                _timetable_envelope("simple.AssetTriggeredTimetable", assets={}),
                "AssetTriggeredTimetable' is not a built-in timetable that a language SDK can send",
                id="asset timetable",
            ),
        ],
    )
    def test_a_timetable_that_cannot_be_built_is_an_import_error_for_its_dag_only(self, sent, message):
        proc = _parse(_scheduled("bad", sent), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert message in proc.parsing_result.import_errors["dag.native"]

    @pytest.mark.parametrize("schedule", ["not a cron", "", "  ", "61 * * * *"])
    def test_a_cron_expression_that_is_not_one_is_an_import_error_for_its_dag_only(self, schedule):
        proc = _parse(_scheduled("bad", schedule), _scheduled("good", "@daily"))

        assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["good"]
        assert "has an invalid timetable" in proc.parsing_result.import_errors["dag.native"]

    def test_a_delta_that_is_not_positive_is_an_import_error(self):
        sent = _timetable_envelope("interval.DeltaDataIntervalTimetable", delta=0)

        proc = _parse(_scheduled("bad", sent))

        assert "schedule interval must be positive" in proc.parsing_result.import_errors["dag.native"]
