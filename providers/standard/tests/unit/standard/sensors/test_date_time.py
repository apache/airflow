#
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
import datetime
import json
import os
import time
from types import SimpleNamespace
from unittest.mock import patch

import pendulum
import pytest

from airflow import macros
from airflow.models.dag import DAG
from airflow.providers.standard.sensors.date_time import DateTimeSensor, DateTimeSensorAsync
from airflow.providers.standard.triggers.temporal import DateTimeTrigger
from airflow.serialization.serialized_objects import BaseSerialization

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS, timezone

DEFAULT_DATE = timezone.datetime(2015, 1, 1)


class TestDateTimeSensor:
    @classmethod
    def setup_class(cls):
        args = {"owner": "airflow", "start_date": DEFAULT_DATE}
        cls.dag = DAG("test_dag", schedule=None, default_args=args)

    @pytest.mark.parametrize(
        ("task_id", "target_time"),
        [
            ("valid_datetime", timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc)),
            ("valid_str", "20200706T210000+8"),
            ("jinja_str_is_accepted", "{{ ds }}"),
        ],
    )
    def test_target_time_stored_verbatim(self, task_id, target_time):
        """target_time is a template field, so __init__ must store it as-is without transformation."""
        op = DateTimeSensor(
            task_id=task_id,
            target_time=target_time,
            dag=self.dag,
        )
        assert op.target_time == target_time

    def test_invalid_input_rejected_after_rendering(self):
        op = DateTimeSensor(
            task_id="test",
            target_time=timezone.utcnow().time(),
            dag=self.dag,
        )
        with pytest.raises(TypeError):
            op.poke(None)

    @pytest.mark.parametrize(
        ("task_id", "target_time", "expected"),
        [
            (
                "poke_datetime",
                timezone.datetime(2020, 1, 1, 22, 59, tzinfo=timezone.utc),
                True,
            ),
            ("poke_str_extended", "2020-01-01T23:00:00.001+00:00", False),
            ("poke_str_basic_with_tz", "20200102T065959+8", True),
        ],
    )
    @patch(
        "airflow.providers.standard.sensors.date_time.timezone.utcnow",
        return_value=timezone.datetime(2020, 1, 1, 23, 0, tzinfo=timezone.utc),
        autospec=True,
    )
    def test_poke(self, mock_utcnow, task_id, target_time, expected):
        op = DateTimeSensor(task_id=task_id, target_time=target_time, dag=self.dag)
        assert op.poke(None) == expected

    @pytest.mark.parametrize(
        ("native", "target_time", "expected_type"),
        [
            (False, "2025-01-01T00:00:00+00:00", pendulum.DateTime),
            (True, "{{ data_interval_end }}", pendulum.DateTime),
            (False, pendulum.datetime(2025, 1, 1, tz="UTC"), pendulum.DateTime),
        ],
    )
    def test_moment(self, native, target_time, expected_type):
        dag = DAG(
            dag_id="moment_dag",
            start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
            schedule=None,
            render_template_as_native_obj=native,
        )

        sensor = DateTimeSensor(
            task_id="moment",
            target_time=target_time,
            dag=dag,
        )

        ctx = {
            "data_interval_end": pendulum.datetime(2025, 1, 1, tz="UTC"),
            "macros": macros,
            "dag": dag,
        }
        sensor.render_template_fields(ctx)

        assert isinstance(sensor._moment, expected_type)

    @patch(
        "airflow.providers.standard.sensors.date_time.timezone.utcnow",
        return_value=pendulum.datetime(2020, 1, 2, tz="UTC"),
        autospec=True,
    )
    def test_poke_with_natively_rendered_datetime(self, mock_utcnow):
        """poke handles a target_time that native rendering resolved to a datetime."""
        dag = DAG(
            dag_id="native_poke_dag",
            start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
            schedule=None,
            render_template_as_native_obj=True,
        )
        op = DateTimeSensor(task_id="native_poke", target_time="{{ data_interval_end }}", dag=dag)
        op.render_template_fields(
            {"data_interval_end": pendulum.datetime(2020, 1, 1, tz="UTC"), "macros": macros, "dag": dag}
        )
        assert isinstance(op.target_time, datetime.datetime)
        assert op.poke(None) is True

    @pytest.mark.asyncio
    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test only for AF >= 3.3")
    async def test_full_run_triggerer_path_templated_past_target_time(self):
        """Simulates the triggerer path: start_trigger_args carries the raw target_time, which
        the triggerer renders in place (never going through the worker's execute())."""
        dag = DAG(
            dag_id="full_run_triggerer_path_dag",
            start_date=pendulum.datetime(2020, 1, 1, tz="UTC"),
            schedule=None,
        )
        op = DateTimeSensorAsync(
            task_id="full_run_triggerer_path",
            target_time="{{ data_interval_end }}",
            start_from_trigger=True,
            dag=dag,
        )
        ctx = {"data_interval_end": pendulum.datetime(2020, 1, 1, tz="UTC")}

        trigger = DateTimeTrigger(**op.start_trigger_args.trigger_kwargs)
        trigger.task_instance = SimpleNamespace(task_id=op.task_id, task=op)
        trigger.render_template_fields(ctx)

        assert trigger.target_time == "2020-01-01 00:00:00+00:00"

        # Triggerer: run the trigger the task deferred to. The past moment fires immediately.
        event = await asyncio.wait_for(trigger.run().__anext__(), timeout=5)

        assert op.execute_complete(context=ctx, event=event.payload) is None

    def test_moment_localizes_naive_datetime(self):
        """A naive datetime target_time is localized to UTC via _moment (mirrors old isoformat())."""
        op = DateTimeSensor(task_id="naive", target_time=datetime.datetime(2020, 1, 1), dag=self.dag)
        assert op._moment == pendulum.datetime(2020, 1, 1, tz="UTC")

    def test_async_start_from_trigger_sets_trigger_kwargs(self):
        op = DateTimeSensorAsync(
            task_id="async",
            target_time="2020-01-01T00:00:00+00:00",
            start_from_trigger=True,
            dag=self.dag,
        )
        if AIRFLOW_V_3_3_PLUS:
            assert op.start_trigger_args.trigger_kwargs["target_time"] == "2020-01-01T00:00:00+00:00"
        else:
            assert op.start_trigger_args.trigger_kwargs["moment"] == pendulum.parse(
                "2020-01-01T00:00:00+00:00"
            )

    @pytest.mark.skipif(not hasattr(time, "tzset"), reason="Requires process timezone support")
    @pytest.mark.parametrize("process_timezone", ["Asia/Seoul", "America/New_York"])
    @pytest.mark.parametrize(
        ("target_time", "expected"),
        [
            (datetime.datetime(2030, 1, 1, 9), pendulum.datetime(2030, 1, 1, 9, tz="UTC")),
            ("2030-01-01T09:00:00", pendulum.datetime(2030, 1, 1, 9, tz="UTC")),
            (
                datetime.datetime(2030, 1, 1, 9, tzinfo=datetime.timezone(datetime.timedelta(hours=-2))),
                pendulum.datetime(2030, 1, 1, 11, tz="UTC"),
            ),
        ],
        ids=["naive-datetime", "naive-string", "aware-datetime"],
    )
    def test_start_from_trigger_preserves_deadline_after_serialization(
        self, process_timezone, target_time, expected
    ):
        try:
            with patch.dict(os.environ, {"TZ": process_timezone}):
                time.tzset()
                op = DateTimeSensorAsync(
                    task_id="async_serialized", target_time=target_time, start_from_trigger=True
                )
                encoded = BaseSerialization.serialize(op.start_trigger_args.trigger_kwargs)
                decoded = BaseSerialization.deserialize(json.loads(json.dumps(encoded)))
        finally:
            time.tzset()

        assert DateTimeTrigger(**decoded).moment == expected

    @pytest.mark.skipif(AIRFLOW_V_3_3_PLUS, reason="Test only for AF < 3.3")
    def test_async_start_from_trigger_skips_templated_target_time(self):
        with pytest.warns(UserWarning, match="requires Airflow >= 3.3"):
            op = DateTimeSensorAsync(
                task_id="async_templated",
                target_time="{{ data_interval_end }}",
                start_from_trigger=True,
                dag=self.dag,
            )

        assert op.start_from_trigger is False
        # The class attribute must be left alone, not replaced with a copy built from the raw template.
        assert op.start_trigger_args is DateTimeSensorAsync.start_trigger_args

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Test only for AF >= 3.3")
    def test_async_start_from_trigger_templated_target_time(self):
        op = DateTimeSensorAsync(
            task_id="async_templated",
            target_time="{{ data_interval_end }}",
            start_from_trigger=True,
            dag=self.dag,
        )

        assert op.start_from_trigger is True
        assert op.start_trigger_args.trigger_kwargs["target_time"] == "{{ data_interval_end }}"

    def test_start_trigger_args_are_not_shared_between_tasks(self):
        """Each task must carry its own trigger arguments.

        ``start_trigger_args`` is a class attribute, so assigning through it made every task
        built from this operator advertise the moment of whichever was constructed last.
        """
        first = DateTimeSensorAsync(
            task_id="first",
            target_time="2030-01-01T00:00:00+00:00",
            start_from_trigger=True,
            dag=self.dag,
        )
        second = DateTimeSensorAsync(
            task_id="second",
            target_time="2040-06-06T00:00:00+00:00",
            start_from_trigger=True,
            dag=self.dag,
        )

        assert first.start_trigger_args is not second.start_trigger_args
        if AIRFLOW_V_3_3_PLUS:
            assert first.start_trigger_args.trigger_kwargs["target_time"] == "2030-01-01T00:00:00+00:00"
            assert second.start_trigger_args.trigger_kwargs["target_time"] == "2040-06-06T00:00:00+00:00"
        else:
            assert first.start_trigger_args.trigger_kwargs["moment"] == pendulum.parse(
                "2030-01-01T00:00:00+00:00"
            )
            assert second.start_trigger_args.trigger_kwargs["moment"] == pendulum.parse(
                "2040-06-06T00:00:00+00:00"
            )

        # the class level template must survive untouched for the next task built from it
        assert DateTimeSensorAsync.start_trigger_args.trigger_kwargs == {
            "moment": "",
            "end_from_trigger": False,
        }
