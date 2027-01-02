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
from unittest import mock

import pendulum
import pytest

from airflow.providers.common.compat.sdk import timezone
from airflow.providers.standard.triggers.temporal import DateTimeTrigger, TimeDeltaTrigger, TimeOfDayTrigger
from airflow.triggers.base import TriggerEvent
from airflow.utils.state import TaskInstanceState

# Bound at import time so tests patching ``temporal.timezone.utcnow`` still read a real clock here.
utcnow = timezone.utcnow


def test_input_validation():
    """
    Tests that the DateTimeTrigger validates input to moment arg, it should only accept datetime.
    """
    with pytest.raises(TypeError, match="Expected datetime.datetime type for moment. Got <class 'str'>"):
        DateTimeTrigger("2012-01-01T03:03:03+00:00")


def test_input_exactly_one_time():
    with pytest.raises(TypeError, match="DateTimeTrigger requires exactly one of 'moment' or 'target_time'"):
        DateTimeTrigger(moment="2012-01-01T03:03:03+00:00", target_time="2012-01-01T03:03:03+00:00")


def test_input_validation_tz():
    """
    Tests that the DateTimeTrigger validates input to moment arg, it shouldn't accept naive datetime.
    """

    moment = datetime.datetime(2013, 3, 31, 0, 59, 59)
    with pytest.raises(ValueError, match="You cannot pass naive datetimes"):
        DateTimeTrigger(moment)


def test_target_time_resolves_to_utc_moment():
    """
    Tests that target_time as a naive or aware string or datetime resolves to a UTC moment
    """

    target_time = datetime.datetime(2020, 1, 1, 0, 0, 0)

    assert DateTimeTrigger(target_time=target_time).moment == datetime.datetime(
        2020, 1, 1, 0, 0, 0, tzinfo=datetime.UTC
    )

    tz = datetime.timezone(datetime.timedelta(hours=-2))
    target_time = datetime.datetime(2020, 1, 1, 0, 0, 0, tzinfo=tz)

    assert DateTimeTrigger(target_time=target_time).moment == datetime.datetime(
        2020, 1, 1, 2, 0, 0, tzinfo=datetime.UTC
    )

    target_time = "2020-01-01T00:00:00"

    assert DateTimeTrigger(target_time=target_time).moment == datetime.datetime(
        2020, 1, 1, 0, 0, 0, tzinfo=datetime.UTC
    )

    target_time = "2020-01-01T00:00:00-02:00"

    assert DateTimeTrigger(target_time=target_time).moment == datetime.datetime(
        2020, 1, 1, 2, 0, 0, tzinfo=datetime.UTC
    )


def test_datetime_trigger_serialization():
    """
    Tests that the DateTimeTrigger correctly serializes its arguments
    and classpath.
    """
    moment = pendulum.instance(datetime.datetime(2020, 4, 1, 13, 0), pendulum.UTC)
    trigger = DateTimeTrigger(moment)
    classpath, kwargs = trigger.serialize()
    assert classpath == "airflow.providers.standard.triggers.temporal.DateTimeTrigger"
    assert kwargs == {"moment": moment, "end_from_trigger": False}

    moment = pendulum.instance(datetime.datetime(2020, 4, 1, 13, 0), pendulum.UTC)
    trigger = DateTimeTrigger(target_time=moment)
    classpath, kwargs = trigger.serialize()
    assert classpath == "airflow.providers.standard.triggers.temporal.DateTimeTrigger"
    assert kwargs == {"target_time": moment, "end_from_trigger": False}


def test_timedelta_trigger_serialization():
    """
    Tests that the TimeDeltaTrigger correctly serializes its arguments
    and classpath (it turns into a DateTimeTrigger).
    """
    trigger = TimeDeltaTrigger(datetime.timedelta(seconds=10))
    expected_moment = timezone.utcnow() + datetime.timedelta(seconds=10)
    classpath, kwargs = trigger.serialize()
    assert classpath == "airflow.providers.standard.triggers.temporal.DateTimeTrigger"
    # We need to allow for a little time difference to avoid this test being
    # flaky if it runs over the boundary of a single second
    assert -2 < (kwargs["moment"] - expected_moment).total_seconds() < 2


@pytest.mark.parametrize(
    ("tz", "end_from_trigger"),
    [
        (pendulum.timezone("UTC"), True),
        (pendulum.timezone("UTC"), False),  # only really need to test one
        (pendulum.timezone("Europe/Paris"), True),
        (pendulum.timezone("America/Toronto"), True),
    ],
)
@pytest.mark.asyncio
async def test_datetime_trigger_timing_airflow_2_10_plus(tz, end_from_trigger):
    """
    Tests that the DateTimeTrigger only goes off on or after the appropriate
    time.
    """
    past_moment = pendulum.instance((timezone.utcnow() - datetime.timedelta(seconds=60)).astimezone(tz))
    future_moment = pendulum.instance((timezone.utcnow() + datetime.timedelta(seconds=60)).astimezone(tz))

    # Create a task that runs the trigger for a short time then cancels it
    trigger = DateTimeTrigger(future_moment, end_from_trigger=end_from_trigger)
    trigger_task = asyncio.create_task(trigger.run().__anext__())
    await asyncio.sleep(0.5)

    # It should not have produced a result
    assert trigger_task.done() is False
    trigger_task.cancel()

    # Now, make one waiting for en event in the past and do it again
    trigger = DateTimeTrigger(past_moment, end_from_trigger=end_from_trigger)
    trigger_task = asyncio.create_task(trigger.run().__anext__())
    await asyncio.sleep(0.5)

    assert trigger_task.done() is True
    result = trigger_task.result()
    assert isinstance(result, TriggerEvent)
    expected_payload = TaskInstanceState.SUCCESS if end_from_trigger else past_moment
    assert result.payload == expected_payload


@mock.patch("airflow.providers.standard.triggers.temporal.timezone.utcnow", autospec=True)
@mock.patch("airflow.providers.standard.triggers.temporal.asyncio.sleep", autospec=True)
@pytest.mark.asyncio
async def test_datetime_trigger_mocked(mock_sleep, mock_utcnow):
    """
    Tests DateTimeTrigger with time and asyncio mocks
    """
    start_moment = utcnow()
    trigger_moment = start_moment + datetime.timedelta(seconds=30)

    # returns the mock 'current time'. The first 3 calls report the initial time
    mock_utcnow.side_effect = [
        start_moment,
        start_moment,
        start_moment,
        start_moment + datetime.timedelta(seconds=20),
        start_moment + datetime.timedelta(seconds=25),
        start_moment + datetime.timedelta(seconds=30),
    ]

    trigger = DateTimeTrigger(trigger_moment)
    gen = trigger.run()
    trigger_task = asyncio.create_task(gen.__anext__())
    await trigger_task
    mock_sleep.assert_awaited()
    assert mock_sleep.await_count == 2
    assert trigger_task.done() is True
    result = trigger_task.result()
    assert isinstance(result, TriggerEvent)
    assert result.payload == trigger_moment


def test_time_of_day_trigger_resolves_today_in_timezone():
    """The moment is today at the target time in the given timezone, in UTC."""
    trigger = TimeOfDayTrigger(target_time="10:00:00", tz="Asia/Singapore")
    today = pendulum.now("Asia/Singapore").date()
    expected = pendulum.datetime(today.year, today.month, today.day, 10, 0, tz="Asia/Singapore").in_timezone(
        "UTC"
    )
    assert trigger.moment == expected
    # Resolved once: a second read returns the same moment.
    assert trigger.moment == expected


def test_time_of_day_trigger_fixed_offset_timezone():
    trigger = TimeOfDayTrigger(target_time=datetime.time(9, 0), tz=8 * 3600)
    today = pendulum.now(pendulum.FixedTimezone(8 * 3600)).date()
    expected = pendulum.datetime(
        today.year, today.month, today.day, 9, 0, tz=pendulum.FixedTimezone(8 * 3600)
    ).in_timezone("UTC")
    assert trigger.moment == expected


def test_time_of_day_trigger_serialization():
    """Before resolution the wall-clock time round-trips; after, the moment does.

    Persisting the resolved moment stops a trigger reconstructed after
    midnight from moving the wait to the next day.
    """
    trigger = TimeOfDayTrigger(target_time="23:30:00", tz="Europe/Paris", end_from_trigger=True)
    classpath, kwargs = trigger.serialize()
    assert classpath == "airflow.providers.standard.triggers.temporal.TimeOfDayTrigger"
    assert kwargs == {"target_time": "23:30:00", "tz": "Europe/Paris", "end_from_trigger": True}
    assert TimeOfDayTrigger(**kwargs).moment == trigger.moment

    classpath, kwargs = trigger.serialize()
    assert kwargs == {"moment": trigger.moment, "end_from_trigger": True}
    assert TimeOfDayTrigger(**kwargs).moment == trigger.moment


def test_time_of_day_trigger_validation():
    with pytest.raises(TypeError, match="exactly one of 'target_time' or 'moment'"):
        TimeOfDayTrigger()
    with pytest.raises(TypeError, match="exactly one of 'target_time' or 'moment'"):
        TimeOfDayTrigger(target_time="10:00:00", moment=pendulum.datetime(2020, 1, 1, tz="UTC"))
    with pytest.raises(ValueError, match="You cannot pass naive datetimes"):
        TimeOfDayTrigger(moment=datetime.datetime(2020, 1, 1, 10, 0))
