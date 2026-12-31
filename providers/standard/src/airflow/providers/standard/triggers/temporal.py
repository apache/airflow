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
from collections.abc import AsyncIterator
from typing import Any

import pendulum

from airflow.providers.common.compat.sdk import timezone
from airflow.triggers.base import BaseTrigger, TaskSuccessEvent, TriggerEvent


class DateTimeTrigger(BaseTrigger):
    """
    Trigger based on a datetime.

    Pass either ``moment`` (a tz-aware datetime) or ``target_time`` (a string, possibly a Jinja
    template, or a datetime). With ``start_from_trigger``, the operator lists ``target_time`` in its
    own ``template_fields`` and puts it in ``start_trigger_args.trigger_kwargs``, so the triggerer
    renders it in place before ``run()``; it is then parsed into ``moment`` on first use.

    :param moment: when to yield event
    :param target_time: raw (possibly templated) datetime string, an alternative to ``moment``
    :param end_from_trigger: whether the trigger should mark the task successful after time condition
        reached or resume the task after time condition reached.
    """

    def __init__(
        self,
        moment: datetime.datetime | None = None,
        *,
        target_time: datetime.datetime | str | None = None,
        end_from_trigger: bool = False,
    ) -> None:
        super().__init__()
        if (moment is None) == (target_time is None):
            raise TypeError("DateTimeTrigger requires exactly one of 'moment' or 'target_time'")
        self.target_time = target_time
        self._moment: pendulum.DateTime | None = None
        if moment is not None:
            if not isinstance(moment, datetime.datetime):
                raise TypeError(f"Expected datetime.datetime type for moment. Got {type(moment)}")
            # Make sure it's in UTC
            if moment.tzinfo is None:
                raise ValueError("You cannot pass naive datetimes")
            self._moment = timezone.convert_to_utc(moment)
        self.end_from_trigger = end_from_trigger

    @property
    def moment(self) -> pendulum.DateTime:
        if self._moment is None:
            # Resolved lazily: by now the triggerer has rendered target_time in place.
            target_time: Any = self.target_time
            if isinstance(target_time, datetime.datetime):
                target_time = target_time.isoformat()
            if not isinstance(target_time, str) or not target_time:
                raise TypeError("DateTimeTrigger has neither a 'moment' nor a usable 'target_time'")
            self._moment = timezone.convert_to_utc(timezone.parse(target_time))
        return self._moment

    def serialize(self) -> tuple[str, dict[str, Any]]:
        if self._moment is None:
            kwargs: dict[str, Any] = {"target_time": self.target_time}
        else:
            kwargs = {"moment": self._moment}
        kwargs["end_from_trigger"] = self.end_from_trigger
        return ("airflow.providers.standard.triggers.temporal.DateTimeTrigger", kwargs)

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """
        Loop until the relevant time is met.

        We do have a two-phase delay to save some cycles, but sleeping is so
        cheap anyway that it's pretty loose. We also don't just sleep for
        "the number of seconds until the time" in case the system clock changes
        unexpectedly, or handles a DST change poorly.
        """
        # Sleep in successively smaller increments starting from 1 hour down to 10 seconds at a time
        self.log.info("trigger starting")
        for step in 3600, 60, 10:
            seconds_remaining = (self.moment - pendulum.instance(timezone.utcnow())).total_seconds()
            while seconds_remaining > 2 * step:
                self.log.info("%d seconds remaining; sleeping %s seconds", seconds_remaining, step)
                await asyncio.sleep(step)
                seconds_remaining = (self.moment - pendulum.instance(timezone.utcnow())).total_seconds()
        # Sleep a second at a time otherwise
        while self.moment > pendulum.instance(timezone.utcnow()):
            self.log.info("sleeping 1 second...")
            await asyncio.sleep(1)
        if self.end_from_trigger:
            self.log.info("Sensor time condition reached; marking task successful and exiting")
            yield TaskSuccessEvent()
        else:
            self.log.info("yielding event with payload %r", self.moment)
            yield TriggerEvent(self.moment)


class TimeDeltaTrigger(DateTimeTrigger):
    """
    Create DateTimeTriggers based on delays.

    Subclass to create DateTimeTriggers based on time delays rather
    than exact moments.

    While this is its own distinct class here, it will serialise to a
    DateTimeTrigger class, since they're operationally the same.

    :param delta: how long to wait
    :param end_from_trigger: whether the trigger should mark the task successful after time condition
        reached or resume the task after time condition reached.
    """

    def __init__(self, delta: datetime.timedelta, *, end_from_trigger: bool = False) -> None:
        super().__init__(moment=timezone.utcnow() + delta, end_from_trigger=end_from_trigger)


def encode_timezone(tz: datetime.tzinfo) -> str | int:
    """
    Encode a timezone as a JSON-serializable value for ``start_trigger_args``.

    Named timezones keep their name so DST rules survive; fixed offsets keep
    their offset in seconds. UTC is special-cased to its name, mirroring
    ``airflow.serialization.encoders.encode_timezone``.
    """
    if isinstance(tz, pendulum.FixedTimezone):
        return "UTC" if tz.offset == 0 else tz.offset
    name = getattr(tz, "name", None) or getattr(tz, "key", None) or getattr(tz, "zone", None)
    if isinstance(name, str) and name:
        return name
    offset = tz.utcoffset(None)
    if offset is not None:
        seconds = int(offset.total_seconds())
        return "UTC" if seconds == 0 else seconds
    return str(tz)


def decode_timezone(value: str | int) -> datetime.tzinfo:
    """Inverse of :func:`encode_timezone`."""
    if isinstance(value, int):
        return pendulum.FixedTimezone(value)
    return pendulum.timezone(value)


def resolve_time_of_day(target_time: datetime.time, tz: datetime.tzinfo) -> pendulum.DateTime:
    """
    Resolve a time of day to today's occurrence in ``tz``, returned in UTC.

    "Today" is the current date in ``tz`` at call time, so callers must call
    this when the wait starts (task execution or trigger start), not when a
    Dag file is parsed.
    """
    aware_time = timezone.coerce_datetime(
        datetime.datetime.combine(datetime.datetime.now(tz), target_time, tz)
    )
    return timezone.convert_to_utc(aware_time)


class TimeOfDayTrigger(DateTimeTrigger):
    """
    Trigger that waits until a time of day, resolved when the trigger starts.

    Unlike ``DateTimeTrigger``, the moment is not known when the Dag is
    parsed: only the wall-clock ``target_time`` and its timezone are stored,
    so serializing the Dag does not bake in the parse date. The concrete
    moment is resolved on first use in the triggerer, and ``serialize()``
    then persists that moment so a trigger reconstructed after midnight
    does not move the wait to the next day.

    :param target_time: time of day to wait for, as a ``datetime.time`` or its
        ISO-format string
    :param tz: timezone the time of day is in, as encoded by
        :func:`encode_timezone` (a name such as ``"Europe/Paris"``, ``"UTC"``,
        or a fixed offset in seconds)
    :param moment: an already-resolved moment, as persisted by ``serialize()``
    :param end_from_trigger: whether the trigger should mark the task successful after time condition
        reached or resume the task after time condition reached.
    """

    def __init__(
        self,
        *,
        target_time: datetime.time | str | None = None,
        tz: str | int = "UTC",
        moment: datetime.datetime | None = None,
        end_from_trigger: bool = False,
    ) -> None:
        BaseTrigger.__init__(self)
        if (moment is None) == (target_time is None):
            raise TypeError("TimeOfDayTrigger requires exactly one of 'target_time' or 'moment'")
        self.target_time = target_time
        self.tz = tz
        self.end_from_trigger = end_from_trigger
        self._moment: pendulum.DateTime | None = None
        if moment is not None:
            if not isinstance(moment, datetime.datetime):
                raise TypeError(f"Expected datetime.datetime type for moment. Got {type(moment)}")
            if moment.tzinfo is None:
                raise ValueError("You cannot pass naive datetimes")
            self._moment = timezone.convert_to_utc(moment)

    @property
    def moment(self) -> pendulum.DateTime:  # type: ignore[override]
        if self._moment is None:
            target_time = self.target_time
            if isinstance(target_time, str):
                target_time = datetime.time.fromisoformat(target_time)
            if not isinstance(target_time, datetime.time):
                raise TypeError(
                    f"Expected datetime.time or str type for target_time. Got {type(target_time)}"
                )
            self._moment = resolve_time_of_day(target_time, decode_timezone(self.tz))
        return self._moment

    def serialize(self) -> tuple[str, dict[str, Any]]:
        if self._moment is None:
            kwargs: dict[str, Any] = {"target_time": self.target_time, "tz": self.tz}
        else:
            kwargs = {"moment": self._moment}
        kwargs["end_from_trigger"] = self.end_from_trigger
        return ("airflow.providers.standard.triggers.temporal.TimeOfDayTrigger", kwargs)
