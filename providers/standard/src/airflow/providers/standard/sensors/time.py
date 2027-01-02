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

import dataclasses
import datetime
import warnings
from typing import TYPE_CHECKING, Any

import pendulum

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import BaseSensorOperator, conf, timezone
from airflow.providers.standard.triggers.temporal import (
    DateTimeTrigger,
    encode_timezone,
    resolve_time_of_day,
)
from airflow.triggers.base import StartTriggerArgs

if TYPE_CHECKING:
    from airflow.sdk import Context


class TimeSensor(BaseSensorOperator):
    """
    Waits until the specified time of the day.

    The target is the specified time on the current date in the Dag's
    timezone, resolved when the task runs (or when the trigger starts, with
    ``start_from_trigger``), not when the Dag file is parsed.

    :param target_time: time after which the job succeeds
    :param deferrable: whether to defer execution
    :param start_from_trigger: start the task directly from the triggerer
        without going into the worker
    :param end_from_trigger: end the task directly from the triggerer without
        going into the worker

    .. seealso::
        For more information on how to use this sensor, take a look at the guide:
        :ref:`howto/operator:TimeSensor`

    """

    start_trigger_args = StartTriggerArgs(
        trigger_cls="airflow.providers.standard.triggers.temporal.TimeOfDayTrigger",
        trigger_kwargs={"target_time": "", "tz": "UTC", "end_from_trigger": False},
        next_method="execute_complete",
        next_kwargs=None,
        timeout=None,
    )
    start_from_trigger = False

    def __init__(
        self,
        *,
        target_time: datetime.time,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        start_from_trigger: bool = False,
        end_from_trigger: bool = False,
        trigger_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)

        self.target_time = target_time
        self.deferrable = deferrable
        self.start_from_trigger = start_from_trigger
        self.end_from_trigger = end_from_trigger
        self._resolved_target_datetime: pendulum.DateTime | None = None
        # ``self.dag`` raises when the operator is not assigned to a Dag yet,
        # which is a legitimate state until the task is added to one.
        dag = getattr(self, "_dag", None)
        self._dag_timezone = dag.timezone if dag is not None else None

        if self.start_from_trigger:
            if self._dag_timezone is None:
                raise ValueError(
                    "TimeSensor with start_from_trigger=True must be assigned to a Dag, "
                    "so the trigger knows which timezone target_time is in"
                )
            # Only the wall-clock time and timezone are serialized, never an
            # absolute moment: __init__ runs at Dag-parse time, so a moment
            # computed here would change on every parse and create a new Dag
            # version each day. The trigger resolves the date when it starts.
            # Replaced rather than mutated: ``start_trigger_args`` is a class
            # attribute, so assigning through it would overwrite the arguments
            # of every other task built from this operator.
            self.start_trigger_args = dataclasses.replace(
                self.start_trigger_args,
                trigger_kwargs={
                    "target_time": target_time.isoformat(),
                    "tz": encode_timezone(self._dag_timezone),
                    "end_from_trigger": self.end_from_trigger,
                },
            )

    @property
    def target_datetime(self) -> pendulum.DateTime:
        """
        Today's occurrence of ``target_time`` in the Dag's timezone, in UTC.

        Resolved on first access and then cached for the life of this
        instance, so reading it either side of midnight does not move the
        target. A fresh instance (a new task attempt, or a worker parsing
        the Dag file) resolves against its own current date. An operator
        that was never assigned to a Dag falls back to UTC.
        """
        if self.__dict__.get("_resolved_target_datetime") is None:
            tz = self.__dict__.get("_dag_timezone")
            if tz is None:
                dag = getattr(self, "_dag", None)
                tz = dag.timezone if dag is not None else pendulum.UTC
            self._resolved_target_datetime = resolve_time_of_day(self.target_time, tz)
        return self._resolved_target_datetime

    @target_datetime.setter
    def target_datetime(self, value: pendulum.DateTime | None) -> None:
        self._resolved_target_datetime = value

    def execute(self, context: Context) -> None:
        if self.deferrable:
            self.defer(
                trigger=DateTimeTrigger(
                    moment=self.target_datetime,  # This needs to be an aware timestamp
                    end_from_trigger=self.end_from_trigger,
                ),
                method_name="execute_complete",
            )
        else:
            super().execute(context)

    def execute_complete(self, context: Context, event: Any = None) -> None:
        return None

    def poke(self, context: Context) -> bool:
        self.log.info("Checking if the time (%s) has come", self.target_datetime)

        # self.target_date has been converted to UTC, so we do not need to convert timezone
        return timezone.utcnow() > self.target_datetime


class TimeSensorAsync(TimeSensor):
    """
    Deprecated. Use TimeSensor with deferrable=True instead.

    :sphinx-autoapi-skip:
    """

    def __init__(self, **kwargs) -> None:
        warnings.warn(
            "TimeSensorAsync is deprecated and will be removed in a future version. Use `TimeSensor` with deferrable=True instead.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        super().__init__(deferrable=True, **kwargs)
