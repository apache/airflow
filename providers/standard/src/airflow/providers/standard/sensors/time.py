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

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import BaseSensorOperator, conf, timezone
from airflow.providers.standard.triggers.temporal import DateTimeTrigger
from airflow.providers.standard.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.triggers.base import StartTriggerArgs

if TYPE_CHECKING:
    from airflow.sdk import Context


class TimeSensor(BaseSensorOperator):
    """
    Waits until the specified time of the day or for a relative duration.

    :param target_time: time after which the job succeeds. Can be a ``datetime.time``
        to wait until that time of day, or a ``datetime.timedelta`` to wait for that
        duration from when the sensor is initialized (``now + target_time``).
    :param deferrable: whether to defer execution

    .. seealso::
        For more information on how to use this sensor, take a look at the guide:
        :ref:`howto/operator:TimeSensor`

    """

    start_trigger_args = StartTriggerArgs(
        trigger_cls="airflow.providers.standard.triggers.temporal.DateTimeTrigger",
        trigger_kwargs={"moment": "", "end_from_trigger": False},
        next_method="execute_complete",
        next_kwargs=None,
        timeout=None,
    )
    start_from_trigger = False

    def __init__(
        self,
        *,
        target_time: datetime.time | datetime.timedelta,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        start_from_trigger: bool = False,
        end_from_trigger: bool = False,
        trigger_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)

        self.target_delta = target_time if isinstance(target_time, datetime.timedelta) else None
        if self.target_delta is not None:
            self.target_datetime = timezone.utcnow() + self.target_delta
        else:
            # Create a "date-aware" timestamp that will be used as the "target_datetime". This is a requirement
            # of the DateTimeTrigger

            # Get date considering dag.timezone
            aware_time = timezone.coerce_datetime(
                datetime.datetime.combine(
                    datetime.datetime.now(self.dag.timezone), target_time, self.dag.timezone
                )
            )

            # Now that the dag's timezone has made the datetime timezone aware, we need to convert to UTC
            self.target_datetime = timezone.convert_to_utc(aware_time)
        self.deferrable = deferrable
        self.start_from_trigger = start_from_trigger
        self.end_from_trigger = end_from_trigger

        if self.start_from_trigger:
            # Replaced rather than mutated: ``start_trigger_args`` is a class attribute, so
            # assigning through it would overwrite the arguments of every other task built
            # from this operator.
            self.start_trigger_args = dataclasses.replace(
                self.start_trigger_args,
                trigger_kwargs=dict(moment=self.target_datetime, end_from_trigger=self.end_from_trigger),
            )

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
        target_datetime = self.target_datetime
        if self.target_delta is not None and self.reschedule and AIRFLOW_V_3_0_PLUS and context:
            first_reschedule_date = context["ti"].get_first_reschedule_date(context)
            if first_reschedule_date:
                target_datetime = first_reschedule_date + self.target_delta

        self.log.info("Checking if the time (%s) has come", target_datetime)

        # target_datetime has been converted to UTC, so we do not need to convert timezone
        return timezone.utcnow() > target_datetime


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
