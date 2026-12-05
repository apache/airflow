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
"""Example Dags scheduled by the Calendar Manager timetables."""

from __future__ import annotations

import pendulum
from pendulum import Time

from airflow.providers.calendarmanager.timetables import BusinessDayTimetable, WeekDayTimetable
from airflow.providers.common.compat.sdk import DAG, task

DAG_ID = "example_calendarmanager_timetables"

# [START howto_timetable_weekday]
with DAG(
    dag_id=DAG_ID,
    # Every other Friday at 17:00 in London, following the local clock across daylight saving changes.
    schedule=WeekDayTimetable(
        dag_id=DAG_ID,
        days_of_the_week=[pendulum.FRIDAY],
        times=[Time(17, 0)],
        week_interval=2,
        timezone="Europe/London",
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example"],
) as dag:
    # [END howto_timetable_weekday]

    @task
    def report(data_interval_end=None) -> str:
        return f"Run for the slot ending at {data_interval_end}"

    report()

# [START howto_timetable_business_day]
month_end = BusinessDayTimetable(
    dag_id="example_month_end",
    business_days_index=[1],
    from_end=True,  # the last business day of the month
    hour=18,
    timezone="America/New_York",
)
# [END howto_timetable_business_day]


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
