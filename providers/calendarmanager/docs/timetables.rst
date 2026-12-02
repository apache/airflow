 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Timetables
==========

The provider has four timetables, in ``airflow.providers.calendarmanager.timetables``. All of them take
``timezone`` (any IANA zone, ``"UTC"`` by default) and ``observe_dst`` (``True`` by default).

``WeekDayTimetable``
    Days of the week at one or more times, optionally every N weeks.

``ValidDayTimetable``
    Days of a month, quarter or year, counted from the start or from the end, optionally only in some months.

``BusinessDayTimetable``
    The n-th business day (Monday to Friday) of a period, counted from the start or from the end.

``NamedScheduleTimetable``
    A schedule saved on the :doc:`Timetable designer <timetable_designer>` page, used by name.

.. code-block:: python

    import pendulum
    from pendulum import Time

    from airflow.providers.calendarmanager.timetables import (
        BusinessDayTimetable,
        NamedScheduleTimetable,
        ValidDayTimetable,
        WeekDayTimetable,
    )

    WeekDayTimetable(dag_id="x", days_of_the_week=[pendulum.MONDAY], times=[Time(8, 0)], timezone="Europe/Berlin")
    ValidDayTimetable(
        dag_id="x", valid_indices=[1, 15], time=Time(6, 0), months=[1, 4, 7, 10], timezone="America/Chicago"
    )
    BusinessDayTimetable(
        dag_id="x", business_days_index=[1], from_end=True, hour=18, timezone="Asia/Tokyo", observe_dst=False
    )
    NamedScheduleTimetable("month_end_close")

A Dag uses one like any other timetable:

.. code-block:: python

    from airflow.sdk import DAG

    from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable

    with DAG("month_end_close", schedule=NamedScheduleTimetable("month_end_close"), catchup=False):
        ...

Importing ``named_schedule`` loads only the timetable code: not the designer page (FastAPI) and not pandas, which
only ``BusinessDayTimetable`` needs.

Holidays
--------

``WeekDayTimetable``, ``ValidDayTimetable`` and ``BusinessDayTimetable`` take ``check_holiday=True`` to skip the dates
listed for the Dag id in a JSON file (``holidays_filepath``, ``holidays.json`` by default, off by default). A relative
file name is looked up in the directory named by ``[calendarmanager] data_dir``, then in the provider's bundled data
(an empty file); it is never resolved from the working directory. The serialized Dag stores the file name, not a path
of the machine that parsed the Dag.

Schedules saved on the designer page use its holiday rules instead (see :doc:`timetable_designer`).

Daylight-saving changes
-----------------------

* Every interval end is an absolute instant; the schedule's time zone only picks the calendar day. A time that does
  not exist (02:30 when the clocks go forward) runs after the gap; a time that happens twice (01:30 when they go back)
  runs once, at the second occurrence; two times that land on the same instant run once.
* With ``observe_dst=False`` the schedule runs on the zone's standard time all year: a fixed UTC offset.
* ``dst_safe=False`` keeps the older wall-clock arithmetic, which mishandles the repeated hour; the default is the
  safe version.

The scheduler and the Dag processor
-----------------------------------

Both the Dag processor and the scheduler evaluate timetables. A slot that passed less than two minutes ago and has no
run yet is returned as the next interval, so whichever process evaluates first, the scheduler still creates the run,
including a Dag's first scheduled run after it is created or unpaused.

"Every N weeks" counts weeks continuously, so it is exactly every ``7 x N`` days, also across years with 53 ISO weeks.

Example Dags
------------

.. exampleinclude:: /../tests/system/calendarmanager/example_calendarmanager_timetables.py
    :language: python
    :start-after: [START howto_timetable_weekday]
    :end-before: [END howto_timetable_weekday]

.. exampleinclude:: /../tests/system/calendarmanager/example_calendarmanager_timetables.py
    :language: python
    :start-after: [START howto_timetable_business_day]
    :end-before: [END howto_timetable_business_day]

Checking saved schedules
------------------------

``airflow/providers/calendarmanager/example_dags/timetable_designer_checks.py`` creates one paused Dag,
``ttd_test__<name>``, for every schedule saved on the Timetable designer page. Copy it into the Dags folder to use
it. Each run's task checks that the run is at one of the schedule's times, on one of its days and in its time zone.
