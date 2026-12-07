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

Timetable designer
==================

The provider adds a **Browse > Timetable designer** page to the Airflow UI (Airflow 3.1 or later). People design
schedules on a calendar there, save them under a name, and Dags use them with ``NamedScheduleTimetable("<name>")``.

Schedules
---------

A schedule has:

* a **time zone**, and whether to **observe daylight saving time**: on, times follow the local clock; off, the
  schedule runs on the zone's standard time all year;
* the **time of day**: one or more times, or a start, an end and a pace (every 5 to 720 minutes) during business
  hours;
* **which days**: days picked on a calendar, days of the week (every N weeks), days of the month (from the start or
  the end, optionally only in some months), or business days of the month (from the start or the end);
* whether to **skip holidays**.

While a schedule is edited, the calendar marks its run days and holidays, and the page lists the next run times,
calculated by the same timetable the scheduler uses.

.. image:: img/schedule-editor.png
    :alt: Editing a schedule: time zone, times, which days, and a calendar of its runs

Holidays
--------

The holiday list is empty until someone adds holidays. Each holiday is a rule, so the list never runs out:

=====================================  ===================================================
Type                                   Example
=====================================  ===================================================
Fixed date                             25 December
Fixed date, moved off weekends         4 July; Saturday moves to Friday, Sunday to Monday
Calculated: n-th weekday               4th Thursday of November, last Monday of May
Calculated: relative to Easter         Good Friday (-2), Easter Monday (+1); Western or Orthodox
One-time                               an office closure on a given date
=====================================  ===================================================

Any rule can be limited to a range of years. *Add a common one* offers ready-made definitions grouped by region; they
are added only when chosen and should be checked against the calendar that applies.

.. image:: img/holidays.png
    :alt: The holiday rules, how each day is found, and the next date of each

All timetables
--------------

The **All timetables** tab lists every saved schedule, the Dags that use it and who last changed it. Deleting a
schedule that Dags use asks for confirmation and names them; those Dags keep loading with no new runs until a
schedule of that name is saved again. Which Dag uses what comes from Airflow's Dag table, never from parsing Dag
files, and only Dags the viewer may read are named.

.. image:: img/all-timetables.png
    :alt: Every saved timetable with how it runs and the Dags that use it

Where schedules are stored
--------------------------

By default saving writes the provider's own tables in the Airflow metadata database: ``calendarmanager_schedule``
(one row per schedule) and ``calendarmanager_holiday`` (one row per holiday). ``airflow db migrate`` creates them, so
run it after installing or upgrading the provider. Because they are ordinary tables, you can query them with SQL.

``NamedScheduleTimetable`` stores only the schedule's name in the serialized Dag and reads the saved definition when
it is evaluated, so a change takes effect at the next scheduling pass, with nothing to deploy. Every change is also
written to Airflow's audit log (**Browse > Audit Logs**) with the user, the event (``calendarmanager.save_schedule``,
``calendarmanager.delete_schedule`` or ``calendarmanager.save_holidays``) and the new definition.

=================================  ======================================================  =========================
Process                            Reads                                                   Writes
=================================  ======================================================  =========================
API server (the page)              the tables, directly                                    yes, one transaction
Scheduler                          the tables, on a session of its own                     no
Dag processor, main process        the tables, to describe each Dag's schedule             no
Process that parses a Dag file     nothing: Airflow blocks database access there           no
Worker, running a task             nothing: Airflow blocks database access there           no
=================================  ======================================================  =========================

A process re-reads the tables at most every ``[calendarmanager] refresh_seconds`` (5 by default); the **All
timetables** tab always reads them when it is opened. Because the process that parses a Dag file cannot read the
tables, it cannot tell whether a schedule exists: a Dag that names a schedule that was never saved loads, has no runs,
and shows up under *Dags naming a timetable that is not saved* on that tab.

To keep schedules in files instead, set ``[calendarmanager] data_dir`` to a directory that the API server, scheduler,
Dag processor and workers all mount: saving then writes ``custom_schedules.json`` and ``custom_holidays.json`` there,
atomically under a file lock. ``[calendarmanager] store`` (``database`` or ``files``) chooses explicitly.

Permissions
-----------

Every route of the page's API needs a login, and changing anything needs the editor permission (the one that allows editing Airflow Variables);
other users get a read-only page. Schedule names are limited to letters, digits, ``_``, ``.`` and ``-``.

Deployment
----------

Install the provider in the image that every component runs: the API server serves the page, the scheduler and Dag
processor evaluate the timetables, and workers load the Dag files that import them. With the default database storage
there is nothing else to share.

The page's URLs are paths under Airflow's own root, never hosts, so it works behind a load balancer or proxy and with
several API server replicas. Its API is mounted at ``<base path>/timetable-designer/`` and its script is registered as
``<base path>/timetable-designer/static/main.js``, where the base path comes from ``[api] base_url``. Set
``[api] base_url`` to the address users open.
