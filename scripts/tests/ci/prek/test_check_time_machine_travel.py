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

from ci.prek.check_time_machine_travel import (
    ALLOWLIST_PATH,
    CHECKER_PATH,
    _find_increased_allowlist_entries,
    _should_scan_all_files,
    find_invalid_time_travel_lines,
)


def test_accepts_timezone_aware_values():
    source = """
import time_machine
import datetime as dt
from datetime import UTC, datetime

import pendulum as p

@time_machine.travel("2026-01-01 00:00:00+00:00")
def test_with_string():
    pass

@time_machine.travel(datetime(2026, 1, 1, tzinfo=UTC))
def test_with_datetime():
    pass

@time_machine.travel(p.datetime(2026, 1, 1, tz="UTC"))
def test_with_pendulum_datetime():
    pass

@time_machine.travel(dt.datetime(2026, 1, 1, tzinfo=UTC))
def test_with_datetime_module_alias():
    pass

@time_machine.travel(p.datetime(2026, 1, 1, tz="UTC"))
def test_with_pendulum_module_alias():
    pass

@time_machine.travel(p.DateTime(2026, 1, 1, tzinfo=UTC))
def test_with_pendulum_datetime_class_alias():
    pass
"""

    assert find_invalid_time_travel_lines(source) == []


def test_rejects_timezone_naive_values():
    source = """
import time_machine
from datetime import datetime

import pendulum

@time_machine.travel("2026-01-01 00:00:00")
def test_with_string():
    pass

@time_machine.travel(datetime(2026, 1, 1))
def test_with_datetime():
    pass

@time_machine.travel(pendulum.datetime(2026, 1, 1))
def test_with_pendulum_datetime():
    pass
"""

    assert find_invalid_time_travel_lines(source) == [7, 11, 15]


def test_rejects_explicit_none_and_qualified_datetime_values():
    source = """
import time_machine
from datetime import datetime, timezone
import pendulum

time_machine.travel(datetime(2026, 1, 1, tzinfo=None))
time_machine.travel(datetime.datetime(2026, 1, 1))
time_machine.travel(timezone.datetime(2026, 1, 1))
time_machine.travel(pendulum.datetime(2026, 1, 1, tz=None))
"""

    assert find_invalid_time_travel_lines(source) == [6, 7, 8, 9]


def test_accepts_airflow_timezone_datetime():
    source = """
from airflow._shared.timezones import timezone as airflow_timezone
import airflow.utils.timezone as atz
import time_machine

time_machine.travel(airflow_timezone.datetime(2026, 1, 1))
time_machine.travel(airflow_timezone.datetime(2026, 1, 1, tzinfo=None))
time_machine.travel(atz.datetime(2026, 1, 1))
"""

    assert find_invalid_time_travel_lines(source) == [7]


def test_accepts_timezone_aware_datetime_expressions():
    source = """
from datetime import UTC, datetime, timedelta
from airflow._shared.timezones import timezone
import pendulum
import time_machine

time_machine.travel(datetime.now(UTC))
time_machine.travel(timezone.utcnow())
time_machine.travel(pendulum.now("UTC"))
time_machine.travel(timezone.utcnow() + timedelta(days=1))
"""

    assert find_invalid_time_travel_lines(source) == []


def test_accepts_timezone_aware_parsing_and_replacement():
    source = """
from datetime import UTC, datetime
from airflow._shared.timezones import timezone
import pendulum
import time_machine

time_machine.travel(pendulum.parse("2026-01-01", tz="UTC"))
time_machine.travel(timezone.datetime(2026, 1, 1).replace(tzinfo=UTC))
time_machine.travel(datetime(2026, 1, 1).replace(tzinfo=UTC))
"""

    assert find_invalid_time_travel_lines(source) == []


def test_rejects_missing_dynamic_and_unparseable_values():
    source = """
import time_machine

time_machine.travel()
time_machine.travel(current_time)
time_machine.travel("tomorrow")
time_machine.travel(date.today())
time_machine.travel(datetime.now())
time_machine.travel(pendulum.now())
time_machine.travel(pendulum.parse("2026-01-01"))
time_machine.travel(datetime(2026, 1, 1).replace(tzinfo=None))
"""

    assert find_invalid_time_travel_lines(source) == [4, 5, 6, 7, 8, 9, 10, 11]


def test_detects_time_machine_import_aliases():
    source = """
import time_machine as tm
from time_machine import travel as freeze

@tm.travel("2026-01-01 00:00:00")
def test_with_module_alias():
    pass

@freeze("2026-01-01 00:00:00")
def test_with_function_alias():
    pass
"""

    assert find_invalid_time_travel_lines(source) == [5, 9]


def test_checker_and_allowlist_changes_trigger_full_scan():
    assert _should_scan_all_files([CHECKER_PATH])
    assert _should_scan_all_files([ALLOWLIST_PATH])
    assert not _should_scan_all_files([CHECKER_PATH.parent / "other.py"])


def test_allowlist_cannot_increase_without_regeneration():
    assert _find_increased_allowlist_entries({"tests/test.py": 2}, {"tests/test.py": 1}) == [
        ("tests/test.py", 1, 2)
    ]
    assert _find_increased_allowlist_entries({"tests/test.py": 1}, {"tests/test.py": 1}) == []
