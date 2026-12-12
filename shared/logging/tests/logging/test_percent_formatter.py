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

from datetime import UTC, datetime
from unittest import mock

import pytest

from airflow_shared.logging.percent_formatter import PercentFormatRender


class TestPercentFormatRender:
    def test_no_callsite(self):
        fmter = PercentFormatRender("%(filename)s:%(lineno)d %(message)s")

        formatted = fmter(mock.Mock(name="Logger"), "info", {"event": "our msg"})

        assert formatted == "(unknown file):0 our msg"

    def test_lineno_is_none(self):
        fmter = PercentFormatRender("%(filename)s:%(lineno)d %(message)s")

        formatted = fmter(
            mock.Mock(name="Logger"),
            "info",
            {"event": "our msg", "filename": "test.py", "lineno": None},
        )

        assert formatted == "test.py:0 our msg"

    @pytest.mark.parametrize(
        "event",
        [
            pytest.param({"event": "our msg"}, id="missing"),
            pytest.param({"event": "our msg", "process": None, "thread": None}, id="none"),
        ],
    )
    def test_numeric_callsite_without_process_or_thread(self, event):
        # Regression for a scheduler crash: a %d specifier for process/thread with no callsite
        # info (e.g. a warning routed through the logging bridge) must not raise TypeError.
        fmter = PercentFormatRender("%(process)d:%(thread)d %(message)s")

        formatted = fmter(mock.Mock(name="Logger"), "info", event)

        assert formatted == "0:0 our msg"

    @pytest.mark.parametrize(
        ("level", "expected"),
        [
            pytest.param("debug", "10", id="debug"),
            pytest.param("warning", "30", id="warning"),
            pytest.param("critical", "50", id="critical"),
            pytest.param("not-a-level", "0", id="unknown"),
        ],
    )
    def test_levelno(self, level, expected):
        fmter = PercentFormatRender("%(levelno)d %(message)s")

        formatted = fmter(mock.Mock(name="Logger"), level, {"event": "our msg", "level": level})

        assert formatted == f"{expected} our msg"

    @pytest.mark.parametrize(
        ("timestamp", "expected"),
        [
            # A supervisor re-emits a subprocess's lines later, with the subprocess's timestamp.
            pytest.param("2026-11-28T01:02:03.123456Z", "123", id="iso-string"),
            pytest.param("2026-11-28 01:02:03,5", "500", id="short-fraction"),
            pytest.param(datetime(2026, 11, 28, 1, 2, 3, 987_654, tzinfo=UTC), "987", id="datetime"),
            # log_timestamp_format="%Y-%m-%d %H:%M:%S" drops them: use the time of the log call.
            pytest.param("2026-11-28 01:02:03", "045", id="no-fraction"),
            pytest.param(None, "045", id="none"),
        ],
    )
    def test_msecs(self, time_machine, timestamp, expected):
        time_machine.move_to(datetime(2026, 11, 28, 1, 2, 3, 45_678, tzinfo=UTC), tick=False)
        fmter = PercentFormatRender("%(msecs)03d %(message)s")

        formatted = fmter(mock.Mock(name="Logger"), "info", {"event": "our msg", "timestamp": timestamp})

        assert formatted == f"{expected} our msg"
