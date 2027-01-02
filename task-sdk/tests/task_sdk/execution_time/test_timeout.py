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

import contextlib
import os
import signal
from unittest import mock

import pytest
from structlog.typing import FilteringBoundLogger

from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.sdk.execution_time.timeout import TimeoutPosix

requires_sigalrm = pytest.mark.skipif(
    not hasattr(signal, "SIGALRM"), reason="SIGALRM not supported on this platform"
)


def get_timeout_lines(captured_logs: list[dict]) -> list[dict]:
    return [entry for entry in captured_logs if entry["event"] == "Process timed out"]


class TestTimeoutPosix:
    """Mirror of TestTimeoutWithTraceback in airflow-core/tests/unit/utils/test_timeout_traceback.py."""

    def test_timeout_supported_unix(self):
        """On Unix-like systems with SIGALRM, setup arms the handler + itimer and cleanup disarms it."""
        if not hasattr(signal, "SIGALRM"):
            pytest.skip("SIGALRM not supported on this platform")

        with (
            mock.patch("signal.signal") as mock_signal,
            mock.patch("signal.setitimer") as mock_setitimer,
        ):
            with TimeoutPosix(seconds=5):
                pass

            mock_signal.assert_any_call(signal.SIGALRM, mock.ANY)
            mock_setitimer.assert_any_call(signal.ITIMER_REAL, 5)
            # cleanup disarms the itimer
            mock_setitimer.assert_any_call(signal.ITIMER_REAL, 0)

    @pytest.mark.parametrize(
        "exception",
        [
            pytest.param(AttributeError("SIGALRM missing"), id="windows_attribute_error"),
            pytest.param(ValueError("signal only works in main thread"), id="non_main_thread_value_error"),
        ],
    )
    def test_timeout_unsupported_platforms_or_threads(self, exception):
        """Windows (no SIGALRM) and non-main threads degrade gracefully: warn + no-op, no exception leaks."""
        with mock.patch("signal.signal", side_effect=exception):
            tp = TimeoutPosix(seconds=5)
            tp.log = mock.MagicMock()
            with tp:
                # body must execute; the context manager must not raise
                pass

            tp.log.warning.assert_called_once_with(
                "TimeoutPosix requires signal.SIGALRM and the main thread. Proceeding without a timeout."
            )
            # cleanup must also be a no-op (it relies on _timeout_supported, not hasattr)
            assert tp._timeout_supported is False

    def test_timeout_happens(self):
        """Calling the handler directly raises AirflowTaskTimeout with the configured message."""
        if not hasattr(signal, "SIGALRM"):
            pytest.skip("SIGALRM not supported on this platform")

        tp = TimeoutPosix(seconds=1, error_message="boom")
        with pytest.raises(AirflowTaskTimeout, match="boom"):
            tp.handle_timeout(signal.SIGALRM, None)

    @requires_sigalrm
    def test_timeout_is_logged_once_the_block_is_left_not_by_the_signal_handler(self, captured_logs):
        logged_while_held = []

        @contextlib.contextmanager
        def held_by_the_main_thread():
            try:
                yield
            finally:
                logged_while_held.append(bool(get_timeout_lines(captured_logs)))

        with (
            pytest.raises(AirflowTaskTimeout, match="boom"),
            TimeoutPosix(seconds=60, error_message="boom"),
            held_by_the_main_thread(),
        ):
            signal.raise_signal(signal.SIGALRM)

        assert logged_while_held == [False]
        assert [(entry["level"], entry["pid"]) for entry in get_timeout_lines(captured_logs)] == [
            ("error", os.getpid())
        ]

    @requires_sigalrm
    def test_nothing_is_logged_when_the_block_ends_in_time(self, captured_logs):
        with TimeoutPosix(seconds=60):
            pass

        assert get_timeout_lines(captured_logs) == []

    @requires_sigalrm
    def test_reused_instance_logs_only_the_block_that_timed_out(self, captured_logs):
        tp = TimeoutPosix(seconds=60, error_message="boom")
        with pytest.raises(AirflowTaskTimeout, match="boom"), tp:
            signal.raise_signal(signal.SIGALRM)

        with tp:
            pass

        assert len(get_timeout_lines(captured_logs)) == 1

    @requires_sigalrm
    def test_timeout_landing_while_the_timer_is_disarmed_is_still_logged(self, captured_logs):
        tp = TimeoutPosix(seconds=60, error_message="boom")
        tp.__enter__()
        try:
            with (
                mock.patch.object(
                    signal,
                    "setitimer",
                    autospec=True,
                    side_effect=lambda *args: signal.raise_signal(signal.SIGALRM),
                ),
                pytest.raises(AirflowTaskTimeout, match="boom"),
            ):
                tp.__exit__(None, None, None)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)

        assert len(get_timeout_lines(captured_logs)) == 1

    @requires_sigalrm
    @pytest.mark.parametrize(
        "log_error",
        [
            pytest.param(BrokenPipeError("supervisor socket closed"), id="broken_pipe"),
            pytest.param(OSError("write failed"), id="os_error"),
        ],
    )
    def test_timeout_is_raised_even_when_logging_it_fails(self, log_error):
        tp = TimeoutPosix(seconds=60, error_message="boom")
        tp.log = mock.MagicMock(spec=FilteringBoundLogger)
        tp.log.error.side_effect = log_error

        with pytest.raises(AirflowTaskTimeout, match="boom"), tp:
            signal.raise_signal(signal.SIGALRM)

        tp.log.error.assert_called_once_with("Process timed out", pid=os.getpid())

    def test_has_timed_out_is_false_outside_block(self):
        assert TimeoutPosix.has_timed_out() is False

    @requires_sigalrm
    def test_has_timed_out_tracks_active_timeout_lifecycle(self):
        observed_before = []
        observed_while_unwinding = []

        @contextlib.contextmanager
        def record_on_unwind():
            observed_before.append(TimeoutPosix.has_timed_out())
            try:
                yield
            finally:
                observed_while_unwinding.append(TimeoutPosix.has_timed_out())

        assert TimeoutPosix.has_timed_out() is False
        with (
            pytest.raises(AirflowTaskTimeout, match="boom"),
            TimeoutPosix(seconds=60, error_message="boom"),
            record_on_unwind(),
        ):
            signal.raise_signal(signal.SIGALRM)

        assert observed_before == [False]
        assert observed_while_unwinding == [True]
        assert TimeoutPosix.has_timed_out() is False

    @requires_sigalrm
    def test_has_timed_out_is_false_once_the_inner_block_that_fired_has_exited(self):
        with TimeoutPosix(seconds=60, error_message="outer"):
            with pytest.raises(AirflowTaskTimeout, match="inner"):
                with TimeoutPosix(seconds=60, error_message="inner"):
                    signal.raise_signal(signal.SIGALRM)
            assert TimeoutPosix.has_timed_out() is False

        assert TimeoutPosix.has_timed_out() is False
