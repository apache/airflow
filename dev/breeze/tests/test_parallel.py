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

import threading
import time
from multiprocessing.pool import Pool
from unittest import mock

import pytest

from airflow_breeze.utils import parallel
from airflow_breeze.utils.parallel import ParallelMonitor, run_with_pool


def _monitor_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if isinstance(t, ParallelMonitor) and t.is_alive()]


@pytest.fixture
def fake_pool():
    pool = mock.MagicMock(spec=Pool)
    with (
        mock.patch.object(parallel, "create_pool", autospec=True, return_value=pool),
        mock.patch.object(parallel, "get_output_files", autospec=True, return_value=[]),
    ):
        yield pool


def test_monitor_stops_promptly_when_asked():
    monitor = ParallelMonitor(outputs=[], initial_time_in_seconds=60, time_in_seconds=60)
    monitor.start()
    start = time.monotonic()
    monitor.stop(timeout=5)
    assert not monitor.is_alive()
    assert time.monotonic() - start < 5


def test_run_with_pool_stops_monitor_on_normal_exit(fake_pool):
    with run_with_pool(parallelism=1, all_params=[], initial_time_in_seconds=60):
        assert len(_monitor_threads()) == 1
    assert _monitor_threads() == []
    fake_pool.close.assert_called_once()
    fake_pool.join.assert_called_once()


def test_run_with_pool_stops_monitor_on_sys_exit(fake_pool):
    with pytest.raises(SystemExit):
        with run_with_pool(parallelism=1, all_params=[], initial_time_in_seconds=60):
            raise SystemExit(1)
    assert _monitor_threads() == []
    # The pool is not joined on an exception, as before: it may have been terminated already.
    fake_pool.join.assert_not_called()
