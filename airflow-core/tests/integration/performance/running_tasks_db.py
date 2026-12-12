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
"""
Database work of the running task scenario that must run with the Airflow code of the calling test case.

``running_tasks.time_heartbeat_timeout_check`` runs it as a subprocess with that side's environment, like
``harness_db.py``. It may only use APIs that the base commit has too.

Commands:

- ``time-heartbeat-timeout-check``: run the scheduler's heartbeat-timeout query ``--repeats`` times and write
  the durations in milliseconds to ``--out``.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from types import SimpleNamespace


def time_heartbeat_timeout_check(repeats: int) -> list[float]:
    from airflow.configuration import conf
    from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
    from airflow.utils.session import create_session

    # The query reads only these attributes of the runner. A job id that queued nothing, like a scheduler
    # whose tasks all heartbeat in time: the cost is the scan, not the purge.
    runner = SimpleNamespace(
        job=SimpleNamespace(id=-1),
        _task_instance_heartbeat_timeout_secs=conf.getint("scheduler", "task_instance_heartbeat_timeout"),
        log=logging.getLogger("running_tasks_db"),
    )
    durations_ms = []
    for _ in range(repeats):
        with create_session() as session:
            started = time.monotonic()
            SchedulerJobRunner._find_task_instances_without_heartbeats(runner, session=session)  # type: ignore[arg-type]
            durations_ms.append((time.monotonic() - started) * 1000)
            session.rollback()
    return durations_ms


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    timing = commands.add_parser("time-heartbeat-timeout-check")
    timing.add_argument("--repeats", type=int, default=20)
    timing.add_argument("--out", required=True)
    args = parser.parse_args()

    with open(args.out, "w") as out:
        json.dump(time_heartbeat_timeout_check(args.repeats), out)


if __name__ == "__main__":
    main()
