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
"""Find triggerer jobs and the hosts that can serve their logs."""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import select

from airflow.jobs.job import Job

if TYPE_CHECKING:
    from datetime import datetime

    from sqlalchemy.orm import Session

READ_MAX_JOBS = 50
HISTORICAL_LOG_TIMEOUT = 2
HISTORICAL_LOG_READ_BUDGET = 10


def get_triggerer_job_ids(since: datetime, *, session: Session, limit: int | None = None) -> list[int]:
    """Return the triggerer jobs that ran while the trigger existed, the last to heartbeat first."""
    return list(
        session.scalars(
            select(Job.id)
            .where(Job.job_type == "TriggererJob", Job.latest_heartbeat >= since)
            .order_by(Job.latest_heartbeat.desc(), Job.id.desc())
            .limit(limit)
        )
    )


def get_triggerer_log_hosts(job_ids: list[int], *, session: Session) -> dict[int, str]:
    """
    Return hosts that can serve logs for the given triggerer jobs.

    A live triggerer can serve its own files, including logs from triggers it no longer owns. On each
    live host, also include the most recent stopped job, whose files may still be awaiting upload.
    """
    if not job_ids:
        return {}
    alive = Job.is_alive_clause(["TriggererJob"])
    rows = session.execute(
        select(Job.id, Job.hostname, alive)
        .where(
            Job.id.in_(job_ids),
            Job.hostname.in_(select(Job.hostname).where(Job.job_type == "TriggererJob", alive)),
        )
        .order_by(Job.latest_heartbeat.desc(), Job.id.desc())
    )
    hosts: dict[int, str] = {}
    stopped_hosts: set[str] = set()
    for job_id, hostname, is_alive in rows:
        if hostname is None:
            continue
        if is_alive:
            hosts[job_id] = hostname
        elif hostname not in stopped_hosts:
            hosts[job_id] = hostname
            stopped_hosts.add(hostname)
    return hosts
