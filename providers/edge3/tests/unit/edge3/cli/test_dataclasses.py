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

import json

from airflow.providers.edge3.cli.dataclasses import MaintenanceMarker, WorkerStatus
from airflow.providers.edge3.models.edge_worker import EdgeWorkerState

MOCK_ENDPOINT = "https://invalid-api-test-endpoint"


class TestMaintenanceMarker:
    def test_maintenance_marker_json(self):
        marker = MaintenanceMarker(maintenance="maintenance", comments="comments")
        assert marker == MaintenanceMarker.from_json(marker.json)


class TestWorkerStatus:
    def test_worker_status_json(self):
        status = WorkerStatus(
            job_count=1,
            jobs=[],
            state=EdgeWorkerState.RUNNING,
            maintenance=False,
            maintenance_comments=None,
            drain=False,
            communication_error=True,
            outage_duration=12.5,
            pending_job_reports=2,
            oldest_pending_report_age=20.0,
            last_successful_communication="2026-12-08T00:00:00+00:00",
            acquisition_paused=True,
            consecutive_launch_failures=3,
        )
        assert status == WorkerStatus.from_json(status.json)

    def test_worker_status_reads_legacy_status(self):
        payload = {
            "job_count": 0,
            "jobs": [],
            "state": EdgeWorkerState.IDLE,
            "maintenance": False,
            "maintenance_comments": None,
            "drain": False,
        }
        status = WorkerStatus.from_json(json.dumps(payload))
        assert not status.communication_error
        assert status.outage_duration == 0
        assert status.pending_job_reports == 0
        assert status.oldest_pending_report_age == 0
        assert status.last_successful_communication is None
        assert not status.acquisition_paused
        assert status.consecutive_launch_failures == 0
