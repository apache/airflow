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

from typing import TYPE_CHECKING, Any
from unittest import mock

import httpx2
from uuid6 import uuid7

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.dag_parsing import (
    DagBundleInventoryResponse,
    DagBundleStateResponse,
    ProcessorWorkItem,
)
from airflow.dag_processing.api_client import DagProcessorAPIClient
from airflow.dag_processing.api_requested_work import ExecutionAPIWorkSource
from airflow.dag_processing.manager import DagFileProcessorManager

if TYPE_CHECKING:
    from airflow.callbacks.callback_requests import CallbackRequest


def create_manager(
    *, api_client: DagProcessorAPIClient | None = None, **kwargs: Any
) -> DagFileProcessorManager:
    if api_client is not None:
        return DagFileProcessorManager(api_client=api_client, **kwargs)
    client = mock.MagicMock(spec=DagProcessorAPIClient)
    manager = DagFileProcessorManager(api_client=client, **kwargs)
    states: dict[str, DagBundleStateResponse] = {}

    def catalog(*, retry=False):
        names = [
            bundle.name for bundle in manager._dag_bundles
        ] or manager._create_bundle_manager().get_all_bundle_names()
        return [
            states.setdefault(
                name,
                DagBundleStateResponse(
                    name=name, version=None, revision=None, last_refreshed=None, team_name=None
                ),
            )
            for name in names
        ]

    def publish_inventory(name, body):
        now = timezone.utcnow()
        revision = uuid7()
        states[name] = DagBundleStateResponse(
            name=name, version=body.version, revision=revision, last_refreshed=now, team_name=None
        )
        return DagBundleInventoryResponse(attempt_id=body.attempt_id, revision=revision, accepted_at=now)

    client.get_bundles.side_effect = catalog
    client.publish_inventory.side_effect = publish_inventory
    client.claim_work.return_value = []
    return manager


def get_api_work_source(manager: DagFileProcessorManager) -> ExecutionAPIWorkSource:
    source = manager.work_source
    assert isinstance(source, ExecutionAPIWorkSource)
    return source


def make_work(
    bundle_name: str, relative_fileloc: str = "a.py", *, callback: CallbackRequest | None = None
) -> ProcessorWorkItem:
    return ProcessorWorkItem(
        id=str(uuid7()),
        claim_id=uuid7(),
        bundle_name=bundle_name,
        relative_fileloc=relative_fileloc,
        callback=callback,
    )


def make_status_error(
    status_code: int, reason: str | None = None, *, message: str | None = None
) -> httpx2.HTTPStatusError:
    response = httpx2.Response(
        status_code,
        json={"detail": {"reason": reason, "message": message}} if reason else None,
        request=httpx2.Request("POST", "http://api/execution/"),
    )
    return httpx2.HTTPStatusError("Rejected", request=response.request, response=response)
