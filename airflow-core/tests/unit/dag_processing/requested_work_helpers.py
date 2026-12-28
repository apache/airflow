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

import httpx2
from uuid6 import uuid7

from airflow.api_fastapi.execution_api.datamodels.dag_parsing import ProcessorWorkItem
from airflow.dag_processing.api_requested_work import ExecutionAPIWorkSource
from airflow.dag_processing.manager import DagFileProcessorManager

if TYPE_CHECKING:
    from airflow.callbacks.callback_requests import CallbackRequest
    from airflow.dag_processing.api_client import DagProcessorAPIClient


def create_manager(*, api_client: DagProcessorAPIClient | None, **kwargs: Any) -> DagFileProcessorManager:
    if api_client is not None:
        kwargs["work_source"] = ExecutionAPIWorkSource(api_client)
    return DagFileProcessorManager(api_client=api_client, **kwargs)


def get_api_work_source(manager: DagFileProcessorManager) -> ExecutionAPIWorkSource:
    source = manager.work_source
    assert isinstance(source, ExecutionAPIWorkSource)
    return source


def make_work(
    bundle_name: str, relative_fileloc: str | None = "a.py", *, callback: CallbackRequest | None = None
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
