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
"""
The Python sidecar of a Dag processor parsing the Dag file of a language SDK: its jobs, target and client.

Unlike the sidecar of a task, it has no Execution API client, which only a running task has.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

import attrs

from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.client import SidecarClient
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import parse as parse_job
from airflow.sdk.coordinators._sidecar.process import PythonSidecar, serve
from airflow.sdk.exceptions import ErrorType
from airflow.sdk.execution_time.comms import ErrorResponse, GetConnection, GetVariable

if TYPE_CHECKING:
    from structlog.typing import FilteringBoundLogger


def build_parse_sidecar_app() -> SidecarApp:
    """Build the app of a parse sidecar from the routers of the jobs it runs."""
    return SidecarApp.build(parse_job.router)


def run_parse_sidecar() -> None:
    """Serve the calls of a parse sidecar, as the target of its process."""
    serve(build_parse_sidecar_app(), SidecarContext())


class ParseSidecar(PythonSidecar):
    """
    The process of a parse sidecar, which is denied a request that needs the API server.

    A denial is final. With any other error, a lookup takes the Variable as not found and returns its default,
    and the Dag is stored with a value that nobody set.
    """

    def _handle_request(self, msg, log: FilteringBoundLogger, req_id: int) -> None:
        if not isinstance(msg, (GetConnection, GetVariable)):
            super()._handle_request(msg, log, req_id)
            return
        message = f"{type(msg).__name__} needs the API server, which a Dag file parse does not use"
        log.error(message)
        # Sent as the answer, since the secrets backend takes an error of the exchange as not found.
        self.send_msg(
            ErrorResponse(error=ErrorType.PERMISSION_DENIED, detail={"message": message}), request_id=req_id
        )


@attrs.define(kw_only=True)
class ParseSidecarClient(SidecarClient):
    """Owns the Python sidecar of one Dag file parse."""

    api_client: None = attrs.field(default=None, init=False)  # type: ignore[assignment]
    sidecar_type: ClassVar[type[PythonSidecar]] = ParseSidecar
