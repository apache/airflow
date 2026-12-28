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
"""The Python sidecar of a language SDK task: the jobs it runs, and the target that its process starts."""

from __future__ import annotations

from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import assets, mapping, state_store, xcom
from airflow.sdk.coordinators._sidecar.process import serve


def build_task_sidecar_app() -> SidecarApp:
    """Build the app of a task's sidecar from the routers of the jobs it runs."""
    return SidecarApp.build(xcom.router, mapping.router, assets.router, state_store.router)


def run_task_sidecar() -> None:
    """Serve the calls of a task's sidecar, as the target of its process."""
    from airflow.sdk.execution_time.xcom import XCom

    serve(build_task_sidecar_app(), SidecarContext(xcom=XCom))
