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
"""Operators for Colab Enterprise notebook executions."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from google.cloud.aiplatform_v1 import NotebookServiceClient

from airflow.providers.common.compat.sdk import conf
from airflow.providers.google.cloud.hooks.vertex_ai.notebook_service import NotebookServiceHook
from airflow.providers.google.cloud.operators.cloud_base import GoogleCloudBaseOperator
from airflow.providers.google.cloud.triggers.vertex_ai import CreateNotebookExecutionJobTrigger

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class CreateNotebookExecutionJobOperator(GoogleCloudBaseOperator):
    """
    Run a Colab Enterprise notebook and wait for successful execution.

    :param project_id: Google Cloud project ID. (templated)
    :param region: Region for the notebook execution. (templated)
    :param notebook_execution_job: Configuration matching the Vertex AI SDK
        ``NotebookExecutionJob`` fields. (templated)
    :param gcp_conn_id: Google Cloud connection ID. Defaults to ``google_cloud_default``. (templated)
    :param impersonation_chain: Service account or chain to impersonate. Defaults to None. (templated)
    :param poll_interval: Seconds between state checks. Defaults to 30.
    :param deferrable: Wait in the triggerer. Defaults to ``[operators] default_deferrable``
        with a fallback of False.
    :param execution_timeout: Airflow task timeout. Defaults to one day. Timing out
        does not cancel the remote execution.
    :return: Full resource name of the successful notebook execution.
    """

    template_fields: Sequence[str] = (
        "project_id",
        "region",
        "notebook_execution_job",
        "gcp_conn_id",
        "impersonation_chain",
    )

    def __init__(
        self,
        *,
        project_id: str,
        region: str,
        notebook_execution_job: dict[str, Any],
        gcp_conn_id: str = "google_cloud_default",
        impersonation_chain: str | Sequence[str] | None = None,
        poll_interval: int = 30,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        execution_timeout: timedelta = timedelta(days=1),
        **kwargs,
    ) -> None:
        super().__init__(execution_timeout=execution_timeout, **kwargs)
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        self.project_id = project_id
        self.region = region
        self.notebook_execution_job = notebook_execution_job
        self.gcp_conn_id = gcp_conn_id
        self.impersonation_chain = impersonation_chain
        self.poll_interval = poll_interval
        self.deferrable = deferrable

    def execute(self, context: Context) -> str:
        hook = NotebookServiceHook(gcp_conn_id=self.gcp_conn_id, impersonation_chain=self.impersonation_chain)
        # The creation operation can still be pending after the notebook has finished.
        job_id = f"airflow-{uuid4().hex}"
        name = NotebookServiceClient.notebook_execution_job_path(self.project_id, self.region, job_id)
        self.log.info("Submitting notebook execution %s", name)
        hook.create_notebook_execution_job(
            project_id=self.project_id,
            region=self.region,
            notebook_execution_job_id=job_id,
            notebook_execution_job=self.notebook_execution_job,
        )
        if self.deferrable:
            self.defer(
                trigger=CreateNotebookExecutionJobTrigger(
                    name=name,
                    region=self.region,
                    gcp_conn_id=self.gcp_conn_id,
                    impersonation_chain=self.impersonation_chain,
                    poll_interval=self.poll_interval,
                ),
                method_name="execute_complete",
                timeout=self.execution_timeout,
            )
        hook.wait_for_notebook_execution_job(name=name, region=self.region, poll_interval=self.poll_interval)
        return name

    def execute_complete(self, context: Context, event: dict[str, Any]) -> str:
        """Return the completed notebook execution name."""
        if event["status"] != "success":
            raise RuntimeError(event["message"])
        return event["name"]
