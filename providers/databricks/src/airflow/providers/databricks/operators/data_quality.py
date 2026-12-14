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
"""Operators for Databricks Data Quality Monitoring."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from functools import cached_property
from typing import TYPE_CHECKING, Any

from asgiref.sync import async_to_sync

from airflow.providers.common.compat.sdk import BaseOperator, ResumableJobMixin, conf
from airflow.providers.databricks.exceptions import (
    DatabricksApiError,
    DatabricksDataQualityError,
    DatabricksDataQualityRefreshFailedError,
    DatabricksDataQualityTimeout,
)
from airflow.providers.databricks.hooks.data_quality import (
    _FAILURE_STATES,
    _PENDING_STATES,
    DatabricksDataQualityHook,
    _build_read_retry_args,
)
from airflow.providers.databricks.triggers.data_quality import DatabricksDataQualityRefreshTrigger
from airflow.providers.databricks.utils.retry import validate_deferrable_databricks_retry_args

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class DatabricksDataQualityRefreshOperator(ResumableJobMixin, BaseOperator):
    """
    Refresh the metrics of an existing data profiling monitor on a Unity Catalog table.

    Return the submitted ``refresh_id``, after waiting for success by default.

    .. seealso::

        :ref:`howto/operator:DatabricksDataQualityRefreshOperator`

    :param table_name: Three-level Unity Catalog table name. (templated)
    :param databricks_conn_id: Databricks connection ID. Defaults to ``databricks_default``. (templated)
    :param wait_for_termination: Wait for the submitted refresh to succeed. Defaults to ``True``.
    :param polling_period_seconds: Interval between status checks. Defaults to 30 seconds.
    :param timeout: Maximum wait after submission, including status requests and retries. Defaults to 3600 seconds.
    :param databricks_retry_limit: Maximum HTTP attempts, including the initial request. Defaults to three for reads. Submission always uses one attempt.
    :param databricks_retry_delay: Minimum delay between retryable HTTP attempts. Defaults to 1 second.
    :param databricks_retry_args: Optional ``tenacity.Retrying`` configuration for reads. By default,
        ``stop`` limits attempts to ``databricks_retry_limit`` and ``wait`` uses exponential backoff
        with ``databricks_retry_delay`` as the minimum delay. Either option can be overridden independently.
        Deferred polling requires serializable values.
    :param deferrable: Wait in the triggerer. Defaults to the operators.default_deferrable setting.
    :param durable: Persist refresh IDs for reconnection. Defaults to enabled on Airflow 3.3 and later.
    """

    external_id_key = "databricks_data_quality_refresh"
    template_fields: Sequence[str] = ("table_name", "databricks_conn_id")
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        table_name: str,
        databricks_conn_id: str = "databricks_default",
        wait_for_termination: bool = True,
        polling_period_seconds: float = 30,
        timeout: float = 3600,
        databricks_retry_limit: int = 3,
        databricks_retry_delay: float = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        durable: bool | None = None,
        **kwargs,
    ) -> None:
        if durable is not None:
            kwargs["durable"] = durable
        super().__init__(**kwargs)
        self.deferrable = deferrable
        self._active_refresh: dict[str, Any] | None = None
        if deferrable and wait_for_termination:
            validate_deferrable_databricks_retry_args(databricks_retry_args, owner=type(self).__name__)
        self.table_name = table_name
        self.databricks_conn_id = databricks_conn_id
        self.wait_for_termination = wait_for_termination
        self.polling_period_seconds = polling_period_seconds
        self.timeout = timeout
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args
        DatabricksDataQualityHook.validate_wait_parameters(timeout, polling_period_seconds)

    @cached_property
    def hook(self) -> DatabricksDataQualityHook:
        return DatabricksDataQualityHook(
            databricks_conn_id=self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=_build_read_retry_args(
                self.databricks_retry_args, self.databricks_retry_limit, self.databricks_retry_delay
            ),
            caller=type(self).__name__,
        )

    @cached_property
    def _write_hook(self) -> DatabricksDataQualityHook:
        return DatabricksDataQualityHook(
            databricks_conn_id=self.databricks_conn_id, retry_limit=1, caller=type(self).__name__
        )

    def execute(self, context: Context) -> int:
        return self.execute_resumable(context)

    def submit_job(self, context: Context) -> dict[str, Any]:
        table_id = self.hook.get_table_id(self.table_name)
        refresh_id = self._write_hook.create_refresh(table_id)
        self.log.info("Created data quality refresh %s for table %s.", refresh_id, self.table_name)
        return {"table_id": table_id, "refresh_id": refresh_id}

    def get_job_status(self, external_id: Any, context: Context) -> str:
        try:
            return self.hook.get_refresh_state(**external_id)
        except DatabricksApiError as err:
            if err.http_status_code == 404:
                return "NOT_FOUND"
            raise

    def is_job_active(self, status: str) -> bool:
        return status in _PENDING_STATES

    def is_job_succeeded(self, status: str) -> bool:
        return status == "MONITOR_REFRESH_STATE_SUCCESS"

    def get_job_result(self, external_id: Any, context: Context) -> int:
        return external_id["refresh_id"]

    def poll_until_complete(self, external_id: Any, context: Context) -> Any:
        if self.wait_for_termination:
            if self.deferrable:
                self.defer(
                    trigger=DatabricksDataQualityRefreshTrigger(
                        **external_id,
                        databricks_conn_id=self.databricks_conn_id,
                        timeout=self.timeout,
                        polling_period_seconds=self.polling_period_seconds,
                        retry_limit=self.databricks_retry_limit,
                        retry_delay=self.databricks_retry_delay,
                        retry_args=self.databricks_retry_args,
                    ),
                    method_name="execute_complete",
                    kwargs={"ref": external_id},
                    # Allow the trigger to deliver its timeout event before the scheduler expires it.
                    timeout=timedelta(seconds=self.timeout + 60),
                )
            self._active_refresh = external_id
            try:
                async_to_sync(self.hook.a_wait_for_refresh)(
                    **external_id, timeout=self.timeout, polling_period_seconds=self.polling_period_seconds
                )
            finally:
                self._active_refresh = None
        return external_id["refresh_id"]

    def execute_complete(
        self, context: Context, event: dict[str, Any] | None = None, *, ref: dict[str, Any]
    ) -> int:
        if not event or event.get("ref") != ref:
            raise DatabricksDataQualityError("Invalid event for the submitted refresh.")
        if event.get("status") == "timeout":
            raise DatabricksDataQualityTimeout(f"Data quality refresh {ref['refresh_id']} timed out.")
        if event.get("status") in _FAILURE_STATES:
            raise DatabricksDataQualityRefreshFailedError(ref["refresh_id"], event["status"])
        if event.get("status") != "success":
            raise DatabricksDataQualityError(
                f"Data quality refresh {ref['refresh_id']} failed. Check the triggerer logs."
            )
        return ref["refresh_id"]

    def on_kill(self) -> None:
        if self._active_refresh is not None:
            self._write_hook.cancel_refresh(**self._active_refresh)
