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
#
"""Sensors for Databricks data quality monitoring."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import AirflowSensorTimeout, BaseSensorOperator, conf
from airflow.providers.databricks.exceptions import DatabricksDataQualityError, DatabricksSqlExecutionTimeout
from airflow.providers.databricks.hooks.data_quality import _get_anomaly_status
from airflow.providers.databricks.triggers.data_quality import DatabricksAnomalyDetectionTrigger
from airflow.providers.databricks.version_compat import get_base_airflow_version_tuple

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class DatabricksAnomalyDetectionSensor(BaseSensorOperator):
    """
    Check the latest anomaly detection result for a Unity Catalog table.

    Wait for a result if none exists or the latest status is Unknown. A Healthy
    result can predate the latest write. Unhealthy, Error and unrecognized statuses fail the task.

    :param table_name: Unquoted three-level Unity Catalog table name. (templated)
    :param databricks_conn_id: Databricks connection with the SQL warehouse HTTP path
        in the http_path extra. Defaults to databricks_default. (templated)
    :param fail_on_training: Fail on Training instead of proceeding with a warning.
        Defaults to False.
    :param deferrable: Wait in the triggerer. Defaults to operators.default_deferrable.
        With soft_fail, never_fail, silent_fail or exponential_backoff, the worker handles polling.
    """

    template_fields: Sequence[str] = ("table_name", "databricks_conn_id")

    def __init__(
        self,
        *,
        table_name: str,
        databricks_conn_id: str = "databricks_default",
        fail_on_training: bool = False,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.table_name = table_name
        self.databricks_conn_id = databricks_conn_id
        self.fail_on_training = fail_on_training
        self.deferrable = deferrable

    def _check_status(self, status: str) -> None:
        if status == "Training" and not self.fail_on_training:
            self.log.warning(
                "Anomaly detection for %s is still in Training. Proceeding without validation.",
                self.table_name,
            )
        elif status != "Healthy":
            raise DatabricksDataQualityError(f"Anomaly detection for {self.table_name} returned {status}.")

    def poke(self, context: Context) -> bool:
        try:
            status = _get_anomaly_status(self.table_name, self.databricks_conn_id, self.timeout)
        except DatabricksSqlExecutionTimeout as err:
            raise AirflowSensorTimeout(
                f"Timed out waiting for anomaly detection for {self.table_name}."
            ) from err
        if status is None:
            return False
        self._check_status(status)
        return True

    def execute(self, context: Context) -> Any:
        if (
            not self.deferrable
            or self.soft_fail
            or self.never_fail
            or self.silent_fail
            or self.exponential_backoff
        ):
            return super().execute(context)
        if (3, 0, 0) <= get_base_airflow_version_tuple() < (3, 2, 2):
            self.log.warning(
                "This Airflow triggerer cannot look up connections from a thread. Using worker mode."
            )
            return super().execute(context)
        end_time = datetime.now(UTC).timestamp() + self.timeout
        ready = self.poke(context)
        remaining = end_time - datetime.now(UTC).timestamp()
        if remaining <= 0:
            raise AirflowSensorTimeout(f"Timed out waiting for anomaly detection for {self.table_name}.")
        if not ready:
            self.defer(
                trigger=DatabricksAnomalyDetectionTrigger(
                    table_name=self.table_name,
                    databricks_conn_id=self.databricks_conn_id,
                    poke_interval=self.poke_interval,
                    end_time=end_time,
                ),
                method_name="execute_complete",
                timeout=timedelta(seconds=remaining),
            )

    def execute_complete(self, context: Context, event: dict[str, Any]) -> None:
        """Apply the same status policy after deferral as on the worker."""
        if event["status"] == "timeout":
            raise AirflowSensorTimeout(f"Timed out waiting for anomaly detection for {self.table_name}.")
        self._check_status(event["status"])
