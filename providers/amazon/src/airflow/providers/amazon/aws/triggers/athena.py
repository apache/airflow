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

from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.triggers.base import AwsBaseWaiterTrigger
from airflow.providers.amazon.version_compat import AIRFLOW_V_3_4_PLUS

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.base_aws import AwsGenericHook


class AthenaTrigger(AwsBaseWaiterTrigger):
    """
    Trigger for AthenaOperator.

    The trigger will asynchronously poll the boto3 API

    :param query_execution_id:  ID of the Athena query execution to watch
    :param waiter_delay: The amount of time in seconds to wait between attempts.
    :param waiter_max_attempts: The maximum number of attempts to be made.
    :param aws_conn_id: The Airflow connection used for AWS credentials.
    :param cancel_on_kill: If True, stop the query when a user marks the deferred task as failed
        or success, or clears it. Has no effect before Airflow 3.4. (default: True)
    """

    def __init__(
        self,
        query_execution_id: str,
        waiter_delay: int,
        waiter_max_attempts: int,
        aws_conn_id: str | None,
        cancel_on_kill: bool = True,
        **kwargs,
    ):
        serialized_fields: dict[str, Any] = {"query_execution_id": query_execution_id}
        # Written only when not the default, so a triggerer still on an older provider version
        # (rolling upgrade, rollback) can rebuild a default trigger instead of failing on an unknown kwarg.
        if not cancel_on_kill:
            serialized_fields["cancel_on_kill"] = False
        super().__init__(
            serialized_fields=serialized_fields,
            waiter_name="query_complete",
            waiter_args={"QueryExecutionId": query_execution_id},
            failure_message=f"Error while waiting for query {query_execution_id} to complete",
            status_message=f"Query execution id: {query_execution_id}",
            status_queries=["QueryExecution.Status"],
            return_value=query_execution_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
            **kwargs,
        )
        self.query_execution_id = query_execution_id
        self.cancel_on_kill = cancel_on_kill

    async def on_kill(self) -> None:
        """
        Stop the Athena query when the user acts on the deferred task.

        Does nothing before Airflow 3.4: older triggerers never call ``on_kill()``, and Airflow
        3.3.x also calls it when the trigger is reassigned to another triggerer (fixed in #73454),
        which would stop a query the new triggerer is still watching.
        """
        if not self.cancel_on_kill or not AIRFLOW_V_3_4_PLUS:
            return
        self.log.info("Stopping Athena query %s.", self.query_execution_id)
        try:
            async with await self.hook().get_async_conn() as client:
                await client.stop_query_execution(QueryExecutionId=self.query_execution_id)
        except Exception:
            self.log.exception(
                "Failed to stop Athena query %s. It may still be running.", self.query_execution_id
            )

    def hook(self) -> AwsGenericHook:
        return AthenaHook(
            aws_conn_id=self.aws_conn_id,
            region_name=self.region_name,
            verify=self.verify,
            config=self.botocore_config,
        )


class AthenaSparkTrigger(AwsBaseWaiterTrigger):
    """
    Wait asynchronously for an Athena Spark calculation to reach a terminal state.

    :param calculation_execution_id: Calculation execution ID to monitor.
    :param waiter_delay: Seconds between status checks. Defaults to 30.
    :param waiter_max_attempts: Maximum number of polling attempts. Defaults to 120.
    :param aws_conn_id: Airflow connection used for AWS credentials. Defaults to ``aws_default``.
    :param region_name: AWS region. If not set, default boto3 behavior is used.
        Defaults to None.
    :param verify: Whether to verify SSL certificates, or the path to a CA bundle.
        Defaults to None.
    :param botocore_config: Optional botocore configuration dict. Defaults to None.
    :param cancel_on_kill: If True, stop the calculation when a user marks the deferred task as
        failed or success, or clears it. Has no effect before Airflow 3.4. Defaults to True.
    """

    aws_hook_class = AthenaHook

    def __init__(
        self,
        *,
        calculation_execution_id: str,
        waiter_delay: int = 30,
        waiter_max_attempts: int = 120,
        aws_conn_id: str | None = "aws_default",
        region_name: str | None = None,
        verify: bool | str | None = None,
        botocore_config: dict | None = None,
        cancel_on_kill: bool = True,
    ) -> None:
        serialized_fields: dict[str, Any] = {"calculation_execution_id": calculation_execution_id}
        # Written only when not the default, so a triggerer still on an older provider version
        # (rolling upgrade, rollback) can rebuild a default trigger instead of failing on an unknown kwarg.
        if not cancel_on_kill:
            serialized_fields["cancel_on_kill"] = False
        super().__init__(
            serialized_fields=serialized_fields,
            waiter_name="spark_calculation_terminal",
            waiter_args={
                "CalculationExecutionId": calculation_execution_id,
            },
            failure_message=(f"Error waiting for Athena Spark calculation {calculation_execution_id}"),
            status_message=(f"Athena Spark calculation execution ID: {calculation_execution_id}"),
            status_queries=["Status.State", "Status.StateChangeReason"],
            return_value=calculation_execution_id,
            waiter_delay=waiter_delay,
            waiter_max_attempts=waiter_max_attempts,
            aws_conn_id=aws_conn_id,
            region_name=region_name,
            verify=verify,
            botocore_config=botocore_config,
        )
        self.calculation_execution_id = calculation_execution_id
        self.cancel_on_kill = cancel_on_kill

    async def on_kill(self) -> None:
        """
        Stop the Athena Spark calculation when the user acts on the deferred task.

        Does nothing before Airflow 3.4: older triggerers never call ``on_kill()``, and Airflow
        3.3.x also calls it when the trigger is reassigned to another triggerer (fixed in #73454),
        which would stop a calculation the new triggerer is still watching.
        """
        if not self.cancel_on_kill or not AIRFLOW_V_3_4_PLUS:
            return
        self.log.info("Stopping Athena Spark calculation %s.", self.calculation_execution_id)
        try:
            async with await self.hook().get_async_conn() as client:
                await client.stop_calculation_execution(CalculationExecutionId=self.calculation_execution_id)
        except Exception:
            self.log.exception(
                "Failed to stop Athena Spark calculation %s. It may still be running.",
                self.calculation_execution_id,
            )
