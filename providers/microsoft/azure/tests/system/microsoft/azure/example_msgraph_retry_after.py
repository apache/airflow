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
Wait for the ``Retry-After`` Microsoft Graph sent before running a throttled task again.

Needs Airflow 3.4 or later, which added ``RetryDecision.reschedule`` to retry policies.
"""

from __future__ import annotations

# [START howto_msgraph_retry_after_policy]
from datetime import datetime, timedelta

from airflow.providers.microsoft.azure.exceptions import ThrottledRequestError
from airflow.providers.microsoft.azure.hooks.msgraph import KiotaRequestAdapterHook
from airflow.providers.microsoft.azure.operators.msgraph import MSGraphAsyncOperator
from airflow.sdk import DAG, Context, RetryDecision, RetryPolicy, task


class RetryAfterPolicy(RetryPolicy):
    """Run a throttled task again once its ``Retry-After`` has passed, without using one of its retries."""

    def __init__(self, timeout: timedelta = timedelta(hours=1)) -> None:
        self.timeout = timeout

    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Context | None = None,
    ) -> RetryDecision:
        if isinstance(exception, ThrottledRequestError) and exception.retry_after is not None:
            return RetryDecision.reschedule(
                timedelta(seconds=exception.retry_after),
                reschedule_timeout=self.timeout,
                reason=f"{exception.status_code.phrase}, Retry-After {exception.retry_after:.0f}s",
            )
        return RetryDecision.default()


# [END howto_msgraph_retry_after_policy]

DAG_ID = "example_msgraph_retry_after"

with DAG(
    DAG_ID,
    start_date=datetime(2021, 1, 1),
    schedule=None,
    tags=["example"],
) as dag:
    # [START howto_operator_graph_retry_after]
    site_lists_task = MSGraphAsyncOperator(
        task_id="site_lists",
        conn_id="msgraph_api",
        url="sites/root/lists",
        retries=3,
        retry_delay=timedelta(minutes=1),
        retry_policy=RetryAfterPolicy(),
    )
    # [END howto_operator_graph_retry_after]

    # [START howto_msgraph_retry_after_task]
    @task(retries=3, retry_delay=timedelta(minutes=1), retry_policy=RetryAfterPolicy())
    async def list_site_lists():
        hook = KiotaRequestAdapterHook(conn_id="msgraph_api")
        return await hook.run(url="sites/root/lists")

    # [END howto_msgraph_retry_after_task]

    site_lists_task >> list_site_lists()

    from tests_common.test_utils.watcher import watcher

    # This test needs watcher in order to properly mark success/failure
    # when "tearDown" task with trigger rule is part of the DAG
    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
