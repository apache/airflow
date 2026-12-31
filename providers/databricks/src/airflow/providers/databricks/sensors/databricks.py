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
from __future__ import annotations

import time
from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, NoReturn

from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowSkipException,
    BaseSensorOperator,
    conf,
)
from airflow.providers.databricks.exceptions import DatabricksJobRunError
from airflow.providers.databricks.hooks.databricks import DatabricksHook, RunState, SQLStatementState
from airflow.providers.databricks.operators.databricks import (
    DEFER_METHOD_NAME,
    XCOM_RUN_PAGE_URL_KEY,
    DatabricksJobRunLink,
)
from airflow.providers.databricks.utils.databricks import (
    extract_failed_task_errors,
    find_latest_task_attempt,
)
from airflow.providers.databricks.utils.mixins import DatabricksSQLStatementsMixin
from airflow.providers.databricks.utils.query_tags import build_query_tags, dict_to_query_tag_list

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context

XCOM_STATEMENT_ID_KEY = "statement_id"

# On serverless compute, Databricks was seen to list a retry 0.2-0.3 s after it lists the failed attempt.
RETRY_LISTING_DELAY_SECONDS = 10


class DatabricksSQLStatementsSensor(DatabricksSQLStatementsMixin, BaseSensorOperator):
    """DatabricksSQLStatementsSensor."""

    template_fields: Sequence[str] = (
        "databricks_conn_id",
        "statement",
        "statement_id",
        "query_tags",
    )
    template_ext: Sequence[str] = (".json-tpl",)
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        warehouse_id: str,
        *,
        statement: str | None = None,
        statement_id: str | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        parameters: list[dict[str, Any]] | None = None,
        databricks_conn_id: str = "databricks_default",
        polling_period_seconds: int = 30,
        databricks_retry_limit: int = 3,
        databricks_retry_delay: int = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        do_xcom_push: bool = True,
        wait_for_termination: bool = True,
        timeout: float = 3600,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        query_tags: dict[str, str | None] | None = None,
        include_airflow_query_tags: bool = True,
        **kwargs,
    ):
        if statement is not None and statement_id is not None:
            raise ValueError("Provide exactly one of statement or statement_id.")

        if not warehouse_id:
            raise ValueError("warehouse_id must be provided.")

        super().__init__(**kwargs)

        self.statement = statement
        self.statement_id = statement_id
        self.warehouse_id = warehouse_id
        self.catalog = catalog
        self.schema = schema
        self.parameters = parameters
        self.databricks_conn_id = databricks_conn_id
        self.polling_period_seconds = polling_period_seconds
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args
        self.wait_for_termination = wait_for_termination
        self.deferrable = deferrable
        self.timeout = timeout
        self.do_xcom_push = do_xcom_push
        self.query_tags = query_tags or {}
        self.include_airflow_query_tags = include_airflow_query_tags

    @cached_property
    def _hook(self):
        return self._get_hook(caller="DatabricksSQLStatementsSensor")

    def _get_hook(self, caller: str) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=caller,
        )

    def execute(self, context: Context):
        # Both fields are templated, so "neither resolves to a value" is only knowable
        # after rendering — __init__ cannot catch it. The both-provided case is a pure
        # provision error and is checked there instead.
        if not self.statement and not self.statement_id:
            raise ValueError("One of either statement or statement_id must be provided.")
        if not self.statement_id:
            # Otherwise, we'll go ahead and "submit" the statement
            tags = build_query_tags(context, self.query_tags, self.include_airflow_query_tags)
            json = {
                "statement": self.statement,
                "warehouse_id": self.warehouse_id,
                "catalog": self.catalog,
                "schema": self.schema,
                "parameters": self.parameters,
                "wait_timeout": "0s",
            }
            if tags:
                json["query_tags"] = dict_to_query_tag_list(tags)

            self.statement_id = self._hook.post_sql_statement(json)
            self.log.info("SQL Statement submitted with statement_id: %s", self.statement_id)

        if self.do_xcom_push and context is not None:
            context["ti"].xcom_push(key=XCOM_STATEMENT_ID_KEY, value=self.statement_id)

        # If we're not waiting for the query to complete execution, then we'll go ahead and return. However, a
        # recommendation to use the DatabricksSQLStatementOperator is made in this case
        if not self.wait_for_termination:
            self.log.info(
                "If setting wait_for_termination = False, consider using the DatabricksSQLStatementsOperator instead."
            )
            return

        if self.deferrable:
            self._handle_deferrable_execution(defer_method_name=DEFER_METHOD_NAME)  # type: ignore[misc]

    def poke(self, context: Context):
        """
        Handle non-deferrable Sensor execution.

        :param context: (Context)
        :return: (bool)
        """
        # This is going to very closely mirror the execute_complete
        statement_state: SQLStatementState = self._hook.get_sql_statement_state(self.statement_id)

        if statement_state.is_running:
            self.log.info("SQL Statement with ID %s is running", self.statement_id)
            return False
        if statement_state.is_successful:
            self.log.info("SQL Statement with ID %s completed successfully.", self.statement_id)
            return True
        raise AirflowException(
            f"SQL Statement with ID {statement_state} failed with error: {statement_state.error_message}"
        )


class DatabricksJobRunSensor(BaseSensorOperator):
    """
    Wait for an existing Databricks job run, or for one task in it, to complete successfully.

    The run can come from any source: a Databricks operator with ``wait_for_termination=False``, a schedule
    in Databricks or another system. The sensor only reads the run. Killing, clearing or timing out the
    sensor never cancels the run.

    Only the result state ``SUCCESS`` counts as success, as in the Databricks operators.

    .. seealso::
        For more information on how to use this sensor, take a look at the guide:
        :ref:`howto/sensor:DatabricksJobRunSensor`

    :param run_id: ID of the job run to wait for. (templated)
    :param databricks_task_key: Key of a task in the run. If set, wait for the latest attempt of this task
        instead of the whole run, following automatic retries. (templated)
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        (templated)
    :param databricks_retry_limit: Number of times to retry if the Databricks API is unreachable.
        Must be greater than or equal to 1.
    :param databricks_retry_delay: Minimum number of seconds to wait between these retries.
    :param databricks_retry_args: Arguments for ``tenacity.Retrying``, replacing the default retry settings.
    """

    template_fields: Sequence[str] = ("databricks_conn_id", "run_id", "databricks_task_key")
    operator_extra_links = (DatabricksJobRunLink(),)
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        run_id: int | str,
        databricks_task_key: str | None = None,
        databricks_conn_id: str = "databricks_default",
        databricks_retry_limit: int = 3,
        databricks_retry_delay: int = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.run_id = run_id
        self.databricks_task_key = databricks_task_key
        self.databricks_conn_id = databricks_conn_id
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args
        # A key that renders to nothing must not silently widen the wait to the whole run.
        self._waits_for_task = databricks_task_key is not None
        self._run_page_url: str | None = None

    @cached_property
    def _hook(self) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=self.__class__.__name__,
        )

    def poke(self, context: Context) -> bool:
        run_id, task_key = self._get_run_id(), self._get_task_key()
        run_info = self._hook.get_run(run_id)
        run_state = RunState(**run_info["state"])
        name = f"Databricks run {run_id}"
        target: dict[str, Any] | None = run_info
        if task_key is not None:
            name = f"Task {task_key} of {name}"
            target = find_latest_task_attempt(run_info, task_key)
        self._share_run_page_url((target or run_info).get("run_page_url"), context)

        if target is None:
            task_keys = sorted({task["task_key"] for task in run_info.get("tasks", [])})
            if not run_state.is_terminal:
                self.log.warning("%s is not listed yet. Listed tasks: %s", name, task_keys)
                return False
            self._fail(
                f"{name} does not exist. The run ended with {run_state} and has the tasks {task_keys}."
            )

        state = RunState(**target["state"])
        self.log.info("%s is in state: %s", name, state)
        if not state.is_terminal:
            return False
        if state.is_successful:
            return True
        if (
            task_key is not None
            and not run_state.is_terminal
            and self._has_newer_attempt(run_id, task_key, target)
        ):
            self.log.info("Databricks started a new attempt of task %s.", task_key)
            return False

        errors = self._get_errors(run_info if task_key is None else {"tasks": [target]}, state)
        details = f" Errors: {errors}." if errors else ""
        self._fail(f"{name} did not succeed: {state}.{details} Run page: {self._run_page_url}")

    def _fail(self, message: str) -> NoReturn:
        if self.never_fail:
            # The base class replaces the error with a skip that does not say what failed.
            self.log.warning(message)
        # While poking, the base class applies soft_fail only to timeouts and AirflowFailException.
        if self.soft_fail:
            raise AirflowSkipException(f"{message} Skipping due to soft_fail.")
        raise DatabricksJobRunError(message)

    def _get_run_id(self) -> int:
        try:
            # Through str, because int() alone would accept True and cut 1.5 down to another run.
            return int(str(self.run_id))
        except ValueError:
            raise ValueError(
                f"run_id must be the numeric ID of a Databricks job run, got {self.run_id!r}. "
                "If it comes from an XCom, check that the task that started the run pushed it."
            ) from None

    def _get_task_key(self) -> str | None:
        if not self._waits_for_task:
            return None
        # Unless native rendering is on, Jinja turns None into the string "None".
        if self.databricks_task_key in (None, "", "None"):
            raise ValueError(
                f"databricks_task_key was passed but is empty after rendering: {self.databricks_task_key!r}."
            )
        # Native template rendering turns a key made of digits into an int.
        return str(self.databricks_task_key)

    def _share_run_page_url(self, url: str | None, context: Context) -> None:
        if not url or url == self._run_page_url:
            return
        self._run_page_url = url
        self.log.info("View run status, Spark UI, and logs at %s", url)
        if self.do_xcom_push:
            context["ti"].xcom_push(key=XCOM_RUN_PAGE_URL_KEY, value=url)

    def _has_newer_attempt(self, run_id: int, task_key: str, attempt: dict[str, Any]) -> bool:
        """Look at the run once more, because Databricks can list a retry later than the failed attempt."""
        time.sleep(RETRY_LISTING_DELAY_SECONDS)
        latest = find_latest_task_attempt(self._hook.get_run(run_id), task_key)
        return latest is not None and latest["run_id"] != attempt["run_id"]

    def _get_errors(self, run_info: dict[str, Any], state: RunState) -> list[dict[str, str | int]]:
        try:
            return extract_failed_task_errors(self._hook, run_info, state)
        except Exception as e:
            # Failing to read the details must not replace the failure that is being reported.
            self.log.warning("Could not read the errors of the failed tasks: %s", e)
            return []
