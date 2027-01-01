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
"""This module contains Databricks operators."""

from __future__ import annotations

import ast
import copy
import hashlib
import json as json_utils
import re
import time
import warnings
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast

from airflow.providers.common.compat.sdk import (
    AirflowException,
    BaseOperator,
    BaseOperatorLink,
    ResumableJobMixin,
    XCom,
    XComArg,
    conf,
)
from airflow.providers.databricks.exceptions import DatabricksApiError, DatabricksOperatorPayloadError
from airflow.providers.databricks.hooks.databricks import (
    DatabricksHook,
    RunLifeCycleState,
    RunState,
)
from airflow.providers.databricks.operators.databricks_workflow import (
    DatabricksWorkflowTaskGroup,
    WorkflowRunMetadata,
)
from airflow.providers.databricks.plugins.databricks_workflow import (
    WorkflowJobRepairSingleTaskLink,
    WorkflowJobRunLink,
    store_databricks_job_run_link,
)
from airflow.providers.databricks.triggers.databricks import (
    DatabricksExecutionTrigger,
)
from airflow.providers.databricks.utils.databricks import (
    extract_failed_task_errors,
    normalise_json_content,
    validate_trigger_event,
)
from airflow.providers.databricks.utils.mixins import DatabricksSQLStatementsMixin
from airflow.providers.databricks.utils.query_tags import build_query_tags, dict_to_query_tag_list
from airflow.providers.databricks.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_5_PLUS

if TYPE_CHECKING:
    import jinja2
    from pydantic import JsonValue

    from airflow.providers.common.compat.sdk import TaskInstanceKey
    from airflow.providers.databricks.operators.databricks_workflow import (
        DatabricksWorkflowTaskGroup,
    )
    from airflow.providers.openlineage.extractors import OperatorLineage
    from airflow.sdk import TaskGroup
    from airflow.sdk.types import Context, Logger


DEFER_METHOD_NAME = "execute_complete"
XCOM_RUN_ID_KEY = "run_id"
XCOM_JOB_ID_KEY = "job_id"
XCOM_RUN_PAGE_URL_KEY = "run_page_url"
XCOM_STATEMENT_ID_KEY = "statement_id"

# Databricks splits run state across life_cycle_state and result_state, while the ResumableJobMixin
# status interface is a single string. The durable operators encode both as "LIFE_CYCLE:RESULT" and
# decode them with the predicates below, so all three share one view of which runs can be rejoined.
RUN_NOT_FOUND_STATUS = "NOT_FOUND:"
TERMINATING_SETTLE_TIMEOUT_SECONDS = 60
MIN_SETTLE_POLL_SECONDS = 0.1
ACTIVE_RUN_LIFE_CYCLE_STATES = (
    "PENDING",
    "QUEUED",
    "RUNNING",
    "TERMINATING",
    "BLOCKED",
    "WAITING_FOR_RETRY",
)
# Databricks repairs failed or canceled runs. A SKIPPED run, or one that never started for another
# reason (e.g. MAXIMUM_CONCURRENT_RUNS_REACHED), has nothing to repair, so it gets a fresh run.
# See: https://docs.databricks.com/aws/en/jobs/repair-job-failures
# and the run state values in https://docs.databricks.com/api/workspace/jobs/getrun
REPAIRABLE_RUN_LIFE_CYCLE_STATES = ("TERMINATED", "INTERNAL_ERROR")
REPAIRABLE_RUN_RESULT_STATES = ("FAILED", "TIMEDOUT", "CANCELED")


def fetch_run_status(
    hook: DatabricksHook,
    run_id: JsonValue,
    *,
    poll_interval: float = 5,
    settle_timeout: float = TERMINATING_SETTLE_TIMEOUT_SECONDS,
) -> str:
    """
    Return the encoded status of ``run_id``, or a sentinel if its run history is gone.

    ``TERMINATING`` is waited out because it does not say whether the run is finishing on its own or
    being cancelled, and ``on_kill`` cancels asynchronously without clearing the stored id. On
    timeout it is reported as-is, which counts as active: rejoining a slow run beats duplicating it.
    """
    deadline = time.monotonic() + settle_timeout
    while True:
        try:
            # The stored external id is always a Databricks run id; the mixin types it as JsonValue.
            run_info = hook.get_run(cast("int", run_id))
        except DatabricksApiError as e:
            # The sentinel is neither active nor succeeded, so the mixin resubmits fresh instead of
            # failing the task.
            if _is_run_missing_error(e):
                hook.log.warning(
                    "Databricks has no record of run %s, so a fresh run will be submitted. "
                    "If the workspace connection changed, the original run may still be going there. "
                    "Databricks said: %s",
                    run_id,
                    e,
                )
                return RUN_NOT_FOUND_STATUS
            raise
        state = RunState(**run_info["state"])
        remaining = deadline - time.monotonic()
        if state.life_cycle_state != "TERMINATING" or remaining <= 0:
            return f"{state.life_cycle_state}:{state.result_state}"
        time.sleep(max(MIN_SETTLE_POLL_SECONDS, min(poll_interval, remaining)))


def is_run_active(status: str) -> bool:
    """Whether an encoded status means the run is still going and can be reconnected to."""
    return status.split(":", 1)[0] in ACTIVE_RUN_LIFE_CYCLE_STATES


def is_run_succeeded(status: str) -> bool:
    """Whether an encoded status means the run finished successfully."""
    return status == "TERMINATED:SUCCESS"


def is_run_repairable(status: str) -> bool:
    """Whether an encoded status means the run failed, timed out or was canceled, so it can be repaired."""
    life_cycle_state, _, result_state = status.partition(":")
    return (
        life_cycle_state in REPAIRABLE_RUN_LIFE_CYCLE_STATES and result_state in REPAIRABLE_RUN_RESULT_STATES
    )


# jobs/runs/get answers 400 INVALID_PARAMETER_VALUE for a run it no longer knows about, never 404.
# These are the two message forms the Databricks SDK overrides to ResourceDoesNotExist; the code
# alone also covers malformed input, which must stay an error rather than trigger a resubmit.
_RUN_MISSING_MESSAGE_PATTERN = re.compile(r"Run .* does not exist|Run: .* in job: .* doesn't exist")


def _is_run_missing_error(exc: DatabricksApiError) -> bool:
    """Whether ``exc`` means Databricks has no record of the run (expired, deleted, or foreign)."""
    if exc.error_code == "RESOURCE_DOES_NOT_EXIST":
        return True
    return exc.error_code == "INVALID_PARAMETER_VALUE" and bool(_RUN_MISSING_MESSAGE_PATTERN.search(str(exc)))


# Mapping from Airflow TriggerRule to Databricks RunIf condition.
# Only non-default rules are included; ALL_SUCCESS is the Databricks default
# and is omitted to keep the task JSON minimal.
_TRIGGER_RULE_TO_DATABRICKS_RUN_IF: dict[str, str] = {
    "all_failed": "ALL_FAILED",
    "all_done": "ALL_DONE",
    "one_success": "AT_LEAST_ONE_SUCCESS",
    "one_failed": "AT_LEAST_ONE_FAILED",
    "none_failed": "NONE_FAILED",
    "none_failed_min_one_success": "NONE_FAILED",
    "always": "ALL_DONE",
}

# Matches Jinja/raw syntax while respecting boundaries: raw blocks, comments, and control statements
# take precedence. In expression blocks, \}(?!\}) allows dict literals like {{ {'k': 'v'} }}, and trim
# tags ({{- and -}}) distinguish Airflow Jinja whitespace trimming from Databricks dynamic values.
_JINJA_OR_RAW_PATTERN = re.compile(
    r"(?P<raw>\{%-?\s*raw\s*-?%\}.*?\{%-?\s*endraw\s*-?%\})"
    r"|(?P<comment>\{#.*?#\})"
    r"|(?P<stmt>\{%-?.*?-?%\})"
    r"|(?P<expr>\{\{(?P<trim_l>-?)\s*(?P<inner>(?:[^'\"}]|'[^'\\]*(?:\\.[^'\\]*)*'|\"[^\"\\]*(?:\\.[^\"\\]*)*\"|\}(?!\}))*?)\s*(?P<trim_r>-?)\}\})",
    re.DOTALL,
)
_DATABRICKS_DOTTED_REF_PATTERN = re.compile(
    r"^(?P<root>job|tasks|workspace|backfill)\."
    r"|^(?P<input_root>input)(?:\.|$)"
    r"|^task\.(?:name|run_id|execution_count|repair_count|start_time)(?:\.|$)"
)
_DATABRICKS_DATE_ARITH_PATTERN = re.compile(
    r"^\(\s*(?:(?P<root>job|tasks|backfill)\.|task\.(?:name|run_id|execution_count|repair_count|start_time)(?:\.|\b)|(?P<legacy_root>start_time|start_date)\b)"
)
_DATABRICKS_LEGACY_REF_PATTERN = re.compile(
    r"^(?:job_id|parent_run_id|start_date|start_time|task_key|task_retry_count)$"
)


def _is_databricks_reference(inner: str, *, defined_vars: set[str]) -> bool:
    """Return True if *inner* is a Databricks dynamic value reference (excluding ``run_id``)."""
    if match := _DATABRICKS_DOTTED_REF_PATTERN.match(inner):
        root = match.group("root") or match.group("input_root")
        return root is None or root not in defined_vars
    if match := _DATABRICKS_DATE_ARITH_PATTERN.match(inner):
        root = match.group("root") or match.group("legacy_root")
        return root is None or root not in defined_vars
    if _DATABRICKS_LEGACY_REF_PATTERN.match(inner):
        return inner not in defined_vars
    return False


def _escape_databricks_references(
    value: Any,
    *,
    escape_run_id: bool,
    logger: Logger,
    task_id: str,
    defined_vars: set[str],
    warned_run_id: list[bool] | None = None,
) -> Any:
    """Wrap unescaped Databricks ``{{ ... }}`` references in ``{% raw %}...{% endraw %}`` before Jinja rendering."""
    if warned_run_id is None:
        warned_run_id = [False]

    if isinstance(value, str):
        if "{{" not in value:
            return value

        def _replace(match: re.Match[str]) -> str:
            if match.group("raw") or match.group("comment") or match.group("stmt"):
                return match.group(0)
            # Databricks dynamic values never use Jinja whitespace trimming ({{- or -}}). If trim markers
            # are present, treat it as explicit Airflow Jinja and leave it unescaped.
            if match.group("trim_l") or match.group("trim_r"):
                return match.group(0)
            expr = match.group("expr")
            inner = match.group("inner")
            if expr == "{{run_id}}":
                if escape_run_id:
                    if not warned_run_id[0]:
                        logger.warning(
                            "Found legacy `{{run_id}}` template in DatabricksWorkflowTaskGroup task '%s'; "
                            "escaping it as a Databricks reference. Use `{{ task.run_id }}` for the "
                            "Databricks task run ID or `{{ dag_run.run_id }}` for the Airflow Dag run ID.",
                            task_id,
                        )
                        warned_run_id[0] = True
                    return f"{{% raw %}}{expr}{{% endraw %}}"
                return expr
            if _is_databricks_reference(inner, defined_vars=defined_vars):
                return f"{{% raw %}}{expr}{{% endraw %}}"
            return expr

        return _JINJA_OR_RAW_PATTERN.sub(_replace, value)

    if isinstance(value, dict):
        return {
            k: _escape_databricks_references(
                v,
                escape_run_id=escape_run_id,
                logger=logger,
                task_id=task_id,
                defined_vars=defined_vars,
                warned_run_id=warned_run_id,
            )
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            _escape_databricks_references(
                v,
                escape_run_id=escape_run_id,
                logger=logger,
                task_id=task_id,
                defined_vars=defined_vars,
                warned_run_id=warned_run_id,
            )
            for v in value
        ]
    if value.__class__ is tuple:
        return tuple(
            _escape_databricks_references(
                v,
                escape_run_id=escape_run_id,
                logger=logger,
                task_id=task_id,
                defined_vars=defined_vars,
                warned_run_id=warned_run_id,
            )
            for v in value
        )
    if isinstance(value, tuple):
        return value.__class__(
            *(
                _escape_databricks_references(
                    v,
                    escape_run_id=escape_run_id,
                    logger=logger,
                    task_id=task_id,
                    defined_vars=defined_vars,
                    warned_run_id=warned_run_id,
                )
                for v in value
            )
        )
    if isinstance(value, set):
        return {
            _escape_databricks_references(
                v,
                escape_run_id=escape_run_id,
                logger=logger,
                task_id=task_id,
                defined_vars=defined_vars,
                warned_run_id=warned_run_id,
            )
            for v in value
        }
    return value


def _validate_workflow_xcom_args(
    operator: DatabricksTaskBaseOperator,
    fields_to_render: Sequence[str],
    *,
    task_dict: dict[str, BaseOperator],
    context: Context,
) -> None:
    """Reject member XComArgs that reference workflow tasks or lack a dependency on the launch task."""
    launch_task = context.get("task") or getattr(context.get("ti"), "task", None)
    upstream_ids: set[str] | None = None
    if isinstance(launch_task, BaseOperator):
        upstream_ids = launch_task.get_flat_relative_ids(upstream=True)

    for field in fields_to_render:
        for producer, _ in XComArg.iter_xcom_references(getattr(operator, field, None)):
            if producer.task_id in task_dict:
                raise DatabricksOperatorPayloadError(
                    f"Task {operator.task_id!r} cannot resolve XComArg from workflow task "
                    f"{producer.task_id!r} in template field {field!r}; workflow tasks run "
                    "after the launch task creates the Databricks job."
                )
            if (
                isinstance(launch_task, BaseOperator)
                and upstream_ids is not None
                and producer.task_id not in upstream_ids
            ):
                raise DatabricksOperatorPayloadError(
                    f"Task {operator.task_id!r} cannot resolve XComArg from task "
                    f"{producer.task_id!r} in template field {field!r} because launch task "
                    f"{launch_task.task_id!r} is not downstream of {producer.task_id!r}."
                )


def _handle_databricks_operator_execution(
    operator, hook, log, context, announce_submission: bool = True
) -> None:
    """
    Handle the Airflow + Databricks lifecycle logic for a Databricks operator.

    :param operator: Databricks operator being handled
    :param context: Airflow context
    :param announce_submission: Whether to log the run as freshly submitted. Set ``False`` when
        reconnecting to an already-running job so the log does not claim a new submission.
    """
    if operator.do_xcom_push and context is not None:
        context["ti"].xcom_push(key=XCOM_RUN_ID_KEY, value=operator.run_id)

    if announce_submission:
        log.info("Run submitted with run_id: %s", operator.run_id)
    run_page_url = hook.get_run_page_url(operator.run_id)
    if operator.do_xcom_push and context is not None:
        context["ti"].xcom_push(key=XCOM_RUN_PAGE_URL_KEY, value=run_page_url)

    if operator.wait_for_termination:
        while True:
            run_info = hook.get_run(operator.run_id)
            run_state = RunState(**run_info["state"])
            if run_state.is_terminal:
                if run_state.is_successful:
                    log.info("%s completed successfully.", operator.task_id)
                    log.info("View run status, Spark UI, and logs at %s", run_page_url)
                    return
                if run_state.result_state == "FAILED":
                    failed_tasks = extract_failed_task_errors(hook, run_info, run_state)

                    error_message = (
                        f"{operator.task_id} failed with terminal state: {run_state} "
                        f"and with the errors {failed_tasks}"
                    )
                else:
                    error_message = (
                        f"{operator.task_id} failed with terminal state: {run_state} "
                        f"and with the error {run_state.state_message}"
                    )

                should_repair = (
                    isinstance(operator, DatabricksRunNowOperator)
                    and operator.repair_run
                    and (
                        not operator.databricks_repair_reason_new_settings
                        or is_repair_reason_match_exist(operator, run_state)
                    )
                )

                if should_repair:
                    operator.repair_run = False
                    log.warning(
                        "%s but since repair run is set, repairing the run with all failed tasks",
                        error_message,
                    )
                    job_id = operator._merged_json["job_id"]
                    update_job_for_repair(operator, hook, job_id, run_state)
                    latest_repair_id = hook.get_latest_repair_id(operator.run_id)
                    repair_json = {"run_id": operator.run_id, "rerun_all_failed_tasks": True}
                    if latest_repair_id is not None:
                        repair_json["latest_repair_id"] = latest_repair_id
                    if "job_parameters" in operator._merged_json:
                        repair_json["job_parameters"] = operator._merged_json["job_parameters"]
                    hook.repair_run(repair_json)
                    _handle_databricks_operator_execution(operator, hook, log, context)
                    return
                raise AirflowException(error_message)

            log.info("%s in run state: %s", operator.task_id, run_state)
            log.info("View run status, Spark UI, and logs at %s", run_page_url)
            log.info("Sleeping for %s seconds.", operator.polling_period_seconds)
            time.sleep(operator.polling_period_seconds)

    log.info("View run status, Spark UI, and logs at %s", run_page_url)


def is_repair_reason_match_exist(operator: Any, run_state: RunState) -> bool:
    """
    Check if the repair reason matches the run state message.

    :param operator: Databricks operator being handled
    :param run_state: Run state of the Databricks job
    :return: True if repair reason matches the run state message, False otherwise
    """
    return any(reason in run_state.state_message for reason in operator.databricks_repair_reason_new_settings)


def update_job_for_repair(operator: Any, hook: Any, job_id: int, run_state: RunState) -> None:
    """
    Update job settings(partial) to repair the run with all failed tasks.

    :param operator: Databricks operator being handled
    :param hook: Databricks hook
    :param job_id: Job ID of Databricks
    :param run_state: Run state of the Databricks job
    """
    repair_reason = next(
        (
            reason
            for reason in operator.databricks_repair_reason_new_settings
            if reason in run_state.state_message
        ),
        None,
    )
    if repair_reason is not None:
        new_settings_json = normalise_json_content(
            operator.databricks_repair_reason_new_settings[repair_reason]
        )
        hook.update_job(job_id=job_id, json=new_settings_json)


def _handle_deferrable_databricks_operator_execution(operator, hook, log, context) -> None:
    """
    Handle the Airflow + Databricks lifecycle logic for deferrable Databricks operators.

    :param operator: Databricks async operator being handled
    :param context: Airflow context
    """
    job_id = hook.get_job_id(operator.run_id)
    if operator.do_xcom_push and context is not None:
        context["ti"].xcom_push(key=XCOM_JOB_ID_KEY, value=job_id)
    if operator.do_xcom_push and context is not None:
        context["ti"].xcom_push(key=XCOM_RUN_ID_KEY, value=operator.run_id)
    log.info("Run submitted with run_id: %s", operator.run_id)

    run_page_url = hook.get_run_page_url(operator.run_id)
    if operator.do_xcom_push and context is not None:
        context["ti"].xcom_push(key=XCOM_RUN_PAGE_URL_KEY, value=run_page_url)
    log.info("View run status, Spark UI, and logs at %s", run_page_url)

    if operator.wait_for_termination:
        run_info = hook.get_run(operator.run_id)
        run_state = RunState(**run_info["state"])
        if not run_state.is_terminal:
            operator.defer(
                trigger=DatabricksExecutionTrigger(
                    run_id=operator.run_id,
                    databricks_conn_id=operator.databricks_conn_id,
                    polling_period_seconds=operator.polling_period_seconds,
                    retry_limit=operator.databricks_retry_limit,
                    retry_delay=operator.databricks_retry_delay,
                    retry_args=operator.databricks_retry_args,
                    run_page_url=run_page_url,
                    repair_run=getattr(operator, "repair_run", False),
                ),
                method_name=DEFER_METHOD_NAME,
            )
        else:
            failed_tasks = extract_failed_task_errors(hook, run_info, run_state)
            operator.execute_complete(
                context=context,
                event={
                    "run_id": operator.run_id,
                    "run_page_url": run_page_url,
                    "run_state": run_state.to_json(),
                    "repair_run": getattr(operator, "repair_run", False),
                    "errors": failed_tasks,
                },
            )


def _handle_deferrable_databricks_operator_completion(event: dict, log: Logger) -> None:
    validate_trigger_event(event)
    run_state = RunState.from_json(event["run_state"])
    run_page_url = event["run_page_url"]
    errors = event["errors"]
    log.info("View run status, Spark UI, and logs at %s", run_page_url)

    if run_state.is_successful:
        log.info("Job run completed successfully.")
        return

    error_message = f"Job run failed with terminal state: {run_state} and with the errors {errors}"

    if event.get("repair_run"):
        log.warning(
            "%s but since repair run is set, repairing the run with all failed tasks",
            error_message,
        )
        return
    raise AirflowException(error_message)


# Mapping of task definition keys (in the runs/submit JSON) to the dict-shaped
# parameter sub-key into which Airflow ``self.params`` will be auto-injected.
# Tasks whose only parameter field is ``List[str]`` (e.g. spark_python_task,
# spark_jar_task, spark_submit_task) are intentionally omitted because there is
# no canonical way to convert a key/value dict to positional/CLI arguments.
_DICT_PARAM_FIELD_BY_TASK = {
    "notebook_task": "base_parameters",
    "python_wheel_task": "named_parameters",
    "sql_task": "parameters",
    "run_job_task": "job_parameters",
}

# Parameter slots in run-now payload that Databricks API rejects when combined with job_parameters
_RUN_NOW_PARAM_SLOTS_CONFLICTING_WITH_JOB_PARAMETERS = (
    "notebook_params",
    "python_params",
    "jar_params",
    "spark_submit_params",
    "python_named_params",
    "dbt_commands",
)


def _get_forwardable_dag_params(params: Mapping[str, Any]) -> dict[str, Any]:
    """Return the Dag params that can be forwarded to Databricks."""
    # A Param that resolves to None has no value to forward, and the Databricks payload has no
    # slot for null. The dict() round-trip is what resolves each Param: ParamsDict.items() yields
    # the Param objects themselves, none of which would ever compare equal to None.
    return {key: value for key, value in dict(params).items() if value is not None}


def _inject_airflow_params_into_task(task: dict, params: dict) -> None:
    """Set dict-shaped per-task parameter fields from ``params`` if they are not already set."""
    for task_key, field in _DICT_PARAM_FIELD_BY_TASK.items():
        task_def = task.get(task_key)
        if isinstance(task_def, dict) and not task_def.get(field):
            task_def[field] = dict(params)


def _inject_openlineage_context_into_task_parameters(task: dict, context: Context) -> None:
    """Inject OpenLineage context into each dict-shaped parameter field supported by a task."""
    from airflow.providers.databricks.utils.openlineage import (
        inject_openlineage_context_into_databricks_job_parameters,
    )

    for task_key, field in _DICT_PARAM_FIELD_BY_TASK.items():
        task_def = task.get(task_key)
        if isinstance(task_def, dict):
            task_def[field] = inject_openlineage_context_into_databricks_job_parameters(
                job_parameters=task_def.get(field) or {}, context=context
            )


def _coerce_json_to_dict(json: Any) -> dict[str, Any]:
    if json is None:
        return {}
    if isinstance(json, Mapping):
        return dict(json)
    if isinstance(json, str):
        return _parse_json_string_to_dict(json)
    raise DatabricksOperatorPayloadError(
        f"Databricks json payload must resolve to a mapping, not {type(json).__name__}."
    )


def _parse_json_string_to_dict(json: str) -> dict[str, Any]:
    """
    Parse a rendered ``json`` payload string into a dict.

    A templated ``json`` payload may render to a string in two shapes:

    * valid JSON (double-quoted keys/values), or
    * a Python dict literal (single-quoted), which is what classic Jinja produces when it renders a
      ``dict`` pulled from XCom, e.g. ``json="{{ ti.xcom_pull(task_ids='payload') }}"``.

    Both are accepted: JSON is tried first, then ``ast.literal_eval`` as a fallback for the dict-literal
    case. Anything that is not a mapping (or cannot be parsed) raises ``DatabricksOperatorPayloadError``.
    Prefer passing an ``XComArg`` (``producer.output``) when possible — it resolves to a real ``dict`` at
    runtime and never goes through this string parser.
    """
    if not json:
        return {}
    try:
        parsed_json = json_utils.loads(json)
    except json_utils.JSONDecodeError:
        try:
            parsed_json = ast.literal_eval(json)
        except (SyntaxError, ValueError, TypeError, MemoryError) as err:
            raise DatabricksOperatorPayloadError(
                "Databricks json payload string must be valid JSON or a Python literal dict."
            ) from err

    if not isinstance(parsed_json, Mapping):
        raise DatabricksOperatorPayloadError(
            f"Databricks json payload must resolve to a mapping, not {type(parsed_json).__name__}."
        )
    return dict(parsed_json)


def _merge_json_with_named_parameters(
    json: Any, named_parameters: Mapping[str, Any | None]
) -> dict[str, Any]:
    merged_json = _coerce_json_to_dict(json)
    merged_json.update(
        (param_name, param_value)
        for param_name, param_value in named_parameters.items()
        if param_value is not None
    )
    return merged_json


class DatabricksJobRunLink(BaseOperatorLink):
    """Constructs a link to monitor a Databricks Job Run."""

    name = "See Databricks Job Run"

    def get_link(
        self,
        operator: BaseOperator,
        *,
        ti_key: TaskInstanceKey,
    ) -> str:
        return XCom.get_value(key=XCOM_RUN_PAGE_URL_KEY, ti_key=ti_key)


class DatabricksCreateJobsOperator(BaseOperator):
    """
    Creates (or resets) a Databricks job using the API endpoint.

    .. seealso::
        https://docs.databricks.com/api/workspace/jobs/create
        https://docs.databricks.com/api/workspace/jobs/reset

    :param json: A JSON object containing API parameters which will be passed
        directly to the ``api/2.2/jobs/create`` endpoint. The other named parameters
        (i.e. ``name``, ``tags``, ``tasks``, etc.) to this operator will
        be merged with this json dictionary if they are provided.
        If there are conflicts during the merge, the named parameters will
        take precedence and override the top level json keys. (templated)
        When templated, ``json`` may resolve to a mapping, a JSON string, or a Python-dict-literal
        string (the latter is what classic Jinja produces when rendering a dict pulled from XCom).
        To avoid the string round-trip, prefer passing an ``XComArg`` (e.g. ``producer.output``),
        which resolves to a real ``dict`` at runtime.

        .. seealso::
            For more information about templating see :ref:`concepts:jinja-templating`.
    :param name: An optional name for the job.
    :param description: An optional description for the job.
    :param tags: A map of tags associated with the job.
    :param tasks: A list of task specifications to be executed by this job.
        Array of objects (JobTaskSettings).
    :param job_clusters: A list of job cluster specifications that can be shared and reused by
        tasks of this job. Array of objects (JobCluster).
    :param environments: A list of task execution environments that the serverless tasks of this
        job reference through their ``environment_key``. Array of objects (JobEnvironment).
    :param email_notifications: Object (JobEmailNotifications).
    :param webhook_notifications: Object (WebhookNotifications).
    :param notification_settings: Optional notification settings.
    :param timeout_seconds: An optional timeout applied to each run of this job.
    :param schedule: Object (CronSchedule).
    :param trigger: A configuration to trigger a run when certain conditions are met, such as a
        file arriving in an external location, a monitored table being updated, or a periodic
        interval elapsing. Object (TriggerSettings).
    :param max_concurrent_runs: An optional maximum allowed number of concurrent runs of the job.
    :param git_source: An optional specification for a remote repository containing the notebooks
        used by this job's notebook tasks. Object (GitSource).
    :param access_control_list: List of permissions to set on the job. Array of object
        (AccessControlRequestForUser) or object (AccessControlRequestForGroup) or object
        (AccessControlRequestForServicePrincipal).

        .. seealso::
            This will only be used on create. In order to reset ACL consider using the Databricks
            UI.
    :param performance_target: Optional performance mode for runs of this job on serverless compute.
        Either ``PERFORMANCE_OPTIMIZED`` (prioritizes fast startup and execution) or
        ``STANDARD`` (enables cost-efficient execution of serverless workloads). The API drops any
        other value instead of rejecting it, so a mistyped ``STANDARD`` raises no error and the run
        falls back to the more expensive default, ``PERFORMANCE_OPTIMIZED``. This field will be
        templated.

        .. seealso::
            https://docs.databricks.com/api/workspace/jobs/create
    :param databricks_conn_id: Reference to the
        :ref:`Databricks connection <howto/connection:databricks>`. (templated)
    :param polling_period_seconds: Controls the rate which we poll for the result of
        this run. By default the operator will poll every 30 seconds.
    :param databricks_retry_limit: Amount of times retry if the Databricks backend is
        unreachable. Its value must be greater than or equal to 1.
    :param databricks_retry_delay: Minimum wait in seconds between retryable attempts when
        using the default retry strategy. The wait uses exponential backoff (doubling after
        each failure, capped at ``2 ** databricks_retry_limit`` seconds). May be a floating
        point number.
    :param databricks_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.

    .. note::
        If ``parameters`` is not set in ``json`` and the operator's ``params`` dict is non-empty,
        the operator's ``params`` are automatically converted to job-level ``parameters`` (a list
        of ``{"name": k, "default": v}`` entries) so that Airflow Dag params can be forwarded as
        Databricks job parameters without hardcoding them in ``json``. Params whose value is
        ``None`` are skipped.

    """

    # Used in airflow.models.BaseOperator
    template_fields: Sequence[str] = (
        "json",
        "name",
        "description",
        "tags",
        "tasks",
        "job_clusters",
        "environments",
        "email_notifications",
        "webhook_notifications",
        "notification_settings",
        "timeout_seconds",
        "schedule",
        "trigger",
        "max_concurrent_runs",
        "git_source",
        "access_control_list",
        "performance_target",
        "databricks_conn_id",
    )
    # Databricks brand color (blue) under white text
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        json: Any | None = None,
        name: str | None = None,
        description: str | None = None,
        tags: dict[str, str] | None = None,
        tasks: list[dict] | None = None,
        job_clusters: list[dict] | None = None,
        environments: list[dict] | None = None,
        email_notifications: dict | None = None,
        webhook_notifications: dict | None = None,
        notification_settings: dict | None = None,
        timeout_seconds: int | None = None,
        schedule: dict | None = None,
        trigger: dict | None = None,
        max_concurrent_runs: int | None = None,
        git_source: dict | None = None,
        access_control_list: list[dict] | None = None,
        performance_target: str | None = None,
        databricks_conn_id: str = "databricks_default",
        polling_period_seconds: int = 30,
        databricks_retry_limit: int = 3,
        databricks_retry_delay: int = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        **kwargs,
    ) -> None:
        """Create a new ``DatabricksCreateJobsOperator``."""
        super().__init__(**kwargs)
        self.json = json
        self.name = name
        self.description = description
        self.tags = tags
        self.tasks = tasks
        self.job_clusters = job_clusters
        self.environments = environments
        self.email_notifications = email_notifications
        self.webhook_notifications = webhook_notifications
        self.notification_settings = notification_settings
        self.timeout_seconds = timeout_seconds
        self.schedule = schedule
        self.trigger = trigger
        self.max_concurrent_runs = max_concurrent_runs
        self.git_source = git_source
        self.access_control_list = access_control_list
        self.performance_target = performance_target
        self.databricks_conn_id = databricks_conn_id
        self.polling_period_seconds = polling_period_seconds
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args

    def _get_named_json_parameters(self) -> dict[str, Any | None]:
        return {
            "name": self.name,
            "description": self.description,
            "tags": self.tags,
            "tasks": self.tasks,
            "job_clusters": self.job_clusters,
            "environments": self.environments,
            "email_notifications": self.email_notifications,
            "webhook_notifications": self.webhook_notifications,
            "notification_settings": self.notification_settings,
            "timeout_seconds": self.timeout_seconds,
            "schedule": self.schedule,
            "trigger": self.trigger,
            "max_concurrent_runs": self.max_concurrent_runs,
            "git_source": self.git_source,
            "access_control_list": self.access_control_list,
            "performance_target": self.performance_target,
        }

    def _get_merged_json(self) -> dict[str, Any]:
        return _merge_json_with_named_parameters(self.json, self._get_named_json_parameters())

    @cached_property
    def _hook(self):
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller="DatabricksCreateJobsOperator",
        )

    def execute(self, context: Context) -> int:
        json = cast("dict[str, Any]", normalise_json_content(self._get_merged_json()))
        if "name" not in json:
            raise AirflowException("Missing required parameter: name")
        job_id = self._hook.find_job_id_by_name(json["name"])
        if not json.get("parameters") and (forwardable_params := _get_forwardable_dag_params(self.params)):
            json["parameters"] = [{"name": k, "default": v} for k, v in forwardable_params.items()]
        if job_id is None:
            return self._hook.create_job(json)
        self._hook.reset_job(str(job_id), json)
        return job_id


class DatabricksSubmitRunOperator(ResumableJobMixin, BaseOperator):
    """
    Submits a Spark job run to Databricks using the api/2.2/jobs/runs/submit API endpoint.

    See: https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunsSubmit

    There are three ways to instantiate this operator.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksSubmitRunOperator`

    :param tasks: Array of Objects(RunSubmitTaskSettings) <= 100 items.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunsSubmit
    :param json: A JSON object containing API parameters which will be passed
        directly to the ``api/2.2/jobs/runs/submit`` endpoint. The other named parameters
        (i.e. ``spark_jar_task``, ``notebook_task``..) to this operator will
        be merged with this json dictionary if they are provided.
        If there are conflicts during the merge, the named parameters will
        take precedence and override the top level json keys. (templated)
        When templated, ``json`` may resolve to a mapping, a JSON string, or a Python-dict-literal
        string (the latter is what classic Jinja produces when rendering a dict pulled from XCom).
        To avoid the string round-trip, prefer passing an ``XComArg`` (e.g. ``producer.output``),
        which resolves to a real ``dict`` at runtime.

        .. seealso::
            For more information about templating see :ref:`concepts:jinja-templating`.
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunsSubmit
    :param spark_jar_task: The main class and parameters for the JAR task. Note that
        the actual JAR is specified in the ``libraries``.
        *EITHER* ``spark_jar_task`` *OR* ``notebook_task`` *OR* ``spark_python_task``
        *OR* ``spark_submit_task`` *OR* ``pipeline_task`` *OR* ``dbt_task`` should be specified.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/2.0/jobs.html#jobssparkjartask
    :param notebook_task: The notebook path and parameters for the notebook task.
        *EITHER* ``spark_jar_task`` *OR* ``notebook_task`` *OR* ``spark_python_task``
        *OR* ``spark_submit_task`` *OR* ``pipeline_task`` *OR* ``dbt_task`` should be specified.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/2.0/jobs.html#jobsnotebooktask
    :param spark_python_task: The python file path and parameters to run the python file with.
        *EITHER* ``spark_jar_task`` *OR* ``notebook_task`` *OR* ``spark_python_task``
        *OR* ``spark_submit_task`` *OR* ``pipeline_task`` *OR* ``dbt_task`` should be specified.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/2.0/jobs.html#jobssparkpythontask
    :param spark_submit_task: Parameters needed to run a spark-submit command.
        *EITHER* ``spark_jar_task`` *OR* ``notebook_task`` *OR* ``spark_python_task``
        *OR* ``spark_submit_task`` *OR* ``pipeline_task`` *OR* ``dbt_task`` should be specified.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/2.0/jobs.html#jobssparksubmittask
    :param pipeline_task: Parameters needed to execute a Delta Live Tables pipeline task.
        The provided dictionary must contain at least ``pipeline_id`` field!
        *EITHER* ``spark_jar_task`` *OR* ``notebook_task`` *OR* ``spark_python_task``
        *OR* ``spark_submit_task`` *OR* ``pipeline_task`` *OR* ``dbt_task`` should be specified.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/2.0/jobs.html#jobspipelinetask
    :param dbt_task: Parameters needed to execute a dbt task.
        The provided dictionary must contain at least the ``commands`` field and the
        ``git_source`` parameter also needs to be set.
        *EITHER* ``spark_jar_task`` *OR* ``notebook_task`` *OR* ``spark_python_task``
        *OR* ``spark_submit_task`` *OR* ``pipeline_task`` *OR* ``dbt_task`` should be specified.
        This field will be templated.

    :param new_cluster: Specs for a new cluster on which this task will be run.
        *EITHER* ``new_cluster`` *OR* ``existing_cluster_id`` should be specified
        (except when ``pipeline_task`` is used).
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/2.0/jobs.html#jobsclusterspecnewcluster
    :param existing_cluster_id: ID for existing cluster on which to run this task.
        *EITHER* ``new_cluster`` *OR* ``existing_cluster_id`` should be specified
        (except when ``pipeline_task`` is used).
        This field will be templated.
    :param libraries: Libraries which this run will use.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/2.0/jobs.html#managedlibrarieslibrary
    :param environments: A list of task execution environments that the serverless tasks of this
        run reference through their ``environment_key``. Array of objects (JobEnvironment).
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/api/workspace/jobs/submit#environments
    :param run_name: The run name used for this task.
        By default this will be set to the Airflow ``task_id``. This ``task_id`` is a
        required parameter of the superclass ``BaseOperator``.
        This field will be templated.
    :param idempotency_token: an optional token that can be used to guarantee the idempotency of job run
        requests. If a run with the provided token already exists, the request does not create a new run but
        returns the ID of the existing run instead.  This token must have at most 64 characters.
    :param access_control_list: optional list of dictionaries representing Access Control List (ACL) for
        a given job run.  Each dictionary consists of the following fields - specific subject (``user_name`` for
        users, or ``group_name`` for groups), and ``permission_level`` for that subject.  See Jobs API
        documentation for more details.
    :param wait_for_termination: if we should wait for termination of the job run. ``True`` by default.
    :param timeout_seconds: The timeout for this run. By default a value of 0 is used
        which means to have no timeout.
        This field will be templated.
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        By default and in the common case this will be ``databricks_default``. To use
        token based authentication, provide the key ``token`` in the extra field for the
        connection and create the key ``host`` and leave the ``host`` field empty. (templated)
    :param polling_period_seconds: Controls the rate which we poll for the result of
        this run. By default the operator will poll every 30 seconds.
    :param databricks_retry_limit: Amount of times retry if the Databricks backend is
        unreachable. Its value must be greater than or equal to 1.
    :param databricks_retry_delay: Minimum wait in seconds between retryable attempts when
        using the default retry strategy. The wait uses exponential backoff (doubling after
        each failure, capped at ``2 ** databricks_retry_limit`` seconds). May be a floating
        point number.
    :param databricks_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.
    :param do_xcom_push: Whether we should push run_id and run_page_url to xcom.
    :param git_source: Optional specification of a remote git repository from which
        supported task types are retrieved.
    :param performance_target: Optional performance mode for the run on serverless compute.
        Either ``PERFORMANCE_OPTIMIZED`` (prioritizes fast startup and execution) or
        ``STANDARD`` (enables cost-efficient execution of serverless workloads). The API drops any
        other value instead of rejecting it, so a mistyped ``STANDARD`` raises no error and the run
        falls back to the more expensive default, ``PERFORMANCE_OPTIMIZED``. This field will be
        templated.

        .. seealso::
            https://docs.databricks.com/api/workspace/jobs/submit
    :param deferrable: Run operator in the deferrable mode.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunsSubmit
    :param openlineage_inject_parent_job_info: If True, injects OpenLineage parent job information
        into dict-shaped task parameters and the ``new_cluster`` ``spark_conf`` so the Databricks
        job can emit a ``parentRunFacet`` linking back to the Airflow task. Defaults to the
        ``openlineage.spark_inject_parent_job_info`` config value.
    :param openlineage_inject_transport_info: If True, injects OpenLineage transport configuration
        into the ``new_cluster`` ``spark_conf`` so the Spark job sends OL events to the same backend
        as Airflow. Defaults to the ``openlineage.spark_inject_transport_info`` config value.
    :param durable: When ``True`` (the default), the Databricks run id is persisted to task state
        before polling begins so that a worker crash and retry reconnects to the existing run
        instead of submitting a duplicate. Set to ``False`` to always submit a fresh run on retry.
        Requires Airflow 3.3+; on earlier versions it is silently ignored.

    .. note::
        If the operator's ``params`` dict is non-empty, it is automatically forwarded into the
        dict-shaped parameter slot of every task in ``json`` whose corresponding field is empty:
        ``notebook_task.base_parameters``, ``python_wheel_task.named_parameters``,
        ``sql_task.parameters``, ``run_job_task.job_parameters``. Tasks whose only parameter
        field is ``List[str]`` (``spark_jar_task``, ``spark_python_task``, ``spark_submit_task``)
        are skipped because there is no canonical mapping from a key/value dict to a positional
        argument list. Params whose value is ``None`` are skipped.
    """

    external_id_key = "databricks_run_id"

    # Used in airflow.models.BaseOperator
    template_fields: Sequence[str] = (
        "json",
        "tasks",
        "spark_jar_task",
        "notebook_task",
        "spark_python_task",
        "spark_submit_task",
        "pipeline_task",
        "dbt_task",
        "new_cluster",
        "existing_cluster_id",
        "libraries",
        "environments",
        "run_name",
        "timeout_seconds",
        "idempotency_token",
        "access_control_list",
        "git_source",
        "performance_target",
        "databricks_conn_id",
    )
    template_ext: Sequence[str] = (".json-tpl",)
    # Databricks brand color (blue) under white text
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"
    operator_extra_links = (DatabricksJobRunLink(),)

    def __init__(
        self,
        *,
        json: Any | None = None,
        tasks: list[object] | None = None,
        spark_jar_task: dict[str, str] | None = None,
        notebook_task: dict[str, str] | None = None,
        spark_python_task: dict[str, str | list[str]] | None = None,
        spark_submit_task: dict[str, list[str]] | None = None,
        pipeline_task: dict[str, str] | None = None,
        dbt_task: dict[str, str | list[str]] | None = None,
        new_cluster: dict[str, object] | None = None,
        existing_cluster_id: str | None = None,
        libraries: list[dict[str, Any]] | None = None,
        environments: list[dict[str, Any]] | None = None,
        run_name: str | None = None,
        timeout_seconds: int | None = None,
        databricks_conn_id: str = "databricks_default",
        polling_period_seconds: int = 30,
        databricks_retry_limit: int = 3,
        databricks_retry_delay: int = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        do_xcom_push: bool = True,
        idempotency_token: str | None = None,
        access_control_list: list[dict[str, str]] | None = None,
        wait_for_termination: bool = True,
        git_source: dict[str, str] | None = None,
        performance_target: str | None = None,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        openlineage_inject_parent_job_info: bool = conf.getboolean(
            "openlineage", "spark_inject_parent_job_info", fallback=False
        ),
        openlineage_inject_transport_info: bool = conf.getboolean(
            "openlineage", "spark_inject_transport_info", fallback=False
        ),
        durable: bool | None = None,
        **kwargs,
    ) -> None:
        """Create a new ``DatabricksSubmitRunOperator``."""
        # Named here (not left to **kwargs) so default_args reaches it on every
        # supported Airflow version.
        if durable is not None:
            kwargs["durable"] = durable
        super().__init__(**kwargs)
        self.json = json
        self.tasks = tasks
        self.spark_jar_task = spark_jar_task
        self.notebook_task = notebook_task
        self.spark_python_task = spark_python_task
        self.spark_submit_task = spark_submit_task
        self.pipeline_task = pipeline_task
        self.dbt_task = dbt_task
        self.new_cluster = new_cluster
        self.existing_cluster_id = existing_cluster_id
        self.libraries = libraries
        self.environments = environments
        self.run_name = run_name
        self.timeout_seconds = timeout_seconds
        self.idempotency_token = idempotency_token
        self.access_control_list = access_control_list
        self.git_source = git_source
        self.performance_target = performance_target
        self.databricks_conn_id = databricks_conn_id
        self.polling_period_seconds = polling_period_seconds
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args
        self.wait_for_termination = wait_for_termination
        if self.outlets and not self.wait_for_termination:
            self.log.warning(
                "`outlets` are set with `wait_for_termination=False`. This means that an Asset event "
                "will be emitted when the Databricks run is submitted, not when the table is refreshed."
            )

        self.deferrable = deferrable
        self.openlineage_inject_parent_job_info = openlineage_inject_parent_job_info
        self.openlineage_inject_transport_info = openlineage_inject_transport_info

        # This variable will be used in case our task gets killed.
        self.run_id: int | None = None
        self.do_xcom_push = do_xcom_push

    def _get_named_json_parameters(self) -> dict[str, Any | None]:
        return {
            "tasks": self.tasks,
            "spark_jar_task": self.spark_jar_task,
            "notebook_task": self.notebook_task,
            "spark_python_task": self.spark_python_task,
            "spark_submit_task": self.spark_submit_task,
            "pipeline_task": self.pipeline_task,
            "dbt_task": self.dbt_task,
            "new_cluster": self.new_cluster,
            "existing_cluster_id": self.existing_cluster_id,
            "libraries": self.libraries,
            "environments": self.environments,
            "run_name": self.run_name,
            "timeout_seconds": self.timeout_seconds,
            "idempotency_token": self.idempotency_token,
            "access_control_list": self.access_control_list,
            "git_source": self.git_source,
            "performance_target": self.performance_target,
        }

    def _get_merged_json(self) -> dict[str, Any]:
        json = _merge_json_with_named_parameters(self.json, self._get_named_json_parameters())
        if "run_name" not in json:
            json["run_name"] = self.task_id
        return json

    @staticmethod
    def _validate_merged_json(json: Mapping[str, Any]) -> None:
        if "dbt_task" in json and "git_source" not in json:
            raise DatabricksOperatorPayloadError("git_source is required for dbt_task")
        pipeline_task = json.get("pipeline_task")
        if (
            isinstance(pipeline_task, Mapping)
            and "pipeline_id" in pipeline_task
            and "pipeline_name" in pipeline_task
        ):
            raise DatabricksOperatorPayloadError(
                "'pipeline_name' is not allowed in conjunction with 'pipeline_id'"
            )

    @cached_property
    def _hook(self):
        return self._get_hook(caller="DatabricksSubmitRunOperator")

    def _get_hook(self, caller: str) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=caller,
        )

    def execute(self, context: Context):
        if self.deferrable:
            normalised = self._prepare_submit_json(context)
            self.run_id = self._hook.submit_run(normalised)
            _handle_deferrable_databricks_operator_execution(self, self._hook, self.log, context)
        else:
            return self.execute_resumable(context)

    def _prepare_submit_json(self, context: Context) -> dict[str, Any]:
        # Work on an isolated deep copy so the per-task ``params`` injection below cannot mutate the
        # (templated) named fields (e.g. ``self.tasks`` / ``self.notebook_task``) in place, which would
        # break re-rendering on a retry. ``self.json`` and the named template fields are never written.
        json = copy.deepcopy(self._get_merged_json())
        self._validate_merged_json(json)
        # Validate payload types up front so an invalid payload fails before any Databricks API call
        # (parity with DatabricksRunNowOperator). The payload is re-normalised after param injection below.
        normalise_json_content(json)
        if (
            isinstance(json.get("pipeline_task"), Mapping)
            and json["pipeline_task"].get("pipeline_id") is None
            and json["pipeline_task"].get("pipeline_name")
        ):
            # If pipeline_id is not provided, we need to fetch it from the pipeline_name
            pipeline_name = json["pipeline_task"]["pipeline_name"]
            json["pipeline_task"] = dict(json["pipeline_task"])
            json["pipeline_task"]["pipeline_id"] = self._hook.find_pipeline_id_by_name(pipeline_name)
            del json["pipeline_task"]["pipeline_name"]

        if forwardable_params := _get_forwardable_dag_params(self.params):
            tasks = json.get("tasks")
            if isinstance(tasks, list):
                for task in tasks:
                    if isinstance(task, dict):
                        _inject_airflow_params_into_task(task, forwardable_params)
            else:
                _inject_airflow_params_into_task(json, forwardable_params)

        if self.openlineage_inject_parent_job_info or self.openlineage_inject_transport_info:
            self.log.info("Automatic injection of OpenLineage information is enabled.")
            json = self._inject_openlineage_properties_into_databricks_job(json, context)

        return cast("dict[str, Any]", normalise_json_content(json))

    def _inject_openlineage_properties_into_databricks_job(self, json: dict, context: Context) -> dict:
        if self.openlineage_inject_parent_job_info:
            try:
                context_json = copy.deepcopy(json)
                tasks = context_json.get("tasks")
                if isinstance(tasks, list):
                    for task in tasks:
                        if isinstance(task, dict):
                            _inject_openlineage_context_into_task_parameters(task, context)
                else:
                    _inject_openlineage_context_into_task_parameters(context_json, context)
                json = context_json
            except Exception as e:
                self.log.warning(
                    "An error occurred while trying to inject OpenLineage context. "
                    "Databricks task parameters have not been modified by OpenLineage.",
                    exc_info=e,
                )

        try:
            from airflow.providers.databricks.utils.openlineage import (
                inject_openlineage_properties_into_databricks_job,
            )

            return inject_openlineage_properties_into_databricks_job(
                job=json,
                context=context,
                inject_parent_job_info=self.openlineage_inject_parent_job_info,
                inject_transport_info=self.openlineage_inject_transport_info,
            )
        except Exception as e:
            self.log.warning(
                "An error occurred while trying to inject OpenLineage information. "
                "Databricks job has not been modified by OpenLineage.",
                exc_info=e,
            )
            return json

    def submit_job(self, context: Context) -> int:
        normalised = self._prepare_submit_json(context)
        # Set run_id the instant the run exists so on_kill can cancel it even if the worker dies
        # before polling begins.
        self.run_id = self._hook.submit_run(normalised)
        self.log.info("Run submitted with run_id: %s", self.run_id)
        return self.run_id

    def get_job_status(self, external_id: JsonValue, context: Context) -> str:
        return fetch_run_status(self._hook, external_id, poll_interval=self.polling_period_seconds)

    def is_job_active(self, status: str) -> bool:
        return is_run_active(status)

    def is_job_succeeded(self, status: str) -> bool:
        return is_run_succeeded(status)

    def poll_until_complete(self, external_id: JsonValue, context: Context) -> None:
        # submit_job and the stored external id are always Databricks run ids (int).
        self.run_id = cast("int", external_id)
        # The run already exists here (fresh submit logged in submit_job, or reconnect logged by the
        # mixin), so the poll helper must not announce a submission.
        _handle_databricks_operator_execution(self, self._hook, self.log, context, announce_submission=False)
        # The helper pushed run_id/run_page_url xcoms; record that so get_job_result does not push again.
        self._run_xcoms_pushed = True

    def get_job_result(self, external_id: JsonValue, context: Context) -> None:
        self.run_id = cast("int", external_id)
        # The already-succeeded retry path skips polling, so push the run xcoms here for parity with the
        # normal success path. When polling ran, poll_until_complete already pushed them.
        if not getattr(self, "_run_xcoms_pushed", False) and self.do_xcom_push and context is not None:
            context["ti"].xcom_push(key=XCOM_RUN_ID_KEY, value=self.run_id)
            context["ti"].xcom_push(key=XCOM_RUN_PAGE_URL_KEY, value=self._hook.get_run_page_url(self.run_id))
        return None

    def on_kill(self):
        if self.run_id:
            self._hook.cancel_run(self.run_id)
            self.log.info(
                "Task: %s with run_id: %s was requested to be cancelled.", self.task_id, self.run_id
            )
        else:
            self.log.error("Error: Task: %s with invalid run_id was requested to be cancelled.", self.task_id)

    def execute_complete(self, context: dict | None, event: dict):
        _handle_deferrable_databricks_operator_completion(event, self.log)


class DatabricksRunNowOperator(ResumableJobMixin, BaseOperator):
    """
    Runs an existing Spark job run to Databricks using the api/2.2/jobs/run-now API endpoint.

    See: https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow

    There are two ways to instantiate this operator.

    In the first way, you can take the JSON payload that you typically use
    to call the ``api/2.2/jobs/run-now`` endpoint and pass it directly
    to our ``DatabricksRunNowOperator`` through the ``json`` parameter.
    For example ::

        json = {
            "job_id": 42,
            "job_parameters": {"dry-run": "true", "oldest-time-to-consider": "1457570074236"},
        }

        notebook_run = DatabricksRunNowOperator(task_id="notebook_run", json=json)

    Another way to accomplish the same thing is to use the named parameters
    of the ``DatabricksRunNowOperator`` directly. Note that there is exactly
    one named parameter for each top level parameter in the ``run-now``
    endpoint. In this method, your code would look like this: ::

        job_id = 42

        dbt_commands = ["dbt deps", "dbt seed", "dbt run"]

        notebook_params = {"dry-run": "true", "oldest-time-to-consider": "1457570074236"}

        python_params = ["douglas adams", "42"]

        jar_params = ["douglas adams", "42"]

        spark_submit_params = ["--class", "org.apache.spark.examples.SparkPi"]

        notebook_run = DatabricksRunNowOperator(
            job_id=job_id,
            dbt_commands=dbt_commands,
            notebook_params=notebook_params,
            python_params=python_params,
            jar_params=jar_params,
            spark_submit_params=spark_submit_params,
        )

    In the case where both the json parameter **AND** the named parameters
    are provided, they will be merged together. If there are conflicts during the merge,
    the named parameters will take precedence and override the top level ``json`` keys.

    Currently the named parameters that ``DatabricksRunNowOperator`` supports are
        - ``job_id``
        - ``job_name``
        - ``job_parameters``
        - ``json``
        - ``dbt_commands``
        - ``notebook_params``
        - ``python_params``
        - ``python_named_parameters``
        - ``jar_params``
        - ``spark_submit_params``
        - ``idempotency_token``
        - ``performance_target``
        - ``repair_run``
        - ``databricks_repair_reason_new_settings``
        - ``cancel_previous_runs``

    :param job_id: the job_id of the existing Databricks job.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow
    :param job_name: the name of the existing Databricks job.
        It must exist only one job with the specified name.
        ``job_id`` and ``job_name`` are mutually exclusive.
        This field will be templated.

    :param job_parameters: A dict from keys to values that override or augment the job's
        parameters for this run. Job parameters are passed to any of the job's tasks that
        accept key-value parameters. Job parameters supersede ``notebook_params``, ``python_params``,
        ``python_named_parameters``, ``jar_params``, ``spark_submit_params``, and they cannot be used in
        combination.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/en/workflows/jobs/settings.html#add-parameters-for-all-job-tasks

    :param json: A JSON object containing API parameters which will be passed
        directly to the ``api/2.2/jobs/run-now`` endpoint. The other named parameters
        (i.e. ``notebook_params``, ``spark_submit_params``..) to this operator will
        be merged with this json dictionary if they are provided.
        If there are conflicts during the merge, the named parameters will
        take precedence and override the top level json keys. (templated)
        When templated, ``json`` may resolve to a mapping, a JSON string, or a Python-dict-literal
        string (the latter is what classic Jinja produces when rendering a dict pulled from XCom).
        To avoid the string round-trip, prefer passing an ``XComArg`` (e.g. ``producer.output``),
        which resolves to a real ``dict`` at runtime.

        .. seealso::
            For more information about templating see :ref:`concepts:jinja-templating`.
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow

    :param dbt_commands: A list containing the dbt commands to run using the dbt command line
        interface. This field will be templated.

        .. seealso::
            https://docs.databricks.com/en/jobs/dbt.html

    :param notebook_params: A dict from keys to values for jobs with notebook task,
        e.g. "notebook_params": {"name": "john doe", "age":  "35"}.
        The map is passed to the notebook and will be accessible through the
        dbutils.widgets.get function. See Widgets for more information.
        If not specified upon run-now, the triggered run will use the
        job's base parameters. notebook_params cannot be
        specified in conjunction with jar_params. The json representation
        of this field (i.e. {"notebook_params":{"name":"john doe","age":"35"}})
        cannot exceed 10,000 bytes.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/user-guide/notebooks/widgets.html
    :param python_params: A list of parameters for jobs with python tasks,
        e.g. "python_params": ["john doe", "35"].
        The parameters will be passed to python file as command line parameters.
        If specified upon run-now, it would overwrite the parameters specified in job setting.
        The json representation of this field (i.e. {"python_params":["john doe","35"]})
        cannot exceed 10,000 bytes.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow
    :param python_named_params: A list of named parameters for jobs with python wheel tasks,
        e.g. "python_named_params": {"name": "john doe", "age":  "35"}.
        If specified upon run-now, it would overwrite the parameters specified in job setting.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow
    :param jar_params: A list of parameters for jobs with JAR tasks,
        e.g. "jar_params": ["john doe", "35"].
        The parameters will be passed to JAR file as command line parameters.
        If specified upon run-now, it would overwrite the parameters specified in
        job setting.
        The json representation of this field (i.e. {"jar_params":["john doe","35"]})
        cannot exceed 10,000 bytes.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow
    :param spark_submit_params: A list of parameters for jobs with spark submit task,
        e.g. "spark_submit_params": ["--class", "org.apache.spark.examples.SparkPi"].
        The parameters will be passed to spark-submit script as command line parameters.
        If specified upon run-now, it would overwrite the parameters specified
        in job setting.
        The json representation of this field cannot exceed 10,000 bytes.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow
    :param idempotency_token: an optional token that can be used to guarantee the idempotency of job run
        requests. If a run with the provided token already exists, the request does not create a new run but
        returns the ID of the existing run instead.  This token must have at most 64 characters.
    :param performance_target: Optional performance mode for this run on serverless compute, overriding
        the performance target defined at the job level. Either ``PERFORMANCE_OPTIMIZED`` (prioritizes
        fast startup and execution) or ``STANDARD`` (enables cost-efficient execution of serverless
        workloads). The API drops any other value instead of rejecting it, so a mistyped ``STANDARD``
        raises no error and the run falls back to the more expensive default, ``PERFORMANCE_OPTIMIZED``.
        This field will be templated.

        .. seealso::
            https://docs.databricks.com/api/workspace/jobs/runnow
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        By default and in the common case this will be ``databricks_default``. To use
        token based authentication, provide the key ``token`` in the extra field for the
        connection and create the key ``host`` and leave the ``host`` field empty. (templated)
    :param polling_period_seconds: Controls the rate which we poll for the result of
        this run. By default, the operator will poll every 30 seconds.
    :param databricks_retry_limit: Amount of times retry if the Databricks backend is
        unreachable. Its value must be greater than or equal to 1.
    :param databricks_retry_delay: Minimum wait in seconds between retryable attempts when
        using the default retry strategy. The wait uses exponential backoff (doubling after
        each failure, capped at ``2 ** databricks_retry_limit`` seconds). May be a floating
        point number.
    :param databricks_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.
    :param do_xcom_push: Whether we should push run_id and run_page_url to xcom.
    :param wait_for_termination: if we should wait for termination of the job run. ``True`` by default.
    :param deferrable: Run operator in the deferrable mode.
    :param openlineage_inject_parent_job_info: If True, injects the standardized OpenLineage parent-run
        context into the ``OPENLINEAGE_CONTEXT`` job parameter so Databricks tasks can link their
        OpenLineage events back to the Airflow task. Defaults to the
        ``openlineage.spark_inject_parent_job_info`` config value.
    :param repair_run: Repair the databricks run in case of failure.
    :param databricks_repair_reason_new_settings: A dict of reason and new_settings JSON object for which
            to repair the run. `None` by default. `None` means to repair at all cases with existing job
            settings otherwise check whether `RunState` state_message contains reason and
            update job settings as per new_settings using databricks partial job update endpoint
            (https://docs.databricks.com/api/workspace/jobs/update). If nothing is matched, then repair
            will not get triggered.
    :param cancel_previous_runs: Cancel all existing running jobs before submitting new one.
    :param durable: When ``True`` (the default), the Databricks run id is persisted to task state
        before polling begins so that a worker crash and retry reconnects to the existing run
        instead of triggering a duplicate run of the same job. Set to ``False`` to always trigger a
        fresh run on retry. Requires Airflow 3.3+; on earlier versions it is silently ignored.
    :param resume_on_retry: When ``True`` (the default), a retry that finds the stored run failed, timed
        out or canceled repairs it instead of triggering a new run. Set to ``False`` to trigger a new run
        instead. Unlike ``repair_run``, this acts between tries, not within one. Requires Airflow 3.5+.
        Only applies when ``deferrable=False``.
    :param forward_dag_params: Whether to forward Dag-level params as ``job_parameters``
        when no ``job_parameters`` are specified. (default: ``True``)

    .. note::
        If ``job_parameters`` is not set in ``json`` and the operator's ``params`` dict is
        non-empty, the operator's ``params`` are automatically forwarded as ``job_parameters``
        so that Airflow Dag params can be passed dynamically to Databricks runs without
        hardcoding them in ``json``. Params whose value is ``None`` are skipped. Set
        ``forward_dag_params=False`` to disable this.
        Note that the Databricks API does not permit ``job_parameters`` to be used in combination
        with ``notebook_params``, ``python_params``, ``jar_params``, ``spark_submit_params``,
        ``python_named_params``, or ``dbt_commands``; auto-forwarding is automatically skipped
        when any of those parameters are set.
    """

    external_id_key = "databricks_run_now_id"

    # Used in airflow.models.BaseOperator
    template_fields: Sequence[str] = (
        "json",
        "job_id",
        "job_name",
        "job_parameters",
        "dbt_commands",
        "notebook_params",
        "python_params",
        "python_named_params",
        "jar_params",
        "spark_submit_params",
        "idempotency_token",
        "performance_target",
        "databricks_conn_id",
    )
    template_ext: Sequence[str] = (".json-tpl",)
    # Databricks brand color (blue) under white text
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"
    operator_extra_links = (DatabricksJobRunLink(),)

    def __init__(
        self,
        *,
        job_id: str | None = None,
        job_name: str | None = None,
        job_parameters: dict[str, str] | None = None,
        json: Any | None = None,
        dbt_commands: list[str] | None = None,
        notebook_params: dict[str, str] | None = None,
        python_params: list[str] | None = None,
        jar_params: list[str] | None = None,
        spark_submit_params: list[str] | None = None,
        python_named_params: dict[str, str] | None = None,
        idempotency_token: str | None = None,
        performance_target: str | None = None,
        databricks_conn_id: str = "databricks_default",
        polling_period_seconds: int = 30,
        databricks_retry_limit: int = 3,
        databricks_retry_delay: int = 1,
        databricks_retry_args: dict[Any, Any] | None = None,
        do_xcom_push: bool = True,
        wait_for_termination: bool = True,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        openlineage_inject_parent_job_info: bool = conf.getboolean(
            "openlineage", "spark_inject_parent_job_info", fallback=False
        ),
        repair_run: bool = False,
        databricks_repair_reason_new_settings: dict[str, Any] | None = None,
        cancel_previous_runs: bool = False,
        forward_dag_params: bool = True,
        durable: bool | None = None,
        resume_on_retry: bool | None = None,
        **kwargs,
    ) -> None:
        """Create a new ``DatabricksRunNowOperator``."""
        # Named here (not left to **kwargs) so default_args reaches it on every
        # supported Airflow version.
        if durable is not None:
            kwargs["durable"] = durable
        super().__init__(**kwargs)
        # Set, not forwarded: the mixin only accepts resume_on_retry from Airflow 3.5.
        if resume_on_retry is not None:
            if resume_on_retry and not AIRFLOW_V_3_5_PLUS:
                warnings.warn(
                    "`resume_on_retry` has no effect on Airflow versions below 3.5.",
                    UserWarning,
                    stacklevel=2,
                )
            self.resume_on_retry = resume_on_retry
        self.json = json
        self.job_id = job_id
        self.job_name = job_name
        self.job_parameters = job_parameters
        self.dbt_commands = dbt_commands
        self.notebook_params = notebook_params
        self.python_params = python_params
        self.python_named_params = python_named_params
        self.jar_params = jar_params
        self.spark_submit_params = spark_submit_params
        self.idempotency_token = idempotency_token
        self.performance_target = performance_target
        self.databricks_conn_id = databricks_conn_id
        self.polling_period_seconds = polling_period_seconds
        self.databricks_retry_limit = databricks_retry_limit
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_args = databricks_retry_args
        self.wait_for_termination = wait_for_termination
        if self.outlets and not self.wait_for_termination:
            self.log.warning(
                "`outlets` are set with `wait_for_termination=False`. This means that an Asset event "
                "will be emitted when the Databricks run is submitted, not when the table is refreshed."
            )
        self.deferrable = deferrable
        self.openlineage_inject_parent_job_info = openlineage_inject_parent_job_info
        self.repair_run = repair_run
        self.databricks_repair_reason_new_settings = databricks_repair_reason_new_settings or {}
        self.cancel_previous_runs = cancel_previous_runs
        self.forward_dag_params = forward_dag_params

        # This variable will be used in case our task gets killed.
        self.run_id: int | None = None
        self.do_xcom_push = do_xcom_push

    def _get_named_json_parameters(self) -> dict[str, Any | None]:
        return {
            "job_id": self.job_id,
            "job_name": self.job_name,
            "job_parameters": self.job_parameters,
            "dbt_commands": self.dbt_commands,
            "notebook_params": self.notebook_params,
            "python_params": self.python_params,
            "python_named_params": self.python_named_params,
            "jar_params": self.jar_params,
            "spark_submit_params": self.spark_submit_params,
            "idempotency_token": self.idempotency_token,
            "performance_target": self.performance_target,
        }

    def _get_merged_json(self) -> dict[str, Any]:
        return _merge_json_with_named_parameters(self.json, self._get_named_json_parameters())

    @staticmethod
    def _validate_merged_json(json: Mapping[str, Any]) -> None:
        if "job_id" in json and "job_name" in json:
            raise DatabricksOperatorPayloadError("Argument 'job_name' is not allowed with argument 'job_id'")

    @cached_property
    def _hook(self):
        return self._get_hook(caller="DatabricksRunNowOperator")

    def _get_hook(self, caller: str) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=caller,
        )

    def execute(self, context: Context):
        if self.deferrable:
            json = self._prepare_run_now_json(context)
            self.run_id = self._hook.run_now(json)
            _handle_deferrable_databricks_operator_execution(self, self._hook, self.log, context)
        else:
            return self.execute_resumable(context)

    def _build_run_now_payload(self, context: Context) -> dict[str, Any]:
        # Utility to build the run payload: merge, validate, resolve job_name -> job_id, inject params.
        # Kept separate from cancel_previous_runs so the reconnect path can rebuild the payload
        # (for repair_run) without re-cancelling the run it is reconnecting to.
        json = self._get_merged_json()
        self._validate_merged_json(json)
        # Validate payload types before touching the hook so an invalid payload fails fast,
        # before find_job_id_by_name hits the Databricks API.
        json = cast("dict[str, Any]", normalise_json_content(json))
        hook = self._hook
        if "job_name" in json:
            job_id = hook.find_job_id_by_name(json["job_name"])
            if job_id is None:
                raise DatabricksOperatorPayloadError(
                    f"Job ID for job name {json['job_name']} can not be found"
                )
            json["job_id"] = job_id
            del json["job_name"]

        return self._inject_run_now_job_parameters(json, context)

    def _inject_run_now_job_parameters(self, json: dict[str, Any], context: Context) -> dict[str, Any]:
        if (
            self.forward_dag_params
            and not json.get("job_parameters")
            and not any(k in json for k in _RUN_NOW_PARAM_SLOTS_CONFLICTING_WITH_JOB_PARAMETERS)
            and (forwardable_params := _get_forwardable_dag_params(self.params))
        ):
            json["job_parameters"] = forwardable_params

        if self.openlineage_inject_parent_job_info:
            if any(k in json for k in _RUN_NOW_PARAM_SLOTS_CONFLICTING_WITH_JOB_PARAMETERS):
                self.log.info(
                    "Skipping OpenLineage parent job information injection because the Databricks "
                    "run uses a legacy parameter slot that cannot be combined with job_parameters."
                )
            else:
                json = self._inject_openlineage_properties_into_databricks_job(json, context)

        return json

    def _inject_openlineage_properties_into_databricks_job(
        self, json: dict[str, Any], context: Context
    ) -> dict[str, Any]:
        try:
            from airflow.providers.databricks.utils.openlineage import (
                inject_openlineage_context_into_databricks_job_parameters,
            )

            json = dict(json)
            json["job_parameters"] = inject_openlineage_context_into_databricks_job_parameters(
                job_parameters=json.get("job_parameters", {}), context=context
            )
            return json
        except Exception as e:
            self.log.warning(
                "An error occurred while trying to inject OpenLineage context. "
                "Databricks job parameters have not been modified by OpenLineage.",
                exc_info=e,
            )
            return json

    def _prepare_run_now_json(self, context: Context) -> dict[str, Any]:
        json = self._build_run_now_payload(context)
        if self.cancel_previous_runs:
            if (job_id := json.get("job_id")) is None:
                raise ValueError(
                    "cancel_previous_runs=True requires either job_id or job_name to be provided."
                )
            self._hook.cancel_all_runs(job_id)

        self._merged_json = json
        return json

    def submit_job(self, context: Context) -> int:
        json = self._prepare_run_now_json(context)
        # Set run_id the instant the run exists so on_kill can cancel it even if the worker dies
        # before polling begins.
        self.run_id = self._hook.run_now(json)
        self.log.info("Run submitted with run_id: %s", self.run_id)
        return self.run_id

    def get_job_status(self, external_id: JsonValue, context: Context) -> str:
        return fetch_run_status(self._hook, external_id, poll_interval=self.polling_period_seconds)

    def is_job_active(self, status: str) -> bool:
        return is_run_active(status)

    def is_job_succeeded(self, status: str) -> bool:
        return is_run_succeeded(status)

    def resume_failed_job(self, external_id: JsonValue, status: str, context: Context) -> JsonValue | None:
        # cancel_previous_runs keeps only the newest run going; reviving this one would break that.
        if not is_run_repairable(status) or self.cancel_previous_runs:
            return None
        run_id = cast("int", external_id)
        self._merged_json = self._build_run_now_payload(context)
        if self.databricks_repair_reason_new_settings:
            run_state = self._hook.get_run_state(run_id)
            if not is_repair_reason_match_exist(self, run_state):
                return None
            update_job_for_repair(self, self._hook, self._merged_json["job_id"], run_state)
        repair_json: dict[str, Any] = {"run_id": run_id, "rerun_all_failed_tasks": True}
        latest_repair_id = self._hook.get_latest_repair_id(run_id)
        if latest_repair_id is not None:
            repair_json["latest_repair_id"] = latest_repair_id
        if "job_parameters" in self._merged_json:
            repair_json["job_parameters"] = self._merged_json["job_parameters"]
        # set this before repairing so on_kill can cancel the run while a lost reply is re-checked.
        self.run_id = run_id
        self._hook.repair_run(repair_json)
        return run_id

    def poll_until_complete(self, external_id: JsonValue, context: Context) -> None:
        # submit_job and the stored external id are always Databricks run ids (int).
        self.run_id = cast("int", external_id)
        # On reconnect submit_job did not run, so rebuild the merged payload (read by the repair path
        # in the poll helper). _build_run_now_payload resolves job_name -> job_id but omits
        # cancel_previous_runs, which would otherwise cancel the run we are reconnecting to.
        if not getattr(self, "_merged_json", None):
            self._merged_json = self._build_run_now_payload(context)
        # The run already exists here (fresh submit logged in submit_job, or reconnect logged by the
        # mixin), so the poll helper must not announce a submission.
        _handle_databricks_operator_execution(self, self._hook, self.log, context, announce_submission=False)
        # The helper pushed run_id/run_page_url xcoms; record that so get_job_result does not push again.
        self._run_xcoms_pushed = True

    def get_job_result(self, external_id: JsonValue, context: Context) -> None:
        self.run_id = cast("int", external_id)
        # The already-succeeded retry path skips polling, so push the run xcoms here for parity with the
        # normal success path. When polling ran, poll_until_complete already pushed them.
        if not getattr(self, "_run_xcoms_pushed", False) and self.do_xcom_push and context is not None:
            context["ti"].xcom_push(key=XCOM_RUN_ID_KEY, value=self.run_id)
            context["ti"].xcom_push(key=XCOM_RUN_PAGE_URL_KEY, value=self._hook.get_run_page_url(self.run_id))
        return None

    def execute_complete(self, context: Context, event: dict[str, Any] | None = None) -> None:
        if event:
            if event.get("run_state"):
                run_state = RunState.from_json(event["run_state"])
                if event.get("repair_run"):
                    event["repair_run"] = event["repair_run"] and (
                        not self.databricks_repair_reason_new_settings
                        or is_repair_reason_match_exist(self, run_state)
                    )
            _handle_deferrable_databricks_operator_completion(event, self.log)
            if event.get("repair_run"):
                self.repair_run = False
                self.run_id = event["run_id"]
                job_id = self._hook.get_job_id(self.run_id)
                update_job_for_repair(self, self._hook, job_id, run_state)
                latest_repair_id = self._hook.get_latest_repair_id(self.run_id)
                repair_json = {"run_id": self.run_id, "rerun_all_failed_tasks": True}
                if latest_repair_id is not None:
                    repair_json["latest_repair_id"] = latest_repair_id
                # Reconstruct the payload from the (re-rendered) template fields + named params instead
                # of reading a mutated self.json: on a deferral resume this is a fresh process, so any
                # value written to self.json in execute() is gone. _get_merged_json() also recovers a
                # job_parameters supplied via the named ``job_parameters=`` argument, not only inside json=.
                merged = self._inject_run_now_job_parameters(self._get_merged_json(), context)
                if "job_parameters" in merged:
                    repair_json["job_parameters"] = merged["job_parameters"]
                self._hook.repair_run(repair_json)
                _handle_deferrable_databricks_operator_execution(self, self._hook, self.log, context)

    def on_kill(self) -> None:
        if self.run_id:
            self._hook.cancel_run(self.run_id)
            self.log.info(
                "Task: %s with run_id: %s was requested to be cancelled.", self.task_id, self.run_id
            )
        else:
            self.log.error("Error: Task: %s with invalid run_id was requested to be cancelled.", self.task_id)


class DatabricksSQLStatementsOperator(DatabricksSQLStatementsMixin, BaseOperator):
    """
    Submits a Databricks SQL Statement to Databricks using the api/2.0/sql/statements/ API endpoint.

    See: https://docs.databricks.com/api/workspace/statementexecution

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksSQLStatementsOperator`

    :param statement: The SQL statement to execute. The statement can optionally be parameterized,
        see parameters. (templated)
    :param warehouse_id: Warehouse upon which to execute a statement.
    :param catalog: Sets default catalog for statement execution, similar to USE CATALOG in SQL.
    :param schema: Sets default schema for statement execution, similar to USE SCHEMA in SQL.
    :param parameters: A list of parameters to pass into a SQL statement containing parameter markers. (templated)

        .. seealso::
            https://docs.databricks.com/api/workspace/statementexecution/executestatement#parameters
    :param wait_for_termination: if we should wait for termination of the statement execution. ``True`` by default.
    :param databricks_conn_id: Reference to the :ref:`Databricks connection <howto/connection:databricks>`.
        By default and in the common case this will be ``databricks_default``. To use
        token based authentication, provide the key ``token`` in the extra field for the
        connection and create the key ``host`` and leave the ``host`` field empty. (templated)
    :param polling_period_seconds: Controls the rate which we poll for the result of
        this statement. By default the operator will poll every 30 seconds.
    :param databricks_retry_limit: Amount of times retry if the Databricks backend is
        unreachable. Its value must be greater than or equal to 1.
    :param databricks_retry_delay: Minimum wait in seconds between retryable attempts when
        using the default retry strategy. The wait uses exponential backoff (doubling after
        each failure, capped at ``2 ** databricks_retry_limit`` seconds). May be a floating
        point number.
    :param databricks_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.
    :param do_xcom_push: Whether we should push statement_id to xcom.:
    :param timeout: The timeout for the Airflow task executing the SQL statement. By default a value of 3600 seconds is used.
    :param deferrable: Run operator in the deferrable mode.
    :param query_tags: Optional dictionary of query tags to attach to the SQL statement. Tags are
        passed as the ``query_tags`` field in the Databricks Statement Execution REST API request body.
        See https://docs.databricks.com/api/workspace/statementexecution/executestatement
    :param include_airflow_query_tags: If True, add Airflow DAG/task/run metadata as query tags.
        Defaults to True.
    """

    # Used in airflow.models.BaseOperator
    template_fields: Sequence[str] = ("databricks_conn_id", "query_tags", "statement", "parameters")
    template_ext: Sequence[str] = (".json-tpl",)
    # Databricks brand color (blue) under white text
    ui_color = "#1CB1C2"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        statement: str,
        warehouse_id: str,
        *,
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
    ) -> None:
        """Create a new ``DatabricksSQLStatementsOperator``."""
        super().__init__(**kwargs)
        self.statement = statement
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
        if self.outlets and not self.wait_for_termination:
            self.log.warning(
                "`outlets` are set with `wait_for_termination=False`. This means that an Asset event "
                "will be emitted when the SQL statement is submitted, not when the table is refreshed."
            )
        self.deferrable = deferrable
        self.query_tags = query_tags or {}
        self.include_airflow_query_tags = include_airflow_query_tags

        # This variable will be used in case our task gets killed.
        self.statement_id: str | None = None

        self.timeout = timeout
        self.do_xcom_push = do_xcom_push

    @cached_property
    def _hook(self):
        return self._get_hook(caller="DatabricksSQLStatementsOperator")

    def _get_hook(self, caller: str) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=caller,
        )

    def execute(self, context: Context):
        tags = build_query_tags(context, self.query_tags, self.include_airflow_query_tags)
        json = {
            "statement": self.statement,
            "warehouse_id": self.warehouse_id,
            "catalog": self.catalog,
            "schema": self.schema,
            "parameters": self.parameters,
            # We set the wait timeout to 0s as that seems the appropriate way for our deferrable version
            # support of the operator. For synchronous version, we still poll on the statement
            # execution state.
            "wait_timeout": "0s",
        }
        if tags:
            json["query_tags"] = dict_to_query_tag_list(tags)
        self.statement_id = self._hook.post_sql_statement(json)
        if self.do_xcom_push and context is not None:
            context["ti"].xcom_push(key=XCOM_STATEMENT_ID_KEY, value=self.statement_id)

        self.log.info("SQL Statement submitted with statement_id: %s", self.statement_id)
        if not self.wait_for_termination:
            return
        if self.deferrable:
            self._handle_deferrable_execution(defer_method_name=DEFER_METHOD_NAME)  # type: ignore[misc]
        else:
            self._handle_execution()  # type: ignore[misc]

    def get_openlineage_facets_on_complete(self, _) -> OperatorLineage:
        """Implement _on_complete because we use statement_id."""
        from airflow.providers.common.compat.openlineage.facet import (
            ExternalQueryRunFacet,
            SQLJobFacet,
        )
        from airflow.providers.openlineage.extractors import OperatorLineage
        from airflow.providers.openlineage.sqlparser import DatabaseInfo, SQLParser

        db_info = DatabaseInfo(
            scheme="databricks",
            authority=self._hook.host,
            database=self.catalog,
            is_uppercase_names=False,
            # Other args will not be used as we'll not query DB for details, we only do sql parsing.
        )

        sql_parser = SQLParser(
            dialect="databricks",
            default_schema=self.schema or "default",
        )

        run_facets = {}
        if self.statement_id:
            run_facets["externalQuery"] = ExternalQueryRunFacet(
                externalQueryId=self.statement_id, source=sql_parser.create_namespace(db_info)
            )
        job_facets = {"sql": SQLJobFacet(query=SQLParser.normalize_sql(self.statement))}

        query = f"{self.statement}"
        if self.parameters:
            # Catalog, schema or table can be parameterized, so it's crucial to fill them before parsing
            for param in self.parameters:
                query = query.replace(f":{param['name']}", param.get("value") or "null")

        parser_result = None
        try:
            # Try performing offline sql parsing, without db access,
            parser_result = sql_parser.generate_openlineage_metadata_from_sql(
                sql=query,
                database_info=db_info,
                database=None,  # Provided in db_info
                use_connection=False,  # Prevents DB call for table details, that will fail with API
                sqlalchemy_engine=None,  # Not needed when use_connection is False
                hook=None,  # type: ignore[arg-type] # Not needed when use_connection is False
            )
        except Exception as e:
            self.log.debug("OpenLineage failed to parse query `%s` with error %s", query, e)

        return OperatorLineage(
            inputs=parser_result.inputs if parser_result else [],
            outputs=parser_result.outputs if parser_result else [],
            job_facets=parser_result.job_facets if parser_result else job_facets,
            run_facets={**parser_result.run_facets, **run_facets} if parser_result else run_facets,
        )


class DatabricksTaskBaseOperator(ResumableJobMixin, BaseOperator, ABC):
    """
    Base class for operators that are run as Databricks job tasks or tasks within a Databricks workflow.

    :param caller: The name of the caller operator to be used in the logs.
    :param databricks_conn_id: The name of the Airflow connection to use.
    :param databricks_task_key: An optional task_key used to refer to the task by Databricks API. By
        default this will be set to the hash of ``dag_id + task_id``.
    :param databricks_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.
    :param databricks_retry_delay: Minimum wait in seconds between retryable attempts when
        using the default retry strategy (exponential backoff). May be a floating point number.
    :param databricks_retry_limit: Amount of times to retry if the Databricks backend is unreachable.
    :param deferrable: Whether to run the operator in the deferrable mode.
    :param existing_cluster_id: ID for existing cluster on which to run this task.
    :param job_cluster_key: The key for the job cluster.
    :param new_cluster: Specs for a new cluster on which this task will be run.
    :param notebook_packages: A list of the Python libraries to be installed on the cluster running the
        notebook.
    :param notebook_params: A dict of key-value pairs to be passed as optional params to the notebook task.
    :param polling_period_seconds: Controls the rate which we poll for the result of this notebook job run.
    :param wait_for_termination: if we should wait for termination of the job run. ``True`` by default.
    :param workflow_run_metadata: Metadata for the workflow run. This is used when the operator is used within
        a workflow. It is expected to be a dictionary containing the run_id and conn_id for the workflow.
    :param max_retries: Databricks task retry count. Use ``-1`` for unlimited retries.
    :param min_retry_interval_millis: Minimum interval between Databricks task retries.
    :param retry_on_timeout: Whether Databricks retries timed-out tasks.
    :param durable: Whether to reconnect to an already-submitted run on retry instead of
        submitting a new one. Only applies outside a ``DatabricksWorkflowTaskGroup``.
    """

    external_id_key = "databricks_task_run_id"

    template_fields: Sequence[str] = ("databricks_conn_id",)

    def __init__(
        self,
        caller: str = "DatabricksTaskBaseOperator",
        databricks_conn_id: str = "databricks_default",
        databricks_task_key: str = "",
        databricks_retry_args: dict[Any, Any] | None = None,
        databricks_retry_delay: int = 1,
        databricks_retry_limit: int = 3,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        existing_cluster_id: str = "",
        job_cluster_key: str = "",
        new_cluster: dict[str, Any] | None = None,
        polling_period_seconds: int = 5,
        wait_for_termination: bool = True,
        workflow_run_metadata: dict[str, Any] | None = None,
        max_retries: int | str | None = None,
        min_retry_interval_millis: int | str | None = None,
        retry_on_timeout: bool | str | None = None,
        durable: bool | None = None,
        **kwargs: Any,
    ):
        # Named here (not left to **kwargs) so default_args reaches it on every
        # supported Airflow version.
        if durable is not None:
            kwargs["durable"] = durable
        self.caller = caller
        self.databricks_conn_id = databricks_conn_id
        self._databricks_task_key = databricks_task_key
        self.databricks_retry_args = databricks_retry_args
        self.databricks_retry_delay = databricks_retry_delay
        self.databricks_retry_limit = databricks_retry_limit
        self.deferrable = deferrable
        self.existing_cluster_id = existing_cluster_id
        self.job_cluster_key = job_cluster_key
        self.new_cluster = new_cluster or {}
        self.polling_period_seconds = polling_period_seconds
        self.wait_for_termination = wait_for_termination
        self.workflow_run_metadata = workflow_run_metadata
        self.max_retries = max_retries
        self.min_retry_interval_millis = min_retry_interval_millis
        self.retry_on_timeout = retry_on_timeout

        self.databricks_run_id: int | None = None
        self._run_xcoms_pushed = False

        super().__init__(**kwargs)

        if self._databricks_workflow_task_group is not None:
            self.operator_extra_links = (
                WorkflowJobRunLink(),
                WorkflowJobRepairSingleTaskLink(),
            )
        else:
            # Databricks does not support repair for non-workflow tasks, hence do not show the repair link.
            self.operator_extra_links = (DatabricksJobRunLink(),)

    @cached_property
    def _hook(self) -> DatabricksHook:
        return self._get_hook(caller=self.caller)

    def _get_hook(self, caller: str) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            retry_limit=self.databricks_retry_limit,
            retry_delay=self.databricks_retry_delay,
            retry_args=self.databricks_retry_args,
            caller=caller,
        )

    @cached_property
    def databricks_task_key(self) -> str:
        return self._generate_databricks_task_key()

    def _generate_databricks_task_key(
        self, task_id: str | None = None, task_dict: dict[str, BaseOperator] | None = None
    ) -> str:
        """Create a databricks task key using the hash of dag_id and task_id."""
        if task_id:
            if not task_dict:
                raise ValueError(
                    "Must pass task_dict if task_id is provided in _generate_databricks_task_key."
                )
            _task = task_dict.get(task_id)
            if _task and hasattr(_task, "databricks_task_key"):
                _databricks_task_key = _task.databricks_task_key
            else:
                task_key = f"{self.dag_id}__{task_id}".encode()
                _databricks_task_key = hashlib.md5(task_key).hexdigest()
            return _databricks_task_key
        if not self._databricks_task_key or len(self._databricks_task_key) > 100:
            self.log.info(
                "databricks_task_key has not be provided or the provided one exceeds 100 characters and will be truncated by the Databricks API. This will cause failure when trying to monitor the task. A task_key will be generated using the hash value of dag_id+task_id"
            )
            task_key = f"{self.dag_id}__{self.task_id}".encode()
            self._databricks_task_key = hashlib.md5(task_key).hexdigest()
            self.log.info("Generated databricks task_key: %s", self._databricks_task_key)
        return self._databricks_task_key

    @property
    def _databricks_workflow_task_group(self) -> DatabricksWorkflowTaskGroup | None:
        """
        Traverse up parent TaskGroups until the `is_databricks` flag associated with the root DatabricksWorkflowTaskGroup is found.

        If found, returns the task group. Otherwise, return None.
        """
        parent_tg: TaskGroup | DatabricksWorkflowTaskGroup | None = self.task_group

        while parent_tg:
            if getattr(parent_tg, "is_databricks", False):
                return parent_tg  # type: ignore[return-value]

            if getattr(parent_tg, "task_group", None):
                parent_tg = parent_tg.task_group
            else:
                return None

        return None

    @abstractmethod
    def _get_task_base_json(self) -> dict[str, Any]:
        """Get the base json for the task."""
        raise NotImplementedError()

    def _retry_settings(self) -> dict[str, Any]:
        """Databricks-native task retry settings that were explicitly provided."""
        settings: dict[str, Any] = {}
        if self.max_retries is not None:
            settings["max_retries"] = int(self.max_retries)
        if self.min_retry_interval_millis is not None:
            settings["min_retry_interval_millis"] = int(self.min_retry_interval_millis)
        if self.retry_on_timeout is not None:
            retry_on_timeout = self.retry_on_timeout
            if isinstance(retry_on_timeout, str):
                retry_on_timeout = retry_on_timeout.strip().lower() in ("true", "1", "yes")
            settings["retry_on_timeout"] = bool(retry_on_timeout)
        return settings

    def _has_retry_settings(self) -> bool:
        """Whether any Databricks-native retry field is explicitly configured."""
        if self._retry_settings():
            return True
        task_config = getattr(self, "task_config", {}) or {}
        return any(
            task_config.get(key) is not None
            for key in ("max_retries", "min_retry_interval_millis", "retry_on_timeout")
        )

    def _resolved_max_retries(self) -> int | None:
        """Return the resolved ``max_retries`` value, with operator args taking precedence."""
        task_config = getattr(self, "task_config", {}) or {}
        max_retries = self.max_retries if self.max_retries is not None else task_config.get("max_retries")

        if isinstance(max_retries, bool) or max_retries is None:
            return None
        if isinstance(max_retries, str):
            try:
                return int(max_retries)
            except ValueError:
                self.log.warning(
                    "Ignoring unparsable max_retries value %r; treating as no retry limit configured.",
                    max_retries,
                )
                return None
        if not isinstance(max_retries, int):
            return None
        return max_retries

    def _get_run_json(self) -> dict[str, Any]:
        """Get run json to be used for task submissions."""
        if self.new_cluster and self.existing_cluster_id:
            raise ValueError("Both new_cluster and existing_cluster_id are set. Only one should be set.")
        cluster: dict[str, Any]
        if self.new_cluster:
            cluster = {"new_cluster": self.new_cluster}
        elif self.existing_cluster_id:
            cluster = {"existing_cluster_id": self.existing_cluster_id}
        else:
            raise ValueError("Must specify either existing_cluster_id or new_cluster.")

        if not self._has_retry_settings():
            # No retry settings: keep the legacy single-task runs/submit shape unchanged.
            return {"run_name": self.databricks_task_key, **self._get_task_base_json(), **cluster}

        # Retry settings are per-task SubmitTask fields, so submit the single task explicitly.
        # The explicit task_key also gives monitoring a stable task to look up.
        task = {
            **self._get_task_base_json(),
            "task_key": self.databricks_task_key,
            **self._retry_settings(),
            **cluster,
        }
        return {"run_name": self.databricks_task_key, "tasks": [task]}

    def _launch_job(self, context: Context | None = None) -> int | None:
        """Launch the job on Databricks."""
        run_json = self._get_run_json()
        # Return as soon as the run exists. A page URL lookup or an xcom push here would run
        # before the mixin can persist the run id, so a failure would strand the run and let the
        # retry submit a duplicate.
        self.databricks_run_id = self._hook.submit_run(run_json)
        self.log.info("Run submitted with run_id: %s", self.databricks_run_id)
        return self.databricks_run_id

    def _record_run_details(self, context: Context) -> None:
        """Log the run page URL and push the run xcoms, at most once per attempt."""
        if self._run_xcoms_pushed or self.databricks_run_id is None:
            return
        url = self._hook.get_run_page_url(self.databricks_run_id)
        self.log.info("Check the job run in Databricks: %s", url)
        ti = context.get("ti") if context else None
        if self.do_xcom_push and ti is not None:
            ti.xcom_push(key=XCOM_RUN_ID_KEY, value=self.databricks_run_id)
            ti.xcom_push(key=XCOM_RUN_PAGE_URL_KEY, value=url)
        self._run_xcoms_pushed = True

    def _handle_terminal_run_state(self, run_state: RunState, errors: list) -> None:
        """Handle the terminal state of the run."""
        if run_state.life_cycle_state != RunLifeCycleState.TERMINATED.value:
            raise AirflowException(
                f"Databricks job failed with state {run_state.life_cycle_state}. Message: {run_state.state_message}. Errors: {errors}"
            )
        if not run_state.is_successful:
            raise AirflowException(
                f"Task failed. Final state {run_state.result_state}. Reason: {run_state.state_message}. Errors: {errors}"
            )
        self.log.info("Task succeeded. Final state %s.", run_state.result_state)

    def _get_current_databricks_task(self) -> dict[str, Any]:
        """Retrieve the Databricks task corresponding to the current Airflow task."""
        if self.databricks_run_id is None:
            raise ValueError("Databricks job not yet launched. Please run launch_notebook_job first.")
        tasks = self._hook.get_run_tasks(self.databricks_run_id)

        # Because the task_key remains the same across multiple runs, and the Databricks API does not return
        # tasks sorted by their attempts/start time, we sort the tasks by start time. This ensures that we
        # map the latest attempt (whose status is to be monitored) of the task run to the task_key while
        # building the {task_key: task} map below.
        sorted_task_runs = sorted(tasks, key=lambda x: x["start_time"])

        return {task["task_key"]: task for task in sorted_task_runs}[self.databricks_task_key]

    def _escape_template_field(
        self,
        field_name: str,
        context: Context,
        jinja_env: jinja2.Environment,
    ) -> None:
        # Respect DAG or cluster policies that dynamically remove fields from template_fields.
        if field_name not in self.template_fields:
            return
        value = getattr(self, field_name, None)
        if not value:
            return
        defined_vars = set(context) | set(jinja_env.globals)
        setattr(
            self,
            field_name,
            _escape_databricks_references(
                value,
                escape_run_id=self._databricks_workflow_task_group is not None,
                logger=self.log,
                task_id=self.task_id,
                defined_vars=defined_vars,
            ),
        )

    def _convert_to_databricks_workflow_task(
        self,
        relevant_upstreams: list[str],
        task_dict: dict[str, BaseOperator],
        context: Context | None = None,
    ) -> dict[str, object]:
        """Convert the operator to a Databricks workflow task that can be a task in a workflow."""
        operator_proxy = self
        if context is not None:
            fields_to_render = [f for f in self.template_fields if f != "workflow_run_metadata"]
            if fields_to_render:
                _validate_workflow_xcom_args(self, fields_to_render, task_dict=task_dict, context=context)
                # prepare_for_execution locks the proxy (_lock_for_execution = True) so attribute updates
                # during rendering do not write back to _BaseOperator__init_kwargs on the parent task.
                operator_proxy = self.prepare_for_execution()
                # Clear metadata on the proxy to avoid premature resolution of the launch task's XComArg;
                # self.workflow_run_metadata on the DAG remains an unresolved XComArg for member execution.
                operator_proxy.workflow_run_metadata = None
                operator_proxy.render_template_fields(context)

        base_task_json = operator_proxy._get_task_base_json()

        result = {
            "depends_on": [
                {"task_key": self._generate_databricks_task_key(task_id, task_dict)}
                for task_id in self.upstream_task_ids
                if task_id in relevant_upstreams
            ],
            **base_task_json,
            "task_key": self.databricks_task_key,
            **operator_proxy._retry_settings(),
        }

        trigger_rule_value = (
            self.trigger_rule.value if hasattr(self.trigger_rule, "value") else str(self.trigger_rule)
        )
        databricks_run_if = _TRIGGER_RULE_TO_DATABRICKS_RUN_IF.get(trigger_rule_value)
        if databricks_run_if:
            self.log.info(
                "Mapping Airflow trigger_rule '%s' to Databricks run_if '%s' for task '%s'",
                trigger_rule_value,
                databricks_run_if,
                self.task_id,
            )
            result["run_if"] = databricks_run_if
        else:
            self.log.info(
                "No Databricks run_if mapping for Airflow trigger_rule '%s' on task '%s'; "
                "using Databricks default (ALL_SUCCESS)",
                trigger_rule_value,
                self.task_id,
            )

        if operator_proxy.existing_cluster_id and operator_proxy.job_cluster_key:
            raise ValueError(
                "Both existing_cluster_id and job_cluster_key are set. Only one can be set per task."
            )
        if operator_proxy.existing_cluster_id:
            result["existing_cluster_id"] = operator_proxy.existing_cluster_id
        elif operator_proxy.job_cluster_key:
            result["job_cluster_key"] = operator_proxy.job_cluster_key

        return result

    def monitor_databricks_job(self) -> None:
        """
        Monitor the Databricks job until it terminates and surface its result.

        Picks one of three monitoring strategies, depending on whether Databricks-native retry
        attempts can occur and whether the operator runs inside a ``DatabricksWorkflowTaskGroup``:

        * standalone with native retries -> :meth:`_monitor_submit_run`, following the submit run
          whose own terminal state already accounts for every retry attempt.
        * workflow task with native retries -> :meth:`_monitor_workflow_task`, following the task's
          latest attempt and tolerating in-flight retries until they are exhausted (or, for unlimited
          retries, until the shared run is terminal).
        * otherwise -> :meth:`_monitor_single_attempt`, following one attempt and reporting as soon
          as it terminates (the historical behaviour, unchanged).
        """
        if self.databricks_run_id is None:
            raise ValueError("Databricks job not yet launched. Please run launch_notebook_job first.")

        max_retries = self._resolved_max_retries()
        if max_retries is None or (max_retries != -1 and max_retries <= 0):
            self._monitor_single_attempt()
        elif self._databricks_workflow_task_group is None:
            self._monitor_submit_run()
        else:
            self._monitor_workflow_task()

    def _log_task_state(self, run_state: RunState) -> None:
        self.log.info(
            "Current state of the databricks task %s is %s",
            self.databricks_task_key,
            run_state.life_cycle_state,
        )

    def _defer_on_run(
        self,
        run_id: int,
        *,
        workflow_run_id: int | None = None,
        databricks_task_key: str | None = None,
        max_retries: int | None = None,
    ) -> None:
        """Defer monitoring of ``run_id`` to the trigger, optionally with workflow-task context."""
        self.defer(
            trigger=DatabricksExecutionTrigger(
                run_id=run_id,
                databricks_conn_id=self.databricks_conn_id,
                polling_period_seconds=self.polling_period_seconds,
                retry_limit=self.databricks_retry_limit,
                retry_delay=self.databricks_retry_delay,
                retry_args=self.databricks_retry_args,
                caller=self.caller,
                workflow_run_id=workflow_run_id,
                databricks_task_key=databricks_task_key,
                max_retries=max_retries,
            ),
            method_name=DEFER_METHOD_NAME,
        )

    def _monitor_single_attempt(self) -> None:
        """Follow this task's attempt run and report as soon as it terminates (no native retries)."""
        current_task_run_id = self._get_current_databricks_task()["run_id"]
        run = self._hook.get_run(current_task_run_id)
        self.log.info("Check the task run in Databricks: %s", run["run_page_url"])
        run_state = RunState(**run["state"])
        self._log_task_state(run_state)

        if self.deferrable and not run_state.is_terminal:
            self._defer_on_run(current_task_run_id)

        while not run_state.is_terminal:
            time.sleep(self.polling_period_seconds)
            run = self._hook.get_run(current_task_run_id)
            run_state = RunState(**run["state"])
            self._log_task_state(run_state)

        errors = extract_failed_task_errors(self._hook, run, run_state)
        self._handle_terminal_run_state(run_state, errors)

    def _monitor_workflow_task(self) -> None:
        """
        Follow this task's latest attempt within a shared workflow run, tolerating native retries.

        Inside a ``DatabricksWorkflowTaskGroup`` the run holds sibling tasks, so the operator must
        report when its own task finishes rather than wait for the whole run. A failed attempt is
        final once finite retries are exhausted; unlimited retries fall back to the workflow run's
        terminal state. Each poll re-resolves the latest attempt for the task key.
        """
        workflow_run_id = self.databricks_run_id
        if workflow_run_id is None:
            raise ValueError("Databricks job not yet launched. Please run launch_notebook_job first.")
        current_task = self._get_current_databricks_task()
        current_task_run_id = current_task["run_id"]
        run = self._hook.get_run(current_task_run_id)
        self.log.info("Check the task run in Databricks: %s", run["run_page_url"])
        run_state = RunState(**run["state"])
        self._log_task_state(run_state)
        attempt_number = current_task.get("attempt_number")

        # Defer whenever the outcome is not yet conclusive: a failed attempt with retries still
        # available means a retry may follow, and the trigger waits for it without blocking a worker.
        if self.deferrable and not self._workflow_task_is_conclusive(
            run_state, workflow_run_id, attempt_number
        ):
            self._defer_on_run(
                current_task_run_id,
                workflow_run_id=workflow_run_id,
                databricks_task_key=self.databricks_task_key,
                max_retries=self._resolved_max_retries(),
            )

        while not self._workflow_task_is_conclusive(run_state, workflow_run_id, attempt_number):
            time.sleep(self.polling_period_seconds)
            current_task = self._get_current_databricks_task()
            current_task_run_id = current_task["run_id"]
            run = self._hook.get_run(current_task_run_id)
            run_state = RunState(**run["state"])
            self._log_task_state(run_state)
            attempt_number = current_task.get("attempt_number")

        errors = extract_failed_task_errors(self._hook, run, run_state)
        self._handle_terminal_run_state(run_state, errors)

    def _workflow_task_is_conclusive(
        self, run_state: RunState, workflow_run_id: int, attempt_number: int | None
    ) -> bool:
        """Whether the attempt is final: succeeded, retries exhausted, or the run is terminal."""
        if not run_state.is_terminal:
            return False
        if run_state.is_successful:
            return True
        max_retries = self._resolved_max_retries()
        if (
            max_retries is not None
            and max_retries != -1
            and attempt_number is not None
            and attempt_number >= max_retries
        ):
            return True
        parent_state = RunState(**self._hook.get_run(workflow_run_id)["state"])
        return parent_state.is_terminal

    def _monitor_submit_run(self) -> None:
        """
        Wait for a standalone submit run to terminate, tolerating Databricks-native retries.

        The submit run owns exactly this operator's task, so its own terminal state already
        accounts for every native retry attempt — we follow the run rather than any single attempt.
        """
        run_id = self.databricks_run_id
        if run_id is None:
            raise ValueError("Databricks job not yet launched. Please run launch_notebook_job first.")
        run = self._hook.get_run(run_id)
        self.log.info("Check the job run in Databricks: %s", run["run_page_url"])
        run_state = RunState(**run["state"])
        self.log.info("Current state of the databricks run %s is %s", run_id, run_state.life_cycle_state)

        if self.deferrable and not run_state.is_terminal:
            self._defer_on_run(run_id)

        while not run_state.is_terminal:
            time.sleep(self.polling_period_seconds)
            run = self._hook.get_run(run_id)
            run_state = RunState(**run["state"])
            self.log.info("Current state of the databricks run %s is %s", run_id, run_state.life_cycle_state)

        errors = extract_failed_task_errors(self._hook, run, run_state)
        self._handle_terminal_run_state(run_state, errors)

    def submit_job(self, context: Context) -> int | None:
        return self._launch_job(context=context)

    def get_job_status(self, external_id: JsonValue, context: Context) -> str:
        self.databricks_run_id = cast("int", external_id)
        return fetch_run_status(self._hook, external_id, poll_interval=self.polling_period_seconds)

    def is_job_active(self, status: str) -> bool:
        return is_run_active(status)

    def is_job_succeeded(self, status: str) -> bool:
        return is_run_succeeded(status)

    def poll_until_complete(self, external_id: JsonValue, context: Context) -> None:
        self.databricks_run_id = cast("int", external_id)
        # The mixin's reconnect branch returns from here without reaching get_job_result, so the
        # xcoms must be pushed before monitoring or a crash-recovered attempt leaves them unset.
        self._record_run_details(context)
        if self.wait_for_termination:
            self.monitor_databricks_job()

    def get_job_result(self, external_id: JsonValue, context: Context) -> None:
        self.databricks_run_id = cast("int", external_id)
        self._record_run_details(context)
        return None

    def execute(self, context: Context) -> None:
        """Execute the operator. Launch the job and monitor it if wait_for_termination is set to True."""
        if self._databricks_workflow_task_group:
            # If we are in a DatabricksWorkflowTaskGroup, we should have an upstream task launched.
            if not self.workflow_run_metadata:
                launch_task_id = next(task for task in self.upstream_task_ids if task.endswith(".launch"))
                self.workflow_run_metadata = context["ti"].xcom_pull(task_ids=launch_task_id)
            workflow_run_metadata = WorkflowRunMetadata(**self.workflow_run_metadata)
            self.databricks_run_id = workflow_run_metadata.run_id
            self.databricks_conn_id = workflow_run_metadata.conn_id

            # Store operator links in XCom for Airflow 3 compatibility
            if AIRFLOW_V_3_0_PLUS:
                # Store the job run link
                store_databricks_job_run_link(
                    context=context,
                    metadata=workflow_run_metadata,
                    logger=self.log,
                )
            # The run id comes from the upstream launch task's xcom, so a retry already reconnects
            # to the shared run rather than submitting anything.
            if self.wait_for_termination:
                self.monitor_databricks_job()
            return

        self.execute_resumable(context)

    def execute_complete(self, context: dict | None, event: dict) -> None:
        run_state = RunState.from_json(event["run_state"])
        errors = event.get("errors", [])
        self._handle_terminal_run_state(run_state, errors)

    def on_kill(self) -> None:
        if self.databricks_run_id is None:
            return
        if self._databricks_workflow_task_group:
            # Workflow member: cancel only this task's child run, not the shared parent workflow run.
            # Cancelling the parent would also stop all sibling tasks.
            # If the child run_id cannot be resolved, log and bail out — do NOT fall back to the
            # parent run_id as that would cancel sibling tasks.
            try:
                run_id_to_cancel = self._get_current_databricks_task()["run_id"]
            except Exception:
                self.log.exception(
                    "Task: %s could not resolve child run_id; skipping cancel to avoid stopping sibling tasks.",
                    self.task_id,
                )
                return
        else:
            run_id_to_cancel = self.databricks_run_id
        self._hook.cancel_run(run_id_to_cancel)
        self.log.info(
            "Task: %s with run_id: %s was requested to be cancelled.",
            self.task_id,
            run_id_to_cancel,
        )


class DatabricksNotebookOperator(DatabricksTaskBaseOperator):
    """
    Runs a notebook on Databricks using an Airflow operator.

    The DatabricksNotebookOperator allows users to launch and monitor notebook job runs on Databricks as
    Airflow tasks. It can be used as a part of a DatabricksWorkflowTaskGroup to take advantage of job
    clusters, which allows users to run their tasks on cheaper clusters that can be shared between tasks.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksNotebookOperator`

    :param notebook_path: The path to the notebook in Databricks.
    :param source: Optional location type of the notebook. When set to WORKSPACE, the notebook will be retrieved
            from the local Databricks workspace. When set to GIT, the notebook will be retrieved from a Git repository
            defined in git_source. If the value is empty, the task will use GIT if git_source is defined
            and WORKSPACE otherwise. For more information please visit
            https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsCreate
    :param databricks_conn_id: The name of the Airflow connection to use.
    :param databricks_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.
    :param databricks_retry_delay: Minimum wait in seconds between retryable attempts when
        using the default retry strategy (exponential backoff). May be a floating point number.
    :param databricks_retry_limit: Amount of times to retry if the Databricks backend is unreachable.
    :param deferrable: Whether to run the operator in the deferrable mode.
    :param existing_cluster_id: ID for existing cluster on which to run this task.
    :param job_cluster_key: The key for the job cluster.
    :param new_cluster: Specs for a new cluster on which this task will be run.
    :param notebook_packages: A list of the Python libraries to be installed on the cluster running the
        notebook.
    :param notebook_params: A dict of key-value pairs to be passed as optional params to the notebook task.
    :param polling_period_seconds: Controls the rate which we poll for the result of this notebook job run.
    :param wait_for_termination: if we should wait for termination of the job run. ``True`` by default.
    :param workflow_run_metadata: Metadata for the workflow run. This is used when the operator is used within
        a workflow. It is expected to be a dictionary containing the run_id and conn_id for the workflow.
    :param max_retries: Databricks task retry count. Use ``-1`` for unlimited retries.
    :param min_retry_interval_millis: Minimum interval between Databricks task retries.
    :param retry_on_timeout: Whether Databricks retries timed-out tasks.
    :param durable: Whether to reconnect to an already-submitted run on retry instead of
        submitting a new one. Only applies outside a ``DatabricksWorkflowTaskGroup``.
    """

    template_fields = (
        "notebook_params",
        "workflow_run_metadata",
        "max_retries",
        "min_retry_interval_millis",
        "retry_on_timeout",
        "databricks_conn_id",
    )
    CALLER = "DatabricksNotebookOperator"

    def __init__(
        self,
        notebook_path: str,
        source: str,
        databricks_conn_id: str = "databricks_default",
        databricks_retry_args: dict[Any, Any] | None = None,
        databricks_retry_delay: int = 1,
        databricks_retry_limit: int = 3,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        existing_cluster_id: str = "",
        job_cluster_key: str = "",
        new_cluster: dict[str, Any] | None = None,
        notebook_packages: list[dict[str, Any]] | None = None,
        notebook_params: dict | None = None,
        polling_period_seconds: int = 5,
        wait_for_termination: bool = True,
        workflow_run_metadata: dict | None = None,
        max_retries: int | str | None = None,
        min_retry_interval_millis: int | str | None = None,
        retry_on_timeout: bool | str | None = None,
        durable: bool | None = None,
        **kwargs: Any,
    ):
        self.notebook_path = notebook_path
        self.source = source
        self.notebook_packages = notebook_packages or []
        self.notebook_params = notebook_params or {}

        super().__init__(
            caller=self.CALLER,
            databricks_conn_id=databricks_conn_id,
            databricks_retry_args=databricks_retry_args,
            databricks_retry_delay=databricks_retry_delay,
            databricks_retry_limit=databricks_retry_limit,
            deferrable=deferrable,
            existing_cluster_id=existing_cluster_id,
            job_cluster_key=job_cluster_key,
            new_cluster=new_cluster,
            polling_period_seconds=polling_period_seconds,
            wait_for_termination=wait_for_termination,
            workflow_run_metadata=workflow_run_metadata,
            max_retries=max_retries,
            min_retry_interval_millis=min_retry_interval_millis,
            retry_on_timeout=retry_on_timeout,
            durable=durable,
            **kwargs,
        )

    def _get_task_timeout_seconds(self) -> int:
        """
        Get the timeout seconds value for the Databricks job based on the execution timeout value provided for the Airflow task.

        By default, tasks in Airflow have an execution_timeout set to None. In Airflow, when
        execution_timeout is not defined, the task continues to run indefinitely. Therefore,
        to mirror this behavior in the Databricks Jobs API, we set the timeout to 0, indicating
        that the job should run indefinitely. This aligns with the default behavior of Databricks jobs,
        where a timeout seconds value of 0 signifies an indefinite run duration.
        More details can be found in the Databricks documentation:
        See https://docs.databricks.com/api/workspace/jobs/submit#timeout_seconds
        """
        if self.execution_timeout is None:
            return 0
        execution_timeout_seconds = int(self.execution_timeout.total_seconds())
        if execution_timeout_seconds == 0:
            raise ValueError(
                "If you've set an `execution_timeout` for the task, ensure it's not `0`. Set it instead to "
                "`None` if you desire the task to run indefinitely."
            )
        return execution_timeout_seconds

    def _get_task_base_json(self) -> dict[str, Any]:
        """Get task base json to be used for task submissions."""
        return {
            "timeout_seconds": self._get_task_timeout_seconds(),
            "email_notifications": {},
            "notebook_task": {
                "notebook_path": self.notebook_path,
                "source": self.source,
                "base_parameters": self.notebook_params,
            },
            "libraries": self.notebook_packages,
        }

    def _extend_workflow_notebook_packages(
        self, databricks_workflow_task_group: DatabricksWorkflowTaskGroup
    ) -> None:
        """Extend the task group packages into the notebook's packages, without adding any duplicates."""
        for task_group_package in databricks_workflow_task_group.notebook_packages:
            exists = any(
                task_group_package == existing_package for existing_package in self.notebook_packages
            )
            if not exists:
                self.notebook_packages.append(task_group_package)

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        if not jinja_env:
            jinja_env = self.get_template_env()
        self._escape_template_field("notebook_params", context, jinja_env)
        super().render_template_fields(context, jinja_env=jinja_env)

    def _convert_to_databricks_workflow_task(
        self,
        relevant_upstreams: list[str],
        task_dict: dict[str, BaseOperator],
        context: Context | None = None,
    ) -> dict[str, object]:
        """Convert the operator to a Databricks workflow task that can be a task in a workflow."""
        databricks_workflow_task_group = self._databricks_workflow_task_group
        if not databricks_workflow_task_group:
            raise AirflowException(
                "Calling `_convert_to_databricks_workflow_task` without a parent TaskGroup."
            )

        # Lock a proxy copy so task-group packages and params can be merged without mutating self.
        operator_proxy = self.prepare_for_execution()
        if hasattr(databricks_workflow_task_group, "notebook_packages"):
            operator_proxy.notebook_packages = list(self.notebook_packages)
            operator_proxy._extend_workflow_notebook_packages(databricks_workflow_task_group)

        if hasattr(databricks_workflow_task_group, "notebook_params"):
            operator_proxy.notebook_params = {
                **self.notebook_params,
                **databricks_workflow_task_group.notebook_params,
            }

        return super(DatabricksNotebookOperator, operator_proxy)._convert_to_databricks_workflow_task(
            relevant_upstreams, task_dict, context=context
        )


class DatabricksTaskOperator(DatabricksTaskBaseOperator):
    """
    Runs a task on Databricks using an Airflow operator.

    The DatabricksTaskOperator allows users to launch and monitor task job runs on Databricks as Airflow
    tasks. It can be used as a part of a DatabricksWorkflowTaskGroup to take advantage of job clusters, which
    allows users to run their tasks on cheaper clusters that can be shared between tasks.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksTaskOperator`

    :param task_config: The configuration of the task to be run on Databricks.
    :param databricks_conn_id: The name of the Airflow connection to use.
    :param databricks_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` class.
    :param databricks_retry_delay: Minimum wait in seconds between retryable attempts when
        using the default retry strategy (exponential backoff). May be a floating point number.
    :param databricks_retry_limit: Amount of times to retry if the Databricks backend is unreachable.
    :param deferrable: Whether to run the operator in the deferrable mode.
    :param existing_cluster_id: ID for existing cluster on which to run this task.
    :param job_cluster_key: The key for the job cluster.
    :param new_cluster: Specs for a new cluster on which this task will be run.
    :param polling_period_seconds: Controls the rate which we poll for the result of this notebook job run.
    :param wait_for_termination: if we should wait for termination of the job run. ``True`` by default.
    :param max_retries: Databricks task retry count, overriding ``task_config`` when set.
    :param min_retry_interval_millis: Minimum retry interval, overriding ``task_config`` when set.
    :param retry_on_timeout: Whether Databricks retries timed-out tasks, overriding ``task_config`` when set.
    :param durable: Whether to reconnect to an already-submitted run on retry instead of
        submitting a new one. Only applies outside a ``DatabricksWorkflowTaskGroup``.
    """

    CALLER = "DatabricksTaskOperator"
    template_fields = (
        "databricks_conn_id",
        "task_config",
        "workflow_run_metadata",
        "max_retries",
        "min_retry_interval_millis",
        "retry_on_timeout",
    )

    def __init__(
        self,
        task_config: dict,
        databricks_conn_id: str = "databricks_default",
        databricks_retry_args: dict[Any, Any] | None = None,
        databricks_retry_delay: int = 1,
        databricks_retry_limit: int = 3,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        existing_cluster_id: str = "",
        job_cluster_key: str = "",
        new_cluster: dict[str, Any] | None = None,
        polling_period_seconds: int = 5,
        wait_for_termination: bool = True,
        workflow_run_metadata: dict | None = None,
        max_retries: int | str | None = None,
        min_retry_interval_millis: int | str | None = None,
        retry_on_timeout: bool | str | None = None,
        durable: bool | None = None,
        **kwargs,
    ):
        self.task_config = task_config

        super().__init__(
            caller=self.CALLER,
            databricks_conn_id=databricks_conn_id,
            databricks_retry_args=databricks_retry_args,
            databricks_retry_delay=databricks_retry_delay,
            databricks_retry_limit=databricks_retry_limit,
            deferrable=deferrable,
            existing_cluster_id=existing_cluster_id,
            job_cluster_key=job_cluster_key,
            new_cluster=new_cluster,
            polling_period_seconds=polling_period_seconds,
            wait_for_termination=wait_for_termination,
            workflow_run_metadata=workflow_run_metadata,
            max_retries=max_retries,
            min_retry_interval_millis=min_retry_interval_millis,
            retry_on_timeout=retry_on_timeout,
            durable=durable,
            **kwargs,
        )

    def render_template_fields(
        self,
        context: Context,
        jinja_env: jinja2.Environment | None = None,
    ) -> None:
        if not jinja_env:
            jinja_env = self.get_template_env()
        self._escape_template_field("task_config", context, jinja_env)
        super().render_template_fields(context, jinja_env=jinja_env)

    def _get_task_base_json(self) -> dict[str, Any]:
        """Get task base json to be used for task submissions."""
        return self.task_config
