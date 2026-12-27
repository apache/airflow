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

import json
import logging
import textwrap
from typing import TYPE_CHECKING, Any, ClassVar
from urllib.parse import quote, unquote, urlencode, urlsplit

from airflow.exceptions import TaskInstanceNotFound
from airflow.models.dagrun import DagRun
from airflow.models.taskinstance import TaskInstance, TaskInstanceKey, clear_task_instances
from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowOptionalProviderFeatureException,
    AirflowPlugin,
    BaseOperatorLink,
    TaskGroup,
    XCom,
    conf,
)
from airflow.providers.databricks.hooks.databricks import DatabricksHook
from airflow.providers.databricks.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_1_1_PLUS,
)
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm.session import Session

    from airflow.models import BaseOperator
    from airflow.providers.common.compat.sdk import Context
    from airflow.providers.databricks.operators.databricks import DatabricksTaskBaseOperator
    from airflow.sdk.types import Logger

log = logging.getLogger(__name__)

# Connection extras that name a local file. They describe the worker, where the
# operators run, so a repair, which runs in the API server (the webserver on Airflow 2), does not use them.
_WORKER_ONLY_EXTRAS = (
    "k8s_projected_volume_token_path",
    "k8s_token_path",
    "k8s_namespace_path",
)

# Authentication methods that use code or the identity of the process they run in. Each one is selected
# by an extra, and the last two also by the login of the connection.
_WORKER_ONLY_AUTH = (
    "federated_token_provider",
    "use_azure_managed_identity",
    "use_default_azure_credential",
    "federated_k8s",
    "federated_aws",
)


class RepairConnectionNotSupportedError(ValueError):
    """Raised when the Databricks connection has settings that only work on a worker."""


def _get_repair_hook(databricks_conn_id: str) -> DatabricksHook:
    """
    Return the hook for a repair, after checking that its connection can be used outside a worker.

    The hook caches the connection, so use the returned hook for every call of the repair.

    :param databricks_conn_id: The Databricks connection ID.
    """
    hook = DatabricksHook(databricks_conn_id=databricks_conn_id)
    connection = hook.databricks_conn
    extra = connection.extra_dejson
    found = [name for name in _WORKER_ONLY_EXTRAS if name in extra]
    found += [name for name in _WORKER_ONLY_AUTH if extra.get(name) or connection.login == name]
    if found:
        raise RepairConnectionNotSupportedError(
            f"Repair is not supported for a Databricks connection that uses {', '.join(found)}."
        )
    return hook


def get_databricks_task_ids(
    group_id: str, task_map: dict[str, DatabricksTaskBaseOperator], log: Logger
) -> list[str]:
    """
    Return a list of all Databricks task IDs for a dictionary of Airflow tasks.

    :param group_id: The task group ID.
    :param task_map: A dictionary mapping task IDs to BaseOperator instances.
    :param log: The logger to use for logging.
    :return: A list of Databricks task IDs for the given task group.
    """
    task_ids = []
    log.debug("Getting databricks task ids for group %s", group_id)
    for task_id, task in task_map.items():
        if task_id == f"{group_id}.launch":
            continue
        databricks_task_id = task.databricks_task_key
        log.debug("databricks task id for task %s is %s", task_id, databricks_task_id)
        task_ids.append(databricks_task_id)
    return task_ids


def _repair_task(
    databricks_conn_id: str,
    databricks_run_id: int,
    tasks_to_repair: list[str],
    logger: Logger | logging.Logger,
    hook: DatabricksHook | None = None,
) -> int:
    """
    Repair a Databricks task using the Databricks API.

    This function allows the Airflow repair buttons to create a repair job for Databricks.
    It uses the Databricks API to get the latest repair ID before sending the repair query.

    :param databricks_conn_id: The Databricks connection ID.
    :param databricks_run_id: The Databricks run ID.
    :param tasks_to_repair: A list of Databricks task IDs to repair.
    :param logger: The logger to use for logging.
    :param hook: The hook from ``_get_repair_hook``, when the caller already has one.
    :return: the repair id returned by the Databricks API.
    """
    if hook is None:
        hook = _get_repair_hook(databricks_conn_id)

    repair_history_id = hook.get_latest_repair_id(databricks_run_id)
    logger.debug("Latest repair ID is %s", repair_history_id)
    logger.debug(
        "Sending repair query for tasks %s on run %s",
        tasks_to_repair,
        databricks_run_id,
    )

    run_data = hook.get_run(databricks_run_id)
    repair_json = {
        "run_id": databricks_run_id,
        "latest_repair_id": repair_history_id,
        "rerun_tasks": tasks_to_repair,
        # Also rerun dependents so upstream-failed downstream tasks resume rather than
        # staying skipped after the repaired task succeeds.
        "rerun_dependent_tasks": True,
    }

    if "overriding_parameters" in run_data:
        repair_json["overriding_parameters"] = run_data["overriding_parameters"]

    return hook.repair_run(repair_json)


# TODO: Need to re-think on how to support the currently unavailable repair functionality in Airflow 3. Probably a
# good time to re-evaluate this would be once the plugin functionality is expanded in Airflow 3.1.
if not AIRFLOW_V_3_0_PLUS:
    from flask import flash, redirect, request, url_for
    from flask_appbuilder import BaseView
    from flask_appbuilder.api import expose

    try:
        from sqlalchemy import select
    except ImportError:
        select = None  # type: ignore[assignment,misc]
    from airflow.utils.session import NEW_SESSION, provide_session
    from airflow.www import auth

    def get_auth_decorator():
        from airflow.auth.managers.models.resource_details import DagAccessEntity

        return auth.has_access_dag("POST", DagAccessEntity.RUN)

    class RepairDatabricksTasks(BaseView, LoggingMixin):
        """Repair databricks tasks from Airflow."""

        default_view = "repair"

        @expose("/repair_databricks_job/<string:dag_id>/<string:run_id>", methods=("GET",))
        @get_auth_decorator()
        def repair(self, dag_id: str, run_id: str):
            return_url = self._get_return_url(dag_id, run_id)

            tasks_to_repair = request.values.get("tasks_to_repair")
            self.log.info("Tasks to repair: %s", tasks_to_repair)
            if not tasks_to_repair:
                flash("No tasks to repair. Not sending repair request.")
                return redirect(return_url)

            databricks_conn_id = request.values.get("databricks_conn_id")
            databricks_run_id = request.values.get("databricks_run_id")

            if not databricks_conn_id:
                flash("No Databricks connection ID provided. Cannot repair tasks.")
                return redirect(return_url)

            if not databricks_run_id:
                flash("No Databricks run ID provided. Cannot repair tasks.")
                return redirect(return_url)

            self.log.info("Repairing databricks job %s", databricks_run_id)
            try:
                res = _repair_task(
                    databricks_conn_id=databricks_conn_id,
                    databricks_run_id=int(databricks_run_id),
                    tasks_to_repair=tasks_to_repair.split(","),
                    logger=self.log,
                )
            except RepairConnectionNotSupportedError as e:
                self.log.warning("Not repairing Databricks run %s: %s", databricks_run_id, e)
                flash("Repair is not supported for the Databricks connection of this run.")
                return redirect(return_url)
            self.log.info("Repairing databricks job query for run %s sent", databricks_run_id)

            self.log.info("Clearing tasks to rerun in airflow")

            run_id = unquote(run_id)
            _clear_task_instances(dag_id, run_id, tasks_to_repair.split(","), self.log)
            flash(f"Databricks repair job is starting!: {res}")
            return redirect(return_url)

        @staticmethod
        def _get_return_url(dag_id: str, run_id: str) -> str:
            return url_for("Airflow.grid", dag_id=dag_id, dag_run_id=run_id)

    def _get_dag(dag_id: str, session: Session):
        from airflow.models.serialized_dag import SerializedDagModel

        dag = SerializedDagModel.get_dag(dag_id, session=session)
        if not dag:
            raise AirflowException("Dag not found.")
        return dag

    def _get_dagrun(dag, run_id: str, session: Session) -> DagRun:
        """
        Retrieve the DagRun object associated with the specified DAG and run_id.

        :param dag: The DAG object associated with the DagRun to retrieve.
        :param run_id: The run_id associated with the DagRun to retrieve.
        :param session: The SQLAlchemy session to use for the query. If None, uses the default session.
        :return: The DagRun object associated with the specified DAG and run_id.
        """
        if select is None:
            raise AirflowOptionalProviderFeatureException(
                "sqlalchemy is required for workflow repair functionality. "
                "Install it with: pip install 'apache-airflow-providers-databricks[sqlalchemy]'"
            )
        if not session:
            raise AirflowException("Session not provided.")

        return session.scalars(
            select(DagRun).where(DagRun.dag_id == dag.dag_id, DagRun.run_id == run_id)
        ).one()

    @provide_session
    def _clear_task_instances(
        dag_id: str, run_id: str, task_ids: list[str], log: Logger, *, session: Session = NEW_SESSION
    ) -> None:
        dag = _get_dag(dag_id, session=session)
        log.debug("task_ids %s to clear", str(task_ids))
        dr: DagRun = _get_dagrun(dag, run_id, session=session)
        tis_to_clear = [ti for ti in dr.get_task_instances() if ti.databricks_task_key in task_ids]
        clear_task_instances(tis_to_clear, session)

    @provide_session
    def get_task_instance(operator: BaseOperator, dttm, *, session: Session = NEW_SESSION) -> TaskInstance:
        if select is None:
            raise AirflowOptionalProviderFeatureException(
                "sqlalchemy is required to get task instance. "
                "Install it with: pip install 'apache-airflow-providers-databricks[sqlalchemy]'"
            )
        dag_id = operator.dag.dag_id
        if hasattr(DagRun, "execution_date"):  # Airflow 2.x.
            dag_run = DagRun.find(dag_id, execution_date=dttm)[0]  # type: ignore[call-arg]
        else:
            dag_run = DagRun.find(dag_id, logical_date=dttm)[0]
        ti = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag_id,
                TaskInstance.run_id == dag_run.run_id,
                TaskInstance.task_id == operator.task_id,
            )
        ).one_or_none()
        if not ti:
            raise TaskInstanceNotFound("Task instance not found")
        return ti


def get_launch_task_id(task_group: TaskGroup) -> str:
    """
    Retrieve the launch task ID from the current task group or a parent task group, recursively.

    :param task_group: Task Group to be inspected
    :return: launch Task ID
    """
    try:
        launch_task_id = task_group.get_child_by_label("launch").task_id  # type: ignore[attr-defined]
    except KeyError as e:
        if not task_group.parent_group:
            raise AirflowException("No launch task can be found in the task group.") from e
        launch_task_id = get_launch_task_id(task_group.parent_group)

    return launch_task_id


def _get_launch_task_key(current_task_key: TaskInstanceKey, task_id: str) -> TaskInstanceKey:
    """
    Return the task key for the launch task.

    This allows us to gather databricks Metadata even if the current task has failed (since tasks only
    create xcom values if they succeed).

    :param current_task_key: The task key for the current task.
    :param task_id: The task ID for the current task.
    :return: The task key for the launch task.
    """
    if task_id:
        return TaskInstanceKey(
            dag_id=current_task_key.dag_id,
            task_id=task_id,
            run_id=current_task_key.run_id,
            try_number=current_task_key.try_number,
        )

    return current_task_key


def get_xcom_result(
    ti_key: TaskInstanceKey,
    key: str,
) -> Any:
    result = XCom.get_value(
        ti_key=ti_key,
        key=key,
    )
    from airflow.providers.databricks.operators.databricks_workflow import WorkflowRunMetadata

    return WorkflowRunMetadata(**result)


class WorkflowJobRunLink(BaseOperatorLink, LoggingMixin):
    """Constructs a link to monitor a Databricks Job Run."""

    name = "See Databricks Job Run"

    @property
    def xcom_key(self) -> str:
        """XCom key where the link is stored during task execution."""
        return "databricks_job_run_link"

    def get_link(  # type: ignore[override]  # Signature intentionally kept this way for Airflow 2.x compatibility
        self,
        operator: BaseOperator,
        dttm=None,
        *,
        ti_key: TaskInstanceKey | None = None,
    ) -> str:
        if AIRFLOW_V_3_0_PLUS:
            # Use public XCom API to get the pre-computed link
            try:
                link = XCom.get_value(
                    ti_key=ti_key,
                    key=self.xcom_key,
                )
                return link if link else ""
            except Exception as e:
                self.log.warning("Failed to retrieve Databricks job run link from XCom: %s", e)
                return ""
        else:
            # Airflow 2.x - keep original implementation
            return self._get_link_legacy(operator, dttm, ti_key=ti_key)

    def _get_link_legacy(
        self,
        operator: BaseOperator,
        dttm=None,
        *,
        ti_key: TaskInstanceKey | None = None,
    ) -> str:
        """Legacy implementation for Airflow 2.x."""
        if not ti_key:
            ti = get_task_instance(operator, dttm)
            ti_key = ti.key
        task_group = operator.task_group
        if not task_group:
            raise AirflowException("Task group is required for generating Databricks Workflow Job Run Link.")
        self.log.info("Getting link for task %s", ti_key.task_id)
        if ".launch" not in ti_key.task_id:
            self.log.debug("Finding the launch task for job run metadata %s", ti_key.task_id)
            launch_task_id = get_launch_task_id(task_group)
            ti_key = _get_launch_task_key(ti_key, task_id=launch_task_id)
        metadata = get_xcom_result(ti_key, "return_value")

        hook = DatabricksHook(metadata.conn_id)
        return f"https://{hook.host}/#job/{metadata.job_id}/run/{metadata.run_id}"


def store_databricks_job_run_link(
    context: Context,
    metadata: Any,
    logger: Logger,
) -> None:
    """
    Store the Databricks job run link in XCom during task execution.

    This should be called by Databricks operators during their execution.
    """
    if not AIRFLOW_V_3_0_PLUS:
        return  # Only needed for Airflow 3

    try:
        hook = DatabricksHook(metadata.conn_id)
        link = f"https://{hook.host}/#job/{metadata.job_id}/run/{metadata.run_id}"

        # Store the link in XCom for the UI to retrieve as extra link
        context["ti"].xcom_push(key="databricks_job_run_link", value=link)
        logger.info("Stored Databricks job run link in XCom: %s", link)
    except Exception as e:
        logger.warning("Failed to store Databricks job run link: %s", e)


class WorkflowJobRepairAllFailedLink(BaseOperatorLink, LoggingMixin):
    """Constructs a link to send a request to repair all failed tasks in the Databricks workflow."""

    name = "Repair All Failed Tasks"

    xcom_key: ClassVar[str] = "databricks_repair_all_failed_link"
    """XCom key where the link is stored during task execution."""

    def get_link(  # type: ignore[override]  # Signature intentionally kept this way for Airflow 2.x compatibility
        self,
        operator,
        dttm=None,
        *,
        ti_key: TaskInstanceKey | None = None,
    ) -> str:
        if AIRFLOW_V_3_0_PLUS:
            # Runs on the worker: the task runner pushes the returned link to XCom under ``xcom_key``
            # when the task finishes, and the API server renders it from there.
            if not AIRFLOW_V_3_1_1_PLUS or ti_key is None:
                return ""  # The repair backend is only registered on 3.1.1+ (see DatabricksWorkflowPlugin).
            return _build_repair_url(ti_key.dag_id, ti_key.run_id, ti_key.task_id, repair_all=True)

        if not ti_key:
            ti = get_task_instance(operator, dttm)
            ti_key = ti.key
        task_group = operator.task_group
        self.log.debug(
            "Creating link to repair all tasks for databricks job run %s",
            task_group.group_id,
        )

        metadata = get_xcom_result(ti_key, "return_value")

        tasks_str = self.get_tasks_to_run(ti_key, operator, self.log)
        self.log.debug("tasks to rerun: %s", tasks_str)

        query_params = {
            "dag_id": ti_key.dag_id,
            "databricks_conn_id": metadata.conn_id,
            "databricks_run_id": metadata.run_id,
            "run_id": ti_key.run_id,
            "tasks_to_repair": tasks_str,
        }

        return url_for("RepairDatabricksTasks.repair", **query_params)

    @classmethod
    def get_task_group_children(cls, task_group: TaskGroup) -> dict[str, BaseOperator]:
        """
        Given a TaskGroup, return children which are Tasks, inspecting recursively any TaskGroups within.

        :param task_group: An Airflow TaskGroup
        :return: Dictionary that contains Task IDs as keys and Tasks as values.
        """
        children: dict[str, Any] = {}
        for child_id, child in task_group.children.items():
            if isinstance(child, TaskGroup):
                child_children = cls.get_task_group_children(child)
                children = {**children, **child_children}
            else:
                children[child_id] = child
        return children

    def get_tasks_to_run(self, ti_key: TaskInstanceKey, operator: BaseOperator, log: Logger) -> str:
        task_group = operator.task_group
        if not task_group:
            raise AirflowException("Task group is required for generating repair link.")
        if not task_group.group_id:
            raise AirflowException("Task group ID is required for generating repair link.")

        from airflow.utils.session import create_session

        with create_session() as session:
            dag = _get_dag(ti_key.dag_id, session=session)
            dr = _get_dagrun(dag, ti_key.run_id, session=session)
        log.debug("Getting failed and skipped tasks for dag run %s", dr.run_id)
        task_group_sub_tasks = self.get_task_group_children(task_group).items()
        failed_and_skipped_tasks = self._get_failed_and_skipped_tasks(dr)
        log.debug("Failed and skipped tasks: %s", failed_and_skipped_tasks)

        tasks_to_run = {ti: t for ti, t in task_group_sub_tasks if ti in failed_and_skipped_tasks}

        return ",".join(get_databricks_task_ids(task_group.group_id, tasks_to_run, log))  # type: ignore[arg-type]

    @staticmethod
    def _get_failed_and_skipped_tasks(dr: DagRun) -> list[str]:
        """
        Return a list of task IDs for tasks that have failed or have been skipped in the given DagRun.

        :param dr: The DagRun object for which to retrieve failed and skipped tasks.

        :return: A list of task IDs for tasks that have failed or have been skipped.
        """
        return [
            t.task_id
            for t in dr.get_task_instances(
                state=[
                    TaskInstanceState.FAILED,
                    TaskInstanceState.SKIPPED,
                    TaskInstanceState.UP_FOR_RETRY,
                    TaskInstanceState.UPSTREAM_FAILED,
                    None,
                ],
            )
        ]


class WorkflowJobRepairSingleTaskLink(BaseOperatorLink, LoggingMixin):
    """Construct a link to send a repair request for a single databricks task."""

    name = "Repair a single task"

    xcom_key: ClassVar[str] = "databricks_repair_single_task_link"
    """XCom key where the link is stored during task execution."""

    def get_link(  # type: ignore[override]  # Signature intentionally kept this way for Airflow 2.x compatibility
        self,
        operator,
        dttm=None,
        *,
        ti_key: TaskInstanceKey | None = None,
    ) -> str:
        if AIRFLOW_V_3_0_PLUS:
            # Runs on the worker: the task runner pushes the returned link to XCom under ``xcom_key``
            # when the task finishes, and the API server renders it from there.
            if not AIRFLOW_V_3_1_1_PLUS or ti_key is None:
                return ""  # The repair backend is only registered on 3.1.1+ (see DatabricksWorkflowPlugin).
            return _build_repair_url(
                ti_key.dag_id,
                ti_key.run_id,
                get_launch_task_id(operator.task_group),
                task_id=ti_key.task_id,
            )

        if not ti_key:
            ti = get_task_instance(operator, dttm)
            ti_key = ti.key

        task_group = operator.task_group
        if not task_group:
            raise AirflowException("Task group is required for generating repair link.")

        self.log.info(
            "Creating link to repair a single task for databricks job run %s task %s",
            task_group.group_id,
            ti_key.task_id,
        )

        from airflow.utils.session import create_session

        with create_session() as session:
            dag = _get_dag(ti_key.dag_id, session=session)
        task = dag.get_task(ti_key.task_id)
        if TYPE_CHECKING:
            assert isinstance(task, DatabricksTaskBaseOperator)

        if ".launch" not in ti_key.task_id:
            launch_task_id = get_launch_task_id(task_group)
            ti_key = _get_launch_task_key(ti_key, task_id=launch_task_id)
        metadata = get_xcom_result(ti_key, "return_value")

        query_params = {
            "dag_id": ti_key.dag_id,
            "databricks_conn_id": metadata.conn_id,
            "databricks_run_id": metadata.run_id,
            "run_id": ti_key.run_id,
            "tasks_to_repair": task.databricks_task_key,
        }
        return url_for("RepairDatabricksTasks.repair", **query_params)


# Airflow-3 repair backend. Flask-AppBuilder was dropped in Airflow 3, so the repair
# action is re-implemented as a FastAPI sub-application mounted on the API server. The repair
# links' ``get_link`` builds the URLs pointing at it.
REPAIR_URL_PREFIX = "/databricks/workflow/repair"


def _build_repair_url(
    dag_id: str,
    run_id: str,
    launch_task_id: str,
    *,
    repair_all: bool = False,
    task_id: str | None = None,
) -> str:
    """
    Build the URL to the Airflow-3 FastAPI repair confirmation page for a workflow run.

    The URL carries only Airflow identifiers: the run's launch ``task_id`` (from which the
    endpoint reads the trusted ``WorkflowRunMetadata`` XCom) and, for a single-task repair, the
    target ``task_id``. The Databricks connection, run id, and task keys are never placed in the
    link — the endpoint derives them server-side, so the request cannot point the repair at an
    arbitrary connection or Databricks run.

    The links are built on the worker (in ``get_link``), so the path prefix comes from the worker's
    ``[api] base_url``.
    """
    query: dict[str, Any] = {"launch_task_id": launch_task_id}
    if repair_all:
        query["repair_all"] = "true"
    if task_id:
        query["task_id"] = task_id

    # Same-site relative path only. Using the full ``[api] base_url`` (scheme + host) would make
    # the confirmation POST cross-origin when that setting names a different domain than the UI,
    # and SameSite=Lax would then withhold the auth cookie.
    return (
        f"{_api_root_path()}{REPAIR_URL_PREFIX}/{quote(dag_id, safe='')}/"
        f"{quote(run_id, safe='')}?{urlencode(query)}"
    )


def _api_root_path() -> str:
    """Path prefix from ``[api] base_url``, or empty when the API is mounted at the origin root."""
    return urlsplit(conf.get("api", "base_url", fallback="") or "").path.rstrip("/")


def _ui_run_path(dag_id: str, run_id: str) -> str:
    """Same-site relative path to the Dag run in the UI, including the API root path if set."""
    return f"{_api_root_path()}/dags/{quote(dag_id, safe='')}/runs/{quote(run_id, safe='')}"


if AIRFLOW_V_3_1_1_PLUS:
    from fastapi import Depends, FastAPI, HTTPException
    from fastapi.responses import HTMLResponse, RedirectResponse
    from markupsafe import escape

    from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
    from airflow.api_fastapi.core_api.security import requires_access_dag

    repair_app = FastAPI(
        title="Databricks Workflow Repair",
        description="Repair failed tasks of a Databricks workflow run from Airflow.",
    )

    # Authenticate (bearer header or the UI's ``_token`` cookie) and authorize Dag-run edit access
    # through the API server's own dependency, rather than parsing the request or assuming how the
    # auth manager maps requests to users. ``requires_access_dag`` reads the ``dag_id`` path param
    # and calls the auth manager; ``get_user`` behind it already honours both the bearer header and
    # the cookie, so a repair link clicked in the browser is authorized. Bound to a module-level
    # name so tests can override just this dependency.
    _require_dag_run_edit = requires_access_dag(method="PUT", access_entity=DagAccessEntity.RUN)

    def _task_id_to_key(dag_id: str, task_id: str, task_key_map: dict[str, str]) -> str:
        """
        Resolve a task's Databricks ``task_key`` from the launch task's trusted key map.

        An explicit ``databricks_task_key`` does not survive Dag serialization, so the serialized
        task can't be trusted to reproduce it. The launch task captured the real keys from the live
        operators into ``task_key_map``. Runs launched before that map existed fall back to the
        operator's default derivation, ``md5(dag_id__task_id)`` — correct for any task that did not
        set an explicit key (the common case).
        """
        if mapped := task_key_map.get(task_id):
            return mapped
        import hashlib

        return hashlib.md5(f"{dag_id}__{task_id}".encode()).hexdigest()

    def _is_launch_metadata(value: Any) -> bool:
        """Return whether ``value`` has the shape of the dict that the launch task returns."""
        if not isinstance(value, dict):
            return False
        task_key_map = value.get("task_key_map", {})
        return (
            isinstance(value.get("conn_id"), str)
            and type(value.get("job_id")) is int
            and type(value.get("run_id")) is int
            and isinstance(task_key_map, dict)
            and all(isinstance(key, str) for key in task_key_map.values())
        )

    def _read_launch_metadata(dag_id: str, run_id: str, launch_task_id: str, session) -> Any:
        """
        Read the launch task's trusted ``WorkflowRunMetadata`` XCom (conn_id, job_id, run_id).

        The Databricks connection and run id come from here — never from the request — so a crafted
        link cannot redirect the repair at an arbitrary connection or Databricks run.
        """
        from airflow.models.xcom import XComModel
        from airflow.providers.databricks.operators.databricks_workflow import WorkflowRunMetadata

        result = session.scalars(
            XComModel.get_many(
                run_id=run_id,
                key="return_value",
                task_ids=launch_task_id,
                dag_ids=dag_id,
                limit=1,
            )
        ).first()
        if result is None:
            raise HTTPException(status_code=404, detail="Databricks workflow run metadata not found.")
        # The launch task returns a plain dict, so plain JSON is all that is needed here.
        value = result.value
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                value = None
        if not _is_launch_metadata(value):
            raise HTTPException(status_code=400, detail="Databricks workflow run metadata is not valid.")
        return WorkflowRunMetadata(
            conn_id=value["conn_id"],
            job_id=value["job_id"],
            run_id=value["run_id"],
            task_key_map=value.get("task_key_map", {}),
        )

    def _clear_repaired_and_downstream(
        dag, run_id: str, task_ids: list[str], session, logger: logging.Logger
    ) -> None:
        """
        Clear the repaired tasks and their downstream task instances for this run.

        Expands to downstream with ``dag.partial_subset`` and clears with ``dag.clear``, as the core
        clear-task-instances route does, so the upstream-failed dependents resume once the repaired
        Databricks sub-runs succeed — without clearing the whole Dag. ``find_relevant_relatives``,
        which newer core uses for this, does not exist on Airflow 3.1.
        """
        if not task_ids:
            return
        to_clear: set[str] = set(task_ids)
        downstream = dag.partial_subset(
            task_ids=task_ids, include_downstream=True, include_upstream=False, exclude_original=True
        )
        to_clear.update(downstream.task_dict)
        logger.info("Clearing %s task(s) and downstream after Databricks repair: %s", len(task_ids), to_clear)
        dag.clear(task_ids=list(to_clear), run_id=run_id, session=session)

    # Plain-CSS approximation of the Airflow UI, so the page does not look out of place next to it.
    # No JavaScript: the repair runs only when the user submits the form.
    _CONFIRMATION_PAGE_STYLE = """
    :root { color-scheme: light dark; --bg: #f4f6f8; --card: #ffffff; --text: #1a202c;
      --muted: #4a5568; --border: #e2e8f0; --primary: #017cee; --primary-hover: #0165c3; }
    @media (prefers-color-scheme: dark) { :root { --bg: #0f1520; --card: #1a2230;
      --text: #e2e8f0; --muted: #a0aec0; --border: #2d3748; --primary: #3b9cff;
      --primary-hover: #63b0ff; } }
    body { margin: 0; min-height: 100vh; display: flex; align-items: center; justify-content: center;
      background: var(--bg); color: var(--text);
      font: 15px/1.5 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
    .card { width: min(560px, calc(100vw - 32px)); background: var(--card);
      border: 1px solid var(--border); border-radius: 12px; padding: 28px 32px;
      box-shadow: 0 4px 16px rgba(0, 0, 0, 0.08); }
    h1 { font-size: 20px; margin: 0 0 20px; }
    dl { display: grid; grid-template-columns: max-content 1fr; gap: 6px 16px; margin: 0 0 20px; }
    dt { color: var(--muted); }
    dd { margin: 0; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; word-break: break-all; }
    p { margin: 0 0 24px; }
    .actions { display: flex; gap: 12px; justify-content: flex-end; align-items: center; }
    button, .cancel { font: inherit; border-radius: 6px; padding: 8px 18px; cursor: pointer;
      text-decoration: none; }
    button { background: var(--primary); color: #fff; border: 1px solid var(--primary); }
    button:hover { background: var(--primary-hover); }
    .cancel { color: var(--text); border: 1px solid var(--border); }
    .cancel:hover { background: var(--bg); }
    """

    # Filled with ``str.format`` after dedenting, so the multi-line stylesheet does not affect the
    # dedent. Request-derived values are HTML-escaped by the caller.
    _CONFIRMATION_PAGE_TEMPLATE = textwrap.dedent(
        """\
        <!doctype html>
        <html lang="en">
        <head>
          <meta charset="utf-8">
          <meta name="viewport" content="width=device-width, initial-scale=1">
          <title>Repair Databricks workflow</title>
          <style>{style}</style>
        </head>
        <body>
          <main class="card">
            <h1>Repair Databricks workflow tasks</h1>
            <dl><dt>Dag</dt><dd>{dag_id}</dd><dt>Run</dt><dd>{run_id}</dd></dl>
            <p>{summary}</p>
            <form method="post" action="{action}" class="actions">
              <a class="cancel" href="{cancel_url}">Cancel</a>
              <button type="submit">Repair</button>
            </form>
          </main>
        </body>
        </html>
        """
    )

    def _repair_confirmation_page(
        dag_id: str, run_id: str, action: str, summary: str, cancel_url: str
    ) -> HTMLResponse:
        """Render the read-only confirmation page whose form issues the state-changing POST."""
        return HTMLResponse(
            _CONFIRMATION_PAGE_TEMPLATE.format(
                style=_CONFIRMATION_PAGE_STYLE,
                dag_id=escape(dag_id),
                run_id=escape(run_id),
                summary=escape(summary),
                action=escape(action),
                cancel_url=escape(cancel_url),
            )
        )

    @repair_app.get("/{dag_id}/{run_id}", dependencies=[Depends(_require_dag_run_edit)])
    def repair_databricks_workflow_confirm(
        dag_id: str,
        run_id: str,
        launch_task_id: str,
        task_id: str | None = None,
        repair_all: bool = False,
    ):
        """Render a read-only confirmation page; the repair itself happens on the POST below."""
        summary = (
            "This will repair all failed tasks of the run and resume their downstream tasks."
            if repair_all
            else f"This will repair task '{task_id}' and resume its downstream tasks."
        )
        # Rebuild a same-site relative POST target from the validated identifiers rather than
        # echoing the request URL. SameSite=Lax on the auth cookie means a cross-site POST cannot
        # carry it, so moving the mutation to POST is what protects it from CSRF.
        action = _build_repair_url(dag_id, run_id, launch_task_id, repair_all=repair_all, task_id=task_id)
        return _repair_confirmation_page(dag_id, run_id, action, summary, _ui_run_path(dag_id, run_id))

    @repair_app.post("/{dag_id}/{run_id}", dependencies=[Depends(_require_dag_run_edit)])
    def repair_databricks_workflow(
        dag_id: str,
        run_id: str,
        launch_task_id: str,
        task_id: str | None = None,
        repair_all: bool = False,
    ):
        """Repair failed Databricks tasks for a workflow run and resume the Airflow run."""
        from sqlalchemy import select

        from airflow.models.dagbag import DBDagBag
        from airflow.utils.session import create_session

        with create_session() as session:
            dag_run = session.scalars(
                select(DagRun).where(DagRun.dag_id == dag_id, DagRun.run_id == run_id)
            ).one_or_none()
            if dag_run is None:
                raise HTTPException(status_code=404, detail="Dag run not found.")

            # Build the redirect target from the run's own persisted identifiers, not the request,
            # so it is a fixed same-site path that request input cannot influence (CodeQL
            # open-redirect). Include the API root path so a non-root ``[api] base_url`` does
            # not 404 the UI after repair.
            return_url = _ui_run_path(dag_run.dag_id, dag_run.run_id)

            metadata = _read_launch_metadata(dag_id, run_id, launch_task_id, session)

            run_task_ids = set(
                session.scalars(
                    select(TaskInstance.task_id).where(
                        TaskInstance.dag_id == dag_id, TaskInstance.run_id == run_id
                    )
                )
            )
            if repair_all:
                repaired_task_ids: list[str] = []  # resolved from live Databricks state below
            else:
                if task_id is None or task_id not in run_task_ids:
                    raise HTTPException(status_code=404, detail="Task not found in Dag run.")
                repaired_task_ids = [task_id]

            # Clearing downstream needs the Dag structure, so load the version this run was created
            # from (as the core clear route does), before touching Databricks.
            dag = DBDagBag().get_dag_for_run(dag_run, session=session)
            if dag is None:
                raise HTTPException(status_code=404, detail="Dag not found.")

            # Databricks API calls can fail (e.g. expired/invalid connection token); surface a
            # generic error to the UI without leaking the upstream exception text.
            try:
                hook = _get_repair_hook(metadata.conn_id)
                if repair_all:
                    task_keys = hook.get_run_failed_task_keys(metadata.run_id)
                    key_to_task_id = {
                        _task_id_to_key(dag_id, tid, metadata.task_key_map): tid for tid in run_task_ids
                    }
                    repaired_task_ids = []
                    unmapped_keys = []
                    for task_key in task_keys:
                        mapped_task_id = key_to_task_id.get(task_key)
                        if mapped_task_id is None:
                            unmapped_keys.append(task_key)
                        else:
                            repaired_task_ids.append(mapped_task_id)
                    if unmapped_keys:
                        log.warning(
                            "Databricks repair returned task keys that could not be mapped "
                            "to Airflow tasks: %s",
                            unmapped_keys,
                        )
                else:
                    task_keys = [_task_id_to_key(dag_id, repaired_task_ids[0], metadata.task_key_map)]

                if not task_keys:
                    log.info("No failed Databricks tasks to repair for run %s", metadata.run_id)
                    return RedirectResponse(return_url, status_code=303)

                log.info("Repairing Databricks run %s tasks %s", metadata.run_id, task_keys)
                _repair_task(
                    databricks_conn_id=metadata.conn_id,
                    databricks_run_id=metadata.run_id,
                    tasks_to_repair=task_keys,
                    logger=log,
                    hook=hook,
                )
            except HTTPException:
                raise
            except RepairConnectionNotSupportedError as e:
                log.warning("Not repairing Databricks run %s: %s", metadata.run_id, e)
                raise HTTPException(
                    status_code=400,
                    detail="Repair is not supported for the Databricks connection of this run.",
                )
            except Exception:
                log.exception("Databricks repair failed for run %s", metadata.run_id)
                raise HTTPException(status_code=502, detail="Databricks repair request failed.")

            # Clear only after a successful repair call, so a failed repair leaves state untouched.
            _clear_repaired_and_downstream(dag, run_id, repaired_task_ids, session, log)
            session.commit()

        return RedirectResponse(return_url, status_code=303)


class DatabricksWorkflowPlugin(AirflowPlugin):
    """
    Databricks Workflows plugin for Airflow.

    .. seealso::
        For more information on how to use this plugin, take a look at the guide:
        :ref:`howto/plugin:DatabricksWorkflowPlugin`
    """

    name = "databricks_workflow"

    operator_extra_links = [
        WorkflowJobRepairAllFailedLink(),
        WorkflowJobRepairSingleTaskLink(),
        WorkflowJobRunLink(),
    ]

    if AIRFLOW_V_3_1_1_PLUS:
        # Airflow 3.1.1+: repair is served by a FastAPI sub-application on the API server. Gated at
        # 3.1.1 because a repair link clicked in the browser authenticates via the ``_token`` cookie,
        # and the API server's ``get_user`` only honours that cookie from 3.1.1 onward (3.1.0 reads
        # the bearer/oauth schemes only); below that the backend and its links are not registered.
        fastapi_apps = [
            {
                "app": repair_app,
                "name": "Databricks Workflow Repair",
                "url_prefix": REPAIR_URL_PREFIX,
            }
        ]
    elif not AIRFLOW_V_3_0_PLUS:
        # Airflow 2.x: repair is served by a Flask-AppBuilder view.
        repair_databricks_view = RepairDatabricksTasks()
        repair_databricks_package = {
            "view": repair_databricks_view,
        }
        appbuilder_views = [repair_databricks_package]
