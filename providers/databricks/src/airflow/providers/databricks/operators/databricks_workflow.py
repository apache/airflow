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
import time
from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any

from mergedeep import merge

from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowFailException,
    AirflowSkipException,
    BaseOperator,
    TaskGroup,
    TaskInstanceState,
    TriggerRule,
)
from airflow.providers.databricks.exceptions import DatabricksWorkflowRunError
from airflow.providers.databricks.hooks.databricks import DatabricksHook, RunLifeCycleState, RunState
from airflow.providers.databricks.plugins.databricks_workflow import (
    WorkflowJobRepairAllFailedLink,
    WorkflowJobRunLink,
    store_databricks_job_run_link,
)
from airflow.providers.databricks.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from types import TracebackType

    from airflow.models.taskmixin import DAGNode
    from airflow.providers.common.compat.sdk import Context


@dataclass
class WorkflowRunMetadata:
    """
    Metadata for a Databricks workflow run.

    :param run_id: The ID of the Databricks workflow run.
    :param job_id: The ID of the Databricks workflow job.
    :param conn_id: The connection ID used to connect to Databricks.
    :param task_key_map: Airflow ``task_id`` → Databricks ``task_key`` for the workflow's tasks.
        Optional and defaulted for backward compatibility with runs launched before it was added
        (those XComs carry only conn_id/job_id/run_id).
    """

    conn_id: str
    job_id: int
    run_id: int
    task_key_map: dict[str, str] = field(default_factory=dict)


def _flatten_node(
    node: TaskGroup | BaseOperator | DAGNode, tasks: list[BaseOperator] | None = None
) -> list[BaseOperator]:
    """Flatten a node (either a TaskGroup or Operator) to a list of nodes."""
    if tasks is None:
        tasks = []
    if isinstance(node, BaseOperator):
        return [node]

    if isinstance(node, TaskGroup):
        new_tasks = []
        for _, child in node.children.items():
            new_tasks += _flatten_node(child, tasks)

        return tasks + new_tasks

    return tasks


class _CreateDatabricksWorkflowOperator(BaseOperator):
    """
    Creates a Databricks workflow from a DatabricksWorkflowTaskGroup specified in a DAG.

    :param task_id: The task_id of the operator
    :param databricks_conn_id: The connection ID to use when connecting to Databricks.
    :param access_control_list: List of permissions to set on the job. Array of object
        (AccessControlRequestForUser) or object (AccessControlRequestForGroup) or object
        (AccessControlRequestForServicePrincipal).

        .. seealso::
            The access control list is applied both when creating a new job and when resetting
            an existing job. If access_control_list != [], the supplied ACL replaces the
            job's current permissions. Otherwise, the prior ACL stays in place. You can also manage
            job permissions directly in the Databricks UI.
    :param existing_clusters: A list of existing clusters to use for the workflow.
    :param extra_job_params: A dictionary of extra properties which will override the default Databricks
        Workflow Job definitions.
    :param jar_params: A list of jar parameters to pass to the workflow. These parameters will be passed to
        all jar tasks in the workflow.
    :param job_clusters: A list of job clusters to use for the workflow.
    :param max_concurrent_runs: The maximum number of concurrent runs for the workflow.
    :param notebook_params: A dictionary of notebook parameters to pass to the workflow. These parameters
        will be passed to all notebooks in the workflow.
    :param python_params: A list of python parameters to pass to the workflow. These parameters will be
        passed to all python tasks in the workflow.
    :param spark_submit_params: A list of spark submit parameters to pass to the workflow. These parameters
        will be passed to all spark submit tasks.
    :param tasks_to_convert: A dict of tasks to convert to a Databricks workflow. This list can also be
        populated after instantiation using the `add_task` method.
    """

    template_fields = (
        "databricks_conn_id",
        "access_control_list",
        "existing_clusters",
        "extra_job_params",
        "jar_params",
        "job_clusters",
        "max_concurrent_runs",
        "notebook_params",
        "python_params",
        "spark_submit_params",
    )
    caller = "_CreateDatabricksWorkflowOperator"
    operator_extra_links = (
        WorkflowJobRunLink(),
        WorkflowJobRepairAllFailedLink(),
    )

    def __init__(
        self,
        task_id: str,
        databricks_conn_id: str,
        access_control_list: list[dict] | None = None,
        existing_clusters: list[str] | None = None,
        extra_job_params: dict[str, Any] | None = None,
        jar_params: list[str] | None = None,
        job_clusters: list[dict[str, object]] | None = None,
        max_concurrent_runs: int = 1,
        notebook_params: dict | None = None,
        python_params: list | None = None,
        spark_submit_params: list | None = None,
        tasks_to_convert: dict[str, BaseOperator] | None = None,
        **kwargs,
    ):
        self.databricks_conn_id = databricks_conn_id
        self.access_control_list = access_control_list
        self.existing_clusters = existing_clusters or []
        self.extra_job_params = extra_job_params or {}
        self.jar_params = jar_params or []
        self.job_clusters = job_clusters or []
        self.max_concurrent_runs = max_concurrent_runs
        self.notebook_params = notebook_params or {}
        self.python_params = python_params or []
        self.spark_submit_params = spark_submit_params or []
        self.tasks_to_convert = tasks_to_convert or {}
        self.relevant_upstreams: list[str] = []
        self.workflow_run_metadata: WorkflowRunMetadata | None = None
        super().__init__(task_id=task_id, **kwargs)

    def _get_hook(self, caller: str) -> DatabricksHook:
        return DatabricksHook(
            self.databricks_conn_id,
            caller=caller,
        )

    @cached_property
    def _hook(self) -> DatabricksHook:
        return self._get_hook(caller=self.caller)

    def add_task(self, task_id, task: BaseOperator) -> None:
        """Add a task to the dict of tasks to convert to a Databricks workflow."""
        self.tasks_to_convert[task_id] = task

    @property
    def job_name(self) -> str:
        if not self.task_group:
            raise AirflowException("Task group must be set before accessing job_name")
        return f"{self.dag_id}.{self.task_group.group_id}"

    def create_workflow_json(self, context: Context | None = None) -> dict[str, object]:
        """Create a workflow json to be used in the Databricks API."""
        task_json = [
            task._convert_to_databricks_workflow_task(  # type: ignore[attr-defined]
                relevant_upstreams=self.relevant_upstreams, task_dict=self.tasks_to_convert, context=context
            )
            for task_id, task in self.tasks_to_convert.items()
        ]

        default_json = {
            "name": self.job_name,
            "email_notifications": {"no_alert_for_skipped_runs": False},
            "timeout_seconds": 0,
            "tasks": task_json,
            "format": "MULTI_TASK",
            "job_clusters": self.job_clusters,
            "max_concurrent_runs": self.max_concurrent_runs,
        }

        if self.access_control_list is not None:
            default_json["access_control_list"] = self.access_control_list

        return merge(default_json, self.extra_job_params)

    def _create_or_reset_job(self, context: Context) -> int:
        job_spec = self.create_workflow_json(context=context)
        existing_jobs = self._hook.list_jobs(job_name=self.job_name)
        job_id = existing_jobs[0]["job_id"] if existing_jobs else None
        if job_id:
            self.log.info(
                "Updating existing Databricks workflow job %s with spec %s",
                self.job_name,
                json.dumps(job_spec, indent=2),
            )
            self._hook.reset_job(job_id, job_spec)
        else:
            self.log.info(
                "Creating new Databricks workflow job %s with spec %s",
                self.job_name,
                json.dumps(job_spec, indent=2),
            )
            job_id = self._hook.create_job(job_spec)
        return job_id

    def _wait_for_job_to_start(self, run_id: int) -> None:
        run_url = self._hook.get_run_page_url(run_id)
        self.log.info("Check the progress of the Databricks job at %s", run_url)
        life_cycle_state = self._hook.get_run_state(run_id).life_cycle_state
        if life_cycle_state not in (
            RunLifeCycleState.PENDING.value,
            RunLifeCycleState.RUNNING.value,
            RunLifeCycleState.BLOCKED.value,
        ):
            raise AirflowException(f"Could not start the workflow job. State: {life_cycle_state}")
        while life_cycle_state in (RunLifeCycleState.PENDING.value, RunLifeCycleState.BLOCKED.value):
            self.log.info("Waiting for the Databricks job to start running")
            time.sleep(5)
            life_cycle_state = self._hook.get_run_state(run_id).life_cycle_state
        self.log.info("Databricks job started. State: %s", life_cycle_state)

    def execute(self, context: Context) -> Any:
        if not isinstance(self.task_group, DatabricksWorkflowTaskGroup):
            raise AirflowException("Task group must be a DatabricksWorkflowTaskGroup")

        job_id = self._create_or_reset_job(context)

        run_id = self._hook.run_now(
            {
                "job_id": job_id,
                "jar_params": self.jar_params,
                "notebook_params": self.notebook_params,
                "python_params": self.python_params,
                "spark_submit_params": self.spark_submit_params,
            }
        )

        self._wait_for_job_to_start(run_id)

        self.workflow_run_metadata = WorkflowRunMetadata(
            self.databricks_conn_id,
            job_id,
            run_id,
        )

        # Store operator links in XCom for Airflow 3 compatibility
        if AIRFLOW_V_3_0_PLUS:
            # Store the job run link
            store_databricks_job_run_link(
                context=context,
                metadata=self.workflow_run_metadata,
                logger=self.log,
            )

        return {
            "conn_id": self.databricks_conn_id,
            "job_id": job_id,
            "run_id": run_id,
            # Map each workflow task's Airflow task_id to the task_key registered with Databricks,
            # captured here from the live operators. The repair endpoint needs it because an
            # explicit ``databricks_task_key`` does not survive Dag serialization, so the API server
            # cannot otherwise recover the true key from the serialized Dag.
            "task_key_map": {
                task.task_id: task.databricks_task_key  # type: ignore[attr-defined]
                for task in self.tasks_to_convert.values()
            },
        }

    def on_kill(self) -> None:
        if self.workflow_run_metadata:
            run_id = self.workflow_run_metadata.run_id
            job_id = self.workflow_run_metadata.job_id

            self._hook.cancel_run(run_id)
            self.log.info(
                "Run: %(run_id)s of job_id: %(job_id)s was requested to be cancelled.",
                {"run_id": run_id, "job_id": job_id},
            )
        else:
            self.log.error(
                """
                Error: Workflow Run metadata is not populated, so the run was not canceled. This could be due
                to the workflow not being started or an error in the workflow creation process.
                """
            )


class DatabricksWorkflowTaskGroup(TaskGroup):
    """
    A task group that takes a list of tasks and creates a databricks workflow.

    The DatabricksWorkflowTaskGroup takes a list of tasks and creates a databricks workflow
    based on the metadata produced by those tasks. For a task to be eligible for this
    TaskGroup, it must contain the ``_convert_to_databricks_workflow_task`` method. If any tasks
    do not contain this method then the Taskgroup will raise an error at parse time.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksWorkflowTaskGroup`

    :param databricks_conn_id: The name of the databricks connection to use.
    :param existing_clusters: A list of existing clusters to use for this workflow.
    :param access_control_list: List of permissions to set on the job. Array of object
        (AccessControlRequestForUser) or object (AccessControlRequestForGroup) or object
        (AccessControlRequestForServicePrincipal).

        .. seealso::
            When provided, this is applied when the job is created and when an existing job is
            reset. Setting this replaces any existing job permissions, unless its value is
            an empty list. If access_control_list == [], the prior ACL remains in place.
    :param extra_job_params: A dictionary containing properties which will override the default
        Databricks Workflow Job definitions.
    :param jar_params: A list of jar parameters to pass to the workflow. These parameters will be passed to all jar
        tasks in the workflow.
    :param job_clusters: A list of job clusters to use for this workflow.
    :param max_concurrent_runs: The maximum number of concurrent runs for this workflow.
    :param notebook_packages: A list of dictionary of Python packages to be installed. Packages defined
        at the workflow task group level are installed for each of the notebook tasks under it. And
        packages defined at the notebook task level are installed specific for the notebook task.
    :param notebook_params: A dictionary of notebook parameters to pass to the workflow. These parameters
        will be passed to all notebook tasks in the workflow.
    :param python_params: A list of python parameters to pass to the workflow. These parameters will be passed to
        all python tasks in the workflow.
    :param spark_submit_params: A list of spark submit parameters to pass to the workflow. These parameters
        will be passed to all spark submit tasks.
    """

    is_databricks = True

    def __init__(
        self,
        databricks_conn_id: str,
        access_control_list: list[dict] | None = None,
        existing_clusters: list[str] | None = None,
        extra_job_params: dict[str, Any] | None = None,
        jar_params: list[str] | None = None,
        job_clusters: list[dict] | None = None,
        max_concurrent_runs: int = 1,
        notebook_packages: list[dict[str, Any]] | None = None,
        notebook_params: dict | None = None,
        python_params: list | None = None,
        spark_submit_params: list | None = None,
        **kwargs,
    ):
        self.databricks_conn_id = databricks_conn_id
        self.access_control_list = access_control_list
        self.existing_clusters = existing_clusters or []
        self.extra_job_params = extra_job_params or {}
        self.jar_params = jar_params or []
        self.job_clusters = job_clusters or []
        self.max_concurrent_runs = max_concurrent_runs
        self.notebook_packages = notebook_packages or []
        self.notebook_params = notebook_params or {}
        self.python_params = python_params or []
        self.spark_submit_params = spark_submit_params or []
        super().__init__(**kwargs)

    def __exit__(
        self, _type: type[BaseException] | None, _value: BaseException | None, _tb: TracebackType | None
    ) -> None:
        """Exit the context manager and add tasks to a single ``_CreateDatabricksWorkflowOperator``."""
        roots = list(self.get_roots())
        tasks = _flatten_node(self)

        create_databricks_workflow_task = _CreateDatabricksWorkflowOperator(
            dag=self.dag,
            task_group=self,
            task_id="launch",
            databricks_conn_id=self.databricks_conn_id,
            access_control_list=self.access_control_list,
            existing_clusters=self.existing_clusters,
            extra_job_params=self.extra_job_params,
            jar_params=self.jar_params,
            job_clusters=self.job_clusters,
            max_concurrent_runs=self.max_concurrent_runs,
            notebook_params=self.notebook_params,
            python_params=self.python_params,
            spark_submit_params=self.spark_submit_params,
        )

        try:
            for task in tasks:
                if not (
                    hasattr(task, "_convert_to_databricks_workflow_task")
                    and callable(task._convert_to_databricks_workflow_task)
                ):
                    raise AirflowException(
                        f"Task {task.task_id} does not support conversion to databricks workflow task."
                    )

                task.workflow_run_metadata = create_databricks_workflow_task.output
                create_databricks_workflow_task.relevant_upstreams.append(task.task_id)
                create_databricks_workflow_task.add_task(task.task_id, task)

            for root_task in roots:
                root_task.set_upstream(create_databricks_workflow_task)

            # When ``>>`` is called before the ``with`` block, the dependency is
            # recorded on the task group but the launch/leaf tasks don't exist yet.
            # Transfer those task-group-level dependencies now that the tasks are created.
            for upstream_id in self.upstream_task_ids:
                create_databricks_workflow_task.set_upstream(self.dag.get_task(upstream_id))
            for downstream_id in self.downstream_task_ids:
                for leaf_task in self.get_leaves():
                    leaf_task.set_downstream(self.dag.get_task(downstream_id))
        finally:
            super().__exit__(_type, _value, _tb)


# SUCCESS_WITH_FAILURES: a task failed, but a task that runs anyway (for example with ``run_if`` set
# to ``ALL_DONE``) succeeded after it. A CANCELED run is not repaired: a member task cancels only its
# own Databricks task, so a cancelled run was stopped on purpose (for example by the ``launch`` task's
# ``on_kill``).
REPAIRABLE_WORKFLOW_RESULT_STATES = ("FAILED", "TIMEDOUT", "SUCCESS_WITH_FAILURES")


class DatabricksRepairFailedOperator(BaseOperator):
    """
    Repair the failed tasks of the Databricks run launched by a ``DatabricksWorkflowTaskGroup``.

    Put it downstream of the group. With the default ``all_done`` trigger rule it runs once every
    task of the group has finished and waits for the Databricks run to finish. If the run failed,
    timed out or succeeded with failures, it re-runs all failed tasks with the Databricks repair API
    and waits again, up to ``max_repair_attempts`` times in each try of this task. If every task of
    the run succeeded, it does nothing.
    If the group was skipped, this task is skipped too.

    The failed tasks of the group stay failed in Airflow after a successful repair, so attach the
    tasks that should run after the group to this task. Clearing a failed task afterwards picks up
    the repaired attempt without running anything on Databricks.

    Clearing this task while its repair is running cancels the repair, and the new try does not
    repair a cancelled run, so it fails. Wait for the repair to finish before clearing this task.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:DatabricksRepairFailedOperator`

    :param workflow_task_group: The ``DatabricksWorkflowTaskGroup`` whose run to repair.
    :param max_repair_attempts: How many times to repair the run before failing. Each Airflow retry
        of this task repairs the run again up to this many times.
    :param polling_period_seconds: How often to check the state of the run, in seconds.
    """

    def __init__(
        self,
        *,
        workflow_task_group: DatabricksWorkflowTaskGroup,
        max_repair_attempts: int = 1,
        polling_period_seconds: int = 5,
        **kwargs,
    ) -> None:
        kwargs.setdefault("trigger_rule", TriggerRule.ALL_DONE)
        super().__init__(**kwargs)
        self.launch_task_id = workflow_task_group.child_id("launch")
        self.max_repair_attempts = max_repair_attempts
        self.polling_period_seconds = polling_period_seconds
        self._repairing_run: tuple[DatabricksHook, int] | None = None

    def _wait_for_run(self, hook: DatabricksHook, run_id: int) -> RunState:
        while not (state := hook.get_run_state(run_id)).is_terminal:
            self.log.info("Databricks run %s is %s, waiting", run_id, state.life_cycle_state)
            time.sleep(self.polling_period_seconds)
        return state

    def _is_launch_skipped(self, context: Context) -> bool:
        ti = context["ti"]
        if AIRFLOW_V_3_0_PLUS:
            states = ti.get_task_states(dag_id=ti.dag_id, task_ids=[self.launch_task_id], run_ids=[ti.run_id])
            state = states.get(ti.run_id, {}).get(self.launch_task_id)
        else:
            launch_ti = context["dag_run"].get_task_instance(self.launch_task_id)  # type: ignore[attr-defined]
            state = launch_ti.state if launch_ti else None
        return state == TaskInstanceState.SKIPPED

    def execute(self, context: Context) -> None:
        metadata = context["ti"].xcom_pull(task_ids=self.launch_task_id)
        if not metadata:
            # all_done also runs this task when the group was skipped. A failed launch must still
            # fail it, since it is the task that decides the state of the Dag run.
            if self._is_launch_skipped(context):
                raise AirflowSkipException(
                    f"{self.launch_task_id} was skipped, so there is nothing to repair."
                )
            raise AirflowFailException(
                f"No Databricks run to repair: {self.launch_task_id} did not start one."
            )
        run = WorkflowRunMetadata(**metadata)
        hook = DatabricksHook(run.conn_id, caller=self.__class__.__name__)
        self.log.info("Watching Databricks run %s at %s", run.run_id, hook.get_run_page_url(run.run_id))
        state = self._wait_for_run(hook, run.run_id)
        repairs = 0
        while state.result_state in REPAIRABLE_WORKFLOW_RESULT_STATES and repairs < self.max_repair_attempts:
            payload: dict[str, Any] = {"run_id": run.run_id, "rerun_all_failed_tasks": True}
            if (latest_repair_id := hook.get_latest_repair_id(run.run_id)) is not None:
                payload["latest_repair_id"] = latest_repair_id
            repairs += 1
            self.log.info(
                "Run %s ended with %s, starting repair %s of %s",
                run.run_id,
                state,
                repairs,
                self.max_repair_attempts,
            )
            self._repairing_run = (hook, run.run_id)
            hook.repair_run(payload)
            state = self._wait_for_run(hook, run.run_id)
            self._repairing_run = None
        if not state.is_successful:
            raise DatabricksWorkflowRunError(
                f"Databricks run {run.run_id} ended with {state} after {repairs} repair(s)."
            )

    def on_kill(self) -> None:
        if self._repairing_run:
            hook, run_id = self._repairing_run
            hook.cancel_run(run_id)
            self.log.info("Cancelled the repair of Databricks run %s.", run_id)
