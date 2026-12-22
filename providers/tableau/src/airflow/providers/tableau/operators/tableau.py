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

from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING

from tableauserverclient import JobItem, ServerResponseError

from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowOptionalProviderFeatureException,
    AirflowSkipException,
    BaseOperator,
)
from airflow.providers.tableau.hooks.tableau import (
    TableauHook,
    TableauJobFailedException,
    TableauJobFinishCode,
)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context

# Tableau REST API error code returned when an extract refresh -- triggered directly via
# datasources/workbooks "refresh" or via running a scheduled extract refresh task ("tasks.run")
# -- is requested for a resource that already has one queued or running.
# See: https://help.tableau.com/current/api/rest_api/en-us/REST/rest_api_concepts_errors.htm
RESOURCE_CONFLICT_ERROR_CODE = "409093"

RESOURCES_METHODS = {
    "datasources": ["delete", "refresh"],
    "groups": ["delete"],
    "projects": ["delete"],
    "schedules": ["delete"],
    "sites": ["delete"],
    "subscriptions": ["delete"],
    "tasks": ["delete", "run"],
    "users": ["remove"],
    "workbooks": ["delete", "refresh"],
}


class TableauOperator(BaseOperator):
    """
    Execute a Tableau API Resource.

    https://tableau.github.io/server-client-python/docs/api-ref

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:TableauOperator`

    :param resource: The name of the resource to use.
    :param method: The name of the resource's method to execute.
    :param find: The reference of resource that will receive the action.
    :param match_with: The resource field name to be matched with find parameter. If several resources
        match, ``delete`` and ``remove`` fail and the other methods use the first one.
    :param site_id: The id of the site where the workbook belongs to.
    :param blocking_refresh: By default will be blocking means it will wait until it has finished.
    :param check_interval: time in seconds that the job should wait in
        between each instance state checks until operation is completed
    :param timeout: maximum total time in seconds to wait for a blocking refresh to finish before
        giving up with a ``TimeoutError``. ``None`` (the default) waits indefinitely until the job
        leaves the PENDING state.
    :param exponential_backoff: when ``True`` the wait between status checks grows by 50% each
        time, starting from ``check_interval``, instead of staying fixed.
    :param max_check_interval: maximum interval in seconds between two consecutive status checks
        when ``exponential_backoff`` is enabled. ``None`` leaves the growth uncapped.
    :param incremental_refresh: Whether to perform an incremental refresh instead of a full refresh.
        Only applies to datasource and workbook refresh operations. Defaults to False (full refresh).
    :param skip_on_conflict: When ``True``, treat a Tableau ``409093 Resource Conflict`` error
        while triggering a refresh, or while running an extract refresh task, as a skipped task
        instead of a failure. Raised when a refresh/run for the same resource is already queued
        or running. Applies to ``method="refresh"`` and to ``method="run"`` on ``tasks``.
        Defaults to ``False``, so the conflict fails the task as before.
    :param tableau_conn_id: The :ref:`Tableau Connection id <howto/connection:tableau>`
        containing the credentials to authenticate to the Tableau Server.
    """

    template_fields: Sequence[str] = (
        "find",
        "match_with",
        "tableau_conn_id",
    )

    def __init__(
        self,
        *,
        resource: str,
        method: str,
        find: str,
        match_with: str = "id",
        site_id: str | None = None,
        blocking_refresh: bool = True,
        check_interval: float = 20,
        timeout: float | None = None,
        exponential_backoff: bool = False,
        max_check_interval: float | None = None,
        incremental_refresh: bool = False,
        skip_on_conflict: bool = False,
        tableau_conn_id: str = "tableau_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.resource = resource
        self.method = method
        self.find = find
        self.match_with = match_with
        self.check_interval = check_interval
        self.timeout = timeout
        self.exponential_backoff = exponential_backoff
        self.max_check_interval = max_check_interval
        self.site_id = site_id
        self.blocking_refresh = blocking_refresh
        self.incremental_refresh = incremental_refresh
        self.skip_on_conflict = skip_on_conflict
        self.tableau_conn_id = tableau_conn_id

    def execute(self, context: Context) -> str | None:
        """
        Execute the Tableau API resource and push the job id or downloaded file URI to xcom.

        :param context: The task context during execution.
        :return: the id of the job that executes the extract refresh or downloaded file URI,
            ``None`` for ``delete`` and ``remove``.
        """
        available_resources = RESOURCES_METHODS.keys()
        if self.resource not in available_resources:
            error_message = f"Resource not found! Available Resources: {available_resources}"
            raise AirflowException(error_message)

        available_methods = RESOURCES_METHODS[self.resource]
        if self.method not in available_methods:
            error_message = f"Method not found! Available methods for {self.resource}: {available_methods}"
            raise AirflowException(error_message)

        if self.incremental_refresh and self.method != "refresh":
            self.log.warning(
                "incremental_refresh parameter is set to True but method is '%s'. "
                "This parameter only applies to 'refresh' operations and will be ignored.",
                self.method,
            )

        with TableauHook(self.site_id, self.tableau_conn_id) as tableau_hook:
            resource = getattr(tableau_hook.server, self.resource)
            method = getattr(resource, self.method)

            resource_id = self._get_resource_id(tableau_hook)

            if self.resource == "tasks" and self.method == "run":
                task_item = resource.get_by_id(resource_id)
                try:
                    response_bytes = method(task_item)
                except ServerResponseError as e:
                    if self.skip_on_conflict and e.code == RESOURCE_CONFLICT_ERROR_CODE:
                        raise AirflowSkipException(
                            f"Tableau task {resource_id} run is already queued or running "
                            f"({e.code}: {e.summary}); skipping this task."
                        ) from e
                    raise
                job_items = JobItem.from_response(response_bytes, tableau_hook.server.namespace)
                if not job_items:
                    raise ValueError("Tableau tasks.run returned no JobItem in response")
                job_id = job_items[0].id
            elif self.method == "refresh":
                try:
                    if self.incremental_refresh:
                        try:
                            response = method(resource_id, incremental=True)
                        except TypeError as e:
                            if "incremental" in str(e):
                                raise AirflowOptionalProviderFeatureException(
                                    "Incremental refresh requires tableauserverclient>=0.35. "
                                    "Please upgrade: pip install 'tableauserverclient>=0.35'"
                                ) from e
                            raise
                    else:
                        response = method(resource_id)
                except ServerResponseError as e:
                    if self.skip_on_conflict and e.code == RESOURCE_CONFLICT_ERROR_CODE:
                        raise AirflowSkipException(
                            f"Tableau {self.resource} refresh is already queued or running "
                            f"({e.code}: {e.summary}); skipping this task."
                        ) from e
                    raise
                job_id = response.id
            else:
                method(resource_id)
                return None

            if self.method == "refresh":
                if self.blocking_refresh:
                    if not tableau_hook.wait_for_state(
                        job_id=job_id,
                        check_interval=self.check_interval,
                        target_state=TableauJobFinishCode.SUCCESS,
                        timeout=self.timeout,
                        exponential_backoff=self.exponential_backoff,
                        max_check_interval=self.max_check_interval,
                    ):
                        raise TableauJobFailedException(f"The Tableau Refresh {self.resource} Job failed!")

        return job_id

    def _get_resource_id(self, tableau_hook: TableauHook) -> str:
        if self.match_with == "id":
            return self.find

        resources: Iterable = tableau_hook.get_all(resource_name=self.resource)
        if self.method in ("delete", "remove"):
            resources = list(resources)
            ids = [resource.id for resource in resources if getattr(resource, self.match_with) == self.find]
            if len(ids) > 1:
                raise ValueError(
                    f"Found {len(ids)} {self.resource} with {self.match_with} {self.find}, "
                    f"use one of these ids instead: {', '.join(ids)}"
                )

        for resource in resources:
            if getattr(resource, self.match_with) == self.find:
                resource_id = resource.id
                self.log.info("Found matching with id %s", resource_id)
                self.log.info("Resource object %s", resource)
                self.log.info("Content Name : %s", getattr(resource, "name", None))
                self.log.info("Content Folder : %s", getattr(resource, "project_name", None))
                self.log.info("Content URL : %s", getattr(resource, "webpage_url", None))
                return resource_id

        raise AirflowException(f"{self.resource} with {self.match_with} {self.find} not found!")
