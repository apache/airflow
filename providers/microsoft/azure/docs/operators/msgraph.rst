 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.


Microsoft Graph API Operators
=============================

Prerequisite Tasks
^^^^^^^^^^^^^^^^^^

.. include:: /operators/_partials/prerequisite_tasks.rst

.. _howto/operator:MSGraphAsyncOperator:

MSGraphAsyncOperator
----------------------------------
Use the
:class:`~airflow.providers.microsoft.azure.operators.msgraph.MSGraphAsyncOperator` to call Microsoft Graph API.


Below is an example of using this operator to get a Sharepoint site.

.. exampleinclude:: /../tests/system/microsoft/azure/example_msgraph.py
    :language: python
    :dedent: 0
    :start-after: [START howto_operator_graph_site]
    :end-before: [END howto_operator_graph_site]

Below is an example of using this operator to get a Sharepoint site pages.

.. exampleinclude:: /../tests/system/microsoft/azure/example_msgraph.py
    :language: python
    :dedent: 0
    :start-after: [START howto_operator_graph_site_pages]
    :end-before: [END howto_operator_graph_site_pages]

Below is an example of using this operator to get PowerBI workspaces.

.. exampleinclude:: /../tests/system/microsoft/azure/example_powerbi.py
    :language: python
    :dedent: 0
    :start-after: [START howto_operator_powerbi_workspaces]
    :end-before: [END howto_operator_powerbi_workspaces]

Below is an example of using this operator to get PowerBI workspaces info.

.. exampleinclude:: /../tests/system/microsoft/azure/example_powerbi.py
    :language: python
    :dedent: 0
    :start-after: [START howto_operator_powerbi_workspaces_info]
    :end-before: [END howto_operator_powerbi_workspaces_info]

Below is an example of using this operator to refresh PowerBI dataset.

.. exampleinclude:: /../tests/system/microsoft/azure/example_powerbi.py
    :language: python
    :dedent: 0
    :start-after: [START howto_operator_powerbi_refresh_dataset]
    :end-before: [END howto_operator_powerbi_refresh_dataset]

Below is an example of using this operator to create an item schedule in Fabric.

.. exampleinclude:: /../tests/system/microsoft/azure/example_msfabric.py
    :language: python
    :dedent: 0
    :start-after: [START howto_operator_ms_fabric_create_item_schedule]
    :end-before: [END howto_operator_ms_fabric_create_item_schedule]

.. _howto/operator:MSGraphAsyncOperator:deferrable:

Where the requests are sent from
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The operator is an async operator: it awaits its requests on the worker, page after page, and raises the
exception of a failed request as it is, so a
:ref:`retry policy <apache-airflow:concepts:retry-policies>` can tell a connection error from an error
response. The task holds its worker slot until the last page is processed, and ``result_processor`` and
``pagination_function`` run on the event loop.

Set ``deferrable=True`` to send the requests from the triggerer instead, which frees the worker slot while a
request is running. Every page then takes a trip to the triggerer and back to a worker, which is worth it for
responses that take long, not for short calls.

.. code-block:: python

    report_task = MSGraphAsyncOperator(
        task_id="usage_report",
        conn_id="msgraph_api",
        url="reports/getOffice365ActiveUserDetail(period='D180')",
        response_type="bytes",
        deferrable=True,
    )

The default is ``[operators] default_deferrable``, which is ``False`` unless configured. Whatever the value of
``deferrable``, the operator defers when:

* an ``event_handler`` or ``start_from_trigger=True`` is given, as both need a trigger;
* Airflow is older than 3.2, which has no async operators;
* ``durable=True`` is set on Airflow 3.3, which cannot access the task state store asynchronously. Below 3.3,
  ``durable`` has no effect.

Durable execution
~~~~~~~~~~~~~~~~~

Set ``durable=True`` to make the operator :doc:`durable <apache-airflow:core-concepts/resumable-tasks>`.
It keeps every processed page and the link to the next one in the
:doc:`task state store <apache-airflow:core-concepts/task-state-store>`, so a retry continues at the page
it stopped at. For a request that is not a ``GET``, it also keeps the result, so a retry returns it instead
of sending the request again. The pages and the link are removed from the store once the result is
returned. A page that is no longer in the store, for instance because it expired under
``[state_store] default_retention_days``, makes the task start again from the first page: in the same try when the
requests are awaited on the worker, in the next one when the task defers.

Pages are stored as they are, so pages larger than ``[state_store] max_value_storage_bytes`` need a state
store backend that offloads large values. Durable execution requires Airflow 3.3 or newer.

.. _howto/operator:MSGraphAsyncOperator:start_from_trigger:

Starting from the triggerer
~~~~~~~~~~~~~~~~~~~~~~~~~~~

A deferred operator does all its requests in the triggerer, so the only thing it does on a worker at the start
is to hand the first request over. With ``start_from_trigger=True`` the scheduler defers the task itself
and that first worker run is skipped. The worker gets involved once the response is there, to process it
and to follow the pagination.

.. code-block:: python

    site_task = MSGraphAsyncOperator(
        task_id="news_site",
        conn_id="msgraph_api",
        url="sites/{{ params.site }}",
        start_from_trigger=True,
    )

This needs Airflow 3.4 or later, on older versions the task starts on a worker as it does without the
argument. It also starts on a worker when:

* an argument which is passed on to the trigger is an ``XComArg``, a callable or a file-like object,
  as the triggerer cannot resolve or receive those;
* the task is mapped with ``expand``;
* ``durable=True`` is set, as a retry then resumes from the task state store on a worker.

Keep the following in mind when you enable it:

* The templated fields of the first request are rendered by the triggerer, which does not know the
  ``user_defined_macros`` and ``user_defined_filters`` of the Dag and always renders strings, also when
  ``render_template_as_native_obj`` is set.
* The task goes straight from scheduled to deferred, so the first request does not wait for a pool
  slot or for a worker.

Throttled requests
------------------

Microsoft Graph and SharePoint answer throttling with ``429 Too Many Requests`` or
``503 Service Unavailable`` and a ``Retry-After`` header. Once the HTTP client's own retries are spent,
:class:`~airflow.providers.microsoft.azure.hooks.msgraph.KiotaRequestAdapterHook` raises
:class:`~airflow.providers.microsoft.azure.exceptions.ThrottledRequestError`, whose ``retry_after``
holds the seconds that header asked for, or ``None`` without one. ``MSGraphAsyncOperator`` and
``MSGraphSensor`` raise the same error when the trigger reports a throttled request; the operator does so
unless a custom ``event_handler`` handles it.

A :ref:`retry policy <apache-airflow:concepts:retry-policies>` can read it and have the scheduler run the
task again after that wait, without the task holding a worker slot and without using one of its retries:

.. exampleinclude:: /../tests/system/microsoft/azure/example_msgraph_retry_after.py
    :language: python
    :dedent: 0
    :start-after: [START howto_msgraph_retry_after_policy]
    :end-before: [END howto_msgraph_retry_after_policy]

Set it on the operator:

.. exampleinclude:: /../tests/system/microsoft/azure/example_msgraph_retry_after.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_graph_retry_after]
    :end-before: [END howto_operator_graph_retry_after]

Or on a task that calls the hook itself:

.. exampleinclude:: /../tests/system/microsoft/azure/example_msgraph_retry_after.py
    :language: python
    :dedent: 4
    :start-after: [START howto_msgraph_retry_after_task]
    :end-before: [END howto_msgraph_retry_after_task]

This needs Airflow 3.4 or later, which added ``RetryDecision.reschedule``. Airflow 3.3 has retry policies
without it: return ``RetryDecision.retry`` there. The scheduler still waits the ``Retry-After``, but each wait
uses one of the task's ``retries``, so the policy needs no ``timeout``:

.. code-block:: python

    class RetryAfterPolicy(RetryPolicy):
        """Retry a throttled task once its ``Retry-After`` has passed."""

        def evaluate(self, exception, try_number, max_tries, context=None):
            if isinstance(exception, ThrottledRequestError) and exception.retry_after is not None:
                return RetryDecision.retry(
                    timedelta(seconds=exception.retry_after),
                    reason=f"{exception.status_code.phrase}, Retry-After {exception.retry_after:.0f}s",
                )
            return RetryDecision.default()

On either version, a throttled request without a ``Retry-After`` header falls through to the task's
``retries`` and ``retry_delay``.

Cross-References
----------------

* :doc:`Microsoft Graph Filesystem </filesystems/msgraph>` - For file operations using ObjectStoragePath

Reference
---------

For further information, look at:

* `Use the Microsoft Graph API <https://learn.microsoft.com/en-us/graph/use-the-api/>`__
* `Using the Power BI REST APIs <https://learn.microsoft.com/en-us/rest/api/power-bi/>`__
* `Using the Fabric REST APIs <https://learn.microsoft.com/en-us/rest/api/fabric/articles/using-fabric-apis/>`__
