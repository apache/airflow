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

.. _howto/retry-policy:HttpStatusRetryPolicy:

Retrying by HTTP status
=======================

A request for a missing resource gets a ``404`` on every retry, and a rate-limited service usually says how
long to wait. A task's ``retries`` and ``retry_delay`` treat both like any other failure.
:class:`~airflow.providers.http.policies.retry.HttpStatusRetryPolicy` is a
:ref:`retry policy <apache-airflow:concepts:retry-policies>` that tells them apart. It needs Airflow 3.3 or later.

.. code-block:: python

    from datetime import timedelta

    from airflow.providers.http.operators.http import HttpOperator
    from airflow.providers.http.policies.retry import HttpStatusRetryPolicy

    HttpOperator(
        task_id="get_report",
        method="GET",
        endpoint="reports/latest",
        retries=3,
        retry_delay=timedelta(minutes=10),
        retry_policy=HttpStatusRetryPolicy(),
    )

With this task, a ``404`` fails on the first try and leaves the three retries unused. A ``429`` with
``Retry-After: 5`` is retried five seconds later, not ten minutes later. A ``503`` is retried after ten minutes,
as it would be without the policy. The decision is in the task log, and a retry's reason is also stored on the
task instance:

.. code-block:: text

    Retry policy decision  action=retry  reason='HTTP 429: retrying after the 5 seconds the server asked for'
    Retry policy decision  action=fail   reason='HTTP 404: the same request would be refused again'

What the policy decides
-----------------------

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Failure
     - Decision
   * - Any error status with a ``Retry-After`` header
     - Retry after the wait the server asked for, cut to ``max_retry_after`` (one hour by default).
   * - Without that header, a ``4xx`` other than ``408``, ``409``, ``423``, ``425`` and ``429``
     - Fail the task.
   * - Anything else: a ``5xx`` or one of those five statuses without a usable header, a failure with no
       response
     - No decision. The task's own ``retries`` and ``retry_delay`` apply.

A retry the policy asks for still counts against the task's ``retries``. When a wait is cut to
``max_retry_after``, the retry comes back before the server asked and may be refused again. The reason on the
decision then names both the wait the server asked for and the cap.

``409`` and ``423`` get no decision because the status does not say which case it is. Some services answer
``409`` while another operation on the resource is still running, and the same request succeeds a little later.
Others answer it when the resource already exists, for example a Dag run triggered a second time with the same
``run_id``, and every retry fails the same way. With no decision such a task uses up its ``retries``, as it does
without the policy. For a service where ``409`` never clears, put your own policy that fails on it in front of
this one, as in :ref:`howto/retry-policy:HttpStatusRetryPolicy:combining`.

Which failures it reads
-----------------------

The policy reads the status from:

* the :class:`~airflow.providers.http.exceptions.HttpErrorException` that
  :class:`~airflow.providers.http.operators.http.HttpOperator` and the HTTP hooks raise, in deferrable mode too;
* ``requests.HTTPError``, ``httpx2.HTTPStatusError`` and ``aiohttp.ClientResponseError``, so it also works on a
  ``@task`` that calls ``response.raise_for_status()`` itself;
* tenacity's ``RetryError`` around one of the above, which ``HttpOperator`` raises when ``retry_args`` is set
  without ``reraise=True``.

A deferred ``HttpSensor`` keeps polling on an error status and does not fail with it, so the policy has
nothing to read there.

.. _howto/retry-policy:HttpStatusRetryPolicy:combining:

Combining it with other policies
--------------------------------

Because the policy leaves most failures alone, it can sit in a ``ChainRetryPolicy`` in front of rules for
them. Here a timeout, which has no response, is retried after a minute:

.. code-block:: python

    from datetime import timedelta

    import requests

    from airflow.providers.http.policies.retry import HttpStatusRetryPolicy
    from airflow.sdk import ChainRetryPolicy, ExceptionRetryPolicy, RetryRule

    retry_policy = ChainRetryPolicy(
        [
            HttpStatusRetryPolicy(),
            ExceptionRetryPolicy(rules=[RetryRule(exception=requests.Timeout, retry_delay=timedelta(minutes=1))]),
        ]
    )

``ChainRetryPolicy`` is in ``airflow.sdk`` from Airflow 3.4. On 3.3, import it from
``airflow.providers.common.compat.sdk``, which has it from ``apache-airflow-providers-common-compat`` 1.20.0.
