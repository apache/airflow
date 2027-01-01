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

HTTP Operators
==============

The following code examples use the ``http_default`` connection which means the requests are sent against
`httpbin <https://www.httpbin.org/>`__ site to perform basic HTTP operations.

.. _howto/operator:HttpSensor:

HttpSensor
----------

Use the :class:`~airflow.providers.http.sensors.http.HttpSensor` to poke until the ``response_check`` callable evaluates
to ``true``.

Here we are poking until httpbin gives us a response text containing ``httpbin``.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_http_sensor_check]
    :end-before: [END howto_operator_http_http_sensor_check]

This sensor can also be used in deferrable mode

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_http_sensor_check_deferrable]
    :end-before: [END howto_operator_http_http_sensor_check_deferrable]

By default the sensor authenticates with basic auth built from the login and password of the connection.
To authenticate another way, pass a ``requests`` auth class as ``auth_type``, as for ``HttpOperator``.
Every poke builds a new instance of it, from the login and password of the connection when it has a login
and without arguments otherwise, so an auth class that obtains a session or a token does so for each
request and nothing is carried over from one poke to the next.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_http_sensor_check_auth_type]
    :end-before: [END howto_operator_http_http_sensor_check_auth_type]

.. note::
    A sensor with an ``auth_type`` pokes on the worker even when ``deferrable=True``, as a sensor with
    a ``response_check`` does: the trigger sends its requests with ``aiohttp``, which cannot use a
    ``requests`` auth class.

.. _howto/operator:RemoteExternalTaskSensor:

RemoteExternalTaskSensor
------------------------

Use the :class:`~airflow.providers.http.sensors.remote_external_task.RemoteExternalTaskSensor` to wait for a DAG,
or tasks of a DAG, in **another** Airflow instance, for example one run by another team.
:class:`~airflow.providers.standard.sensors.external_task.ExternalTaskSensor` only sees DAGs of the Airflow it
runs in; this sensor reads the states from the REST API of the remote Airflow instead. It takes the same
arguments as ``ExternalTaskSensor`` (``external_task_id``, ``external_task_ids``, ``allowed_states``,
``failed_states``, ``skipped_states``, ``execution_delta``, ``execution_date_fn``, ``check_existence``,
``soft_fail``) plus:

* ``http_conn_id``: an :ref:`HTTP connection <howto/connection:http>` with the host (and port) of the remote
  Airflow API server or webserver, and the login and password the remote needs (see below).
* ``api_version``: ``"v2"`` (default) for a remote Airflow 3, ``"v1"`` for a remote Airflow 2.

It is not an ``ExternalTaskSensor``, so the remote DAG does not show up in the DAG dependencies view of the
Airflow the sensor runs in, and the task has no link to a DAG of the local UI.

What the remote Airflow needs:

* **Airflow 3** (``"v2"``): its API needs an access token. With a login and password in the connection, the
  sensor gets one from ``/auth/token`` on every poke. That works with the auth managers that accept a user
  name and password there: the Simple auth manager, the Keycloak auth manager, and the FAB auth manager with
  database or LDAP authentication (not with OAuth). Without a login the sensor sends no token, so the
  connection extra must carry one, for example ``{"Authorization": "Bearer <token>"}``; otherwise the remote
  answers 401.
* **Airflow 2** (``"v1"``): the login and password are sent with basic authentication, which only works if
  ``[api] auth_backends`` of the remote includes a basic auth backend
  (``airflow.providers.fab.auth_manager.api.auth.backend.basic_auth``, or the deprecated
  ``airflow.api.auth.backend.basic_auth``). The default, ``airflow.api.auth.backend.session``, accepts
  browser sessions only, so the requests fail with 401.

The user only needs read access to the DAG, its DAG runs and task instances.

The remote DAG run is matched by its logical date (``execution_date`` in Airflow 2). For the same cron
schedule the dates of the two instances may differ: by default, Airflow 2 sets the logical date of a run to
the start of its data interval, while Airflow 3 sets it to the time the run is scheduled. Use
``execution_delta`` or ``execution_date_fn`` to point at the right remote run. For example, an Airflow 3
DAG scheduled at ``0 5 * * *`` waiting for an Airflow 2 DAG scheduled at ``0 3 * * *``: the run of
November 17 at 05:00 needs the remote run with the logical date November 16 at 03:00.

.. code-block:: python

    from datetime import timedelta

    from airflow.providers.http.sensors.remote_external_task import RemoteExternalTaskSensor

    wait_for_partner_load = RemoteExternalTaskSensor(
        task_id="wait_for_partner_load",
        http_conn_id="partner_airflow",
        api_version="v1",
        external_dag_id="partner_daily_load",
        external_task_ids=["load_group.load_orders", "build_mart"],
        execution_delta=timedelta(days=1, hours=2),
        failed_states=["failed"],
        check_existence=True,
        mode="reschedule",
        poke_interval=300,
        timeout=6 * 60 * 60,
    )

In Airflow 3 some DAG runs have no logical date: runs triggered by assets, and manual runs when no logical
date is given in the trigger form or API call. Such a run cannot be matched by its logical date, so the
sensor does not see it, and it cannot wait for a remote DAG scheduled on assets; the date in a run id
(``manual__<date>``) is the time it was triggered, not its logical date. This is the same for
``ExternalTaskSensor``.

Tasks in a task group are referred to by their full id, with the group id before a dot. Waiting for a whole
task group (``external_task_group_id``) is not supported yet, nor is deferrable mode.

All map indexes of a mapped task must reach ``allowed_states``, except ``removed`` ones (left over when a
mapped task is rerun with fewer items); one map index in ``failed_states`` or ``skipped_states`` is enough to
fail or skip the sensor. For a task inside a loop (Airflow 3.4+), only its latest pass counts, as for
``ExternalTaskSensor``.

``POST`` requests, such as the one that sends the login and password and, with ``api_version="v1"``, the one that
reads the states of tasks, follow a redirect only within the same host, as ``HttpHook`` sends the headers of the
connection: a 307 or 308 from ``http`` to ``https`` on the default ports is followed. Any other redirect of a ``POST``
fails the task; set the final address of the remote Airflow in the connection then.

Requests to the remote Airflow time out after 60 seconds, or after ``timeout`` from the connection extra
(seconds, or a ``[connect, read]`` pair). Connection errors, read timeouts, 429 and 5xx answers are retried
three times with a growing pause before the try fails, with the status and ``Retry-After`` of the last answer
on the error for an ``HttpStatusRetryPolicy``. These pauses do not follow ``Retry-After``, so a server asking for
a long wait cannot hold the worker slot inside one request; other errors (for example 403 when the user cannot read the
DAG) fail the task without retries.

Set ``check_existence=True`` if the DAG id may be mistyped: otherwise a DAG that does not exist in the remote
Airflow (for example one that is not deployed yet) looks the same as a run that has not started yet, and the
sensor waits until the timeout (with a warning in the log on every poke when the remote is Airflow 3). Any
other 404, such as an unknown route behind a wrong path prefix or ``api_version="v2"`` pointed at an
Airflow 2 webserver, fails the task.

.. _howto/operator:RemoteTriggerDagRunOperator:

RemoteTriggerDagRunOperator
---------------------------

Use the :class:`~airflow.providers.http.operators.remote_trigger_dagrun.RemoteTriggerDagRunOperator` to trigger a
Dag in **another** Airflow instance.
:class:`~airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator` only triggers Dags of the
Airflow it runs in; this operator uses the REST API of the remote Airflow instead.

.. code-block:: python

    from airflow.providers.http.operators.remote_trigger_dagrun import RemoteTriggerDagRunOperator

    trigger_partner_report = RemoteTriggerDagRunOperator(
        task_id="trigger_partner_report",
        http_conn_id="partner_airflow",
        trigger_dag_id="partner_report",
        conf={"day": "{{ ds }}"},
        wait_for_completion=True,
        poke_interval=60,
        retries=3,
    )

The remote Airflow must be 2.5.2 or later: older versions refuse the note that the operator sends with every trigger
request.

The connection, ``api_version`` and the authentication work as for the
:ref:`RemoteExternalTaskSensor <howto/operator:RemoteExternalTaskSensor>`, but the user also needs the permission
to trigger the remote Dag, next to reading its runs. The run ID of the remote run is pushed to XCom with the key
``trigger_run_id``.

**Retries do not trigger the Dag twice.** The answer to a trigger request can get lost on the way although the
remote run was created. The operator therefore derives the run ID from its own task instance, so that it is the
same on every retry, and a retry goes on with the run an earlier try triggered:

* With ``wait_for_completion=True`` it waits for a run that is still going. If the run failed, the retry triggers
  an additional one.
* Without it, the task succeeds as soon as the run exists, whatever its state.

A run that exists keeps its ``conf``, also if ``conf`` of the task changed before the retry.

The operator never clears, changes or deletes a remote run that exists. Clearing the task triggers an additional
run, unless ``trigger_run_id`` or ``logical_date`` is set, see below.

The operator recognizes a cleared task by its ``max_tries``, which Airflow computes again when a task is cleared. In
two cases the number can stay the same. The cleared task then goes on with the run from before, and succeeds without a
new one if that run succeeded:

* The ``retries`` of the task were lowered since its last run. Clear the task once more to trigger a new run.
* The task was cleared while it was running. Whether the number changes then depends on the Airflow version.

A retry looks for the runs of the earlier tries in the remote Airflow. If one of them was deleted there, the retry can
trigger the Dag again.

The run ID also contains ``[api] base_url`` (``[webserver] base_url`` in Airflow 2) of the Airflow the operator
runs in. If two Airflow instances with the same ``base_url`` run the same Dag, for example both with the default
one, and trigger the same remote Dag, set ``trigger_run_id`` yourself.

The remote Dag can have only one run per run ID and per logical date. With ``trigger_run_id`` or ``logical_date``
set, the remote Dag may therefore already have a run with that ID or date: somebody else triggered it, or this task
did before it was cleared. The task then fails without retries, or is skipped with
``skip_when_already_exists=True``. A retry still goes on with the run an earlier try triggered, but if that run
failed, it does not trigger another one: clear the run in the remote Airflow before the next retry.

The note of the remote run names the task that triggered it. With ``trigger_run_id``, a retry recognizes its own run
by that note, so a run whose note was replaced in the remote Airflow counts as somebody else's.

If the task is killed or times out, the remote run goes on.

While it waits, the task keeps its worker slot. Set ``execution_timeout`` to limit the wait, for example because the
run of a paused Dag stays queued. To free the slot, do not wait in this task, and wait in a
``RemoteExternalTaskSensor`` with ``mode="reschedule"`` instead: it finds the run by its logical date, so pass the
same ``logical_date`` to the operator.

Deferrable mode, resetting an existing run, and a link to the remote UI are not supported yet.

.. _howto/operator:HttpOperator:

HttpOperator
------------

Use the :class:`~airflow.providers.http.operators.http.HttpOperator` to call HTTP requests and get
the response text back.

Deferrable mode runs the request in the Triggerer. A Triggerer restart can replay
it, so non-idempotent methods (including the default ``POST``) log a warning.
See :ref:`howto/deferrable:HttpOperator` for the idempotent method set and how
to silence the warning with ``warn_on_non_idempotent=False``.

.. warning:: Configuring ``https`` via HttpOperator is counter-intuitive

   For historical reasons, configuring ``HTTPS`` connectivity via HTTP operator is, well, difficult and
   counter-intuitive. The Operator defaults to ``http`` protocol and you can change the schema used by the
   operator via ``scheme`` connection attribute. However, this field was originally added to connection for
   database type of URIs, where database schemes are set traditionally as first component of URI ``path``.
   Therefore if you want to configure as ``https`` connection via URI, you need to pass ``https`` scheme
   to the HttpOperator. AS stupid as it looks, your connection URI will look like this:
   ``http://your_host:443/https``. Then if you want to use different URL paths in HttpOperator
   you should pass your path as ``endpoint`` parameter when running the task. For example to run a query to
   ``https://your_host:443/my_endpoint`` you need to set the endpoint parameter to ``my_endpoint``.
   Alternatively, if you want, you could also percent-encode the host including the ``https://`` prefix,
   and as long it contains ``://`` (percent-encoded ``%3a%2f%2f``), the first component of the path will
   not be used as scheme. Your URI definition might then look like ``http://https%3a%2f%2fyour_host:443/``.
   In this case, however, the ``path`` will not be used at all - you still need to use ``endpoint``
   parameter in the task if wish to make a request with specific path. As counter-intuitive as it is, this
   is historically the way how the operator/hook works and it's not easy to change without breaking
   backwards compatibility because there are other operators build on top of the ``HttpOperator`` that
   rely on that functionality and there are many users using it already.


In the first example we are calling a ``POST`` with json data and succeed when we get the same json data back
otherwise the task will fail.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_task_post_op]
    :end-before: [END howto_operator_http_task_post_op]

Here we are calling a ``GET`` request and pass params to it. The task will succeed regardless of the response text.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_task_get_op]
    :end-before: [END howto_operator_http_task_get_op]

HttpOperator returns the response body as text by default. If you want to modify the response before passing
it on to the next downstream task, use ``response_filter``. The value returned by ``response_filter`` becomes
the task result, which can be pulled by downstream tasks with XCom. This is useful if:

- the API you are consuming returns a large JSON payload and you're interested in a subset of the data
- the API returns data in xml or csv and you want to convert it to JSON
- you're interested in the headers of the response instead of the body

Below is an example of retrieving data from a REST API and only returning the ``status`` query parameter from
the response body.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_task_get_op_response_filter]
    :end-before: [END howto_operator_http_task_get_op_response_filter]

In the third example we are performing a ``PUT`` operation to put / set data according to the data that is being
provided to the request.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_task_put_op]
    :end-before: [END howto_operator_http_task_put_op]

In this example we call a ``DELETE`` operation to the ``delete`` endpoint. This time we are passing form data to the
request.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_task_del_op]
    :end-before: [END howto_operator_http_task_del_op]

Here we pass form data to a ``POST`` operation which is equal to a usual form submit.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_task_post_op_formenc]
    :end-before: [END howto_operator_http_task_post_op_formenc]

The :class:`~airflow.providers.http.operators.paginated.HttpOperator` also allows to repeatedly call an API
endpoint, typically to loop over its pages. All API responses are stored in memory by the Operator and returned
in one single result. Thus, it can be more memory and CPU intensive compared to a non-paginated call.

By default, the result of the HttpOperator will become a list of Response.text (instead of one single
Response.text object).

Example - Let's assume your API returns a JSON body containing a cursor:
You can write a ``pagination_function`` that will receive the raw ``request.Response`` object of your request, and
generate new request parameters (as ``dict``) based on this cursor. The HttpOperator will repeat calls to the
API until the function stop returning anything.

.. exampleinclude:: /../../http/tests/system/http/example_http.py
    :language: python
    :start-after: [START howto_operator_http_pagination_function]
    :end-before: [END howto_operator_http_pagination_function]

.. _howto/operator:HttpOperator:failed-requests:

Reacting to the status of a failed request
------------------------------------------

When a response has a status outside the 2xx and 3xx range,
:class:`~airflow.providers.http.operators.http.HttpOperator`,
:class:`~airflow.providers.http.hooks.http.HttpHook` and
:class:`~airflow.providers.http.hooks.http.HttpAsyncHook` raise
:class:`~airflow.providers.http.exceptions.HttpErrorException`. It is an ``AirflowException`` whose message is
``"<status>:<reason>"``, and it carries two attributes:

* ``http_status_code``: the status of the response.
* ``retry_after``: the seconds the server asked the caller to wait in its ``Retry-After`` header, or ``None``
  when the response had no usable header. Both forms of the header are read, a number of seconds and an HTTP date.

A deferrable ``HttpOperator`` raises it with the same attributes when the task resumes. Its message there is
``"Unexpected error in the operation: <status>:<reason>"``, so read the attributes, not the message.

Two cases raise something else:

* With ``retry_args``, tenacity raises its own ``RetryError`` once it gives up. Add ``reraise=True`` to
  ``retry_args`` to get the ``HttpErrorException`` of the last attempt.
* A request made directly on the session from ``HttpAsyncHook.session()`` raises ``aiohttp.ClientResponseError``.

On Airflow 3.3 and later, :class:`~airflow.providers.http.policies.retry.HttpStatusRetryPolicy` uses them to stop
retrying a request that will be refused again, and to wait as long as a rate-limited service asked. See
:ref:`howto/retry-policy:HttpStatusRetryPolicy`.
