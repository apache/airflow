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

On Airflow 3.3 and later, a :ref:`retry policy <apache-airflow:concepts:retry-policies>` can use them to stop
retrying a request that will be refused again, and to wait as long as the server asked in ``Retry-After``:

.. code-block:: python

    from datetime import timedelta

    from airflow.providers.http.exceptions import HttpErrorException
    from airflow.providers.http.operators.http import HttpOperator
    from airflow.sdk import RetryDecision, RetryPolicy


    class HttpStatusPolicy(RetryPolicy):
        def evaluate(self, exception, try_number, max_tries, context=None):
            if not isinstance(exception, HttpErrorException) or exception.http_status_code is None:
                return RetryDecision.default()
            status = exception.http_status_code
            if exception.retry_after is not None:
                # The server chooses this number, so cap it.
                wait = min(exception.retry_after, 3600)
                return RetryDecision.retry(
                    delay=timedelta(seconds=wait), reason=f"HTTP {status}: waiting as the server asked"
                )
            if 400 <= status < 500 and status not in (408, 409, 423, 425, 429):
                return RetryDecision.fail(reason=f"HTTP {status}: the same request would be refused again")
            return RetryDecision.default()


    HttpOperator(
        task_id="get_report",
        method="GET",
        endpoint="reports/latest",
        retries=3,
        retry_policy=HttpStatusPolicy(),
    )

Every failure the policy does not decide on, such as a ``500``, or a ``429`` without ``Retry-After``, follows the
task's own ``retries`` and ``retry_delay``.
