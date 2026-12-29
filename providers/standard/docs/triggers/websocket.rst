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

.. _howto/trigger:WebSocketTrigger:

WebSocketTrigger
================

Use :class:`~airflow.providers.standard.triggers.websocket.WebSocketTrigger` from a
:ref:`deferrable operator <deferring/writing>` to wait for one text reply. The operator releases
its worker slot while the triggerer holds the connection open. The trigger can send a request
on that connection, ignore intermediate messages and pass the first matching reply to the operator.

Choose a WebSocket when the service pushes results or requires the request and reply on the
same connection. If the service keeps a durable status endpoint, polling can be simpler,
especially when a client that disconnects would miss the result.

Set up Airflow
--------------

1. In your Airflow environment, set ``AIRFLOW_VERSION`` to the version you currently run.
   Install the Standard provider with the ``websocket`` extra wherever the Dag is parsed or
   executed and on every triggerer. This extra installs ``websockets>=17.4``.

   .. code-block:: bash

       pip install "apache-airflow==${AIRFLOW_VERSION}" 'apache-airflow-providers-standard[websocket]'

2. Run at least one triggerer alongside the scheduler. For a self-managed deployment without
   a running triggerer, start one with ``airflow triggerer``. Check that the triggerer can
   reach the endpoint and trusts its TLS certificate.
3. If the service sends only the final reply, omit ``message_filter`` in the example below.
   Otherwise, deploy the filter on every triggerer and restart the triggerers after deployment.

Wait for an export
------------------

In this Airflow 3 example, the export service accepts a request ID and sends JSON text messages
on the same connection. An acknowledgement and progress update precede the result.

.. code-block:: text

    {"status": "accepted"}
    {"status": "running", "percent": 60}
    {"status": "succeeded", "request_id": "<the ID from the request>"}

Define the filter in ``my_project/filters.py`` in a Python package installed on the triggerers.
The triggerer must be able to import it independently of your Dag bundle.

.. code-block:: python

    import json


    def is_export_result(message: str) -> bool:
        return json.loads(message)["status"] in {"succeeded", "failed", "cancelled"}


Include terminal failures so the operator can act on them immediately. Returning ``False``
keeps listening without resending the request. Returning ``True`` delivers the original text.

Save the following as ``websocket_export.py`` in your Dag folder. Replace the example URL
with your service endpoint and adapt the request and filter to its message format.

.. code-block:: python

    import json
    from datetime import UTC, datetime, timedelta

    from airflow.providers.standard.triggers.websocket import WebSocketTrigger
    from airflow.sdk import DAG, BaseOperator


    class ExportOperator(BaseOperator):
        def execute(self, context):
            ti = context["ti"]
            request_id = f"{ti.dag_id}/{ti.run_id}/{ti.task_id}/{ti.map_index}"
            self.defer(
                trigger=WebSocketTrigger(
                    url="wss://exports.example.org/jobs",
                    message_filter="my_project.filters.is_export_result",
                    message_to_send=json.dumps({"action": "export", "request_id": request_id}),
                ),
                method_name="execute_complete",
                kwargs={"request_id": request_id},
                timeout=timedelta(hours=2),
            )

        def execute_complete(self, context, request_id, event):
            reply = json.loads(event)
            if not isinstance(reply, dict) or reply.get("request_id") != request_id:
                raise ValueError("Unexpected export reply")
            if reply.get("status") != "succeeded":
                raise ValueError("Export did not succeed")


    with DAG(
        dag_id="websocket_export",
        start_date=datetime(2025, 1, 1, tzinfo=UTC),
        schedule=None,
        catchup=False,
    ):
        ExportOperator(task_id="export")


Unpause and trigger ``websocket_export`` in the Airflow UI. The task defers while waiting
for a result. When a reply matches, Airflow resumes the task in ``execute_complete``.
The operator checks the original request ID and succeeds only for ``succeeded``.
Passing the ID through ``kwargs`` makes it available even if a different worker resumes the task.

Configure the exchange
----------------------

* Omit ``message_to_send`` to listen without sending a request. An empty string sends an empty
  text message.
* Omit ``message_filter`` to accept the first text message, including an empty string.
  Otherwise, supply the dotted import path of a trusted synchronous callable. Before connecting,
  the trigger checks that its signature accepts one positional text argument. Python decorators
  should preserve that calling convention. If the signature is unavailable, use a Python wrapper.
  The trigger can only check the result when a message arrives. Return ``True`` to deliver the
  original reply or ``False`` to keep listening. Any other result or an exception from the
  filter, including ``asyncio.CancelledError``, fails the trigger.
* Set ``timeout`` on ``defer()`` to bound the wait if the service stays silent or no reply matches.
* Use ``wss://`` for encrypted connections. Keep sensitive data out of replies because Airflow
  stores the event payload and may log it even though the trigger suppresses wire debug logs.

The triggerer runs filters in a shared pool of worker threads. Keep filters thread-safe, quick,
bounded and free of side effects. Avoid network calls, database queries and sleeps. When Airflow
cancels the trigger, the socket closes, but a running filter can finish later. Slow filters can
tie up threads needed by other triggers and delay shutdown.

Request and connection settings
-------------------------------

When calling ``defer()``, pass the operator's already rendered values. Airflow does not render
Jinja expressions in the trigger arguments a second time. With ``start_from_trigger=True``
on Airflow 3.3 and later, the triggerer renders fields declared in the operator's
``template_fields`` that also appear in ``start_trigger_args.trigger_kwargs`` and exist on the trigger.

The trigger validates the final request before connecting. Use a URL without whitespace or
control characters and a nonzero port. Encode spaces as ``%20``. Redirects must preserve the
scheme, host, effective port and URL credentials. The request message must be valid UTF-8 text.

Use ``headers`` for additional HTTP handshake headers. Header names are case-insensitive and
must be unique. The client manages ``Host``, ``Connection``, ``Upgrade`` and ``Sec-WebSocket-*``
headers. Omit ``Content-Length``, ``Transfer-Encoding``, ``Proxy-Authorization`` and
``Proxy-Connection``. Configure proxy authentication on the triggerer. If the URL contains
credentials, omit the ``Authorization`` header. Airflow reserves the keys ``__classname__``,
``__id__``, ``__type`` and ``__var`` for serialization.

The trigger closes the connection before delivering the event, with a one-second close timeout.
If cancellation interrupts the closing handshake, the trigger waits for the remainder of
that timeout before propagating cancellation. Other timeouts use the
`websockets client defaults <https://websockets.readthedocs.io/en/stable/reference/asyncio/client.html>`_.
With ``websockets`` 17.4, opening the connection has a 10-second timeout.
The client sends a ping every 20 seconds and expects a pong within 20 seconds. These timeouts
do not limit the total duration of a healthy connection. The client uses the triggerer's
proxy settings by default.

The default maximum incoming message size is 1 MiB. For a large export, have the service
return a file location in the reply and retrieve the file in the operator.

Failures and retries
--------------------

A binary reply, invalid UTF-8, an oversized message or a connection that closes before a
matching reply fails the trigger. The trigger rejects text containing a NUL character before
filtering because PostgreSQL cannot store it in the event's JSONB column. Closing the socket
does not send a command to cancel the remote operation.

.. warning::

    A triggerer restart or task retry can open a new connection and send the request again.
    During failover, two triggerers may submit the same request concurrently. The service
    must atomically associate each request ID with a single operation. In the example the
    service returns the original export result to every client using the same ID, even if
    the export finished while a client was disconnected.

Troubleshooting
---------------

* **The task stays deferred.** Check the triggerer's health and available capacity. Confirm
  that the service sends a final message the filter accepts, including after a reconnect.
* **The filter cannot be imported.** Test ``from my_project.filters import is_export_result``
  in the triggerer's Python environment. Installing it only on the worker is insufficient.
* **The connection fails.** A ``proxy HTTP 503`` error identifies the configured proxy.
  An ``HTTP 403`` response during the opening handshake is a reason to check the endpoint
  and its authentication requirements.
* **The connection closes before the result.** Check the service and proxy idle timeouts.
  The trigger does not reconnect within the same run. A task retry opens a new connection.
