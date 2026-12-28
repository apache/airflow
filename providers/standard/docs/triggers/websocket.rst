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

Use :class:`~airflow.providers.standard.triggers.websocket.WebSocketTrigger` in a deferrable
operator when a service sends a single text reply over a WebSocket. The triggerer opens the
connection, optionally sends a text request and waits for the first message. This frees the
worker while the service processes the request.

Install the optional dependency (``websockets>=17.4``) wherever you import or run the trigger,
including on the triggerer. Make sure the triggerer can reach the service.

.. code-block:: bash

    pip install 'apache-airflow-providers-standard[websocket]'

Wait for an export
------------------

Suppose an export service accepts a request ID and sends a single JSON message when the export
finishes. The service returns the same result if a client repeats the request. In this Airflow 3
example the operator passes the expected ID to its resume method, so it can check the reply
even if a different worker resumes the task.

.. code-block:: python

    import json
    from datetime import timedelta

    from airflow.providers.standard.triggers.websocket import WebSocketTrigger
    from airflow.sdk import BaseOperator


    class ExportOperator(BaseOperator):
        def execute(self, context):
            ti = context["ti"]
            request_id = f"{ti.dag_id}/{ti.run_id}/{ti.task_id}/{ti.map_index}"
            self.defer(
                trigger=WebSocketTrigger(
                    url="wss://exports.example.org/jobs",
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


The trigger delivers the first text message unchanged, including an empty string. The operator
decides whether that message indicates success. If your service sends acknowledgements or
progress updates before the result, use a trigger that understands that protocol.

Omit ``message_to_send`` to listen without sending a request. An empty string sends an empty
text message. Use ``wss://`` for encrypted connections and keep sensitive data out of replies
because Airflow stores the event payload and may log it. The trigger suppresses WebSocket
protocol debug logs, but this does not prevent Airflow from logging events.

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
Other timeouts use the `websockets client defaults <https://websockets.readthedocs.io/en/stable/reference/asyncio/client.html>`_.
With ``websockets`` 17.4, opening the connection has a 10-second timeout.
The client sends a ping every 20 seconds and expects a pong within 20 seconds. These timeouts
do not limit the total duration of a healthy connection. The client uses the triggerer's
proxy settings by default.

The default maximum incoming message size is 1 MiB. For a large export, have the service
return a file location in the reply and retrieve the file in the operator.

Failures and retries
--------------------

A binary reply, invalid UTF-8, an oversized message or a connection that closes before a reply
fails the trigger. The trigger also rejects text containing a NUL character because PostgreSQL
cannot store it in the event's JSONB column. Set a timeout on
``defer()`` to limit the wait for a silent service. Closing the socket does not send a command
to cancel the remote operation.

.. warning::

    A triggerer restart or task retry can open a new connection and send the request again.
    During failover, two triggerers may submit the same request concurrently. The service
    must atomically associate each request ID with a single operation. In the example the
    service returns the original export result to every client using the same ID, even if
    the export finished while a client was disconnected.
