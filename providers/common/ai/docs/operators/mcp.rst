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

.. _howto/operator:mcp_tool:

Call one MCP tool: ``MCPToolOperator``
======================================

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

Use :class:`~airflow.providers.common.ai.operators.mcp.MCPToolOperator` to call one tool on an
`MCP <https://modelcontextprotocol.io/>`__ server when the Dag already knows which tool to call and
with what arguments. No model is involved, so the call costs no tokens and does the same thing on
every run.

To let a model choose among a server's tools, give
:class:`~airflow.providers.common.ai.toolsets.mcp.MCPToolset` to ``AgentOperator`` instead (see
:doc:`../toolsets/mcp`).

.. seealso::
    :ref:`howto/connection:mcp` for connection configuration.

Basic usage
-----------

Name the connection, the tool and its arguments. ``tool_name``, ``arguments`` and ``mcp_conn_id``
are templated. This task files an issue only when the load fails:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_mcp_tool.py
    :language: python
    :start-after: [START howto_operator_mcp_tool_basic]
    :end-before: [END howto_operator_mcp_tool_basic]

``retries=0`` is set because ``create_issue`` is not idempotent: a retry after a timeout could file
the same issue twice.

``publish`` is what keeps a failed load visible. Airflow sets a run's state from its leaf tasks, so
if ``file_issue`` were the only task after ``load``, a run whose load failed and whose issue was
filed would end as ``success``. With ``publish`` downstream of ``load`` as well, that run has an
``upstream_failed`` leaf and ends as ``failed``. When a Dag has nothing else to put after the task
that can fail, add an empty task with the default trigger rule.

What the task pushes to XCom
----------------------------

Without ``response_filter``, the task pushes:

- the tool's ``structuredContent``, when the server sends it;
- otherwise the text blocks of the result, joined one per line;
- otherwise, when a block is not text (an image, for example), every block as a dict.

A server that publishes an output schema wraps a plain value, so a tool that returns ``3`` arrives
as ``{"result": 3}``. A server that starts to send ``structuredContent`` changes the XCom value from
a string to a dict. Pass ``response_filter`` when a downstream task needs one fixed shape. It
receives FastMCP's ``CallToolResult``, and any task context values it names as keyword arguments,
such as ``run_id`` here:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_mcp_tool.py
    :language: python
    :start-after: [START howto_operator_mcp_tool_response_filter]
    :end-before: [END howto_operator_mcp_tool_response_filter]

Errors, timeouts and credentials
--------------------------------

- When the server answers with ``isError: true``, the task fails with
  :class:`~airflow.providers.common.ai.exceptions.MCPToolCallError`, which carries the server's
  message. The task's ``retries`` apply as usual.
- ``timeout`` bounds each response from the server. For HTTP and SSE it also bounds opening the
  session: a server that accepts the connection and then goes quiet fails the task with a
  ``TimeoutError`` after ``timeout`` seconds. A ``stdio`` server's startup is bounded by the
  connection's ``Extra.timeout`` instead. ``None`` or ``0`` sets no limit.
- ``token_provider`` and ``env_provider`` work as they do on ``MCPToolset``: they mint a bearer
  token for an HTTP or SSE server, or environment variables for a ``stdio`` server, once per task
  attempt. See :doc:`../toolsets/mcp`.
- ``log_response=True`` writes the value pushed to XCom to the task log. It is off by default, since a result can
  be large or hold data that should not reach the log.

Each task opens one session, calls the tool once, and closes the session. A ``stdio`` server starts
and stops with the task.

Calling a server from a ``@task``
---------------------------------

For anything beyond one call, such as listing tools or several calls in one session, use
``MCPHook`` in a plain ``@task``. ``call_tool`` makes one call and raises on ``isError``.
``get_client`` returns a FastMCP ``Client`` for everything else:

.. code-block:: python

    import asyncio

    from airflow.providers.common.ai.hooks.mcp import MCPHook
    from airflow.sdk import task


    @task
    def check_forecast_schema() -> None:
        client = MCPHook("weather_mcp").get_client(timeout=30)

        async def required_fields() -> list[str]:
            async with client:
                tools = {tool.name: tool for tool in await client.list_tools()}
                schema = tools["get_forecast"].model_dump(by_alias=True)["inputSchema"]
                return schema.get("required", [])

        if "city" not in asyncio.run(required_fields()):
            raise ValueError("get_forecast no longer requires a city")

Build the client before the event loop starts, as above: reading the connection is a blocking call.

Both methods are experimental like the operator, and ``get_client``'s ``timeout`` covers less than
the operator's for an SSE server: see :ref:`howto/hook:mcp:direct`.
