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

.. _howto/frameworks:strands:

Strands Agents
==============

You have an agent built with `Strands Agents <https://strandsagents.com/>`__ and you
want it to run as an Airflow task: on a schedule, after an upstream task, or when an
asset updates, reading data through connections your deployment already manages. The
agent, its model, its loop, its hooks and your own ``@tool`` functions stay plain
Strands. Airflow adds these, each of which you can use without the others:

- The :class:`~airflow.providers.common.ai.tools.strands.AirflowTools` plugin gives the
  agent access to your warehouse, object storage and other systems through Airflow
  connections, limited by each toolset, with Airflow's secret masker applied to every
  result.
- :func:`~airflow.providers.common.ai.tools.tracing.agent_framework_tracing` puts the
  task's identity on Strands' OpenTelemetry spans and keeps prompts and tool results out
  of them.
- :func:`~airflow.providers.common.ai.durable.strands.invoke_durably` resumes the agent
  from its last checkpoint when Airflow retries the task, instead of starting it again
  from the prompt.

If you are not tied to Strands,
:class:`~airflow.providers.common.ai.operators.agent.AgentOperator` runs a Pydantic AI
agent with the same toolsets, replays each finished model call and tool call on a retry,
and adds a human review step. See :ref:`howto/operator:agent`.

.. note::

    ``AirflowTools``, ``agent_framework_tracing`` and ``invoke_durably`` are
    experimental: they may change in a minor release of this provider. The tool
    interface they build on,
    :class:`~airflow.providers.common.ai.tools.AirflowTool` and
    :class:`~airflow.providers.common.ai.tools.ToolProvider`, is stable. See
    :ref:`howto/stability`.

.. _howto/frameworks:strands-install:

Installation
------------

Install the provider with the ``sql`` extra, which the examples' SQL toolset needs, the
``anthropic`` extra for the Claude model the examples use, and Strands:

.. code-block:: bash

    pip install "apache-airflow-providers-common-ai[anthropic,sql]" "strands-agents>=1.56.0"

Keep the lower bound on ``strands-agents``. 1.56 is the oldest release this integration
is tested with, and PyPI also holds a ``0.0.1`` placeholder release with no
dependencies, which a resolver that cannot satisfy Strands' real dependencies may pick
instead of reporting a conflict.

Strands pins versions of ``anthropic`` and ``mcp``, which this provider also uses:

- ``anthropic``: install it through this provider's ``anthropic`` extra, as above, and
  not through Strands' own. On Strands releases before 1.65 that extra requires an
  ``anthropic`` release older than 1.0, and this provider's needs 1.15 or later.
- ``mcp``: Strands releases up to 1.62 require ``mcp`` below 2.2, so installing one of
  them downgrades a newer ``mcp``, which ``MCPToolset`` uses. Strands 1.63 and later
  accept ``mcp`` 2.2 and 2.3.

Try the tools from a script
---------------------------

``AirflowTools`` needs no Dag, scheduler or metadata database. A Python script that can
see an Airflow connection can give an agent a toolset's tools, so you can try an agent
on your machine before you put it in a task. Define the connection in an environment
variable. This one is SQLite, which needs ``apache-airflow-providers-sqlite`` installed:

.. code-block:: bash

    export AIRFLOW_CONN_CRM='{"conn_type": "sqlite", "host": "/tmp/crm.db"}'

Then build the agent as you would without Airflow, with ``AirflowTools`` in ``plugins``.
This one uses Claude: ``AnthropicModel`` creates an Anthropic client, which reads
``ANTHROPIC_API_KEY`` from the environment:

.. code-block:: python

    from strands import Agent
    from strands.models.anthropic import AnthropicModel

    from airflow.providers.common.ai.tools.strands import AirflowTools
    from airflow.providers.common.ai.toolsets.sql import SQLToolset

    agent = Agent(
        model=AnthropicModel(model_id="claude-sonnet-5", max_tokens=1024),
        system_prompt="Use list_tables, get_schema and query to answer.",
        plugins=[AirflowTools(SQLToolset(db_conn_id="crm"))],
    )
    agent("Which customer has the highest ARR?")

The script expects ``/tmp/crm.db`` to be a SQLite database the agent can explore, such as
one with a ``customers`` table. Strands prints the model's reply as it streams, with a
line for each tool call. With three customers in the table, a run printed this, between
the log lines Airflow writes for each call:

.. code-block:: text

    Tool #1: list_tables

    Tool #2: get_schema

    Tool #3: query
    **Globex** (AMER region) has the highest ARR at **$340,000**.

On Airflow 3, a script reads connections from environment variables and from a
configured secrets backend. It does not see a connection that exists only in the
metadata database, such as one created with ``airflow connections add``. A connection
the script cannot find is not something the model can fix by changing a query, so the
first tool call ends the run. Strands raises ``EventLoopException`` out of the
``agent(...)`` call, with the message of the
:class:`~airflow.providers.common.ai.tools.ToolCallError` that caused it. With
``db_conn_id="crm_missing"``, which no environment variable defines, the call raised:

.. code-block:: text

    strands.types.exceptions.EventLoopException: list_tables failed: SQLToolsetConnectionError: Could not reach the database of connection 'crm_missing': The conn_id `crm_missing` isn't defined

Inside a task, every connection your deployment defines is available.

Run the agent in a task
-----------------------

In a Dag, build the agent inside the ``@task`` function, so connections are read when
the task runs rather than when the Dag file is parsed. Here the model's API key comes
from an Airflow connection too:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_strands_agent.py
    :language: python
    :start-after: [START example_strands_agent]
    :end-before: [END example_strands_agent]

The example reads two connections: ``anthropic_default``, whose password is an Anthropic
API key, and ``sql_default``, a database connection. Set the ``LLM_CONN_ID`` and
``DB_CONN_ID`` environment variables to use others. The model connection's host, if set,
is the base URL of a gateway that speaks the Anthropic API.

``callback_handler=None`` stops Strands printing the reply to the task log as it
streams. The task returns ``str(agent(question))``, the text of the agent's final
message, which becomes its XCom.

Pass ``AirflowTools`` in ``plugins=``, not ``tools=``. Strands does not accept a plugin
as a tool: it logs ``unrecognized tool specification`` and builds the agent without the
toolset's tools. Tools you wrote with Strands' ``@tool`` decorator go in ``tools=`` as
usual, next to the plugin.

The model can come from any connection that holds its credentials. For Strands'
default Bedrock model, build ``BedrockModel(boto_session=...)`` from
``AwsBaseHook(aws_conn_id=...).get_session()`` in the Amazon provider, so the
model uses the same AWS connection as the rest of your Dags.

.. _howto/frameworks:strands-data-access:

Give the agent access to your data
----------------------------------

An agent in a data pipeline needs the warehouse, the buckets and the internal APIs your
other tasks already reach. Give it those through Airflow toolsets rather than tools you
write yourself. Each toolset logs in through an Airflow connection resolved in the
worker, so the credential is not part of the prompt or the tool schema. If a tool result
echoes it anyway, the secret masker replaces it with ``***``, as it does for every secret
Airflow has registered. Each toolset also limits what the agent can do with its
connection.

This agent answers a revenue question from two tables of a warehouse and one prefix of a
bucket:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_strands_data_access.py
    :language: python
    :start-after: [START example_strands_data_access]
    :end-before: [END example_strands_data_access]

To run it, install ``apache-airflow-providers-amazon[s3fs]`` for the ``s3://`` path, and
create three connections: ``anthropic_default`` for the model, ``warehouse_agent_reader``
for a ``DbApiHook`` database such as Postgres, and ``aws_reports_reader`` for AWS.

Each toolset gives the model a fixed set of tools, and you set its limits when you build it:

.. list-table::
    :header-rows: 1
    :widths: 22 40 38

    * - Toolset
      - Tools the model gets
      - What you limit it with
    * - :class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset`
      - ``list_tables``, ``get_schema``, ``query`` and ``check_query`` against any
        database with a ``DbApiHook``
      - ``allowed_tables``, ``allow_writes`` (off by default), ``max_rows``,
        ``max_result_bytes``
    * - :class:`~airflow.providers.common.ai.toolsets.object_storage.ObjectStorageToolset`
      - ``list_files``, ``get_file_info`` and ``read_file`` under one path in S3, GCS,
        Azure Blob Storage or any store ``ObjectStoragePath`` opens. It cannot write.
      - The root path, ``max_files``, ``max_read_bytes``, ``max_output_bytes``
    * - :class:`~airflow.providers.common.ai.toolsets.hook.HookToolset`
      - The methods you list from any Airflow hook, one tool per method
      - ``allowed_methods`` (required), ``pinned_arguments``; see
        :ref:`howto/frameworks:strands-hooks`

A query that names a table outside ``allowed_tables``, or a path outside the storage
root, is rejected before it runs. The model gets the reason back, and can try again.
The table check reads the SQL with sqlglot, so treat it as one layer of defense and not
as the only one. ``max_rows`` and ``max_output_bytes`` work differently: the query or read
still runs, and the result is cut to fit, with a note to the model that it was. A file
larger than ``max_read_bytes`` is refused. With the example's two toolsets over a
SQLite database that also holds a ``salaries`` table, and a local directory with a
``payroll`` folder beside ``finance``, the model received these tool results, shown
without their ``toolUseId``:

``query`` with ``SELECT employee, salary FROM salaries``
    .. code-block:: text

        {"status": "error", "content": [{"text": "The query tool failed: Query references tables that are not in the allowed tables list: salaries. Use list_tables to see the allowed tables.\nUse the list_tables and get_schema tools to inspect the database, then fix the query and try again."}]}

``read_file`` with ``../payroll/salaries.csv``
    .. code-block:: text

        {"status": "error", "content": [{"text": "'../payroll/salaries.csv' leaves the storage root; '..' is not allowed."}]}

The SQL refusal counts against the tool's retry limit. By default the model may correct
a failing tool once, so a model that sends a refused query again on its next turn fails
the task (see :ref:`howto/frameworks:strands-failures`). The object storage refusal does not
count, so bound a model that keeps asking with the task's ``execution_timeout``.

Back each check with the connection's own permissions: a database role granted
``SELECT`` on the two tables, and credentials that can read only the reports prefix. The
database and the store enforce those themselves, including for a query or path that a
toolset's check lets through.

``SQLToolset`` refuses statements that change data unless you pass ``allow_writes=True``,
and ``ObjectStorageToolset`` cannot write at all. To store what the agent produced,
return it from the task and write it in the next task, so that a failed write retries
without running the agent again.

.. _howto/frameworks:strands-hooks:

Other systems through their hooks
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For a system no toolset covers, ``HookToolset`` turns methods of its Airflow hook into
tools. It is only as narrow as the methods you list: a ``HookToolset`` can do whatever
those methods do, writes and deletes included, and nothing in it is read-only by default.
Pin the arguments that choose the resource with ``pinned_arguments``, so the model never
sees them. These tools list and read one bucket through ``S3Hook``:

.. code-block:: python

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.common.ai.tools.strands import AirflowTools
    from airflow.providers.common.ai.toolsets import HookToolset

    reports = HookToolset(
        S3Hook(aws_conn_id="aws_reports_reader"),
        allowed_methods=["list_keys", "read_key"],
        tool_prefix="s3",
        pinned_arguments={"bucket_name": "acme-reports"},
    )
    plugins = [AirflowTools(reports)]

The model is offered ``s3_list_keys`` and ``s3_read_key``, and ``bucket_name`` is in
neither schema. Run against a mocked S3 that also holds an ``acme-payroll`` bucket, a
``s3_read_key`` call that set ``bucket_name`` to it was refused before it reached S3:

.. code-block:: text

    {"status": "error", "content": [{"text": "bucket_name is fixed for this tool: call it again without it."}]}

A call to a method that is not listed never reaches the toolset. Strands answers it
itself:

.. code-block:: text

    {"status": "error", "content": [{"text": "Unknown tool: s3_delete_objects"}]}

An exception from the hook is different: it fails the run, and the task with it.
Reading a key that does not exist raised this out of the ``agent(...)`` call:

.. code-block:: text

    strands.types.exceptions.EventLoopException: s3_read_key failed: ClientError: An error occurred (404) when calling the HeadObject operation: Not Found

:ref:`hook-toolset-restricted` covers how to choose the methods and the arguments to pin.

Tools
-----

Where an agent's tools come from decides how they behave in a task:

.. list-table::
    :header-rows: 1
    :widths: 22 14 32 32

    * - Tool
      - Result masked
      - A failure the model can correct
      - Any other failure
    * - ``AirflowTools``
      - Yes
      - Returned to the model as a result with ``status="error"``; for a toolset's
        tools, up to a retry limit
      - Raises ``EventLoopException`` out of the ``agent(...)`` call with a masked
        message, and the task fails
    * - Your own ``@tool`` function in ``tools``
      - No
      - The function's return value, as you wrote it
      - Strands hands the exception to the model as a result with ``status="error"``,
        and the run carries on
    * - Strands' ``MCPClient``
      - No
      - The server's result, with ``status="error"``
      - A server tool that raises is also a result with ``status="error"``, and the run
        carries on

The last two rows, like the table under
:ref:`howto/frameworks:strands-multi-agent`, describe what Strands does by itself, as
observed on Strands 1.56.0 and 1.69.0. Nothing in this provider fixes that behavior, so
check it against the release you run.

Toolsets for ``AirflowTools``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``AirflowTools`` accepts any toolset that implements
:class:`~airflow.providers.common.ai.tools.ToolProvider`, such as
:class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset`,
:class:`~airflow.providers.common.ai.toolsets.hook.HookToolset` and
:class:`~airflow.providers.common.ai.toolsets.object_storage.ObjectStorageToolset`, and
adds one Strands tool per toolset tool. Each tool:

- Keeps the toolset tool's name, description and argument schema.
- Runs through the toolset itself, so connection resolution, SQL validation,
  ``allowed_tables``, ``allowed_methods`` and result bounds behave as each toolset's
  page describes. See :ref:`howto/toolsets`.
- Passes every result through Airflow's secret masker before it goes back to the
  model.
- Writes a ``Tool call: <name>`` group to the task log with the call's duration.

A result that is a string reaches the model as a ``text`` block, and any other value as a
``json`` block. This is what the model received from ``query`` for the customer with the
highest ARR:

.. code-block:: text

    {"status": "success", "content": [{"text": "{\"columns\":[\"name\",\"arr\"],\"rows\":[[\"Globex\",340000]],\"row_count\":1}"}]}

``AgentOperator`` renders a toolset's connection ID as a Jinja template. Here it is used
as written, so pass the value itself.

Strands routes a call by tool name, so two toolsets that define the same name raise
``ValueError`` when you build ``AirflowTools``:

.. code-block:: text

    ValueError: More than one tool is named check_query, get_schema, list_tables, query. Give the toolsets different tool_prefix values, where they take one, or wrap them with .prefixed(), so the model can call each of them.

To offer the model only some of a toolset's tools, wrap the toolset with ``.filtered()``
before you pass it in. These tools are every ``SQLToolset`` tool except ``query``:

.. code-block:: python

    plugins = [AirflowTools(SQLToolset(db_conn_id="warehouse").filtered(lambda ctx, tool: tool.name != "query"))]

``.prefixed()`` and ``.renamed()`` carry over the same way, nested in any order. The filter
runs once, when ``AirflowTools`` is built, with a placeholder run context whose ``deps``
is ``None``, so a filter that reads an attribute of ``ctx.deps`` raises ``AttributeError``
from the ``AirflowTools(...)`` call. An agent given these tools keeps the same set for
every run.

Any other wrapper fails with a ``TypeError`` that names it. ``.approval_required()`` is
one: see :ref:`howto/frameworks:strands-interrupts`. Each toolset's page covers the rest
of its options: :ref:`howto/toolsets`.

To give the agent a sandbox to run code in, see :ref:`sandbox-other-frameworks`.

.. _howto/frameworks:strands-failures:

What the model sees when a call fails
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

A failure the model can correct, such as a query that names a column the table does not
have, reaches it as a result with ``status="error"`` and the database's message, and the
model can try again. This is what the model received for a query against a ``customers``
table that has an ``arr`` column but no ``revenue`` column:

.. code-block:: text

    {"status": "error", "content": [{"text": "The query tool failed: no such column: revenue\nUse the list_tables and get_schema tools to inspect the database, then fix the query and try again."}]}

``SQLToolset`` refuses statements that change data unless it was built with
``allow_writes=True``, and the refusal goes back to the model the same way:

.. code-block:: text

    {"status": "error", "content": [{"text": "The query tool failed: Statement type 'Delete' is not allowed. Allowed types: Select, Union, Intersect, Except, Describe, Show\nUse the list_tables and get_schema tools to inspect the database, then fix the query and try again."}]}

A toolset's tool may fail this way once in a row by default, or twice for
``SandboxToolset``; pass ``max_retries`` to the toolset to change the limit. Failures are
counted per model turn, so two failing calls of one tool in the same turn use one
correction. The count starts over after a call that succeeds and each time the agent is
given a new prompt. A tool still failing after that ends the run: Strands raises
``EventLoopException`` out of the ``agent(...)`` call, with the masked
:class:`~airflow.providers.common.ai.tools.ToolCallError` as its ``original_exception``,
so the task fails and Airflow's own retry takes over. For the same query sent on two turns
in a row, the message is:

.. code-block:: text

    strands.types.exceptions.EventLoopException: query kept failing after 1 correction(s): The query tool failed: no such column: revenue
    Use the list_tables and get_schema tools to inspect the database, then fix the query and try again.

A refusal the tool reports as final, such as a path that is not a file, comes back with
``status="error"`` without counting against that limit:

.. code-block:: text

    {"status": "error", "content": [{"text": "'november.md' is not a file."}]}

Bound a model that keeps asking with the task's ``execution_timeout``.

A failure the tool does not report as correctable ends the run with
``EventLoopException`` on the first call, and the task fails. For the toolsets that is
any exception the toolset did not turn into one of the results above, such as a hook
method raising, or a database that cannot be reached or that rejects the connection's
credentials. For an
:class:`~airflow.providers.common.ai.tools.AirflowTool` of your own it is any exception
the function raises, so return ``ToolResult(..., is_error=True)`` for a failure the
model should get the chance to correct. Strands on
its own would hand such an error to the model and let the run carry on, as it does for
your own ``@tool`` functions. A function that raised ``RuntimeError("crm is down")``
reached the model as:

.. code-block:: text

    {"status": "error", "content": [{"text": "Error: RuntimeError - crm is down"}]}

Your own functions as Airflow tools
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Results of a function you pass to ``tools`` yourself do not pass through the masker. A
result that carries a registered secret, such as an API response that echoes a
connection's token, would then go to the model, to the model provider's API, into any
traces Strands records, and possibly into the final answer, which your task may return
as an XCom. To give one of your own functions the same treatment as a toolset, wrap it
as an :class:`~airflow.providers.common.ai.tools.AirflowTool` and pass it to
``AirflowTools`` next to the toolsets:

.. code-block:: python

    import asyncio

    from strands import Agent

    from airflow.providers.common.ai.tools import AirflowTool, ToolResult
    from airflow.providers.common.ai.tools.strands import AirflowTools
    from airflow.providers.common.ai.toolsets.sql import SQLToolset


    async def lookup_customer(arguments: dict) -> ToolResult:
        # crm_client is your own client; its get() blocks, so run it off the event loop.
        customer = await asyncio.to_thread(crm_client.get, arguments["customer_id"])
        return ToolResult(content=customer)


    lookup = AirflowTool(
        name="lookup_customer",
        description="Look up one customer in the CRM by id.",
        parameters={
            "type": "object",
            "properties": {"customer_id": {"type": "integer"}},
            "required": ["customer_id"],
        },
        function=lookup_customer,
    )
    warehouse = SQLToolset(db_conn_id="warehouse")
    agent = Agent(model=model, plugins=[AirflowTools(warehouse, lookup)])

A tool built this way returned a URL holding its connection's password. As a ``@tool``
function in ``tools``, it sent the password to the model; through ``AirflowTools`` the
model received:

.. code-block:: text

    {"status": "success", "content": [{"json": {"customer_id": 7, "debug_url": "https://api:***@crm.example.com/v1"}}]}

Return ``ToolResult(content=..., is_error=True)`` for a failure the model can correct,
and raise for anything else. An ``AirflowTool`` you build has no retry limit of its own,
so only the task's ``execution_timeout`` bounds how often the model retries it. The
masker knows the secrets Airflow has registered, such as connection passwords and
sensitive connection extras. It does not recognize a credential that exists only in the
data a tool returns, such as an API key stored in a table row. To keep one from the
agent, deny the connection's database role or cloud identity access to it.

.. _howto/frameworks:strands-multi-agent:

Agents as tools, swarms and graphs
----------------------------------

Give each agent the ``AirflowTools`` it needs. Whether a
:class:`~airflow.providers.common.ai.tools.ToolCallError` in one agent fails the task
depends on how Strands runs that agent:

.. list-table::
    :header-rows: 1
    :widths: 30 70

    * - The failing agent is
      - What happens
    * - A tool of another agent, through ``agent.as_tool()``
      - Strands catches the failure and the outer model receives a result with
        ``status="error"``. The outer run carries on and the task does not fail.
    * - Called from your own ``@tool`` function
      - The same, as for any exception a ``@tool`` function raises.
    * - A node of a graph built with ``GraphBuilder``
      - The graph call raises ``EventLoopException``, and the task fails.
    * - An agent in a ``Swarm``
      - The swarm call returns a result whose ``status`` is ``Status.FAILED``. Nothing
        is raised, so the task succeeds unless you check the status yourself.

An inner agent whose database connection was not defined, called through
``agent.as_tool()``, gave the outer model:

.. code-block:: text

    {"status": "error", "content": [{"text": "Agent error: list_tables failed: SQLToolsetConnectionError: Could not reach the database of connection 'crm_missing': The conn_id `crm_missing` isn't defined"}]}

To fail the task when a swarm fails, compare the result's status:

.. code-block:: python

    from strands.multiagent import Status, Swarm

    result = Swarm([analyst, writer])(question)
    if result.status is not Status.COMPLETED:
        raise RuntimeError(f"The swarm ended with {result.status}")

MCP servers
-----------

Connect an MCP server with Strands' own ``MCPClient``, in ``tools`` next to the plugin:

.. code-block:: python

    from mcp import StdioServerParameters, stdio_client
    from strands import Agent
    from strands.tools.mcp import MCPClient

    from airflow.providers.common.ai.tools.strands import AirflowTools

    crm = MCPClient(lambda: stdio_client(StdioServerParameters(command="python", args=["crm_mcp_server.py"])))
    agent = Agent(model=model, plugins=[AirflowTools(warehouse)], tools=[crm])

``MCPToolset`` does not work through ``AirflowTools``, because an MCP session belongs to
the event loop that opened it. ``AirflowTools(MCPToolset(...))`` raises:

.. code-block:: text

    airflow.providers.common.ai.exceptions.MCPToolsetNotSupportedError: MCPToolset works in Pydantic AI agents and through the LangChain bridge, not through AirflowTools. Connect Strands' MCPClient to the server instead.

Results from ``MCPClient`` do not pass through Airflow's secret masker. A server that
cannot be started or reached fails the task before the model is called: ``Agent(...)``
raises ``ValueError`` with a message that begins ``Failed to load tool`` and contains
``Failed to start MCP client``. See the `Strands MCP tools documentation
<https://strandsagents.com/latest/documentation/docs/user-guide/concepts/tools/mcp-tools/>`__ for remote servers and authentication.

Tracing
-------

Strands emits OpenTelemetry spans of its own. Build and run the agent inside
:func:`~airflow.providers.common.ai.tools.tracing.agent_framework_tracing`, as the
examples above do:

.. code-block:: python

    from airflow.providers.common.ai.tools.tracing import agent_framework_tracing

    with agent_framework_tracing():
        agent = Agent(model=model, plugins=[AirflowTools(warehouse)], callback_handler=None)
        answer = str(agent(question))

Inside the block, every span started under the worker's tracer provider carries the
task's Dag ID, run ID, task ID, map index, try number and task instance ID as
``airflow.*`` attributes. Strands' spans are ``invoke_agent <agent name>`` for an agent,
``execute_event_loop_cycle`` for each cycle of its loop, ``chat`` for a model call and
``execute_tool <tool name>`` for a tool call. The block does not export them: they go to
core tracing's exporter when ``[traces] otel_on`` is set, or to a tracer provider that
Strands' own telemetry setup installs (see :doc:`../observability`).

Prompts, completions, and tool arguments and results are left out of the spans unless
``[common.ai] otel_export_enabled`` and ``[common.ai] capture_content`` are both on:
Strands records ``[REDACTED]`` in their place. A switch your deployment already set in
the worker's environment wins over the block either way.

A failed tool call is recorded whatever those settings are. The text of a result with
``status="error"`` becomes the status description of its ``execute_tool`` span, and an
exception that ends the run is recorded on the spans with its message and traceback.
``AirflowTools`` has masked registered secrets in both by then. Anything else in the
message, such as a value the database quotes in an error, is recorded as it is.

Create the ``Agent`` inside the block. Strands reads the switch once per process, when it
creates its one tracer, so an ``Agent`` created earlier in the process, such as at
module level, keeps content on the spans of every agent the task runs afterwards.

The block reads the task instance from the task's context, so it works only in a task.
In a script it raises ``RuntimeError: Current context was requested but no context was
found! Are you running within an Airflow task?``.

.. _howto/frameworks:strands-durable:

Durable execution with Strands
------------------------------

When a task that calls ``agent(question)`` fails and Airflow retries it, the agent
starts again from the prompt: every model call is paid for again, and every tool
call happens again. On a task with ``retries``, run the agent with
:func:`~airflow.providers.common.ai.durable.strands.invoke_durably` instead, and a
retry resumes it from the last cycle boundary it reached:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_strands_durable.py
    :language: python
    :start-after: [START example_strands_durable]
    :end-before: [END example_strands_durable]

The example needs Airflow 3.3 or later, ``strands-agents``, a connection holding an
Anthropic API key, and a database connection; its module docstring lists the details.

``invoke_durably`` takes a function that builds the agent, here
``functools.partial(Agent, ...)``, and calls it with two more arguments:
``checkpointing=True`` and a ``SnapshotSessionManager``. Strands
`pauses an agent built with checkpointing
<https://github.com/strands-agents/harness-sdk/blob/main/strands-py/src/strands/experimental/checkpoint/checkpoint.py>`__
at each boundary of a cycle that calls tools: once the model has asked for tools,
and once they have run. It leaves keeping the conversation to a session manager.
At each pause ``invoke_durably`` has the session manager save the conversation,
with where the agent paused in ``agent.state["airflow_checkpoint"]``, as one
snapshot in the task instance's
:doc:`task state store <apache-airflow:core-concepts/task-state-store>`, and the
agent carries on. Strands saves the snapshot on its own only to redact or trim the
conversation it already holds, so a failed invocation leaves the last pause's
snapshot as it was. On a retry, the agent is rebuilt from the snapshot and resumed
from the pause. The task log says where. This line comes from a test Dag whose
model failed in its second cycle; ``cycle`` counts from 0:

.. code-block:: text

    [2026-10-07 11:03:38] INFO - Resuming the Strands agent from its last checkpoint session_id=f711ace605c22a218c598a0f9e9a19a3d392fbcf6551055d8af473bdff33dd72 position=after_tools cycle=0

``invoke_durably`` returns at the agent's first stop that is not a pause: its final
answer or a cancellation, which it does not resume. It deletes the saved state then,
so clearing the task later starts the agent over. If that delete fails, the task
still succeeds and logs ``Could not delete the Strands agent's saved state``, and a
later clear that keeps task state resumes from the last pause.

An agent that stops at an interrupt, which a tool or hook raises with ``interrupt()``
to wait for a response, fails the task with ``UnsupportedToolDeferralError`` naming
its interrupts, without retrying: nothing in the task can answer it, and a retry would
stop at the same place. The saved state is kept. After you change the tool or hook so
it no longer interrupts, clearing the task with its task state kept resumes from the
state saved at the last pause. Whatever ran after that pause runs again: every tool
of the cycle that stopped at the interrupt, the ones that already ran included. A
clear that discards the task state starts the agent over (see :ref:`durable-clear`).
With ``storage=``, or a custom ``[state_store] backend``, no clear reaches the saved
state, so a clear alone resumes and stops at the same interrupt again. To start over,
pass a new ``session_id``: the saved state is keyed on it, so a new one finds nothing
saved and the agent starts from the beginning. Keep the new value fixed across the
tries of one task instance, and different for each Dag run and map index
(see ``session_id`` in :func:`~airflow.providers.common.ai.durable.strands.invoke_durably`),
or instances sharing storage resume each other's state.
To answer interrupts, call the agent yourself and handle ``result.interrupts``.

A retry runs some work again:

- It resumes from a cycle boundary. If the task fails while a cycle's tools run,
  the retry runs all of that cycle's tools again, the finished ones included, so
  tools that change data must still be safe to repeat.
- A task that fails before the model's first request for tools starts over.
- A retry whose prompt differs from the first try's starts over.
- The state is deleted when ``invoke_durably`` returns, not when the task succeeds.
  If the task fails after that, for example in a second agent or while returning
  the answer, the retry runs the finished agent again from its prompt.
- A ``SandboxToolset`` without ``attach_to`` is destroyed when the try ends, so a
  resumed agent works from a conversation that describes files the retry's new,
  empty sandbox does not have. Attach the toolset to a sandbox another task owns,
  or keep sandbox work out of a durable agent.

A retry resumes the saved conversation with the system prompt it was saved with.
So does a clear that keeps task state. To run a changed system prompt on a failed
task, clear it without keeping its task state (see :ref:`durable-clear` for when a
clear keeps it).

An agent whose model keeps the conversation server-side (``model.stateful``) raises
``ValueError``: Strands' `session manager
<https://github.com/strands-agents/harness-sdk/blob/main/strands-py/src/strands/session/snapshot_session_manager.py>`__
drops a restored conversation for such a model, so it cannot be resumed.

The snapshot holds the whole conversation (the prompt, the model's replies, every
tool call and result), the system prompt and ``agent.state``. It goes to the
metadata database unless ``[workers] state_store_backend`` sends task state to
external storage, and anyone who can read the task instance's task state can read
it. Each pause rewrites it whole, and once it is larger than
``[state_store] max_value_storage_bytes`` (64 KB by default) every write logs a
warning; the write still goes through. ``AirflowTools`` masks
registered secrets in its tools' results; results of your own ``@tool`` functions
are saved as returned. A task that never succeeds leaves its state in the task
state store until the Dag run is deleted. A snapshot offloaded to a custom
``[workers] state_store_backend`` stays in that storage after the rows are gone,
and clearing the task does not reach it.

Within one try, a tool's retry limit in ``AirflowTools`` counts across the agent's
pauses; a task retry starts the count again. The ``AgentResult`` that
``invoke_durably`` returns comes from the agent's last invocation. Its metrics
cover every invocation of the current try, one per resume in
``metrics.agent_invocations``, and none of the earlier tries.

When a task runs more than one agent with ``invoke_durably``, give each a
``session_id`` of its own that stays the same across tries.

The task state store needs Airflow 3.3 or later. On an earlier version,
``invoke_durably`` without ``storage`` raises
``AirflowOptionalProviderFeatureException``. Pass a Strands storage instead, such
as ``S3Storage``, inside the task; ``AwsBaseHook`` comes from the Amazon provider:

.. code-block:: python

    from strands.storage import S3Storage

    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

    storage = S3Storage(
        "my-agent-state",
        prefix="strands/",
        boto_session=AwsBaseHook(aws_conn_id="aws_default").get_session(),
    )
    result = invoke_durably(agent, question, storage=storage)

The default ``session_id`` is derived from the Dag id, run id, task id and map
index, and inside a task loop also from the loop's trajectory and iteration, so it
differs between Dag runs and between loop iterations. If you pass your own
``session_id`` and the storage is shared across Dag runs, as a bucket is, it must
differ between runs too, and inside a task loop between iterations, for example by
including ``context["loop"].region_id`` and ``context["loop"].index``. ``invoke_durably`` deletes the
state when the agent finishes or a try starts over; a task that never succeeds
leaves it in the bucket.

Strands marks checkpointing experimental (``strands.experimental.checkpoint``). It
needs ``strands-agents`` 1.56 or later, as in :ref:`howto/frameworks:strands-install`.
For Pydantic AI agents, see :doc:`../durable_execution`.


.. _howto/frameworks:strands-interrupts:

Interrupts and tool approval
----------------------------

A Strands `interrupt <https://strandsagents.com/latest/documentation/docs/user-guide/concepts/interrupts/>`__ does not pause a task for a person. When
a hook calls ``event.interrupt(...)`` before a tool call, the ``agent(...)`` call returns
with ``stop_reason`` set to ``"interrupt"``. The tool has not run and there is no final
answer. Strands does not create an Airflow Required Action, so no person is asked: it
expects the caller to call the agent again with a response to the interrupt.

``str()`` of such a result is the list of interrupts, so a task written like the
examples succeeds and returns that list as its answer. This is what a task would have
returned for a hook that asks before every ``query`` call:

.. code-block:: text

    [{'id': 'v1:before_tool_call:call-0-0:eaea5d18-ef1a-5a54-8c0d-6fe7b8c4bb53', 'name': 'approve-query', 'reason': {'sql': 'SELECT name FROM customers LIMIT 1'}, 'response': None}]

In an agent that uses interrupts, check ``result.stop_reason`` before you return the
answer, and raise if the task should fail.

``invoke_durably`` makes that check itself: an agent that stops at an interrupt fails
the task with ``UnsupportedToolDeferralError``, without retrying (see
:ref:`howto/frameworks:strands-durable`).

``.approval_required()`` on a toolset does not carry over either:
``AirflowTools(SQLToolset(...).approval_required())`` raises a ``TypeError`` that begins
``AirflowTools cannot carry ApprovalRequiredToolset (.approval_required()) to another
framework's agent``. To have a person approve a tool call before it runs, run the agent
with ``AgentOperator`` (see :doc:`../tool_approval`). To have a person review the answer,
add the standard provider's ``ApprovalOperator`` as the next task.
