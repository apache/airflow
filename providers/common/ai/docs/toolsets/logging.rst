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

Tool call logging
=================

.. note::

    Experimental: the constructor and the behaviour of
    :class:`~airflow.providers.common.ai.toolsets.logging.ToolLoggingCapability` can change
    or be removed in a minor release of this provider. See :ref:`howto/stability`.

:class:`~airflow.providers.common.ai.toolsets.logging.ToolLoggingCapability` wraps the
assembled function toolset so that each tool invocation is logged in real time.
Logging covers tools supplied through ``toolsets=``,
``agent_params={"tools": [...]}``, and capabilities such as factory-backed
toolsets, nested capabilities, and MCP toolsets. Output tools such as
``final_result`` and provider-native tools, including native MCP, are not
covered by Airflow's real-time tool-call logging. Tools added by another
capability through its own wrapper toolset, such as ToolSearch's
``search_tools`` and CodeMode's ``run_code``, are also not covered. A tool hidden with
``.defer_loading()`` is logged once the model finds it, and its result is masked like
any other (see :doc:`progressive_disclosure`).

``AgentOperator`` adds ``ToolLoggingCapability`` automatically when
``enable_tool_logging=True``. If ``capabilities=`` already contains one,
including inside a combined or wrapper capability, the operator does not add
another, so the logger on the supplied instance is used.

For an agent you build yourself, pass the capability to any pydantic-ai ``Agent``:

.. code-block:: python

    from pydantic_ai import Agent

    from airflow.providers.common.ai.toolsets.logging import ToolLoggingCapability
    from airflow.providers.common.ai.toolsets.sql import SQLToolset

    agent = Agent(
        "openai:gpt-6.1-sol",
        toolsets=[SQLToolset(db_conn_id="my_db")],
        capabilities=[ToolLoggingCapability()],
    )

What a tool call logs
---------------------

Each call is a collapsible ``::group::`` block in the task log. It holds the call's
arguments, anything the tool itself logs while it runs, and a line with how the call
ended, how long it took and how large its result is. This is an agent with a function
tool and a :class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset`:

.. code-block:: text

    ::group::Tool call: run_command
    Tool args: {"command": "curl -sS -H 'Authorization: Bearer ***' http://localhost:1/health"}
    Tool run_command returned in 0.01s (103 characters)
    ::endgroup::
    ::group::Tool call: read_file
    Tool args: {"path": "/opt/airflow/providers/common/ai/docs/toolsets/logging.md"}
    Tool read_file requested ModelRetry after 0.00s: Could not read /opt/airflow/providers/common/ai/docs/toolsets/logging.md: [Errno 2] No such file or directory: '/opt/airflow/providers/common/ai/docs/toolsets/logging.md'. List the directory first.
    ::endgroup::
    ::group::Tool call: query
    Tool args: {"sql": "SELECT region, COUNT(*) AS orders, SUM(amount) AS revenue FROM orders GROUP BY region"}
    Running statement: SELECT region, COUNT(*) AS orders, SUM(amount) AS revenue FROM orders GROUP BY region, parameters: None
    Tool query returned in 0.23s (115 characters)
    ::endgroup::

The ``Running statement`` line comes from the database hook, not from this capability.

Arguments are logged at INFO. The result is not: by default a call logs the size of its
result and nothing of its content. Airflow's secret masker runs on everything this
capability logs, which is why the bearer token above shows as ``***``. It hides the
secrets Airflow has registered, such as connection passwords, and any value under a key
whose name marks it as a credential, such as ``api_key``, ``password`` or
``authorization``, and nothing else. The rows of a query or
the content of a file are not secrets to it and would reach the task log as they are.
An argument can hold such data too, for example the literal values in an ``INSERT`` or the
content a tool is asked to write. Arguments are logged anyway because they are what says
what the agent did; set ``log_args=False`` when that is not acceptable for a task.

An error a tool raises for the model, such as the ``ModelRetry`` above, is logged with
its message. A tool that reports a failure in an ordinary return value, as a shell tool
does when a command exits with a non-zero status, logs only the size of that value.

To log results as well, pass your own capability with ``log_results=True``:

.. code-block:: python

    AgentOperator(
        task_id="summarise_orders",
        llm_conn_id="pydanticai_default",
        prompt="Summarise orders by region.",
        toolsets=[SQLToolset(db_conn_id="my_db")],
        capabilities=[ToolLoggingCapability(log_results=True)],
    )

The same two calls then log:

.. code-block:: text

    ::group::Tool call: run_command
    Tool args: {"command": "curl -sS -H 'Authorization: Bearer ***' http://localhost:1/health"}
    Tool result: curl: (7) Failed to connect to localhost port 1 after 0 ms: Could not connect to server

    [exit code: 7]
    Tool run_command returned in 0.02s (103 characters)
    ::endgroup::
    ::group::Tool call: query
    Tool args: {"sql": "SELECT region, COUNT(*) AS orders, SUM(amount) AS revenue FROM orders GROUP BY region"}
    Running statement: SELECT region, COUNT(*) AS orders, SUM(amount) AS revenue FROM orders GROUP BY region, parameters: None
    Tool result: {"columns":["region","orders","revenue"],"rows":[["amer",1,45.25],["apac",1,310.0],["emea",2,200.5]],"row_count":3}
    Tool query returned in 0.23s (115 characters)
    ::endgroup::

``ToolLoggingCapability`` takes these options:

``log_args`` (default ``True``)
    Log each call's arguments at INFO. With ``False`` they are logged at DEBUG.

``log_results`` (default ``False``)
    Log each call's result at INFO. With ``False`` the result is logged at DEBUG.

``max_chars`` (default ``4000``)
    The most characters of one call's arguments, result or error message to log. Longer
    arguments and results keep their start and end, with the number of characters left
    out in between. An error message keeps its end.

``logger``
    Send the lines to a logger other than the module's own.

The DEBUG lines reach the task log when the task's logger is at DEBUG, which is set for
the whole deployment through ``[logging] logging_level`` or, for one logger,
``[logging] namespace_levels``.

Control-flow signals that let the model retry, report a failed tool result, defer or
skip a call, or wait for approval are logged at INFO and re-raised. Other exceptions,
including ``SkipToolValidation`` raised by a tool body, are logged at ERROR with a
traceback and re-raised.

Under durable execution, a call that a retry replays from the journal is logged again,
with its arguments and the size of the recorded result.

Tools handed to another framework's agent as
:class:`~airflow.providers.common.ai.tools.AirflowTool` objects log the same lines with
the default options, and have no options of their own. A result the tool marks as an error
is logged with its end kept. To hide the arguments there, set the
``airflow.providers.common.ai.tools`` logger to ``WARNING`` in ``[logging] namespace_levels``,
which hides the other lines of each call as well.
