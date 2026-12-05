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

.. _howto/operator:agent:

Agents with tools: ``AgentOperator`` and ``@task.agent``
========================================================

Use :class:`~airflow.providers.common.ai.operators.agent.AgentOperator` or
the ``@task.agent`` decorator to run an LLM agent with **tools**: the agent
reasons about the prompt, calls tools (database queries, API calls, etc.) in
a multi-turn loop, and returns a final answer.

This is different from
:class:`~airflow.providers.common.ai.operators.llm.LLMOperator`, which sends
a single prompt and returns the output. ``AgentOperator`` manages a stateful
tool-call loop where the LLM decides which tools to call and when to stop.

.. seealso::
    :ref:`Connection configuration <howto/connection:pydanticai>`

SQL agent
---------

The most common pattern: give an agent access to a database so it can answer
questions by writing and executing SQL.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_operator_agent_sql]
    :end-before: [END howto_operator_agent_sql]

The ``SQLToolset`` provides four tools to the agent:

.. list-table::
   :header-rows: 1
   :widths: 20 50

   * - Tool
     - Description
   * - ``list_tables``
     - Lists available table names (filtered by ``allowed_tables`` if set)
   * - ``get_schema``
     - Returns column names and types for a table
   * - ``query``
     - Executes a SQL query and returns rows as JSON
   * - ``check_query``
     - Validates SQL syntax without executing it

Hook-based tools
----------------

Wrap any Airflow Hook's methods as agent tools using ``HookToolset``. Only
methods you explicitly list are exposed; there is no auto-discovery.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_operator_agent_hook]
    :end-before: [END howto_operator_agent_hook]

TaskFlow decorator
------------------

The ``@task.agent`` decorator wraps ``AgentOperator``. The function returns
the prompt string; all other parameters are passed to the operator.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_decorator_agent]
    :end-before: [END howto_decorator_agent]

Shaping the result and handling a failed run
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The decorated function only builds the prompt, so two optional callables cover what happens
after the run:

- ``output_processor(output, ...)`` is called with the agent's output, as the task would return
  it, and what it returns is the task's result. Use it when the task must return more than what
  the model said, such as which of its inputs the answer is for: mapped results can then be
  joined by key instead of by position.
- ``error_handler(error, ...)`` is called with the exception of a failed agent run and returns
  the output to use instead, so the task succeeds with it; that output then goes through
  ``output_processor``. Use it when a failed run still has a result the Dag can go on with,
  such as no answer for a ticket the model refuses.

``error_handler`` does not decide whether a failure is retried, failed at once or waited out:
that is the task's ``retry_policy``. The handler runs first. An exception it raises again
reaches the retry policy unchanged; one it returns from never does. pydantic-ai raises its
failures by kind, so a rule on the type is enough to fail a request that sending again would
not fix (Airflow 3.3+):

.. code-block:: python

    from pydantic_ai.exceptions import ContentFilterError, ModelRequestRejectedError

    from airflow.sdk import ExceptionRetryPolicy, RetryAction, RetryRule

    retry_policy = ExceptionRetryPolicy(
        rules=[RetryRule(exception=[ContentFilterError, ModelRequestRejectedError], action=RetryAction.FAIL)]
    )

After their first parameter, both name the arguments of the decorated function they need
(``ticket``, ``ti``, ...), as the function itself does. They also run when a task that paused
for tool approval or for a review resumes. An error of the decorated function itself is not
handed to ``error_handler``. What ``output_processor`` returns is pushed to XCom as it is, so
return values XCom can carry. A failure ``error_handler`` handles ends the task, so under
durable execution the journal of the failed run is deleted, as after a run that succeeded.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_decorator_agent_callbacks]
    :end-before: [END howto_decorator_agent_callbacks]

.. _howto/operator:agent-multimodal:

Multimodal prompts
^^^^^^^^^^^^^^^^^^

The decorated callable may also return a ``Sequence[UserContent]`` -- for
example, a list mixing strings with ``ImageUrl``, ``BinaryContent``, or other
pydantic-ai user-content types -- to send vision, audio, or document inputs
to the model. This mirrors the input types accepted by pydantic-ai's
``Agent.run_sync``.

.. code-block:: python

    from pydantic_ai.messages import ImageUrl


    @task.agent(llm_conn_id="pydanticai_default", system_prompt="You are an image analyst.")
    def analyze_review(image_url: str):
        return ["Describe what you see:", ImageUrl(url=image_url)]

With ``enable_hitl_review=True``, the review session stores the prompt's text
and a placeholder such as ``[image/png, 2048 bytes]`` for each non-text part.

Structured output
-----------------

Set ``output_type`` to a Pydantic ``BaseModel`` subclass to get structured data
back. The model instance is pushed to XCom unchanged so downstream tasks can
type-hint the class directly (``def downstream(result: MyModel)``) and use
attribute access (``result.field``). Inside a list of types (``[MyModel, int]``) the
model is pushed as a ``dict`` instead.

:doc:`../structured_output` explains the XCom deserialization rules, the cross-Dag gap and
``serialize_output``.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_decorator_agent_structured_output_class]
    :end-before: [END howto_decorator_agent_structured_output_class]

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_decorator_agent_structured]
    :end-before: [END howto_decorator_agent_structured]

Chaining with downstream tasks
------------------------------

The agent's output is pushed to XCom like any other operator, so downstream
tasks can consume it.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_agent_chain]
    :end-before: [END howto_agent_chain]

.. _howto/operator:agent-dynamic-system-prompt:

Dynamic system prompt
---------------------

``system_prompt`` is a templated field, so instead of a static string it
can be a Jinja expression that reads a value an earlier task already
computed -- for example, tailoring the agent's instructions to a
classification produced upstream.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_agent_dynamic_system_prompt]
    :end-before: [END howto_agent_dynamic_system_prompt]

Open the **Rendered Template** tab on the task instance to see the
substituted ``system_prompt`` after Jinja fills in ``classify``'s XCom
values.

.. _howto/operator:agent-reuse:

Reuse one agent across tasks
----------------------------

When several tasks, or several Dags, run the same agent, define it once and
import it. ``AgentOperator`` and ``@task.agent`` take the whole agent definition
as keyword arguments, so a dict in a module next to your Dags is enough. A task
that needs something different overrides single keys.

.. code-block:: python

    # dags/shared_agents/__init__.py
    from airflow.providers.common.ai.toolsets.sql import SQLToolset

    ORDERS_ANALYST = {
        "llm_conn_id": "pydanticai_default",
        "system_prompt": "You are the orders analyst. Answer only from the orders database.",
        "toolsets": [SQLToolset(db_conn_id="orders_db", allowed_tables=["orders"])],
        "agent_params": {"name": "orders_analyst"},
    }

.. code-block:: python

    # dags/orders.py
    from shared_agents import ORDERS_ANALYST

    from airflow.sdk import dag, task


    @dag(schedule=None)
    def orders():
        @task.agent(**ORDERS_ANALYST)
        def weekly_summary() -> str:
            return "Summarize this week's orders."

        @task.agent(**{**ORDERS_ANALYST, "system_prompt": "Answer in one sentence."})
        def one_liner() -> str:
            return "How many orders are there?"

        weekly_summary()
        one_liner()


    orders()

When span export is on (see :doc:`../observability`), the ``name`` in
``agent_params`` becomes the ``gen_ai.agent.name`` attribute on each agent run's
span, so traces from every task that uses the definition group under one agent.

To keep the definition out of Python, for example to share it with a program that
does not run on Airflow, write a pydantic-ai
`agent spec <https://pydantic.dev/docs/ai/core-concepts/agent-spec/>`__ file and pass its path through
``agent_params``. A model set on the connection wins over a ``model`` in the
file, and ``system_prompt`` is added to the file's ``instructions``:

.. code-block:: yaml

    # dags/shared_agents/orders_analyst.yaml
    name: orders_analyst
    instructions: >
      You are the orders analyst. Answer only from the orders database.
    retries: 2

.. code-block:: python

    from pathlib import Path

    AgentOperator(
        task_id="orders_question",
        llm_conn_id="pydanticai_default",
        prompt="How many orders are there?",
        agent_params={"spec_file": Path(__file__).parent / "shared_agents" / "orders_analyst.yaml"},
    )

Build the path from ``__file__``: a relative path resolves against the worker's
working directory, not the Dag file.

With durable execution (on by default for a task that can retry on Airflow 3.3 and later;
see :doc:`../durable_execution`), the toolsets that spec-file capabilities contribute are
replayed like any other, and need an id the same way. The
operator cannot see inside a spec file when the Dag is parsed, so pydantic-ai checks them
only when the agent is built. Where it refuses one, ``durable=True`` fails the task. Under
the default, the task runs without durable execution and the log gives pydantic-ai's
reason, unless the journal already holds a run, such as one an earlier attempt started:
then the task fails too, since running the agent live would repeat that run's steps. A HITL
review's regeneration is the exception, as it continues from the conversation (see
:ref:`durable-not-journaled`).

Agent features
--------------

Five features have pages of their own:

- :doc:`../message_history`: pass ``message_history`` to carry a conversation across runs.
- :doc:`../durable_execution`: replay completed model and tool steps on retry instead of
  paying for them again.
- :doc:`../capabilities`: pass pydantic-ai capabilities and ``pydantic-ai-shields`` guardrails
  with ``capabilities=``.
- :doc:`../code_mode`: pass the ``CodeMode`` capability to collapse the agent's tools into a
  single ``run_code`` tool the model drives by writing Python.
- :doc:`../tool_approval`: mark tools that need a person's approval, and the task pauses before
  a marked call runs.

.. _agent-durable-execution:

Durable execution
^^^^^^^^^^^^^^^^^

Moved to :doc:`../durable_execution`.

.. _agent-prompt-caching:

Prompt caching
^^^^^^^^^^^^^^

Every request an agent makes re-sends its tool definitions, its system prompt and the
conversation so far. An agent that calls three tools makes four requests, and a mapped
``@task.agent`` makes that many per map index, all starting with the same system prompt.
``cache_prompt`` (on by default) asks the provider to keep that repeated prefix, so later
requests read it back instead of paying the full input price for it again.

What it turns on depends on the model the connection resolves to:

.. list-table::
   :header-rows: 1

   * - Provider
     - What ``cache_prompt=True`` does
   * - Anthropic (``anthropic:``)
     - Marks the end of the tool definitions, the end of the system prompt and the latest
       message as points to cache up to.
   * - Bedrock (``bedrock:``) and OpenRouter (``openrouter:``)
     - The same three marks, for models pydantic-ai knows support caching. Nothing for the
       rest.
   * - OpenAI, Azure OpenAI, Gemini
     - Nothing. These cache long prompts on their own.

Because each model reads only its own provider's settings, the same flag covers a
:doc:`fallback chain <../provider_fallback>` that spans providers.

On Anthropic, a 5-minute cache write costs 1.25x the normal input price and a read costs
0.1x (less on some newer models), so a prefix read back even once costs less than sending it
twice. A prompt shorter than the model's minimum length for caching (512 to 4,096 tokens,
depending on the model) is not cached and costs nothing extra. See Anthropic's
`prompt caching guide <https://platform.claude.com/docs/en/build-with-claude/prompt-caching>`__
for the per-model minimums and prices.

Caching costs more than it saves in three cases:

- **A single long request.** An agent with no tools that sends a long prompt once and is not
  run again within five minutes pays the write and never reads it back.
- **A large final tool result.** The latest message is written to the cache on every request,
  including the last one, which nothing reads. When the last tool returns much more than the
  system prompt and tool definitions add up to, as a query returning thousands of rows can,
  that final write costs more than the earlier reads saved.
- **Map indexes that start together.** A cache entry exists only once the response that wrote
  it has started, so map indexes that all start at the same moment each write their own copy.
  Indexes that start later read it back.

Turn it off for such a task:

.. code-block:: python

    AgentOperator(
        task_id="summarize_quarter",
        prompt="Summarize the attached report.",
        llm_conn_id="anthropic_default",
        system_prompt=long_style_guide,
        cache_prompt=False,
    )

To choose what is cached or for how long, set the provider's own settings in
``agent_params["model_settings"]``. Setting any ``anthropic_cache*`` key hands Anthropic
caching back to you, and ``cache_prompt`` adds nothing for Anthropic; the same holds for
``bedrock_cache*`` and ``openrouter_cache*``. A ``CachePoint`` in the prompt or the message
history hands caching back to you for every provider. For example, a mapped task whose
instances run further apart than five minutes can keep the system prompt for an hour, at 2x
the input price for each write instead of 1.25x:

.. code-block:: python

    AgentOperator.partial(
        task_id="classify_ticket",
        llm_conn_id="anthropic_default",
        system_prompt=long_taxonomy,
        agent_params={
            "model_settings": {
                "anthropic_cache_instructions": "1h",
                "anthropic_cache_tool_definitions": "1h",
            }
        },
    ).expand(prompt=tickets)

When the provider reports cache activity, the task log shows it under the run summary:

.. code-block:: text

    LLM run complete: model=claude-sonnet-5-5, requests=2, tool_calls=1, input_tokens=..., ...
    LLM prompt cache: cache_read_tokens=..., cache_write_tokens=...

``input_tokens`` includes both counts. With :doc:`../observability` turned on, each
request's GenAI span carries them too. The ``usage`` XCom carries them as
``cache_read_tokens`` and ``cache_write_tokens``.

Parameters
----------

- ``prompt``: The prompt to send to the agent (operator) or the return value
  of the decorated function (decorator).
- ``llm_conn_id``: Airflow connection ID for the LLM provider.
- ``model_id``: Model identifier (e.g. ``"openai:gpt-6.1-sol"``). Overrides the
  connection's extra field.
- ``system_prompt``: System-level instructions for the agent. Supports Jinja
  templating.
- ``output_type``: Expected output type (default: ``str``). Set to a Pydantic
  ``BaseModel`` for structured output.
- ``toolsets``: List of pydantic-ai toolsets (``SQLToolset``, ``HookToolset``,
  ``AgentSkillsToolset`` for :ref:`agent-skills`, etc.).
- ``capabilities``: List of pydantic-ai capabilities (``Thinking``, ``WebSearch``, guardrails,
  etc.). See :ref:`capabilities`.
- ``enable_tool_logging``: Append a
  :class:`~airflow.providers.common.ai.toolsets.logging.ToolLoggingCapability`, which
  wraps the assembled function toolset, so that tools supplied through ``toolsets=``,
  ``agent_params={"tools": [...]}``, and capabilities are logged in real time, including
  tools the model found through
  :ref:`tool search <howto/toolset:progressive-disclosure>`. Output tools, provider-native
  tools, and tools another capability adds through its own wrapper (code mode's ``run_code``,
  ToolSearch's ``search_tools``) are not covered. If ``capabilities`` already holds a
  ``ToolLoggingCapability``, the operator adds none and uses that one's ``logger``.
  Default ``True``.
- ``agent_params``: Additional keyword arguments passed to the pydantic-ai
  ``Agent`` constructor (e.g. ``retries``, ``model_settings``).
- .. _agent-usage-budget:

  ``usage_limits``: Optional pydantic-ai ``UsageLimits`` enforced on every
  agent run (initial run, durable replay, and HITL regeneration), or a
  ``dict`` of the same fields -- the dict form is templated via Jinja, then
  coerced per field type, failing the task with a ``ValueError`` naming the
  field if a rendered value doesn't parse. Use it to cap requests, tokens, or
  tool calls per task -- agents are particularly prone to runaway tool loops,
  so ``tool_calls_limit`` is a useful guardrail. It also supports a
  USD ``cost_limit``; see :ref:`howto/operator:llm` for the caveats (not a
  hard guarantee; not enforced for models pydantic-ai can't price, which log
  a warning instead of failing the run) and an example. Default ``None``.

  On Airflow >= 3.3, setting this counts usage across every attempt of the
  task instance combined -- the initial run, every retry, and every HITL
  regeneration all add to one running total kept in the AIP-103 task state
  store under the ``__commonai_usage__`` key -- instead of each attempt
  starting a fresh count. This also applies to the implicit
  ``request_limit=50`` default, which can now block a retry that used to
  pass on its own. A step replayed by durable execution does not count toward
  that total -- see ``durable`` below. To keep the same effective
  per-attempt headroom this cross-attempt total used to give each attempt on
  its own, scale each limit by ``retries + 1``, or use ``usage_limits=None``
  to opt back out.

  Clearing and rerunning a *finished* (failed or succeeded) task instance
  gets a fresh budget automatically; clearing a *running* task instance does
  not bump ``max_tries``, so the restarted attempt still sees the prior
  spend. To reset the budget for a task instance that keeps retrying without
  a clear of a finished attempt, delete the ``__commonai_usage__`` key via
  the Task State Store UI.

  .. note::
     A worker killed with SIGKILL -- including after ``on_kill``'s grace
     period expires, or an OOM kill -- cannot persist that attempt's usage,
     so the next attempt's count under-represents actual spend by that
     amount.

  On Airflow < 3.3, and whenever ``usage_limits`` is ``None``, each attempt is
  still checked and counted on its own, as before. Within one attempt, a HITL
  regeneration shares the count of the run before it whenever ``usage_limits``
  is set, on every Airflow version; with ``usage_limits=None`` each
  regeneration starts a fresh count.
- ``durable``: Whether a retry replays what earlier attempts completed. ``None``
  (default) turns it on on Airflow >= 3.3 for a task that can retry (``retries``
  above 0, or from Airflow 3.4 a ``retry_policy``), and off for any other task or where it cannot
  apply, with the reason in the task log. ``True`` turns it on wherever the task
  runs; ``False`` turns it off (:ref:`durable-opt-out`). When on, records each step
  the agent completes (model requests, tool calls, other capabilities'
  ``@durable_operation`` methods) in a journal kept for the task instance, and
  replays the recorded steps on retry instead of running them again. A pydantic-ai
  ``MCPToolset`` needs an ``id``. A ``FunctionToolset`` or a function that builds a
  toolset, passed in ``toolsets`` or ``agent_params["toolsets"]``, needs none, and
  neither does a ``FunctionToolset`` held directly by a ``Toolset`` capability
  (:ref:`durable-toolset-ids`). On Airflow >= 3.3 the journal uses the task state
  store (no configuration needed); on older Airflow versions it requires the
  ``[common.ai] durable_cache_path`` config option to be set. A replayed
  step adds nothing to the usage counted against ``usage_limits`` or reported
  in the ``usage`` XCom -- not its request, tokens, cost, or tool calls -- so
  each attempt counts only the model and tool calls it actually makes, on
  every Airflow version. A step that re-runs live because the conversation
  changed since the previous attempt is counted like any other live call, and
  a retry whose cross-attempt total already sits at a limit can still start
  when the steps it needs are recorded. Clearing a finished task instance
  starts a fresh budget; whether its rerun replays from the journal depends on
  the Airflow version and how the task was cleared (:ref:`durable-clear`).
- ``cache_prompt``: Ask the provider to cache the tool definitions, system prompt and
  conversation so later requests read them back at a discount. Default ``True``; a no-op for
  providers that cache on their own. See :ref:`agent-prompt-caching`.
- ``message_history``: Prior conversation to seed a multi-turn session, as a list
  of pydantic-ai ``ModelMessage`` objects or their JSON form (``str`` / ``bytes``).
  When set, the post-run transcript is pushed to XCom under the key
  ``message_history`` for the next run to resume. Default ``None`` (single-turn).
  See :doc:`../message_history`.
- ``emit_message_history``: Push the post-run transcript to XCom under the key
  ``message_history``. Defaults to ``True`` when ``message_history`` is set and ``False``
  otherwise; ``True`` records a single-turn run without seeding it. See :doc:`../message_history`.
- ``serialize_output``: If ``True``, an output that is itself a Pydantic ``BaseModel`` is dumped with
  ``model_dump()`` before being pushed to XCom, so ``date`` and ``Decimal`` fields keep their types.
  Default ``False``: a model whose class the worker registers from ``output_type`` flows through XCom
  unchanged. Some outputs are pushed as dicts either way; see
  :ref:`When a model arrives as a dict <structured-output-dict-shape>`.

**HITL review parameters**: ``enable_hitl_review``, ``max_hitl_iterations``,
``hitl_timeout`` and ``hitl_poll_interval`` turn on and bound the iterative review
loop, which needs the ``hitl_review`` plugin. On Airflow 3.3+ the task waits for the
reviewer in the ``awaiting_input`` state and holds no worker slot. :doc:`../hitl_review`
documents each parameter and the review workflow.

Logging
-------

All AI operators automatically log a post-run summary after ``run_sync()``
completes. ``AgentOperator`` additionally wraps the assembled function toolset
for real-time per-tool-call logging (controlled by ``enable_tool_logging``).

**Real-time tool call logging** (AgentOperator only): each tool call is
logged as it happens:

.. code-block:: text

    INFO - Tool call: list_tables
    INFO - Tool list_tables returned in 0.12s
    INFO - Tool call: get_schema
    INFO - Tool get_schema returned in 0.08s
    INFO - Tool call: query
    INFO - Tool query returned in 0.34s

Tool arguments are logged at DEBUG level to avoid leaking sensitive data at
the default log level.

**Post-run summary** (all operators): after the LLM run finishes, a summary
is logged with model name, token usage, and the full tool call sequence:

.. code-block:: text

    INFO - LLM run complete: model=gpt-6.1-sol, requests=4, tool_calls=3, input_tokens=2847, output_tokens=512, total_tokens=3359
    INFO - Tool call sequence: list_tables -> get_schema -> query

At DEBUG level, the LLM output is also logged (truncated to 500 characters).

Both layers use Airflow's ``::group::`` / ``::endgroup::`` log markers, which
render as collapsible sections in the Airflow UI task log viewer.

To disable real-time tool logging while keeping the post-run summary:

.. code-block:: python

    AgentOperator(
        task_id="my_agent",
        prompt="...",
        llm_conn_id="my_llm",
        toolsets=[SQLToolset(db_conn_id="my_db")],
        enable_tool_logging=False,
    )

Security
--------

.. seealso::
    :doc:`../agent_security` for defense layers,
    ``allowed_tables`` limitations, ``HookToolset`` guidelines, recommended
    configurations, and the production checklist.
