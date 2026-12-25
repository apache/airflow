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

.. _howto/recovery:

Recovering from failures
========================

An agent task can fail partway through a run: the model provider goes down or rate
limits the task, or the worker running it dies. Two features keep the work the agent
already did: ``fallback_conn_ids`` moves a failed model request to another connection,
and durable execution, on by default for a task that can retry on Airflow 3.3 and later
(see :doc:`durable_execution`), lets an Airflow retry replay the steps an earlier attempt
completed. To decide whether a failure is worth retrying at all, see
:doc:`retry_policies`.

What each failure costs
-----------------------

.. list-table::
   :header-rows: 1
   :widths: 30 25 45

   * - Failure
     - Handled by
     - What happens to the completed steps
   * - The provider returns any HTTP 4xx or 5xx error, times out, or cannot be reached
     - ``fallback_conn_ids``, inside the attempt
     - Kept. The next connection receives the run's message history, including every
       tool result, and continues the run.
   * - Every connection in the chain fails, and the task raises
       ``FallbackChainExhaustedError`` (a ``pydantic_ai.exceptions.FallbackExceptionGroup``;
       see :doc:`provider_fallback` for which tasks raise it)
     - Airflow ``retries``, with durable execution
     - Replayed. The retry replays the steps an earlier attempt recorded, whichever
       connection answered them, and continues on the first connection that answers now.
   * - The worker dies, or the task hits its ``execution_timeout``
     - Airflow ``retries``, with durable execution
     - Replayed, as above. A step that was still running runs again.
   * - Either of the last two, without durable execution (``durable=False``, or Airflow
       before 3.3 without ``durable=True``)
     - Airflow ``retries``
     - Run again from the start: every model call is paid for again and every tool runs
       again.

A response the provider does return but pydantic-ai rejects, such as a content-filter
refusal (``ContentFilterError``), does not fail over: the chain moves on only for
``ModelAPIError``.

The OpenAI and Anthropic SDKs retry a connection error, a timeout, and a 408, 409, 429 or
5xx response twice by default before the chain sees the failure. A refused connection
therefore costs a few seconds before failover, and a request that hangs costs up to three
times the ``timeout`` in ``model_settings``, plus backoff. Without a ``timeout``, each
attempt waits for the SDK's default of 600 seconds. Both SDKs also wait out a 429's
``Retry-After`` header before retrying: the OpenAI SDK for up to two minutes, the
Anthropic SDK for as long as the header asks.

Google models (``google:`` and ``google-cloud:``) also retry twice by default, on a shorter
list of failures; see :ref:`pydantic-ai-request-retries` for the list and for changing the
number. Without a ``timeout``, each attempt waits up to 20 minutes, so a request that hangs
can take about an hour.

On Airflow before 3.3 durable execution is off unless the task sets ``durable=True``, and
the journal is a file under ``[common.ai] durable_cache_path``; a
retry that runs on another worker replays only if that path is shared storage. See
:doc:`durable_execution`.

Keep a run going through an outage
----------------------------------

This task has both: a standby connection for a failed request, and, because its
``retries`` let it retry, a journal for a failed attempt:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_recovery.py
    :language: python
    :start-after: [START howto_agent_recovery]
    :end-before: [END howto_agent_recovery]

See :doc:`provider_fallback` for the chain itself, including how a bare model name is
forwarded to connections that set no ``model`` of their own. See
:doc:`durable_execution` for the journal, including the ``id`` it needs on every
``FunctionToolset``, ``MCPToolset`` and ``DynamicToolset``.

What the next connection receives
---------------------------------

Failover happens per model request. Each request carries the run's whole message
history: the prompt, every model response so far and every tool result. The next
connection in the chain gets that same history and continues the run; a tool that
already ran is not called again. The next connection can be another vendor's model,
for example an Anthropic model taking over a run an OpenAI model started.

A streamed request is the exception. When the run streams, for example with an
``event_stream_handler`` in ``agent_params``, the chain moves on only if the stream fails
to open; an error after the stream started propagates and fails the attempt.

To drill the example, point ``llm_primary`` at a port nothing listens on. The task
succeeds, and its log shows the chain, the OpenAI SDK's two retries against the primary,
and the model that finished the run:

.. code-block:: text

    Resolving LLM fallback chain: llm_primary -> llm_standby
    Retrying request to /responses in 0.459459 seconds
    Retrying request to /responses in 0.913650 seconds
    ::group::Tool call: list_tables
    Retrying request to /responses in 0.485229 seconds
    Retrying request to /responses in 0.849597 seconds
    ::group::Tool call: get_schema
    ...
    Durable (on by default): replayed 0 steps (0 model, 0 tool, 0 other), recorded 7 new steps (4 model, 3 tool, 0 other)
    ::group::LLM run complete: model=claude-sonnet-5, requests=4, tool_calls=3, input_tokens=5135, output_tokens=334, total_tokens=5469
    Tool call sequence: list_tables -> get_schema -> query

Each of the run's four model requests tried the primary first and paid its retries
before moving on. The chain keeps no memory of an outage between requests, so keep the
primary's ``timeout`` short.

Retries after the whole chain fails
-----------------------------------

Under durable execution, each step is recorded in the task instance's journal whichever
connection answered it. When every connection fails, the operator (or ``@task.llm`` /
``@task.agent``) raises ``FallbackChainExhaustedError``, and a plain ``@task`` with
``AirflowDurability`` raises the bare ``FallbackExceptionGroup`` (see
:doc:`provider_fallback`). Airflow retries either one. The retry replays the recorded steps,
then sends its first live request through the chain from the top. The run continues on the
first connection that answers, whether or not that is the one that answered before.

A recorded model step replays only if the retry's request has the same fingerprint, and
for a chain the fingerprint names the chain as a whole, not its connections. Each
recorded response also notes which model of the chain answered it, and the step replays
only if that model is still in the chain. Adding, removing or reordering other
connections in ``fallback_conn_ids`` between attempts therefore keeps the steps that a
remaining connection answered, as long as at least one fallback connection remains. With
a single connection the hook passes the bare model to the agent instead of a chain, so
the fingerprint changes and every step runs live; so does going from one connection to
two. A step answered by a connection that was removed from the chain, or whose ``model``
changed, runs live along with every step after it, tools included, and the task log
names the reason.

For a chain the hook builds, the response also notes the connection that answered,
and the step replays only if a connection with that ID still serves the same model,
so two connections that serve the same model are told apart. A connection is matched
by its ID, not by what it points at: renaming a connection runs the steps it answered
live, while changing its host or credentials does not invalidate them. A response the
model left suspended, such as an Anthropic ``pause_turn``, is resumed by pydantic-ai on
the first connection in the chain that serves its model, which need not be the one that
answered it. If that connection fails with an error the chain falls back on, the chain
abandons the suspended response, tries to cancel its job on that connection, which need
not be the one that started it, and generates the turn again from the top of the chain.

A ``FallbackModel`` built outside the hook, whose members do not record which one
answered, keeps the earlier rule: its steps replay while the chain is unchanged and run
live once it is edited.

Upgrading to this behaviour changes the fingerprint of every model step recorded
through a chain, so the first retry after the upgrade of a task whose journal was
written by an earlier version runs live. "How a retry replays" in :doc:`durable_execution`
gives the full matching rules.

What is not covered
-------------------

- A tool that sent an email and then raised sends it again on retry, and so does one
  whose worker died before its result was recorded. Make such tools idempotent; see
  "Side effects and idempotency" in :doc:`durable_execution`.
- A request every provider rejects, such as a malformed one that each returns a 400
  for, walks the whole chain on every attempt. The error the task raises is a
  ``FallbackExceptionGroup``: ``FallbackChainExhaustedError``, carrying each connection's
  error in ``member_errors``, from the operators and decorators, and the plain group from a
  hand-built agent (see :doc:`provider_fallback`). ``LLMRetryPolicy`` and
  ``ClassifierRetryPolicy`` match their ``fallback_rules`` against the last connection's
  error too, so a rule can fail a permanent error such as a bad request without failing
  outage retries, provided the two raise different exception types. Telling a rate limit
  from a bad request needs ``ModelRateLimitError`` and ``ModelRequestRejectedError``
  rules; see :doc:`retry_policies` for the pydantic-ai-slim versions that have them. A plain
  ``ExceptionRetryPolicy`` compares only the group, and a retry still counts against
  ``retries``. Retry policies need Airflow 3.3 or later; see "When the connection also
  carries a fallback chain" in :doc:`retry_policies`.
- No connection type builds the ``AnthropicVertex`` client that Claude on Vertex AI
  needs, so a chain cannot include Claude on Vertex AI. A Vertex AI connection reaches
  Gemini.
- Failover and replay cover pydantic-ai agents only: ``fallback_conn_ids`` on the
  pydantic-ai hooks and the operators built on them, and replay through durable execution
  in ``AgentOperator`` and ``@task.agent`` or the ``AirflowDurability`` capability in a
  plain ``@task``. A Strands
  Agents agent run through ``invoke_durably`` resumes from its own checkpoint on
  Airflow 3.3 and later (:ref:`howto/frameworks:strands-durable`), and a retried
  ``LLMBatchOperator`` re-attaches to its running batch (:ref:`llm-batch-reattach`).
- A ``ManagedAgentToolset`` runs again on every attempt unless it is built with
  ``replayable=True``. Durable execution cannot be combined with a
  ``SandboxToolset``, or with a capability that creates a sandbox for each run: by default
  the operator turns it off for that task and logs why, and ``durable=True`` raises; see
  the limitations in :doc:`durable_execution`.
