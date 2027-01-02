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

.. _durable-execution:

Durable execution
=================

An agent task makes several model calls and tool calls. When it fails partway (a
network error, a timeout, a provider outage), a plain Airflow retry runs every one of
them again: the model calls are paid for twice and the tools' side effects happen
twice. With durable execution, each step the agent completes is recorded in a journal
kept for the task instance, and the retry replays the recorded steps instead of running
them again. Only the steps the failed attempt never finished run live.

On Airflow 3.3 and later, ``AgentOperator`` and ``@task.agent`` do this by default for
every task that can retry. A task that cannot run again (no retries, and from Airflow 3.4
no ``retry_policy`` either) has nothing to replay, so it runs as before. To decide
*whether* a failure is worth retrying, see :doc:`retry_policies`; a retried
``LLMBatchOperator`` re-attaches to its running batch instead (:ref:`llm-batch-reattach`). To resume a Strands Agents agent on a retry, see
:ref:`howto/frameworks:strands-durable`; for an OpenAI Agents SDK agent, see
:ref:`howto/frameworks:openai-agents-durable`.

``LlamaIndexEmbeddingOperator`` can resume too, but only with ``durable=True``: a retry
reuses the batches of vectors an earlier attempt finished instead of embedding them again
(:ref:`howto/operator:llamaindex_embedding`). It is off by default, since embedding again
has no side effect to avoid, and the kept batches are large.

When it is on
-------------

An agent task needs nothing extra. This one retries up to three times, so on Airflow 3.3
and later a retry replays what the failed attempt completed:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_durable.py
    :language: python
    :start-after: [START howto_operator_agent_durable]
    :end-before: [END howto_operator_agent_durable]

The same holds for ``@task.agent``:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_durable.py
    :language: python
    :start-after: [START howto_decorator_agent_durable]
    :end-before: [END howto_decorator_agent_durable]

Under the default, the decision is made when the task runs; ``durable=True`` is checked
when the Dag loads:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - ``durable``
     - Durable execution
   * - ``None`` (default)
     - On, on Airflow 3.3 and later for a task with ``retries`` above 0, or from Airflow 3.4
       a ``retry_policy``, since ``RetryAction.RESCHEDULE`` can run a task with no retries
       again. A policy that never reschedules such a task leaves the journal of a failed
       attempt with nothing to replay it, so pass ``durable=False`` there. Off on older
       Airflow, for a task with no retries, and where it cannot apply
       (:ref:`durable-not-journaled`).
   * - ``True``
     - On, on every Airflow version, even with no retries. A combination it cannot apply to
       fails the Dag at load time; before Airflow 3.3 it needs ``[common.ai]
       durable_cache_path`` (:ref:`durable-journal-storage`).
   * - ``False``
     - Off (:ref:`durable-opt-out`).

When the default leaves durable execution off for a task that would otherwise get it, the
task log says why, at the start of every attempt:

.. code-block:: text

    Durable execution is off for this task: the task has no retries, so no attempt would replay this one.

An attempt that runs durably ends with a summary line saying what it replayed and how
durable execution was turned on, ``on by default`` or ``durable=True``
(:ref:`durable-task-log`). Each span the agent emits carries the boolean attribute
``airflow.common_ai.durable``.

``AgentOperator`` and ``@task.agent`` turn it on by attaching the
:class:`~airflow.providers.common.ai.durable.AirflowDurability` capability to the agent.
A pydantic-ai agent you build yourself in a plain ``@task`` takes the capability
directly:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_durable.py
    :language: python
    :start-after: [START howto_capability_airflow_durability]
    :end-before: [END howto_capability_airflow_durability]

The capability needs a name for the agent's steps: the agent's ``name``, or
``AirflowDurability(name=...)``. ``AgentOperator`` uses the agent's name when
``agent_params`` sets one, and the task id otherwise. Outside a running Airflow task
the capability does nothing, so the same agent runs normally in a test or a notebook.

.. _durable-opt-out:

Turn it off
-----------

A replayed tool does not run, so a tool whose effect does not outlive the attempt, such as
a session or a file in a temporary directory, would hand the model a result that no longer
holds. When only some tools are like that, keep durable execution and
:ref:`run those tools on every attempt <durable-tool-opt-out>`. When the whole task is,
pass ``durable=False``:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_durable.py
    :language: python
    :start-after: [START howto_agent_durable_opt_out]
    :end-before: [END howto_agent_durable_opt_out]

``default_args={"durable": False}`` turns it off for every ``AgentOperator`` and
``@task.agent`` in the Dag, since Airflow passes default arguments to every operator that
takes them. It also turns off ``durable`` on every resumable operator in the Dag, such as
``KubernetesPodOperator``, Spark, Databricks and Glue operators, which then submit a new job
on every retry instead of reconnecting to the running one. Set ``durable=False`` on each
agent task to leave those alone.

``default_args={"durable": True}`` turns on durable embedding for every
``LlamaIndexEmbeddingOperator`` in the Dag as well. Where there is nowhere to keep its
batches, such as before Airflow 3.3 with no ``[common.ai] durable_cache_path``, that task
says so in its log and embeds without them instead of failing.

.. _durable-not-journaled:

When the default cannot apply
-----------------------------

Under the default, durable execution stays off for a task, and the task log names the
reason, in these cases:

- A ``SandboxToolset``, attached to a sandbox or not, wherever it sits among the toolsets and
  capabilities. A replayed tool result describes a workspace the replay did not reproduce:
  a replayed ``write_file`` leaves no file behind, and the first call that is not replayed
  runs against whatever the sandbox holds now. Move the sandbox work into its own task to
  make the rest of the agent durable. A sandbox built per run, by a function or a
  ``DynamicToolset``, cannot be seen before the run, so pass ``durable=False`` to that task.
- A toolset durable replay has no name for (:ref:`durable-toolset-ids`): a pydantic-ai
  ``MCPToolset`` without an ``id``, a ``functools.partial`` or other callable without a
  ``__qualname__`` that builds a toolset per run, or two toolsets that share an id.
- A toolset without an id that the operator cannot give one to: inside a
  ``CombinedCapability`` or a wrapper capability such as ``PrefixTools``, or built by a
  ``Toolset`` capability when the run starts. pydantic-ai refuses to run a durable agent
  whose toolset has no id, so durable execution would fail every attempt. A toolset another
  kind of capability contributes, such as ``Capability(toolsets=[...])``, is checked by
  pydantic-ai when the task runs, as in the next case.
- A capability pydantic-ai refuses to run durably, such as one with ``@durable_operation``
  methods and no ``id``. The task log quotes pydantic-ai's error. pydantic-ai checks this when
  the agent is built, so a retry of a Dag that changed since the failed attempt can reach it
  too. The task fails instead, and the log says why, when the journal already holds a run,
  such as one an earlier attempt started or one that paused for tool approval, since running
  the agent live would repeat its steps. Pass ``durable=False`` to such a task. A HITL
  review's regeneration still runs without durable execution: it continues from the
  conversation, so it repeats none of them.
- A ``ModelFallback`` capability, or a capability that selects the model for each request, such
  as ``SelectModel``, wherever it sits among the capabilities. Durable execution cannot record a
  request moved to a model it was not given: pydantic-ai refuses it when the request is made,
  which for a fallback is after the steps before the provider failed. Deciding before the run
  keeps such a task working as it does with ``durable=False``. A function that picks the model
  cannot be inspected for what it returns, so it counts whatever it returns. To keep durable
  execution through a fallback, use a ``fallback_conn_ids`` chain (:doc:`provider_fallback`).
- An agent pydantic-ai refuses only once its durable run has started, such as one that a
  capability whose ``for_run`` builds it when the run starts moves to a model
  instance the agent was not built with, or whose ``for_run`` returns one with another ``id``.
  The agent runs again without durable execution, and the task log quotes pydantic-ai's error.
  Hooks such as ``before_run`` run again, and so does a model request that failed, such as the one
  ``ModelFallback`` falls back from. The task fails instead, and the log says why, when a step
  running live would repeat already ran: a model request that got an answer, or a tool call or a
  ``@durable_operation`` hook, even one that raised. It fails too when the task has a HITL
  review, since the review's regenerations would
  be refused the same way after the reviewer has answered. Pass ``durable=False`` to such a task.
- A context with no task state store, such as one a unit test builds by hand.

``durable=True`` refuses the first three with a ``ValueError`` when the Dag loads.

The default decides this at the start of every attempt, for every case above except an agent
pydantic-ai refuses once its run has started (that case has its own rule) and a missing task
state store, and for a task whose ``retries`` is now 0. If the Dag changed since an earlier
attempt, so that durable execution is now off, and that attempt, or this run before it paused
for tool approval, started an agent run, the task fails with ``DurableJournalError`` instead of running the agent live,
since the journal may hold steps, such as tool calls, that a live run would repeat. A step that
raised before it was recorded cannot be told from none, so an attempt that failed on its first
model request counts too: adding a ``ModelFallback`` after a provider outage fails the retry,
and a ``fallback_conn_ids`` chain does not. The message names the reason and the ways out: pass
``durable=False`` to run the agent without durable execution, undo the change to the Dag, or
delete the task instance's task state (``DELETE .../state-store``, :ref:`durable-journal-storage`;
a clear does so from Airflow 3.4, :ref:`durable-clear`). A HITL review's regeneration after the
first round still runs without durable execution, since it continues from the conversation and
repeats none of the first run's steps, and approving the review deletes the journal.

An ``AirflowDurability`` capability you pass yourself journals each agent run on its own,
deleting the run's steps as soon as it succeeds, whatever its ``keep_until_task_succeeds``
says. The operator then adds none of its own, and the task log says so. ``durable=True`` together with the
capability is refused.

A step durable execution cannot record stays live: under the default, a model response
or tool result the journal cannot hold is named in a warning and runs again on retry, and
the steps after it may run again too. ``durable=True`` fails the task on it instead, and
so does an ``AirflowDurability`` capability you pass yourself (:ref:`durable-side-effects`).

.. _durable-toolset-ids:

Toolset ids
-----------

pydantic-ai names the recorded steps of a ``FunctionToolset``, ``MCPToolset`` or
``DynamicToolset`` after the toolset's ``id``. ``AgentOperator`` and ``@task.agent`` fill
in the ids you leave out of a ``FunctionToolset`` and of a function that builds a toolset
for each run passed in ``toolsets`` or ``agent_params["toolsets"]``, and of a
``FunctionToolset`` held directly by a ``Toolset`` capability, so this agent needs none:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_durable.py
    :language: python
    :start-after: [START howto_agent_durable_toolsets_without_id]
    :end-before: [END howto_agent_durable_toolsets_without_id]

A tool call of a ``FunctionToolset`` without an id is recorded under the tool's name
alone, ``durable_order_status__function_toolset.call_tool:get_order`` above, so a retry
of the same agent finds the calls the failed attempt recorded. A function that builds a
toolset, such as ``carrier_tools``, is named by its module and qualified name
(``example_agent_durable.carrier_tools``). A toolset you give an ``id`` keeps it in its
step names. Adding a tool to a toolset, reordering the toolsets, or renaming a function
or an id between attempts changes what the model is offered, so the retry runs again
from the first model request (:ref:`durable-replay`). A function that builds a toolset
per run is the exception for its own tools: its tool list is a recorded step, so the
steps a retry replays, and the request that failed, keep the tools the failed attempt
saw, and later steps get the new list. A clear that deletes the journal
(:ref:`durable-clear`) starts over with the new list.

An ``MCPToolset`` from pydantic-ai still needs an id from you. Its calls are named after
the toolset alone, and no id is derived from the server's URL or command, which can carry
credentials. Under the default, durable execution stays off for the task and the task log
gives the reason; with ``durable=True`` the Dag fails to load with:

.. code-block:: text

    ValueError: durable execution needs a unique id on every MCPToolset, such as MCPToolset(..., id='weather'): durable replay records each tool call under it, and none is derived from the server's URL or command, which can carry credentials. Set it on the toolset itself; the id of a Toolset capability around a toolset does not reach it. Or drop durable=True.

The same goes for a callable that has no ``__qualname__`` to name it by, such as a
``functools.partial``; pass it as ``DynamicToolset(function, id=...)``:

.. code-block:: text

    ValueError: durable execution names the steps of a toolset built per run after the function that builds it, but functools.partial(<function carrier_tools at 0x...>, carrier='dhl') has no __qualname__. Pass it as DynamicToolset(function, id=...). Or drop durable=True.

Two different toolsets with the same id are refused too, since their calls would be filed
under one name, and so are two functions with the same qualified name, such as two
lambdas in one Dag file:

.. code-block:: text

    ValueError: durable execution needs a unique id on each toolset, but more than one toolset has the id 'orders_dag_lambdas.<lambda>': durable replay records each tool call under its toolset's id, so a retry could not tell their calls apart. Or drop durable=True.

Passing one toolset object in two places is fine. The provider's own toolsets
(``SQLToolset``, ``HookToolset``, its ``MCPToolset`` and the rest) and tools passed as
``agent_params={"tools": [...]}`` need nothing. ``AirflowDurability`` in a plain ``@task``
does not fill in ids: there pydantic-ai raises ``UserError`` for a ``FunctionToolset``,
``MCPToolset`` or ``DynamicToolset`` without one. A capability that contributes
``@durable_operation`` methods needs an ``id`` for the same reason, and pydantic-ai raises
``UserError`` naming it when it has none. pydantic-ai-harness ``SpendLimits`` has one by
default.

.. _durable-journal-storage:

Where the journal is kept
-------------------------

On **Airflow 3.3 and later** the journal is kept in the
:doc:`task state store <apache-airflow:core-concepts/task-state-store>`, scoped to the
task instance. No configuration is needed. Each entry is a row in the Airflow metadata
database; for agents with large model responses or tool results, and for durable
embedding, set ``[workers] state_store_backend`` to offload the values to external storage
instead.
Without it, a step larger than ``[state_store] max_value_storage_bytes`` (64 KB by
default) is still written to the database, and the task log warns that it exceeds the
limit.

The journal holds one entry per step, under keys that start with
``__commonai_durable__``:

- each model response, as pydantic-ai's ``ModelResponse``, including the arguments of the
  tool calls the model asked for;
- each tool result, after Airflow's secret masker, so a connection password in a result
  is stored as ``***``;
- the run id the retries keep, the list of agent runs the task started, and a note per run
  of where an attempt failed.

For ``LlamaIndexEmbeddingOperator`` with ``durable=True``, it holds each finished batch of
vectors under ``__commonai_durable__embed_batch_0``, ``__commonai_durable__embed_batch_1``
and so on, and the most batches any attempt planned under
``__commonai_durable__embed_batch_count``.

With tool approval or HITL review, the reviewers' answers sit beside it under
``common_ai_tool_approval_answers`` and ``common_ai_hitl_review_answers``
(:ref:`durable-approvals`).

Anyone who can read the Dag's task instances can read these entries through the REST API,
with ``GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store``.
For an agent task between its failed first attempt and its retry, the response lists these
keys:

.. code-block:: text

    __commonai_durable__run_0_meta
    __commonai_durable__run_0_step_0
    __commonai_durable__run_0_step_1
    __commonai_durable__run_0_step_2
    __commonai_durable__run_id
    __commonai_durable__runs

``GET .../state-store/{key}`` returns one entry's value. The entries have no expiry
(``expires_at`` is empty), and they are deleted:

- when the agent run succeeds; with ``enable_hitl_review``, when the reviewer approves;
  for durable embedding and in a plain ``@task``, when the task succeeds, except in the cases
  :ref:`durable-plain-task` lists; in a plain ``@task``, a run with
  ``keep_until_task_succeeds=False`` when it succeeds, unless a person is asked about it
  (:ref:`durable-keep-until-success`);
- on Airflow 3.4 and later, when the task instance is cleared without keeping its task
  state (:ref:`durable-clear`);
- with their Dag run, for example when ``airflow db clean`` purges it;
- by a user with delete access to the task instance, one key with
  ``DELETE .../state-store/{key}`` or all of them with ``DELETE .../state-store``.

A task that fails on its last retry keeps its journal until one of these happens.

Every step the agent completes is one write to the task state store, a call the task makes
to the API server while the agent waits. A first attempt also reads back the list of agent
runs the task started, and the run id; a retry looks up each step of a run an earlier
attempt started, and stops looking once the run takes a different path from that attempt.
Deleting the journal is one call per entry. A scripted agent, which spends no time waiting
for a model, measured this on one machine running ``airflow standalone`` with
``LocalExecutor`` and PostgreSQL:

.. list-table::
   :header-rows: 1
   :widths: 20 20 20 20 20

   * - Model requests
     - Journal steps
     - API calls, off / on
     - Wall time, off / on
     - Journal bytes written
   * - 10
     - 19
     - 7 / 50
     - 0.09 s / 0.55 s
     - 22,012
   * - 50
     - 99
     - 7 / 210
     - 0.23 s / 2.31 s
     - 115,288
   * - 200
     - 399
     - 7 / 810
     - 1.15 s / 9.77 s
     - 465,836

Wall time is ``execute()``, the median of three runs. Each journal step added 21 to 24 ms
there, most of it waiting on journal calls. A real model request takes seconds, so most
agent tasks barely notice. A task that makes hundreds of tool calls of a few milliseconds
each will. Bytes written grow with the size of the model responses and tool results.

On **Airflow before 3.3** the journal is used only with ``durable=True``. It is a JSON file
on ObjectStorage, and the location must be set:

.. code-block:: ini

    [common.ai]
    # Local filesystem, suitable for development
    durable_cache_path = file:///tmp/airflow_durable_cache

Any ObjectStorage URI works. In production use a shared store, so a retry on another
worker can read the journal:

.. code-block:: ini

    [common.ai]
    durable_cache_path = s3://my-bucket/airflow/durable-cache

Without the option, the task fails with:

.. code-block:: text

    ValueError: Durable execution on Airflow before 3.3 needs [common.ai] durable_cache_path to be set, to say where its journal is kept. Example: durable_cache_path = file:///tmp/airflow_durable_cache

For S3, the IAM role must also have ``s3:ListBucket`` permission on the bucket, in
addition to permissions to read, write, and delete journal objects. Without
``s3:ListBucket``, S3 returns ``403 Access Denied`` instead of ``404 Not Found``
when the journal does not exist. This is treated as a storage read failure, so even
the first task attempt fails. Read failures stop the attempt to avoid repeating
completed LLM calls or tool operations when an existing journal cannot be read.
They raise the original storage error, so Airflow retries them according to the
task's configured retry policy. Durable embedding is the exception, since embedding
again is always safe: ``LlamaIndexEmbeddingOperator`` logs a warning and embeds
without keeping any batch, so without ``s3:ListBucket`` every attempt runs as if
``durable=False``.

A corrupt journal also fails the task attempt and is left unchanged, but Airflow does
not retry it. The ``path`` field on the ``Durable: journal is corrupt`` task-log warning
names the file to inspect and restore before running the task again. Deleting it allows
completed LLM calls and tool operations to run again. Durable embedding does not fail
here either: after that warning, the task logs that it could not read the kept
batches, embeds every batch without keeping any, and leaves the file as it is.

The journal file of a task that fails on its last retry, or of a plain ``@task`` that left
its steps behind (:ref:`durable-plain-task`), stays until that task instance later succeeds,
for example after a clear: deleting its Dag run and the REST API reach only the task state
store of Airflow 3.3 and later. Remove old files under ``durable_cache_path`` yourself.

.. _durable-replay:

How a retry replays
-------------------

Each step the agent completes is recorded under its position in the run, with its
name (which model or tool it was) and a fingerprint of what it was asked: the model,
the message history, the settings and the tool definitions for a model request; the
tool name, its arguments and the model-issued call id for a tool call.

The retry runs the agent from the start. At each position, a step with the same name
and the same fingerprint as the recorded one is replayed: the recorded result is
returned and the model or tool is not called. The first step that differs means the run
has taken another path, because the prompt, the model, a setting, a tool or the
conversation changed, so that step and every step after it run live and are recorded
again, and the task log says so:

.. code-block:: text

    Durable: the run took a different path from the previous attempt; this step and every step after it run again

For a ``fallback_conn_ids`` chain, the fingerprint names the chain as a whole rather
than its connections, and a recorded response replays only if the model that answered
it is still in the chain; see :doc:`recovery`.

A changed agent costs a re-run; it never replays results that belong to another
conversation. Settings that only affect transport, ``timeout``, ``request_timeout``,
``max_retries`` and the prompt cache settings, are left out of the fingerprint, so changing
them does not cause a re-run. Replay compares requests only: editing a tool's implementation
does not invalidate a recorded result for an identical call.

When a run fails, the journal notes where. The retry runs the step that failed again,
and runs live everything the failed attempt did after it, such as the error handling of
other capabilities. Tool calls already running alongside the failed one still replay. A
step that raised and that the run recovered from, such as a tool error the model was
told about, does not stop the steps after it from replaying.

A run can also fail on the model's answers rather than in a step: pydantic-ai raises
``UnexpectedModelBehavior`` when the model keeps giving answers a tool rejects with
``ModelRetry``, or output that fails validation, past its retry limit. Those answers are
recorded, so replaying them would only reach the same error. The retry instead replays
the steps before the model's last request and asks the model again from there. The
earlier rejected answers still count against the retry limit, so each Airflow retry gives
the model one more answer, with the rejections it already got in its history. Tool calls
the last answer made run again if the model asks for them again, including calls that
succeeded alongside the one that was rejected. The task log names the step:

.. code-block:: text

    Durable: the run took a different path from the previous attempt; this step and every step after it run again position=2 step=analyst__model.request reason=the model's answers from this step on failed the previous attempt, so it is asked again

A tool call that fails the run on two attempts in a row, with an exception other than
``ModelRetry``, ``ToolFailed``, ``ApprovalRequired`` or ``CallDeferred``, is also handled
by asking the model again. The first retry replays the model's answer and runs the call
again with the same arguments, in case the failure was transient, such as a dropped
connection. If the call fails the run on that retry too, the arguments are taken to be the
problem: the next retry replays the steps before the model request that chose the call,
and asks the model again from there. That takes ``retries=2`` or more. A call from the new
answer gets its own retry with the same arguments before the model is asked again, and
other calls of the old answer run again if the new answer repeats them. When the failing
call belongs to an agent that a tool runs, only that agent's model is asked again. The
attempt that failed the second time logs:

.. code-block:: text

    Durable: the same tool call failed on consecutive attempts; a retry asks the model again from the request that chose it position=1 step=slogan_agent__function_toolset__marketing.call_tool:publish_slogan attempts=2

The model is asked with the conversation it had before, which does not include the
exception, so it can choose the same arguments again. To let the model see what went
wrong and correct the call within the same attempt, raise ``ModelRetry`` from the tool
instead.

Some steps have no request to fingerprint: another capability's
``@durable_operation``, or tool discovery. Such a step replays on its name, and only when
the step before it also replayed. A step that settles tool calls waiting for approval is
fingerprinted by those calls, so it replays only for them.

The journal records:

- model requests, including streamed ones;
- calls to tools from any toolset, including the provider's own toolsets, MCP servers,
  toolsets built per run, and toolsets supplied by capabilities, except the tools you
  :ref:`set to run on every attempt <durable-tool-opt-out>`;
- tool discovery for MCP and per-run toolsets;
- ``@durable_operation`` methods of other capabilities, such as the spend accounting of
  pydantic-ai-harness ``SpendLimits`` and the summarization of ``SummarizingCompaction``,
  so a retry neither charges the spend twice nor pays for a summary again, unless the
  summary follows a tool set to run on every attempt.

A tool that raises ``ModelRetry``, ``ToolFailed``, ``ApprovalRequired`` or
``CallDeferred`` replays as the same signal; how approvals and reviews replay is in
:ref:`durable-approvals`. A deferred tool (``CallDeferred``) fails the task with
``UnsupportedToolDeferralError``, as it would without durable execution. A tool that
raises any other exception runs again on retry; once it has failed the run on two attempts
in a row, the next retry asks the model again, as described above. ``SQLToolset`` uses
that split: a statement the database rejects is a ``ModelRetry`` and replays, while
failing to reach the database raises, so the retry queries it again rather than handing
the model the old failure.

A task can run more than one agent, and an agent's tool can run another agent; each
agent run is replayed on its own, and one a tool started is replayed under that tool
call. Work a tool does inside its own step, such as calling another capability's
``@durable_operation`` or running an agent, is part of that step: when the tool call
replays, that work does not run, and the steps after the tool still replay.

The journal is deleted when the task succeeds, including any steps an earlier attempt
recorded beyond where the last one went. A plain ``@task`` can leave it behind in the cases
listed below.

.. _durable-plain-task:

In a plain ``@task``
^^^^^^^^^^^^^^^^^^^^

The same holds for an agent you run in a plain ``@task``, with the ``AirflowDurability``
capability or with ``run_durably`` for the OpenAI Agents SDK. By default the journal keeps the
steps of every agent run until the task succeeds, so a task that fails after an agent has
answered, for example while writing the answer to object storage or in a second agent,
replays that agent's steps on the retry instead of paying for them again. Things to know:

- The retry gets the same answer. A task that raises because it does not like the answer
  replays it and raises again. Check the answer inside the agent run instead, where a
  rejected one is asked again: with ``output_type`` or an output validator in pydantic-ai, or
  an output guardrail in the OpenAI Agents SDK. Where the check can only run after the agent,
  pass ``keep_until_task_succeeds=False`` (:ref:`durable-keep-until-success`). An answer that an earlier
  try recorded under the default is replayed once more before its steps are deleted. The argument
  has no effect on a run that a person is asked about, so every retry gets that run's answer
  again: check it inside the agent run.
- The steps are deleted after the task process has reported the success, even if Airflow
  refuses the report, within the ``[core] task_success_overtime`` seconds the process has left.
  If that fails or is cut short, the task stays successful, and the steps that are left go the
  way of a failed task's (:ref:`durable-journal-storage`). On Airflow 3.3 and later each step is
  deleted with a call of its own, so a task that ran many agents may not get through them in
  time, and clearing it can then replay the ones left (:ref:`durable-clear`).
- A task that skips itself, by raising ``AirflowSkipException``, has its steps deleted too, but
  only on Airflow 3.1.8 and later. Before that the steps stay, and clearing the task replays them.
- Only a process that ran an agent deletes the steps. They stay when the task succeeds in a
  process that did not: a retry that takes a path without the agent, a task that deferred
  after the agent answered and then resumed without running an agent again or was ended by its
  trigger (``end_from_trigger=True``), or a task that was rescheduled and then succeeded
  without the agent. On Airflow 3.3 and later they are deleted
  with the Dag run; before that, remove the file yourself (:ref:`durable-journal-storage`).
  Until then, clearing the task can replay them (:ref:`durable-clear`).
- An operator of your own that defers asks the agent again when it resumes, in ``execute`` or in
  another method: an agent run that finished before the deferral is not replayed. By default, when
  it resumes in another method, each new run stays in the journal until the task succeeds, so a
  task that defers over and over keeps adding to it.
- A run that did not finish before the deferral, for example because one of its tools raised
  ``TaskDeferred``, goes on where it stopped, whichever agents run before it after the deferral.
  It is recognized by its first step, usually the first model request: the agent run whose first
  step is the same replays its steps. If that request changes, the agent starts over and repeats
  the tool calls it had finished. That happens when the prompt holds the current time, or the
  answer of another agent that is asked again after the deferral. To keep such an answer, resume
  in another method and pass it there in the ``kwargs`` of ``TaskDeferred``.
- Runs whose first request is the same cannot be told apart by it, for example runs of one agent
  with one prompt that differ only in ``deps``. Put what differs, such as the customer, in the
  prompt or the instructions. Otherwise a run can go on with the steps of another one: it returns
  that one's answer, and the tool calls of the other run are repeated. A task that resumes in
  ``execute`` tells them apart by their order, so there it is enough to run them in the same order,
  unless one of them has ``keep_until_task_succeeds=False``.
- When a task resumes in ``execute`` and asks the same agent a new question before the run that did
  not finish, that run can start over and repeat its tool calls. The new question looks like a
  changed prompt.
- If a task that resumed in ``execute`` fails later, the retry replays the agent runs from after
  the last deferral. This needs the same agents in the same order all three times: before the
  deferral, after it and in the retry. Otherwise an agent can start over and repeat its tool calls.
  An agent run that finished before the deferral and did not run again after it replays its answer
  from before the deferral.
- If a task that resumed in another method fails later, the retry replays the agent runs that
  started before the first deferral, including one that went on after it. A run that started
  after the deferral and did not finish goes on as above once the retry has deferred and resumed
  too. If the retry runs that agent in ``execute`` instead, the agent can start over and repeat
  its tool calls.
- A task that waits for ``request_input()`` runs again from the top and replays its steps. A run
  with ``keep_until_task_succeeds=False`` that had succeeded, with no person asked about it,
  is the exception: it runs again.
- A task that raises ``AirflowRescheduleException`` itself, or that a retry policy reschedules,
  runs again under the same try number and replays its steps, so it gets the same answer each
  time. A run with ``keep_until_task_succeeds=False`` that had succeeded, with no person asked
  about it, is the exception: it runs again, and so do its tools.
- A sensor, in any ``mode`` and with ``@task.sensor`` too, deletes each agent run's steps as
  soon as that run succeeds, so every poke asks the agent again, also on a retry.
- An agent run inside an iteration of a task called with ``.iterate()`` deletes its steps as
  soon as that run succeeds, so an iteration that fails afterwards runs its agent again.
  With ``airflow tasks test`` on Airflow 2 a run's steps are deleted that early too.

.. _durable-keep-until-success:

Deleting a run's steps when it succeeds
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The steps a plain ``@task`` keeps add up with every agent run it makes. Before Airflow 3.3 the
journal is one file, rewritten for every step recorded, so while the steps of earlier runs
stay in it, the data written grows much faster than the number of runs. On object storage each
of those writes uploads the whole file.

For a task that runs agents in a loop, or that checks an answer after the agent returned it,
pass ``keep_until_task_succeeds=False`` to delete a run's steps as soon as it succeeds. It is
an argument of ``AirflowDurability``:

.. code-block:: python

    agent = Agent(
        "anthropic:claude-sonnet-5-5",
        name="classifier",
        capabilities=[AirflowDurability(keep_until_task_succeeds=False)],
    )

and of ``run_durably`` and ``run_durably_sync``:

.. code-block:: python

    result = run_durably_sync(agent, item, keep_until_task_succeeds=False)

A run that a person is asked about ignores the argument and keeps its steps until the task
succeeds, so that a later pause or retry replays it instead of running its tools again. That is
a run:

- during which the task paused, for a tool approval or for ``request_input()`` in one of its
  tools. This counts for the run that paused and for every run it was started inside, so their
  steps are kept together.
- on Airflow 3.4 and later, a pydantic-ai run that returns ``DeferredToolRequests``, for calls to
  approve or to answer outside the run (``CallDeferred``), or that is given a history with a tool
  call that has no result yet, as when it continues such a request. The run does not pause while
  your task gets the approval or the result, so this applies however you get it, also when your
  code decides with no person involved. This one does not count for the runs it was started
  inside: if one of those has ``keep_until_task_succeeds=False``, it deletes these steps too, so
  keep the default on it.

The task log says when this happens. An answer a person gave lasts for the try that asked: on a
retry, an approved tool call that ran replays its result without asking, and a rejected one,
which never ran, is asked about again. A question your task's own code asks with
``request_input()`` is not part of the run, so a retry asks it again, and a tool call that already
ran is not undone if the answer is no this time.

Keeping a run's steps replays it only while its prompt, instructions and message history are the
same (``input`` and instructions for the OpenAI Agents SDK), whether or not it had succeeded. If
they hold the answer of a run that runs again, and that answer differs, the run starts over and
repeats its tool calls. When the task resumes after a tool approval of the OpenAI Agents SDK, it
then fails with ``DurableJournalError``, without retrying. A tool that calls ``request_input()``
with the same ``key`` instead gets the answer already given, and runs again on what is new without
the task failing. So where an answer goes into the prompt, instructions or message history of a
run that a person is asked about, keep the default on the run that produces the answer.

An operator of your own that defers is another exception: a run that finished before the deferral
is not replayed, whether or not a person was asked about it.

For the other runs that succeeded, it gives up replay:

- When the task fails afterwards, each of them runs again on the retry: the model is asked,
  and paid, again, and its tools run again. A run that did not succeed still replays what it
  completed, as long as its prompt, instructions and message history are the same.
- A task that resumes after a tool approval or ``request_input()`` runs them again too.
- Keep the default for a run whose tools change something outside Airflow if the task pauses or
  is rescheduled after it. When the task goes on, the run and its tools run again, and the task
  can still succeed.
- Keep the default for an answer that a person then reviews with ``request_input()``. When the
  task resumes, the run can give another answer, while the approval of the first one still
  counts: the question is matched by its ``key``, which is the ``subject`` unless you pass one,
  and not by its ``body``. With a hash of the answer in ``key``, the task fails instead of using
  an answer nobody saw.
- The steps of the runs its tools started are deleted with it, even those of a run that kept the
  default.
- Runs whose first request is the same, for example runs that differ only in ``deps``, are told
  apart by their order. If an earlier run that runs again changes that order, such as the list
  of customers to work through, a later run can replay the steps of another item. Put what
  differs in the prompt or the instructions.
- A task of your own operator that resumes in ``execute`` can no longer tell runs whose first
  request is the same apart by their order: a run that did not finish can be picked up by an
  earlier one, which then returns its answer. Put what differs in the prompt or the
  instructions.

The argument changes nothing for a sensor or the other cases above where a run's steps are deleted when
it succeeds anyway, and it has no effect on the journal ``AgentOperator`` manages.

To keep replay and still have a small journal for each item, map the task over the items with
``.expand()``: each item is then a task instance of its own, with its own journal.

Values that are not plain JSON
------------------------------

Plain JSON tool arguments and settings are hashed as they are. Anything else is
fingerprinted from pydantic's JSON rendering, so ordinary types that are not JSON, such
as a ``datetime`` or ``Decimal`` tool argument, a dataclass in ``tool_choice``, the
bytes in a ``BinaryContent`` or a dict keyed by date, fingerprint normally. Bytes in
tool arguments and settings are rendered as base64, so binary data that is not valid
UTF-8 fingerprints too; bytes inside a pydantic model follow that model's
``ser_json_bytes`` setting instead, which renders them as UTF-8 text by default. Because
a tool call is fingerprinted from how its arguments render, a field excluded from
serialization and a secret value, which renders masked, take no part in it.

The members of a ``set`` are ordered before hashing. A set of strings iterates in an
order that changes from one process to the next, and every attempt is a new process, so
without this a step holding one would never match on retry. A list that a serializer
produces is hashed as the serializer produced it, so a set that a serializer turns into
a list may not match on retry. The one list that is re-sorted is the output of a
JSON-only serializer (``when_used="json"``) that returns the members of a set: it cannot
be told from the set itself, so ``["z-first", "a"]`` hashes as ``["a", "z-first"]``.

A request cannot be fingerprinted when:

- two distinct dict keys render alike, such as ``1`` and ``"1"``, since the fingerprint
  could then not tell those payloads apart;
- a set whose order changes between processes cannot be found in the rendering, because
  its members have different shapes, or because a JSON-only serializer renamed or
  reshaped it, even one that also sorts it;
- a value would render through an iterator, since rendering would consume it. A
  parameter annotated ``Iterable[...]`` is the usual case: pydantic validates it lazily,
  and reading it to hash it would consume input the tool has not read yet. Tool
  arguments are rendered from copies, so fingerprinting never changes what the tool
  receives, and an argument that cannot be copied is not fingerprinted either;
- pydantic cannot render a value at all.

Such a step is handled like a step with no request to fingerprint: it replays on its
name, and only when the step before it replayed. The task log names it with a
``could not fingerprint model request`` or ``could not fingerprint tool call`` warning.
On the model path the cause is rarely confined to one step. ``model_settings`` and the
tool definitions travel with every request, and a value that enters the message
history, for example in a tool return, is carried into every later request, so every
model step from that point on is replayed without verification.

A set of models or dataclass instances, and from pydantic 2.13 a dict keyed by a model
or dataclass instance, is a special case. In a tool argument or a setting it cannot be
fingerprinted. In the message history it is rendered, and the history is then hashed
from its JSON rendering alone: nothing in it is ordered and nothing is refused, so a set
of strings elsewhere in that history can make the run diverge at that step on retry.

.. _durable-code-mode:

Code mode
---------

With pydantic-ai-harness's ``CodeMode`` (:doc:`code_mode`), the model sends Python to one
``run_code`` tool, and the snippet calls the agent's tools as functions. ``run_code`` is
not a step of its own: the retry runs each snippet again, and the tool calls the snippet
makes replay from the journal one by one, so a snippet that called three tools is three
recorded steps. When the snippet returns what it returned before, the model request after
it replays too.

A call the snippet makes replays only when the call at that position in the journal has
the same tool, arguments and call id. Code mode numbers a snippet's calls in the order the
snippet makes them, so when calls under ``asyncio.gather`` reach the journal in another
order on the retry, the first call out of place and every step after it run live. A call
never gets the result recorded for another one.

The snippet's own code is not recorded. Whatever it does outside a tool call happens again
on the retry, such as writing to a directory shared through ``mount`` or calling an
``os_access`` handler, and if what it reads that way has changed, the tool calls it makes
next differ and run live. Keep side effects in tools, whose results are recorded.

``CodeMode``'s ``eager`` and ``speculate`` options start tool calls while the model is
still writing the snippet. Both are off while the run is durable, so a retry runs the
finished snippet the way the previous attempt did.

.. _durable-task-log:

What the task log shows
-----------------------

``AgentOperator`` logs a summary at the end of every attempt, including the one that
fails. Here an agent looked up an order with ``lookup_order``, then called ``send_note``,
which raised ``ConnectionError`` and failed the attempt. The task has retries and no
``durable`` argument, so the line says ``on by default``:

.. code-block:: text

    TOOL RAN: lookup_order(4411) in default_on try 1
    TOOL RAN: send_note in default_on try 1
    Tool send_note failed after 0.01s
    LLM run failed: requests=2, tool_calls=1, input_tokens=276, output_tokens=47, total_tokens=323
    Durable (on by default): replayed 0 steps (0 model, 0 tool, 0 other), recorded 3 new steps (2 model, 1 tool, 0 other)

The retry replayed both model responses and ``lookup_order``, and ran only ``send_note``
and the final model request:

.. code-block:: text

    TOOL RAN: send_note in default_on try 2
    Durable (on by default): replayed 3 steps (2 model, 1 tool, 0 other), recorded 2 new steps (1 model, 1 tool, 0 other)
    LLM run complete: model=gpt-5.4-mini, requests=1, tool_calls=1, input_tokens=202, output_tokens=6, total_tokens=208

The ``TOOL RAN`` lines are the tools' own logging. ``lookup_order`` ran once across both
attempts, and the retry's usage counts only its own two live calls. With ``durable=True``
the line starts ``Durable (durable=True):``. A step that ran live but could not be recorded
is named in a WARNING when it happens; the summary names such tool steps again and counts
such model steps. Per-step detail is logged at DEBUG.

The agent's ``run_id`` and ``conversation_id``
----------------------------------------------

Without durable execution, each attempt's agent run gets a key for the attempt as its
pydantic-ai ``run_id``: the task instance id on Airflow 3, which changes on every retry.
With durable execution every attempt keeps the **first**
attempt's id, and so does the run's ``conversation_id`` when there is no
``message_history``. Capabilities that key their own state on these ids, such as
pydantic-ai-harness ``SpendLimits`` and ``StepPersistence``, then find the records the
replayed steps refer to: with a per-attempt id, a retry that replays ``SpendLimits``'
accounting for a ``run`` window fails with a ``KeyError``. The ``run_id`` XCom, from a
failed attempt or a successful one, and the ``gen_ai.agent.call.id`` span attribute carry
the same id; the spans of each attempt still carry that attempt's own
``airflow.task_instance.id`` and ``try_number``. The id is stored with the journal and
deleted with it, so a rerun after a clear that deleted the journal (see
:ref:`durable-clear`) gets a new one.

Usage and limits
----------------

A replayed step adds nothing to the usage the run counts against ``usage_limits`` or
reports in the ``usage`` XCom: not its request, tokens, cost or tool calls, nor the
usage a replayed ``@durable_operation`` brings back. Each attempt counts only the calls
it actually makes. Clearing a finished task instance starts a fresh budget; if the
rerun replays from the journal (see :ref:`durable-clear`), the replayed steps cost nothing.

.. _durable-approvals:

Tool approval and HITL review
-----------------------------

On Airflow 3.3 and later, a tool that needs approval pauses a durable ``AgentOperator``
task the way it pauses one without durable execution (:doc:`tool_approval`). The
reviewer's answer is recorded as a step, so a retry does not ask again, and replays an
approved call that returned instead of running it twice. :ref:`tool-approval-durable` lists
the exceptions. A task that paused before an upgrade turned durable execution on by
default resumes the way it paused, without a journal.

With ``enable_hitl_review``, the first output and each regeneration after feedback are
runs in the same journal. On Airflow 3.3 and later a retry applies the feedback the
reviewer already gave instead of asking again, and a review that ends in a reject starts
over with a new answer from the model (:ref:`hitl-review-durable`). The journal is
deleted when the reviewer approves.

.. _durable-clear:

Clearing a task
---------------

Clearing a task instance from the UI or the REST API (so ``airflowctl`` too) deletes its
task state by default from Airflow 3.4. Every other clear, such as
``airflow tasks clear`` or clearing a whole Dag run, does so from Airflow 3.5. The
journal goes with it, so the rerun starts the agent over. This holds for the default
task state store backend; a custom ``[state_store] backend`` keeps its entries. To keep
task state, tick **Keep task state and resume** in the Clear dialog, or send
``"keep_task_state": true`` in the request. The **Keep task state on clear** UI setting
ticks that box by default. From Airflow 3.5, ``airflow tasks clear --keep-task-state``
keeps it too. The rerun then replays the journal and resumes the agent from the last
step it finished. "Retries resume, clearing starts over" in
:ref:`apache-airflow:concepts-resumable-tasks` lists the ways of clearing.

Before Airflow 3.4 no clear deletes the journal (the task state store on 3.3, the file
under ``durable_cache_path`` earlier), so a cleared task replays.

A task that ran to success has no journal left, so clearing it starts over either way, except
for a plain ``@task`` in the few cases :ref:`durable-plain-task` lists. For
``AgentOperator`` and ``@task.agent``, the rerun's ``Durable (...)`` summary line in the task log
counts the steps it replayed; a count above zero means it resumed from the journal.

.. _durable-side-effects:

Side effects and idempotency
----------------------------

Durable execution records what a tool returned. A replayed tool's code does not run, so a
side effect it had (a file written, a message sent) is not repeated.
A tool that fails *before* its result is recorded runs again on retry, so a tool that
sent an email and then raised sends it again. The same holds when the worker dies
between a tool's side effect and the write of its result, and for the tool calls of a
model answer that the retry asks for again, after pydantic-ai gave up on the model's
answers (``UnexpectedModelBehavior``) or a tool call failed the run on two attempts in a
row. Make tools with side effects
idempotent: check whether the work already happened, or let a database constraint
reject the duplicate.

Tool results are masked by Airflow's secret masker before they are recorded, so a
connection password in a result reaches the journal as ``***``.

A result has to survive a JSON round trip to be recorded. Bytes a tool returns, on their
own or as values anywhere inside dicts and lists, are recorded as base64, and a retry
replays the same bytes. Only ``bytes`` is converted. ``bytearray``, ``memoryview``, a
``set`` or ``frozenset`` of bytes, and bytes in a field of a dataclass or Pydantic model
are not:
depending on the pydantic-ai version and the toolset, such a result fails the task, or
it comes back changed (as text, a list or a dict), which can make the steps after that
tool call run again. Put bytes in a dict instead. A result the journal cannot encode,
such as an object with no JSON form, is named in a warning and left unrecorded under the
default, so a retry runs that step again. With ``durable=True``, or an ``AirflowDurability``
capability you pass yourself, it fails the task with
``DurableJournalError`` and no retry, since it would fail the same way every time. A write the storage
refuses or fails does not fail the task: the task log names the step, and a retry runs it again.

.. _durable-tool-opt-out:

Run a tool on every attempt
---------------------------

Some tools must run again on a retry rather than replay: one whose answer has to be
current, such as today's date or the state of a job, and one whose effect does not outlive
the attempt, such as a file in a temporary directory. Give such a tool the metadata
``{"airflow": False}``. For a tool in a toolset you do not build yourself, such as
``SQLToolset``, select it by name with pydantic-ai's ``SetToolMetadata`` capability:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_durable.py
    :language: python
    :start-after: [START howto_agent_durable_tool_opt_out]
    :end-before: [END howto_agent_durable_tool_opt_out]

On a retry, ``today`` and every ``query`` call run again, and the model requests and the
other tool calls still replay. A live call that returns what it returned on the last
attempt leaves the model requests and tool calls after it replaying. One that returns
something new changes the conversation the model sees, so the model requests after it,
and the tool calls they make, run again. A capability that writes into the conversation
right after the live call (a compaction summary, say) runs again too: its
``@durable_operation`` has no request to compare, so it replays only after a step that
replayed. The summary it writes can then make the steps after it run again.

You can turn the opt-out on or off between attempts. The call keeps its place in the
journal and the setting is left out when a model request is compared, so later steps still
replay. Failures still count, too. Two in a row with the same arguments, and the next retry
asks the model again.

Where the setting goes depends on the toolset:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Toolset
     - How to opt a tool out
   * - ``FunctionToolset``, tools passed to the agent
     - ``metadata={"airflow": False}`` on the tool, or ``SetToolMetadata``.
   * - ``SQLToolset``, ``HookToolset``, the provider's ``MCPToolset``, and any other toolset
     - ``SetToolMetadata``. On a toolset built on ``AirflowToolset``, setting
       ``replayable = False`` opts all its tools out; ``ManagedAgentToolset`` does by
       default, because a managed agent acts on a system Airflow cannot observe.
   * - ``DynamicToolset``
     - ``SetToolMetadata``. Its tool list replays from the journal, so metadata set inside
       the toolset can keep the value an earlier attempt saw.
   * - ``pydantic_ai.mcp.MCPToolset``
     - Not supported; pydantic-ai raises the error below when an opted-out tool is called.

The error from pydantic-ai's ``MCPToolset``:

.. code-block:: text

    pydantic_ai.exceptions.UserError: Airflow durable config for MCP tool 'get_forecast' has been explicitly set to `False` (durable execution disabled), but MCP tools perform I/O and cannot run outside a durable step. Remove the metadata so the call stays durable.

Any value other than ``True``, ``False`` or ``None`` fails the task before the model is first
offered the tool, and the task is not retried:

.. code-block:: text

    airflow.providers.common.ai.exceptions.DurableToolMetadataError: Tool 'today' has invalid 'airflow' metadata: expected True or False, got str.

Limitations
-----------

- Durable execution cannot be combined with a ``SandboxToolset``: the default leaves it
  off for that task, and ``durable=True`` raises ``ValueError`` when the Dag is parsed.
- A task instance that is retried across an upgrade of this provider from a version
  without ``AirflowDurability`` runs its steps live once: the journal keys changed.

See also
--------

- :doc:`operators/agent`: the operator these settings apply to.
- :doc:`retry_policies`: let a model decide whether a failure is worth retrying.
- :doc:`troubleshooting`: the ``durable=True`` combinations the operator rejects.
