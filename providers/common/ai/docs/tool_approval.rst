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

.. _howto/tool_approval:

Approve an agent's tool calls
=============================

.. meta::
    :description: Pause an agent before it runs a tool you marked for approval, such as one that refunds an order or writes to a table, and let a person approve or reject that call from the Required Actions page.

.. seealso::
    To approve, edit or reject an LLM operator's output instead, see :doc:`approval_gates`;
    to review an agent's final answer over several rounds, see :doc:`hitl_review`.

An agent that can only read is easy to trust. The moment one of its tools does
something you cannot undo -- refunds an order, sends an email, writes to a
production table -- you want a person to see the call before it runs, without
giving up the agent's freedom to look things up on its own.

Mark those tools with pydantic-ai's approval API. ``AgentOperator`` and
``@task.agent`` then pause the task in front of a marked call and ask on the
**Required Actions** page:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_tool_approval.py
    :language: python
    :start-after: [START howto_agent_tool_approval]
    :end-before: [END howto_agent_tool_approval]

``lookup_order`` runs whenever the agent calls it. When the agent calls
``refund_order``, the task stops and the reviewer sees the tool name and its
arguments:

.. code-block:: text

    Approve tool call for task `handle_ticket`

    The agent wants to run:

    refund_order
    {
      "order_id": 7
    }

    [Approve]  [Reject]   reason: ______

``.approval_required()`` works on any toolset, including ``SQLToolset`` and
``MCPToolset``, and the function decides per call, so you can gate on the
arguments as well as the tool name. For a single function tool,
``Tool(refund_order, requires_approval=True)`` does the same.

Under ``airflow dags test`` the task waits until someone answers from Required
Actions in the UI of an api-server on the same metadata database;
``airflow standalone`` gives you one.

What each decision does
-----------------------

**Approve** runs the call and the agent carries on from where it stopped.

**Reject** does not fail the task. The agent is told the call was denied -- with
the reviewer's reason when one is given, such as "Refunds over $40 need a support
ticket number." -- and carries on without it, so it can explain the refusal,
ask for what is missing, or take another route.

While it waits, the task is in the ``awaiting_input`` state and holds no worker
slot. When the model calls several tools in one step, the ones that need
approval are decided together and the others run straight away, once.

``usage_limits`` covers both sides of the pause, so a ``cost_limit`` is not reset
by it.

An agent that needs approval more than once
-------------------------------------------

An agent usually decides its next call after it sees the result of the last one, so
a refund agent may ask to refund one order, read the result, and then ask to refund
another. On Airflow 3.4 and later, each step that calls a marked tool pauses the task
again, and the reviewer sees only that step's calls. ``usage_limits`` counts across
every pause, so a run that pauses many times can reach ``request_limit`` (50 by
default) partway through, after earlier approved calls have run.

Each request is numbered in its subject, and the review form sends the number back
with the answer in a hidden field. An answer from a form left open on an earlier
request, such as a second reviewer who never reloaded the page, is not applied to the
calls waiting now: the task asks about them again under a new number. An answer sent
through the REST API without that field is applied to the waiting request.

Without durable execution (see :ref:`durable-execution` for when it is on), a retry or a
clear asks again for the calls the new attempt
makes, including ones a reviewer approved in an earlier attempt that then failed. The
approved call already ran once, so keep gated tools idempotent. With durable execution a
retry replays an approved call that returned instead of asking again
(:ref:`next section <tool-approval-durable>`); a call that failed partway still runs again.

On Airflow 3.3 a task instance can ask only once per Dag run, retries and clears
included. Airflow 3.3 keeps the first request's subject and body when the same task
instance asks again, so a second request would show the reviewer the earlier call
while asking about the new one. The task fails with
``ToolApprovalAlreadyRequestedError`` instead, and does not retry. On 3.3, have the
agent request the gated calls in one step, or give each irreversible action its own
task.

.. _tool-approval-durable:

With durable execution
----------------------

With durable execution (on by default for a task that can retry on Airflow 3.3 and later;
see :doc:`durable_execution`), the reviewer's answer is a step in
the task's journal. When the reviewer answers, the task runs the agent again from the
prompt: the model requests and tool calls before the pause replay from the journal
instead of running again, and the approval step gets the answer. The resumed run's
``Durable (...)`` summary line in the task log counts what replayed. With ``@task.agent``, the function
that returns the prompt runs again on each resume, as it does on a retry.

Every answer is kept in the task state store beside the journal, and deleted with it when
the task succeeds, so a retry uses them too. An answer belongs to the approval request it was
given for: the run's first, second or later approval step, counting steps that replay, and
the calls the reviewer saw there, matched by tool and arguments. When a retry reaches that
step with those calls, the reviewer is not asked again, an approved call that already ran
replays instead of running again, a rejected call stays rejected, and on Airflow 3.3 the retry
does not fail with ``ToolApprovalAlreadyRequestedError``. A later step that asks for the same
tool and arguments is asked about again. A clear that deletes the task's state
(:ref:`durable-clear`) starts the agent over, and it asks again.

The run can reach a step with other calls, or a different number of approval steps before
it: after the Dag file changed during the pause, or when a tool that
:ref:`runs on every attempt <durable-tool-opt-out>` returned something new, so the model
requests after it ran again and the calls they chose run again, approved ones included. The
run then asks about the calls no answer covers (on Airflow 3.3 the task fails instead, as for
any second request). Answered calls the run never reaches do not run; when a resumed run
finishes without them, the task log names their tools.

The approval step also runs the other capabilities' ``handle_deferred_tool_calls``
handlers, such as the decision model below, on the calls no answer covers, so a handler
cannot overrule a reviewer. A handler runs again, model call included, whenever the step
runs live with calls no answer covers, such as on a resume after a pause that left some calls
to it. A retry after the step was recorded replays its decisions.

Timeouts and who decides
------------------------

``tool_approval_timeout`` bounds the pause; ``None`` (the default) waits for as
long as it takes. What a timeout does is set by ``on_tool_approval_timeout``:

- ``"fail"`` (default) fails the task.
- ``"deny"`` rejects the pending calls, and the agent carries on without them.
  The agent is told nobody answered in time, not that a person refused. ``"deny"``
  needs a ``tool_approval_timeout``.

There is no approve-on-timeout: a pause that approves itself when nobody answers
guards nothing.

``tool_approval_assigned_users`` limits who may decide, with the same user list
``require_approval`` on the LLM operators takes (see :doc:`approval_gates`).

The arguments shown to the reviewer pass through Airflow's secrets masker first,
so a value under a key such as ``api_key`` or ``password``, or a value already
registered as a secret, is shown masked.

.. _howto/tool_approval_notify:

Notify the reviewer
-------------------

Airflow sends no notification when a task pauses, so a reviewer who is not watching
**Required Actions** does not know a call is waiting. Pass ``tool_approval_notifiers``
a notifier, or a list of them, and each one is called every time the task pauses for
an approval:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_hitl_notifiers.py
    :language: python
    :start-after: [START howto_agent_tool_approval_notifiers]
    :end-before: [END howto_agent_tool_approval_notifiers]

Any notifier that implements ``notify()`` works here. The operator renders a copy of the
notifier and calls ``notify()`` on it, so a notifier that implements only ``async_notify()``, or
does its work in an overridden ``__call__``, sends nothing. The example's ``LogNotifier`` writes
its message to
the task log, so it runs without a Slack or SMTP connection:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_hitl_notifiers.py
    :language: python
    :start-after: [START howto_agent_hitl_log_notifier]
    :end-before: [END howto_agent_hitl_log_notifier]

A notifier's templates read the request as ``{{ task.subject }}`` and
``{{ task.body }}``. They hold the text the Required Actions page shows, so the
tool arguments have been through Airflow's secrets masker, which hides values under
keys such as ``api_key`` and values registered as secrets, and nothing else. Where the
arguments can be sensitive, send only ``{{ task.subject }}`` and the link into channels
outside Airflow's auth boundary. ``{{ ti.log_url }}`` links to the task instance.
Set ``[api] base_url`` to the address reviewers open, or the link points at
``localhost:8080``. The message appears in the task log just before the task parks:

.. code-block:: text

    Approve refund_order for task `handle_ticket` (request 1)
    The agent wants to run:

    **refund_order**

    ```json
    {
      "order_id": 7
    }
    ```
    Decide at http://localhost:8080/dags/example_agent_tool_approval_notifiers/runs/manual__2026-12-01T20%3A23%3A46.112070%2B00%3A00/tasks/handle_ticket?try_number=1
    Waiting for approval of refund_order
    Pausing task as AWAITING_INPUT.

On Airflow 3.4 and later, where a run can pause more than once, each pause sends its
own message with the request's number in the subject. Resuming after an answer sends
nothing; only a new pause does. With durable execution, a retry that replays a recorded
answer asks nobody and sends nothing.

The templates are compiled when the task starts, so one that does not compile, with a
syntax error or in most cases an unknown filter, fails the task before the agent runs.
They are rendered before the request is
written. One that cannot render fails the task then, with nothing left waiting for an
answer. Sending happens after
the request is written: a notifier that raises there is logged as
``Notifier <notifier> failed; the request stays open``, the remaining notifiers still
run, and the task pauses as usual. Each notifier gets 30 seconds. One that has not
returned by then is logged and the task pauses without waiting for it, so a message
still being sent may not arrive.

.. _howto/tool_approval_judge:

Let a decision model approve the routine calls
----------------------------------------------

Most refunds are routine, and a person who approves every one of them stops reading
them. A :doc:`decision model <decision_models>` can answer "may this call run without
a person?" for each one, and pydantic-ai's ``HandleDeferredToolCalls`` capability is
the place to ask: its handler sees every call waiting for approval, with its
validated arguments, before the task pauses. It approves the calls the model is sure
about, denies the ones the model is sure should not run, and leaves the rest. The
task pauses on whatever it leaves, exactly as above.

A limit you can write down, such as "refunds over $50", needs no model: the
``.approval_required()`` function above can check the arguments itself. The model
earns its call on the question a rule cannot answer, whether the call fits the
request: the right order, an amount the customer's problem supports, an action
somebody asked for.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_tool_judge.py
    :language: python
    :start-after: [START howto_agent_tool_judge]
    :end-before: [END howto_agent_tool_judge]

What happens to each call:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - The model answers
     - Confidence at or above ``MIN_CONFIDENCE``
     - Below it, or none reported
   * - ``allow``
     - The call runs.
     - A person decides.
   * - ``deny``
     - The call does not run; the agent is told, as after a Reject.
     - A person decides.
   * - ``review``
     - A person decides.
     - A person decides.
   * - The model call raises
     - A person decides.
     - A person decides.

Once a person approves, the call runs without the model being asked again. Once a
call to a tool has been refused, by a person or by the model, later calls to that
tool in the same run go to a person: the model does not see why the earlier call was
refused, so it does not get to overrule that.

**Keep hard limits in the tool.** A decision model reads a tool argument as data, not
as an attempt to manipulate it, so an argument written to argue for its own approval
can move the answer (see :doc:`decision_models`). ``within_order_total`` is the
tool's ``args_validator``: it runs in the worker after the arguments validate and
before the call is marked for approval, so a refund above the order total goes back
to the agent without the model or a person being asked about it.

**Set the bar from your own calls.** Run the handler over calls your agent actually
makes, and raise ``MIN_CONFIDENCE`` until the calls it lets through are ones you
would have approved. A model that hesitates sends more calls to a person, which
costs time; one that is trusted too far costs whatever the tool does.

The Required Actions page shows the call, not the model's answer; the handler logs
the answer and its confidence to the task log, where the reviewer can look. A call the
handler leaves for a person follows every rule on this page, including how often one
task instance can ask in a Dag run. Where tool approval is not available, such a call
fails the task. An exception the handler does not catch, such as a missing
``decision_default`` connection, fails the task as well.

Requirements and limits
-----------------------

- Airflow 3.3 or later. On older versions a tool marked for approval fails the
  task, as it did before.
- Not together with ``enable_hitl_review=True``, a ``CodeMode``
  capability, or a ``SandboxToolset`` that
  provisions its own sandbox. Each
  assumes the run finishes in one go; that sandbox, for one, is destroyed when the
  run pauses. With any of them, a marked tool fails the task, except under code mode,
  where a marked tool called from ``run_code`` does not run and the model may carry on
  without it (see :doc:`code_mode`). A ``SandboxToolset``
  attached to a sandbox another task owns keeps its files through the pause, so it
  is allowed; the wait spends that sandbox's lifetime
  (:ref:`sandbox-attach`).
- A capability that creates a sandbox for each run, such as the pydantic-ai-harness
  ``DockerContainer`` (:ref:`sandbox-harness`), is allowed. The resumed run continues in the
  sandbox the saved conversation names, so that sandbox has to still be there and be
  reachable from the worker that resumes the task. If it is not, the task fails with
  ``WorkspaceUnavailableError`` when the resumed run next uses it.
- Tools that hand work to an external system (pydantic-ai's ``CallDeferred``) are
  not supported; the task fails without retrying.
- Under durable execution, a tool that needs approval has to be called by the task's agent
  itself. One reached from inside another tool, such as the task's agent run again by a tool
  (``ctx.agent.run``, in the tool's event loop or in a thread it starts), fails the task
  with ``UnsupportedToolDeferralError`` unless the tool catches it: once that tool is
  recorded, a retry replays it without reaching the approval again.
- Without durable execution, the conversation so far, including tool results, is kept
  in the task's :doc:`task state store <apache-airflow:core-concepts/task-state-store>`
  while the task waits. It is deleted when the resumed run succeeds or fails, and replaced
  when it pauses again; a later try deletes one left behind by a try that ended
  while waiting. With a ``tool_approval_timeout``, it also expires a day after the
  timeout.
- If a templated connection id (see :ref:`sql-toolset-templated-connection`) or a
  templated ``SQLToolset.hook_params`` (see :ref:`sql-toolset-hook-params`) renders
  differently when the task resumes, the task fails rather than run an approved
  call against a connection or database the reviewer did not see. Under durable execution, a retry
  that renders it differently does not apply the earlier answers and asks again. The check compares toolset
  ids, which name the connection for ``SQLToolset``, ``MCPToolset``,
  ``HookToolset`` and ``HttpToolset``, and for ``SQLToolset`` also carry a digest of ``hook_params``; it
  does not notice an edit to the connection itself.
- Without durable execution, each resumed run gets its own pydantic-ai ``run_id``,
  ``<task-instance id>-resumed-<n>`` when it resumes from pause ``n``; with it, the resumed
  run keeps the durable run's id. The ``run_id`` XCom holds the last one, and the ``usage``
  XCom covers every part of the run.
