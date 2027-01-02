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

.. _howto:hitl_review:

Human-in-the-loop (HITL) review for agents
==========================================

HITL Review adds an interactive feedback loop to agentic operators. After the
LLM Agent produces an initial output, a human reviewer can **approve**, **reject**, or
**request changes** through a chat UI. The review ends on a terminal action, or when
``hitl_timeout`` or ``max_hitl_iterations`` is reached. On Airflow 3.3+ the task waits
for the reviewer in the ``awaiting_input`` state and holds no worker or pool slot
while it waits.

This document describes the architecture, workflow, API, XCom schema, and usage.

Overview
--------

.. seealso::
    This page covers the iterative review loop on ``AgentOperator``. For a one-shot
    approve, edit or reject gate on ``LLMOperator`` and its subclasses, see
    :doc:`approval_gates`.

**Components**

- **HITL Review Plugin**: FastAPI app mounted at ``/hitl-review`` on the
  Airflow API server. Provides REST endpoints and a chat UI for reviewers.

**Storage**: The review session, every output and every piece of feedback is
stored in XCom on the task instance. The worker writes the session and the agent
outputs; the plugin writes human feedback and actions. On Airflow 3.3+ the
conversation the agent needs to regenerate is also kept in the task state store
while the task waits.

**Compatibility**: Requires Airflow 3.1+. Uses the Task SDK execution model
where workers communicate via the Execution API and XCom; the plugin runs on
the API server and accesses the metadata database.

**How the task waits**

- **Airflow 3.3+**: each review round is a Human-in-the-loop request on the task
  instance, and the task parks in the ``awaiting_input`` state until the reviewer
  answers it. A parked task holds no worker slot and no pool slot, so a review
  that takes hours costs nothing while it waits. When the reviewer acts in the
  chat UI, the plugin answers the request and the task is scheduled again; the
  next round (regenerating with the feedback, or returning the approved output)
  runs in a new worker process. ``hitl_poll_interval`` is not used.
- **Airflow 3.1 and 3.2**: the task stays ``running`` and polls the human action
  XCom every ``hitl_poll_interval`` seconds, holding its worker slot for the
  whole review.

Because each round is a Human-in-the-loop request, a parked review also appears
on the **Required Actions** page. It can be answered there with *Approve*,
*Request changes* (with feedback) or *Reject*, but the output and the earlier
rounds are only shown in the chat UI.

.. note::
   On Airflow 3.3+ each round is a new run of the task, so ``execution_timeout``
   applies to each round separately and ``hitl_timeout`` is what bounds the review
   as a whole. ``pre_execute`` and ``on_execute_callback`` also run once per round.

   The plugin on the API server resumes the parked task, so upgrade the provider on
   the API server no later than on the workers. A worker on the new provider with an
   API server on the old one parks, and the old plugin's answers never resume it.

Workflow
--------

The operator and the plugin never talk to each other directly. On Airflow 3.3+
each round parks the task and the reviewer's answer schedules it again:

.. mermaid::

    sequenceDiagram
        participant Op as Operator (worker)
        participant A as Airflow (XCom, HITL request, task state)
        participant P as API server / plugin
        participant H as Reviewer

        Op->>A: open HITL request, push agent_session + agent_output_N
        Op->>A: park in awaiting_input (worker slot released)
        H->>P: open chat UI, submit action
        P->>A: write feedback XCom, answer the HITL request
        A->>Op: task scheduled again, resumes with the answer
        Op->>Op: handle the answer (see below), then park for the next round

On Airflow 3.1 and 3.2 the operator stays running and polls the
``airflow_hitl_review_human_action`` XCom instead of parking.

The reviewer's answer resolves to one of five outcomes:

.. mermaid::

    flowchart TD
        A[Read human_action] --> B{action}
        B -->|approve| C[Return output]
        B -->|reject| D["Raise HITLRejectException,<br/>or skip downstream with fail_on_reject=False"]
        B -->|changes_requested| E[regenerate_with_feedback]
        E --> F["Push agent_output_N<br/>status: pending_review"]
        F -.loop.-> A
        B -->|"iteration &ge; max_hitl_iterations"| G["Push status:<br/>max_iterations_exceeded"]
        G --> H[Raise HITLMaxIterationsError]
        B -->|hitl_timeout elapsed| I["Push status:<br/>timeout_exceeded"]
        I --> J[Raise HITLTimeoutError]

Using HITL review with ``AgentOperator``
----------------------------------------

Enable the review loop with ``enable_hitl_review=True``:

.. code-block:: python

    from airflow.providers.common.ai.operators.agent import AgentOperator
    from airflow.providers.common.ai.toolsets.sql import SQLToolset
    from datetime import timedelta

    AgentOperator(
        task_id="summarize",
        prompt="Summarize the sales data",
        llm_conn_id="openai",
        toolsets=[SQLToolset(db_conn_id="postgres")],
        enable_hitl_review=True,
        hitl_timeout=timedelta(hours=4),
    )

**Parameters**

- ``enable_hitl_review``: When ``True``, the operator enters the review loop
  after the first generation. Default ``False``.
- ``max_hitl_iterations``: Maximum outputs the reviewer can see (1 = initial
  output plus subsequent regenerations). When the reviewer requests changes at
  iteration ``>= max_hitl_iterations``, the task fails with
  ``HITLMaxIterationsError`` without running the LLM. For example, ``5`` allows
  changes at iterations 1 to 4; the fifth output must be either approved or
  rejected. Set this to at least ``1``. Default ``5``.
- ``hitl_timeout``: Maximum wall-clock time for all review rounds combined,
  including the time spent regenerating. Use a positive duration or ``None`` for no timeout.
  By default, the task fails with ``HITLTimeoutError`` on timeout (on Airflow 3.3+ the scheduler
  resumes the parked task to raise it), and ``retries`` apply as for any failure.
  When polling, the task also fails, re-raising the XCom error, if pulling the human
  action XCom fails 10 times in a row.
- ``on_hitl_timeout``: What the review does when ``hitl_timeout`` passes.
  ``"fail"`` (default) fails the task as described above. ``"approve"`` returns the
  latest output as if the reviewer approved it, and ``"reject"`` rejects it, which
  ``fail_on_reject`` then handles. Both need a ``hitl_timeout``. The latest output can
  be one no reviewer saw, when regenerating it used up the rest of ``hitl_timeout``.
- ``hitl_poll_interval``: Seconds between XCom polls while waiting for a
  human response on Airflow 3.1 and 3.2. Not used on Airflow 3.3+, where the
  task parks instead. Use a non-negative value. Default ``10``.
- ``hitl_notifiers``: A notifier, or a list of them, called each time an output
  starts waiting for a review. See `Notify the reviewer`_.
- ``hitl_assigned_users``: Users allowed to answer the review, as
  ``{"id": ..., "name": ...}`` dicts where ``id`` is the auth manager's user id.
  The chat UI and the Required Actions page refuse (403) an answer from any other
  user. ``None`` (default) lets any user with the permission respond. On Airflow
  3.3 the list is fixed when the review is first created; on 3.4+ a cleared or
  retried task replaces it. Needs Airflow 3.3+.
- ``fail_on_reject``: If ``False``, a rejected review skips the direct downstream
  tasks except teardowns and the task succeeds, as ``ApprovalOperator`` does.
  Default ``True``: a rejection fails the task.
- ``ignore_downstream_trigger_rules``: If ``True``, a rejection that does not fail
  the task skips every downstream task except teardowns rather than only the
  direct ones. Default ``False``.

**Accessing the chat UI**: The chat loads as a React plugin on the task
instance page. Use the **HITL Review** extra link on the task instance, or
navigate to
``/dags/{dag_id}/runs/{run_id}/tasks/{task_id}/plugin/hitl-review``.

**Example Dag**

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_operator_agent_hitl_review]
    :end-before: [END howto_operator_agent_hitl_review]

Notify the reviewer
-------------------

Airflow sends no notification when an output is ready, so a reviewer who is not
watching the task's **HITL Review** tab does not know it is waiting. Pass
``hitl_notifiers`` a notifier, or a list of them:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_hitl_notifiers.py
    :language: python
    :start-after: [START howto_agent_hitl_review_notifiers]
    :end-before: [END howto_agent_hitl_review_notifiers]

Any notifier that implements ``notify()`` works here. The operator renders a copy of the
notifier and calls ``notify()`` on it, so a notifier that implements only ``async_notify()``, or
does its work in an overridden ``__call__``, sends nothing. The example's ``LogNotifier`` writes
its message to
the task log, so it runs without a Slack or SMTP connection:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_hitl_notifiers.py
    :language: python
    :start-after: [START howto_agent_hitl_log_notifier]
    :end-before: [END howto_agent_hitl_log_notifier]

The notifiers are called each time an output starts waiting for a review.
Their templates read ``{{ task.subject }}`` and ``{{ task.body }}``. The subject names
the task. The body is the instructions shown on the review's Required Actions form on
Airflow 3.3+. Both are the same every round and neither contains the output. The
example sends
``{{ ti.log_url }}``, a link to the task instance, where the reviewer reads the output.
Set ``[api] base_url`` to the address reviewers open, or the link points at
``localhost:8080``. On Airflow 3.3+, the message appears in the task log just before
the task parks:

.. code-block:: text

    Review the output of task `summarize_with_review`
    Review at http://localhost:8080/dags/example_agent_hitl_review_notifiers/runs/manual__2026-12-01T20%3A23%3A46.226532%2B00%3A00/tasks/summarize_with_review?try_number=1
    Waiting for review of iteration 1.
    Pausing task as AWAITING_INPUT.

On Airflow 3.3+, a *Request changes* sent from the Required Actions page without
feedback leaves the same round waiting and notifies again.

The templates are compiled when the task starts, so one that does not compile, with a
syntax error or in most cases an unknown filter, fails the task before the agent runs.
They are rendered before each output is shown to the reviewer, and one that cannot
render fails the task then. Sending happens after: a notifier that raises there is
logged as ``Notifier <notifier> failed; the request stays open``, the remaining
notifiers still run, and the output still waits for review. On Airflow 3.2.1 and later
each notifier gets 30 seconds. One that has not returned by then is logged and the
review goes on without waiting for it, so a message still being sent may not arrive.
Before 3.2.1 the task waits for the notifier, so set a timeout on the notifier's own
client.

.. _hitl-review-durable:

With durable execution
----------------------

With durable execution (on by default for a task that can retry on Airflow 3.3 and later; see
:doc:`durable_execution`), the first output and every
regeneration are agent runs in the task's journal, so a retry replays them instead of
calling the model and the tools again (on Airflow 3.1 and 3.2, only the first output; see the
end of this section). Each regeneration logs its own ``Durable (...)`` summary line in the task log, after
the first run's.

On Airflow 3.3 and later, each request for changes is also kept in the task state store
beside the journal, with the round it was given in and a digest of the output the reviewer
read. When the task fails after the review has started (a regeneration hits a failing tool
or an unavailable model, or the review times out) the retry replays the first output,
applies the recorded feedback to it without asking, replays each regeneration, and shows
the reviewer the first round nobody has answered yet. The HITL Review tab shows the replayed
rounds with their feedback. The task log has a line for each:

.. code-block:: text

    Applying the feedback given on iteration 1 in an earlier attempt: Mention that Atlas Pro drove most of the growth.

Each regeneration runs under the first run's id with ``-review-<n>`` appended, ``n`` being the
round whose feedback it follows, the same on every attempt, so capabilities that keep state by
run id find it again on a retry.

Feedback applies only to the output it was given on. When a replayed run produces a
different output, for example because a tool that :ref:`runs on every attempt
<durable-tool-opt-out>` returned something new, the reviewer is asked again from that round,
the feedback recorded for later rounds is dropped, and this warning is in the task log:

.. code-block:: text

    The output of iteration 1 is not the one the reviewer asked to change in an earlier attempt, so the reviewer is asked again.

A review that ends in **Reject**, or in ``HITLMaxIterationsError``, fails the task, and the
retry starts the review over: the recorded feedback is dropped, and the model is asked again
for the first output. The tool calls before that answer replay, so the retry does not repeat
their side effects. Without durable execution a retry runs everything again, tools included.
The attempt that ended logs:

.. code-block:: text

    The review ended without an approved output; a retry asks the model again for the first output and starts the review over.

A rejection with ``fail_on_reject=False`` does not fail the task, so it deletes the journal as
an approval does.

When the reviewer approves, the task deletes the journal and the recorded feedback. A clear
that deletes the task's state (:ref:`durable-clear`) starts the agent and the review over.

On Airflow 3.1 and 3.2, where the review polls instead of parking and durable execution
needs ``durable=True``, feedback is not recorded: a retry replays the first output and asks the reviewer about every round again, and each
regeneration after an answer runs again, its model requests and tool calls included.

REST API
--------

The plugin exposes a FastAPI app at ``/hitl-review``. Base URL:

.. code-block:: text

    {AIRFLOW_BASE_URL}/hitl-review

**Common query parameters** (where applicable):

- ``dag_id``: Dag ID.
- ``run_id``: Dag run ID.
- ``task_id``: Task ID.
- ``map_index``: Map index for mapped tasks. Use ``-1`` for non-mapped tasks or index for dynamic mapping.
- ``region_id`` and ``region_index``: Select one loop pass or one mapped slot. Use the ``region_id`` and
  ``region_index`` of the task instance as returned by the public task instance endpoints. Send them
  together; ``region_index`` without ``region_id`` is rejected. Only supported on Airflow 3.4 or later;
  earlier hosts return 400 when either is sent. A task inside a loop addressed without them returns 400,
  and a selection that matches more than one task instance returns 409.

Endpoints
^^^^^^^^^

.. list-table::
   :header-rows: 1
   :widths: 20 20 60

   * - Method
     - Path
     - Description
   * - GET
     - ``/health``
     - Liveness check. Returns ``{"status": "ok"}``.
   * - GET
     - ``/sessions/find``
     - Find the feedback session for a task instance. Returns
       :class:`HITLReviewResponse` or 404 if no session.
   * - POST
     - ``/sessions/feedback``
     - Request changes. Body: ``{"feedback": "..."}``. Session must be
       ``pending_review``. Returns updated session.
   * - POST
     - ``/sessions/approve``
     - Approve the current output. Session must be ``pending_review``.
   * - POST
     - ``/sessions/reject``
     - Reject the output. Session must be ``pending_review``.

Response model: HITLReviewResponse
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: python

    {
        "dag_id": str,
        "run_id": str,
        "task_id": str,
        "status": "pending_review"
        | "changes_requested"
        | "approved"
        | "rejected"
        | "max_iterations_exceeded"
        | "timeout_exceeded",
        "iteration": int,
        "max_iterations": int,
        "prompt": str,
        "current_output": str,
        "conversation": [{"role": "assistant" | "human", "content": str, "iteration": int}],
        "task_completed": bool,
    }

XCom keys and storage
---------------------

All keys use the prefix ``airflow_hitl_review_``.

.. list-table::
   :header-rows: 1
   :widths: 35 15 50

   * - Key
     - Writer
     - Value
   * - ``airflow_hitl_review_agent_session``
     - Worker
     - ``AgentSessionData``: status, iteration, prompt, current_output, and
       ``parked`` (``True`` when the task waits in ``awaiting_input``)
   * - ``airflow_hitl_review_human_action``
     - Plugin
     - ``HumanActionData``: action (approve|reject|changes_requested),
       feedback, iteration
   * - ``airflow_hitl_review_agent_output_1``, ``_2``, …
     - Worker
     - Per-iteration AI output (string or JSON), as ``{"text": ..., "dag_id": ...}``
   * - ``airflow_hitl_review_human_feedback_1``, ``_2``, …
     - Plugin, and the worker when it resumes
     - Per-iteration human feedback text, as ``{"text": ..., "dag_id": ...}``

The plugin reads these XComs through the configured ``[core] xcom_backend``, as the
worker does. A custom backend that keeps values outside the metadata database, such as
``XComObjectStorageBackend`` from the ``common.io`` provider, must therefore also be
installed and configured on the API server, with access to its storage. The plugin
writes its own entries straight to the metadata database, all of them dictionaries, so the
backend must return a dictionary it did not store itself unchanged, as
``XComObjectStorageBackend`` does.

Outputs and feedback are stored as ``{"text": ..., "dag_id": ...}`` rather than as bare
strings because their text comes from the model and the reviewer: a bare string that is a
path under ``xcom_objectstorage_path`` would be opened by the backend on the API server,
with its storage credentials, even when it holds another Dag's XCom. The plugin shows only
the ``text`` of such a dictionary written for the Dag under review. Any other value under
these keys, such as one written before this format, is shown as stored, never what a
reference in it points to. An output or feedback written by an earlier version of the
provider is therefore shown as the reference, not the text, when the backend kept it in its
storage.

Session lifecycle
^^^^^^^^^^^^^^^^^

- **pending_review**: Awaiting human action. Plugin accepts approve, reject,
  or feedback.
- **changes_requested**: Feedback submitted; the worker is regenerating. The
  plugin does not accept new actions until the worker pushes a new output and
  status returns to ``pending_review``.
- **approved** / **rejected**: Terminal. The review has ended.

On Airflow 3.3+ the plugin also refuses (409) an action when the task's request for
the round has already been answered, for example on the Required Actions page. It
also refuses (403) an action from a user that ``hitl_assigned_users`` does not name.

Chat UI
-------

The plugin provides an interactive chat UI that loads in the task instance page.
The UI:

- Fetches session and conversation from the REST API
- Displays the current output and feedback history
- Submits approve, reject, or feedback via POST endpoints
