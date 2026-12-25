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

.. _code-mode:

Code mode
=========

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

Pass pydantic-ai-harness's ``CodeMode`` capability in ``capabilities=`` (see
:ref:`capabilities`) to collapse the
agent's tools into a single ``run_code`` tool powered by the
`Monty <https://github.com/pydantic/monty>`__ sandbox. Instead of one model round-trip per tool call, the model
writes a single Python snippet that calls the tools as functions -- with loops,
conditionals, and ``asyncio.gather`` -- in one turn. For multi-tool workflows
this cuts round-trips and token use.

The generated code runs in Monty's deny-by-default sandbox: it cannot read the
filesystem, the network, or environment variables. It can only call the tools
you registered. Code mode therefore does not widen what the agent can reach --
the tools it calls still run in the worker -- it only changes how the model
invokes them. See :doc:`agent_security` for the tool
boundary.

When to use it
--------------

Code mode pays off for **orchestration-heavy, computation-light** workflows:
calling several tools, looping over their results, filtering, and combining them.
Collapsing many sequential tool calls into one turn is where the round-trip and
token savings come from -- the example below answers a per-customer question in a
single ``run_code`` block instead of one model round-trip per customer.

It is **not a general-purpose code runtime**. The generated code is only the glue
between tool calls; every real capability must come from a tool. Monty runs a
subset of Python and **cannot import third-party libraries** (pandas, numpy,
requests, boto3, ...) and has no filesystem or network access. If a task needs to
crunch data inline with a library, you have two options, both better than code
mode:

- **Push the work into a tool.** Do the aggregation in SQL (``SQLToolset``), or
  expose a hook method that returns the processed result (``HookToolset``). The
  tool runs in the full worker environment with all its dependencies, and code
  mode just orchestrates it.
- **Give the agent a real environment**, with
  :class:`~airflow.providers.common.ai.toolsets.sandbox.SandboxToolset`. It hands
  the model a shell and a filesystem in a disposable sandbox off the worker, so
  third-party packages, a real interpreter and installed binaries are all
  available. It costs a sandbox per run and a second or so to provision, against
  well under a millisecond for Monty, so reach for it when inline library code is
  genuinely required rather than by default. See :doc:`sandbox/index` for the
  backends and their limitations.

The two are not exclusive: ``CodeMode`` and a ``SandboxToolset`` can be
enabled together, and the file tools fold into ``run_code`` while ``run_command``
stays a tool of its own.

Requires the ``code-mode`` extra::

    pip install "apache-airflow-providers-common-ai[code-mode]"

and the import ``from pydantic_ai_harness import CodeMode`` in the Dag file.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent.py
    :language: python
    :start-after: [START howto_operator_agent_code_mode]
    :end-before: [END howto_operator_agent_code_mode]

``CodeMode`` takes its own arguments; see the
`pydantic-ai-harness code mode docs <https://ai.pydantic.dev/harness/code-mode/>`__. The one
you are most likely to need is ``max_tool_calls``: each ``run_code`` snippet may make at most
that many nested tool calls, 100 by default. A snippet that asks for more fails, the calls it
already made are not undone, and the model has to split the work across several snippets. If the
agent fans out over a list, for example one tool call per row or per file, set it above the
largest list you expect.

With durable execution (on by default for a task that can retry on Airflow 3.3 and later; see
:doc:`durable_execution`), a retry runs each ``run_code`` snippet again and replays the tool
calls it makes, and ``eager`` and ``speculate`` are off; see :ref:`durable-code-mode`.
Code mode turns off :doc:`tool_approval`. A tool that needs
approval and is called from ``run_code`` does not run: the model gets an error back and may
carry on without it, so the task can still succeed. To keep such a tool out of ``run_code``,
list the other tools in ``CodeMode(tools=[...])``; called directly, it fails the task.

These errors fail the task when a tool called from ``run_code`` raises them, even if the snippet
catches them, as they do when the model calls the tool directly:

- ``SQLToolsetConnectionError``: a ``SQLToolset`` cannot reach its database.
- ``SandboxTerminalError``: the sandbox of a ``SandboxToolset`` is unusable.
- Any exception a ``HookToolset`` hook raises, other than one that tells pydantic-ai what to do,
  such as ``ModelRetry``.
- Any exception ``HttpToolset`` raises because it could not get or read a response, such as a
  connection error, a timeout, or a connection that does not exist. A response with an error
  status goes back to the model.
- Any exception the agent call of a ``ManagedAgentToolset``, or of another
  ``BaseManagedAgentToolset`` subclass, raises, including ``ManagedAgentInvocationError`` and a
  connection error. Exceptions that tell pydantic-ai what to do are not among them, so a rejected
  request that ``ManagedAgentToolset`` turns into ``ModelRetry`` goes back to the model.
- ``AirflowFailException``, from any tool. The task fails without retrying.
- An exception of your own that subclasses
  ``airflow.providers.common.ai.exceptions.AttemptFailingError``.

For all of these but ``AirflowFailException``, Airflow's ``retries`` apply, and with durable
execution the retry runs the failed call again. Any other exception goes back to the model as an
error to work around, so the task can still succeed. When several tools fail and one of them
raised ``AirflowFailException``, the task fails without retrying.

Tools the snippet calls after such an error do not run, though calls already under way, such as
under ``asyncio.gather``, are not held back. A call that ``eager`` or ``speculate`` starts while
the model is still writing counts even if the snippet never uses its result or never runs, for
example because the model sent invalid arguments with it. All this applies to ``AgentOperator``,
``@task.agent`` and any agent built with ``PydanticAIHook.create_agent``; an agent you build with
``Agent(...)`` needs ``AttemptFailureCapability`` for it (see :doc:`frameworks/pydantic_ai`).

A capability of the agent can recover such a call by running it again from
``wrap_tool_execute``: if that run succeeds before ``run_code`` ends, the error no longer fails
the task. It can also recover the call from ``on_tool_execute_error``, without running the tool
again, by returning a value, or raising ``ModelRetry`` or a new exception that is not in the list
above; raising the error it was handed again does not recover it. This holds as long as
pydantic-ai runs that hook inside ``wrap_tool_execute``, as 2.78.0 does. A capability that only
returns another value or raises ``ModelRetry`` from ``wrap_tool_execute``, without running the
tool again, does not recover it, and the task still fails. A tool that was skipped because of the
error fails the task too, unless it is run again, still before ``run_code`` ends, once every call
that failed is recovered.

Importing ``CodeMode`` in the Dag file loads pydantic-ai-harness and Monty each time the file is
parsed. Keep code mode agents in their own Dag file if the rest of the file does not need them.

.. note::

    pydantic-ai-harness is pre-1.0. The ``code-mode`` extra is opt-in so its dependency churn
    never affects the base provider install.
