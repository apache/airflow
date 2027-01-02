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

.. _howto/sandbox:

Sandboxes
=========

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

:class:`~airflow.providers.common.ai.toolsets.sandbox.SandboxToolset` gives an agent a
disposable workspace to run the code it writes. Without one, that code runs on the
Airflow worker: a skill script, a hand-written tool that shells out, or generated glue
in :ref:`code mode <code-mode>` all execute on the host that holds your connections,
your filesystem and your network position, and the code was generated a moment ago
from inputs you do not control.

Use it when a model inside a running task writes code you cannot name in advance, and
that code needs a real shell, a real interpreter or packages: reading a vendor file
nobody has a schema for, pivoting query results with pandas, converting dbt models
between SQL dialects, or reproducing a failing task's traceback. Use something else when:

- **The model only calls operations you can name.** Use
  :class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset` or
  :class:`~airflow.providers.common.ai.toolsets.hook.HookToolset`. They are narrower,
  their results are bounded, and the credential never reaches the model.
- **The model chains tools you registered with a little glue logic.** Use
  :ref:`code mode <code-mode>`. It needs no backend and nothing to provision.
- **The whole task, connections included, has to run off a shared worker.** Use
  ``KubernetesExecutor``. It gives the task its own pod, and model-written code still
  runs in that pod with the task's credentials, so the two combine
  (:ref:`sandbox-boundaries`).
- **You are launching a payload whose image and command are known when it starts.**
  Use ``KubernetesPodOperator``.

.. toctree::
    :titlesonly:
    :maxdepth: 1

    Configure a sandbox <configuration>
    Backends <backends/index>
    Isolation and security <security>

.. _sandbox-quick-start:

Quick start
-----------

The first example runs on Modal. Install the Modal extra, which also installs the Modal
provider, and create a ``modal`` connection with the Modal token id as its login and
the token secret as its password. The backend reads ``modal_default`` unless you pass
``modal_conn_id``; without that connection it uses the worker's own Modal credentials,
as the :ref:`Modal connection page <howto/connection:modal>` describes. Nothing is read
until the first sandbox is created, so a Dag file that constructs the backend parses
without credentials present:

.. code-block:: bash

    pip install 'apache-airflow-providers-common-ai[modal]'
    airflow connections add modal_default --conn-type modal \
        --conn-login "$MODAL_TOKEN_ID" --conn-password "$MODAL_TOKEN_SECRET"

An agent investigating a revenue anomaly. The warehouse is reached through a
:class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset`, so the credential
stays in the task and the model only ever sees rows. The arithmetic happens in a
hosted sandbox with pandas baked into the image, so the sandbox needs no network,
and a bad pivot or a runaway loop costs a small sandbox rather than a worker slot:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_agent_investigation]
    :end-before: [END howto_sandbox_agent_investigation]

Run against a test warehouse with two weeks of daily revenue, in which EMEA web revenue
was seeded to jump on the run date, the task log ends with a summary of the run and the
order of the agent's tool calls. Every ``run_command`` and ``write_file`` ran in the Modal
sandbox; every ``query`` ran in the task:

.. code-block:: text

    LLM run complete: model=claude-sonnet-5, requests=27, tool_calls=27, input_tokens=273753, output_tokens=7137, total_tokens=280890
    LLM run cost: $0.1557896 (USD, best-effort)
    Tool call sequence: list_tables -> get_schema -> get_schema -> query -> write_file -> write_file -> run_command -> run_command -> query -> query -> query -> query -> write_file -> run_command -> query -> query -> query -> query -> run_command -> run_command -> run_command -> run_command -> run_command -> run_command -> run_command -> write_file -> run_command -> final_result

The ``Findings`` the task returned to XCom, with ``summary`` and ``suspected_cause``
shortened here:

.. code-block:: json

    {
      "summary": "Total revenue on 2026-10-05 was $24,864 vs a trailing-7-day average (09-28 to 10-04) of $21,522 — a +15.5% move, exceeding the 10% threshold. Breaking revenue down by region×channel, EMEA/web is the sole driver ...",
      "confidence": "high",
      "suspected_cause": "A step-change in average order value for EMEA/web orders on 2026-10-05 (order count stayed flat at 3, but per-order amount jumped from ~$1,600-$1,733 to $3,040, ~1.75x normal) ...",
      "affected_segments": ["EMEA / web"]
    }

An open-ended investigation can take many model requests. With ``usage_limits`` unset,
pydantic-ai's own default of 50 requests still applies, and a run that needs more fails
the task with ``UsageLimitExceeded: The next request would exceed the request_limit of
50``; one of the two runs of this Dag captured for this page did. Pass ``usage_limits={"request_limit": 100}``, or
a ``cost_limit``, to set the budget yourself.

The same toolset on the local ``sbx`` backend, for developing on a laptop. Here
the agent maps a vendor file whose columns drift onto a staging schema: it writes a
script, runs it, reads the traceback and fixes it. Swapping ``SbxSandboxBackend`` for ``ModalSandboxBackend``
is the only change between this Dag and production:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_agent_local]
    :end-before: [END howto_sandbox_agent_local]

``host_network_policy="deny-all"`` is there because ``sbx`` cannot block egress per
sandbox. Leave it out and the backend refuses to provision the default spec, which
denies all egress, and the task fails
(:ref:`a failed provisioning fails the task <sandbox-lifecycle>`) with:

.. code-block:: text

    airflow.providers.common.ai.sandbox.base.SandboxTerminalError: SandboxSpec asks for no network egress, but this backend cannot enforce that per sandbox and the host policy has not been declared. Run 'sbx policy init deny-all' on the worker host and pass host_network_policy='deny-all', or pass SandboxSpec(block_network=False) to acknowledge that egress is open.

.. _sandbox-placement:

How it works
------------

The toolset moves exactly four tools into the sandbox. Everything else on the agent
stays where the task runs:

.. mermaid::

    flowchart TB
        model["Model provider"]
        db[("Warehouse")]
        subgraph host["Worker host or task pod"]
            subgraph task["Airflow task"]
                loop["Agent loop<br/>message history, LLM credential"]
                other["SQLToolset, HookToolset and every other toolset<br/>connection credentials stay here"]
                client["SandboxToolset<br/>backend credential stays here"]
            end
            sbx["sbx microVM<br/>local development only"]
        end
        remote["Modal, OpenSandbox, OpenShell, Boat or Islo sandbox<br/>run_command, read_file,<br/>write_file, list_directory"]
        model <--> loop
        db <--> other
        loop <--> other
        loop <--> client
        client <--> remote
        client <-.->|"or, on a laptop"| sbx

.. list-table::
   :widths: 25 75
   :header-rows: 1

   * - Tool
     - What it does
   * - ``run_command``
     - Runs a shell command. Pipes, redirection, ``&&`` and globs work. A
       non-zero exit is reported as output, not raised, so the model reads
       ``stderr`` and corrects itself.
   * - ``read_file``
     - Reads a text file, head-first, and reports the next ``offset`` so the
       model can page through a long file.
   * - ``write_file``
     - Writes text to a file, creating parent directories.
   * - ``list_directory``
     - Lists a directory. Directories are shown with a trailing ``/``.

The backend provisions the sandbox on the model's first tool call and tears it down
when the agent run ends. Commands and files the model sends through these four tools
run inside the sandbox, with only what ``SandboxSpec.env`` puts there. No connection,
variable or worker environment variable goes in, and neither does the credential that
provisioned the sandbox. The agent loop, the model calls and every other toolset keep
the task's authority (:ref:`sandbox-security`).

**Whether this grants something new depends on what the agent already had.** An agent
with a skill script or a shell tool already ran generated code on the worker, and this
is where that code should run instead. An agent that only had named database
operations is being granted a general shell for the first time, in a workspace with
less authority than the worker, and you are choosing to grant it.

**With** :ref:`code mode <code-mode>` **on as well**, the three file tools
fold into ``run_code`` as callables the generated code can loop over, and
``run_command`` stays a tool the model calls directly, so a shell command is
written as a shell command rather than quoted inside generated Python. Both paths
reach the same sandbox: there is one per agent run whichever way a call arrives.

.. _sandbox-choose-backend:

Choose a backend
----------------

Six backends ship. Swapping one for another means swapping the backend's constructor;
the tools the model sees stay the same:

.. list-table::
   :widths: 18 32 26 24
   :header-rows: 1

   * - Backend
     - Where the sandbox runs
     - Credential that provisions it
     - Use it for
   * - :doc:`Modal <backends/modal>`
     - Modal's infrastructure (hosted)
     - A ``modal`` connection (``modal_conn_id``)
     - Production, including workers on Kubernetes
   * - :doc:`Islo <backends/islo>`
     - Islo's infrastructure (hosted)
     - ``ISLO_API_KEY``
     - A hosted sandbox, including from workers on Kubernetes
   * - :doc:`Boat <backends/boat>`
     - Boat's infrastructure (hosted)
     - ``boat_conn_id``, or ``BOAT_API_KEY``
     - A hosted sandbox that may have open egress: Boat cannot restrict it
   * - :doc:`OpenSandbox <backends/opensandbox>`
     - Your OpenSandbox server, on Docker or Kubernetes (self-hosted)
     - ``opensandbox_conn_id``, or ``OPEN_SANDBOX_DOMAIN`` and ``OPEN_SANDBOX_API_KEY``
     - Production on infrastructure you run
   * - :doc:`OpenShell <backends/openshell>`
     - Your OpenShell gateway (self-hosted), verified with its Docker driver only
     - The worker's ``openshell`` CLI gateway registration
     - A self-hosted backend on one machine, with no account
   * - :doc:`sbx <backends/sbx>`
     - A Docker Sandboxes microVM on the worker host
     - The host's ``sbx login``
     - Local development only

An ``sbx`` microVM cannot run inside an unprivileged pod, so a worker on Kubernetes
needs one of the other five. How isolation, egress enforcement, command timeouts and
attaching differ between them is on :doc:`backends/index`, and
:ref:`sandbox-byo` covers plugging in a vendor that is not listed.

.. _sandbox-harness:

Use a pydantic-ai harness sandbox
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``pydantic-ai-harness`` has sandboxes of its own. They are pydantic-ai capabilities, so
they go in ``capabilities=`` without a ``SandboxToolset``, next to the capability that
gives the model its tools. ``DockerContainer``, for example, runs the agent's commands in
a container on the worker host, which needs only the ``docker`` CLI and a daemon, not the
KVM support that ``sbx`` needs on Linux. ``pydantic-ai-harness`` is not a required
dependency of this provider, so install it where Dags are parsed and run. Without it, the
example file skips the Dag below, and a Dag of your own that imports ``DockerContainer``
fails with ``ModuleNotFoundError``. Install it with:

.. code-block:: bash

    pip install "pydantic-ai-harness>=0.69.0"

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_harness_import]
    :end-before: [END howto_sandbox_harness_import]

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :dedent: 4
    :start-after: [START howto_sandbox_harness_docker]
    :end-before: [END howto_sandbox_harness_docker]

A container shares the host's kernel, so it isolates less than an ``sbx`` microVM does.

Without ``SandboxToolset``, you give up what it adds for Airflow:

- **Cleanup.** Ending the run does not delete a harness sandbox. It stays until you call
  the capability's ``destroy()`` or a timeout of the provider's removes it, and every
  attempt that creates one, successful ones included, leaves its own behind.
  ``DockerContainer`` has no such timeout, and a failed attempt leaves you no ref to pass
  to ``destroy()``. Its containers carry the label ``ai.pydantic.workspace=true``, so on
  the worker host you can list them and remove one by name:

  .. code-block:: bash

      docker ps --all --filter label=ai.pydantic.workspace=true
      docker rm --force --volumes <container-name>

  ``--volumes`` also removes the container's anonymous volumes; named volumes and bind
  mounts stay. The list holds every such container of that Docker daemon, and it does not
  show which are in use: a leftover keeps running just like one that is needed. A
  container can belong to a running task, to a run waiting for tool approval or HITL
  review, or to a conversation a later run continues from ``message_history``. Check when
  it was created, and remove it only when none of these can still need it. A run that
  comes back for a removed container fails with ``WorkspaceUnavailableError`` when it next
  uses the sandbox.
- **Network refusals.** A ``SandboxSpec`` blocks egress by default, and a backend that cannot
  enforce that refuses to run. ``DockerContainer`` and ``E2BSandbox``, among others, leave the
  network open unless you pass ``allow_internet_access=False``, and an open
  ``DockerContainer`` reaches the worker's local network too.
- **Airflow connections.** Harness sandboxes take their credentials from a client object
  or the worker's environment, not from a connection ID.
- **Exports and attaching.** There is no ``exports``, and no ``attach_to``: nothing renders
  the sandbox ID an upstream task returned, or checks which task the sandbox belongs to.

For durable execution, ``durable=True`` is refused with a capability that creates a sandbox
for each run, and the default leaves durable execution off (:ref:`durable-not-journaled`).
A capability is not refused when the last response in
``message_history`` names an existing sandbox, which the run continues in; a ``SandboxToolset``
is refused whatever the history holds. ``durable=True`` refuses such a capability when the task
runs rather than when the Dag loads if ``message_history`` is set, a templated
``agent_params`` holds the capability, or its ``get_workspace()``, or that of a capability
asked before it, raises while the Dag loads. Tool metadata does not
change this: it holds even when every tool that uses the sandbox has ``{"airflow": False}``.
The operator does not see a sandbox declared in an agent spec file, so durable execution stays
on for it (:ref:`durable-not-journaled`).

A capability that attaches to an existing sandbox by id, such as ``ModalSandbox`` with its
deprecated ``sandbox_id=``, keeps durable execution on: a retry reaches the same sandbox, so
the files the failed attempt wrote are still there. A ``SandboxToolset`` is refused even when
it is attached: its ``run_command`` description can say how much of the sandbox's lifetime is
left, so a retry can send a request that differs from the recorded one, and the steps then
run again in the sandbox they already changed.

``enable_hitl_review=True`` is allowed, because the saved conversation names the sandbox and
a regeneration continues in it. Tool approval resumes in that sandbox the same way
(:doc:`/tool_approval`). For both, the sandbox has to outlast the wait and be reachable from
the worker that resumes the task, which can be another host than the one a
``DockerContainer`` runs on. If it is not, the task fails with ``WorkspaceUnavailableError``
when the resumed run next uses the sandbox.

The harness also has an ``OpenSandbox`` capability for the same server as
:doc:`OpenSandboxBackend <backends/opensandbox>`. Its ``allow_internet_access=False`` asks the
server for deny-all egress but does not read the policy back, so a server that does not enforce
it goes unnoticed; ``OpenSandboxBackend`` checks the enforced policy and destroys the sandbox
if it is not the one requested. Choose the backend when the network rule matters.

.. _sandbox-limitations:

When to choose it
-----------------

**Choose it when** the work is running code the model wrote, rather than calling a tool
you picked in advance; the opening of this page lists what to use instead.

**What it cannot do**

- **It does not contain the agent.** Pairing it with a credential-bearing toolset
  on the same agent leaves that credential within reach of a steered model
  (:ref:`sandbox-security`).
- **Nothing survives the run** in a sandbox the toolset provisions itself, including
  across task retries. On Modal, a task can provision a sandbox for the agent to attach
  to, and that one does (:ref:`sandbox-attach`).
- **A file the agent built leaves through** ``exports`` **or a task**, never through
  the model's context, which is text-only and capped (:ref:`sandbox-results`).
- **A credential comes in through** ``SandboxSpec.env``. ``AgentOperator`` renders
  the values in a directly supplied spec that contain Jinja markers at run time. A function
  passed as ``spec`` (:ref:`sandbox-callable-spec`) or a task that provisions a sandbox for attachment can
  read the connection itself. Anything injected is readable by the model
  (:ref:`sandbox-credentials`).
- **It cannot be combined with durable execution.** ``durable=True`` raises, and by
  default the operator turns durable execution off for that task and logs why. HITL
  review and per-tool approval work only when the toolset is attached to a sandbox
  another task created with ``attach_to`` (:ref:`sandbox-lifecycle`).
- **A run that outlives its sandbox's lifetime fails the task**: ``sandbox_timeout``,
  or ``ttl_seconds`` on Boat (:ref:`sandbox-lifecycle`).
- **A backend refuses a network rule it cannot enforce.** It raises rather than
  provisioning a looser sandbox, so the same
  ``SandboxSpec`` can work on one backend and be refused on another
  (:ref:`sandbox-backend-differences`).
- **A failed teardown is logged, not raised**, so a teardown blip cannot fail a
  finished run; reclaiming the sandbox is then the backend's lifetime or an
  operator's sweep (:ref:`sandbox-cost`).

**A real example.** ``example_sandbox_toolset.py`` in this provider's example Dags
has the two agents in the quick start, a ``@task`` producing a file through a
sandbox, an agent attaching to a task-owned sandbox, an agent exporting a file, and the
harness ``DockerContainer`` agent above.
Each backend also has a system test, ``example_sandbox_toolset_<backend>.py``, that runs
against the real service and is reachable from the System Tests entry in the sidebar.

**Credentials and where it runs.** Only what ``SandboxSpec.env`` names enters the
sandbox; the backend table above lists each backend's provisioning credential and where
its sandbox runs. Its tools run one at a time (``sequential=True``), so a slow command
holds up the model's other tool calls in that step (:ref:`toolset-call-barriers`).

.. _sandbox-other-frameworks:

With another agent framework
----------------------------

A Strands, Google ADK or OpenAI Agents SDK agent, or a loop on the Anthropic SDK's tool
runner, can use the same sandbox through its adapter (see :doc:`../frameworks/index`). Outside a
Pydantic AI run nothing ends the run for the toolset, so the task owns the sandbox's
life: open the toolset with ``with`` (or ``async with``) around the agent, and the
sandbox it provisions is destroyed when the block ends, however the agent finishes:

.. code-block:: python

    from strands import Agent

    from airflow.providers.common.ai.sandbox.modal import ModalSandboxBackend
    from airflow.providers.common.ai.tools.strands import AirflowTools
    from airflow.providers.common.ai.toolsets import SandboxToolset, SQLToolset
    from airflow.sdk import task

    warehouse = SQLToolset("warehouse", allowed_tables=["ledger"])


    @task
    def reconcile() -> str:
        with SandboxToolset(ModalSandboxBackend()) as sandbox:
            agent = Agent(plugins=[AirflowTools(warehouse, sandbox)])
            return str(agent("Reconcile the September ledger against the warehouse."))

A tool call made before the block or after it raises ``SandboxTerminalError`` saying
the toolset is not open and must be used inside ``with sandbox:`` or
``async with sandbox:``, rather than provisioning a sandbox nothing would destroy. The toolset's own error rules hold as well: a command
that fails is output the model reads, and a sandbox that cannot be provisioned ends the
agent run so the task fails.
