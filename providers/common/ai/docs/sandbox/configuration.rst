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

Configure a sandbox
===================

.. meta::
    :description: Configure what a sandbox is provisioned with (network, environment, credentials), get results out of it, share one between tasks, and how it behaves on failure, retry and cleanup.

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

A :class:`~airflow.providers.common.ai.toolsets.sandbox.SandboxToolset` gives an agent
a sandbox with no network access and none of Airflow's credentials, and deletes it
when the agent run ends. To change that:

- To let the sandbox reach the network or give it environment variables, pass a
  :class:`~airflow.providers.common.ai.sandbox.SandboxSpec`
  (:ref:`sandbox-configuring`, :ref:`sandbox-credentials`).
- To choose where it runs, its image and its size, configure the backend
  (:doc:`backends/index`).
- To keep a file the agent wrote, copy it to object storage before the sandbox is
  deleted with ``exports`` (:ref:`sandbox-results`).
- To keep the sandbox itself after the run, for a later task or a review, create it in
  a task and pass it to the agent with ``attach_to`` (:ref:`sandbox-attach`).

If the Dag already knows which commands to run, you don't need an agent: drive the
backend from a ``@task`` (:ref:`sandbox-results`).

.. _sandbox-configuring:

Control network access
----------------------

A sandbox has no outbound network by default, including DNS, and the model is told
so in the ``run_command`` tool description:

.. code-block:: text

    This sandbox has NO network access, including DNS, so installing packages or
    downloading anything will fail. Work with what the image already has.

To let it reach specific hosts, list them in ``allow_egress_to``. On Modal a hostname
list has to be accepted explicitly, for reasons below:

.. code-block:: python

    from airflow.providers.common.ai.sandbox import ModalSandboxBackend, SandboxSpec
    from airflow.providers.common.ai.toolsets import SandboxToolset

    SandboxToolset(
        ModalSandboxBackend(egress_enforcement="sni"),
        spec=SandboxSpec(allow_egress_to=["pypi.org", "files.pythonhosted.org"]),
    )

``allow_egress_to_cidrs`` lists IPv4 ranges instead. Both lists narrow the default
``block_network=True``, so don't combine them with ``block_network=False``, which
opens outbound access. Backends differ in what they can enforce:

.. list-table::
   :header-rows: 1
   :widths: 14 22 24 20 20

   * - Backend
     - Default (no network)
     - ``allow_egress_to``
     - ``allow_egress_to_cidrs``
     - ``block_network=False``
   * - Modal
     - Yes
     - With ``egress_enforcement="sni"``
     - Yes, any port
     - Yes; metadata endpoint and private ranges stay blocked
   * - ``sbx``
     - With ``host_network_policy="deny-all"``
     - With ``host_network_policy="deny-all"``
     - No
     - Yes; egress is whatever the host policy allows
   * - OpenSandbox
     - Yes, if the egress sidecar runs in ``dns+nft`` mode
     - Yes, same condition
     - No
     - Yes
   * - OpenShell
     - Yes
     - Yes, port 443 only
     - No
     - No
   * - Boat
     - No
     - No
     - No
     - Yes
   * - Islo
     - Yes
     - No
     - No
     - Yes

A setting the backend cannot enforce fails the task on the agent's first tool call,
when the toolset creates the sandbox, and the message says what to change. A bare
``SandboxSpec()`` on ``sbx``, where egress is a host-wide policy the backend cannot
see, fails without ``host_network_policy="deny-all"``:

.. code-block:: text

    SandboxTerminalError: SandboxSpec asks for no network egress, but this backend
    cannot enforce that per sandbox and the host policy has not been declared. Run
    'sbx policy init deny-all' on the worker host and pass
    host_network_policy='deny-all', or pass SandboxSpec(block_network=False) to
    acknowledge that egress is open.

Modal checks a hostname list against the name in the TLS handshake. That lets TLS on
port 443 through to listed hosts, but DNS stays open for every name, and a host that
shares a TLS endpoint with a listed one can be reached. Without
``egress_enforcement="sni"`` the backend refuses the list and says so:

.. code-block:: text

    SandboxTerminalError: SandboxSpec names a hostname allowlist, which Modal can only
    enforce by matching the TLS SNI: it allows TLS on port 443 to those hosts, but
    leaves DNS open for every hostname and cannot stop a host that shares a TLS
    endpoint with an allowed one from being reached. Pass
    ModalSandboxBackend(egress_enforcement='sni') to accept that, use
    allow_egress_to_cidrs for a destination with a fixed address, which Modal
    enforces at the address layer, or use SandboxSpec(block_network=True) with no
    allowlist, which Modal enforces exactly and which also blocks DNS.

What each backend enforces, and how, is under
:ref:`Modal <sandbox-backend-modal>`, :ref:`OpenSandbox <sandbox-backend-opensandbox>`,
:ref:`OpenShell <sandbox-backend-openshell>`, :ref:`Boat <sandbox-backend-boat>`,
:ref:`Islo <sandbox-backend-islo>` and :ref:`sbx <sandbox-backend-sbx>`.

Install packages
----------------

With no network, ``pip install`` inside the sandbox retries five times on
``Temporary failure in name resolution`` and then returns to the model:

.. code-block:: text

    [stderr]
    WARNING: Retrying (Retry(total=4, ...)) after connection broken by ...: Temporary failure in name resolution')': /simple/requests/
    ...
    ERROR: Could not find a version that satisfies the requirement requests (from versions: none)
    ERROR: No matching distribution found for requests
    [exit code: 1]

Install what the agent needs into the image instead:

.. code-block:: python

    import modal

    ModalSandboxBackend(
        image=modal.Image.from_registry("python:3.12-slim").pip_install("pandas", "pyarrow"),
    )

Then say in the agent's instructions which packages it has. The tool description
tells the model whether it has network access, but not what the image contains.

On a backend that supports hostname lists (see the table), you can allow ``pypi.org``
and ``files.pythonhosted.org`` instead, as in the example above; on Modal, only if the
hostname-list caveats are acceptable.

.. _sandbox-timeouts:

Size the sandbox and its timeouts
---------------------------------

Size the sandbox on the backend. A Modal sandbox without ``cpu`` requests 0.125 of a
CPU core, so set ``cpu`` for real work. Modal treats ``memory`` as a request: code in
the sandbox can allocate more. Other backends size differently; see
:ref:`sandbox-backend-differences`.

A command gets 60 seconds (``default_command_timeout``) unless the model asks for
more, and never more than ``max_command_timeout`` (300 seconds).

The sandbox itself is deleted when the backend's lifetime runs out: ``sandbox_timeout``
on Modal, 3600 seconds by default. The clock runs while the model thinks between tool
calls, so set it for the whole agent run.

Modal's ``idle_timeout`` is off by default. The model generating its next step looks
idle to Modal, and the next tool call after an idle reclaim reaches a sandbox that is
gone, which fails the task.

Give two sandboxes to one agent
-------------------------------

Tool names must be unique within an agent. Two ``SandboxToolset`` instances both
define ``run_command``, so the second needs a ``tool_prefix``:

.. code-block:: python

    toolsets = [
        SandboxToolset(
            SbxSandboxBackend(image="python:3.12-slim", host_network_policy="deny-all"),
            tool_prefix="py",
        ),
        SandboxToolset(
            SbxSandboxBackend(image="node:22-slim", host_network_policy="deny-all"),
            tool_prefix="node",
        ),
    ]

Without it, the run fails on the first model request with:

.. code-block:: text

    UserError: SandboxToolset 'sandbox-sbx' defines a tool whose name conflicts with
    existing tool from SandboxToolset 'sandbox-sbx': 'run_command'. Rename the tool or
    wrap the toolset in a `PrefixedToolset` to avoid name conflicts.

Tell the model in its instructions which sandbox is for what.

.. _sandbox-credentials:

Give code in the sandbox a credential
-------------------------------------

Nothing from Airflow reaches the sandbox unless you put it in ``SandboxSpec.env``: no
connection, variable or worker environment variable. The credential that creates
the sandbox, such as your Modal token, stays in the task.

.. warning::

    The model can read anything in ``env``. Code it writes can print the environment,
    and tool results go into the model's context, from where they can reach the
    agent's output and any traces you record. Tool output is passed through Airflow's
    secret masker, which hides values Airflow knows are secrets, but not an encoded
    or altered copy. Give the sandbox a credential scoped to this one job, or none.

If the model only needs to query a system, not hold its key, use a
:class:`~airflow.providers.common.ai.toolsets.sql.SQLToolset` or
:class:`~airflow.providers.common.ai.toolsets.hook.HookToolset`. They run the hook in
the task and return only the result.

A value in ``SandboxSpec.env`` that contains ``{{``, ``{%`` or ``{#`` is a Jinja template
that ``AgentOperator`` renders when the task runs, on the worker, at the same time as
``attach_to``. A secret from a connection or a parameter is read then, not when the Dag
file is parsed. Any other value is passed to the sandbox as written, so ``"8080"`` and
``""`` stay as they are. This is for a
sandbox the toolset provisions itself, so it works with every backend, including those
that cannot be attached to; an attached toolset takes no spec. In this example, on
``sbx``, the sandbox reaches only the API's hostname. ``sbx`` writes ``env`` to a file
inside the sandbox that every process in it can read, so give it a credential scoped to
this one job:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_spec_env_template]
    :end-before: [END howto_sandbox_spec_env_template]

These templates apply to a ``SandboxSpec`` passed directly. Only the values are
rendered. Keys and the other ``SandboxSpec`` fields are used as written, and the
rendered values are not stored with the task's rendered fields. A literal value that
has to contain one of the three markers is written with ``{% raw %}...{% endraw %}``. The
markers are Jinja's default delimiters: on a Dag whose ``jinja_environment_kwargs`` change
them, an ``env`` value is still checked for ``{{``, ``{%`` and ``{#``, so a value written
with the custom delimiters is not treated as a template.

``AgentOperator`` renders only a toolset in ``toolsets`` (also behind ``.prefixed()`` or
``.filtered()``) or one in a top-level ``Toolset`` capability. A ``SandboxToolset`` that
any other capability contributes, such as one inside a wrapper capability, is refused when
the Dag loads if its ``env`` has a template or its ``spec`` is a function: it would reach
the sandbox without being rendered, with ``{{ conn.my_api.password }}`` as the text of the
credential.
The error names the capability and the ``env`` keys. Move the toolset to ``toolsets`` or a
top-level ``Toolset`` capability. A toolset in such a capability whose ``env`` has no
templates and whose ``spec`` is a ``SandboxSpec`` is accepted.
This check cannot see a capability whose ``get_toolset()`` raises when the Dag loads, such as
one that needs the run context to build its toolset. The Dag loads, a warning names the
capability, and a template in the ``env`` of a ``SandboxToolset`` it contributes is not
rendered: it reaches the sandbox as text.

What a template renders to: always text, whether or not the Dag sets
``render_template_as_native_obj``. The value is rendered with the Dag's own Jinja settings
(``jinja_environment_kwargs``, ``user_defined_filters`` and ``user_defined_macros``), except
a ``finalize`` set in ``jinja_environment_kwargs``: it does not apply to ``env`` values,
because they use their own ``finalize`` to refuse ``None``. The result is
never read back as a Python object, so ``{{ '0x1F' }}``, ``{{ '1_000' }}`` and ``{{ 1 }}``
reach the sandbox as ``0x1F``, ``1_000`` and ``1``. A template that outputs nothing, such as
``{% if false %}x{% endif %}``, gives an empty string, and ``{{ 'None' }}`` gives the text
``None``. An expression in the value that evaluates to ``None``, such as the password of a
connection that has none, fails the task before the sandbox is created, with an error that
names the ``env`` key and no value. The check covers an expression that is a ``{{ }}`` of
its own, so ``Bearer {{ conn.my_api.password }}`` is refused. It does not cover one that is
combined with other values inside a single ``{{ }}``: Jinja turns ``None`` into the text
``None`` before the check sees it, so ``{{ 'Bearer ' ~ conn.my_api.password }}`` renders
``Bearer None`` and ``{{ [user, password] | join(':') }}`` renders ``user:None``. Put the
expression in its own ``{{ }}``, as in ``Bearer {{ conn.my_api.password }}``, so that a
missing value is refused. Write ``{{ conn.my_api.password or '' }}`` only when an empty value
is acceptable: a connection without a password then gives ``Bearer `` and no error.
``{{ value | default('') }}`` does not turn ``None`` into an empty string,
because ``default`` replaces only an undefined name, not ``None``; to get an empty string
write ``{{ value | default('', true) }}`` or ``{{ value or '' }}``. A
template Jinja cannot parse fails the task the same way, naming the key. Where you can, use the
secret in a task to fetch the data, write the data into the sandbox, and give the
sandbox no secret at all.

Without an agent, there is no need for a toolset. In a ``@task``, create the sandbox
with the spec yourself. In outline:

.. code-block:: python

    @task
    def run_with_credential():
        from airflow.providers.common.ai.sandbox import ModalSandboxBackend, SandboxSpec
        from airflow.providers.common.compat.sdk import BaseHook

        token = BaseHook.get_connection("my_api").password
        backend = ModalSandboxBackend()
        sandbox = backend.create(
            spec=SandboxSpec(env={"API_TOKEN": token}, allow_egress_to_cidrs=["203.0.113.10/32"])
        )
        try:
            ...  # write_file, run_command, read_file
        finally:
            backend.destroy(sandbox)

.. _sandbox-callable-spec:

Choose the spec at run time
---------------------------

When a field other than an environment value has to depend on the run, such as the
host the sandbox may reach chosen by a parameter, pass a function as ``spec`` instead of a
``SandboxSpec``. ``AgentOperator`` calls it when the task runs, on the worker, with the
task context as its only argument, and provisions the sandbox with the
``SandboxSpec`` it returns. This works with every backend, including those that cannot
be attached to:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_spec_callable]
    :end-before: [END howto_sandbox_spec_callable]

A param can be overridden when the Dag is triggered (unless ``core.dag_run_conf_overrides_params`` is
``False``), so whoever triggers the Dag chooses the sandbox's allowlist. Restrict a param that decides
the network policy, as the example does with ``enum``.

On ``sbx`` the allowlist narrows a host policy that is already ``deny-all``, so declare
``host_network_policy="deny-all"``, the same as for a ``SandboxSpec`` given directly.
Without it, a function returning a spec with ``allow_egress_to`` or
``block_network=True`` fails the task before anything is created. ``sbx`` has no
per-sandbox ``block_network``, so returning ``block_network=False`` on a ``deny-all``
host does not open the network: the sandbox stays offline, while the model is still told
it has outbound network access and may spend turns on commands that fail.

The function can read anything the context holds, including a connection. Here, on
OpenSandbox, it hands the sandbox a credential and lets it reach only the API's
hostname:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_spec_callable_credential]
    :end-before: [END howto_sandbox_spec_callable_credential]

Use a function for ``spec`` when only the sandbox's own settings depend on the run.
The operator still sees the ``SandboxToolset`` when the Dag loads, so the checks
that ``durable`` and ``enable_hitl_review`` make on a sandbox apply to it. Use
``Toolset(factory)`` when more than the spec, such as the backend or the toolset itself,
has to be chosen per run: the operator cannot look inside a toolset built when the run
starts, so those checks do not see it, and it does not render its ``env`` either, so a
``{{ ... }}`` there reaches the sandbox as text without an error. Build the value
yourself inside the factory.

How it behaves:

- The function is called once per task attempt, when the task is rendered on the worker,
  never when the Dag file is parsed. A retry calls it again. Mapped task instances each
  call it with their own context.
- The ``env`` it returns is used as is. It is not rendered as a Jinja template, so a
  value that contains ``{{`` reaches the sandbox unchanged.
- The ``env`` keys and values must be strings, as for a ``SandboxSpec`` given directly
  (see below).
- It must return a ``SandboxSpec`` without an ``owner``. A result that is not a
  ``SandboxSpec`` fails the task with an error naming the function and the type it
  returned; a spec with an ``owner`` is refused.
- A backend that cannot enforce a field of the returned spec still refuses it when the
  toolset provisions the sandbox, before anything is created. The exception is a network
  policy that the backend can only check on the sandbox it has created: OpenSandbox and
  OpenShell create the sandbox, with ``env`` already sent, then read the enforced policy
  back and destroy the sandbox if it differs from the one requested.
- The task log records the network policy the function chose (``block_network``,
  ``allow_egress_to``, ``allow_egress_to_cidrs``), never ``env``.
- A function cannot be combined with ``attach_to``. Only ``AgentOperator`` calls it, and
  only for a toolset in ``toolsets`` or in a top-level ``Toolset`` capability. A toolset
  inside a wrapper capability is refused when the Dag loads, and one inside a capability
  that is itself built by a function fails the run with an error saying the function was
  not called.

Whichever way you pass the spec, ``env`` keys and values must be strings. The result of a
template is converted as described above; a function has to return strings itself, so
convert them with ``str()``. A value a function leaves as ``None``, such as the password
of a connection that has none, counts too. ``SandboxToolset`` refuses anything
else before creating the sandbox, with an error naming the keys and never the values.
An empty string is passed through as it is. In a task that creates the sandbox itself,
Modal makes the same refusal:

.. code-block:: text

    SandboxTerminalError: SandboxSpec.env must map strings to strings; these entries
    do not: ['PORT']. Convert the value at the Dag level, e.g. str(port), so what
    reaches the sandbox is what you meant.

.. _sandbox-results:

Get a file out
--------------

The agent's answer reaches XCom through ``output_type``, like any other agent output.
A file the agent builds cannot come back that way: ``read_file`` returns text, so a
parquet file or an image is corrupted, and the model sees at most 50 KiB of any file
(``max_output_bytes``).

Name the file in ``exports`` instead, with where it should go. When the run ends, the
toolset copies it out of the sandbox and then deletes the sandbox. The copy streams
through the worker, so neither the model's context nor XCom carries the file:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_agent_export]
    :end-before: [END howto_sandbox_agent_export]

With ``ModalSandboxBackend()`` in place of ``sbx``, the ``normalize`` task log shows
the export, and ``load`` returns ``3``:

.. code-block:: text

    Exported staging.csv from sandbox sb-01M5ZKK8AJR1PG8Z6012AZW7S4 (172B)
    Published file:///tmp/airflow-sandbox-example/manual__2026-10-27T21:17:09.931899+00:00/staging.csv

The destination is templated, so each run writes its own file. It can be anything
:class:`~airflow.sdk.ObjectStoragePath` opens, with credentials from
``export_conn_id``. Files up to ``max_export_bytes`` (1 GiB) are copied.

Each file is first copied to a ``.partial`` name next to its destination. If a named
file is missing, is not a regular file, is over the limit, or cannot be copied, the
task fails and no destination changes. Only when every copy has succeeded are the
files moved into place; if a move fails, the task fails and the error lists the files
already in place. A run with no sandbox left at the end, because it never called a
tool or a timeout deleted the sandbox, fails with:

.. code-block:: text

    SandboxTerminalError: The run ended with no sandbox standing, so none of the files it was to export exist: 'staging.csv'.

A run that fails exports nothing, so a downstream task with
``trigger_rule=TriggerRule.ALL_DONE`` may find a file from an earlier try.

When the Dag already knows the job, skip the agent. A ``@task`` writes the input in
with ``write_file``, runs the command, and reads the result out with ``read_file``
under a byte limit you choose. The full Dag is ``example_sandbox_task_artifact`` in
``example_sandbox_toolset.py``:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_task_artifact]
    :end-before: [END howto_sandbox_task_artifact]

.. _sandbox-attach:

Share a sandbox between tasks
-----------------------------

A sandbox the toolset creates is deleted when the agent run ends. Create the sandbox
in a task instead, and pass its handle to the agent with ``attach_to``, when you need
to:

- keep the files after a failed run;
- let a second run, such as :ref:`HITL review <howto:hitl_review>`, see the first
  run's files;
- do work in the sandbox before the agent runs, or after it ends, such as loading
  input or computing the result yourself (this needs a backend that can be attached to,
  such as Modal). To choose ``block_network`` or another field from a param, you do not
  need this: :ref:`pass a function as spec <sandbox-callable-spec>`.

``SandboxToolset`` has no hook that runs on create or before destroy, and ``exports``
cannot be combined with ``attach_to``. With ``attach_to`` the sandbox is yours, so you
read the result out yourself, in a task after the agent.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_attach]
    :end-before: [END howto_sandbox_attach]

``provision`` returns the sandbox's id, and the ``analyse`` task log shows the toolset
attaching to it with the time left:

.. code-block:: text

    Attached to sandbox sb-01M5ZKXF2HPVDBYY77EFZVQZBG on backend modal as example_sandbox_attach/manual__2026-10-27T21:22:55.304167+00:00/analyse; 1795s of its lifetime remain

``provision`` creates the sandbox, stamps it with its Dag run as the owner, and writes
the input in. ``analyse`` attaches, and the toolset leaves the sandbox running when
the run ends. ``collect`` runs whatever happened to the agent, reads the report out
and deletes the sandbox.

Only Modal supports this. On any other backend, ``attach_to`` fails when the Dag is
parsed:

.. code-block:: text

    ValueError: attach_to needs a backend that can find a sandbox from another task,
    and 'sbx' cannot: it is not an AttachableSandboxBackend. Drop attach_to and let the
    toolset provision its own sandbox, or provision on a backend that can be attached
    to, such as ModalSandboxBackend.

The toolset attaches only to a sandbox whose owner matches. By default that is the
Dag run the agent task is in, which is what ``dag_run_owner(context)`` returns in the
provisioning task. Pass ``owner=`` to the toolset if you provisioned under a different
name. Anyone holding the same Modal credential can still change the owner tag or use
the sandbox directly, so this catches a wrong handle, not a hostile Dag author.

While an agent run is attached, other tasks, other Dag runs and other map indexes are
refused; the same task retrying is let in, so a retry finds the earlier attempt's
files. The check writes a holder tag and reads it back, which is not a lock, so give
each task that needs its own workspace its own sandbox rather than relying on it.

The sandbox lives for the provisioning backend's ``sandbox_timeout``, counted from
``provision`` through every gap between tasks and any review wait. Leave
``idle_timeout`` unset there; the backend refuses an owner when it is set:

.. code-block:: text

    SandboxTerminalError: SandboxSpec names an owner, so another task will attach to
    this sandbox later, but this backend has idle_timeout=300, which would reclaim it
    while it waits between tasks. Leave idle_timeout unset on the backend that
    provisions a sandbox for attaching, and size sandbox_timeout to cover the wait.

The toolset never deletes an attached sandbox, so give the task that does a
``trigger_rule=TriggerRule.ALL_DONE``. If it reads the file and then fails to delete
the sandbox, let it succeed: ``sandbox_timeout`` cleans up.

.. _sandbox-seed-collect:

Seed the sandbox and collect the result yourself
-------------------------------------------------

Say the agent edits a private checkout and you publish what it changed. The sandbox
should hold the files and no credential, and you want the changes computed by a command
you chose, not read from a file the agent was asked to write. Four tasks do that:

#. ``provision`` is the only task that needs the credential for the private files. It
   creates the sandbox without network access, writes an archive of the files in,
   unpacks it, commits a baseline with ``git``, and returns the sandbox handle and the
   baseline commit id. The image needs ``git``, so the example builds one with
   ``apt_install("git")``.
#. The agent attaches with ``attach_to``.
#. ``check`` runs your own command in the sandbox (``git diff`` against the baseline)
   and moves the result to the worker with ``read_file``.
#. ``destroy`` is the teardown of ``provision`` and deletes the sandbox.

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_seed_collect]
    :end-before: [END howto_sandbox_seed_collect]

This guards against an agent that forgets to report a change or reports it wrongly. It
does not guard against one that works against you: the agent has a shell in the sandbox
and can change anything there, ``.git`` and git's configuration included. The baseline
commit id is stored in XCom, outside the sandbox, and ``check`` diffs through a fresh
index with external diff drivers off, but the patch is still data the agent influenced.
Review it before you apply it.

The patch holds every changed file, including ones a ``.gitignore`` matches, so expect
build output and caches in it. It does not carry empty directories or the files of a git
repository nested inside the checkout. For a nested repository git records only the
commit its ``HEAD`` points to, so it appears in the patch, as one entry, only if it is
new or its ``HEAD`` moved. Uncommitted edits inside it are not in the patch, and nothing
reports them.

Why ``check`` and ``destroy`` are separate
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The :ref:`first example <sandbox-attach>` stores a file the agent wrote, so one task
with ``trigger_rule=TriggerRule.ALL_DONE`` collects and destroys. That task also runs
after a failed agent, which is wrong for a result you publish: it would pass a
half-finished result downstream. Here ``check`` keeps the default trigger rule, so
after a failed ``edit`` it is marked ``upstream_failed``, and ``destroy`` is a teardown,
so it still deletes the sandbox.

A teardown does not run when its setup failed, so ``provision`` destroys the sandbox
itself when seeding fails.

Lifetime and retries
^^^^^^^^^^^^^^^^^^^^

The sandbox ends at the provisioning backend's ``sandbox_timeout``, counted from
``create``, and ``check`` fails if it has ended by then. Set it to cover ``provision``,
every try of the agent task with the delay between them, and the check. The example
allows 5 minutes for seeding, two tries of 20 minutes, a 5-minute ``retry_delay`` and
10 minutes for the check and for queueing, which is 3600 seconds.

A retried agent task attaches to the same sandbox, which holds whatever the failed
attempt changed. That is fine when ``check`` judges the final state against the
baseline, as the example does. For a job that is not idempotent, set ``retries=0`` on
the agent task.

.. _sandbox-lifecycle:

What happens when something fails
---------------------------------

The toolset creates the sandbox on the first tool call and deletes it when the run
ends. Files persist between calls in the same run; shell variables do not, because
each ``run_command`` starts a new shell.

A command that fails goes back to the model, which can fix it. This is what the model
saw on Modal for a command that printed a line and exited with 3, then one that ran
past a two-second timeout, then a ``cat`` of a file written before both:

.. code-block:: text

    [stdout]
    partial
    [exit code: 3]

    (no output)
    [timed out after 2s]

    [stdout]
    kept across calls

The sandbox and its files survive the timeout. A backend that can only stop a command
by deleting the sandbox tells the model its earlier files are gone, and the next call
gets a new sandbox.

Errors in the sandbox, such as a missing path, a permission error or a file over the
read limit, go back to the model as a retry prompt. Each tool allows two such
corrections in a row by default before the run fails; set ``max_retries`` on
``SandboxToolset`` to change that (see :ref:`toolset-retry-budget`). Errors the model
cannot fix fail the task, and Airflow's task retries take over: rejected credentials, a
sandbox that has passed its lifetime mid-run, and any error while creating the sandbox.

Retries, durable runs and review
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When the toolset creates its own sandbox, a task retry gets a new, empty one, and an
attached sandbox still has the earlier attempt's files. ``AgentOperator`` refuses the
features that would assume otherwise when the Dag is parsed; the ``durable=True`` and
``AirflowDurability`` checks below run again when the task runs, for what only a templated
value or the message history reveals. It cannot see a toolset built per run from a
callable, so check that case yourself. ``durable=True`` is refused with any
``SandboxToolset`` (under the default, the operator turns durable execution off for that
task and logs why instead):

.. code-block:: text

    ValueError: durable execution cannot be used with a SandboxToolset: cached tool
    results would be replayed without touching the sandbox, so the workspace would not
    match the transcript. Move the sandbox work into its own task. Or drop durable=True.

An ``AirflowDurability`` capability you pass in ``capabilities`` journals whatever
``durable`` is, so it is also refused with any ``SandboxToolset`` on a task that can retry
(``retries`` above 0, or from Airflow 3.4 a ``retry_policy``): a retry would replay the
recorded commands without running them, while the sandbox it gets can be a new, empty one.

``enable_hitl_review=True`` is refused unless every ``SandboxToolset`` is attached to a
sandbox another task created:

.. code-block:: text

    ValueError: enable_hitl_review=True cannot be used with a SandboxToolset that
    provisions its own sandbox: a regenerated run would start from an empty sandbox
    while its history describes files from the first run. Attach the toolset to a
    sandbox another task provisioned (attach_to=...), drop enable_hitl_review=True, or
    move the sandbox work into its own task.

With an attached sandbox, the reviewer has to answer before ``sandbox_timeout``, so
set ``hitl_timeout`` below what will be left. :doc:`Per-tool approval
</tool_approval>` works the same way: allowed with an attached sandbox, and a tool
that needs approval fails the task when the toolset created its own sandbox.

.. _sandbox-cost:

Clean up and control cost
-------------------------

A sandbox is billed from creation until it is deleted, including the time the model
spends thinking. ``usage_limits`` does not cap sandbox cost, because ``cost_limit``
counts only model calls. The backend's lifetime setting, ``sandbox_timeout`` on Modal,
is the most one sandbox can bill for.

If the worker is killed, the toolset never deletes the sandbox, and the backend's
lifetime is what cleans up. ``sbx`` and OpenShell have no lifetime, so their sandboxes
stay until someone removes them. A delete that fails is logged with the sandbox name
and does not fail the task.

On Modal, ``destroy`` asks Modal to stop the sandbox and returns without waiting.
Every sandbox carries an ``airflow_sandbox`` tag plus the ``tags`` you give the
backend, so with ``ModalSandboxBackend(tags={"dag_id": "my_dag"})`` this lists what
that Dag left:

.. code-block:: python

    modal.Sandbox.list(app_id=..., tags={"dag_id": "my_dag"})
