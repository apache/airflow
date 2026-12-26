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

.. _sandbox-backend-opensandbox:

OpenSandbox (self-hosted remote)
================================

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

:class:`~airflow.providers.common.ai.sandbox.opensandbox.OpenSandboxBackend` runs each
sandbox on an `OpenSandbox <https://open-sandbox.ai/>`__ server you operate, on Docker or
Kubernetes. Airflow workers talk only to the server's HTTP API: they need no Docker
socket or cluster credentials, and model-written code never runs on the worker host.
Choose it when sandboxes have to stay on infrastructure you run. For a hosted sandbox
with nothing to operate, use :doc:`Modal <modal>`; to try a sandbox on one machine, use
:doc:`OpenShell <openshell>` or :doc:`sbx <sbx>`.

Set up the server
-----------------

The server is OpenSandbox's own, published on PyPI as ``opensandbox-server``. To run
one on a Docker host, generate the example configuration and start it:

.. code-block:: bash

    uvx opensandbox-server init-config ./sandbox.toml --example docker
    uvx opensandbox-server --config ./sandbox.toml

Change these settings in ``sandbox.toml`` before Airflow relies on the server:

- ``[egress] mode = "dns+nft"``. The generated file says ``"dns"``, in which the egress
  sidecar filters name resolution and nothing else, so a sandbox could still connect to
  any numeric address. On such a server the backend destroys every deny-all or
  allowlist sandbox it creates and fails the task (:ref:`opensandbox-network`). The
  sidecar also needs ``[docker] network_mode = "bridge"``, which is the example's
  setting.
- ``[server] api_key``. The Airflow connection's password carries it. With no key, the
  server asks for confirmation at startup, and a non-interactive start needs
  ``OPENSANDBOX_INSECURE_SERVER=YES``.
- ``[server] host``. The example binds ``127.0.0.1``; bind an address your workers can
  reach.
- ``[runtime] execd_image`` and ``[egress] image``. The 1.2.1 example names
  ``opensandbox/execd:v1.1.0`` and ``opensandbox/egress:v1.1.7``, which are older than the
  server; ``opensandbox/execd:release-1.2.1`` and ``opensandbox/egress:release-1.2.1``
  match it, and are what the example below ran with.

For Kubernetes, start from ``--example k8s`` and OpenSandbox's
`server configuration reference
<https://github.com/opensandbox-group/OpenSandbox/blob/main/server/configuration.md>`__.

If the server cannot route to the sandboxes' Docker bridge addresses, set
``[proxy] resolve_internal = false`` so it reaches each sandbox through its host-mapped
port instead. OpenSandbox's examples are a server in a macOS ``launchd`` or ``systemd``
session, and a server container on a different Compose network from its sandboxes; a
server started from a terminal on macOS has the same problem. Otherwise every create
fails the task
after ``ready_timeout`` (120 seconds by default) with:

.. code-block:: text

    airflow.providers.common.ai.sandbox.base.SandboxTerminalError: OpenSandbox could not create a sandbox.

Connect Airflow
---------------

Install the SDK extra and create a generic connection. ``host`` is required, ``port``
is optional, ``schema`` defaults to ``http``, and ``password`` carries the server's API
key:

.. code-block:: bash

    pip install "apache-airflow-providers-common-ai[opensandbox]"
    airflow connections add opensandbox_default --conn-type generic \
        --conn-host opensandbox.internal --conn-port 8090 \
        --conn-password "$OPENSANDBOX_API_KEY"

The backend reads ``opensandbox_default`` unless you pass ``opensandbox_conn_id``, and
only when it creates the first sandbox, so a Dag file that constructs it parses without
the connection present. With ``opensandbox_conn_id=None`` the SDK reads
``OPEN_SANDBOX_DOMAIN`` and ``OPEN_SANDBOX_API_KEY`` instead. Connection extras may set
``request_timeout`` (default 30 seconds) and ``use_server_proxy`` (default ``true``).

With ``use_server_proxy`` on, file and command calls go through the server, so workers
need network access to the server only. OpenSandbox 1.2.1 marks that server-proxied path
deprecated and in maintenance mode, and routes clients through its ingress gateway
instead, which on Docker means each sandbox's direct endpoint. That is
``use_server_proxy`` off: the worker calls the sandbox, so it also needs network access
to the hosts the sandboxes run on.

``SandboxSpec.env`` is sent to the server when the sandbox is created. That happens before
the backend reads the enforced network policy back, so when the server does not enforce a
deny-all or allowlist policy, the sandbox is destroyed and the task fails, but ``env`` has
already reached the server. The sandbox starts from ``image``, ``python:3.12-slim`` by
default; an image with your packages already installed needs no network at all, which is
the alternative to the PyPI allowlist in the next example.

Run an agent on it
------------------

The vendor-file job from the :ref:`quick start <sandbox-quick-start>`, on OpenSandbox,
with PyPI let through so the agent can install the date parser it is asked to use:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :start-after: [START howto_sandbox_agent_opensandbox]
    :end-before: [END howto_sandbox_agent_opensandbox]

In a run against a local server with ``claude-sonnet-5-5``, the task log showed the
sandbox created on the agent's first tool call and destroyed when the run ended
(timestamps, logger names, ``::group::`` markers and a duplicate line removed):

.. code-block:: text

    Tool call: write_file
    Creating sandbox with startup source: python:3.12-slim (timeout: 3600.0s)
    Sandbox fc99cf21-8e5b-421b-90b7-fb8fb3063334 is ready
    Tool write_file returned in 3.70s
    Tool call: write_file
    Tool write_file returned in 0.01s
    Tool call: run_command
    Tool run_command returned in 1.58s
    Killing sandbox: fc99cf21-8e5b-421b-90b7-fb8fb3063334
    LLM run complete: model=claude-sonnet-5-5, requests=2, tool_calls=3, input_tokens=4688, output_tokens=1266, total_tokens=5954
    LLM run cost: $0.0177746 (USD, best-effort)
    Tool call sequence: write_file -> write_file -> run_command

The script parses the dates with ``python-dateutil``, which ``python:3.12-slim`` does not
include, so ``pip`` fetched it through the allowlist. The ``ColumnMapping`` the task
returned to XCom, with ``notes`` shortened here:

.. code-block:: json

    {
      "mapped": [
        {"vendor_column": "Order Ref", "staging_column": "order_id"},
        {"vendor_column": "Customer", "staging_column": "customer_name"},
        {"vendor_column": "Order Dt", "staging_column": "ordered_at"},
        {"vendor_column": "Amt (USD)", "staging_column": "amount_usd"},
        {"vendor_column": "Ship Country", "staging_column": "country_code"}
      ],
      "unmapped": [],
      "notes": "I wrote stage.py and ran it on the 3-row sample. All three rows parsed on the first run, so no fixes were needed. ..."
    }

.. _opensandbox-network:

Network access
--------------

The backend turns the toolset's :class:`~airflow.providers.common.ai.sandbox.SandboxSpec`
into an OpenSandbox network policy when it creates the sandbox:

.. list-table::
   :widths: 34 30 36
   :header-rows: 1

   * - ``SandboxSpec``
     - Sent to the server
     - Result
   * - ``SandboxSpec()``, the toolset's default
     - A deny-all policy
     - Kept on a ``dns+nft`` server; on any other, created, then destroyed, and the task
       fails
   * - ``allow_egress_to=["pypi.org"]``
     - Deny-all, with an allow rule for each host
     - As above
   * - ``block_network=False``
     - No policy
     - Open egress. Works on a server without the egress sidecar
   * - ``block_network=False`` with ``allow_egress_to``
     - Nothing; the sandbox is not created
     - The task fails: "SandboxSpec.allow_egress_to only narrows a deny-by-default
       policy; set block_network=True or remove the allowlist."
   * - ``allow_egress_to_cidrs``
     - Nothing; the sandbox is not created
     - The task fails: the backend does not translate address ranges into OpenSandbox
       rules

After creating a deny-all or allowlist sandbox, the backend reads the enforced policy and
the sidecar's mode back from the sandbox. If the policy differs from the request or the
mode is not ``dns+nft``, it destroys the sandbox and the task fails. On a server left in
the default ``dns`` mode:

.. code-block:: text

    airflow.providers.common.ai.sandbox.base.SandboxTerminalError: OpenSandbox did not enforce the requested network policy, so the sandbox was destroyed: its egress sidecar enforces it in 'dns' mode, and only "dns+nft" stops connections to numeric addresses rather than name resolution alone. Set [egress] mode = "dns+nft" in the server configuration. Or pass SandboxSpec(block_network=False) for a sandbox that may reach the network.

An address allowlist fails the task before anything is created:

.. code-block:: text

    airflow.providers.common.ai.sandbox.base.SandboxTerminalError: SandboxSpec names allow_egress_to_cidrs, which this backend does not support yet. Use allow_egress_to with hostnames, or a backend that enforces address ranges, such as ModalSandboxBackend.

Inside a deny-all sandbox on a ``dns+nft`` server, a connection to a numeric address
times out and any hostname fails to resolve. A command that tried ``1.1.1.1:443`` and
then ``https://pypi.org`` ended its two tracebacks with these lines, which reach the model
in the tool result's ``[stderr]`` section:

.. code-block:: text

    TimeoutError: timed out
    ...
    urllib.error.URLError: <urlopen error [Errno -2] Name or service not known>

Commands and output
-------------------

The server's command service, ``execd``, enforces each command's time budget, and a
command that runs out of time leaves the sandbox and its files in place. If the
service's event stream stops arriving altogether, the worker gives up 30 seconds past
the budget and destroys the sandbox. The model then reads
``[timed out after Ns] [sandbox was replaced; files from earlier calls are gone]``, and
the toolset provisions a fresh sandbox for the next call. A non-zero exit goes back to
the model as ``[exit code: N]`` after the command's output.

The worker keeps the last ``max_output_bytes`` of each stream, a ``SandboxToolset``
setting (50 KiB by default), as the SDK yields the output line by line. A single line
with no newline is the exception: the SDK assembles the whole line in worker memory
before the backend can trim it.

Lifetime and cleanup
--------------------

The toolset destroys the sandbox when the agent run ends, which is the
``Killing sandbox`` line in the log above. If the worker dies first, the server ends the
sandbox at ``sandbox_timeout``, 3600 seconds by default. Every sandbox carries
``created-by: airflow`` metadata and an ``airflow-sandbox-*`` name, so an operator can
find Airflow's sandboxes on a shared server.

A sandbox on this backend cannot be attached to from another task yet. A
``SandboxToolset`` given ``attach_to`` fails when the Dag file is parsed:

.. code-block:: text

    ValueError: attach_to needs a backend that can find a sandbox from another task, and 'opensandbox' cannot: it is not an AttachableSandboxBackend. Drop attach_to and let the toolset provision its own sandbox, or provision on a backend that can be attached to, such as ModalSandboxBackend.

To give the sandbox a value that is only known when the task runs, such as a credential
from a connection or a choice from a param, pass a template in ``SandboxSpec.env`` or a
function as ``spec`` instead (:ref:`sandbox-callable-spec`).

HITL review and per-tool approval need an attached sandbox, so neither works with this
backend yet (:ref:`sandbox-lifecycle`).

Isolation
---------

The OpenSandbox server picks the container runtime. The default Docker runtime shares
the host kernel. When your threat model needs a stronger boundary, configure gVisor, Kata or
Firecracker on the server, as OpenSandbox's
`secure container guide
<https://github.com/opensandbox-group/OpenSandbox/blob/main/docs/guides/secure-container.md>`__
describes.

The constructor's parameters are in the
:class:`API reference <airflow.providers.common.ai.sandbox.opensandbox.OpenSandboxBackend>`.
