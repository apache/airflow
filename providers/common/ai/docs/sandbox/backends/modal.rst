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

.. _sandbox-backend-modal:

Modal (hosted)
==============

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

:class:`~airflow.providers.common.ai.sandbox.modal.ModalSandboxBackend` runs each
sandbox in `Modal <https://modal.com/docs/guide/sandboxes>`__, provisioned over its API.
Nothing is installed on the worker, model-written code never runs on the worker host,
and Modal ends a sandbox at its own lifetime whether or not the worker survives, so it
is the backend to use in production when a hosted service is acceptable, including from
workers on Kubernetes. It is also the only backend whose sandbox one task can provision
and another can attach to. To keep sandboxes on infrastructure you run, use
:doc:`OpenSandbox <opensandbox>`; for local development, use :doc:`sbx <sbx>`.

Set it up
---------

Install the Modal extra, which also installs the Modal provider, and create a ``modal``
connection with your Modal token id as its login and the token secret as its password:

.. code-block:: bash

    pip install 'apache-airflow-providers-common-ai[modal]'
    airflow connections add modal_default --conn-type modal \
        --conn-login "$MODAL_TOKEN_ID" --conn-password "$MODAL_TOKEN_SECRET"

The backend reads ``modal_default`` unless you pass ``modal_conn_id``, and only when it
first creates or attaches to a sandbox, so a Dag file that constructs it parses without
the connection present. The connection can also name a Modal ``environment``. With
``modal_conn_id=None``, or when ``modal_default`` itself does not exist, the backend uses
the worker's own Modal credentials (``MODAL_TOKEN_ID`` and ``MODAL_TOKEN_SECRET``, then
``~/.modal.toml``); a missing connection under any other id fails the task. The
:ref:`Modal connection page <howto/connection:modal>` covers a partial connection. A
credential problem fails the task, except during the toolset's own teardown, which logs
it so that a finished run is not failed. The ``modal`` connection type comes from the
Modal provider, which needs Airflow 3.

Run an agent on it
------------------

The vendor-file job from the :ref:`quick start <sandbox-quick-start>`, on Modal. The
date parser is baked into the image, so the sandbox keeps the default spec, which blocks
all network access. ``VENDOR_SAMPLE`` and ``ColumnMapping`` are defined at the top of
the same example file:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_sandbox_toolset.py
    :language: python
    :dedent: 4
    :start-after: [START howto_sandbox_agent_modal]
    :end-before: [END howto_sandbox_agent_modal]

In a run with ``claude-sonnet-5-5``, the agent needed a single ``run_command`` call. The
task log (timestamps, logger names and ``::group::`` markers removed):

.. code-block:: text

    Tool call: run_command
    Tool run_command returned in 1.58s
    LLM run complete: model=claude-sonnet-5-5, requests=2, tool_calls=1, input_tokens=4197, output_tokens=1005, total_tokens=5202
    LLM prompt cache: cache_read_tokens=1745, cache_write_tokens=2446
    LLM run cost: $0.0163515 (USD, best-effort)
    Tool call sequence: run_command

The ``ColumnMapping`` the task returned to XCom, with ``notes`` shortened here:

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
      "notes": "I wrote conv.py and ran it on the 3 sample rows. All 3 parsed on the first run, so no fixes were needed. Dates are parsed with dateutil and written as ISO dates. ..."
    }

``image`` takes a registry tag, ``python:3.12-slim`` by default, or a prepared
``modal.Image`` such as the one above. Modal builds a prepared image the first time it
is used and caches it.

Modal shuts a sandbox down when the command it was started with exits. Many images'
own default command is a tool that exits at once, so the backend starts every sandbox
with ``sleep infinity`` instead. ``command`` changes that. Pass ``command=None`` to run
the image's own default command, for an image that starts a service the agent uses.
Whatever the sandbox is started with, the image has to provide ``sh``, which every agent
command runs through, and with the default command it has to provide ``sleep`` too.

``command`` replaces the image's ``CMD``. An image that also sets an ``ENTRYPOINT``
receives the command as its arguments, so the sandbox runs ``<entrypoint> sleep infinity``.
A wrapper script that runs its arguments, as the entrypoint of many service images does,
keeps working. A program such as ``aws`` does not know what to do with them and exits.
Clear that kind of entrypoint on the image:

.. code-block:: python

    ModalSandboxBackend(image=modal.Image.from_registry("<tag>").entrypoint([]))

.. _modal-network:

Network access
--------------

The backend maps the toolset's :class:`~airflow.providers.common.ai.sandbox.SandboxSpec`
onto Modal's sandbox arguments, and refuses a spec it cannot carry before anything is
provisioned:

.. list-table::
   :widths: 34 30 36
   :header-rows: 1

   * - ``SandboxSpec``
     - Passed to Modal
     - Result
   * - ``SandboxSpec()``, the toolset's default
     - ``block_network=True``
     - All outbound traffic is dropped, DNS included
   * - ``block_network=False``
     - Nothing
     - Open egress
   * - ``allow_egress_to_cidrs=[...]``
     - An ``outbound_policy`` with an IP route
     - Enforced on the destination address, for any port and protocol
   * - ``allow_egress_to=[...]``
     - Nothing; the sandbox is not created
     - The task fails, unless the backend has ``egress_enforcement="sni"``
   * - ``allow_egress_to=[...]`` with ``egress_enforcement="sni"``
     - An ``outbound_policy`` with a TLS route
     - Matched against the hostname in the TLS handshake, with the caveats below
   * - Either allowlist with ``block_network=False``
     - Nothing; the sandbox is not created
     - The task fails

Inside a sandbox with the default spec, a connection fails with an error rather than
hanging. A command that tried ``1.1.1.1:443`` and then ``https://pypi.org`` ended its two
tracebacks with:

.. code-block:: text

    OSError: [Errno 101] Network is unreachable
    ...
    urllib.error.URLError: <urlopen error [Errno -3] Temporary failure in name resolution>

An allowlist with an open network fails the task with:

.. code-block:: text

    airflow.providers.common.ai.sandbox.base.SandboxTerminalError: SandboxSpec names an egress allowlist but leaves block_network False, which asks for an open network and an allowlist at the same time. Set block_network=True to restrict egress to the allowlist, or drop the allowlist to leave the network open.

Allow an address range
^^^^^^^^^^^^^^^^^^^^^^

``allow_egress_to_cidrs`` needs no opt-in: Modal decides on the destination address, for
any port and protocol. Measured on 2026-12-25 with
``["1.1.1.1/32"]``: the listed address connected on 443 and on 53, and an unlisted
address was refused on both. It suits one service at a fixed public address. It cannot
serve a package registry behind a CDN, whose addresses rotate faster than a sandbox
lives. To allow two ranges:

.. code-block:: python

    SandboxToolset(
        ModalSandboxBackend(),
        spec=SandboxSpec(block_network=True, allow_egress_to_cidrs=["203.0.113.0/24", "198.51.100.7/32"]),
    )

- **The address has to be public, and IPv4.** Private ranges are unreachable from a
  Modal sandbox whatever the allowlist says: measured, connections to ``10.20.0.1``,
  ``172.16.0.1``, ``192.168.1.1`` and the cloud metadata address timed out both under
  an open network and with those ranges on the allowlist. A service on your own private
  network needs a public address, or a way onto your network that Modal provides and
  this backend does not configure. Modal's allowlist also rejects IPv6 ranges, and the
  sandbox has no IPv6 route.
- **Hostnames do not resolve.** Modal answers DNS only for names on the hostname list, so
  under an address list alone every lookup fails, including one for a name that points at
  a listed address. The tool description tells the model to connect by IP address. For a
  service that needs its name, for TLS or a ``Host`` header, have the client map the name to
  the address, as ``curl --resolve api.example.com:443:203.0.113.10`` does.
- **A listed DNS server still answers.** Modal filters its own resolver, not queries sent
  to a listed address. ``1.1.1.1/32``, for example, lets sandbox code look up any name and
  carry data out in the queries.
- **Entries are canonical CIDR.** A bare address is written as ``/32``. A range with
  host bits set is refused rather than widened, because that is not what was written:

  .. code-block:: text

      airflow.providers.common.ai.sandbox.base.SandboxTerminalError: SandboxSpec.allow_egress_to_cidrs must contain IPv4 address ranges in CIDR notation, such as '203.0.113.0/24' or '203.0.113.7/32', because Modal matches them against the destination address. These entries are not: ['203.0.113.1/24']. A hostname belongs in allow_egress_to; a range with host bits set, such as '203.0.113.1/24', must be written as the network it means; and Modal's allowlist does not support IPv6.

  ``0.0.0.0/0`` is refused too, because an allowlist of every address is an open
  network:

  .. code-block:: text

      airflow.providers.common.ai.sandbox.base.SandboxTerminalError: SandboxSpec.allow_egress_to_cidrs contains '0.0.0.0/0', which matches every address and so restricts nothing. Pass SandboxSpec(block_network=False) to ask for an open network explicitly, or list the ranges you mean.

Allow a hostname
^^^^^^^^^^^^^^^^

The backend enforces a hostname allowlist by matching the name in the TLS handshake, so it
refuses ``allow_egress_to`` by default:

.. code-block:: text

    airflow.providers.common.ai.sandbox.base.SandboxTerminalError: SandboxSpec names a hostname allowlist, which this backend enforces by matching the TLS SNI: it allows TLS on port 443 to those hosts, but cannot stop a host that shares a TLS endpoint with an allowed one from being reached. Pass ModalSandboxBackend(egress_enforcement='sni') to accept that, use allow_egress_to_cidrs for a destination with a fixed address, which Modal enforces at the address layer, or use SandboxSpec(block_network=True) with no allowlist, which Modal enforces exactly.

With the opt-in, TLS on port 443 to a listed host connects and any other host is refused
at once. Everything else follows from matching only the name:

- **Only TLS on port 443 gets through.** A plain HTTP connection to a listed host fails.
- **The destination address is not part of the decision.** A connection opened to
  an unrelated address while presenting a listed name is routed to the listed host
  and answered by it: connecting to ``8.8.8.8:443`` with ``pypi.org`` in the
  handshake returns the certificate and content of ``pypi.org``.
- **A wildcard does not cover the domain itself.** ``*.example.com`` matches
  ``www.example.com`` but not ``example.com``. List both if the agent needs both.
- **DNS answers only for the listed names.** Any other lookup returns ``NXDOMAIN``. A
  wildcard entry lets lookups through for names under it, so list one only for a domain
  whose operator you trust.
- **A host that shares a TLS endpoint with a listed one can be reached** by
  presenting the listed name in the handshake and the other in the request. With
  ``pypi.org`` as the only allowed host, a TLS session opened to
  ``files.pythonhosted.org`` while presenting ``pypi.org`` was allowed through and
  answered. Other tenants of the same CDN returned ``421 Misdirected Request``; it is
  co-tenancy of the same TLS endpoint that matters, which you cannot check from
  outside and which can change without notice.

Modal also has HTTPS routes, which check the ``Host`` header as well. They decrypt the
sandbox's TLS traffic, so the backend does not use them.

To accept the limits above and have the allowlist applied, pass ``egress_enforcement="sni"``:

.. code-block:: python

    SandboxToolset(
        ModalSandboxBackend(egress_enforcement="sni"),
        spec=SandboxSpec(block_network=True, allow_egress_to=["pypi.org", "files.pythonhosted.org"]),
    )

Entries must be bare hostnames or one leading ``*.`` label. The backend refuses anything
else, including a bare ``*``, which Modal would accept and match against every host:

.. code-block:: text

    airflow.providers.common.ai.sandbox.base.SandboxTerminalError: SandboxSpec.allow_egress_to must contain bare hostnames, optionally with a leading '*.' wildcard label, because Modal matches them against the hostname in the TLS handshake. These entries are not hostnames it can match: ['https://pypi.org']. Write 'pypi.org' or '*.pythonhosted.org', not a URL, a host:port, a bare '*', or a single label such as 'localhost'.

**Combining the two lists weakens the address one.** Modal applies them together, and
traffic matching either passes. Measured, adding ``pypi.org`` to the hostname list
beside ``["1.1.1.1/32"]`` made a TCP connection to ``8.8.8.8:443`` succeed, because
port 443 is then routed by handshake name for every address. A combined spec has the
address list's guarantee on every port except 443, and the hostname list's caveats
there. The hostname half still needs ``egress_enforcement="sni"``, and the backend logs
a warning at create naming the weakening.

Commands and files
------------------

Commands run as root through ``sh``, starting in ``workdir`` (``/workspace`` by default,
created if the image lacks it). Absolute paths and ``..`` pass through, so the model can
read and write anywhere in the sandbox filesystem. A command that runs out of time
leaves the sandbox and its files in place, unless its deadline was the sandbox's own
remaining lifetime. The backend shortens a command that would outlast the sandbox to
the time left, so reaching that deadline means the sandbox has expired: the model reads
``[sandbox was replaced; files from earlier calls are gone]`` and its next call gets a
fresh sandbox, or, on a sandbox the toolset attached to, the task fails.

``write_file`` and ``list_directory`` use Modal's filesystem API, served by a helper
Modal injects into the sandbox, so they need nothing from the image. ``read_file`` does
not: Modal's read API takes no length, so it cannot honor a read budget, and one call on
a file that streams without end (``/dev/zero``, a FIFO, a procfs entry) would pull it
into worker memory. That tool runs a shell command that caps the read inside the
sandbox, so the image needs ``sh``, ``stat``, ``head`` and ``base64``, which any Debian-
or Ubuntu-based image has, ``python:*-slim`` included.

Because ``write_file`` goes through Modal's API, writing to a path that is a symlink
replaces the link with a regular file and leaves its target untouched, where a shell
redirect would follow the link.

Share a sandbox between tasks
-----------------------------

Modal finds a sandbox by id from any process, so this backend implements
:class:`~airflow.providers.common.ai.sandbox.AttachableSandboxBackend`. A ``@task``
creates the sandbox and later destroys it, and a ``SandboxToolset`` with ``attach_to``
uses it in between, which is also what HITL review and per-tool approval need. The
ownership rules ride on Modal tags: ``airflow_owner`` from ``SandboxSpec.owner``,
``airflow_holder`` while a run holds the sandbox, ``airflow_expires_at`` so the
attaching side knows the clock, and ``airflow_network`` so it knows the policy. The
example and the rules are on :ref:`Configure a sandbox <sandbox-attach>`.

Lifetime and cleanup
--------------------

The toolset destroys the sandbox when the agent run ends, unless it attached to one,
which stays with the task that created it. If the worker dies first, Modal ends the
sandbox at ``sandbox_timeout``, 3600 seconds by default; Modal's own default of 300 is
shorter than a plausible agent run. ``idle_timeout`` reclaims a sandbox after that many
seconds without activity, and is off by default: the model working out its next step
looks idle to Modal, and the next tool call after a reclaim reaches a sandbox that is
gone, which fails the task (:ref:`sandbox-timeouts`).

Every sandbox is created under the Modal app ``airflow-sandbox`` (``app_name``) and
carries ``airflow_`` tags. To find sandboxes a Dag left behind, add ``tags`` such as
``{"dag_id": "my_dag"}`` and query them with ``modal.Sandbox.list(tags=...)``; the
backend's own keys overwrite one of the same name. ``tags`` on a backend built at the
top of a Dag file are fixed at parse time, so they can name the Dag but not the run.
A sandbox created with ``owner=dag_run_owner(context)`` already carries
``airflow_owner`` with the value ``<dag_id>/<run_id>``; for any other run-time tag, build
the backend inside the task. Modal accepts 10 tags per sandbox and the backend sets up
to six of them.

Isolation and placement
-----------------------

Modal runs sandboxes on its container runtime, which Modal
`documents as gVisor <https://modal.com/docs/guide/security>`__. ``cpu``, ``memory``,
``gpu``, ``region`` and ``cloud`` pass through to Modal, and ``None`` lets Modal choose;
an unrecognized ``region`` or ``cloud`` fails the task rather than falling back. Both
``cpu`` and ``memory`` are requests, and Modal's
`defaults <https://modal.com/docs/guide/resources>`__ are 0.125 of a core and 128 MiB, so
set ``cpu`` for anything heavier than a quick script. ``memory`` is not a ceiling: a
sandbox created with ``memory=512`` allocated 1.5 GiB when measured, so it does not
bound what model-written code can take.

The constructor's parameters are in the
:class:`API reference <airflow.providers.common.ai.sandbox.modal.ModalSandboxBackend>`.
