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

Sandbox backends
================

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

Every backend runs the same four tools. They differ in where the sandbox runs, what
isolates it and what happens to it when the worker dies:

.. toctree::
    :maxdepth: 1

    modal
    islo
    boat
    opensandbox
    openshell
    boxd
    sbx
    custom

.. _sandbox-substrates:

What enforces the boundary
--------------------------

.. list-table::
   :widths: 20 28 26 26
   :header-rows: 1

   * - Enforced by
     - Isolation
     - Where the code runs
     - If the worker dies
   * - A container on the worker host (no shipped backend;
       :doc:`one you write <custom>`)
     - Namespaces over the host's shared kernel.
     - The worker host.
     - Up to the backend. Without its own expiry or reaper, the container stays
       until someone removes it.
   * - :doc:`SbxSandboxBackend <sbx>`
     - A microVM with its own kernel.
     - The worker host.
     - Left running. No server-side lifetime, so the microVM and its workspace
       directory survive.
   * - :doc:`ModalSandboxBackend <modal>`
     - Modal's container runtime, which Modal
       `documents as gVisor <https://modal.com/docs/guide/security>`__.
     - Modal's infrastructure, off the worker.
     - Ended by Modal at ``sandbox_timeout``, or ``idle_timeout`` if set.
   * - :doc:`OpenSandboxBackend <opensandbox>`
     - The container runtime your OpenSandbox deployment configures, on Docker or
       Kubernetes.
     - Your OpenSandbox server's Docker host or Kubernetes cluster, off the worker.
     - Ended by the OpenSandbox server at ``sandbox_timeout``.
   * - :doc:`OpenShellSandboxBackend <openshell>`
     - A container confined by Landlock and seccomp; egress goes through a
       per-sandbox supervisor (on the Docker driver, the workload has only a
       loopback network interface).
     - Your OpenShell gateway's Docker or Podman host or Kubernetes cluster, off the
       worker. Verified with the Docker driver only.
     - Left running. No server-side lifetime; sandboxes are labeled
       ``created-by=airflow`` so an operator can reap them.
   * - :doc:`BoatSandboxBackend <boat>`
     - A full Linux VM that Boat provisions per sandbox.
     - Boat's infrastructure, off the worker.
     - Stopped by Boat at ``ttl_seconds``. Sandboxes are created without snapshots
       or monitoring, so stopping one erases its disk and Boat keeps no command history.
   * - :doc:`IsloSandboxBackend <islo>`
     - A microVM that Islo provisions per sandbox.
     - Islo's infrastructure, off the worker.
     - Deleted by Islo at ``delete_after``, counted from creation. ``None``
       disables that backstop.
   * - :doc:`BoxdSandboxBackend <boxd>`
     - A KVM microVM that boxd provisions per sandbox, isolated from the
       account's other machines.
     - boxd's infrastructure, off the worker.
     - Deleted by boxd at ``delete_after``, counted from creation. ``None``
       disables that backstop.

When a run ends normally, the task calls the backend's ``destroy``. ``sbx`` runs its
removal command and waits up to two minutes for it; Modal, OpenSandbox, OpenShell, Boat,
Islo and boxd each send a termination request and return without waiting for the sandbox to
stop. Any of them
can return with the sandbox still present, and none of those cases fails the task. A
SIGKILL, an out-of-memory kill or a lost node skips that teardown entirely, and then
only the last column applies.

.. _sandbox-backend-differences:

What differs between the backends
---------------------------------

Swapping the backend means swapping the backend's constructor, whose arguments differ
per backend; tool names and prompt do not change. The same spec can be refused by a
backend that cannot enforce it, and five behaviours differ, so read them before
assuming the same Dag behaves identically everywhere:

- **CPU.** ``sbx`` gives a sandbox every host CPU; Modal defaults to a request of
  0.125 of one, so set ``cpu``; OpenSandbox and OpenShell take ``cpu`` as a limit the
  server enforces; Boat sizes by ``machine_type``; Islo uses the server default unless
  you set ``vcpus``; boxd uses the organization's default size unless you set ``size``.
- **Egress allowlists.** ``sbx`` enforces ``allow_egress_to`` at the host policy
  layer, and unless constructed with ``host_network_policy="deny-all"`` it refuses
  both an allowlist and ``block_network``, so it refuses a bare ``SandboxSpec()``
  too; Modal matches TLS handshake names, which is weaker and has to be opted
  into; OpenSandbox enforces it in an egress sidecar, and the backend reads the
  enforced policy and the sidecar's mode back rather than trusting the create
  request, refusing a sidecar that filters only name resolution (``dns``) rather
  than connections (``dns+nft``); OpenShell enforces it in a per-sandbox supervisor
  on port 443 only, and reads the effective policy back at create and around every
  operation; boxd enforces it outside the guest and admits plain HTTP to a listed
  host too. ``allow_egress_to_cidrs`` is enforced at the address layer on Modal and
  boxd, though boxd admits HTTP and HTTPS by hostname only, even to a listed
  address, and it is refused on ``sbx``, OpenSandbox, OpenShell and Islo; OpenShell's address rules admit
  TCP on listed ports only, and it also refuses ``block_network=False``. Islo has no
  per-host form and refuses the spec; Boat has no form of egress control at all and
  refuses every network restriction. Both refuse rather than provision something
  weaker.
- **Command timeouts.** A timeout destroys an ``sbx`` or Islo sandbox and its files;
  Modal, Boat, boxd and a server-enforced OpenSandbox timeout preserve the sandbox and
  files. OpenSandbox destroys it only if the command event stream itself stalls
  past the client-side grace period, and Boat and boxd only if their own deadline, set
  past the one in the guest, ends the call. OpenShell kills the command's session and
  keeps the sandbox; if the gateway stops relaying the command, the backend asks it
  to delete the sandbox, and only a delete that fails too leaves it for the reaper
  described under :ref:`OpenShell <sandbox-backend-openshell>`.
- **Symlinks.** ``write_file`` through a symlink follows the link on ``sbx``, Boat,
  boxd and OpenShell, which write the target and leave the link in place, and replaces
  the link with a regular file on Modal and OpenSandbox.
- **Attaching.** A Modal or boxd sandbox can be provisioned by one task and used by
  an agent in another (:ref:`sandbox-attach`). An ``sbx`` microVM lives on the worker
  that created it and cannot be reached from another task, OpenSandbox, Boat and
  Islo have no per-sandbox metadata the ownership rules could be kept in, and
  OpenShell does not implement attaching yet, so all five refuse ``SandboxSpec.owner``
  and the toolset refuses ``attach_to`` for them.
