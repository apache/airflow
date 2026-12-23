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

.. _howto/memory:

Agent memory
============

Memory lets an agent keep notes that outlive the Dag run. A triage agent that runs
every morning can record a cause it diagnosed today and recognize it tomorrow; a
support agent can remember a customer's setup between tickets. The agent decides
what to write, and the next run reads it back.

This provider does not ship a memory layer of its own. Agents run on Pydantic AI, so
they use `Pydantic AI's Memory capability <https://pydantic.dev/docs/ai/harness/memory/>`__
from ``pydantic-ai-harness``, passed in ``capabilities=`` like any other capability.
Strands and ADK agents use their framework's own memory; see
:ref:`howto/memory:other-frameworks`.

Memory is not the right tool when you need the conversation itself:

- To continue a conversation turn by turn, pass the transcript with
  :doc:`message_history`.
- To avoid repeating model calls when a task retries, use :doc:`durable_execution`.
  It replays one task instance's steps and deletes its cache when the task succeeds.

Install
-------

Install the ``memory`` extra:

.. code-block:: bash

    pip install "apache-airflow-providers-common-ai[memory]"

``Memory``, ``SqliteMemoryStore`` and ``PostgresMemoryStore`` are in ``pydantic-ai-harness``
0.24.0 and later. The file and in-memory stores are there too, as ``FileStore`` and
``InMemoryStore``, and ``FileStore`` accepts ``workspace=`` from 0.68.0. Their names on this
page, ``FileMemoryStore`` and ``InMemoryMemoryStore``, need 0.69.0, the extra's lower bound,
which keeps the old names as deprecated aliases. ``FileMemoryStore(..., workspace=...)`` is
what :ref:`keeps memory in object storage <howto/memory:object-storage>`.

``pydantic-ai-harness`` is pre-1.0, and its API can change between minor releases.

How it works
------------

``Memory`` gives the agent a notebook of Markdown files. At the start of each model
request it adds a bounded excerpt of the main file, ``MEMORY.md``, to the prompt, and it
gives the model four tools: ``write_memory``, ``read_memory``, ``search_memory`` and
``delete_memory``. The notebook is stored in the store you pass to ``Memory``.

Pick the store by where your tasks run. Each task runs in its own process, and with the
Celery or Kubernetes executor the next run can be on a different machine, so a store on
the worker's local disk is not there for the next run:

.. list-table::
    :header-rows: 1
    :widths: 30 70

    * - Store
      - Use it when
    * - ``SqliteMemoryStore(database=...)``
      - Every run of the task executes on the same machine, such as a single-machine
        deployment. The file's directory must exist.
    * - ``PostgresMemoryStore(pool)``
      - Tasks run on several machines, or several tasks write the same memory at once.
    * - ``FileMemoryStore(".", workspace=ObjectStorageWorkspaceBackend(url, conn_id=...))``
      - Tasks run on several machines, one task at a time writes the memory, and you want
        the storage credentials to come from an Airflow connection. It can be built in the
        Dag file.
    * - ``InMemoryMemoryStore()``
      - Tests. It is lost when the task's process exits.

Remember across Dag runs
------------------------

This Dag runs every day and gives a triage agent the failed tasks an upstream task collects. The
system prompt tells the agent to check its notes for known causes and to record new
ones. The notebook lives in a SQLite file, so tomorrow's run sees what today's run
wrote:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_memory.py
    :language: python
    :start-after: [START howto_agent_memory_sqlite]
    :end-before: [END howto_agent_memory_sqlite]

On the next run, ``Memory`` adds what earlier runs wrote to the model's request, next
to the prompt:

.. code-block:: text

    <memory>
    ### MEMORY.md

    sync_crm hits HTTP 429 at 02:00 (first seen 2026-10-13)
    </memory>

.. _howto/memory:object-storage:

Keep memory in object storage
-----------------------------

.. note::

    ``ObjectStorageWorkspaceBackend`` is experimental; see :doc:`stability`.

:class:`~airflow.providers.common.ai.workspaces.object_storage.ObjectStorageWorkspaceBackend` stores the
agent's files under a path that Airflow's :class:`~airflow.sdk.ObjectStoragePath` can
open, with the credentials from an Airflow connection. Pass it to ``FileMemoryStore`` as its
``workspace``. The store is created in the Dag file and passed to ``AgentOperator``;
nothing is read from storage, and no connection is looked up, until the task runs:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_memory.py
    :language: python
    :start-after: [START howto_agent_memory_object_storage]
    :end-before: [END howto_agent_memory_object_storage]

In storage the notebook is Markdown files under the path you gave, plus a write-receipt
file that ``FileMemoryStore`` keeps its write records in. Object stores have no empty
directories, so a directory that was created empty, or whose last file was removed, holds a
hidden ``.airflow-workspace-dir`` file and stays, as it would on local disk. The agent never
sees that file: it is not listed, and the backend refuses any path with a part of that name.

- ``s3://`` needs ``apache-airflow-providers-amazon[s3fs]``, and ``gs://`` needs the Google
  provider. Tested: local disk and an in-memory store with no directories of its own, which
  stands in for S3. By design, other bucket stores whose fsspec backend infers directories
  from key prefixes, such as ``s3://`` and ``gs://``, fit too; those are untested.
  Azure (``abfs://container/path`` with a ``conn_id`` that supplies the account) is tested
  only against the Azurite emulator. ADLS with a hierarchical namespace has real
  directories, so it is not expected to work. sftp, ftp and hdfs are not supported: the
  backend does not create their parent directories, and ``remove`` can leave empty
  directories behind.
- Under a ``file://`` root, a symlink that leads outside the root is refused, and is not
  listed. The path must name an absolute directory below ``/``.
- ``path`` and ``conn_id`` are not rendered as templates, because ``Memory`` is not a
  toolset. Write them literally.

``ObjectStorageWorkspaceBackend`` and :doc:`toolsets/object_storage` do different jobs.
``ObjectStorageToolset`` gives the agent read-only tools for data you own, and the model
sees those tools. ``ObjectStorageWorkspaceBackend`` holds the agent's own notes, and the model
reaches it only through the four ``Memory`` tools. They can use the same connection, but
do not point them at the same prefix.

One memory per customer
-----------------------

When one agent serves many customers, give each one its own notes with a namespace.
``namespace`` is resolved by your code from the run's dependencies, not by the model, so
the agent cannot read or write another customer's notes through its tools.

``PostgresMemoryStore`` takes an ``asyncpg`` pool, which you create with ``await`` and
close when the run is done. A Dag file cannot do either around an ``AgentOperator`` run,
so this example runs its own Pydantic AI agent in a ``@task``, and creates the pool,
runs the agent and closes the pool in one event loop. The database credentials come from an Airflow connection:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_memory.py
    :language: python
    :start-after: [START howto_agent_memory_postgres]
    :end-before: [END howto_agent_memory_postgres]

The mapped task runs once per customer, and each run reads and writes only its
customer's notes. ``asyncpg`` is installed with the Postgres provider. See
:doc:`frameworks/pydantic_ai` for what a task running its own agent gets from this
provider and what it does not.

What to watch for
-----------------

- Memory is written by the model, and it goes back into later prompts. A prompt
  injection that reaches the agent once can persist in its notes. Set
  ``inject_memory=False`` when less-trusted input reaches the agent, so the model reads
  memory only when it calls a tool.
- Do not put secrets in prompts to an agent with memory: anything the model sees, it can
  write to the store.
- Namespaces separate customers in the agent's tools. They are not access control on
  the database: anyone with the connection's credentials can read every namespace.
- Write each ``FileMemoryStore`` directory from one place at a time. ``FileMemoryStore`` serializes its
  own operations, so two stores, or two processes, writing one directory can drop updates.
  Mapped tasks that write one directory can lose write receipts even with different
  namespaces, because the receipts for the whole directory are kept in one write-receipt
  file; a tool call that is sent again can then be applied twice. A note itself is lost only
  if two writers write the same file. For concurrent writers use ``PostgresMemoryStore``.
- ``ObjectStorageWorkspaceBackend`` has no shell, so ``FileMemoryStore`` cannot stage a file and rename
  it. It overwrites each file in place, as one upload of the whole file. On ``file://``, an
  interrupted write can leave a half-written file.
- The stores have no expiry. What is injected is bounded: the guidance, ``MEMORY.md``
  and the list of other files share ``max_tokens`` (about 2,000 tokens by default), and
  ``MEMORY.md`` is cut at ``max_lines`` (200). The model reaches the rest with
  ``read_memory`` or ``search_memory``. Prune notes from the store when they stop being
  useful.

For every ``Memory`` parameter, the injection budget and the search limits, see the
`Pydantic AI Memory documentation <https://pydantic.dev/docs/ai/harness/memory/>`__.

.. _howto/memory:other-frameworks:

Strands and ADK
---------------

Strands and ADK agents run in your own ``@task`` (see :doc:`frameworks/index`), so they
use the memory their framework ships. The same rule about where the store lives applies.

A Strands agent takes a ``MemoryManager`` with one or more stores in its
``memory_manager`` argument. Strands ships ``FileMemoryStore``, which writes under
``./.strands/memory/<store-name>/`` on the worker's disk by default, and
``BedrockKnowledgeBaseStore``, which keeps memory in an Amazon Bedrock knowledge base.
See the `Strands memory module <https://github.com/strands-agents/harness-sdk/tree/main/strands-py/src/strands/memory>`__.

An ADK agent gets memory from the ``Runner``: pass a memory service as
``memory_service``, add sessions to it with ``add_session_to_memory``, and give the
agent the ``load_memory`` or ``preload_memory`` tool. ``InMemoryMemoryService`` is lost
when the task's process exits; ``VertexAiMemoryBankService`` keeps memory in Vertex AI.
See the `ADK memory documentation <https://adk.dev/sessions/memory/>`__.
