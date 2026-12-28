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

To :ref:`keep memory in a Git repository <howto/memory:git>`, install the ``memory-git``
extra instead. It adds the Git provider, which needs Airflow 3.0 or newer, and the worker
needs ``git`` 2.31 or newer.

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
      - Tasks run on several machines, or several tasks often write the same memory at once.
    * - ``FileMemoryStore(".", workspace=ObjectStorageWorkspaceBackend(url, conn_id=...))``
      - Tasks run on several machines, one task at a time writes the memory, and you want
        the storage credentials to come from an Airflow connection. It can be built in the
        Dag file.
    * - ``FileMemoryStore(".", workspace=GitWorkspaceBackend(repo_url, branch=..., conn_id=...))``
      - You want every note to have history, a diff and an author, and to review or revert
        what the agent wrote. It can be built in the Dag file. Several tasks can write at once
        now and then.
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

.. _howto/memory:git:

Keep memory in a Git repository
-------------------------------

.. note::

    ``GitWorkspaceBackend`` is experimental; see :doc:`stability`.

:class:`~airflow.providers.common.ai.workspaces.git.GitWorkspaceBackend` keeps the agent's files in
a Git repository. Pass it to ``FileMemoryStore`` as its ``workspace``. Every note the agent
writes becomes a commit, so you can read the history, see the diff of each change, and
revert one (with the limit below). The credentials come from a
:doc:`Git connection <apache-airflow-providers-git:connections/git>`.
The store is created in the Dag file and passed to ``AgentOperator``; no connection is
looked up and nothing is cloned until the task runs:

.. exampleinclude:: /../../ai/src/airflow/providers/common/ai/example_dags/example_agent_memory.py
    :language: python
    :start-after: [START howto_agent_memory_git]
    :end-before: [END howto_agent_memory_git]

Import it from ``airflow.providers.common.ai.workspaces.git``.

What ends up in the repository, and when:

- Each write or delete that changes a note is one commit, and the write receipts described
  below are another one. Both are pushed together before the memory tool returns. A write that
  leaves a file as it was makes no commit. Reading never touches the network after the first
  operation.
- The notes are Markdown files in a directory named after the agent, ``main`` unless you
  set ``agent_name`` on ``Memory``.
- The repository also holds a ``.memory-operations.json`` file, in the directory you gave
  ``FileMemoryStore``: its records of its writes, which keep a write that a durable agent run
  repeats after a task retry from being applied twice. It holds operation ids, paths and
  content hashes, not the notes. It is committed on its own, right after the note that the
  write changes, and you can skip those commits when you review.
- You can take a note back with ``git revert`` on its commit; the receipts are not part of that
  commit. If the agent added to the same file again later, as it does with ``MEMORY.md``,
  reverting one of the earlier commits can still be a conflict, because a later commit changed
  the lines next to it.
  A squash merge of a ``push_branch`` pull request puts all its notes and receipts into one
  commit: reverting it takes back every note at once, and is a conflict in the receipts once a later
  write has changed them. A merge commit or a rebase merge keeps the separate commits.
- The commit message is ``Update agent memory: <path>``, or ``Delete agent memory: <path>``,
  and ``Record agent memory receipts`` for the receipts. Inside a task it ends with the
  trailers ``Airflow-Dag-Id``, ``Airflow-Task-Id``, ``Airflow-Run-Id``, ``Airflow-Try-Number``
  and, for a mapped task, ``Airflow-Map-Index``. Author and committer are
  ``Airflow <airflow@localhost>`` unless you set ``author_name`` and ``author_email``.

To list the commits of one Dag run, filter on both the Dag id and the run id, because runs of
different Dags can have the same run id:

.. code-block:: bash

    git log --all-match --grep='^Airflow-Dag-Id: <dag id>$' --grep='^Airflow-Run-Id: <run id>$'

Add ``-- '*.md'`` at the end to leave out the commits of the receipts.

When a push fails, the backend looks at where the branch is on the remote:

- If someone else moved the branch, the backend does not merge. It resets its
  checkout to the remote, and ``Memory`` reads the file again and applies the edit again on
  top of what the other writer wrote, up to a fixed number of times (16 in
  ``pydantic-ai-harness`` 0.78). Text is never merged, so a repository never gets conflict
  markers. If the checkout cannot be updated either, the write fails and the checkout is dropped;
  the next operation clones the repository again.
- If the commit is on the remote although the push was reported as failed, for example because
  the connection broke before the answer arrived, the write succeeds.
- If the branch did not move, the backend waits a moment and looks once more, because the push
  of another writer can be about to finish. If the branch still did not move, or if the backend
  cannot read the remote, the write fails and the memory tool reports that it could not update
  the file. The remote can have refused the push, for example with a ``pre-receive`` hook, or
  the connection can have broken for a short time. The checkout goes back to the last state
  known to match the remote: it never keeps a commit that was not pushed. If ``push_branch``
  does not exist yet and ``branch`` moved since the clone, the checkout is dropped instead, and
  the next operation clones the repository again, because ``branch`` can have been rewritten. A
  write whose outcome was not confirmed, for example a push that timed out, can already be on
  the remote; the next write then finds that the branch moved and the checkout is updated. The
  same operation is then recognized as done from its receipt. If the model calls the tool again
  instead, that is a new operation, and the note can be written twice. For a protected branch,
  push to another one with ``push_branch``.

Retries and durable execution:

- A write that finished before a task retry is still in the repository. Whether the retry
  applies it again depends on whether the agent run is durable (see :doc:`durable_execution`),
  because a receipt belongs to one tool call of one agent run, and only a durable run keeps its
  run id on a retry.
- ``AgentOperator`` and ``@task.agent`` are durable by default on Airflow 3.3 and later when
  the task can retry. On an older version, set ``durable=True`` and
  ``[common.ai] durable_cache_path``. A step that the earlier attempt completed is then
  replayed from the journal and does not touch the repository. The receipt covers the step in
  between: a write that was pushed, but that the journal did not record yet. It is not applied
  again, also when someone edited or reverted the note in Git since: the edit stays.
- A write that was interrupted before its push is applied again. A write cancelled during its
  push finishes or is rolled back, and is replayed or applied again on the retry.
- An agent run that is not durable, such as a pydantic-ai ``Agent`` that you run yourself in a
  ``@task`` function, starts again as a new run on a retry, and can write the same note a
  second time.

When the clone fails, for example because the remote cannot be reached, what happens to the
agent run depends on what needed the notes. This is what ``pydantic-ai-harness`` 0.78 does:

- The notes that ``Memory`` puts in the prompt: the run goes on without them. Set
  ``injection_errors="raise"`` on ``Memory`` to fail the run instead.
- ``write_memory``: the tool call fails, the model is told only that the memory file could not
  be updated, and the run goes on.
- ``read_memory`` and ``search_memory``: the run fails with the error.
- A wrong setting, such as a ``branch`` that does not exist: the notes in the prompt are left out
  in the same way, but ``write_memory`` fails the run too.

The reason is a warning in the task log in each of these cases.

``push_branch`` and review:

- ``GitWorkspaceBackend(url, branch="main", push_branch="agent-memory-proposals")`` reads from
  ``main`` and pushes every write to ``agent-memory-proposals``, creating it from ``main`` on
  the first write. The branch ``main`` is not changed, so you review the notes in a pull
  request from ``agent-memory-proposals`` into ``main``.
- When ``push_branch`` already exists, the checkout starts from it, so later runs see the
  notes that are not merged yet. Delete the branch after you merge it, for example with
  your host's option to delete the head branch; the next run then starts from ``main``
  again and sees your edits. If the branch is deleted while a task is running, the next write of
  that task starts again from ``main`` too. That is also so when the branch was deleted without a
  merge: the notes that were not merged do not come back.
  Merge with a merge commit or a rebase merge if you want to revert single notes later.

Requirements and limits:

- ``branch`` must exist in the repository, and the connection's token or key needs the right
  to push to the repository. The backend never creates a branch, and refuses an empty
  repository.
- Use an ``https://`` URL with a token, or an SSH URL with a key, on the connection; the URL
  must not carry credentials, so an ``https://`` URL with a user name, such as
  ``https://user@host/repo.git``, is refused too. SSH and GitHub App connections use the Git
  provider's own handling and have no end-to-end test here. GitHub can refuse the token of a
  GitHub App for a few seconds after it was created, so a command that fails with a new token is
  tried again for about 30 seconds.
- A path with a part that starts with ``.git``, in any letter case, such as ``.git``,
  ``.gitignore`` or ``.gitattributes``, is refused and not listed. A path that leads outside
  the checkout, through a symbolic link as well, is refused. Hooks in the repository are
  never run.
- On a file system that does not tell letter case or Unicode normalization apart, such as the
  default one on macOS, a write or a delete of ``Notes.md`` is refused when ``notes.md`` exists,
  because git tracks the name it was given and the change would never be committed. The error
  names the existing spelling. A case-sensitive file system, as in most Linux worker images, is
  not affected. If the repository itself holds two names that such a file system treats as one,
  such as ``README.md`` and ``readme.md``, the clone is refused, whether or not their content is
  the same. The error names both possible causes (such names, or a checkout that was not clean
  right after cloning), because one of the two would never match what git tracks.
- When a write or the first clone fails for a reason other than a git command, the error and
  the warning in the task log name the type of the exception only. The warning about a git
  command holds the output of git, with the secrets that Airflow knows masked. The full text of
  an exception of a provider or library is logged at debug level; do not enable debug logging
  on a log that others can read.
- Git does not keep empty directories, so a directory that only ``make_dir`` created is
  gone the next time the repository is cloned. The memory files are not affected.
- Use one ``GitWorkspaceBackend`` for one ``FileMemoryStore``: two stores sharing a backend can
  have an operation interrupted by the other's reset to the remote.
- The checkout is shallow, in a temporary directory of the worker. It is removed when the
  process exits; if the task is killed, it can stay behind. Every task that does not
  share the process makes its own clone.
- The checkout is not refreshed while the task runs. A note that someone else pushed during
  the task is not read until a write of yours is refused and the checkout is updated.
- Every push can take a second or two. After a push that failed, the backend waits for a random
  time of up to half a second before it updates its checkout or looks at the branch once more,
  so that writers that were refused together do not all push again at once. High contention on
  one branch can still use up the retries, and the tool then asks the model to try again.
- A command that talks to the remote is stopped after 300 seconds. Until then it holds the lock
  that serializes the blocking calls of this provider's toolsets, so the blocking calls of
  other toolsets in the same process wait for it. So do the reads of every
  ``GitWorkspaceBackend``: a read made while a write is being committed and pushed waits for
  the write to finish or to be rolled back, and sees the files from before it or after it,
  never part way. Once the checkout exists, one write holds the lock for up to about 1800
  seconds: a push, and, if it fails, the command that reads where the branch is, up to three
  times, and a fetch, up to two times, each with a limit of 300 seconds. The clone holds it for
  up to about 1200 seconds: the same two commands, and both once more if ``push_branch`` is
  deleted in between. If a command of the clone times out, the task does not clone again: every
  later operation of that backend fails at once with the same error, so the task waits for a
  remote that hangs only once. The attempts with a new GitHub App token can add a little more
  than a minute. A read also waits behind any other write or blocking call that holds the lock
  first, so it can wait longer. The backend stops the command and its child processes itself,
  so the worker image needs neither ``ps`` nor ``pgrep``.
- While a command that talks to the remote runs, the connection's token is in the
  environment variables of the worker process, because the Git provider puts it there. A
  process that another thread of the same worker starts in that time, such as an MCP server
  or a tool of your own, inherits it.
- ``repo_url``, ``branch``, ``push_branch`` and ``conn_id`` are not rendered as templates,
  because ``Memory`` is not a toolset. Write them literally.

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
- A note written by a prompt injection can be reverted in Git: find the commit in the
  history and revert it. That can be a conflict if later notes went to the same file (see
  :ref:`howto/memory:git`). Nothing detects the note for you.
- Do not put secrets in prompts to an agent with memory: anything the model sees, it can
  write to the store.
- Namespaces separate customers in the agent's tools. They are not access control on
  the database: anyone with the connection's credentials can read every namespace.
- With any workspace other than ``GitWorkspaceBackend``, write each ``FileMemoryStore`` directory
  from one place at a time. ``FileMemoryStore`` serializes its own operations, so two stores, or
  two processes, writing one directory can drop updates. Mapped tasks that write one directory
  can lose write receipts even with different namespaces, because the receipts for the whole
  directory are kept in one write-receipt file; a tool call that is sent again can then be
  applied twice. A note itself is lost only if two writers write the same file. For concurrent
  writers use ``PostgresMemoryStore``.
- With ``GitWorkspaceBackend``, several tasks can write to the same branch. The push that comes
  second is refused, and its edit is applied again on top of the other one, up to a fixed number of
  times (16 in ``pydantic-ai-harness`` 0.78); after that the tool asks the model to try again.
  If many tasks write often, use ``PostgresMemoryStore``: each write to Git needs a push of its
  own, and the retries run out under contention. Within one process, use one backend for one
  ``FileMemoryStore`` (see :ref:`howto/memory:git`).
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
