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

.. _sdk-mapped-tasks-vs-iterable-tasks:

Mapped tasks vs iterable tasks
==============================

.. versionadded:: 3.5.0

Airflow provides two complementary ways to process collections of data:

- **Mapped tasks** distribute work **across multiple workers**.
  Each item becomes a separate Task Instance that can run on a different worker,
  giving you horizontal scalability and per-item observability.

- **Iterable Tasks (IT)** improves concurrency **within a single task**.
  All items are processed inside one Task Instance on one worker, eliminating
  scheduling overhead and — when combined with async operators — enabling true
  I/O multiplexing through a shared event loop.

In short: **mapping spreads load across workers; IT speeds up work within one worker.**

What IT gives up for that: the scheduler, the UI and lineage see one task instance and none of the
items. An item has no state, log, duration or retry of its own there; its failure shows as the
failure of the whole task, and its log lines are in that task's log. An iteration cannot defer,
reschedule, trigger a Dag run or skip downstream tasks (``.iterate()`` refuses the branch and
short-circuit operators), and ``ti.map_index`` is ``-1`` in every iteration (see :ref:`the identity of an indexed task <iterate-identity>`). If you
need any of these per item, use ``.expand()``.

``execution_timeout`` is the time the whole iteration gets, not each iteration: a task that had
five minutes per item under ``.expand()`` has five minutes for all of them under ``.iterate()``.
``.iterate()`` is refused when the Dag is parsed for a task inside a mapped task group and for a
stub task (``@task.stub``), whose code runs in another runtime.

While both approaches allow you to apply an operation over a collection,
they differ significantly in execution model, scheduler impact, and observability.
This page explains the trade-offs and when to use each.

Real-World Motivation
---------------------

Consider a workflow that downloads ~17,000 XML files from an SFTP server and loads
them into a data warehouse. Community benchmarks compare a mapped operator with a loop
written by hand inside a single ``@task``, the pattern IT runs for you (none of these rows
uses ``iterate()`` itself):

.. list-table::
   :header-rows: 1

   * - Approach
     - Execution Time
   * - Mapped ``SFTPOperator``
     - 3 h 25 m
   * - Sync ``@task`` with ``SFTPHook`` (sequential loop)
     - 1 h 21 m
   * - Async ``@task`` with ``SFTPHookAsync`` (concurrent loop)
     - 8 m 29 s
   * - Async ``@task`` with ``SFTPHookAsync`` and connection pooling
     - 3 m 32 s

The ~60× improvement comes from eliminating per-item scheduling overhead and
sharing a single event loop for concurrent I/O. This is the kind of workload
IT is built for: many small, I/O-bound operations processed within one task.

Mapped tasks
------------

Task mapping allows you to expand a single task definition into multiple
Task Instances (TIs).

For more details, see :ref:`task mapping <sdk-dynamic-task-mapping>`.

Key characteristics:

- Each item in the iterable creates a separate Task Instance.
- The scheduler is responsible for creating and managing all mapped tasks.
- Tasks can run in parallel across multiple worker slots.
- Fine-grained retry, logging, and observability per item.
- Well suited for workloads where each item should be independently scheduled and tracked.

The following example fetches Pokémon data from a REST API. Each Pokémon becomes
a separate Task Instance, individually scheduled, retried, and visible in the UI:

.. code-block:: python

    from datetime import datetime

    from airflow.providers.http.operators.http import HttpOperator
    from airflow.sdk import DAG, task

    with DAG(dag_id="dtm-http-pokemon-example", start_date=datetime(2026, 1, 1)):
        list_pokemon_task = HttpOperator(
            task_id="list_pokemon",
            http_conn_id="pokeapi",
            method="GET",
            endpoint="api/v2/pokemon?limit=100",
            response_filter=lambda response: [
                pokemon["url"].replace("https://pokeapi.co/", "") for pokemon in response.json()["results"]
            ],
            log_response=False,
        )

        get_pokemon_task = HttpOperator.partial(
            task_id="get_pokemon",
            http_conn_id="pokeapi",
            method="GET",
        ).expand(endpoint=list_pokemon_task.output)

        list_pokemon_task >> get_pokemon_task


With 100 Pokémon the scheduler creates 100 Task Instances, each occupying
a worker slot. This is fine for small lists, but for thousands of items the
scheduler and database overhead becomes significant.

Iterable Tasks (IT)
----------------------------

Iterable Tasks allows you to iterate over an iterable (typically an XCom result)
*within a single Task Instance*, applying an operator multiple times without creating
separate Task Instances.

This means that iteration happens inside the task execution itself rather than at the
scheduler level.

Inside that one Task Instance, the *iterated task*, the operator runs once per item of the
iterable. Each of those runs is an iteration, or *indexed task*: it has the item's index, its own
view of the context and its own XComs and checkpoint, but no Task Instance of its own in the
scheduler.

Key characteristics:

- A single Task Instance processes all items in the iterable.
- No task expansion; the scheduler manages only one task.
- Lower scheduler overhead compared to mapping.
- Iterations share the same execution context (e.g., memory, event loop).
- Particularly well suited for async operators and high-throughput workloads.

The same Pokémon fetching problem can be solved with IT. Here, a single Task
Instance processes all Pokémon concurrently using the sync
:class:`~airflow.providers.http.operators.http.HttpOperator`:

.. code-block:: python

    from datetime import datetime

    from airflow.providers.http.operators.http import HttpOperator
    from airflow.sdk import DAG, task

    with DAG(dag_id="it-http-pokemon-example", start_date=datetime(2026, 1, 1)):
        list_pokemon_task = HttpOperator(
            task_id="list_pokemon",
            http_conn_id="pokeapi",
            method="GET",
            endpoint="api/v2/pokemon?limit=100",
            response_filter=lambda response: [
                pokemon["url"].replace("https://pokeapi.co/", "") for pokemon in response.json()["results"]
            ],
            log_response=False,
        )

        get_pokemon_task = HttpOperator.partial(
            task_id="get_pokemon",
            http_conn_id="pokeapi",
            method="GET",
        ).iterate(endpoint=list_pokemon_task.output)

        list_pokemon_task >> get_pokemon_task


The scheduler only manages a single task. With a sync operator, iterations run in
a pool of up to ``iteration_concurrency`` threads, so blocking I/O such as these HTTP
requests overlaps up to that many at a time. Async operators scale further: a
coroutine waiting on I/O costs far less than a thread, so ``iteration_concurrency`` can
be set much higher. CPU-bound Python code speeds up with neither, since the
iterations share one process and its GIL.

To **multiplex** many I/O-bound operations on one event loop, use an async task with
:class:`~airflow.providers.http.hooks.http.HttpAsyncHook`:

.. code-block:: python

    from datetime import datetime

    from airflow.providers.http.hooks.http import HttpAsyncHook, HttpHook
    from airflow.sdk import dag, task


    @dag(
        dag_id="it-async-http-pokemon-example",
        start_date=datetime(2026, 1, 1),
    )
    def it_async_http_pokemon_example():
        @task
        def list_pokemon() -> list[str]:
            response = HttpHook(
                http_conn_id="pokeapi",
                method="GET",
            ).run(
                endpoint="api/v2/pokemon?limit=100",
            )

            return [pokemon["url"].replace("https://pokeapi.co/", "") for pokemon in response.json()["results"]]

        @task(
            retries=3,
            iteration_concurrency=2,
            show_return_value_in_logs=False,
        )
        async def get_pokemon(url: str):
            async with HttpAsyncHook(
                http_conn_id="pokeapi",
                method="GET",
            ).session() as session:
                response = await session.run(endpoint=url)
                return await response.json()

        get_pokemon.iterate(
            url=list_pokemon(),
        )


    it_async_http_pokemon_example()


When ``iterate()`` is used with an async task, all iterations share the same
event loop, enabling true multiplexing of I/O-bound operations without any
manual concurrency management by the Dag author. For a handful of items the
difference is negligible, but for hundreds or thousands of items the
concurrent approach is dramatically faster — see the
:ref:`benchmarks above <sdk-mapped-tasks-vs-iterable-tasks>`.

.. warning::

    An async task under ``iterate()`` should make async SDK calls. The iterations share the task's
    channel to the supervisor and its event loop: a synchronous call made on the loop, by the task,
    a hook it uses or a sync callback, works, but it first waits for another iteration's call in
    flight and then holds up every iteration for its round trip. A sync task is not concerned: its
    iterations run in worker threads, where a synchronous call waits its turn without holding up
    the others.

    .. list-table::
       :header-rows: 1

       * - Instead of
         - Use in an async task
       * - ``Variable.get`` / ``Variable.set``
         - ``await Variable.aget`` / ``await Variable.aset``
       * - ``BaseHook.get_connection``
         - ``await BaseHook.aget_connection``
       * - ``BaseHook.get_hook``
         - ``await BaseHook.aget_hook``
       * - ``ti.xcom_pull`` / ``ti.xcom_push``
         - ``await ti.axcom_pull`` / ``await ti.axcom_push``
       * - ``XCom.get_one``
         - ``await XCom.aget_one``

.. warning::

    An async task that raises ``AirflowTaskTimeout`` itself is taken for the task's own
    ``execution_timeout`` running out. Async iterations run on the main thread, where the signal of
    that timeout lands, so the two cannot be told apart: the iteration stops, the iterations still
    running are killed, and the task ends as on its own timeout, retried when it has retries left.
    A sync task is not concerned: an ``AirflowTaskTimeout`` raised in an iteration's worker thread
    is that iteration's own failure, and the others go on. For a time limit of the operator's own,
    such as one converted from ``asyncio.timeout``, raise another exception, for example
    ``TimeoutError``.

.. warning::

    Inputs are shared between iterations. All iterations run in one process, so a value handed
    to several of them is the same object in each: every value passed through ``partial()``, and
    with ``iterate(a=..., b=...)`` what the elements of ``a`` and of ``b`` hold, as the cross
    product hands each of them to more than one iteration. With ``expand()`` each task instance
    runs in its own process and gets its own copy. Such an element that is a list, dict or set is
    copied for each iteration, one level: adding, removing or replacing its items stays with that
    iteration, but the values it holds are still shared, as copying every element whole for every
    iteration would cost as much as the element is large. Rendering changes some objects in place, so within a ``partial()`` value in a
    template field each object that rendering changes is copied for each iteration before it is
    rendered: an object with ``template_fields``, or, for an operator that renders other types
    itself (such as a Kubernetes ``V1EnvVar`` for ``KubernetesPodOperator``), anything but plain
    data (strings, numbers, lists, dicts). Everything else in the value stays shared, a lock or a
    client next to such an object included. Treat inputs as read-only, or copy what the task
    changes in place.

    The same holds for the context. Each iteration gets its own ``ti``, ``task``, ``params``,
    ``templates_dict``, ``inlets``, ``outlets`` and ``outlet_events``, but the other entries are the
    task instance's own objects, shared by every iteration: a change to ``context["dag_run"].conf``
    in one iteration is seen by the others. Treat them as read-only too.

.. note::

    When an upstream is mapped or iterated, the order of the arguments decides how often it is
    read. ``iterate(a=..., b=...)`` combines them as a cross product, the last one varying
    fastest, and runs the iterations in that order: each element of ``a`` is read once for the
    run of iterations that use it, while ``b`` is read for every iteration. Each element of such an
    upstream is its own XCom, read with a round trip to the supervisor, so put the longest one
    first and literal lists last: ``iterate(url=upstream.output, page=[1, 2, 3])`` reads each
    URL once, where ``iterate(page=[1, 2, 3], url=upstream.output)`` reads each of them three
    times. No more than the element in use is kept per argument, so such an upstream is never held
    whole. An unmapped upstream that returns a list is pulled whole in one read and kept in memory
    for the run, so the order of the arguments changes nothing for it.

    The elements of a mapped or an iterated upstream are fetched
    ``[core] xcom_sequence_chunk_size`` at a time (32 by default): the iterations that read the
    same chunk share one request, and the last two chunks are kept, so reading such an upstream
    costs one round trip per chunk and holds two chunks at most.

.. note::

    Pools count the task instance, not its iterations. The scheduler reserves ``pool_slots`` once,
    while up to ``iteration_concurrency`` iterations run inside it; without ``iteration_concurrency`` that
    is ``os.cpu_count()``, which counts every CPU of the node even in a container with a CPU
    limit. A pool sized to cap the load on a shared resource (database connections, the rate
    limit of an API) therefore sees one reservation for that many concurrent uses, so choose
    ``iteration_concurrency`` with the pool in mind.

.. note::

    ``iteration_concurrency`` is an integer of at least 1, given to the task itself: in
    ``.partial()`` for an operator class, in the decorator or ``.override()`` for a ``@task``.
    ``default_args`` do not set it. It only has a meaning for an iterated task, so a task that
    is not iterated refuses it with a ``TypeError`` when the Dag is parsed, and so do
    ``.expand()`` and ``.expand_kwargs()``.

.. note::

    ``multiple_outputs`` is ignored by ``iterate()``. Each iteration's return value is pushed
    whole as ``return_value_<index>`` and the task's own return value is the lazy sequence over
    them, so a ``dict`` return annotation on the task does not fan its keys out into separate
    XComs the way it does with ``expand()``. Every key an iteration pushes or stores carries its
    index the same way: ``ti.xcom_push("foo", v)`` in iteration 2 lands under ``foo_2``, and so
    does ``task_state_store.set("foo", v)``, so iterations never overwrite each other's values.
    Reading them back follows the same rule: ``ti.xcom_pull(key="foo")`` in iteration 2, or with
    its own ``task_ids``, reads ``foo_2``, as ``task_state_store.get("foo")`` does; a pull from
    another task keeps its key. To read another iteration's value, use ``XCom.get_one``
    (``XCom.aget_one`` in an async operator) with the suffixed key, or read every value downstream
    through the task's lazy sequence.
    This holds in the iteration's own thread or coroutine. A ``threading.Thread`` the task starts,
    or ``loop.run_in_executor()``, does not inherit it: ``get_current_context()`` there returns
    the task's own context, whose ``ti`` and ``task_state_store`` add no index, so the iterations'
    keys overwrite each other. Use ``context["ti"]`` passed to the task, or start helpers with
    ``asyncio.to_thread()`` or ``contextvars.copy_context().run()``, which carry the iteration's
    context over.

When every iteration returns a page of items, for example one list of rows per API call,
``.flatten()`` on the task's output reads those pages as one sequence of items:

.. code-block:: python

    pages = fetch_page.iterate(page=range(10))  # each iteration returns a list of rows
    load_rows(pages.flatten())  # one sequence of rows, page boundaries gone

The flattened view expands each page one level: a page that is a list, tuple or set gives its
elements, and an element that is a list itself, such as a row of values, stays one item, as do
mappings, strings, bytes and scalars. It knows its length without reading a page, because the
iterated task tallies the item count of each value as it pushes it, and it keeps only the
page it is reading, so a downstream task can iterate it, index it or slice it while holding
one page in memory at a time. An ``iterate()`` over it holds two, the page its indexed tasks
use and the one they move on to, read once for all of them.

It follows the iterated task's result position by position: an iteration that was skipped is
left out, and one that returned ``None`` keeps its position as one item, ``None``, counted in
the length like any other.

The items are the same however the task was spread. A spread task pushes one chunk of results
per task instance; ``.flatten()`` reads the chunks as one sequence too, one chunk at a time, so
``fetch_page.spread(across=4).iterate(...)`` gives the same rows as the task above.

Calls chain, and each one expands exactly one level more, so the Dag states the depth it wants.
``.flatten(depth=2)`` is shorthand for two calls:

.. code-block:: python

    load_rows(pages.flatten())  # the rows of every page
    load_cells(pages.flatten().flatten())  # the cells of every row
    load_cells(pages.flatten(depth=2))  # the same

The item count is tallied for the first level only. The length of a second level is counted by
reading every page once, so an ``iterate()`` over it reads the pages twice: once to count, once
to use. Iterating it as a plain argument needs no length and reads every page once.

``expand()`` does not see the flattened length: the scheduler creates as many mapped task
instances as the upstream task has results, not as it has flattened items. Use ``iterate()`` to
run a task over the flattened items.

What ``iterate()`` does, and when
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``get_pokemon.iterate(url=list_pokemon())`` reads like a function call, but nothing is called
when the Dag file is parsed. As with ``expand()``, the line only *declares* a task:

1. **Parse time.** ``list_pokemon()`` returns an ``XComArg``, a reference to the value the task
   will return later. ``iterate()`` stores that reference in the definition of the
   ``get_pokemon`` task and makes ``list_pokemon`` its upstream. The body of ``get_pokemon`` does
   not run, and the number of items is not known.
2. **Scheduling.** The scheduler runs ``list_pokemon`` first, then creates one task instance for
   ``get_pokemon``. It never needs the number of items. The executor receives an ordinary task
   instance and knows nothing about the iteration.
3. **Run time.** On the worker, that task instance resolves the reference into the items and
   calls ``get_pokemon`` once per item, up to ``iteration_concurrency`` at a time.

Which arguments go where
^^^^^^^^^^^^^^^^^^^^^^^^

``iterate()`` follows the rule ``expand()`` already set, so a task moves from one to the other
by changing one word:

.. list-table::
   :header-rows: 1

   * - Call
     - Takes
     - Value seen by each iteration
   * - ``.partial(...)``
     - Arguments that stay the same. On an operator class also the task settings, such as
       ``iteration_concurrency`` or ``retries``; a ``@task`` takes those in the decorator or in
       ``.override(...)``, as it does for ``expand()``
     - The whole value, unchanged
   * - ``.iterate(...)``
     - Arguments that vary: each one is an iterable or an ``XComArg`` of one
     - One item of it
   * - ``.iterate_kwargs(...)``
     - One list of dicts, or an ``XComArg`` of one, as ``expand_kwargs()`` takes: each dict holds
       the arguments of one iteration
     - The values of its own dict

.. code-block:: python

    @task
    def get_pokemon(url: str, language: str): ...


    # Every iteration gets language="en" and one URL of the list.
    get_pokemon.partial(language="en").iterate(url=list_pokemon())

The iterated arguments are therefore passed to ``iterate()`` and not to ``partial()``:
``get_pokemon.partial(url=list_pokemon())`` would hand the whole list to every call as ``url``,
and ``iterate()`` without arguments is rejected when the Dag is parsed
(``TypeError: no arguments to iterate against``). Naming the iterated arguments in ``iterate()``
is also what tells them apart from the constant ones when a task has both.

``iterate()`` runs every combination of its arguments. When the arguments of an iteration belong
together, pass them as one dict per iteration to ``iterate_kwargs()``:

.. code-block:: python

    # Two iterations: ("pikachu", "en") and ("eevee", "fr").
    get_pokemon.iterate_kwargs(
        [
            {"url": "api/v2/pokemon/pikachu", "language": "en"},
            {"url": "api/v2/pokemon/eevee", "language": "fr"},
        ]
    )

Why Iterable Tasks?
---------------------------

IT is designed to address limitations of task mapping in specific scenarios:

- **Scheduler scalability**:
  Mapping creates one Task Instance per item, which can put pressure on the scheduler
  for very large datasets. IT avoids this by keeping execution within a single task.

- **Async multiplexing**:
  With Python-native async support in Airflow 3.2, IT allows multiple
  operations to share the same event loop within a single Task Instance.
  This enables efficient multiplexing of I/O-bound workloads.

- **Lower overhead**:
  No need to serialize, schedule, and track thousands of Task Instances.

- **Triggerer and deferrable-operator bottleneck**:
  Deferrable operators delegate async work to triggerers, which store yielded
  events directly in the Airflow metadata database. Unlike workers, triggerers
  cannot leverage a custom XCom backend to offload large payloads. This makes
  triggerers a bottleneck for sustained high-load async execution or workloads
  that return large results. Mapping deferrable operators
  amplifies the problem further. IT sidesteps triggerers entirely — iterations
  execute on workers, which scale more effectively and support custom XCom
  backends.

  A custom XCom backend is not the whole story for IT, though: each indexed task's result
  is also written to its checkpoint in the task state store, so that a retry can
  replay it instead of running the indexed task again. The checkpoints are written a round of
  ``iteration_concurrency`` indexed tasks at a time, one store entry per round, so an entry holds up to
  ``iteration_concurrency`` results. By default they land in the ``task_state_store`` table of the
  metadata database and stay there for the store's retention (``[state_store]
  default_retention_days``, 30 days unless configured). Expired entries are only removed when
  ``airflow state-store clean`` runs, so schedule it; with ``default_retention_days = 0`` they never
  expire. That suits small results; with large ones,
  only a database behind the task state store fills it as the XCom table would fill without an
  XCom backend, a worker logs a warning for every entry above ``[state_store]
  max_value_storage_bytes`` (64 KB unless configured), and on MySQL an entry cannot exceed 16 MiB.
  An entry the store refuses is written again in smaller ones, down to one result per entry; a
  single result it still refuses is logged as an error, and its indexed task runs again on a retry.

  A checkpoint is serialized the way the default XCom backend serializes, whatever XCom backend is
  configured. A result your own XCom backend stores but that serialization cannot handle is still
  pushed as an XCom, with a warning in the log, and gets no checkpoint: on a retry its indexed task
  runs again.

  So iterate over large results with object storage behind both: the XCom backend, and the task
  state store backend of the ``common.io`` provider, as for XComs::

      [workers]
      state_store_backend = airflow.providers.common.io.state_store.backend.StateStoreObjectStorageBackend

      [common.io]
      state_store_objectstorage_path = s3://conn_id@mybucket/task-state/

  The table then only holds a reference to each entry. ``state_store_objectstorage_threshold`` keeps
  small entries in the table, and ``state_store_objectstorage_compression`` compresses the others.
  This backend does not apply ``expires_at``: the checkpoints it writes stay until the object
  storage's own lifecycle rules remove them.

  For more on deferred vs async trade-offs, see :doc:`deferred-vs-async-operators`.

IT is especially useful for patterns such as:

- API pagination
- Bulk HTTP or database calls
- High-throughput async workloads
- Streaming or lazily-evaluated XCom results

Hooks as Building Blocks
^^^^^^^^^^^^^^^^^^^^^^^^

IT encourages a pattern where Dag authors call **hooks** directly from
``@task``-decorated functions rather than relying on operators. Operators are
wrappers around hooks and sometimes expose only a subset of the hook's
capabilities. By calling hooks directly, users gain full control over
concurrency, error handling, and batching.

For example, instead of using ``HttpOperator`` in deferrable mode (which
delegates to the triggerer for a single request at a time), an async
``@task`` can call :class:`~airflow.providers.http.hooks.http.HttpAsyncHook`
directly to perform many concurrent requests. With IT, the framework
handles the iteration, concurrency, and event-loop management
automatically — the Dag author only writes the per-item logic and decides
which strategy it wants to use.

This "hooks as building blocks" approach is especially powerful with async
hooks, where the shared event loop enables concurrent I/O without any
manual ``asyncio.gather`` or ``asyncio.Semaphore`` management.

For more examples of calling async hooks directly from tasks, see
:doc:`deferred-vs-async-operators`.

Inside a loop
-------------

An iterated task can be part of a loop. Its result is then read for one pass of the loop, which
the API server resolves. That needs an API server of this release or newer: with an older one,
a worker that was upgraded first fails the read with an error naming the server's version,
instead of taking the values of another pass.

Callbacks
---------

With IT the callbacks of the wrapped operator run per indexed task, against the indexed task's own
context, but not all at the same moment:

* ``on_success_callback`` and ``on_skipped_callback`` run as soon as the indexed task finished: its
  outcome is recorded first, then its result is pushed, then the callback runs, so the callback can
  read the result. A callback runs once per outcome. A retry replays an indexed task that succeeded
  or skipped without running its callback again, and replays the XComs the callback pushed and the
  outlet events it emitted. When the attempt ended before the callback could run (the result
  push failed, the task timed out or was killed at that moment), the retry that replays the indexed
  task runs it then. The checkpoint is written with the round it belongs to (see
  :ref:`iterate-clear`), so after a hard kill (``SIGKILL``, out of memory) the indexed tasks of the
  last round run again on the retry, and their success callbacks fire again, as the work of an
  operator killed during ``execute`` runs again. A success callback must therefore be idempotent:
  one that sends a notification or writes a row can do so twice for the same item.
* ``on_failure_callback`` and ``on_retry_callback`` of a failed indexed task wait until every
  indexed task has run, because whether the task is retried depends on all of them: an
  ``AirflowFailException`` in one indexed task fails the whole task without a retry. Once the task's
  fate is known, every failed indexed task gets the callback that matches it, one after another:
  ``on_retry_callback`` when the task is retried, ``on_failure_callback`` when it is not. When a
  ``retry_policy`` reschedules the task (every failed indexed task must be one it reschedules),
  neither fires: the task runs again under the same try number and resumes from its checkpoints.
  Past the decision's ``max_reschedules`` the task is retried or failed as for any other failure,
  and the callbacks fire as above.
* A failure that belongs to no indexed task fires no callback: an error while resolving the input,
  before any indexed task exists, or indexed tasks cancelled because the task's
  ``execution_timeout`` ran out (the indexed task the timeout struck is reported like the other
  failures), or indexed tasks pulled into a free slot before a kill and never started. The iterated
  task carries no task-level callbacks of its own.
* Listeners (``on_task_instance_running``, ``on_task_instance_success``,
  ``on_task_instance_failed``) fire once, for the iterated task instance, when the runner reports
  its state; an indexed task has no task instance of its own and fires none. With ``.expand()`` they fire
  once per mapped task instance.

.. _iterate-clear:

Retries and clears
------------------

Each indexed task records a checkpoint when it finishes, and the checkpoints are written to the
task state store a round of ``iteration_concurrency`` at a time, as one entry per round, plus one for
what is left when the attempt ends. A run over ``n`` items makes about ``n / iteration_concurrency``
writes instead of ``n``, and a retry reads them back once, when it starts: indexed tasks that
succeeded or skipped keep that outcome, and only the others run again. The retry keeps only the
outcomes from that read, not the results: a round's results are read again when its indexed tasks
are replayed, a few rounds at a time, so a retry's memory does not grow with the input. A round
that cannot be written is kept and written again a round later, in smaller entries. An attempt
killed hard loses what it had not written yet, its last round unless a write failed before, and
those indexed tasks run again.

A task that is asked to stop (``SIGTERM``: a drained node, missed heartbeats, the supervisor
enforcing ``execution_timeout``) kills the indexed tasks in flight through their ``on_kill``,
starts no other, and ends as a failure. Like a plain task it is retried when it has retries left,
unless the API server ordered the stop, and the retry resumes from the checkpoints of the indexed
tasks that had finished. A sync iteration stuck in blocking code cannot be interrupted: when its
``on_kill`` does not make it return, the task stops waiting for it within about half a minute and
ends as killed, and the iteration's thread ends with the worker process.

A checkpoint is only replayed for the input it was written for. Each one carries a fingerprint of
its indexed task's input, so that a retry after the upstream was cleared and returned other values
runs the indexed tasks again instead of replaying results for the old values. An input that cannot
be fingerprinted (one the serializer does not handle, such as a ``pathlib.Path`` or ``bytes``) has
no checkpoint it can be matched to: its indexed task runs again on every retry, with a warning in
the log.

What a clear does depends on whether it keeps the task state, where the checkpoints live:

A clear discards the task state by default, whichever way it is asked for: **Clear** on the task
instance or on the Dag run in the UI, the ``clearTaskInstances`` and Dag run clear endpoints, and
the clear of downstream tasks that comes with marking a run failed or successful. Every indexed
task then runs again. The task state is kept only when **Keep task state and resume** is ticked
(``keep_task_state``, off by default).

One exception: a clear only deletes the task state kept in the metadata database. With a custom
``[state_store] backend`` the checkpoints live in that backend, which a clear does not touch, so
a cleared task resumes from them as if the task state had been kept. (With a ``[workers]
state_store_backend`` the database rows a clear deletes are the references to the stored results:
the task runs again, and the stored objects stay until the storage's own lifecycle removes them.)

With the task state kept, a clear after a failed attempt runs only the indexed tasks that did not
succeed or skip, as a retry does. A clear after an attempt whose indexed tasks all finished runs
every indexed task again: what they produced was already handed downstream.

Comparison
----------

.. list-table::
   :header-rows: 1

   * - Aspect
     - Mapped tasks
     - Iterable Tasks (IT)
   * - Task Instances
     - One per item
     - Single Task Instance
   * - Scheduler load
     - High for large iterables
     - Minimal
   * - Execution model
     - Distributed across workers
     - In-process iteration
   * - Concurrency
     - Parallel tasks
     - Sync or async within one task
   * - Async support
     - Limited (per task)
     - Strong (shared event loop, multiplexing)
   * - SDK calls in an async task
     - Sync or async: each task instance has its own channel to the supervisor
     - Async preferred: the iterations share one channel and one loop, a sync call holds up every
       iteration for its round trip
   * - Pools
     - Each task instance reserves its ``pool_slots``
     - ``pool_slots`` reserved once, while up to ``iteration_concurrency`` iterations run
   * - ``execution_timeout``
     - Each task instance gets it for its item
     - The one task instance gets it once, for all the iterations together; no limit applies to a
       single iteration
   * - Retry behavior
     - Per item
     - Whole task retries, but checkpointed indexed tasks are skipped
   * - Clear
     - Each cleared task instance runs again
     - Depends on how the task is cleared and whether the task state is kept; see
       :ref:`iterate-clear`
   * - Skipped items
     - A skipped task instance pushes no XCom. Downstream tasks with ``all_success`` are skipped;
       with ``none_failed`` they run over the other items
     - A skipped iteration is left out of the result, but the skip stays inside the task: once
       other iterations succeeded, the task succeeds and every downstream task runs over the other
       items, ``all_success`` included. Only when every iteration skips is the task skipped, and
       downstream tasks with it as after a skipped task
   * - Items that return ``None``
     - The task instance pushes no XCom and is not counted: a downstream ``.expand()`` over the
       output runs over the values that exist, and positions shift
     - The iteration pushes no XCom but keeps its position: the result reads ``None`` there, and a
       downstream ``.expand()`` over it runs over that ``None``
   * - Asset events
     - One event per mapped task instance that emits to an asset
     - One event per asset for the whole task instance: indexed tasks emitting to the same asset are
       merged into it, their ``extra`` with the last indexed task to finish winning, partitions and
       alias events accumulated. A per-file ``Metadata`` pattern from ``.expand()`` produces one
       event here
   * - Empty input
     - The mapped task is skipped, and so are downstream tasks with ``all_success``; one that
       still runs (``none_failed``) reads an empty sequence
     - The same: the task is skipped, and its result reads as an empty sequence
   * - A task that failed
     - The mapped task instances that succeeded keep their XComs: a downstream task that still
       runs (``all_done``) reads those
     - The task pushes its result only when it succeeds: a downstream task that still runs reads
       ``None``, although the iterations that succeeded did push their values
   * - A result passed on
     - A downstream task that returns the values it was given stores them
     - The same when the task returns the result itself: only the iterated task stores its result
       as a reference to its per-iteration XComs. A result returned inside a dict, list or tuple
       is stored as that reference, which reads nothing once the iterated task is cleared or
       retried: return ``list(result)`` there
   * - A :ref:`Dag result <apache-airflow:dag-result>` task (``@result``)
     - The Dag run's result holds a list with one value per mapped task instance
     - The Dag run's result holds the reference to the per-iteration XComs, not their values. To
       return the values, mark a downstream task that returns ``list(result)`` as the result task
   * - An iteration that ends the process (``SystemExit``, ``KeyboardInterrupt``)
     - That task instance fails and is retried like any other failure
     - The whole task fails at once, without a retry
   * - Rendered templates, extra links, operator colour in the UI
     - The wrapped operator's
     - Not shown: the one task instance is the iterating task, which has no template fields or
       links of its own
   * - ``on_failure_callback`` for a task killed from outside the worker
     - Run by the Dag processor
     - Not run: the callbacks belong to the iterations, which only the worker knows
   * - Observability
     - Per item in UI
     - Aggregated in a single task
   * - ``map_index_template``
     - Names each mapped task instance after its item
     - Not applied: the one task instance has no item of its own to be named after
   * - Triggerer dependency
     - Deferrable mapped tasks rely on triggerers
     - No triggerers involved
   * - Deferral / reschedule
     - Supported (each item has its own task instance)
     - Not supported: a sensor whose ``reschedule`` mode is set in ``.partial()`` or in
       ``default_args`` is refused when the Dag is parsed, and an iteration that defers or
       reschedules at run time fails the task without a retry
   * - XCom backend
     - Workers support custom XCom backends
     - Workers support custom XCom backends (triggerers do not); each indexed task's result is also
       checkpointed in the task state store, so large results need an object storage
       ``state_store_backend`` too
   * - Use case
     - Independent, trackable units of work
     - High-throughput or streaming workloads

The following table illustrates these differences using the Pokémon example from above:

.. list-table::
   :header-rows: 1

   * - Pattern
     - Task Instances
     - Work Per Task
   * - ``get_pokemon.expand(url=urls)``
     - 100
     - 1 Pokémon
   * - ``get_pokemon.iterate(url=urls)``
     - 1
     - 100 Pokémon
   * - ``get_pokemon.spread(across=2).iterate(url=urls)``
     - 2
     - ~50 Pokémon each

When to Use Mapped Tasks
------------------------

Prefer mapped tasks when:

- Each item must be independently tracked in the UI.
- You need fine-grained retries per item.
- Tasks are long-running or resource-intensive.
- Work should be distributed across multiple workers.
- Scheduling decisions should be made per item.
- You need deferrable operators or reschedule-mode sensors — these work natively with mapped tasks,
  since each mapped item has its own task instance to defer or reschedule.

When to Use Iterable Tasks
-----------------------------------

Prefer IT when:

- You are processing large numbers of small items.
- Scheduler overhead becomes a concern.
- You are using async operators and want to leverage a shared event loop.
- Workloads are I/O-bound and benefit from multiplexing.
- Fine-grained observability per item is not required.

When **not** to use IT
-----------------------

Avoid Iterable Tasks when:

- Each item represents a long-running or CPU-bound computation: the iterations share one
  process, so the GIL keeps CPU-bound Python code from running in parallel.
- You require detailed visibility per item in the Airflow UI.
- Work must be distributed across multiple worker nodes.
- Indexed tasks need to defer (deferrable operators) or reschedule (reschedule-mode sensors) — an
  indexed task has no task instance of its own in the scheduler to defer or reschedule against, so
  either raises a non-retryable failure instead of pausing.
- .. _iterate-identity:

  The operator finds its remote work by the task instance's identity. ``ti.map_index`` is ``-1`` in
  every iteration: it is the iterated task instance's, and ``ti.index`` is the indexed task's
  position in the input. Every indexed task runs as the one iterated task instance, with its
  ``dag_id``, ``task_id``, ``run_id`` and ``map_index``, so those cannot tell the indexed tasks
  apart. The ``KubernetesPodOperator`` looks its pod up by them
  on every run. With ``durable`` (the default; ``reattach_on_restart`` before it) it looks before
  creating one: an indexed task that finds the running pod of a sibling takes it for its own and
  creates none, and one that finds several fails. With ``durable=False`` it creates its pod and
  looks afterwards: finding a sibling's pod too, it keeps the newest and deletes the other under
  the default ``on_finish_action="delete_pod"``. Under ``.iterate()`` it therefore needs a label that names the
  indexed task, ``labels={"index": "{{ ti.index }}"}``: its lookup includes the operator's own
  labels, and every template of an indexed task renders against the indexed task's own ``ti``. An
  operator that takes no labels and only looks its work up when it reattaches, such as the
  ``EcsRunTaskOperator`` (``reattach=True`` builds its ``startedBy`` from the same fields), needs
  reattachment turned off. Otherwise map the task with ``.expand()``.

.. tip::

   IT is a **third execution option** alongside task mapping and
   deferrable operators. It is not intended as a replacement for either.
   Triggerers remain the right choice for long-running polling or waiting tasks
   (e.g., monitoring a remote job or waiting for a Kubernetes pod to complete).

Combining mapping and IT (Task Spreading)
-----------------------------------------

Mapping and IT are not mutually exclusive in principle. *Task Spreading*
uses mapping to spread a large dataset across ``across`` task instances,
where each mapped task instance then iterates over its share using IT.

For example, downloading 17,000 files with ``.spread(across=17).iterate(url=urls)``
creates 17 mapped task instances. Each task instance streams the *same*
underlying iterable but only keeps the items routed to it round-robin (item
``i`` goes to task instance ``i % 17``), then iterates over those ~1,000 files
using a shared event loop for concurrent I/O. ``across`` is keyword-only:
``spread(17)`` is rejected, because a bare number could be read as a chunk
length as easily as a task instance count.

``across`` may also be an ``XComArg`` — the return value of a plain, non-mapped
upstream task — when the right number of task instances is only known at run
time, e.g. ``.spread(across=count_instances()).iterate(url=urls)``. The upstream
becomes an ordinary dependency of the spread task. The scheduler never reads
the XCom value: the worker pushes the integer as the ``mapped_length`` of that
push, which lands in the ``task_map`` table exactly like a mapped task's
length, and the scheduler creates that many task instances from it; every task
instance then resolves the same XCom to pick its round-robin share. The value
must be an integer of at least 1 (``0`` leaves nothing to run; ``1`` is a single
task instance, as a literal ``across=1`` is, so a DAG can take the count from a
parameter without a branch) and at most ``core.max_map_length``, or the upstream
task fails at push time; ``.map()``/``.zip()`` results, pushed keys and mapped
upstreams are rejected at parse time.

.. note::

   ``across`` is the number of task instances to create, **not** a chunk length —
   items are distributed round-robin, not split into ``across`` contiguous
   chunks (this differs from :func:`itertools.batched`). The distinction
   matters because the scheduler fixes the task instance count *before* the
   task runs, when only ``across`` is known: with round-robin, that count is
   simply ``across`` itself, a constant chosen independently of how many items
   the input holds. A contiguous-chunk scheme would instead need
   ``ceil(total_items / across)`` task instances, and the item count is only
   known once the task has resolved its input.

   A consequence is that the upstream value is not subject to
   ``core.max_map_length``: only ``.expand()`` needs the item count to size its
   fan-out, so only its upstream is length-checked. A ``.spread().iterate()``
   can consume inputs far larger than that limit.

This pattern would provide:

- **Coarse-grained retry**: if a task instance fails, only its share is retried — not all 17,000 items.
- **Reduced scheduler load**: the scheduler manages task instances (e.g., 17) instead of individual items (17,000 tasks).
- **High throughput within each task instance**: async I/O processes items concurrently inside each task.

Like ``iterate()`` on its own, ``.spread(across=2).iterate(url=list_pokemon())`` only declares
the task when the Dag is parsed. ``across`` is stored in the task definition, so the scheduler
creates the 2 task instances without knowing how many items there are, and the executor
receives 2 ordinary mapped task instances. Each of them picks its own share of the upstream
value when it runs on the worker.

Why ``spread()`` and ``iterate()`` are separate calls
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

``spread()`` says over *how many task instances* the work goes and accepts nothing but
``across``; ``iterate()`` says *over what* and takes the arguments of the task. A single call
such as ``get_pokemon.spread(across=2, url=list_pokemon())`` is rejected with a ``TypeError``.

Keeping the setting apart from the task's arguments means the two cannot clash. A task that has
an argument of its own named ``across`` still receives it:

.. code-block:: python

    @task
    def get_pokemon(url: str, across: str): ...


    # The first ``across`` is the number of task instances, the second the task's own argument.
    get_pokemon.spread(across=2).iterate(across=["en", "fr"], url=list_pokemon())

It also means ``iterate()`` reads the same with or without ``spread()``: adding or removing
``.spread(across=N)`` changes how many task instances share the work and nothing else.

Relationship with Async Operators
----------------------------------

IT complements async operators introduced in Airflow 3.2 and is the natural next step in that
evolution: async operators make a single I/O call non-blocking, while IT applies that same
non-blocking call repeatedly across a dataset within one task.

- Async operators allow concurrent I/O within a single task.
- IT allows you to *apply an operator repeatedly* over a dataset within that same task.

Together, they enable patterns such as:

- Efficient API pagination
- Concurrent request batching
- Streaming data processing

Unlike task mapping, where each mapped task runs in its own execution context,
IT allows all iterations to share the same event loop, enabling true multiplexing.

Because IT executes on workers rather than triggerers, it also benefits from the
full worker environment: custom XCom backends, Edge Worker support, and the
scalability of execution frameworks such as Celery.

For more details on async execution, see :doc:`deferred-vs-async-operators`.

Future Outlook
--------------

As Python's async ecosystem evolves, IT tasks will benefit from improved
introspection and tooling. For example, Python 3.14 introduces new
`asyncio introspection capabilities <https://docs.python.org/3/whatsnew/3.14.html#whatsnew314-asyncio-introspection>`_
that could eventually enable structured progress reporting in the Airflow UI
for IT tasks — providing per-item visibility without the overhead of per-item
task instances.
