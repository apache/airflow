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

.. _typescript-sdk:

TypeScript SDK
==============

|experimental|

The TypeScript SDK lets you write Airflow Dags and tasks in TypeScript, or plain JavaScript, and run them on
Node.js. There are two ways to use it:

* **Dag definition.** The schedule, the tasks, their options and the dependencies between them are all written
  in TypeScript, with no Python file involved. See :ref:`typescript-sdk/dag-definition`.
* **Python Dag with stub TaskHandler.** A Python Dag declares the tasks with ``@task.stub`` and wires them
  together, and a TypeScript ``TaskHandler`` implements each one. See :ref:`typescript-sdk/stub-tasks`.

Both use the same task API and the same build tool, and one bundle can serve both.

The SDK is the ``@apache-airflow/ts-sdk`` npm package (ESM-only). Its API may change.

.. warning::

  Install an available release from npm. To try an unreleased change, build it from source in the
  `ts-sdk/ <https://github.com/apache/airflow/tree/main/ts-sdk>`__ directory of the Airflow repository
  and depend on it locally (see ``ts-sdk/example/`` for a working setup).

.. seealso::

  For the full API reference (``Dag``, ``Bundle``, ``TaskHandler``, ``withArgNames``, the task getters,
  ``TaskClient``, supporting types, and exceptions), see the
  `TypeScript SDK API reference <https://airflow.apache.org/docs/ts-sdk/stable/>`__.

.. contents:: Contents
   :local:
   :depth: 2

Prerequisites
-------------

* Node.js 22 or later on the Airflow workers. A Dag declared in TypeScript also needs Node.js on the Dag
  processor, which runs the bundle to read the Dag. To add Node.js to the Airflow image, extend it as
  described in :doc:`docker-stack:build`. If ``node`` is not on the ``PATH``, set the coordinator's
  ``node_executable`` (see :ref:`typescript-sdk/coordinator-config`).
* The ``apache-airflow-task-sdk`` package, installed with Airflow, provides
  :class:`~airflow.sdk.coordinators.node.NodeCoordinator`, which runs the TypeScript code. No other Python
  package is needed.
* A TypeScript project with the SDK installed (see :ref:`typescript-sdk/create-project`).

.. _typescript-sdk/create-project:

Create a project
----------------

There is no project template, so start from an empty npm project. The SDK is ESM-only and the Dag file uses
top-level ``await``, so the project has to be an ES module. Install the SDK, ``esbuild`` to build the bundle,
and TypeScript to type check the Dag:

.. code-block:: bash

    mkdir my-dags && cd my-dags
    npm init -y
    npm pkg set type=module
    npm install @apache-airflow/ts-sdk
    npm install --save-dev esbuild typescript @types/node

Add a ``tsconfig.json`` that resolves modules the way Node.js does:

.. code-block:: json

    {
      "compilerOptions": {
        "target": "ES2022",
        "module": "NodeNext",
        "moduleResolution": "NodeNext",
        "strict": true,
        "noEmit": true,
        "types": ["node"]
      },
      "include": ["src"]
    }

``airflow-ts-pack`` builds the bundle without type checking it, so a Dag with a type error still builds. Run
``npx tsc`` before building to catch mistakes such as a misspelled task input.

.. _typescript-sdk/quick-start:

Quick start
-----------

This example declares a whole Dag in TypeScript, builds it into a bundle, and deploys it, with no Python
file involved.

Declare a Dag in ``src/main.ts``:

.. code-block:: typescript

    import { Bundle, Dag } from "@apache-airflow/ts-sdk";

    const dag = new Dag("ts_hello", { schedule: "@daily", queue: "typescript" });

    const extract = async (): Promise<number> => 42;
    const report = async ({ rows }: { rows: number }) => {
      console.log(`extracted ${rows} rows`);
    };

    const extracted = dag.task("extract", extract);
    dag.task("report", report, { rows: extracted });

    await new Bundle(dag).serve();

Type check it, then build it into a single file:

.. code-block:: bash

    npx tsc
    npx airflow-ts-pack src/main.ts --outdir dist

Make sure ``dist/bundle.min.mjs`` is in a Dag bundle, for example the default ``dags-folder`` bundle, which
reads the ``[core] dags_folder`` directory (see :doc:`Dag bundles </administration-and-deployment/dag-bundles>`).
Then send the ``typescript`` queue to the Node.js coordinator in ``airflow.cfg``:

.. code-block:: ini

    [sdk]
    coordinators = {"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator"}}
    queue_to_coordinator = {"typescript": "ts"}

Airflow reads the bundle like any other Dag file: ``ts_hello`` shows up in the UI, runs on its schedule,
and ``report`` receives the value ``extract`` returned.

.. _typescript-sdk/dag-definition:

Declaring a Dag in TypeScript
-----------------------------

Tasks and their inputs
~~~~~~~~~~~~~~~~~~~~~~

``dag.task(taskId, handler, inputs)`` declares a task, places it in the Dag with its inputs, and returns a
reference to its result. The references you pass as inputs are the dependencies:

.. code-block:: typescript

    import { Dag } from "@apache-airflow/ts-sdk";

    const dag = new Dag("ts_etl");

    const extract = async (): Promise<number> => 42;
    const transform = async ({ rows, region }: { rows: number; region: string }) => rows * 2;
    const load = async ({ total }: { total: number }) => {};

    const extracted = dag.task("extract", extract);
    const total = dag.task("transform", transform, { rows: extracted, region: "us" });
    dag.task("load", load, { total });

A handler takes one object of named arguments, and the inputs name each one. An input is either the reference
another ``dag.task`` returned, which makes this task wait for that task and receive its value, or a literal
JSON value such as ``"us"``. A task with no arguments takes no inputs, and a single argument is named like any
other: ``{ total }``.

The compiler checks every input: an argument left out, a misspelled one, and a literal of the wrong type are
all compile errors.

The argument type can be a named interface, and the handler a function declared anywhere, including in another
module. This is also how a task passes data to the next one:

.. code-block:: typescript

    interface Summary {
      total: number;
      regions: number;
    }

    interface ReportArgs {
      summary: Summary;
      label: string;
    }

    export async function report({ summary, label }: ReportArgs) {
      console.log(`${label}: ${summary.total} rows in ${summary.regions} regions`);
    }

    const summarize = async (): Promise<Summary> => ({ total: 42, regions: 2 });

    dag.task("report", report, { summary: dag.task("summarize", summarize), label: "nightly" });

``report`` receives the object ``summarize`` returned as ``summary``, and the literal ``"nightly"`` as
``label``. Values move between tasks as XComs, so a task returns data JSON can hold (see
:ref:`typescript-sdk/types`).

A few rules keep the graph honest:

* A reference has to be the input itself. One placed inside an array or an object is treated as a literal and
  draws no dependency.

Task ids
~~~~~~~~

The task id may be left out, in which case it is the handler's function name:

.. code-block:: typescript

    const extracted = dag.task(async function extract(): Promise<number> {
      return 42;
    });

``airflow-ts-pack`` keeps function names, so building the bundle never renames a task. A handler with no name
of its own, such as an arrow function written inline, needs an id: pass it first, or set ``taskId`` in the
task's options. Give it in one place only.

A task id you write is made of letters, digits, dashes and underscores.

Dag and task options
~~~~~~~~~~~~~~~~~~~~

``new Dag`` and ``dag.task`` both take an object of Airflow options, after the id for ``new Dag`` and after the
inputs for ``dag.task``. The fields are Airflow's own,
spelled in camelCase, and a misspelled one is a compile error:

.. code-block:: typescript

    const dag = new Dag("ts_etl", {
      schedule: "@daily",
      catchup: false,
      tags: ["etl"],
      queue: "typescript",
    });

    const loaded = dag.task("load", loadRows, { total }, { retries: 2, retryDelay: 30 });
    dag.task("cleanup", cleanup, undefined, { triggerRule: "all_done" });

A task with no inputs takes ``undefined`` in their place when it has options.

``schedule`` accepts ``@once``, ``@continuous``, a cron expression, or a cron preset such as ``@daily``. Leave
it out for a Dag that only runs when triggered. A cron schedule runs in UTC.

Every task of the Dag runs on the Node.js coordinator, so it needs a queue that
:ref:`queue_to_coordinator <typescript-sdk/coordinator-config>` sends there. Set ``queue`` once on the Dag and
each task inherits it. A task's own ``queue`` wins over the Dag's. A ``queue`` that is set cannot be blank.

Dag and task params
~~~~~~~~~~~~~~~~~~~

``params`` on a Dag declares the values a run may set through its ``conf``, as :doc:`Params
</core-concepts/params>` do in Python. Each param is an object with a ``value``, its default, and an optional
``description`` and ``schema``. The ``schema`` is a JSON Schema, such as ``{ type: "integer", minimum: 1 }``.
A Dag param with no default is ``{ required: true }``: a run that does not supply it in ``conf`` is rejected.
A ``value`` of ``null`` is a default like any other, so the run passes when the schema allows null.

.. code-block:: typescript

    const dag = new Dag("report", {
      params: {
        region: { value: "us", schema: { enum: ["us", "eu"] } },
        days: { value: 7, description: "Days to report", schema: { type: "integer", minimum: 1 } },
        owner: { required: true, schema: { type: "string" } },
      },
    });

    dag.task("report", report, undefined, { params: { dryRun: { value: false } } });

Airflow builds the trigger form from the Dag's params and validates the ``conf`` of each run against them, so a
run with ``region: "asia"`` or without ``owner`` is refused with a ``400``. A task's own ``params`` are added
on top of the Dag's, and a task's param replaces a Dag param of the same name for that task. Airflow checks the
``conf`` against the Dag's params only, so a run that leaves out a ``required: true`` param of a task is still
created. The worker then fails that task before it starts, with ``Invalid params``.

A param is a ``value`` or ``required: true``, never both and never neither, and the ``value`` and the
``schema`` have to be JSON. Neither can hold ``undefined``, such as an optional ``minimum`` that was not set,
which Airflow would read as ``null``: leave the key out instead. A ``schema`` cannot have a ``default``,
``description`` or ``source`` key, which Airflow reads as the param's own, or a ``self`` key, which makes the
Dag fail to load. A param name cannot be empty, which Python allows.

The trigger form lists the params in the order of the object's keys. JavaScript puts the keys that look like
an array index, such as ``"10"``, first and in numeric order, so such params come before the others whatever
order they are written in.

A Dag with a ``schedule`` cannot have a param with no default, as in Python: ``new Dag`` throws. That covers
``"@once"``, ``"@continuous"`` and a cron expression. Only a Dag with no schedule can have a
``required: true`` param, because the scheduler creates runs without a ``conf``.

The SDK does not check a default against its schema when the Dag is defined, because it has no JSON Schema
validator. Airflow validates the Dag's params when it creates a run. For a default that does not match its
schema, the scheduler logs "Failed creating DagRun" and creates no run, and a manual trigger that does not give
a valid value is refused with a 400. For a task's param, the run is created, and unless its ``conf`` gives a
valid value, the worker fails the task before it starts, with ``Invalid params``. Check the defaults against
their schemas yourself.

Order-only dependencies
~~~~~~~~~~~~~~~~~~~~~~~

When a task only has to run after another, without receiving its value, draw the dependency between the
references with ``before`` and ``after``, the TypeScript spelling of Python's ``>>`` and ``<<``:

.. code-block:: typescript

    const loaded = dag.task("load", load, { total });
    const cleaned = dag.task("cleanup", cleanup);

    loaded.before(cleaned);                // loaded >> cleaned
    cleaned.after(loaded, extracted);      // [loaded, extracted] >> cleaned

Both take any number of references, and drawing a dependency that already exists changes nothing. Each returns
the reference it was called on, so ``loaded.before(cleaned).before(notified)`` draws both from ``loaded``.

Pass a value as an input when the downstream task needs it, and use ``before`` or ``after`` when it only needs
to run in order.

To label an edge the way Python's ``Label`` does, pass ``Label.of(text).on(reference)`` to ``before`` or
``after``. The text comes before the reference. That way the text sits between the two tasks of the edge in
the code, just as the label sits between them in the graph:

.. code-block:: typescript

    import { Label } from "@apache-airflow/ts-sdk";

    checked.before(Label.of("rows found").on(processed), Label.of("no rows").on(notified));
    cleaned.after(Label.of("always").on(loaded));      // loaded >> Label("always") >> cleaned

``on`` also takes several references and puts the same label on the edge to or from each of them:

.. code-block:: typescript

    // loaded >> Label("forks") >> [reportedEmpty, notified]
    loaded.before(Label.of("forks").on(reportedEmpty, notified));

Pass the value that ``on`` returns only to ``before`` or ``after``. Calling ``before`` or ``after`` on that
value throws an error. Redrawing an existing edge, including one an input drew, labels it. That is also how
to label the branches of ``dag.if`` or ``dag.switch`` (see below):

.. code-block:: typescript

    const rowCheck = dag.if("has_rows", hasRows, { total });
    rowCheck.whenTrue(loaded).whenFalse(reportedEmpty);
    rowCheck.before(Label.of("rows found").on(loaded), Label.of("no rows").on(reportedEmpty));

Task groups
~~~~~~~~~~~

``dag.taskGroup(groupId)`` opens a group with the same ``task``, ``taskGroup``, ``if`` and ``switch`` methods
as the Dag. Every id declared in it is prefixed with the group's, as in Python:

.. code-block:: typescript

    const staging = dag.taskGroup("staging");
    const staged = staging.task("stage_rows", stageRows);            // task id "staging.stage_rows"
    staging.taskGroup("checks").task("nulls", checkNulls);           // task id "staging.checks.nulls"

    staging.before(loaded);                                          // staging >> loaded

A group takes ``before`` and ``after`` too, which orders the whole group against a task or another group.

Tasks and groups share one id namespace, so a Dag cannot hold both a task and a group called ``staging``. The
``.`` is added by the group, so an id you write cannot contain one.

Pass ``{ prefixGroupId: false }`` to keep the ids declared in a group as written, as ``prefix_group_id=False``
does in Python; they then have to be unique across the Dag. A group id is made of letters, digits, dashes and
underscores, and is at most 200 characters.

The same object takes the other options of Python's ``TaskGroup``: ``groupDisplayName``, ``tooltip``, ``docMd``,
``uiColor`` and ``uiFgColor``, each a string the UI shows as it does for a Python group.

.. code-block:: typescript

    const transform = dag.taskGroup("transform", {
      groupDisplayName: "Transform",
      tooltip: "cleans the rows",
      uiColor: "#f0f0f0",
    });

Conditional branching
~~~~~~~~~~~~~~~~~~~~~

``dag.if`` declares a task from a handler that returns a boolean, and names the task each outcome runs:

.. code-block:: typescript

    async function hasRows({ total }: { total: number }): Promise<boolean> {
      return total > 0;
    }

    dag.if("has_rows", hasRows, { total }).whenTrue(loaded).whenFalse(reportedEmpty);

As with ``dag.task``, the task id comes first, as in ``dag.if("has_rows", hasRows, { total })``, or is the
handler's name when it is left out. The inputs follow the handler, and an optional last argument takes task
options. The compiler checks that the handler returns a boolean. ``whenTrue`` and ``whenFalse`` can be
called in either order. ``whenTrue`` is required, and a condition without it fails when the Dag is read;
``whenFalse`` is optional: without it, the ``whenTrue`` task is skipped when the condition is false.

The tasks a condition guards take no input from it. To use a value the condition computed, read it with
``getClient().getXCom``.

The side not taken is skipped, and stays skipped if it is cleared later. Only the tasks named here are
skipped, so a task that both sides lead to still runs. This differs from Python's ``@task.branch``, which
skips every direct downstream task it did not choose.

Multi-way branching
~~~~~~~~~~~~~~~~~~~

``dag.switch`` declares a task from a handler that returns the reference of the task to run, and lists the
candidates:

.. code-block:: typescript

    const daily = dag.task("publish_daily", publishDaily);
    const weekly = dag.task("publish_weekly", publishWeekly);

    async function pickCadence() {
      const cadence = await getClient().getVariable("cadence");
      return cadence === "weekly" ? weekly : daily;
    }

    dag.switch("pick_cadence", pickCadence).case(daily).case(weekly);

It takes its id, inputs and options as ``dag.if`` does: the id first, or the handler's name when it is left
out. A case is a task reference, so the compiler checks it exists,
and renaming a handler cannot silently change which task runs. The deciding task's value is the id of the
task it chose.

Exactly one case runs, and there is no default: a decider that returns anything else fails, naming what it
returned and what it could have returned. To run several tasks together on one outcome, put them behind a
single task, or give each its own ``dag.if``.

Task loops
~~~~~~~~~~

``loop`` runs a task group again and again, up to ``maxIterations``, until its handler says stop. The handler
runs after every iteration as the loop's gate task, and ``getLoop()`` gives a task its iteration and the
previous iteration's result:

.. code-block:: typescript

    import { getLoop, type LoopDecision, type XComSequence } from "@apache-airflow/ts-sdk";

    type Metrics = { estimate: number; error: number };

    const refine = dag.taskGroup("refine");

    const improve = async () => {
      const loop = await getLoop();
      const estimate = loop.getPrevious<Metrics>()?.estimate ?? 1.0;
      return (estimate + 2.0 / estimate) / 2.0;
    };
    const evaluate = ({ estimate }: { estimate: number }) => ({
      estimate,
      error: Math.abs(estimate * estimate - 2),
    });

    async function accurateEnough({ result }: { result: Metrics }): Promise<LoopDecision> {
      return { stop: result.error < 1e-6, reason: `error ${result.error.toExponential(1)}` };
    }

    const report = async ({ history }: { history: XComSequence<Metrics> }) => {
      console.log(`settled after ${await history.length()} iterations`);
    };

    const estimate = refine.task("improve", improve);
    const evaluated = refine.task("evaluate", evaluate, { estimate });
    const refinement = refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });

    // every iteration's Metrics, as an XComSequence
    dag.task("report", report, { history: refinement.all(evaluated) });
    refinement.before(dag.task("cleanup", () => {}));   // after the whole loop

A handler that throws ``SkipError`` skips the gate, as in Python.

Without a handler, ``poll.loop({ maxIterations: 3 })`` runs the group a fixed number of times. A task outside
the loop reads a body task's output through the loop's ``all()``, which gives every iteration's value as an
``XComSequence``. See :ref:`loops-and-mapped-tasks` for when to use a loop. The API reference for
`loop <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/taskgroupref/#loop>`__,
`LoopRef <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/loopref/>`__,
`getLoop <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/getloop/>`__ and
`XComSequence <https://airflow.apache.org/docs/ts-sdk/stable/module/authoring/xcomsequence/>`__ lists the rules
a loop follows.

Setup and teardown tasks
~~~~~~~~~~~~~~~~~~~~~~~~

``setup`` and ``teardown`` sit beside ``task`` on a Dag and on a task group, and take the same arguments. A
setup prepares what the tasks after it use. A teardown cleans up, and runs once the tasks between it and its
setups are done, even when they fail, as long as its setup succeeded. A teardown is paired with the setups
upstream of it, so draw the edge from the setup by passing its result or with ``after``.

.. code-block:: typescript

    const clusterId = dag.setup("create_cluster", async (): Promise<string> => startCluster());
    const queried = dag.task("run_query", runQuery, { clusterId });
    dag.teardown("delete_cluster", stopCluster, { clusterId }, { onFailureFailDagrun: true }).after(queried);

A teardown takes the options of a task without ``triggerRule``, which is always ``all_done_setup_success``,
and ``onFailureFailDagrun``, which fails the Dag run when the teardown fails. A ``triggerRule`` on a teardown
throws, as it does for Python's ``@teardown`` decorator, and so does ``onFailureFailDagrun: true`` on a task
that is not a teardown, as Python's ``on_failure_fail_dagrun`` setter does. As in Python, a task after a setup
must keep the ``all_success`` trigger rule unless it is a teardown; serializing the Dag throws otherwise. A loop
body cannot hold a setup or a teardown, as ADR-0023 decides; finishing the Dag's definition throws otherwise,
before it is serialized. The Dag processor also checks the ``all_success``, ``onFailureFailDagrun`` and loop
body rules.

In a task group, an edge out of the group leaves from its last tasks that are not teardowns, so a group's teardown
runs beside what follows the group. A group has none when each of its last tasks is a teardown that follows only
setups, as when each setup leads only to its teardown. The edge then leaves from the tasks before the group; for a
group inside another, it tries the last tasks of the group that holds it next, then the tasks before that group, and
so on up. If it still finds none, the Dag throws when it is finished, whatever the edge leads to. Python leaves from
the last tasks of the whole Dag instead, which fails with a cycle error when the edge leads to one of them and
otherwise draws edges from unrelated tasks, so the tasks after the group do not wait for the group either way. An
operator such as ``triggerDagRun(...)`` can be a setup or a teardown, as in Python; a condition from ``if`` or a
switch from ``switch`` cannot. Mapped setup and teardown tasks are not supported.
``ts-sdk/example/src/setup-teardown.ts`` has a Dag of each shape.

.. _typescript-sdk/mapping:

Mapping a task
~~~~~~~~~~~~~~

Leave out the inputs of a handler that takes arguments, and ``dag.task`` returns a task to map rather than a placed
one. ``expand`` runs it once for each element of what it is given, and Airflow decides how many instances that is
when the upstream task has finished. ``partial`` sets the arguments every instance shares:

.. code-block:: typescript

    import { getClient, SkipError, type XComSequence } from "@apache-airflow/ts-sdk";

    const files = dag.task("list_files", async (): Promise<string[]> => [" a.csv", "bb.csv ", "c.csv"]);

    const sizes = dag
      .task("measure", async ({ path, bucket }: { path: string; bucket: string }) => {
        await getClient().setRenderedMapIndex(path);
        return path.length + bucket.length;
      })
      .partial({ bucket: "raw" })
      .expand({
        path: files.map((path) => {
          if (path === "c.csv") throw new SkipError("c.csv is not wanted");
          return path.trim();
        }),
      });

    // "c.csv" skips its instance, so summarize runs with none_failed rather than all_success.
    dag.task(
      "summarize",
      async ({ sizes }: { sizes: XComSequence<number> }) => sizes.length(),
      { sizes },
      { triggerRule: "none_failed" },
    );

``expand`` or ``expandKwargs`` maps the task. A task declared this way that is never expanded runs once with
no inputs, and a ``partial`` that is never expanded fails when the Dag is read. Its options follow an
``undefined`` in place of the inputs: ``dag.task("measure", measure, undefined, { retries: 2 }).expand({ ... })``.
The SDK tells a handler that takes arguments by the parameter it declares, so ``expand`` on a handler whose only
parameter has a default throws. Give the defaults inside the destructuring pattern instead:
``async ({ min = 5 }: { min?: number }) => ...``.

``expand`` takes one source for each argument it expands: an array, an object (whose elements are
``[key, value]`` pairs), or the reference of a task that returns one. Several arguments give every combination.
``expandKwargs`` takes a list of objects, the reference of a task that returns one, or a ``map`` or ``concat``
result, and each object holds the arguments of one instance. A key set to ``undefined`` in ``partial``, in a
literal object or in what a ``map`` function returns counts as left out, so the handler's default applies;
``undefined`` anywhere else in literal data throws, because Airflow would record it as ``null``. An upstream task's
objects arrive as it pushed them, where ``undefined`` is already ``null``.

An object's keys keep the order you wrote them in, except that JavaScript puts integer-like keys such as ``"10"``
and ``"2"`` first, in numeric order, so ``expand`` over ``{ "10": a, "2": b }`` runs ``"2"`` as instance 0 where
Python runs ``"10"``. Pass an array of ``[key, value]`` pairs to keep your own order. The Go and Java SDKs sort an
object's keys instead.

A source can be reshaped before it is used:

* ``map(fn)`` changes each element. The function is synchronous, and ``map`` is always the last call on a
  source. Throwing a ``SkipError`` from it skips that instance.
* ``zip(other, ...)`` pairs elements by position, and stops at the shortest source unless you pass
  ``{ padding: value }`` as the last argument. The padding cannot be or hold an object, since Airflow hands it to
  the handler as it was serialized. ``concat(other, ...)`` joins sources of the same element type. Both take
  arrays only: Python's zip has no position to read an object's entries by, and its concat yields an object's
  keys. A ``map`` result has neither method, so have the upstream task return an array of the object's
  ``[key, value]`` entries instead. A ``zip`` result takes only ``map``, and a ``concat`` result takes ``map`` and
  ``concat``.

A task that takes a mapped task's reference as an input argument typed ``XComSequence<T>`` runs once, after
every instance, and reads the results in map-index order, as ``summarize`` does above. It fetches values only as
the handler reads them. An element can be ``null``: an instance that returns ``null`` pushes it and is an element,
read as ``null``, where one that returns ``undefined`` or nothing pushes no value. An upstream task that returns
nothing, or a value with no elements such as a string, fails.

In the handler, ``getContext().mapIndex`` and ``getContext().expandedTiCount`` tell an instance where it is in the
expansion. ``getClient().setRenderedMapIndex(label)`` names the instance in the UI. A handler that throws
``SkipError`` ends its instance as skipped and pushes no XCom.

A task in a loop body can be mapped. It expands again in every iteration, over a task of the same loop or over a
task outside it. A task outside the loop reads every instance of every iteration through the loop's ``all()``,
ordered by iteration and then by map index:

.. code-block:: typescript

    const rounds = dag.taskGroup("rounds");
    const produce = rounds.task("produce", async (): Promise<number[]> => [1, 10]);
    const double = rounds.task("double", async ({ n }: { n: number }) => n * 2).expand({ n: produce });
    const loop = rounds.loop({ maxIterations: 3 });

    // Six values: the two instances of iteration 1, then of 2, then of 3.
    dag.task("collect", async ({ values }: { values: XComSequence<number> }) => values.length(), {
      values: loop.all(double),
    });

When a mapped task ends the loop body, ``(await getLoop()).getPrevious()`` and the ``until`` handler receive that
iteration's instances as an ``XComSequence``. A task outside the loop cannot expand over a body task, and it cannot
take a mapped body task without ``all()``. The Dag fails to load in both cases. A mapped task outside the loop can
take the loop's ``all()`` through ``partial``.

These are not mapped:

* A task group cannot be expanded, because it takes no inputs. A task inside one can be.
* ``triggerDagRun``, ``dag.if``, ``dag.switch``, ``setup`` and ``teardown`` take no ``expand``.
* A task with ``triggerRule: "always"`` cannot ``expand`` over an upstream task's output, because the upstream
  task may fail and leave nothing to expand over; ``expand`` throws. ``expandKwargs`` over an upstream task's
  output is allowed, as in Python.
* ``mapIndexTemplate`` is not an option, because Airflow does not render Jinja for TypeScript. Use
  ``setRenderedMapIndex``.

.. _typescript-sdk/dag-result:

Returning a result from the Dag
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Set ``returnsDagResult`` on a task to make its return value the Dag run's result. The
``GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait?interval=1`` API then returns it under the task id, as it does
for a Python :ref:`Dag result <dag-result>`:

.. code-block:: typescript

    const extract = dag.task("extract", async (): Promise<number[]> => [3, 5, 8]);

    dag.task(
      "total",
      async ({ rows }: { rows: number[] }) => rows.reduce((a, b) => a + b, 0),
      { rows: extract },
      { returnsDagResult: true },
    );

.. code-block:: json

    {"state": "success", "results": {"total": 16}}

Any number of tasks can be a result. A task, a setup or a teardown can set ``returnsDagResult``; a condition from
``if``, a switch from ``switch`` and the gate of a ``loop`` cannot, and declaring one with it set to ``true``
throws. Only the return value is part of the result, so a value a task writes with ``getClient().setXCom`` under
another key is not returned. A handler that returns ``undefined``, unless it writes ``return_value`` itself, and a
task from ``triggerDagRun`` add nothing to it. A handler that returns ``null`` is in the result as ``null``, where
Python leaves out a task that returns ``None``.

A mapped task can be a result too. The API then returns a list of its instances' values in map-index order,
without an instance that pushed none, such as one that was skipped.

A result task cannot sit inside a task loop, and it cannot set ``doXcomPush`` to ``false``, because it would
have nothing to return. The Dag fails to load in both cases.

For a Python Dag, put ``@result`` above ``@task.stub``. The handler does not change; it returns the value as
any task does.

.. code-block:: python

    from airflow.sdk import result, task


    @result
    @task.stub(queue="typescript")
    def summarize(): ...

Triggering another Dag
~~~~~~~~~~~~~~~~~~~~~~

``triggerDagRun`` makes a task that starts a run of another Dag. Pass it to ``dag.task`` in place of a handler:

.. code-block:: typescript

    import { triggerDagRun } from "@apache-airflow/ts-sdk";

    const triggered = dag.task(
      "trigger_downstream",
      triggerDagRun({ dagId: "downstream_etl", conf: { source: "ts_etl" }, waitForCompletion: true }),
    );

    triggered.after(loaded);

The task has no handler to take an id from, so it needs one, and it takes no inputs. ``triggerDagRun`` takes
the options of Python's ``TriggerDagRunOperator``, such as ``conf``, ``waitForCompletion``, ``deferrable``,
``pokeInterval``, ``allowedStates`` and ``failedStates``. Values are sent as written, so Jinja in ``conf`` is
not rendered.

The task runs on Node.js like the Dag's other tasks, and inherits the Dag's ``queue``. With ``deferrable``, it
waits in the triggerer, which needs the standard provider installed.

A complete example
~~~~~~~~~~~~~~~~~~

``ts-sdk/example/src/native.ts`` uses all of the above in one Dag: a task group, a fan-in, a condition, a
multi-way branch, order-only dependencies and a triggered Dag run.

.. _typescript-sdk/stub-tasks:

Implementing stub tasks of a Python Dag
---------------------------------------

Here a Python Dag declares the tasks and their dependencies, and TypeScript implements some of them. Use it
when the Dag needs something a TypeScript Dag cannot express yet (see :ref:`typescript-sdk/limitations`), or to
mix Python and TypeScript tasks in one Dag.

The Python Dag
~~~~~~~~~~~~~~

.. code-block:: python

    from airflow.sdk import dag, task


    @dag
    def typescript_example():
        @task
        def python_start():
            return "hello from Python"

        @task.stub(queue="typescript")
        def build_message(): ...

        python_start() >> build_message()


    typescript_example()

``@task.stub`` declares a task that is implemented elsewhere, and ``queue`` sends it to the Node.js
coordinator.

The TypeScript side
~~~~~~~~~~~~~~~~~~~

Create a ``TaskHandler`` per stub task, naming the ``dag_id`` and ``task_id`` it implements, and register them
on a ``Bundle``:

.. code-block:: typescript

    import { Bundle, getClient, TaskHandler } from "@apache-airflow/ts-sdk";

    export async function buildMessage() {
      const client = getClient();
      const upstream = await client.getXCom<string>({ taskId: "python_start" });
      const greeting = await client.getVariable("typescript_example_greeting");
      return `${greeting ?? "hello from TypeScript"}; upstream=${upstream ?? "missing"}`;
    }

    const bundle = new Bundle();
    bundle.register(new TaskHandler("typescript_example", "build_message", buildMessage));
    await bundle.serve();

The ``taskId`` must match the stub's task id, including any task group prefix.

``register`` takes any number of task handlers and Dags, so one bundle can implement the tasks of several
Python Dags and declare Dags of its own. A task left out of the bundle is marked removed when it runs.

Nothing connects to Airflow until ``bundle.serve()``, so a unit test can build a bundle and call a handler
through ``bundle.getTaskHandler(dagId, taskId)`` without running Airflow.

TaskFlow arguments
~~~~~~~~~~~~~~~~~~

A Python Dag that calls a stub task TaskFlow-style passes those arguments to the handler, which destructures
them by name:

.. code-block:: python

    @task.stub(queue="typescript")
    def transform(region_code: str, threshold: float, dry_run: bool = False): ...


    transform("uk", 0.75)

.. code-block:: typescript

    interface TransformArgs {
      regionCode: string;
      threshold: number;
      dryRun: boolean;
    }

    export async function transform({ regionCode, threshold, dryRun }: TransformArgs) {
      // ...
    }

Names match ignoring case and underscores, so ``region_code`` reaches ``regionCode`` and ``s3_uri`` reaches
``s3Uri`` with nothing declared on either side. The Go SDK matches names the same way. An argument the call
leaves at its default arrives with the default's value.

A name the handler reads that the call did not pass is logged rather than raised, naming what the handler
asked for and what the call delivered. Two Python names that match the same TypeScript name fail the task.

An argument filled from another task, as in ``transform(extract(), "uk")``, arrives as that task's value. An
upstream task that produced no value fails the task, naming the argument and the task; one that returned
``None`` delivers ``null``.

A Python ``int`` larger than a JavaScript number holds exactly (beyond ±9007199254740991) is refused, so pass
such a value as a string.

Renaming an argument
~~~~~~~~~~~~~~~~~~~~

``withArgNames`` maps a handler's name to a different Python name, for when the two cannot match on their own:
a clearer word than the Dag chose, or a TypeScript reserved word such as ``enum``. The map comes first, the
handler second:

.. code-block:: typescript

    interface ReportArgs {
      summary: Summary;
      label: string; // the Python call passes this as `run_label`
    }

    const report = withArgNames({ label: "run_label" }, async ({ summary, label }: ReportArgs) => {
      // ...
    });

    bundle.register(new TaskHandler("etl", "report", report));

Every name the map does not mention still matches as usual, so ``withArgNames`` should be rare. The map's keys
are checked against the handler's argument type, so ``{ labl: "run_label" }`` is a compile error.

.. note::

  A dependency drawn with ``>>`` in the Python Dag orders the tasks and passes nothing. To read a value the
  call did not pass, use ``getClient().getXCom``.

Mapped stub tasks
~~~~~~~~~~~~~~~~~

A stub task can be mapped with Python's ``expand``, ``partial`` and ``expand_kwargs``, including ``map()``,
``zip()`` and ``concat()`` on the source:

.. code-block:: python

    @task.stub(queue="typescript")
    def load(path: str, bucket: str = "raw"): ...


    load.expand_kwargs(regions.map(to_kwargs))

The handler is the one a task that is not mapped has. Each instance calls it with its own arguments, finished
before the handler starts, so a ``map()`` function written in Python has already run. An instance that a
``map()`` function skips ends as skipped, and its handler does not run. A stub task that takes a mapped task
as an argument gets an ``XComSequence`` of every instance's result, and ``setRenderedMapIndex`` and
``getContext().expandedTiCount`` work as they do in a Dag definition.

Writing tasks
-------------

A handler is an ordinary, usually ``async``, function. It works the same in both ways of using the SDK.

Two functions give it what it needs while it runs:

.. list-table::
   :header-rows: 1
   :widths: 20 80

   * - Function
     - Returns
   * - ``getContext()``
     - The task's context (a ``TaskContext``): ``dagId``, ``taskId`` (including any task group prefix),
       ``runId``, ``tryNumber``, ``mapIndex`` (``-1`` for an unmapped task), ``expandedTiCount`` (how many
       instances the mapped task has, ``null`` for an unmapped task), ``dagRun``, and ``signal``,
       an ``AbortSignal`` that fires when Airflow stops the task or its ``executionTimeout`` passes.
       ``dagRun`` (a ``DagRun``) holds the Dag run's ``dagId``, ``runId``, ``logicalDate``, ``dataIntervalStart`` and
       ``dataIntervalEnd`` (each a ``Date``, ``null`` when the run has none), ``runAfter`` (a ``Date``, set even when the
       run has no logical date), ``runType`` (such as ``"scheduled"`` or ``"manual"``), and ``conf``
       (``{}`` when the run has none).
       Pass ``signal`` to ``fetch()``, timers, or any other API that accepts one, so the task can stop cleanly.
       ``getContext<T>()`` types ``dagRun.conf`` as ``T``, as ``getXCom<T>`` does for an XCom value.
   * - ``getClient()``
     - A ``TaskClient`` for Airflow Variables, Connections, XComs and the task state store.

Both work anywhere inside the handler's call, including helper functions and code after an ``await``, and
throw outside it. Await everything the handler starts: work still running after the handler returns runs
after Airflow has recorded the task's result.

A value the handler returns becomes the task's ``return_value`` XCom, as with Python's ``@task``, and is what a
downstream task receives. A handler that returns nothing (``undefined``) pushes nothing; returning ``null``
stores a null XCom. A task that sets ``doXcomPush: false`` pushes no ``return_value``. An uncaught exception or
a rejected promise fails the task, and retries it if the task has retries.

When a task's ``executionTimeout`` passes, ``signal`` is aborted with a ``TaskTimeoutError`` as its ``reason``. The
handler then has until Airflow sends SIGTERM,
:ref:`[core] killed_task_cleanup_time <config:core__killed_task_cleanup_time>` after the timeout, to finish. When it
finishes, or at the SIGTERM, the task fails with the timeout, even if the handler returned a value, and retries if it
has retries. The process then exits, so any work still running stops with it. A handler that never yields to the
event loop, such as one stuck in a synchronous loop, cannot see the signal or the SIGTERM; Airflow kills its process
``[core] killed_task_cleanup_time`` after the SIGTERM.

The ``TaskClient``
~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Method
     - Description
   * - ``getVariable(key)``
     - The Variable as a string, or ``null`` when it does not exist.
   * - ``getVariableOrThrow(key)``
     - Same, but throws ``VariableNotFoundError``, like Python's ``Variable.get`` without a default.
   * - ``setVariable(key, value, description?)``
     - Stores a Variable, replacing any existing value. Values are strings, so serialize structured data, for
       example with ``JSON.stringify``.
   * - ``deleteVariable(key)``
     - Removes a Variable.
   * - ``getConnection(connId)``
     - A ``ConnectionResult`` with ``id`` and ``type``, plus ``host``, ``schema``, ``login``, ``password``,
       ``port`` and ``extra``, each of which may be missing or ``null``. ``null`` when the connection does not
       exist.
   * - ``getConnectionOrThrow(connId)``
     - Same, but throws ``ConnectionNotFoundError``, like Python's ``BaseHook.get_connection``.
   * - ``getXCom<T>({ taskId, ... })``
     - The XCom value ``taskId`` pushed, or ``null`` when it does not exist. ``key`` defaults to
       ``return_value``, and ``dagId`` and ``runId`` to the current task's. For a mapped task, it is the values
       of all its instances in an array ordered by map index; pass ``mapIndex`` to read one instance. A map
       index that selects no task instance reads ``null``. See :ref:`typescript-sdk/types`.
   * - ``setXCom({ value, ... })``
     - Publishes an XCom value. ``key`` defaults to ``return_value``, and ``dagId``, ``runId`` and ``taskId``
       to the current task's. ``mapIndex`` defaults to the current task's own map index when the target is the
       current task, and to the unmapped value otherwise.
   * - ``setRenderedMapIndex(label)``
     - Labels the running instance of a mapped task in the UI in place of its map index, as Python's
       ``map_index_template`` does. The label cannot be empty, and the last call wins.
   * - ``taskStateStore``
     - This task instance's key/value store, with ``get<T>(key)``, ``set(key, value, { retention? })``,
       ``delete(key)`` and ``clear()``. See :ref:`typescript-sdk/task-state-store`.

.. note::

   A value from a secrets backend, such as an ``AIRFLOW_VAR_*`` environment variable, still wins over the
   stored value when the Variable is read back. ``setVariable`` without a description clears the existing
   description, and ``deleteVariable`` succeeds even when the Variable does not exist.

.. _typescript-sdk/task-state-store:

Task state store
----------------

The task state store is a per-task-instance key/value store, scoped to ``dagId``, ``runId``, ``taskId``,
and ``mapIndex`` (but not ``tryNumber``), so a value written by one attempt is still readable by the next.
It survives worker crashes and task retries within the same Dag run, which makes it a good place to record
external job IDs, checkpoints within a task, and progress metadata. See :doc:`/core-concepts/task-state-store`
for the full concept, including the equivalent Python API.

.. code-block:: typescript

    import { getClient, NEVER_EXPIRE } from "@apache-airflow/ts-sdk";

    export async function runSparkJob() {
      const store = getClient().taskStateStore;

      let jobId = await store.get<string>("job_id");
      if (jobId == null) {
        jobId = await submitSparkJob();
        await store.set("job_id", jobId, { retention: NEVER_EXPIRE });
      }

      const result = await waitForSparkJob(jobId);
      await store.delete("job_id");
      return result;
    }

**Retention.** ``retention`` is how long to keep the key, in seconds (see :ref:`typescript-sdk/durations`),
counted from the time of the write:

* A number retains the key for that many seconds from now; ``retention: 0`` expires the key
  immediately.
* ``NEVER_EXPIRE`` (imported from ``@apache-airflow/ts-sdk``) stores the key with no expiry, regardless of
  the deployment default.
* When ``retention`` is omitted the runtime reads ``AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS``,
  which the coordinator sets from ``[state_store] default_retention_days``. A value of ``0`` there means the
  key never expires. This is not the same as ``retention: 0`` above, which expires the key
  immediately.

**Keys** must be non-empty strings of at most 512 characters; they may contain slashes. **Values** must be
JSON-compatible (see :ref:`typescript-sdk/types`), and can never be ``null`` — ``set`` rejects a ``null``
value. ``get`` returns ``null`` only to mean "key not found."

Two behaviors to note:

* ``[workers] state_store_backend`` is not used from TypeScript tasks, so values are always stored inline
  through the Execution API. A key a Python task's custom worker-side backend offloaded reads back from
  TypeScript as that backend's reference marker string, not the original value; a value the backend kept
  in the database reads back as-is.
* ``[state_store] clear_on_success`` removes all of a task instance's state store keys when the task
  succeeds, the same as for Python tasks.

Logging
-------

Anything a task writes to stdout or stderr, such as ``console.log`` or ``console.error``, appears in the
Airflow task log: stdout at ``INFO`` level, stderr at ``ERROR``. There is no dedicated structured-logging API
yet.

.. _typescript-sdk/durations:

Durations
---------

Every duration in the SDK is a number of seconds, with no unit in its name: the Dag and task options
``retryDelay``, ``executionTimeout`` and ``dagrunTimeout``, ``responseTimeout`` on a human-in-the-loop task,
``pokeInterval`` on ``triggerDagRun``, and ``retention`` in the task state store.

.. _typescript-sdk/types:

XCom type mapping
-----------------

XComs are stored as JSON, so a value read with ``getXCom`` arrives as the matching JavaScript type:

.. list-table::
   :header-rows: 1
   :widths: 25 35 40

   * - Python type
     - JSON
     - JavaScript type
   * - ``int``
     - number (integer)
     - ``number`` (see note)
   * - ``float``
     - number (decimal)
     - ``number``
   * - ``str``
     - string
     - ``string``
   * - ``bool``
     - boolean
     - ``boolean``
   * - ``None``
     - null
     - ``null``
   * - ``list``
     - array
     - ``Array``
   * - ``dict``
     - object
     - ``object``

.. note::

  JavaScript has a single ``number`` type, so integers and decimals arrive as the same type, and an integer
  larger than ``Number.MAX_SAFE_INTEGER`` (2\ :sup:`53` − 1) may lose precision.

Human-in-the-loop tasks
-----------------------

``approval`` and ``hitl``, from ``@apache-airflow/ts-sdk/hitl``, make a task that waits for a person, as Python's
``ApprovalOperator`` and ``HITLOperator`` do. Pass one to ``dag.task`` in place of a handler. Options are the
Python keyword arguments in camelCase:

.. code-block:: typescript

    import { approval } from "@apache-airflow/ts-sdk/hitl";

    const signOff = dag.task(
      "sign_off",
      approval({
        subject: ({ report }: { report: { version: string } }) => `Ship ${report.version}?`,
        responseTimeout: 4 * 60 * 60, // seconds
        defaults: "Reject",
        params: { replicas: { value: 3, schema: { type: "integer", minimum: 1 } } },
      }),
      { report },
    );

    signOff.before(published);

The task waits in ``awaiting_input`` without holding a worker slot, and resumes once someone responds on the
**Required Actions** page or ``responseTimeout`` passes.

* ``subject`` and ``body`` (Markdown) are a string, or a function of the task's inputs.
* ``responseTimeout`` is in seconds. When it passes, ``defaults`` is applied, or the task fails without one.
  ``executionTimeout`` is rejected on a HITL task.
* ``params`` adds form fields, each with a ``value`` that pre-fills it, and an optional ``description`` and
  JSON Schema. Answers arrive as ``paramsInput``. An answer that fills in some params but not exactly the declared ones
  fails the task, as ``HITLOperator`` does. The values are not yet checked against their schema when the task resumes,
  so an answer given through the REST API can fall outside it.
* ``assignedUsers`` limits who can respond.
* The task returns ``{ chosenOptions, paramsInput, respondedAt, respondedByUser, timedout }``.

On ``"Reject"``, ``approval`` succeeds and skips the tasks directly downstream, as ``ApprovalOperator`` does.
Set ``failOnReject: true`` to fail instead, or ``ignoreDownstreamTriggerRules: true`` to skip everything
downstream. A rejection never skips a teardown, so the teardown still cleans up. ``hitl`` takes any
``options``, with ``multiple`` for several, and never skips or fails on the answer.

A retry or a cleared task writes a fresh request. Branching on the response and notifiers are not supported yet.
``ts-sdk/example/src/hitl.ts`` has one Dag per human-in-the-loop feature.

.. _typescript-sdk/build:

Building a bundle
-----------------

``airflow-ts-pack``, shipped with the SDK, builds your entry module and everything it imports into a single
file, ``bundle.min.mjs``. That file is all you deploy: it needs no ``node_modules`` and no separate metadata
file, and Airflow refuses to run a bundle whose content was changed after it was built.

.. code-block:: bash

    npx airflow-ts-pack src/main.ts --outdir dist

* ``--outdir <dir>`` sets the output directory (default ``dist``).
* ``--outfile <path>`` names the output file exactly, which helps when one directory holds several bundles.
  The name must end in ``.min.mjs``.
* ``--print-manifest`` also prints the Dag and task ids the bundle serves, as JSON on stdout, so you can
  check them before you deploy. The JSON also holds the supervisor schema version and each Dag's source
  file, which can change while the ids stay the same.

``--outdir`` and ``--outfile`` cannot be used together. ``esbuild`` must be installed before you build; the
runtime install of ``@apache-airflow/ts-sdk`` does not need it.

The bundle's code is minified, with license banners of bundled dependencies kept. The Airflow UI's **Code**
view shows the file each Dag is declared in, as you wrote it.

The bundle also carries a source map, so a stack trace in a task log or in the Dag processor log points at the
file and line you wrote rather than at the minified code. A frame names the file relative to the directory you
ran ``airflow-ts-pack`` from, such as ``ts-project:src/main.ts:6:10``, wherever the bundle is deployed. Run
``node --enable-source-maps`` to get the same when you run a bundle yourself.

Deploying
---------

Where the bundle goes depends on what it contains.

Dag definition
~~~~~~~~~~~~~~

Put the bundle in a Dag bundle, such as the default ``dags-folder`` bundle. The Dag processor runs each
``*.min.mjs`` bundle it finds with ``node`` to read its Dags, as it reads any other Dag file, so the Dag processor
needs Node.js and the same ``[sdk]`` configuration as the workers:

.. code-block:: ini

    [sdk]
    coordinators = {"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator"}}
    queue_to_coordinator = {"typescript": "ts"}

With more than one ``NodeCoordinator``, map each Dag bundle that holds ``*.min.mjs`` bundles to one of them in
``[sdk] dag_bundle_to_coordinator``, such as ``{"dags-folder": "ts"}``, or its bundles fail to parse.

Their tasks run from the same Dag bundle, at the version their Dag run was created with, so a Dag declared in
TypeScript needs no coordinator option to find its bundle.

A bundle that fails its integrity check, or whose Dags cannot be read or have a cycle, shows up as an import
error, and the other Dags keep working. Do not declare the same ``dag_id`` in a Python file of that Dag bundle
too: the two overwrite each other on every parse.

Python Dag with stub TaskHandler
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, the coordinator loads the bundle that implements a stub task from the stub task's own Dag bundle,
at the version its Dag run was created with, so the bundle goes next to the Python Dag that declares the stub.

To keep such bundles in a Dag bundle of their own, name it with ``task_handler_bundle_name``. A task then uses
the version that bundle is on when the task starts:

.. code-block:: ini

    [sdk]
    coordinators = {
      "ts": {
        "classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
        "kwargs": {"task_handler_bundle_name": "ts-handlers"}
      }
    }
    queue_to_coordinator = {"typescript": "ts"}

File names do not matter beyond the ``.min.mjs`` suffix, so one Dag bundle can hold several bundles.

The Dag processor also reads a bundle that only implements stub tasks, which starts ``node`` once per parse
and finds no Dags. List such bundles in ``.airflowignore`` to skip that; the coordinator still finds them.

Where the configuration is needed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The coordinator runs where tasks run, so the ``[sdk]`` configuration and Node.js are needed on the workers.
With ``CeleryExecutor``, set them on the Celery workers. With ``LocalExecutor``, tasks run in the scheduler's
process, so set them there. The Dag processor needs them to read Dags declared in TypeScript. If it has the
``[sdk]`` configuration, it needs Node.js even without such Dags, since it runs every ``*.min.mjs`` bundle it
finds. The API server never needs them.

There is no separate Node.js service to run: the worker starts the bundle with ``node`` once per task
instance.

.. _typescript-sdk/coordinator-config:

:class:`~airflow.sdk.coordinators.node.NodeCoordinator` configuration
---------------------------------------------------------------------

The ``kwargs`` of a ``coordinators`` entry are passed to
:class:`~airflow.sdk.coordinators.node.NodeCoordinator`, and all of them are optional:

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - Parameter
     - Default
     - Description
   * - ``task_handler_bundle_name``
     - *(unset)*
     - The Dag bundle to load the bundles that implement stub tasks from. When unset, a stub task loads its
       bundle from its own Dag bundle. It must be registered in ``[dag_processor] dag_bundle_config_list``.
   * - ``node_executable``
     - ``"node"``
     - Path to the ``node`` binary.
   * - ``task_startup_timeout``
     - ``10.0``
     - Seconds to wait for a task's bundle to start. Increase it if your bundle starts slowly, for example on
       constrained hardware.

``task_handler_bundle_name`` only concerns stub tasks: a Dag declared in TypeScript always runs from
the Dag bundle it was read from.

``queue_to_coordinator`` maps a queue to a coordinator entry, so every task on that queue runs on Node.js.

.. _typescript-sdk/limitations:

Limitations
-----------

* **A Dag declared in TypeScript does not cover everything.** Assets, custom timetables and mapped task groups
  have no TypeScript form. Declare such a Dag in Python, and implement its tasks in TypeScript with
  :func:`@task.stub <airflow.sdk.task.stub>`.
* **A task cannot read its params.** The worker sends a task's resolved params to the runtime, but the SDK does
  not pass them to the task. Read what the task needs from ``conf`` instead. ``conf`` holds only the values the
  run was triggered with, so a run created without one, such as a scheduled run, has no defaults there.
* **Cluster policies do not apply to Dags declared in TypeScript.** ``dag_policy`` and ``task_policy`` do not
  run when the Dag processor reads them.
* **Some CLI commands do not take a Dag declared in TypeScript.** ``airflow dags test``, ``tasks test`` and
  ``tasks render`` refuse it, and ``airflow dags reserialize`` skips it.
* **Only a loop's ``all()`` reads every iteration of a loop task from outside the loop.** The ``TaskHandler``
  of a Python Dag's stub task and ``getClient().getXCom()`` read one value, and Airflow refuses a one-value
  read of a loop task from outside its loop. Read the loop's output in a Python task, or declare the Dag in
  TypeScript and pass the loop's ``all()`` as an input.
* **Experimental.** The API may change in incompatible ways between releases.
* **One Node.js process per task instance.** Tasks cannot share in-process state; use XComs or an external
  store.
