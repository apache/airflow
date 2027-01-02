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

.. _go-sdk:

Go SDK
======

The Go SDK lets you write Airflow Dags and tasks in Go. There are two ways to use it:

* **Dag definition.** The schedule, the tasks, their options and the dependencies between them are all written
  in Go, with no Python file involved. See :ref:`go-sdk/dag-definition`.
* **Python Dag with stub TaskHandler.** A Python Dag declares the tasks with ``@task.stub`` and wires them
  together, and a Go ``TaskHandler`` implements each one. See :ref:`go-sdk/stub-tasks`.

Both use the same task API and the same build tool, and one bundle can serve both.

Go is compiled, so your Dags and tasks are built into a single self-contained executable, the **bundle**, with
the :ref:`airflow-go-pack <go-sdk/build>` tool. The bundle is the only file you deploy.

The SDK is the ``github.com/apache/airflow/go-sdk`` Go module.

.. seealso::

  For the full API reference and the released versions, see
  `pkg.go.dev <https://pkg.go.dev/github.com/apache/airflow/go-sdk>`__.

.. contents:: Contents
   :local:
   :depth: 2

Prerequisites
-------------

* Go 1.25 or later to build bundles. Airflow needs no Go toolchain to run them.
* A bundle runs on the Airflow workers and on the Dag processor, so build it for their operating system and CPU
  architecture (see :ref:`go-sdk/cross-platform`).
* The ``apache-airflow-task-sdk`` package, installed with Airflow, provides
  :class:`~airflow.sdk.coordinators.executable.ExecutableCoordinator`, which runs the bundle. No other Python
  package is needed.
* In your Go module, add the SDK, and ``airflow-go-pack`` as a tool:

  .. code-block:: bash

      go get github.com/apache/airflow/go-sdk/airflow
      go get -tool github.com/apache/airflow/go-sdk/cmd/airflow-go-pack

.. _go-sdk/quick-start:

Quick start
-----------

This example declares a whole Dag in Go, builds it into a bundle, and deploys it, with no Python file involved.

Declare a Dag in ``main.go``:

.. code-block:: go

    package main

    import (
        "log"

        "github.com/apache/airflow/go-sdk/airflow"
    )

    func extract(airflow.Context) (int, error) {
        return 42, nil
    }

    func report(actx airflow.Context, rows int) error {
        actx.Logger().InfoContext(actx, "extracted rows", "rows", rows)
        return nil
    }

    func main() {
        dag := airflow.Dag("go_hello", airflow.DagSpec{Schedule: "@daily", Queue: "golang"})

        extracted := dag.Task(extract)
        dag.Task(report, airflow.Inputs(extracted))

        bundle := airflow.Bundle()
        bundle.Register(dag)
        if err := bundle.Serve(); err != nil {
            log.Fatal(err)
        }
    }

Build it into a bundle:

.. code-block:: bash

    go tool airflow-go-pack --output dist/go_hello .

Put ``dist/go_hello`` in a Dag bundle, for example the default ``dags-folder`` bundle, which reads the
``[core] dags_folder`` directory (see :doc:`Dag bundles </administration-and-deployment/dag-bundles>`). Then send
the ``golang`` queue to the Go coordinator in ``airflow.cfg``:

.. code-block:: ini

    [sdk]
    coordinators = {"go": {"classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator"}}
    queue_to_coordinator = {"golang": "go"}

Airflow reads the bundle like any other Dag file: ``go_hello`` shows up in the UI, runs on its schedule, and
``report`` receives the value ``extract`` returned.

.. _go-sdk/dag-definition:

Declaring a Dag in Go
---------------------

Tasks and their inputs
~~~~~~~~~~~~~~~~~~~~~~

``airflow.Dag(dagID, spec)`` creates a Dag, and ``dag.Task(fn, opts...)`` adds a task to it and returns a
reference to the task. ``airflow.Inputs`` gives each parameter after the ``airflow.Context`` one input:

* A task reference passes that task's return value, and makes this task wait for it.
* ``airflow.Literal(value)`` passes a fixed JSON value, and draws no dependency.

.. code-block:: go

    type Summary struct {
        Total   int `json:"total"`
        Regions int `json:"regions"`
    }

    func summarize(airflow.Context) (Summary, error) {
        return Summary{Total: 42, Regions: 2}, nil
    }

    func publish(actx airflow.Context, summary Summary, label string) error {
        actx.Logger().InfoContext(actx, label, "total", summary.Total)
        return nil
    }

    summarized := dag.Task(summarize)
    dag.Task(publish, airflow.Inputs(summarized, airflow.Literal("nightly")))

``publish`` receives the ``Summary`` that ``summarize`` returned, and the literal ``"nightly"`` as ``label``.

A task function takes an ``airflow.Context`` first, and returns ``error`` or ``(T, error)``. The ``T`` becomes the
task's ``return_value`` XCom and what a downstream task receives. Values move between tasks as JSON (see
:ref:`go-sdk/types`), so return types JSON can hold.

The inputs are checked when the Dag is built. Each parameter needs exactly one input, an upstream task's
result type must be assignable to the parameter type, and a literal must decode into it. A mismatch panics,
which the Dag processor reports as an import error.

Task ids
~~~~~~~~

The task id is the function's name, so ``dag.Task(summarize)`` adds the task ``summarize``. A method value such
as ``svc.Extract`` takes the method's name, ``Extract``. A function literal has no usable name, so give it one
with ``airflow.TaskSpec{TaskID: "..."}``.

A task id is made of letters, digits, dashes, underscores and dots, and is at most 250 characters with the
prefixes of its task groups. Two tasks of one Dag cannot share an id.

Dag and task options
~~~~~~~~~~~~~~~~~~~~

``airflow.DagSpec`` and ``airflow.TaskSpec`` hold Airflow's own Dag and task arguments, spelled in Go:

.. code-block:: go

    dag := airflow.Dag("go_etl", airflow.DagSpec{
        Schedule: "0 6 * * *",
        Tags:     []string{"etl"},
        Queue:    "golang",
    })

    retries := 2
    loaded := dag.Task(loadRows, airflow.Inputs(summarized), airflow.TaskSpec{Retries: &retries})

``Schedule`` accepts ``@once``, ``@continuous``, a cron preset such as ``@daily``, or a cron expression. Leave it
empty for a Dag that only runs when triggered. A cron schedule runs in UTC.

Every task of the Dag runs in the Go bundle, so it needs a queue that
:ref:`queue_to_coordinator <go-sdk/coordinator-config>` sends to the Go coordinator. Set ``Queue`` once on the
``DagSpec`` and each task inherits it. A task's own ``Queue`` wins over the Dag's.

.. _go-sdk/dag-params:

Dag params
~~~~~~~~~~

``DagSpec.Params`` and ``TaskSpec.Params`` take a slice of ``airflow.Param``, the Go form of Python's
:doc:`Param </core-concepts/params>`. Airflow builds the trigger form from the Dag's params and
validates the ``conf`` of every run against them, so a run that breaks a param is rejected with a ``400``:

.. code-block:: go

    dag := airflow.Dag("report", airflow.DagSpec{
        Params: []airflow.Param{
            {Name: "region", Value: "us", Schema: map[string]any{"enum": []string{"us", "eu"}}},
            {
                Name:        "days",
                Value:       7,
                Description: "Days to report",
                Schema:      map[string]any{"type": "integer", "minimum": 1},
            },
            {Name: "owner", Required: true, Schema: map[string]any{"type": "string"}},
        },
    })
    dag.Task(report, airflow.TaskSpec{
        Params: []airflow.Param{{Name: "dry_run", Value: false}},
    })

* ``Name`` is the key of the param. It is required, and a slice cannot repeat it. The slice keeps the order that the
  trigger form shows.
* ``Value`` is the default. A nil ``Value`` is a null default, which a ``Schema`` that forbids null rejects.
* ``Required`` marks a param with no default, so the ``conf`` of the run must supply it. Airflow checks the
  ``conf`` against the Dag's params only, so a run that leaves out a required param of a task is still created.
  The worker then fails that task before it starts, with ``Invalid params``.
  ``Required`` cannot be set together with a ``Value``, and a Dag with a ``Schedule`` cannot have a required
  param, because the scheduler creates runs without a ``conf``.
* ``Description`` is the help text of the trigger form.
* ``Schema`` holds JSON Schema keys, such as ``type``, ``enum`` and ``minimum``, as the keyword arguments of
  Python's ``Param``. It cannot have the top-level keys ``default``, ``description`` or ``source``, which Airflow
  reads as those of the param. Set the default and the description on the ``Param``; the SDK sets the source
  itself. It cannot have a top-level ``self`` key either, which Airflow cannot load.

A task's params are the Dag's params with its own added on top, and a task param with the name of a Dag param
replaces it for that task. ``Value`` and ``Schema`` must be JSON that Go can encode. Python checks every default
against its ``Schema`` when it defines a Dag with a ``Schedule``, and rejects the Dag if one fails. Go does not
check a default against its ``Schema`` when it defines the Dag, so such a Dag is accepted. Airflow validates the
Dag's params when it creates a run: for a default that does not match its ``Schema``, the scheduler logs
``Failed creating DagRun`` and creates no run, and a manual trigger without a valid value is refused with a 400.
For a task's param, the run is created, and unless its ``conf`` gives a valid value, the worker fails the task
before it starts, with ``Invalid params``.

Order-only dependencies
~~~~~~~~~~~~~~~~~~~~~~~

When a task only has to run after another, without receiving its value, draw the dependency with ``Before`` and
``After``, the Go spelling of Python's ``>>`` and ``<<``:

.. code-block:: go

    cleaned := dag.Task(cleanup)

    loaded.Before(cleaned)                           // loaded >> cleaned
    cleaned.After(loaded, summarized)                // [loaded, summarized] >> cleaned
    loaded.Before(airflow.Label("done").On(cleaned)) // a labelled edge

Both take any number of tasks or task groups, and drawing a dependency that already exists changes nothing.
``airflow.Label`` takes the text, and ``On`` names the tasks the label's edges reach, which is Python's
``loaded >> Label("done") >> cleaned``. The Airflow UI shows the label on the graph.

Pass a value through ``airflow.Inputs`` when the downstream task needs it, and use ``Before`` or ``After`` when it
only needs to run in order.

Task groups
~~~~~~~~~~~

``dag.TaskGroup(groupID)`` opens a group with the same ``Task``, ``TaskGroup``, ``If`` and ``Switch`` methods as
the Dag. Every id declared in it is prefixed with the group's, as in Python:

.. code-block:: go

    staging := dag.TaskGroup("staging")
    staging.Task(stageRows)                    // task id "staging.stageRows"
    staging.TaskGroup("checks").Task(checkNulls) // task id "staging.checks.checkNulls"

    staging.Before(loaded)                     // staging >> loaded

A group takes ``Before`` and ``After`` too, which orders the whole group against a task or another group.

Tasks and groups share one id namespace, so a Dag cannot hold both a task and a group called ``staging``. Set
``PrefixGroupID`` in an ``airflow.TaskGroupSpec`` to a pointer to ``false`` to keep the ids declared in a group
as written. A group id is made of letters, digits, dashes and underscores, and is at most 200 characters.

Setup and teardown
~~~~~~~~~~~~~~~~~~

``dag.Setup`` and ``dag.Teardown`` take what ``dag.Task`` takes, and a task group has both too. They are Python's
``@setup`` and ``@teardown``, and the tasks run like any other. A teardown runs once its upstream tasks are done and
at least one of its setups succeeded, and it is paired with the setups upstream of it. An edge that already exists
draws the pairing, such as ``Inputs`` or ``After``, so there is no call for it:

.. code-block:: go

    created := dag.Setup(createCluster)
    queried := dag.Task(runQuery, airflow.Inputs(created))
    dag.Teardown(deleteCluster, airflow.Inputs(created), airflow.TaskSpec{OnFailureFailDagrun: true}).
        After(queried)

``OnFailureFailDagrun`` fails the Dag run when the teardown fails. Only a teardown may set it, as Python's setter has
it, and a teardown may not set ``TriggerRule``, as Python's ``@teardown`` decorator has it. Both panic when the Dag is
defined. So does a task directly downstream of a setup that is not a teardown and sets a ``TriggerRule`` other than
``all_success``, which Python's ``validate_setup_teardown`` rejects too; the Go SDK checks it when the bundle
registers the Dag. A group holds setups and teardowns, and is never one. An edge out of a group leaves from its last
tasks that are not teardowns, so the group's teardown runs beside the tasks that follow the group. A group has none
when each of its last tasks is a teardown that follows only setups, as when each setup leads only to its teardown. The
edge then leaves from the tasks before the group; for a group inside another, it tries the last tasks of the group
that holds it next, then the tasks before that group, and so on up. If it still finds none, registration panics,
whatever the edge leads to. Python leaves from the last tasks of the whole Dag instead, which fails with a cycle error
when the edge leads to one of them and otherwise draws edges from unrelated tasks, so the tasks after the group do not
wait for the group either way. A loop body cannot hold a setup or a teardown, and ``Loop`` panics on one. A task from
``airflow.TriggerDagRun`` can be a setup or a teardown; a condition from ``dag.If`` or a switch from ``dag.Switch``
cannot.

Conditional branching
~~~~~~~~~~~~~~~~~~~~~

``dag.If`` declares a task from a function that returns ``(bool, error)``, and names the task each outcome runs:

.. code-block:: go

    func hasRows(_ airflow.Context, summary Summary) (bool, error) {
        return summary.Total > 0, nil
    }

    dag.If(hasRows, airflow.Inputs(summarized)).Then(loaded).Else(reportedEmpty)

``If`` takes inputs and task options as ``Task`` does. ``Then`` is required, and ``Else`` is optional: without it,
the ``Then`` task is skipped when the condition is false.

The condition skips only the side not taken, which stays skipped if it is cleared later. Tasks after it follow their
own trigger rule, so with the default ``all_success``, a task after both sides is skipped too. To run such a task when
at least one side succeeds and none fails, give it ``airflow.TriggerRuleNoneFailedMinOneSuccess``:

.. code-block:: go

    dag.Task(finish, airflow.TaskSpec{
        TriggerRule: airflow.TriggerRuleNoneFailedMinOneSuccess,
    }).After(loaded, reportedEmpty)

Multi-way branching
~~~~~~~~~~~~~~~~~~~

``dag.Switch`` declares a task from a function that returns the reference of the task to run, and lists the
candidates with ``Case``:

.. code-block:: go

    daily := dag.Task(publishDaily)
    weekly := dag.Task(publishWeekly)

    pickCadence := func(actx airflow.Context) (*airflow.TaskRef, error) {
        cadence, err := actx.Client().GetVariable(actx, "cadence")
        if err != nil {
            return nil, err
        }
        if cadence == "weekly" {
            return weekly, nil
        }
        return daily, nil
    }

    dag.Switch(pickCadence, airflow.TaskSpec{TaskID: "pick_cadence"}).Case(daily).Case(weekly)

Exactly one case runs, and the others are skipped. There is no default: a decider that returns anything other
than a case fails, naming what it returned and the cases it could have returned. The deciding task's value is
the id of the task it chose.

Task loops
~~~~~~~~~~

``group.Loop`` runs a task group again and again, up to ``maxIterations``, until the function given to
``airflow.Until`` says stop. That function runs after every iteration as the loop's gate task, and
``actx.Loop()`` gives a task its iteration and the previous iteration's result:

.. code-block:: go

    type Metrics struct {
        Estimate float64 `json:"estimate"`
        Error    float64 `json:"error"`
    }

    func improve(actx airflow.Context) (float64, error) {
        loop, err := actx.Loop()
        if err != nil {
            return 0, err
        }
        // UnmarshalPrevious leaves previous as it is in the first iteration.
        previous := Metrics{Estimate: 1.0}
        if err := loop.UnmarshalPrevious(&previous); err != nil {
            return 0, err
        }
        return (previous.Estimate + 2.0/previous.Estimate) / 2.0, nil
    }

    func evaluate(_ airflow.Context, estimate float64) (Metrics, error) {
        return Metrics{Estimate: estimate, Error: math.Abs(estimate*estimate - 2)}, nil
    }

    func accurateEnough(_ airflow.Context, result Metrics) (airflow.LoopDecision, error) {
        return airflow.LoopDecision{
            Stop:   result.Error < 1e-6,
            Reason: fmt.Sprintf("error %.2g", result.Error),
        }, nil
    }

    func report(actx airflow.Context, history airflow.XComSequence) error {
        n, err := history.Len()
        if err != nil {
            return err
        }
        actx.Logger().Info("settled", "iterations", n)
        return nil
    }

    refine := dag.TaskGroup("refine")
    improved := refine.Task(improve)
    evaluated := refine.Task(evaluate, airflow.Inputs(improved))
    refinement := refine.Loop(10, airflow.Until(accurateEnough, airflow.Inputs(evaluated)))

    dag.Task(report, airflow.Inputs(evaluated)) // every iteration's Metrics, as an XComSequence
    refinement.Before(dag.Task(cleanup))        // after the whole loop

The body of a loop ends in exactly one task, its terminal task, whose result is what an iteration answers, and the
gate runs after it. ``Loop`` closes the group, so add every task of the body, and every edge between them, before
it. An until function returns ``(airflow.LoopDecision, error)``, or ``(bool, error)`` for a decision with no reason.
A decision to continue at the last iteration fails the gate without a retry, and an error the function returns
fails it like any other task. An until function that returns ``airflow.SkipTask`` ends the gate as skipped, and
Airflow starts no further iteration.

Without ``airflow.Until``, ``poll.Loop(3)`` runs the group a fixed number of times, with a gate called
``__loop_gate``. A task outside the loop runs after its last iteration. One that takes a body task's result through
``airflow.Inputs`` reads every iteration of it, so it declares the parameter as ``airflow.XComSequence`` and reads
an element with ``At`` or ``UnmarshalAt``, a range with ``Slice`` or ``UnmarshalSlice``, or every element with
``All``, which reads in pages. Offsets count from 0, and a negative offset or bound is an error. Registration
rejects any other parameter type there. To order a task after the loop without passing data, call ``Before`` on the
``*airflow.LoopRef`` that ``Loop`` returns: an edge that only orders cannot leave a task of the body. Loops do not
nest. See :ref:`loops-and-mapped-tasks` for when to use a loop.

Mapping a task
~~~~~~~~~~~~~~

``dag.MappedTask`` adds a task that runs once for each element of an input marked ``airflow.Expand``, as Python's
``expand()`` does. The inputs that are not marked are the same for every instance, which Python calls ``partial``:

.. code-block:: go

    func listFiles(actx airflow.Context) ([]string, error) { return []string{"a.csv", "b.csv"}, nil }

    func measure(actx airflow.Context, format string, file string) (int, error) { return 0, nil }

    func total(actx airflow.Context, sizes airflow.XComSequence) error { return nil }

    files := dag.Task(listFiles)
    sizes := dag.MappedTask(measure, airflow.Inputs(airflow.Literal("csv"), airflow.Expand(files)))
    dag.Task(total, airflow.Inputs(sizes)) // every instance's result, in map index order

``Expand`` takes a task whose result is a slice, an array or a ``map[string]T``, or an ``airflow.Literal`` of one.
An instance gets one element of a slice, or one ``airflow.Entry[V]`` of a map, whose ``Key`` is a string and whose
``Value`` is a ``V``. With more than one ``Expand``, the task runs over their cross product and the last one varies
fastest, up to 10 parameters; from 11, ``arg10`` sorts before ``arg2``. A task that takes a mapped task's result
without ``Expand`` declares the parameter as ``airflow.XComSequence``, which reads every instance's result.
``MappedTask`` is on ``*airflow.TaskGroupRef`` too. A mapped task is not a setup, a teardown, a condition, a switch
or the gate of a loop.

``Expand(files).Map(f)`` runs ``f``, a ``func(T) (U, error)``, on each element before the instance gets it. Chained
``Map`` calls run in order, and a callable that returns ``airflow.SkipTask`` skips the instance. A callable runs in
the Go bundle, once per instance. ``Expand(a).Zip(b)`` gives each instance a slice of one element from each part,
and stops at the shortest; ``.FillValue(v)`` pads the others with ``v``, which can be ``nil``.
``Expand(a).Concat(b)`` chains the sources. ``Map``, ``Zip`` and ``Concat`` need a task to read, so ``MappedTask``
panics for an ``Expand`` of a ``Literal`` that has one of them. ``Zip`` and ``Concat`` take other ``Expand``
results and read a task whose result is a slice; over a map, use ``Map``, because Python hands ``zip()`` and
``concat()`` a dict's keys and not the ``Entry`` pairs. A fill value cannot be or hold a map.

.. code-block:: go

    trimmed := func(file string) (string, error) { return strings.TrimSpace(file), nil }

    dag.MappedTask(measure, airflow.Inputs(airflow.Literal("csv"), airflow.Expand(files).Map(trimmed)))
    dag.MappedTask(compare, airflow.Inputs(airflow.Expand(old).Zip(airflow.Expand(fresh)).FillValue("")))

The method panics when the element cannot be assigned to its parameter, when a literal is not a list or a dict, when
nothing is marked ``Expand``, and when the task has the trigger rule ``airflow.TriggerRuleAlways`` over a task it
expands.

A mapped task can be in the body of a loop, through ``refine.MappedTask``. Inside the loop, ``Expand`` reads one
iteration's results, and a task of the loop that takes the mapped task's result declares an ``airflow.XComSequence``.
The terminal task of a loop can be mapped, and then ``loop.Previous`` is an ``airflow.XComSequence``. A task outside
the loop cannot expand over a task of the loop, and the method panics: outside the loop, only an
``airflow.XComSequence`` reads every iteration.

.. note::

    An instance that returns a nil pointer or interface is an element like any other, read as ``null``, where
    Python's returns no value; a nil slice or map is read as an empty one.
    An instance fails when a JSON object leaves out a key that its struct parameter reads, unless the field is
    tagged ``omitempty`` or ``omitzero``, and so does one that ``encoding/json`` would decode with something else
    lost, at any depth: a ``null`` where the type is not a pointer or an interface, a list whose length is not an
    array's, or a whole number that a float cannot hold exactly, such as 9007199254740993 into a ``float64``. For an
    element of a literal, the method panics instead. An ``Expand`` of a
    literal map reads its keys in sorted order, and a nil slice or map expands as an empty one, as a task pushes it.
    The GoDoc of ``airflow.Expand`` gives the order of a cross product and how a key matches a field.

Triggering another Dag
~~~~~~~~~~~~~~~~~~~~~~

``airflow.TriggerDagRun`` makes a task that starts a run of another Dag. Pass it to ``dag.Task`` in place of a
function:

.. code-block:: go

    triggered := dag.Task(
        airflow.TriggerDagRun(airflow.TriggerDagRunSpec{
            DagID:             "downstream_etl",
            Conf:              map[string]any{"source": "go_etl"},
            WaitForCompletion: true,
        }),
        airflow.TaskSpec{TaskID: "trigger_downstream"},
    )
    triggered.After(loaded)

The task has no function to take an id from, so it needs a ``TaskID``, and it takes no inputs.
``TriggerDagRunSpec`` takes the options of Python's ``TriggerDagRunOperator``, such as ``Conf``,
``WaitForCompletion``, ``Deferrable``, ``PokeInterval``, ``AllowedStates``, ``FailedStates`` and
``SkipWhenAlreadyExists``. Values are sent as written, so Jinja in ``Conf`` is not rendered.

When ``Deferrable`` is unset, it follows ``[operators] default_deferrable``. A deferred task waits in the
triggerer, which needs the standard provider installed. Without it, ``WaitForCompletion`` polls from the task
and holds its worker slot.

Generating Dags from data
~~~~~~~~~~~~~~~~~~~~~~~~~

A Dag is an ordinary Go value, so ``main`` can build any number of them, for example from a loop over a
configuration file. ``go-sdk/example/dynamic`` builds one Dag per entry of a ``dags.yaml`` file deployed next to
the bundle, so changing the file changes the Dags with no rebuild.

Registering Dags
~~~~~~~~~~~~~~~~

``bundle.Register`` takes the Dags, and ``Serve`` runs the bundle, so call it last in ``main``. ``Register``
checks each Dag as a whole: a cycle, an ``If`` with no ``Then``, a ``Switch`` with no ``Case``, or two Dags with
the same ``dag_id`` panic, and the Dag processor reports an import error.

A complete example
~~~~~~~~~~~~~~~~~~

``go-sdk/example/native`` uses all of the above: a task group, a fan-in, a condition, a multi-way branch,
order-only dependencies, a triggered Dag run, and setup and teardown tasks.

.. _go-sdk/stub-tasks:

Implementing stub tasks of a Python Dag
---------------------------------------

Here a Python Dag declares the tasks and their dependencies, and Go implements some of them. Use it when the Dag
needs something a Go Dag cannot express yet (see :ref:`go-sdk/limitations`), or to mix Python and Go tasks in
one Dag.

The Python Dag
~~~~~~~~~~~~~~

.. code-block:: python

    from airflow.sdk import dag, task


    @dag
    def simple_dag():
        @task.stub(queue="golang")
        def extract(): ...

        @task.stub(queue="golang")
        def transform(country: str, extracted: dict): ...

        transform("uk", extract())


    simple_dag()

``@task.stub`` declares a task that is implemented elsewhere, and ``queue`` sends it to the Go coordinator.

The Go side
~~~~~~~~~~~

Create a ``TaskHandler`` per stub task, naming the ``dag_id`` and ``task_id`` it implements, and register them on
the bundle:

.. code-block:: go

    func extract(actx airflow.Context) (any, error) {
        return map[string]any{"rows": 42}, nil
    }

    func transform(actx airflow.Context, country string, extracted map[string]any) error {
        actx.Logger().InfoContext(actx, "transforming", "country", country, "rows", extracted["rows"])
        return nil
    }

    func main() {
        bundle := airflow.Bundle()
        bundle.Register(
            airflow.TaskHandler("simple_dag", "extract", extract),
            airflow.TaskHandler("simple_dag", "transform", transform),
        )
        if err := bundle.Serve(); err != nil {
            log.Fatal(err)
        }
    }

The ``task_id`` must match the stub's task id, including any task group prefix. Neither id comes from the Go
function's name, so a handler can be named whatever reads best in Go.

``TaskHandler`` checks the function's signature and panics on a bad one, so a mistake stops the bundle as soon
as it starts rather than when the task first runs.

``Register`` takes any number of task handlers and Dags, so one bundle can implement the tasks of several Python
Dags and declare Dags of its own. A package can export its handlers as a ``[]airflow.Registerable`` for
``main`` to pass on with ``bundle.Register(reports.Handlers()...)``.

.. _go-sdk/arguments:

TaskFlow arguments
~~~~~~~~~~~~~~~~~~

A Python Dag that calls a stub task TaskFlow-style passes those arguments to the handler. They bind in one of two
ways.

**By position.** Each parameter after the ``airflow.Context`` takes the argument in the same position, as
``transform("uk", extract())`` fills ``country`` and ``extracted`` above.

**By name.** When the handler's only parameter after the Context is a struct, its fields take the arguments by
name:

.. code-block:: go

    type CombineInput struct {
        Region    string `arg:"region_code"`
        Threshold float64
    }

    // The Python Dag calls combine(region_code="uk", threshold=0.5).
    func combine(actx airflow.Context, input CombineInput) (any, error) {
        return nil, nil
    }

A field takes the argument whose name matches its own, ignoring case and underscores, so ``Threshold`` takes
``threshold``. An ``arg:"<name>"`` tag maps a field to a different name. A field the call does not pass keeps its
zero value, and an argument no field takes is ignored. Both are logged as a warning.

A handler whose only parameter is an ``airflow.Entry[V]`` takes it whole instead. Airflow gives each instance of a
mapped task that expands over a dict a two-item ``[key, value]`` array, and ``Entry`` decodes it into ``Key``, a
string, and ``Value``, a ``V``. A struct with an ``airflow.XComSequence`` field is refused when the handler
registers, because a sequence reaches a handler only as a parameter of its own.

Either way, an argument filled from another task, as ``extract()`` above, arrives as that task's value. An
argument the call leaves at its default needs no Go parameter, so adding a defaulted parameter to a stub does
not break the handler. An argument that cannot fill its Go type fails the task before the handler runs.

.. note::

  A dependency drawn with ``>>`` in the Python Dag orders the tasks and passes nothing. To read a value the
  call did not pass, use ``actx.Client().GetXCom``.

A stub that Python maps, with ``expand()`` or ``partial().expand()``, runs this handler once for each instance with
that instance's arguments already resolved, whatever ``map()``, ``zip()`` or ``expand_kwargs()`` built. An argument
that reads every instance of a mapped task arrives in an ``airflow.XComSequence`` parameter, and so can one that
reads every iteration of a loop task from outside the loop. An item of a dict arrives in an ``airflow.Entry[V]``
parameter, and a zipped element in a slice parameter, such as ``[]any``. A stub's arguments decode as any task's do,
without the checks a mapped Go task makes on its elements: a list longer than a ``[2]T`` array, for example, is cut
to two items, so declare a slice where the length can vary.

Writing tasks
-------------

A task is an ordinary Go function. It works the same in both ways of using the SDK.

Its first parameter is an ``airflow.Context``, which gives it what Airflow provides:

.. list-table::
   :header-rows: 1
   :widths: 25 75

   * - Method
     - Returns
   * - ``actx.Logger()``
     - An ``*slog.Logger`` that writes to the Airflow task log. See :ref:`go-sdk/logging`.
   * - ``actx.Client()``
     - An ``sdk.Client`` for Airflow Variables, Connections, XComs and the task state store. See
       :ref:`go-sdk/client`.
   * - ``actx.TaskInstance()``
     - ``DagID``, ``RunID``, ``TaskID`` (including any task group prefix), ``MapIndex`` (``nil`` for an unmapped
       task), ``ExpandedTICount`` (how many instances a mapped task expanded into, ``nil`` for an unmapped task)
       and ``TryNumber``.
   * - ``actx.DagRun()``
     - ``DagID``, ``RunID``, ``RunAfter``, ``RunType`` (an ``airflow.DagRunType`` such as
       ``airflow.DagRunTypeManual``), ``Conf`` (empty when no configuration was supplied), and
       the ``*time.Time`` fields ``LogicalDate``, ``DataIntervalStart`` and ``DataIntervalEnd`` (``nil`` when the
       run has no such value, such as a manual run).

``airflow.Context`` is a ``context.Context``, so pass it to a client call or to ``http.NewRequestWithContext``. Its
``Done()`` fires when Airflow stops the task, so long-running work can stop cleanly. Cleanup that must outlive
that runs under ``context.WithoutCancel(actx)``. A helper that takes a plain ``context.Context`` gets the
``airflow.Context`` back with ``airflow.FromContext``.

When the task runs past its ``execution_timeout``, ``Done()`` fires with ``sdk.TaskTimeout`` as the cause, so
``errors.Is(context.Cause(actx), sdk.TaskTimeout)`` tells a timeout from Airflow stopping the task. The task then
has :ref:`core.killed_task_cleanup_time <config:core__killed_task_cleanup_time>` seconds to clean up and return.
It fails with the timeout whatever it returns, and retries if it has retries. A value it returns after the timeout
is not pushed as an XCom. A task that has not returned by then is reported as timed out and its process is stopped.
As in Python, only the task function counts against the timeout: reading its arguments from upstream XComs,
pushing its return value and skipping downstream tasks do not.

``Conf`` is a ``map[string]any`` whose values follow the :ref:`XCom type mapping <go-sdk/types>`. Use a map lookup
or ``len`` to check for configuration entries, or :ref:`read the conf into a struct <go-sdk/dag-run-conf>` with
typed fields.

A value the task returns becomes its ``return_value`` XCom. A function that returns only ``error`` pushes nothing.
A nil pointer or nil interface stores null. A nil slice or map is pushed as an empty one, which stores an empty
list or mapping, or an empty string for a ``[]byte``. A nil slice or map whose type has its own ``MarshalJSON``
or ``MarshalText`` method is not replaced, so that method decides what is stored. A nil ``json.RawMessage``
stores null.
A non-nil ``error``, or a panic, fails the task, and retries it if the task has retries.

A task that returns ``airflow.SkipTask`` ends as skipped, as one that raises Python's ``AirflowSkipException``
does. So does an error that wraps ``airflow.SkipTask`` with ``%w``, which ``errors.Is`` finds. It is not retried
and pushes nothing, and the tasks after it follow their trigger rules. The function of ``airflow.Until`` is a task
too: one that returns ``airflow.SkipTask`` ends its gate as skipped, and Airflow starts no further iteration.

``airflow.SetRenderedMapIndex(actx, label)`` labels the task instance in the Airflow UI in place of its map index,
as Python's ``map_index_template`` does. The server refuses an empty label, and its refusal is the error returned.
``TaskSpec.MapIndexTemplate`` is deprecated and has no effect, because nothing renders its Jinja template for a Go
task. Any method that adds a task logs a warning for it and drops the value.

``airflow.NewContext`` builds a Context, so a unit test calls a task as an ordinary function:

.. code-block:: go

    actx := airflow.NewContext(
        t.Context(), slog.Default(), fakeClient,
        airflow.TaskInstance{DagID: "simple_dag", TaskID: "transform", TryNumber: 1},
        airflow.DagRun{DagID: "simple_dag", RunID: "run1"},
    )
    require.NoError(t, transform(actx, "uk", map[string]any{"rows": 42}))

.. _go-sdk/dag-run-conf:

Reading the Dag run conf
~~~~~~~~~~~~~~~~~~~~~~~~

Reading ``Conf`` directly gives the value of a key as an ``any``, so a task that reads several keys asserts a Go
type per key. ``UnmarshalConf`` reads the conf into a struct with typed fields instead:

.. code-block:: go

    type etlConf struct {
        TargetTable string
        Limit       int
        Since       time.Time
    }

    func load(actx airflow.Context) error {
        etl := etlConf{Limit: 100}
        if err := actx.DagRun().UnmarshalConf(&etl); err != nil {
            return err
        }
        ...
    }

For a run triggered with the conf ``{"target_table": "sales", "since": "2024-01-31T00:00:00Z"}``,
``etl.TargetTable`` is ``"sales"``, ``etl.Since`` is that date, and ``etl.Limit`` stays ``100``.

For how keys match fields and when it returns an error,
see `DagRun.UnmarshalConf <https://pkg.go.dev/github.com/apache/airflow/go-sdk/sdk#DagRun.UnmarshalConf>`__.

.. _go-sdk/client:

The ``sdk.Client``
~~~~~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Method
     - Description
   * - ``GetVariable(ctx, key)``
     - The Variable as a string.
   * - ``UnmarshalJSONVariable(ctx, key, pointer)``
     - Decodes a JSON Variable into the pointer.
   * - ``SetVariable(ctx, key, value, description)``
     - Stores a Variable, replacing any existing value. Values are strings, so encode structured data, for
       example with ``json.Marshal``.
   * - ``DeleteVariable(ctx, key)``
     - Removes a Variable.
   * - ``GetConnection(ctx, connID)``
     - A ``Connection`` with ``ID``, ``Type``, ``Host``, ``Port``, ``Login``, ``Password``, ``Path`` and ``Extra``,
       and a ``GetURI()`` helper.
   * - ``GetXCom(ctx, dagID, runID, taskID, mapIndex, key, nil)``
     - An XCom value, as an ``any``, or ``nil`` when none was pushed. A ``nil`` ``mapIndex`` reads the task's
       result: its value, or for a mapped task the values of all its instances in a ``[]any`` ordered by map
       index. A map index reads one instance of a mapped task; one that selects no task instance reads ``nil``.
       See :ref:`go-sdk/types`.
   * - ``PushXCom(ctx, ti, key, value)``
     - Publishes an XCom value. ``nil``, including a nil slice or map, stores null.
   * - ``TaskStateStore()``
     - This task instance's key/value store. See :ref:`go-sdk/task-state-store`.

A missing Variable, Connection or task state value returns an error that wraps ``sdk.VariableNotFound``,
``sdk.ConnectionNotFound`` or ``sdk.TaskStateNotFound``, so test for it with ``errors.Is``.

``sdk.Client`` is made of ``VariableClient``, ``ConnectionClient``, ``XComClient`` and ``TaskStateStoreClient``,
so a helper can take only the one it needs, and a test can pass a fake.

.. note::

   A value from a secrets backend, such as an ``AIRFLOW_VAR_*`` environment variable, still wins over the
   stored value when the Variable is read back. ``SetVariable`` with an empty description clears the existing
   description.

.. _go-sdk/task-state-store:

Task state store
~~~~~~~~~~~~~~~~

The task state store is a per-task-instance key/value store, scoped to the Dag, run, task and map index, but not
the try number, so a value written by one attempt is still readable by the next. It survives worker crashes and
retries, which makes it a good place to record an external job id or a checkpoint. See
:doc:`/core-concepts/task-state-store` for the concept.

.. code-block:: go

    func runSparkJob(actx airflow.Context) error {
        store := actx.Client().TaskStateStore()

        var jobID string
        stored, err := store.Get(actx, "job_id")
        switch {
        case errors.Is(err, sdk.TaskStateNotFound):
            if jobID, err = submitSparkJob(actx); err != nil {
                return err
            }
            if err := store.Set(actx, "job_id", jobID, sdk.WithRetention(sdk.NeverExpire)); err != nil {
                return err
            }
        case err != nil:
            return err
        default:
            jobID = stored.(string)
        }

        return waitForSparkJob(actx, jobID)
    }

The store has ``Get``, ``UnmarshalJSONValue`` (decodes the value into a pointer), ``Set``, ``Delete``
and ``Clear``.

* A value must be JSON, and not ``nil``. It is stored as ``encoding/json`` writes it, so a ``time.Time`` becomes
  an RFC 3339 string and a ``[]byte`` a base64 string, and ``UnmarshalJSONValue`` reads them back. A float stays
  a float, even a whole number such as ``5.0``, except in the cases that
  `PushXCom <https://pkg.go.dev/github.com/apache/airflow/go-sdk/sdk#XComClient.PushXCom>`__ describes. A
  non-finite float is refused before it is sent.
* ``Set`` without options keeps the key for ``[state_store] default_retention_days``.
  ``sdk.WithRetention(d)`` keeps it for a positive ``time.Duration``, and ``sdk.NeverExpire`` keeps it forever.
* ``[workers] state_store_backend`` is not used from Go tasks, so values are always stored in the database. A
  key a Python task's backend offloaded reads back as the backend's reference marker; a value the backend
  kept in the database reads back as-is.

.. _go-sdk/logging:

Logging
~~~~~~~

``actx.Logger()`` writes to the Airflow task log, at the level ``[logging] logging_level`` sets.
``[logging] namespace_levels`` applies to a logger named with ``WithGroup``:

.. code-block:: go

    databaseLog := actx.Logger().WithGroup("example.database")
    databaseLog.Debug("query complete", "rows", 42)

A namespace level applies to the longest matching dotted prefix, so ``example=DEBUG`` also applies to
``example.database``.

.. _go-sdk/types:

XCom type mapping
-----------------

XComs are stored as JSON, so a value read with ``GetXCom`` arrives as the matching Go type. The same mapping
applies to a value read with ``TaskStateStore().Get`` and to the values in ``actx.DagRun().Conf``:

.. list-table::
   :header-rows: 1
   :widths: 25 35 40

   * - Python type
     - JSON
     - Go type
   * - ``int``
     - number (integer)
     - ``int64`` (see note)
   * - ``float``
     - number (decimal)
     - ``float64``
   * - ``str``
     - string
     - ``string``
   * - ``bool``
     - boolean
     - ``bool``
   * - ``None``
     - null
     - ``nil``
   * - ``list``
     - array
     - ``[]any``
   * - ``dict``
     - object
     - ``map[string]any``

.. note::

  An integer arrives as ``int64``, or as ``uint64`` when it is above ``math.MaxInt64``. This also applies to
  values in nested maps and arrays. To get a typed Go value, round-trip the value through ``json.Marshal`` and
  ``json.Unmarshal``. A task input from ``airflow.Inputs`` or a TaskFlow argument is already decoded into its
  parameter type. In a parameter of type ``any``, ``map[string]any`` or ``[]any``, every number is a ``float64``,
  integers included.

.. _go-sdk/build:

Building a bundle
-----------------

``airflow-go-pack`` builds your ``main`` package into a single executable, the bundle. It also embeds the
entrypoint file and the file that declares each Dag, which the Airflow UI's **Code** view shows, and a manifest
of the bundle's Dags and task handlers. That file is all you deploy, and Airflow refuses to run a bundle whose
content was changed after it was built.

.. code-block:: bash

    go tool airflow-go-pack --output dist/my_dags ./cmd/my_dags -- -trimpath

* ``--output <path>`` sets the output file. By default, the bundle is written to the current directory, named
  after the package's directory.
* Flags after ``--`` are passed to ``go build``.
* ``go tool airflow-go-pack inspect <bundle>`` prints a bundle's manifest.

The Dag processor reads a bundle only when its file name has no extension, such as ``dags/orders``, not
``dags/orders.bin``.

.. _go-sdk/cross-platform:

Cross-platform builds
~~~~~~~~~~~~~~~~~~~~~

The workers and the Dag processor often run a different operating system or CPU architecture than your build
machine. Pass ``--goos`` and ``--goarch`` to build for them:

.. code-block:: bash

    go tool airflow-go-pack --goos linux --goarch amd64 --output dist/my_dags ./cmd/my_dags

``airflow-go-pack`` runs the built binary to read its manifest. When it cannot do that for a cross-compiled
binary, build and read the manifest on a machine of the target platform, then pack the binary with
``--executable``:

.. code-block:: bash

    # On a linux/amd64 machine:
    go build -o my_dags ./cmd/my_dags
    ./my_dags --airflow-metadata > airflow-metadata.yaml

    # On the build machine:
    go tool airflow-go-pack --executable ./my_dags --source cmd/my_dags/main.go \
      --airflow-metadata airflow-metadata.yaml --output dist/my_dags

Deploying
---------

Where the bundle goes depends on what it contains.

Dag definition
~~~~~~~~~~~~~~

Put the bundle in a Dag bundle, such as the default ``dags-folder`` bundle. The Dag processor runs each bundle it
finds to read its Dags, as it reads any other Dag file, so it needs the same ``[sdk]`` configuration as the workers,
shown in the :ref:`quick start <go-sdk/quick-start>`, and a bundle built for its platform.

With more than one ``ExecutableCoordinator``, map each Dag bundle that holds Go Dags to one of them in
``[sdk] dag_bundle_to_coordinator``, such as ``{"dags-folder": "go"}``, or its bundles fail to parse.

Their tasks run from the same Dag bundle, at the version their Dag run was created with, so a Dag declared in Go
needs no coordinator option to find its bundle.

A bundle that cannot be read, or whose Dags fail a check, shows up as an import error, and the other Dags keep
working.

Python Dag with stub TaskHandler
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, the coordinator loads the bundle that implements a stub task from the stub task's own Dag bundle, at
the version its Dag run was created with, so the bundle goes next to the Python Dag that declares the stub.

To keep such bundles in a Dag bundle of their own, name it with ``task_handler_bundle_name``. A task then uses the
version that bundle is on when the task starts:

.. code-block:: ini

    [dag_processor]
    dag_bundle_config_list = [
        {"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}},
        {
          "name": "go-task-handlers",
          "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
          "kwargs": {"path": "/opt/airflow/go-task-handlers"}
        }
      ]

    [sdk]
    coordinators = {
      "go": {
        "classpath": "airflow.sdk.coordinators.executable.ExecutableCoordinator",
        "kwargs": {"task_handler_bundle_name": "go-task-handlers"}
      }
    }
    queue_to_coordinator = {"golang": "go"}

The coordinator finds the bundle for a task by the ``dag_id`` in each bundle's manifest, not by file name, so one
Dag bundle can hold several bundles. Any Dag bundle type works, including an object-store one such as
``S3DagBundle``.

The Dag processor checks the stub tasks of each Python Dag against the task handlers the bundles register, so
it needs the bundles too, built for its platform.

The Dag processor also parses a bundle that only implements stub tasks, which runs it once per parse and finds
no Dags. Skip that with the Dag bundle's ``.airflowignore``; the coordinator still finds the bundles. For a Dag
bundle that holds only such bundles, as ``go-task-handlers`` above:

.. code-block:: bash

    # [core] dag_ignore_file_syntax = glob (the default)
    echo '*' > /opt/airflow/go-task-handlers/.airflowignore

    # [core] dag_ignore_file_syntax = regexp
    echo '.' > /opt/airflow/go-task-handlers/.airflowignore

For bundles next to a Python Dag, put them in a folder such as ``bin/`` and ignore it with ``bin/*`` (glob) or
``^bin/`` (regexp).

Where the configuration is needed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The coordinator runs where tasks run, so the ``[sdk]`` configuration and the bundles are needed on the workers.
With ``CeleryExecutor``, set them on the Celery workers. With ``LocalExecutor``, tasks run in subprocesses on the
scheduler's host, so set them there. The Dag processor needs them too, as described above. Register every Dag bundle in
``[dag_processor] dag_bundle_config_list`` on each of these components. The API server never needs them.

There is no separate Go service to run: the worker starts the bundle once per task instance.

.. _go-sdk/coordinator-config:

:class:`~airflow.sdk.coordinators.executable.ExecutableCoordinator` configuration
---------------------------------------------------------------------------------

The ``kwargs`` of a ``coordinators`` entry are passed to
:class:`~airflow.sdk.coordinators.executable.ExecutableCoordinator`, and all of them are optional:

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
   * - ``task_startup_timeout``
     - ``10.0``
     - Seconds to wait for a task's bundle to start. Increase it if your bundle starts slowly, for example on
       constrained hardware.

``task_handler_bundle_name`` only concerns stub tasks: a Dag declared in Go always runs from the Dag bundle it was
read from.

``queue_to_coordinator`` maps a queue to a coordinator entry, so every task on that queue runs in a Go bundle.

.. _go-sdk/limitations:

Limitations
-----------

* **A Dag declared in Go does not cover everything.** Assets, custom timetables and human-in-the-loop tasks have
  no Go form. Declare such a Dag in Python, and implement its tasks in Go with
  :func:`@task.stub <airflow.sdk.task.stub>`.
* **Mapping has a Go form for tasks only.** A mapped task group, a mapped ``airflow.TriggerDagRun`` task, a
  mapped condition, switch, setup, teardown or loop gate, and ``expand_kwargs`` have none: take a struct parameter
  for a dict of keyword arguments, or declare such a Dag in Python.
* **Cluster policies do not apply to Dags declared in Go.** ``dag_policy`` and ``task_policy`` do not run when the
  Dag processor reads them.
* **Some CLI commands do not take a Dag declared in Go.** ``airflow dags test``, ``tasks test`` and
  ``tasks render`` refuse it, and ``airflow dags reserialize`` skips it.
* **A task cannot read its params.** The worker sends the resolved params to the runtime, but the SDK does not
  pass them to the task.
* **One process per task instance.** Tasks cannot share in-process state; use XComs or an external store.
