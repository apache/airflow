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

.. _java-sdk:

Java SDK
========

|experimental|

The Java SDK lets you write Airflow Dags and tasks in Java, Kotlin, Scala or any other JVM language. There are
two ways to use it:

* **Dag definition.** The schedule, the tasks, their options and the dependencies between them are all written
  in Java, with no Python file involved. See :ref:`java-sdk/dag-definition`.
* **Python Dag with stub TaskHandler.** A Python Dag declares the tasks with ``@task.stub`` and wires them
  together, and a Java ``TaskHandler`` implements each one. See :ref:`java-sdk/stub-tasks`.

Both use the same task API and the same build plugin, and one bundle can serve both.

The SDK is published to Maven Central as ``org.apache.airflow:airflow-sdk``.

.. seealso::

  For the full API reference, see the `Java SDK API reference
  <https://airflow.apache.org/docs/java-sdk/stable/>`__, and for the released versions,
  `Maven Central <https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk>`__.

.. contents:: Contents
   :local:
   :depth: 2

Prerequisites
-------------

* JDK 11 or later to build the project. A local Gradle installation is only needed to generate the
  `Gradle Wrapper <https://docs.gradle.org/current/userguide/gradle_wrapper.html>`__ of a new project.
* JRE 11 or later on the Airflow workers and the Dag processor. If ``java`` is not on the ``PATH``, set the
  coordinator's ``java_executable`` (see :ref:`java-sdk/coordinator-config`).
* The ``apache-airflow-task-sdk`` package, installed with Airflow, provides
  :class:`~airflow.sdk.coordinators.java.JavaCoordinator`, which runs the Java code. No other Python package is
  needed.

.. _java-sdk/quick-start:

Quick start
-----------

This example declares a whole Dag in Java, builds it into a bundle, and deploys it, with no Python file
involved.

Create a Gradle project:

.. code-block:: text

    hello-java/
    ├── build.gradle
    ├── gradle.properties
    ├── settings.gradle
    └── src/main/java/com/mycompany/airflow/hello/
        ├── HelloDag.java
        └── Main.java

Set the SDK version in ``gradle.properties``, using the release you want from
`Maven Central <https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk>`__, and name the project
in ``settings.gradle``:

.. code-block:: properties

    airflowJavaSdkVersion=<version>

.. code-block:: groovy

    rootProject.name = "hello-java"

Configure the build in ``build.gradle``:

.. code-block:: groovy

    plugins {
        id("org.apache.airflow.sdk") version "${airflowJavaSdkVersion}"
    }

    repositories {
        mavenCentral()
    }

    dependencies {
        annotationProcessor("org.apache.airflow:airflow-sdk-processor:${airflowJavaSdkVersion}")
        implementation("org.apache.airflow:airflow-sdk:${airflowJavaSdkVersion}")
    }

    java {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(11))
        }
    }

    airflowBundle {
        mainClass = "com.mycompany.airflow.hello.Main"
    }

Declare the Dag in ``HelloDag.java``:

.. BEGIN SHARED SNIPPET hello-dag

.. code-block:: java

    package com.mycompany.airflow.hello;

    import org.apache.airflow.sdk.*;

    @Airflow.Dag(id = "java_hello", schedule = "@daily", queue = "java")
    public class HelloDag {

      @Airflow.Task
      public long extract() {
        return 42L;
      }

      @Airflow.Task
      public void report(long rows) {
        System.out.println("extracted " + rows + " rows");
      }

      @Airflow.Deps
      static class Wiring implements HelloDagDeps {
        void depends() {
          report(extract());
        }
      }
    }

.. END SHARED SNIPPET hello-dag

Serve it from ``Main.java``:

.. BEGIN SHARED SNIPPET hello-main

.. code-block:: java

    package com.mycompany.airflow.hello;

    import org.apache.airflow.sdk.Bundle;
    import org.apache.airflow.sdk.Server;

    public class Main {
      public static void main(String[] args) {
        Server.create(args).serve(new Bundle().register(HelloDag.class));
      }
    }

.. END SHARED SNIPPET hello-main

Build the bundle from the project root:

.. code-block:: bash

    ./gradlew bundle

Copy ``build/bundle/`` into a Dag bundle, for example a ``java-hello/`` directory in the default ``dags-folder``
bundle, which reads the ``[core] dags_folder`` directory (see
:doc:`Dag bundles </administration-and-deployment/dag-bundles>`). Then send the ``java`` queue to the Java
coordinator in ``airflow.cfg``:

.. code-block:: ini

    [sdk]
    coordinators = {"java": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator"}}
    queue_to_coordinator = {"java": "java"}

Airflow reads the bundle like any other Dag file: ``java_hello`` shows up in the UI, runs on its schedule,
and ``report`` receives the value ``extract`` returned.

.. _java-sdk/dag-definition:

Declaring a Dag in Java
-----------------------

A Dag can be declared in two styles, and each section below shows both:

* **Annotations.** ``@Airflow.Dag`` marks a class as a Dag, ``@Airflow.Task`` marks its task methods, and a
  nested ``@Airflow.Deps`` class wires them together. The annotation processor generates the code that
  connects them, so ``javac`` type-checks the graph.
* **Interface.** Each task is a class implementing ``Task``, and a ``DagDef`` object registers the tasks and
  their dependencies. It needs no annotation processor.

A Scala project should use the interface style; see :ref:`java-sdk/scala`.

Tasks and their inputs
~~~~~~~~~~~~~~~~~~~~~~

With annotations, ``@Airflow.Task`` marks a method as a task, and the nested ``@Airflow.Deps`` class declares
the graph by calling the task methods:

.. code-block:: java

    @Airflow.Dag(id = "java_etl", schedule = "@daily", queue = "java")
    public class EtlPipeline {

      @Airflow.Task(retries = 2)
      public long extract() {
        return 42L;
      }

      @Airflow.Task
      public long transform(long extracted, double factor) {
        return (long) (extracted * factor);
      }

      @Airflow.Task
      public void load(long transformed) {}

      @Airflow.Deps
      static class Wiring implements EtlPipelineDeps {
        void depends() {
          load(transform(extract(), lit(0.9)));
        }
      }
    }

The annotation processor generates the ``EtlPipelineDeps`` interface, with one method per task. Passing the
value one call returned into another call makes the second task wait for the first and receive its value.
``lit(...)`` passes a constant instead, which must be a string, number, boolean, list or map.

* Every task method is called in the wiring class. A task the wiring leaves out fails when the Dag is read.
* A task method that takes arguments is called once; keep its result in a local variable to use it twice.
* Values move between tasks as XComs, so a task returns data JSON can hold (see :ref:`java-sdk/types`).

With the interface, each task is a class, and ``dag.task(taskId, TaskClass)`` registers it. A task reads the
value of an upstream task itself, through ``client.getXCom``:

.. code-block:: java

    public class Extract implements Task {
      @Override
      public void execute(Context context, Client client) {
        client.setXCom(42L);
      }
    }

    public class Load implements Task {
      @Override
      public void execute(Context context, Client client) {
        var extracted = ((Number) client.getXCom("extract")).longValue();
      }
    }

    var dag = new DagDef("java_etl").config("schedule", "@daily").config("queue", "java");
    var extract = dag.task("extract", Extract.class).config("retries", 2);
    var load = dag.task("load", Load.class);
    extract.before(load);

A task class must be ``public`` and concrete, have a public no-argument constructor, and be ``static`` if it is
nested in another class. The runtime creates a new instance for every task run.

Register either kind of Dag on the ``Bundle`` that ``main`` serves:

.. code-block:: java

    Server.create(args).serve(new Bundle().register(EtlPipeline.class).register(dag));

Task ids
~~~~~~~~

``@Airflow.Task`` takes the task id from the method name unless ``id`` is set, and ``@Airflow.Dag`` takes the
Dag id from the class name unless ``id`` is set. ``dag.If`` and ``dag.Switch`` take it from the class name unless
you pass one.

Dag and task options
~~~~~~~~~~~~~~~~~~~~

The attributes of ``@Airflow.Dag`` and ``@Airflow.Task``, and the keys of ``DagDef.config`` and
``TaskDef.config``, are Airflow's own Dag and task settings. Annotation attributes are ``camelCase``
(``retryDelay``), and ``config`` keys are spelled as in Python (``"retry_delay"``). Only the settings you write
are applied, so Airflow's defaults hold for the rest.

.. code-block:: java

    @Airflow.Dag(id = "java_etl", schedule = "@daily", startDate = "2026-01-01T00:00:00Z", catchup = false,
        queue = "java")

    @Airflow.Task(retries = 2, retryDelay = "PT5M")

.. code-block:: java

    var dag = new DagDef("java_etl").config("schedule", "@daily").config("catchup", false).config("queue", "java");
    dag.task("load", Load.class).config("retry_delay", Duration.ofMinutes(5));

Durations and date-times are ISO-8601 strings in annotations, and ``java.time.Duration`` and
``java.time.OffsetDateTime`` values in ``config``. An unknown setting or a value of the wrong type fails the
build for an annotation, and the ``config`` call for an object.

A cron ``schedule`` runs in the time zone of ``startDate``, or in UTC without one.

Every task of the Dag runs on the Java coordinator, so it needs a queue that
:ref:`queue_to_coordinator <java-sdk/coordinator-config>` sends there. Set ``queue`` once on the Dag and each
task inherits it, including a ``TriggerDagRun`` task. A task's own ``queue`` wins over the Dag's, and the Dag's
cannot be blank.

Dag and task params
~~~~~~~~~~~~~~~~~~~

A Dag declares :doc:`params </core-concepts/params>` as Python's ``Param`` does: a default, a description and a
JSON schema. Airflow builds the trigger form from them, and the server rejects a triggered run whose ``conf``
does not match. ``Param.of(value)`` has a default, and ``Param.required()`` has none, so a run has to set it in
its ``conf``. ``description`` and ``schema`` return a new ``Param``, and ``schema`` takes an ordinary ``Map``:

.. code-block:: java

    var days = Param.of(7).description("Days to report").schema(Map.of("type", "integer", "minimum", 1));
    var owner = Param.required().schema(Map.of("type", "string"));

``DagDef.param`` declares them with the interface, and so do ``param`` on a task's handle (``TaskRef``,
``TaskDef``, ``ConditionRef`` and ``SwitchRef``). A param of a task overrides the Dag's param of the same name
for that task. Airflow checks the ``conf`` against the Dag's params only, so a run that leaves out a required
param of a task is still created. The worker then fails that task before it starts, with ``Invalid params``:

.. code-block:: java

    var dag = new DagDef("report").param("days", days).param("owner", owner);
    dag.task("report", Report.class).param("dry_run", Param.of(false));

With annotations, mark a ``static`` method of the ``@Airflow.Dag`` class that returns a ``Map<String, Param>``
with ``@Airflow.Params``, because an annotation attribute cannot hold a map. Name a task to give that task's
params instead of the Dag's. A task inside a task group or a loop is named by its full dotted ID, such as
``"extract.load"``:

.. code-block:: java

    @Airflow.Params
    static Map<String, Param> params() {
      var params = new LinkedHashMap<String, Param>();
      params.put("days", Param.of(7).description("Days to report").schema(Map.of("type", "integer", "minimum", 1)));
      params.put("owner", Param.required().schema(Map.of("type", "string")));
      return params;
    }

    @Airflow.Params(task = "report")
    static Map<String, Param> reportParams() {
      // One param, so there is no order to choose. Use a LinkedHashMap for more.
      return Map.of("dry_run", Param.of(false));
    }

A param name cannot be empty, which Python allows. A default is a string, number, boolean, list, map or
``null``, and ``Param.of`` rejects anything else, as well as a list or map that contains itself. A number is a
``Byte``, ``Short``, ``Integer``, ``Long``, ``Float`` or ``Double``, or a ``BigInteger`` within the range of a
``Long``. A ``BigDecimal``, as Python's ``Decimal``, is rejected: pass a ``Double`` or a ``String``. A param name
can be declared once.

The ``schema`` is the JSON schema that a run's ``conf`` value is validated against. It cannot have the top-level
keys ``default``, ``description`` or ``source``, and ``schema`` rejects them. The server reads those as the
param's own default, description and source, and a schema that carried them would be ambiguous. ``schema`` also
rejects a top-level ``self`` key, which makes the Dag fail to load. Set the default and the description with
``Param.of`` and ``description`` instead.

The trigger form lists the params in the order they are declared, and the order is part of what the Dag version's
hash is made of. A ``LinkedHashMap`` or a ``SortedMap`` that an ``@Airflow.Params`` method returns keeps its
order, so use a ``LinkedHashMap`` to choose it. Any other map is sorted by name, including a wrapper such as
``Collections.unmodifiableMap(linked)``, which loses its order. A map such as ``Map.of``, ``HashMap`` or
``Map.copyOf`` iterates in an order that can change from one JVM run to the next, and the Dag could get a new
version on every parse. A map with one param needs no order.

Params follow these rules:

* **A Dag with a schedule cannot have a required param.** The scheduler creates runs without a ``conf``, so a
  required param would fail the validation of every run. The SDK rejects such a Dag when it serializes it, and
  the error shows up in Airflow as an import error, with a message that names the params, like any other error
  that stops a Dag from parsing. Give the param a default, or remove the schedule.
* **The SDK does not check a default against its schema.** Python's ``DAG`` rejects a Dag with a schedule whose
  default does not match its schema, such as ``Param.of("x").schema(Map.of("type", "integer"))``. The Java SDK has
  no JSON Schema validator, so it rejects only a required param. Airflow checks the Dag's params when it creates a
  run: for a default that does not match its schema, the scheduler logs ``Failed creating DagRun`` and creates no
  run, and a manual trigger without a valid value is refused with a 400. For a task's param, the run is created,
  and unless its ``conf`` gives a valid value, the worker fails the task before it starts, with
  ``Invalid params``. Check such a default by hand.

Order-only dependencies
~~~~~~~~~~~~~~~~~~~~~~~

When a task only has to run after another, without receiving its value, draw the dependency with ``before``
and ``after``, the Java spelling of Python's ``>>`` and ``<<``. Both work the same in the two styles:

.. code-block:: java

    rows.before(audit());                // rows >> audit
    load.after(transform, validate);     // [transform, validate] >> load

Both take any number of tasks and return the task they were called on, so calls chain. ``Flow.of(a, b).before(c,
d)`` draws every edge between two sets in one call. ``Flow`` is ``org.apache.airflow.sdk.Deps.Flow``, and needs
no import inside the wiring class. An edge to a task of another Dag, or one that closes a
cycle, fails when the Dag is registered.

Task groups
~~~~~~~~~~~

A task group gathers tasks that the Airflow UI shows as one node, as Python's ``TaskGroup`` does. Every id
declared in a group is prefixed with the group's id.

With annotations, a ``static`` nested ``@Airflow.TaskGroup`` class holds the tasks of one group, and nesting
one group class in another nests the groups:

.. code-block:: java

    @Airflow.TaskGroup                          // group "Staging", from the class name
    static class Staging {
      @Airflow.Task
      public long stage(long rows) { ... }      // task "Staging.stage"

      @Airflow.TaskGroup(id = "checks")
      static class Checks {
        @Airflow.Task
        public void nulls(long staged) { ... }  // task "Staging.checks.nulls"
      }
    }

    @Airflow.Deps
    static class Wiring implements EtlPipelineDeps {
      void depends() {
        var staged = staging().stage(extract());
        staging().checks().nulls(staged);
      }
    }

With the interface, ``taskGroup`` declares a group on the Dag or on another group:

.. code-block:: java

    var staging = dag.taskGroup("staging");
    var stage = staging.task("stage", Stage.class);                        // "staging.stage"
    staging.taskGroup("checks").task("nulls", Nulls.class).after(stage);   // "staging.checks.nulls"
    extract.before(staging);

A group takes ``before`` and ``after`` too, which orders the whole group. A group id is made of ASCII letters,
digits, underscores and dashes, and no task or other group in the Dag can share it.

Setup and teardown
~~~~~~~~~~~~~~~~~~

A setup prepares what the tasks after it use, and a teardown cleans up. They are Python's ``@setup`` and
``@teardown``, and the tasks run like any other. A teardown runs once the tasks between it and its setups are
done, even when they fail, as long as its setup succeeded.

With annotations, ``@Airflow.Setup`` and ``@Airflow.Teardown`` stand where ``@Airflow.Task`` does, inside an
``@Airflow.TaskGroup`` class too:

.. code-block:: java

    @Airflow.Setup(id = "create_cluster")
    public String createCluster() { return Clusters.start(); }

    @Airflow.Task(id = "run_query")
    public void runQuery(String clusterId) { Clusters.query(clusterId); }

    @Airflow.Teardown(id = "delete_cluster", onFailureFailDagrun = true)
    public void deleteCluster(String clusterId) { Clusters.stop(clusterId); }

    @Airflow.Deps
    static class Wiring implements ClusterJobDeps {
      void depends() {
        var clusterId = createCluster();
        var queried = runQuery(clusterId);
        deleteCluster(clusterId).after(queried);
      }
    }

With the interface, ``setup`` and ``teardown`` sit beside ``task`` on a Dag and on a task group, and take the same
arguments:

.. code-block:: java

    var createCluster = dag.setup("create_cluster", CreateCluster.class);
    var runQuery = dag.task("run_query", RunQuery.class).after(createCluster);
    dag.teardown("delete_cluster", DeleteCluster.class)
        .config("on_failure_fail_dagrun", true)
        .after(createCluster, runQuery);

A teardown is paired with the setups upstream of it. An edge that already exists draws the pairing, whether it
carries the setup's result or only orders the two, so there is no call for it.

``@Airflow.Setup`` has the attributes of ``@Airflow.Task``. A teardown always gets the ``all_done_setup_success``
trigger rule, so ``@Airflow.Teardown`` has no ``triggerRule``, and ``config("trigger_rule", ...)`` on a teardown
throws ``IllegalArgumentException``. ``onFailureFailDagrun`` fails the Dag run when the teardown fails, and only
``@Airflow.Teardown`` has it. A task that is not a teardown has no such attribute, so setting it does not compile.
With the interface, ``config("on_failure_fail_dagrun", true)`` on a task that is not a teardown throws
``IllegalArgumentException``, and ``false`` is accepted and ignored, as in Python.

As in Python, every task right after a setup, a teardown aside, must keep the ``all_success`` trigger rule. A Dag
that breaks this fails when it is registered, and when it is serialized it becomes an import error. A group holds
setups and teardowns, and is never one. An edge out of a group leaves from its last tasks that are not teardowns, so
the group's teardown runs beside the tasks that follow the group. A group has none when each of its last tasks is a
teardown that follows only setups, as when each setup leads only to its teardown. The edge then leaves from the tasks
before the group; for a group inside another, it tries the last tasks of the group that holds it next, then the tasks
before that group, and so on up. If it still finds none, registration throws, whatever the edge leads to. Python
leaves from the last tasks of the whole Dag instead, which fails with a cycle error when the edge leads to one of
them and otherwise draws edges from unrelated tasks, so the tasks after the group do not wait for the group either
way. A loop body cannot hold a setup or a teardown, and registration throws on one. A setup or teardown can trigger a
Dag run, as in Python: give ``setup`` or ``teardown`` a ``TriggerDagRun``, or return one from an ``@Airflow.Setup``
or ``@Airflow.Teardown`` method. A condition or a switch cannot be a setup or a teardown. Mapped setup and teardown
tasks are not supported. The SDK checks these rules, and the Dag processor also checks the ``all_success``,
``on_failure_fail_dagrun`` and loop body rules.

Conditional branching
~~~~~~~~~~~~~~~~~~~~~

A condition is a task that returns a boolean, and names the task each outcome runs. The side not taken is
skipped.

With annotations, mark the method with ``@Airflow.If``, and name the sides in the wiring class:

.. code-block:: java

    @Airflow.If
    public boolean hasRows(long transformed) {
      return transformed > 0;
    }

    @Airflow.Deps
    static class Wiring implements EtlPipelineDeps {
      void depends() {
        var transformed = transform(extract(), lit(0.9));
        hasRows(transformed).Then(load(transformed)).Else(reportEmpty());
      }
    }

With the interface, implement ``ConditionTask`` and register it with ``dag.If``:

.. code-block:: java

    public class HasRows implements ConditionTask {
      @Override
      public boolean decide(Context context, Client client) {
        return ((Number) client.getXCom("transform")).longValue() > 0;
      }
    }

    dag.If(HasRows.class).after(transform).Then(load).Else(reportEmpty);

``Else`` is optional.

Only the task on the side not taken is skipped, and it stays skipped if it is cleared later. A task that runs
after both sides needs a trigger rule that accepts a skipped upstream, such as ``none_failed_min_one_success``.

Multi-way branching
~~~~~~~~~~~~~~~~~~~

A switch is a task that chooses one of several tasks to run, and skips every other one. It returns the class
of the task to run.

With annotations, mark the method with ``@Airflow.Switch``, return a class the annotation processor generated
for a task of the Dag, and list the cases in the wiring class:

.. code-block:: java

    @Airflow.Switch
    public Class<? extends Task> pickReport(long transformed) {
      return transformed > 100 ? EtlPipelineBuilder.ReportLong.class : EtlPipelineBuilder.ReportShort.class;
    }

    @Airflow.Deps
    static class Wiring implements EtlPipelineDeps {
      void depends() {
        pickReport(transform(extract(), lit(0.9))).Case(reportLong()).Case(reportShort());
      }
    }

With the interface, implement ``SwitchTask`` and register it with ``dag.Switch``:

.. code-block:: java

    public class PickReport implements SwitchTask {
      @Override
      public Class<? extends Task> choose(Context context, Client client) {
        return ((Number) client.getXCom("transform")).longValue() > 100 ? ReportLong.class : ReportShort.class;
      }
    }

    dag.Switch(PickReport.class).after(transform).Case(reportLong).Case(reportShort);

Exactly one case runs. A switch that returns a class that is not one of its cases fails, and two cases cannot
run the same class. A task that runs after several cases needs a trigger rule that accepts a skipped upstream,
such as ``none_failed_min_one_success``.

Edge labels
~~~~~~~~~~~

``Label`` puts a label on an edge, which the Airflow UI shows on the graph, as Python's ``Label`` does.
``Label.of(text).on(...)`` goes in ``before`` or ``after`` in place of the task or group at the other end of the edge,
and works the same in the two styles:

.. code-block:: java

    loaded.before(Label.of("when empty").on(reportEmpty));               // load >> Label("when empty") >> report_empty
    cleaned.after(Label.of("always").on(loaded));                        // load >> Label("always") >> cleanup
    loaded.before(Label.of("forks").on(reportEmpty, reportSuspicious));  // one label on two edges

A label goes only on the edges between the receiver of ``before`` or ``after`` and the tasks passed to ``on``, so each
edge of a fan-out can carry its own label. Declaring an edge that already exists only adds the label, which is how the
sides of a condition get theirs. A new label replaces the old one:

.. code-block:: java

    var hasRows = dag.If(HasRows.class).after(transform).Then(load).Else(reportEmpty);
    hasRows.before(Label.of("rows found").on(load), Label.of("no rows").on(reportEmpty));

``Label`` is ``org.apache.airflow.sdk.Label``. Unlike ``Flow``, the wiring class does not inherit it, so it needs an
import. Pass the value ``on`` returns only to ``before`` and ``after``: calling ``before`` or ``after`` on it fails. On
an edge to or from a task group, the UI shows the label on the group's node.

Task loops
~~~~~~~~~~

A task loop runs a task group again and again, up to ``maxIterations`` times, until its gate says stop. In the
annotation style, ``@Airflow.Loop`` is ``@Airflow.TaskGroup`` with a bound, and ``@Airflow.Until`` marks its gate. A
task method in the loop declares a ``Loop<T>`` parameter, where ``T`` is what the loop's terminal task returns, to read
its iteration and the previous iteration's result:

.. code-block:: java

    @Airflow.Loop(id = "refine", maxIterations = 10)
    static class Refine {
      @Airflow.Task(id = "improve")
      public double improve(Loop<Metrics> loop) {
        double estimate = loop.previous == null ? 1.0 : loop.previous.estimate;
        return (estimate + 2.0 / estimate) / 2.0;
      }

      @Airflow.Task(id = "evaluate")
      public Metrics evaluate(double estimate) { ... }

      @Airflow.Until(id = "accurate_enough")
      public LoopDecision accurateEnough(Metrics result) {
        return new LoopDecision(result.error < 1e-6, String.format("error %.2g", result.error));
      }
    }

    @Airflow.Task(id = "report")
    public void report(XComSequence<Metrics> history) { ... }

    @Airflow.Deps
    static class Wiring implements RefineEstimateDeps {
      void depends() {
        var metrics = refine().evaluate(refine().improve());
        refine().accurateEnough(metrics); // the gate, and the terminal result it decides on
        report(metrics);                  // every iteration's Metrics
        refine().before(cleanup());       // after the whole loop
      }
    }

The body of a loop ends in exactly one task, its terminal task, and the gate runs after it. A gate returns a
``LoopDecision``, or a ``boolean`` for a decision with no reason. A decision to continue at the last iteration fails
the gate without a retry, and an exception from the gate fails it like any other task. A loop with no ``@Airflow.Until``
method runs ``maxIterations`` times, with a gate called ``__loop_gate``.

A body task's handle reads as one iteration's result inside the loop, and as every iteration's result, an
``XComSequence``, in a task outside it, which runs once the loop has stopped. The Dag fails to register when a task
outside the loop declares one iteration's type, or when a ``Loop<T>`` does not take what the terminal task returns.
An edge that only orders cannot leave a body task; order the whole loop instead. Loops do not nest.

In the interface style, ``dag.loop(id, maxIterations)`` returns a ``LoopRef``, a task group that also declares its gate
with ``until``, from a class that implements ``UntilTask``:

.. code-block:: java

    LoopRef refine = dag.loop("refine", 10);
    TaskRef<Void> improve = refine.task("improve", Improve.class);
    improve.before(refine.task("evaluate", Evaluate.class));
    refine.until("accurate_enough", AccurateEnough.class);
    refine.before(dag.task("report", Report.class));

    public static class AccurateEnough implements UntilTask {
      @Override
      public LoopDecision check(Context context, Client client) {
        Metrics result = context.loop().getResult(Metrics.class);
        return new LoopDecision(result.error < 1e-6, String.format("error %.2g", result.error));
      }
    }

``context.loop()`` gives a body task or the gate its iteration, ``getPrevious(Metrics.class)`` the previous
iteration's result, and a gate's ``getResult(Metrics.class)`` this iteration's. A task outside the loop reads every
iteration with ``client.getXComSequence(Metrics.class, "refine.evaluate")``. An ``XComSequence`` fetches one value
per ``get(offset)`` call, and every value in one call with ``toList()``. See :ref:`loops-and-mapped-tasks` for when to
use a loop.

The gate is a task like any other, except that registration refuses a gate that sets ``trigger_rule``,
``depends_on_past``, ``start_date`` or ``end_date``: each would change when the gate runs, and it has to run after
every iteration.

.. _java-sdk/dag-result:

Returning a result from the Dag
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A result task's return value is the Dag run's result. The
``GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/wait?interval=1`` API then returns it under the task id, as it does
for a Python :ref:`Dag result <dag-result>`.

A task, a setup or a teardown can be a result. A condition, a switch, a loop's gate and a task from
``TriggerDagRun``, which returns no value, cannot: the build fails for an annotated method, and ``result()`` throws
for the interface. With annotations, put ``@Airflow.Result`` beside the ``@Airflow.Task``, ``@Airflow.Setup`` or
``@Airflow.Teardown`` that declares the task:

.. code-block:: java

    @Airflow.Task(id = "extract")
    public long extract() { return 8L; }

    @Airflow.Result
    @Airflow.Task(id = "total")
    public long total(long rows) { return rows * 2; }

    @Airflow.Deps
    static class Wiring implements EtlPipelineDeps {
      void depends() {
        total(extract());
      }
    }

With the interface, call ``result()`` on the task's handle:

.. code-block:: java

    var extract = dag.task("extract", Extract.class);
    dag.task("total", Total.class).result().after(extract);

.. code-block:: json

    {"state": "success", "results": {"total": 16}}

Each style has one spelling: ``result()`` throws ``IllegalStateException`` when an ``@Airflow.Deps`` wiring class
calls it, and ``returns_dag_result`` is not a ``config`` key. Any number of tasks can be a result. Only the return
value is part of the result, so a value a task writes with ``client.setXCom`` under a key other than
``return_value`` is not returned. A task that never writes ``return_value`` adds nothing to it: a ``Task``, or a
``void`` annotated method, that does not call ``client.setXCom(value)``. A method that returns ``null`` is in the
result as ``null``, where Python leaves out a task that returns ``None``.

A result task cannot sit inside a task loop, as in Python: the build fails for an annotated method, and
``Bundle.register`` throws for the interface. It cannot set ``do_xcom_push`` to ``false`` either, because it would
have nothing to return; the Dag then fails to load.

For a Python Dag, put ``@result`` above ``@task.stub``. The Java task handler does not change; it returns the value
as any task does, and ``@Airflow.Result`` on it does not compile.

.. code-block:: python

    from airflow.sdk import result, task


    @result
    @task.stub(queue="java")
    def summarize(): ...


Triggering another Dag
~~~~~~~~~~~~~~~~~~~~~~

``TriggerDagRun`` makes a task that starts a run of another Dag, as Python's ``TriggerDagRunOperator`` does.

With annotations, a ``@Airflow.Task`` method returns one. The method runs when the Dag is built, not when the
task runs, so it takes no arguments:

.. code-block:: java

    @Airflow.Task
    public TriggerDagRun triggerDownstream() {
      return new TriggerDagRun("downstream_etl").config("conf", Map.of("source", "java_etl"));
    }

With the interface, pass one to ``dag.task`` in place of a task class:

.. code-block:: java

    dag.task("trigger_downstream", new TriggerDagRun("downstream_etl").config("wait_for_completion", true));

``config`` takes the parameters of ``TriggerDagRunOperator``, spelled as in Python, such as ``conf``,
``wait_for_completion``, ``deferrable``, ``poke_interval``, ``allowed_states`` and ``failed_states``. Values are
sent as written, so Jinja templates are not rendered.

The task runs no Java code of yours, takes no inputs and cannot be a case of a switch. With ``deferrable``, it
waits in the triggerer, which needs the standard provider installed.

A complete example
~~~~~~~~~~~~~~~~~~

``java-sdk/example/src/java/org/apache/airflow/example/nativedag/`` declares the same Dag in both styles, with a
task group, a condition with labeled edges, a switch and a triggered Dag run.

.. _java-sdk/stub-tasks:

Implementing stub tasks of a Python Dag
---------------------------------------

Here a Python Dag declares the tasks and their dependencies, and Java implements some of them. Use it when the
Dag needs something a Java Dag cannot express yet (see :ref:`java-sdk/limitations`), or to mix Python and Java
tasks in one Dag.

The Python Dag
~~~~~~~~~~~~~~

.. code-block:: python

    from airflow.sdk import dag, task


    @dag
    def sales_pipeline():
        @task.stub(queue="java")
        def extract(): ...

        @task.stub(queue="java")
        def transform(extracted): ...

        @task
        def load(transformed):
            print(f"Loaded: {transformed}")

        load(transform(extract()))


    sales_pipeline()

``@task.stub`` declares a task that is implemented elsewhere, and ``queue`` sends it to the Java coordinator.

The Java side
~~~~~~~~~~~~~

With annotations, ``@Airflow.TaskHandler`` marks a method as the body of a stub task, naming the ``dag_id`` and
``task_id`` it implements. ``task`` defaults to the method name:

.. code-block:: java

    public class SalesPipeline {

      @Airflow.TaskHandler(dag = "sales_pipeline", task = "extract")
      public long extract() {
        return 3;
      }

      @Airflow.TaskHandler(dag = "sales_pipeline", task = "transform")
      public long transform(long extracted) {
        return extracted * 2;
      }
    }

    Server.create(args).serve(new Bundle().register(SalesPipeline.class));

With the interface, implement ``Task`` and register the class against the Dag and task ids:

.. code-block:: java

    public class Extract implements Task {
      @Override
      public void execute(Context context, Client client) {
        client.setXCom(3L);
      }
    }

    Server.create(args).serve(new Bundle().register("sales_pipeline", "extract", Extract.class));

The task id must match the stub's, including any task group prefix. ``register`` can be called any number of
times, so one bundle can implement the tasks of several Python Dags and declare Dags of its own.

Passing arguments
~~~~~~~~~~~~~~~~~

The arguments the Python Dag passes to a stub task reach the Java handler, either by position or by name.

**By position.** A ``@Airflow.TaskHandler`` method receives the arguments in order. ``Client`` and ``Context``
parameters, which the SDK injects, do not count:

.. code-block:: python

    @task.stub(queue="java")
    def score(rows, threshold): ...


    score(load_rows(), 0.75)

.. code-block:: java

    @Airflow.TaskHandler(dag = "etl", task = "score")
    public long score(Client client, long rows, double threshold) {
      // rows      <- the value load_rows returned
      // threshold <- 0.75
    }

**By name.** A class implementing ``TaskInput`` receives each argument in the public field of the same name,
ignoring case and underscores, so ``region_code`` reaches ``regionCode``. The class needs a public
no-argument constructor, and only its public non-final fields bind. ``@ArgName`` maps a field to an argument
whose name cannot match on its own, and is matched as written, with no folding:

.. code-block:: python

    score(region_code="emea", threshold=load_threshold())

.. code-block:: java

    public static class ScoreInput implements TaskInput {
      @ArgName("region_code")
      public String region;

      public double threshold;
    }

    @Airflow.TaskHandler(dag = "etl", task = "score")
    public long score(Client client, ScoreInput input) { ... }

With the interface, implement ``InputTask<I>`` instead of ``Task`` to receive a ``TaskInput``:

.. code-block:: java

    public class ScoreTask implements InputTask<ScoreInput> {
      @Override
      public void execute(Context context, Client client, ScoreInput input) { ... }
    }

The two forms handle a mismatch differently:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Case
     - By position (method parameters)
     - By name (``TaskInput`` fields)
   * - More arguments than the handler declares
     - The task fails.
     - A warning is logged, and the extra arguments are ignored.
   * - Fewer arguments than the handler declares
     - The task fails.
     - A warning is logged, and the field keeps its Java default.
   * - An argument resolves to ``null``
     - A boxed parameter (``Long``, ``Double``) receives ``null``; a primitive one fails the task with
       ``MissingXComException``.
     - Same as by position.
   * - Available in
     - ``@Airflow.TaskHandler`` methods.
     - ``@Airflow.TaskHandler`` methods and ``InputTask``.

An argument the Python call leaves at its default does not count towards the arguments by position, so the
method may leave it out. A method declares flat parameters or one ``TaskInput``, not both, and two fields whose
names match the same argument fail the build.

.. note::

  A dependency drawn with ``>>`` in the Python Dag orders the tasks and passes nothing. To read a value the call
  did not pass, use ``client.getXCom``.

Writing tasks
-------------

A task is an ordinary Java method or class. It works the same in both ways of using the SDK.

A ``@Airflow.Task`` or ``@Airflow.TaskHandler`` method can declare a ``Client`` and a ``Context`` parameter in any
position, and the SDK passes them in. A ``Task`` class receives both in ``execute``. ``Context`` describes the
running task, such as ``context.ti.taskId``, ``context.ti.tryNumber`` and ``context.dagRun.logicalDate``.

A value a method returns, or a ``Task`` class passes to ``client.setXCom``, becomes the task's ``return_value``
XCom, and is what a downstream task receives. A ``void`` method pushes nothing. Any other method's result is
pushed, so returning ``null`` stores a null XCom. An uncaught exception fails the task, and retries it if the
task has retries.

The ``Client``
~~~~~~~~~~~~~~

.. list-table::
   :header-rows: 1
   :widths: 40 60

   * - Method
     - Description
   * - ``getVariable(key)``
     - The Variable's value, or ``null`` when it does not exist.
   * - ``setVariable(key, value, description?)``
     - Stores a Variable, replacing any existing value. Values are strings, so serialize structured data, for
       example to JSON.
   * - ``deleteVariable(key)``
     - Removes a Variable.
   * - ``getConnection(connId)``
     - A ``Connection`` with ``id``, ``type``, ``host``, ``schema``, ``login``, ``password``, ``port`` and
       ``extra``. Throws when the connection does not exist.
   * - ``getXCom(taskId)``
     - The ``return_value`` XCom of a task in the same Dag run, or ``null`` when it does not exist. For a mapped
       task, it is the values of all its instances in a ``List`` ordered by map index. Overloads read another
       key, Dag, run, or one instance of a mapped task; a map index that selects no task instance reads
       ``null``. See the API reference. For the Java types values arrive as, see :ref:`java-sdk/types`.
   * - ``setXCom(value)`` / ``setXCom(key, value)``
     - Publishes an XCom value. The value must be JSON-serializable; ``null`` stores a null XCom.
       See :ref:`java-sdk/types`.
   * - ``getTaskStateStore()``
     - This task instance's key/value store, with ``get``, ``set``, ``delete`` and ``clear``. See
       :ref:`java-sdk/task-state-store`.

.. note::

   A value from a secrets backend, such as an ``AIRFLOW_VAR_*`` environment variable, still wins over the stored
   value when the Variable is read back. ``setVariable`` without a description clears the existing description.

The Dag run conf
~~~~~~~~~~~~~~~~

``context.dagRun.conf`` is the conf the Dag run was triggered with. It is a ``Map``, and its values have the Java
types listed in :ref:`the XCom type mapping <java-sdk/types>`. ``context.dagRun.getConf(type)`` reads the conf into
an instance of a class with typed fields instead:

.. code-block:: java

    public static class EtlConf {
      public String targetTable;
      public int limit = 100;
      public LocalDate since;
    }

    public class Load implements Task {
      @Override
      public void execute(Context context, Client client) {
        EtlConf etl = context.dagRun.getConf(EtlConf.class);
      }
    }

For a run triggered with the conf ``{"target_table": "sales", "since": "2024-01-31"}``, ``etl.targetTable`` is
``"sales"``, ``etl.since`` is ``LocalDate.of(2024, 1, 31)``, and ``etl.limit`` stays ``100``. Keys match field
names when case and underscores are ignored, and keys that match no field are ignored. ``getConf`` does not add
the defaults of the Dag's params, and the conf of a scheduled run is empty. For the classes that ``getConf``
accepts and the cases where it throws, see ``DagRun.getConf`` in the `Java SDK API reference
<https://airflow.apache.org/docs/java-sdk/stable/>`__.

.. _java-sdk/cancellation:

Stopping when Airflow asks
~~~~~~~~~~~~~~~~~~~~~~~~~~

Airflow asks a running task to stop when, for example, a user marks its task instance as failed. The
supervisor, the Airflow process that started the task's JVM, then sends the JVM ``SIGTERM``. If the JVM
is still running after a grace period, the supervisor sends ``SIGKILL``. When a user marks the task
instance failed or success, or clears it, the grace period is
:ref:`core.killed_task_cleanup_time <config:core__killed_task_cleanup_time>` seconds.

By default the JVM handles the signal as it does without the SDK: shutdown hooks run and the JVM exits.
A process the task started gets the same signals, because the supervisor signals the JVM's whole process
group. So a task does not need to stop a process that exits on ``SIGTERM`` and stays in that group.

To stop anything else, such as a job in an external system, implement ``StoppableTask``. This interface
adds ``onKill``, the Java counterpart of an operator's ``on_kill``:

.. code-block:: java

    public class ReportTask implements StoppableTask {
      private final ReportService service = new ReportService();
      private volatile String jobId;

      @Override
      public void execute(Context context, Client client) throws Exception {
        jobId = service.submit();
        if (context.isCancelled()) {
          service.cancel(jobId);
          throw new IllegalStateException("Airflow asked the task to stop");
        }
        service.waitFor(jobId); // Throws if the job fails or is cancelled.
      }

      @Override
      public void onKill(Context context) throws Exception {
        if (jobId != null) {
          service.cancel(jobId);
        }
      }
    }

With annotations, mark the method that stops the task with ``@Airflow.OnKill`` and name the task. The
method can take a ``Context``, and the annotation processor generates a ``StoppableTask`` that calls it on
the same object as the task method:

.. code-block:: java

    private final ReportService service = new ReportService();
    private volatile String jobId;

    @Airflow.Task(id = "build_report", retries = 2)
    public void buildReport(Context context) throws Exception {
      jobId = service.submit();
      if (context.isCancelled()) {
        service.cancel(jobId);
        throw new IllegalStateException("Airflow asked the task to stop");
      }
      service.waitFor(jobId); // Throws if the job fails or is cancelled.
    }

    @Airflow.OnKill(task = "build_report")
    public void stopReport() throws Exception {
      if (jobId != null) {
        service.cancel(jobId);
      }
    }

After starting such a task, the SDK catches the first ``SIGTERM`` or ``SIGINT``, and the JVM keeps running.
``Context.isCancelled()`` then returns true and the SDK calls ``onKill``. A task that checks for a stop request in a loop
can leave ``onKill``, or its ``@Airflow.OnKill`` method, empty. In that loop, it can call
``Context.awaitCancellation(timeout)`` instead of ``Thread.sleep``. In a task that is not a ``StoppableTask``,
``isCancelled`` and ``awaitCancellation`` throw. ``StoppableTask`` in the
`Java SDK API reference <https://airflow.apache.org/docs/java-sdk/stable/>`__ explains when the SDK calls ``onKill`` and
what ``onKill`` must handle.

Two things differ from ``on_kill`` in Python. ``on_kill`` runs on the task's own thread. ``onKill`` runs on a
separate thread while the task keeps running. And Python calls ``on_kill`` as soon as ``execution_timeout``
passes, while the Java SDK has no timer for ``execution_timeout``. ``onKill`` runs when the supervisor sends
``SIGTERM``, which is ``killed_task_cleanup_time`` seconds after the timeout.

If the SDK can catch neither ``SIGTERM`` nor ``SIGINT``, for example because the JVM runs with ``-Xrs``, the SDK
fails a ``StoppableTask`` before the task starts. Airflow does not retry the task. If the SDK let the task start
anyway, the task could begin work that ``onKill`` would never get the chance to stop. To run a ``StoppableTask``,
remove ``-Xrs`` from the JVM options. A runtime image built with ``jlink`` also needs the ``jdk.unsupported``
module.

.. _java-sdk/task-state-store:

Task state store
----------------

The task state store is a key/value store scoped to the task instance. A value written by one attempt is still
readable by the next, within the same Dag run, which makes it a good place for an external job id or a
checkpoint. See :doc:`/core-concepts/task-state-store` for the full concept.

.. code-block:: java

    @Airflow.Task
    public void submit(Client client) throws Exception {
      var store = client.getTaskStateStore();
      var jobId = (String) store.get("job_id");
      if (jobId == null) {
        jobId = submitJob();
        store.set("job_id", jobId, Duration.ofHours(6));
      }
      waitForJob(jobId);
      store.delete("job_id");
    }

* ``get`` returns ``null`` when the key is not set, and ``set`` stores any JSON-serializable value.
* ``set`` takes an optional retention: a positive ``Duration``, or ``TaskStateStore.NEVER_EXPIRE``. Without
  one, ``[state_store] default_retention_days`` applies, where ``0`` means never expire.
* ``delete`` removes one key, and ``clear`` removes every key of the task instance.
* ``[workers] state_store_backend`` is not used from Java tasks, so values are always stored in the metadata
  database. A key a Python task's custom backend offloaded reads back as that backend's reference marker. A
  value the backend kept in the database reads back as-is.

.. _java-sdk/logging:

Logging
-------

Anything a task writes to stdout or stderr appears in the Airflow task log. To send log records with their
levels, add one of the SDK's logging integrations. Each is discovered automatically once it is on the classpath,
and its version is managed by ``airflow-sdk-bom``.

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Logging API
     - Artifact
     - Setup
   * - ``System.Logger`` (Java Platform Logging)
     - ``org.apache.airflow:airflow-sdk-jpl``
     - None.
   * - SLF4J 2.x, including Logback users
     - ``org.apache.airflow:airflow-sdk-slf4j``
     - None. Remove any other SLF4J binding, such as ``logback-classic``.
   * - Log4j 2
     - ``org.apache.airflow:airflow-sdk-log4j2``
     - Add ``log4j-core`` at runtime, and an ``<AirflowAppender>`` in ``log4j2.xml``.
   * - ``java.util.logging``
     - ``org.apache.airflow:airflow-sdk-jul``
     - Call ``AirflowJulHandler.setup()`` in ``main`` before serving the bundle.

.. code-block:: groovy

    implementation("org.apache.airflow:airflow-sdk-slf4j:${airflowJavaSdkVersion}")

Use one integration per logging API: a second ``System.LoggerFinder`` or SLF4J binding on the classpath makes
the choice unpredictable. Apache Commons Logging can be bridged to SLF4J with ``jcl-over-slf4j``, or to Log4j 2
with ``log4j-jcl``.

For Log4j 2, declare the appender in ``log4j2.xml``:

.. code-block:: xml

    <Configuration>
      <Appenders>
        <AirflowAppender name="Airflow"/>
      </Appenders>
      <Loggers>
        <Root level="info">
          <AppenderRef ref="Airflow"/>
        </Root>
      </Loggers>
    </Configuration>

.. _java-sdk/types:

XCom type mapping
-----------------

XComs are stored as JSON, so a value read with ``getXCom`` arrives as the matching Java type:

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Python type
     - JSON
     - Java type
   * - ``int``
     - number (integer)
     - ``Long``, or ``BigInteger`` when it does not fit
   * - ``float``
     - number (decimal)
     - ``Double``
   * - ``str``
     - string
     - ``String``
   * - ``bool``
     - boolean
     - ``Boolean``
   * - ``None``
     - null
     - ``null``
   * - ``list``
     - array
     - ``List<Object>``
   * - ``dict``
     - object
     - ``Map<String, Object>``

``setXCom`` and the task-state store encode other objects with Jackson and any Jackson module in the bundle. An object with no properties to encode fails with ``IllegalArgumentException``. For details, see ``Client.setXCom`` in the `Java SDK API reference <https://airflow.apache.org/docs/java-sdk/stable/>`__.

A typed parameter receives the type it declares, so a ``double`` parameter accepts an integer and
``List<Double>`` holds ``Double`` elements. Use ``String`` rather than ``char``: a ``char`` parameter fails on a string
longer than one character.

A value declared as ``Object``, such as the values of a ``Map<String, Object>`` parameter or ``getConf`` field, reads
as a ``java.util.Map`` for a JSON object and a ``java.util.List`` for an array.

.. note::

   A Scala bundle needs ``jackson-module-scala`` to encode Scala values with ``setXCom`` or the task-state store.
   Spark bundles already include it. A value typed ``Any`` still reads as a ``java.util`` map or list. To receive a
   Scala collection, declare a Scala collection type.

.. _java-sdk/build:

Building a bundle
-----------------

Gradle and Maven recipes follow. An sbt build is in :ref:`java-sdk/scala`.

.. _java-sdk/build/gradle:

Gradle
~~~~~~

The ``org.apache.airflow.sdk`` Gradle plugin adds a ``bundle`` task, configured by ``airflowBundle``, as in the
:ref:`quick start <java-sdk/quick-start>`:

.. code-block:: bash

    ./gradlew bundle

It writes the bundle to ``build/bundle/``, which is all you deploy. The plugin also packs the source of each
class that declares a Dag, so the Airflow UI's **Code** view shows it.

* By default the bundle is one fat JAR with all dependencies. Set ``fatJar = false`` in ``airflowBundle`` for a
  thin JAR, and deploy every dependency JAR in ``build/bundle/`` with it.
* ``annotationProcessor`` is only needed for the annotation style.

.. _java-sdk/build/maven:

Maven
~~~~~

Set the release you want from
`Maven Central <https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk>`__ once as a property,
import ``airflow-sdk-bom`` to manage the SDK's artifact versions, and add the SDK and, for the annotation
style, the annotation processor:

.. code-block:: xml

    <properties>
      <airflow.sdk.version><version></airflow.sdk.version>
    </properties>

    <dependencyManagement>
      <dependencies>
        <dependency>
          <groupId>org.apache.airflow</groupId>
          <artifactId>airflow-sdk-bom</artifactId>
          <version>${airflow.sdk.version}</version>
          <type>pom</type>
          <scope>import</scope>
        </dependency>
      </dependencies>
    </dependencyManagement>

    <dependencies>
      <dependency>
        <groupId>org.apache.airflow</groupId>
        <artifactId>airflow-sdk</artifactId>
      </dependency>
    </dependencies>

    <plugin>
      <groupId>org.apache.maven.plugins</groupId>
      <artifactId>maven-compiler-plugin</artifactId>
      <configuration>
        <annotationProcessorPaths>
          <path>
            <groupId>org.apache.airflow</groupId>
            <artifactId>airflow-sdk-processor</artifactId>
            <version>${airflow.sdk.version}</version>
          </path>
        </annotationProcessorPaths>
      </configuration>
    </plugin>

Build a fat JAR with ``maven-shade-plugin``, setting the main class and the supervisor schema version the BOM
provides:

.. code-block:: xml

    <plugin>
      <groupId>org.apache.maven.plugins</groupId>
      <artifactId>maven-shade-plugin</artifactId>
      <executions>
        <execution>
          <phase>package</phase>
          <goals><goal>shade</goal></goals>
          <configuration>
            <transformers>
              <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                <mainClass>com.mycompany.airflow.hello.Main</mainClass>
                <manifestEntries>
                  <Airflow-Supervisor-Schema-Version>${airflow.supervisor.schema.version}</Airflow-Supervisor-Schema-Version>
                </manifestEntries>
              </transformer>
            </transformers>
          </configuration>
        </execution>
      </executions>
    </plugin>

``mvn package`` writes the JAR to ``target/``. For thin JARs, set ``Main-Class`` with ``maven-jar-plugin`` and
copy the runtime dependencies next to the JAR with ``maven-dependency-plugin``; the schema version is then read
from the ``airflow-sdk`` JAR. Maven does not check that the main class exists, so a wrong one fails at runtime.

To show a Dag's source in the **Code** view, pack the main class's source under ``META-INF/airflow/sources/``,
add ``src/main/resources/META-INF/airflow/sources.json`` naming it, and point the
``Airflow-Java-SDK-Sources`` manifest entry at that file:

.. code-block:: json

    {"entrypoint_path": "com/mycompany/airflow/hello/Main.java"}

.. code-block:: xml

    <build>
      <resources>
        <resource>
          <directory>src/main/resources</directory>
        </resource>
        <resource>
          <directory>src/main/java/com/mycompany/airflow/hello</directory>
          <includes><include>Main.java</include></includes>
          <targetPath>META-INF/airflow/sources/com/mycompany/airflow/hello</targetPath>
        </resource>
      </resources>
    </build>

    <Airflow-Java-SDK-Sources>META-INF/airflow/sources.json</Airflow-Java-SDK-Sources>

.. _java-sdk/scala:

Using the Java SDK from Scala
-----------------------------

The SDK targets the JVM, so you can implement tasks and declare Dags in Scala.
``java-sdk/scala_spark_example`` in the Airflow repository is a Gradle example that
runs Apache Spark from Scala task handlers. This section covers the Scala call
site, including a thin-bundle build with sbt.

Authoring
~~~~~~~~~

Use the interface style from :ref:`java-sdk/dag-definition`. Implement ``Task``,
declare a Dag with ``DagDef``, and register it with ``Bundle.register``. A public
Scala class has the no-argument constructor the runtime uses to construct a
``Task``. ``config`` keys that take a Java ``Iterable``, such as ``tags``, need
``.asJava``.

.. code-block:: scala

    package com.mycompany.airflow.hello

    import org.apache.airflow.sdk.{Bundle, Client, Context, DagDef, Server, Task}

    import scala.jdk.CollectionConverters._

    class Extract extends Task {
      override def execute(context: Context, client: Client): Unit =
        client.setXCom(java.lang.Long.valueOf(42L))
    }

    class Report extends Task {
      override def execute(context: Context, client: Client): Unit = {
        val rows = client.getXCom("extract").asInstanceOf[Number].longValue()
        println(s"extracted $rows rows")
      }
    }

    object HelloScala {
      def build(): DagDef = {
        val dag = new DagDef("scala_hello")
          .config("schedule", "@daily")
          .config("queue", "java")
          .config("tags", Seq("scala", "hello").asJava)
        val extract = dag.task("extract", classOf[Extract])
        val report = dag.task("report", classOf[Report])
        report.after(extract)
        dag
      }
    }

    object Main {
      def main(args: Array[String]): Unit =
        Server.create(args).serve(new Bundle().register(HelloScala.build()))
    }

For a Python Dag with :func:`@task.stub <airflow.sdk.task.stub>`, register each
handler class by Dag id and task id, as the Gradle example does:

.. code-block:: scala

    new Bundle().register("etl", "score", classOf[Score])

The annotation style (``@Airflow.Dag``, ``@Airflow.Task``, ``@Airflow.Deps``)
relies on a ``javac`` annotation processor that generates types such as
``HelloDagDeps``. ``scalac`` does not run that processor, so a wiring class that
extends the generated interface does not compile. ``@Airflow.TaskHandler`` can be
attached to a Scala method, but without the processor the SDK does not generate
the registrar that wires it, so register the task class yourself.

These examples compile on Scala 2.13 and Scala 3.

``TaskInput``
~~~~~~~~~~~~~

``TaskInput`` needs a public no-argument constructor
and public non-final fields, so write the input class in Java and implement
``InputTask`` in Scala:

.. code-block:: java

    package com.mycompany.airflow.hello;

    import org.apache.airflow.sdk.TaskInput;

    public class ScoreInput implements TaskInput {
      public String region;
      public double threshold;
    }

.. code-block:: scala

    import org.apache.airflow.sdk.{Client, Context, InputTask}

    import scala.jdk.CollectionConverters._

    class Score extends InputTask[ScoreInput] {
      override def execute(context: Context, client: Client, input: ScoreInput): Unit = {
        val summary = Map("region" -> input.region, "threshold" -> input.threshold).asJava
        client.setXCom(summary)
      }
    }

A Scala class with ``var`` fields compiles, but ``Bundle.register`` fails
because those fields are private on the JVM:

.. code-block:: text

    TaskInput field ScalaVarInput.query must be public and non-final so the SDK can assign its binding

A case class fails earlier, even when its parameters have defaults:

.. code-block:: text

    TaskInput class CaseInput needs a public no-argument constructor

XCom values
~~~~~~~~~~~

``setXCom`` and the task-state store encode a value with Jackson and the
Jackson modules in the bundle (see :ref:`java-sdk/types`). With
``jackson-module-scala`` in the bundle, a Scala ``Map``, ``Seq``, ``Option`` or
case class is stored as JSON. Spark bundles already include the module; any
other Scala bundle should add it:

.. code-block:: scala

    libraryDependencies +=
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % "<jackson-databind version>"

Without the module, a Scala collection or ``Option`` is stored as its bean
properties, such as ``{"empty": false, "traversableAgain": true}``, and a case
class is rejected with ``IllegalArgumentException``. Converting a collection
with ``.asJava``, as in the ``Score`` example above, works either way.

The module must match the minor version of the ``jackson-databind`` that
``airflow-sdk`` uses. A module built for another Jackson version is skipped
with a warning in the task log, and Scala values then fall back to the
behaviour without it. See the end of the next section for aligning it in sbt.

A value read back with ``getXCom``, or declared as ``Any``, is a ``java.util``
map or list even with the module, so convert it with ``.asScala``. A field or
parameter declared with a Scala collection type receives that type.

Building a thin bundle with sbt
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

sbt does not apply the Gradle plugin. A thin bundle works like the Maven thin
JAR: set ``Main-Class`` on the application JAR, and copy the runtime JARs next
to it. The supervisor schema version is then read from the ``airflow-sdk`` JAR,
as in the :ref:`Maven recipe <java-sdk/build/maven>`.

.. code-block:: scala

    ThisBuild / scalaVersion := "2.13.18"

    // Set this to a release from Maven Central:
    // https://central.sonatype.com/artifact/org.apache.airflow/airflow-sdk
    val airflowSdkVersion = "<version>"
    val bundleMainClass = "com.mycompany.airflow.hello.Main"

    lazy val bundle = taskKey[File]("Write a thin Java SDK bundle directory")

    lazy val root = (project in file("."))
      .settings(
        name := "hello-scala",
        javacOptions ++= Seq("--release", "17"),
        scalacOptions ++= Seq("-release", "17"),
        libraryDependencies += "org.apache.airflow" % "airflow-sdk" % airflowSdkVersion,
        Compile / mainClass := Some(bundleMainClass),
        Compile / packageBin / packageOptions += Package.ManifestAttributes(
          "Main-Class" -> bundleMainClass
        ),
        bundle := {
          val out = target.value / "bundle"
          IO.delete(out)
          IO.createDirectory(out)
          val app = (Compile / packageBin).value
          IO.copyFile(app, out / app.getName)
          (Runtime / fullClasspathAsJars).value
            .map(_.data)
            .filter(j => j.getName.endsWith(".jar") && j != app)
            .foreach(j => IO.copyFile(j, out / j.getName))
          out
        },
      )

``sbt bundle`` writes ``target/bundle/``. Deploy that directory as in
:ref:`java-sdk/native-dag-parsing`. When other JARs in the bundle also set
``Main-Class`` — Spark's dependencies do — set the coordinator's ``main_class``
to the bundle entry point (see :ref:`java-sdk/coordinator-config`):

.. code-block:: ini

    [sdk]
    coordinators = {
      "java": {
        "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
        "kwargs": {"main_class": "com.mycompany.airflow.hello.Main"}
      }
    }
    queue_to_coordinator = {"java": "java"}

A fat JAR must set the ``Airflow-Supervisor-Schema-Version`` manifest attribute
itself, as the Maven shade recipe does. A thin bundle should not, because the
attribute is already on the ``airflow-sdk`` JAR.

If the project also depends on Apache Spark, or on any other library that pins
``jackson-module-scala``, align that module to the ``jackson-databind`` version
``airflow-sdk`` uses; otherwise the module is skipped and Scala values are not
encoded as described in the XCom section above. Gradle often does this through
Jackson's published platform metadata; sbt and Maven do not. ``airflow-sdk``
1.0.0 pulls in ``jackson-databind`` 2.22.2:

.. code-block:: scala

    dependencyOverrides +=
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.22.2"

See `#66329 <https://github.com/apache/airflow/issues/66329>`__ for the broader
classpath-conflict discussion. If you also use ``airflow-sdk-log4j2`` next to
Spark, align ``log4j-api`` and ``log4j-core`` the same way to the version that
module declares. The Gradle example does this with
``platform("org.apache.logging.log4j:log4j-bom:2.26.1")``. For Spark's
``--add-opens`` list and a dedicated coordinator queue, see
``java-sdk/scala_spark_example/README.md``.

Deploying
---------

Where the bundle goes depends on what it contains.

.. _java-sdk/native-dag-parsing:

Dag definition
~~~~~~~~~~~~~~

Put the bundle in a Dag bundle, such as the default ``dags-folder`` bundle. The Dag processor runs each
executable JAR it finds to read its Dags, as it reads any other Dag file, so it needs a JRE and the same
``[sdk]`` configuration as the workers:

.. code-block:: ini

    [sdk]
    coordinators = {"java": {"classpath": "airflow.sdk.coordinators.java.JavaCoordinator"}}
    queue_to_coordinator = {"java": "java"}

With more than one ``JavaCoordinator``, map each Dag bundle that holds Java Dags to one of them in
``[sdk] dag_bundle_to_coordinator``, such as ``{"dags-folder": "java"}``, or its JARs fail to parse.

A task runs the JAR of its Dag from the same Dag bundle, at the version its Dag run was created with, on the
``JavaCoordinator`` its queue routes to.

* Every JAR whose manifest sets ``Main-Class`` is parsed. Many dependency JARs set one, so keep one executable
  JAR per Dag bundle, set the coordinator's ``main_class``, or list the other JARs in ``.airflowignore``.
* Two JARs that set the same ``Main-Class`` fail to parse.
* A JAR built with an ``org.apache.airflow:airflow-sdk`` release too old for this Airflow version fails to
  parse. Rebuild it with a newer release, or list it in ``.airflowignore``; tasks still find it. The SDK
  stamps its supervisor schema version on the JAR as the ``Airflow-Supervisor-Schema-Version`` manifest
  attribute, and the Dag processor rejects anything older than ``2026-10-30``.
* A bundle that fails to parse, or whose Dags have a cycle, shows up as an import error, and the other Dags keep
  working. Do not declare the same ``dag_id`` in a Python file of that Dag bundle too.

Python Dag with stub TaskHandler
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

By default, the coordinator loads the JARs that implement a stub task from the stub task's own Dag bundle, at
the version its Dag run was created with, so the JARs go next to the Python Dag that declares the stub.

To keep them in a Dag bundle of their own, name it with ``task_handler_bundle_name``. A task then uses the
version that bundle is on when the task starts:

.. code-block:: ini

    [dag_processor]
    dag_bundle_config_list = [
        {"name": "dags-folder", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {}},
        {
          "name": "java-task-handlers",
          "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
          "kwargs": {"path": "/opt/airflow/jars/sales-pipeline"}
        }
      ]

    [sdk]
    coordinators = {
      "java": {
        "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
        "kwargs": {"task_handler_bundle_name": "java-task-handlers"}
      }
    }
    queue_to_coordinator = {"java": "java"}

Every JAR in that Dag bundle goes on one classpath, so all its handlers share one set of dependencies. To isolate
conflicting versions, give the handlers a second Dag bundle, served by a second coordinator on its own queue.

The Dag processor also parses JARs that only implement stub tasks, and finds no Dags in them. List such JARs in
``.airflowignore`` to skip that; the coordinator still finds them. With its own Dag bundle, ignore everything in
it:

.. code-block:: bash

    # [core] dag_ignore_file_syntax = glob (the default)
    echo '*' > /opt/airflow/jars/sales-pipeline/.airflowignore

    # [core] dag_ignore_file_syntax = regexp
    echo '.' > /opt/airflow/jars/sales-pipeline/.airflowignore

Where the configuration is needed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The coordinator runs where tasks run, so the ``[sdk]`` configuration and a JRE are needed on the workers. With
``CeleryExecutor``, set them on the Celery workers. With ``LocalExecutor``, they run in subprocesses on the
scheduler's host, so set them there. The Dag processor needs them too: it parses the JARs, and checks the stub tasks of each
Python Dag against the handlers the JARs register. The API server never needs them.
Register every Dag bundle a coordinator names in ``[dag_processor] dag_bundle_config_list`` on every component.

The ``[sdk]`` configuration is read at startup, so restart these components after changing it. A rebuilt JAR is
picked up on the next task, since every task instance starts a new JVM.

.. _java-sdk/bundle-path-separator:

Dag bundle paths that contain a colon
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ``java`` command cannot load a classpath containing paths that use the ``:`` (colon) character (on POSIX
systems). The version directory of a Dag bundle may contain one, for example when it is named after a
timestamp. The coordinator tries to handle this automatically by reading such a bundle through a symbolic link
created in a temporary directory. A file or directory *inside* the Dag bundle still cannot contain the colon
separator. Such a Dag bundle fails to parse, and its tasks fail without retrying.

This approach should generally work. On the off chance it does not, however, all such links are located in
``airflow-java-classpath-<uid>`` under the temporary directory (``/tmp`` by default on Linux, or ``$TMPDIR``
if set). Airflow logs should also report which link corresponds to which bundle.

Each link is named after the first 16 hexadecimal digits of the SHA-256 hash of the bundle version's absolute
path, so the same path always gets the same link. Links are not removed immediately when they are not needed,
so some dead ones are expected. They are harmless. Airflow does delayed cleanups, so they should not grow
unbounded. You can also safely delete them *when Airflow is not running*; Airflow will recreate them
automatically the next time they are needed.

.. _java-sdk/coordinator-config:

:class:`~airflow.sdk.coordinators.java.JavaCoordinator` configuration
---------------------------------------------------------------------

The ``kwargs`` of a ``coordinators`` entry are passed to
:class:`~airflow.sdk.coordinators.java.JavaCoordinator`, and all of them are optional:

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - Parameter
     - Default
     - Description
   * - ``task_handler_bundle_name``
     - *(unset)*
     - The Dag bundle to load the JARs that implement stub tasks from. When unset, a stub task loads them from
       its own Dag bundle. It must be registered in ``[dag_processor] dag_bundle_config_list``.
   * - ``java_executable``
     - ``"java"``
     - Path to the ``java`` binary.
   * - ``jvm_args``
     - ``[]``
     - Extra JVM arguments, such as ``["-Xmx1g", "-Dsome.property=value"]``.
   * - ``main_class``
     - *(auto-detect)*
     - The entry-point class. When unset, the coordinator uses the JAR whose manifest sets ``Main-Class``, the
       first by path if several do. When set, only JARs with this ``Main-Class`` are parsed for Dags.
   * - ``task_startup_timeout``
     - ``10.0``
     - Seconds to wait for the JVM to start. Increase it if your bundle starts slowly, for example with a large
       classpath.

``task_handler_bundle_name`` only concerns stub tasks: a Dag declared in Java always runs from the Dag bundle it
was read from.

``queue_to_coordinator`` maps a queue to a coordinator entry, so every task on that queue runs on the JVM.

Set ``java_executable`` to an absolute path in production, so tasks run on a known JDK whatever ``java`` the
``PATH`` resolves to:

.. code-block:: ini

    [sdk]
    coordinators = {
      "java": {
        "classpath": "airflow.sdk.coordinators.java.JavaCoordinator",
        "kwargs": {"java_executable": "/usr/lib/jvm/java-17-openjdk/bin/java"}
      }
    }

.. _java-sdk/limitations:

Limitations
-----------

* **A Dag declared in Java cannot express everything yet.** Assets and dynamic task mapping have
  no Java form. Declare such a Dag in Python, and implement its tasks in Java with
  :func:`@task.stub <airflow.sdk.task.stub>`.
* **Cluster policies do not apply to Dags declared in Java.** ``dag_policy`` and ``task_policy`` do not run when
  the Dag processor reads them.
* **Some CLI commands do not take a Dag declared in Java.** ``airflow dags test``, ``tasks test`` and
  ``tasks render`` refuse it, and ``airflow dags reserialize`` skips it.
* **A task cannot read its params.** The worker sends a task's resolved params to the Java runtime, but the Java
  SDK has no call that gives them to the task. Read the conf with ``getConf``. The conf holds only the values the
  run was triggered with, so a run created without one, such as a scheduled run, has no defaults there.
* **One JVM per task instance.** Tasks cannot share in-process state; use XComs or an external store.
