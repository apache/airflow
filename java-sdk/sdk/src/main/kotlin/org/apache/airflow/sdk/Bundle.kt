/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.airflow.sdk

import org.apache.airflow.sdk.internal.builderName
import org.apache.airflow.sdk.internal.registrarName
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method

/**
 * All [DagDef]s that this JVM process can execute.
 *
 * Register everything before passing the bundle to [Server.serve]: serving
 * ends registration, so a `register` left below it fails rather than racing
 * the running task.
 *
 * @property dags Dags declared in Java, keyed by [DagDef.id].
 * @throws IllegalArgumentException if any two Dags share the same ID, if a
 *    task depends on an upstream that is not registered in its own Dag, or if
 *    the dependencies of a Dag contain a cycle, or if a task after a setup that is not a teardown has a
 *    trigger rule other than `all_success`.
 */
class Bundle(
  dags: Iterable<DagDef>,
) {
  /** Dags declared in Java, which own their own tasks. */
  internal val dags = linkedMapOf<String, DagDef>()

  /** Dags the Python file owns, holding the task handlers registered for them. */
  internal val taskHandlers = linkedMapOf<String, DagDef>()

  // This only guards the serve boundary, not registers racing each other. This is fine since
  // we only encourage one sync register() chain; single-threaded by contract.
  @Volatile
  private var served = false

  /** Creates an empty bundle to [register] into. */
  constructor() : this(emptyList())

  init {
    dags.forEach { register(it) }
  }

  /**
   * Registers a Dag.
   *
   * The Dag is checked as it is registered, so a bad edge fails here rather
   * than at the first task run.
   *
   * @return This bundle, for chaining.
   * @throws IllegalArgumentException if another Dag shares its ID, task
   *    handlers are already registered against it, a task depends on an
   *    upstream not registered in the same Dag, a task that decides which task
   *    runs is not declared with `If` or `Switch`, a task loop is one Airflow
   *    cannot run (see [LoopRef]), a task in a loop's body is a Dag result, the
   *    dependencies contain a cycle, or a task after a setup that is not a
   *    teardown has a trigger rule other than `all_success`.
   * @throws IllegalStateException if [Server.serve] has already been called.
   */
  fun register(dag: DagDef): Bundle {
    checkOpen()
    require(dag.id !in taskHandlers) {
      "Dag '${dag.id}' already has registered task handlers; a Dag declared in Java owns its " +
        "own tasks, so one Dag ID cannot have both"
    }
    val undoLoops = settleLoops(dag)
    try {
      for ((taskId, def) in dag.tasks) {
        require(UntilTask::class.java.isAssignableFrom(def.definition) == (def.loopGate != null)) {
          "Task '${def.id}' runs '${def.definition.name}', which decides whether a task loop goes on, but it is not a " +
            "loop's gate; declare it with LoopRef.until(...), in Dag '${dag.id}'"
        }
        for (upstream in def.upstreams) {
          require(dag.tasks[upstream.id] === upstream) {
            "Task '$taskId' in Dag '${dag.id}' depends on task '${upstream.id}' " +
              "that is not registered in the same Dag"
          }
        }
        val decides = DECIDER_TYPES.any { it.isAssignableFrom(def.definition) }
        require(decides == (def.decider != null)) {
          if (decides) {
            "Task '${def.id}' runs '${def.definition.name}', which decides which task runs, but nothing names " +
              "what it chooses; declare it with If(...) or Switch(...), in Dag '${dag.id}'"
          } else {
            "Task '${def.id}' chooses which task runs, but '${def.definition.name}' decides nothing, in Dag '${dag.id}'"
          }
        }
        def.decider?.let { decider ->
          decider.describe(def)?.let { throw IllegalArgumentException("$it, in Dag '${dag.id}'") }
          for (case in decider.cases) {
            require(dag.tasks[case.id] === case) {
              "Task '$taskId' in Dag '${dag.id}' can run task '${case.id}' " +
                "that is not registered in the same Dag"
            }
          }
        }
      }
      // Both checks read the task edges that the group edges expand into, so expand them once.
      val expansion = dag.expandGroupEdges()
      checkNoCycle(dag, expansion)
      checkSetupDownstream(dag, expansion)
      require(dags.putIfAbsent(dag.id, dag) == null) {
        "Dags in bundle have duplicate ID: ${dag.id}"
      }
    } catch (e: Throwable) {
      undoLoops()
      throw e
    }
    dag.registered = true
    return this
  }

  /**
   * Registers what an annotated class holds, read from the class itself so
   * there is no second name to keep in sync.
   *
   * An [Airflow.Dag] class contributes the Dag its generated builder builds; a
   * class of [Airflow.TaskHandler] methods contributes each handler, bound to
   * the Dag the Python file owns. A class can carry both.
   *
   * @param annotated A class carrying [Airflow.Dag] or [Airflow.TaskHandler].
   * @return This bundle, for chaining.
   * @throws IllegalArgumentException if the class has no generated code,
   *    because annotation processing did not run over it, or if the Dag's
   *    wiring is invalid, such as a task the `@Airflow.Deps` class did not
   *    call.
   */
  fun register(annotated: Class<*>): Bundle {
    checkOpen()
    val dag = annotated.getAnnotation(Airflow.Dag::class.java)
    if (dag != null) {
      val builder = generated(builderName(annotated.packageName, annotated.simpleName, dag.to), annotated, "builder")
      register(invokeGenerated(builder.getMethod("build")) as DagDef)
    }
    if (dag == null || annotated.declaredMethods.any { it.isAnnotationPresent(Airflow.TaskHandler::class.java) }) {
      val registrar = generated(registrarName(annotated.name), annotated, "registrar")
      invokeGenerated(registrar.getMethod("registerInto", Bundle::class.java), this)
    }
    return this
  }

  /**
   * Registers one task implementation against a Dag the Python file owns, for
   * a task with no annotation to read the ids from.
   *
   * The Dag is created on first use and holds only the tasks registered
   * here; its graph lives in the Python Dag file.
   *
   * @param dagId Dag ID as declared in the Python Dag file.
   * @param taskId Task ID as declared by the `@task.stub` function.
   * @param definition Class that implements [Task].
   * @return This bundle, for chaining.
   * @throws IllegalArgumentException if a Dag declared in Java already holds
   *    that ID.
   * @throws IllegalStateException if [Server.serve] has already been called.
   */
  fun register(
    dagId: String,
    taskId: String,
    definition: Class<out Task>,
  ): Bundle {
    checkOpen()
    require(dagId !in dags) {
      "Dag '$dagId' is declared in Java; attach its tasks with addTask(...) rather than " +
        "registering task handlers for them"
    }
    taskHandlers.getOrPut(dagId) { DagDef(dagId) }.addTask(taskId, definition)
    return this
  }

  /** The task to run for a request, from whichever side registered its Dag. */
  internal fun taskDef(
    dagId: String,
    taskId: String,
  ): TaskDef? = (dags[dagId] ?: taskHandlers[dagId])?.tasks?.get(taskId)

  private fun generated(
    name: String,
    from: Class<*>,
    what: String,
  ): Class<*> =
    try {
      Class.forName(name, true, from.classLoader)
    } catch (e: ClassNotFoundException) {
      throw IllegalArgumentException(
        "No generated $what $name for ${from.name}; does it carry @Airflow.Dag or " +
          "@Airflow.TaskHandler, and is airflow-sdk-processor on the annotationProcessor path?",
        e,
      )
    }

  private fun invokeGenerated(
    method: Method,
    vararg args: Any?,
  ): Any? =
    try {
      method.invoke(null, *args)
    } catch (e: InvocationTargetException) {
      throw e.cause ?: e
    }

  /**
   * Ends registration, so a `register` left below `serve` is reported as the
   * mistake it is rather than racing the runtime. [Server] calls it when it
   * starts serving, whatever the run turns out to do.
   */
  internal fun finalizeRegistration() {
    served = true
  }

  private fun checkOpen() = check(!served) { "Server.serve has already been called; register everything before serve" }
}

/** Task types the SDK runs through a decider, so each needs the sides it chooses between. */
private val DECIDER_TYPES = listOf(ConditionTask::class.java, SwitchTask::class.java)

// Reject cycles produced by before and after at registration time. This is (non-tailrec-eligible)
// recursive and could blow up with deep dependency chains. I kept the recursive implementation
// for readability since the scenario is unlikely; feel free to rewrite if it blows up for you.
private fun checkNoCycle(
  dag: DagDef,
  expansion: GroupExpansion,
) {
  val visiting = mutableSetOf<String>()
  val done = mutableSetOf<String>()

  fun visit(def: TaskDef) {
    if (def.id in done) return
    require(visiting.add(def.id)) {
      "Task dependencies in Dag '${dag.id}' contain a cycle involving task '${def.id}'"
    }
    expansion.upstreamsOf(def).forEach { dag.tasks[it]?.let(::visit) }
    visiting -= def.id
    done += def.id
  }

  dag.tasks.values.forEach(::visit)
}

/**
 * Python's `DAG.validate_setup_teardown`: every task right after a setup, except a teardown, keeps the
 * `all_success` trigger rule, so that clearing a setup behaves the same whichever way it is reached.
 * Python raises this when it validates the Dag; the Java SDK does when the Dag is registered, and
 * again when it is serialized, since a task or group can be added after registration.
 *
 * @throws IllegalArgumentException if such a task has another trigger rule.
 */
internal fun checkSetupDownstream(
  dag: DagDef,
  expansion: GroupExpansion,
) {
  val setups = dag.tasks.filterValues { it.isSetup }.keys
  if (setups.isEmpty()) return
  for (def in dag.tasks.values) {
    if (def.isTeardown) continue
    val rule = def.configValues["trigger_rule"] ?: "all_success"
    if (rule == "all_success") continue
    expansion.upstreamsOf(def).firstOrNull { it in setups }?.let { setup ->
      throw IllegalArgumentException(
        "Setup tasks must be followed with trigger rule 'all_success', but task '${def.id}' after setup " +
          "'$setup' has trigger rule '$rule', in Dag '${dag.id}'",
      )
    }
  }
}

/**
 * Entry point for declaring the [DagDef]s that this bundle contains.
 *
 * Implement this interface to create a Dag bundle to be served by [Server].
 *
 * ```java
 * public class MyBundleBuilder implements BundleBuilder {
 *     @Override
 *     public Iterable<DagDef> getDags() {
 *         return List.of(MyDagBuilder.build());
 *     }
 *
 *     public static void main(String[] args) {
 *         Server.create(args).serve(new MyBundleBuilder().build());
 *     }
 * }
 * ```
 */
interface BundleBuilder {
  /**
   * Returns all [DagDef]s that belong to this bundle.
   *
   * Called once during [build]; Dag IDs must be unique across the returned
   * collection.
   *
   * @throws IllegalArgumentException if any two Dags share the same ID.
   */
  fun getDags(): Iterable<DagDef>

  /**
   * Constructs a [Bundle] from the Dags returned by [getDags].
   *
   * @throws IllegalArgumentException if any two Dags share the same ID.
   */
  fun build(): Bundle = Bundle(getDags())
}
