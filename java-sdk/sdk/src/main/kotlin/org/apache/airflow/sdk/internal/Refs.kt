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

package org.apache.airflow.sdk.internal

import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.LiteralArg
import org.apache.airflow.sdk.LoopRef
import org.apache.airflow.sdk.MapInput
import org.apache.airflow.sdk.MappedInput
import org.apache.airflow.sdk.MappedSpec
import org.apache.airflow.sdk.MappedTaskRef
import org.apache.airflow.sdk.Param
import org.apache.airflow.sdk.Source
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskGroupRef
import org.apache.airflow.sdk.TaskRef
import java.util.SortedMap

/**
 * @suppress
 *
 * The recorder behind an `@Airflow.Deps` wiring class. Public so that
 * processor-generated wiring views can call it; not user-facing API.
 *
 * A wiring view's methods are `default` methods on an interface, so they hold
 * no Dag of their own. [record] puts the Dag being built in scope for exactly
 * the duration of one `depends()` call, and the view's methods register into
 * it. Nothing parses a syntax tree: identity travels with the [TaskRef] a
 * call returns, so a result held in a local and reused just works.
 */
object Refs {
  private class Recording(
    val dag: DagDef,
  ) {
    val byTaskId = linkedMapOf<String, Any>()
  }

  private val recording = ThreadLocal<Recording?>()

  /**
   * Runs one `depends()` call with [dag] in scope, then returns the Dag the
   * wiring built.
   *
   * @param groupIds Full ID of every task group, parents before the groups
   *    nested in them. All are created before `depends()` runs, so the wiring
   *    can order a group before calling any of its tasks, and a group holding
   *    no tasks still exists.
   * @throws IllegalArgumentException if the wiring left a declared task
   *    unregistered.
   */
  @JvmStatic
  fun record(
    dag: DagDef,
    taskIds: List<String>,
    groupIds: List<String>,
    depends: Runnable,
  ): DagDef = record(dag, taskIds, groupIds, emptyMap(), depends)

  /** [record] for a Dag whose groups include loops: [loops] maps a loop's group ID to its bound. */
  @JvmStatic
  fun record(
    dag: DagDef,
    taskIds: List<String>,
    groupIds: List<String>,
    loops: Map<String, Int>,
    depends: Runnable,
  ): DagDef {
    check(recording.get() == null) { "Dag wiring is already being recorded on this thread" }
    groupIds.forEach { createGroup(dag, it, loops[it]) }
    recording.set(Recording(dag))
    try {
      depends.run()
    } finally {
      recording.remove()
    }
    val missing = taskIds.filterNot { it in dag.tasks }
    require(missing.isEmpty()) {
      "Wiring for Dag '${dag.id}' did not register task(s) ${missing.joinToString { "'$it'" }}: " +
        "every @Airflow.Task method must be called in the @Airflow.Deps class"
    }
    checkMapped(dag)
    return dag
  }

  /**
   * Declares the params of [dag] that an `@Airflow.Params` method returned, in the order [declarationOrder] gives.
   *
   * @throws IllegalArgumentException if the method returned null, a null param, or an empty name.
   */
  @JvmStatic
  fun dagParams(
    dag: DagDef,
    params: Map<String, Param?>?,
  ) {
    requireNotNull(params) { "The @Airflow.Params method of Dag '${dag.id}' returned null" }
    declarationOrder(params).forEach { (name, param) ->
      dag.param(name, requireNotNull(param) { "The @Airflow.Params method of Dag '${dag.id}' has a null param '$name'" })
    }
  }

  /**
   * Declares the params of the task [taskId] that an `@Airflow.Params(task = ...)` method returned, in the order
   * [declarationOrder] gives.
   *
   * @throws IllegalArgumentException if the method returned null, a null param or an empty name, or [dag] has no
   *    such task.
   */
  @JvmStatic
  fun taskParams(
    dag: DagDef,
    taskId: String,
    params: Map<String, Param?>?,
  ) {
    requireNotNull(params) { "The @Airflow.Params method of task '$taskId' returned null" }
    val task = requireNotNull(dag.tasks[taskId]) { "Dag '${dag.id}' has no task '$taskId'" }
    declarationOrder(params).forEach { (name, param) ->
      task.param(name, requireNotNull(param) { "The @Airflow.Params method of task '$taskId' has a null param '$name'" })
    }
  }

  /**
   * [params] in the order the Dag serializes them, which the Dag version's hash depends on.
   *
   * A `LinkedHashMap` or a `SortedMap` keeps the order its author chose, and so does a map of fewer than two
   * entries. Any other map is sorted by name, including a wrapper around a `LinkedHashMap` such as
   * `Collections.unmodifiableMap(linked)`, because the SDK cannot tell what order the wrapper holds. The iteration
   * order of a map such as `Map.of`, `HashMap` or `Map.copyOf` can change from one JVM run to the next, which could
   * give the Dag a new version on every parse.
   * Sorting rather than rejecting such a map is deliberate: it never fails a Dag that would otherwise work, the
   * result is stable, and an author who wants another order chooses it with a `LinkedHashMap`.
   */
  private fun <V> declarationOrder(params: Map<String, V>): Map<String, V> =
    if (params is LinkedHashMap<*, *> || params is SortedMap<*, *> || params.size < 2) {
      params
    } else {
      params.toSortedMap()
    }

  /**
   * Records a task that takes no data arguments.
   *
   * @param groupId Full ID of the task group holding it, empty when it sits in
   *    none. The generated wiring view knows which it is.
   * @return The handle representing this task, memoized by [TaskDef.id] so every call
   *    yields the same one.
   */
  @JvmStatic
  fun <T> node(
    groupId: String,
    def: TaskDef,
  ): TaskRef<T> = call(groupId, def, emptyList())

  /**
   * Records a task called with named arguments, as a generated wiring view
   * does. [names] is the task parameter each argument feeds, in the same
   * order, and is what the serialized Dag carries as the task's binding spec.
   *
   * @param groupId Full ID of the task group holding it, empty when it sits in
   *    none. The generated wiring view knows which it is.
   *
   * @return The handle representing this task, memoized by [TaskDef.id] so a result
   *    held in a local and reused refers to one node.
   * @throws IllegalArgumentException if an argument is a raw Java `null`
   *    rather than `lit(null)`.
   */
  @JvmStatic
  @Suppress("UNCHECKED_CAST", "SpreadOperator")
  fun <T> call(
    groupId: String,
    def: TaskDef,
    names: List<String>,
    vararg args: Arg<*>?,
  ): TaskRef<T> {
    require(names.isEmpty() || names.size == args.size) {
      "Task '${def.id}' was wired with ${args.size} argument(s) under ${names.size} name(s)"
    }
    val inputs =
      args.mapIndexed { i, arg ->
        requireNotNull(arg) {
          "Argument ${i + 1} of task '${def.id}' is null; wrap a null constant as lit(null)"
        }
      }
    val active =
      checkNotNull(recording.get()) {
        "Task '${def.id}' was wired outside an @Airflow.Deps class; the wiring view's methods " +
          "only record while the generated builder is running depends()"
      }
    active.byTaskId[def.id]?.let { existing ->
      require(inputs.isEmpty()) {
        "Task '${def.id}' is wired more than once with arguments; call it once and reuse the handle it returned"
      }
      return existing as TaskRef<T>
    }
    inputs.forEach { input ->
      when (input) {
        is TaskRef<*> -> def.dependsOn(input.def)
        is MappedTaskRef<*> -> def.dependsOn(input.def)
        is LiteralArg<*> -> Unit
      }
    }
    def.inputs += inputs
    def.inputNames += names
    adopt(active.dag, groupId, def)
    return TaskRef<T>(def).also { active.byTaskId[def.id] = it }
  }

  /**
   * Records a mapped task, called with an argument for each of its parameters, in the order [names] gives. Each upstream
   * a parameter reads draws a dependency edge, as an argument of [call] does.
   *
   * @return The handle representing this task.
   * @throws IllegalArgumentException if the task was wired already: a mapped task always has arguments.
   */
  internal fun <T> callMapped(
    groupId: String,
    def: TaskDef,
    names: List<String>,
    inputs: List<MappedInput>,
  ): MappedTaskRef<T> {
    require(names.size == inputs.size) {
      "Task '${def.id}' was wired with ${inputs.size} argument(s) under ${names.size} name(s)"
    }
    val active =
      checkNotNull(recording.get()) {
        "Task '${def.id}' was wired outside an @Airflow.Deps class; the wiring view's methods " +
          "only record while the generated builder is running depends()"
      }
    require(def.id !in active.byTaskId) {
      "Task '${def.id}' is wired more than once with arguments; call it once and reuse the handle it returned"
    }
    val spec = MappedSpec(inputs)
    spec.upstreams().forEach { def.dependsOn(it) }
    def.mapped = spec
    def.inputNames += names
    adopt(active.dag, groupId, def)
    return MappedTaskRef<T>(def).also { active.byTaskId[def.id] = it }
  }

  /**
   * Records a mapped task, as a generated wiring view does: [args] are the arguments for the parameters [names], and
   * an [expand][org.apache.airflow.sdk.Deps.expand] among them makes the task run once for each element.
   *
   * @return The handle representing this task.
   * @throws IllegalArgumentException if no argument is a source, so nothing varies per instance, or an argument is a
   *    raw Java `null` rather than `lit(null)`.
   */
  @JvmStatic
  @Suppress("SpreadOperator")
  fun <T> callMapped(
    groupId: String,
    def: TaskDef,
    names: List<String>,
    vararg args: MapInput<*>?,
  ): MappedTaskRef<T> {
    val inputs =
      args.mapIndexed { i, arg ->
        val input = requireNotNull(arg) { "Argument ${i + 1} of task '${def.id}' is null; wrap a null constant as lit(null)" }
        when (input) {
          is Source<*> -> MappedInput.Expand(input.node)
          is LiteralArg<*> -> MappedInput.Value(input.written)
          is TaskRef<*> -> MappedInput.Task(input.def)
          is MappedTaskRef<*> -> MappedInput.Task(input.def)
        }
      }
    require(inputs.any { it is MappedInput.Expand }) {
      "Task '${def.id}' is @Airflow.Mapped, but its call has no expand(...) among its arguments, so nothing varies " +
        "per instance; wrap an argument that varies in expand(...)"
    }
    return callMapped(groupId, def, names, inputs)
  }

  /**
   * Records what the task method of mapped or reduced task [def] declares, so the Dag read can check how it is wired:
   * the boxed type it returns, whether that is a primitive, and the primitive parameters, by name and type.
   * Returns [def].
   */
  @JvmStatic
  fun mappedTypes(
    def: TaskDef,
    returnType: String,
    returnsPrimitive: Boolean,
    primitiveParams: Map<String, String>,
  ): TaskDef {
    def.returnTypeName = returnType
    def.returnsPrimitive = returnsPrimitive
    def.primitiveParams = primitiveParams
    return def
  }

  /**
   * Records the parameters of [def] that javac lets a mapped task's whole output reach although they are not an
   * `XComSequence`, such as an `Iterable<Long>` or an `Object`. [declared] holds the parameter's name, its declared
   * type, and the element type to suggest, or an empty string for none, in threes. Returns [def].
   */
  @JvmStatic
  fun sequenceLookalikes(
    def: TaskDef,
    vararg declared: String,
  ): TaskDef {
    declared.toList().chunked(3).forEach { (name, type, element) -> def.sequenceLookalikes[name] = type to element }
    return def
  }

  private fun adopt(
    dag: DagDef,
    groupId: String,
    def: TaskDef,
  ) {
    if (groupId.isEmpty()) {
      dag.addTask(def)
    } else {
      dag.groups
        .getValue(groupId)
        .adopt(def)
    }
  }

  /**
   * The task group with this full ID in the Dag being recorded. Public so the
   * generated wiring view can resolve the group it stands for.
   */
  @JvmStatic
  fun group(id: String): TaskGroupRef {
    val active =
      checkNotNull(recording.get()) {
        "Task group '$id' was looked up outside an @Airflow.Deps class"
      }
    return requireNotNull(active.dag.groups[id]) {
      "Dag '${active.dag.id}' has no task group '$id'"
    }
  }

  /**
   * Wires the gate of the loop [groupId], as [call] wires a task. An
   * `@Airflow.Until` method's wiring-view method calls it.
   */
  @JvmStatic
  @Suppress("SpreadOperator")
  fun <T> gate(
    groupId: String,
    def: TaskDef,
    names: List<String>,
    vararg args: Arg<*>?,
  ): TaskRef<T> {
    val ref = call<T>(groupId, def, names, *args)
    val loop =
      recording
        .get()!!
        .dag.groups
        .getValue(groupId) as LoopRef
    if (loop.gate !== ref.def) {
      loop.markGate(ref.def)
      loop.hasUntil = true
    }
    return ref
  }

  /**
   * Records what the task method of [def], a task in a loop, returns, and the `T`
   * of its `Loop<T>` parameter or null for none, so registration can check that
   * `T` takes what the loop's terminal task returns. Returns [def].
   */
  @JvmStatic
  fun loopTypes(
    def: TaskDef,
    returns: Class<*>,
    loopValue: Class<*>?,
  ): TaskDef {
    def.resultClass = returns
    def.loopValueClass = loopValue
    return def
  }

  /** Marks [def] as a Dag result task, for a task method carrying `@Airflow.Result`, and returns [def]. */
  @JvmStatic
  fun returnsDagResult(def: TaskDef): TaskDef {
    def.returnsDagResult = true
    return def
  }

  /** Whether an `@Airflow.Deps` wiring class is running on this thread. */
  internal fun isRecording(): Boolean = recording.get() != null

  /** The ID of the Dag whose wiring is being recorded on this thread, if one is. */
  internal fun recordingDagId(): String? = recording.get()?.dag?.id

  /** Marks the parameters [names] of [def] as [org.apache.airflow.sdk.XComSequence]s, and returns [def]. */
  @JvmStatic
  fun readsSequences(
    def: TaskDef,
    names: List<String>,
  ): TaskDef {
    def.sequenceInputNames += names
    return def
  }

  /**
   * Creates the group with full ID [id] in [dag], as a loop of [maxIterations]
   * when that is set. Its enclosing group already exists, because [record]
   * takes parents before the groups nested in them.
   */
  private fun createGroup(
    dag: DagDef,
    id: String,
    maxIterations: Int?,
  ) {
    val parentId = id.substringBeforeLast('.', "")
    val parent = dag.groups[parentId]
    if (parent == null) {
      dag.addGroup(null, id, maxIterations)
    } else {
      dag.addGroup(parent, id.substringAfterLast('.'), maxIterations)
    }
  }
}
