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
import org.apache.airflow.sdk.Param
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskGroupRef
import org.apache.airflow.sdk.TaskRef
import org.apache.airflow.sdk.requireParamName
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
    val byTaskId = linkedMapOf<String, TaskRef<*>>()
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
  ): DagDef {
    check(recording.get() == null) { "Dag wiring is already being recorded on this thread" }
    groupIds.forEach { createGroup(dag, it) }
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
    return dag
  }

  /**
   * Declares the params of [dag] that an `@Airflow.Params` method returned, in the order [declarationOrder] gives.
   *
   * @throws IllegalArgumentException if the method returned null, a null param, or a blank name.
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
   * @throws IllegalArgumentException if the method returned null, a null param or a blank name, or [dag] has no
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
      requireParamName("task '$taskId'", name)
      requireNotNull(param) { "The @Airflow.Params method of task '$taskId' has a null param '$name'" }
      require(task.params.putIfAbsent(name, param) == null) { "Task '$taskId' already has a param named: $name" }
    }
  }

  /**
   * [params] in the order the Dag serializes them, which the Dag version's hash depends on.
   *
   * A `LinkedHashMap` or a `SortedMap` keeps the order its author chose, and so does a map of fewer than two
   * entries. The iteration order of any other map, such as `Map.of`, `HashMap` or `Map.copyOf`, changes from one
   * JVM run to the next, which would give the Dag a new version on every parse, so its params are sorted by name.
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
    inputs.filterIsInstance<TaskRef<*>>().forEach { def.dependsOn(it.def) }
    def.inputs += inputs
    def.inputNames += names
    if (groupId.isEmpty()) {
      active.dag.addTask(def)
    } else {
      active.dag.groups
        .getValue(groupId)
        .adopt(def)
    }
    return TaskRef<T>(def).also { active.byTaskId[def.id] = it }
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
   * Creates the group with full ID [id] in [dag]. Its enclosing group already
   * exists, because [record] takes parents before the groups nested in them.
   */
  private fun createGroup(
    dag: DagDef,
    id: String,
  ) {
    val parentId = id.substringBeforeLast('.', "")
    if (parentId.isEmpty()) {
      dag.taskGroup(id)
    } else {
      dag.groups.getValue(parentId).taskGroup(id.substringAfterLast('.'))
    }
  }
}
