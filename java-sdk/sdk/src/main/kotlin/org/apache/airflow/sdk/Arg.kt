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

/**
 * A value a task can be given: the output of an upstream task, carried by the
 * [TaskRef] that task's registration returned, or an inline constant.
 *
 * A constant has to be wrapped because a bare `Double` cannot implement this
 * type: boxed types only, no primitives.
 *
 * @param T Type of the value.
 */
sealed class Arg<T> : MapInput<T>() {
  companion object {
    /**
     * Wraps an inline constant as a task argument, passed to the task as a
     * constant and creating no dependency edge.
     *
     * [Deps.lit] is the spelling an [Airflow.Deps] class uses; this is the same
     * call for code with no `Deps` in scope.
     *
     * @param value Constant to bind; may be null for a nullable parameter.
     */
    @JvmStatic
    @Suppress("UNCHECKED_CAST")
    fun <T> lit(value: T?): Arg<T> = LiteralArg(value, snapshot(value, "The value of lit(...)"))
  }
}

/**
 * A constant argument. An unmapped task receives [value] itself, the object the author gave. The Dag is written from
 * [written], a copy taken when the argument was made, so a later change to [value] does not change the Dag.
 */
internal class LiteralArg<T>(
  internal val value: T?,
  internal val written: Any? = snapshot(value),
) : Arg<T>()

/**
 * The output of a registered task, and the task's place in the flow.
 *
 * Passing this handle into another task's arguments feeds this task's return
 * value into that parameter and wires the data edge. [Deps.Flow.before] and
 * [Deps.Flow.after] wire an ordering-only edge instead, where nothing flows
 * but the sequence.
 *
 * @param T Return type of the task this handle refers to.
 */
open class TaskRef<T> internal constructor(
  internal val def: TaskDef,
) : Arg<T>(),
  Deps.Flow {
  override fun nodes(): List<TaskDef> = listOf(def)

  override fun before(vararg next: Deps.Flow): TaskRef<T> {
    super<Deps.Flow>.before(*next)
    return this
  }

  override fun after(vararg previous: Deps.Flow): TaskRef<T> {
    super<Deps.Flow>.after(*previous)
    return this
  }

  /**
   * Sets one task-level configuration value, so a task built through
   * [DagDef.task] is configured where it is created.
   *
   * See [TaskDef.config] for the keys, including `"on_failure_fail_dagrun"`, which only a teardown takes
   * as `true`, and `"trigger_rule"`, which a teardown does not take.
   *
   * @param key Airflow task setting name.
   * @param value Value matching the key's schema type.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if the key is unknown, the value type
   *    does not match, or `"queue"` is blank. Also if the key is `"on_failure_fail_dagrun"`, the value
   *    is `true` and the task is not a teardown, or if the key is `"trigger_rule"` and the task is a
   *    teardown.
   */
  fun config(
    key: String,
    value: Any?,
  ): TaskRef<T> {
    def.config(key, value)
    return this
  }

  /**
   * Declares a param of this task, which overrides the Dag's param of the same name for this task.
   *
   * ```java
   * dag.task("report", Report.class).param("dry_run", Param.of(false));
   * ```
   *
   * @param name Param name.
   * @param param Default value, description and schema of the param.
   * @return This handle, for chaining.
   * @throws IllegalArgumentException if [name] is empty, or the task already has a param with that name.
   *
   * @see Param
   */
  fun param(
    name: String,
    param: Param,
  ): TaskRef<T> {
    def.param(name, param)
    return this
  }

  /**
   * Makes this task's return value part of the Dag run's result, as [TaskDef.result] does.
   *
   * @return This handle, for chaining.
   * @throws IllegalStateException if this task is a loop's gate or triggers another Dag, or if an
   *    `@Airflow.Deps` wiring class is running: mark the task method with [Airflow.Result] there.
   */
  fun result(): TaskRef<T> {
    def.result()
    return this
  }
}

/**
 * The handle of a task in a task loop's body, which the generated wiring view of
 * an `@Airflow.Loop` class hands back. Passed to a task in the same loop, it
 * gives one iteration's result. Passed to a task outside the loop, whose
 * parameter is an [XComSequence], it gives every iteration's result.
 */
class LoopTaskRef<T> internal constructor(
  def: TaskDef,
) : TaskRef<T>(def) {
  companion object {
    /** The loop-body view of [ref]. Called by generated wiring code. */
    @JvmStatic
    fun <T> of(ref: TaskRef<T>): LoopTaskRef<T> = LoopTaskRef(ref.def)
  }
}
