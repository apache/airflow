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
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.MappedTaskRef
import org.apache.airflow.sdk.MissingXComException
import org.apache.airflow.sdk.TaskRef
import org.apache.airflow.sdk.XComSequence
import org.apache.airflow.sdk.execution.ArgBinding
import java.lang.reflect.ParameterizedType
import java.lang.reflect.Type

private fun Type.rawClass(): Class<*>? =
  when (this) {
    is Class<*> -> this
    is ParameterizedType -> rawType as? Class<*>
    else -> null
  }

/**
 * @suppress
 *
 * A task's arguments addressed **by position**, in the stub signature's
 * declaration order.
 *
 * This is what the annotation processor emits for a task method's flat data
 * parameters, and it is not user-facing API: positional access is safe in code
 * the processor writes and type-checks against the method signature, and wrong
 * to ask a Dag author to track by hand. A task written against the interface
 * declares an [org.apache.airflow.sdk.TaskInput] instead.
 *
 * ```java
 * TaskArgs args = TaskArgs.of(context, client, 2);
 * long rows = args.require(0, Long.class);
 * List<String> regions = args.get(1, new TypeRef<List<String>>() {});
 * ```
 */
class TaskArgs private constructor(
  private val context: Context,
  private val client: Client,
  private val arguments: List<ArgBinding>,
  private val wired: List<Arg<*>>?,
  private val wiredValues: List<Any?>,
) {
  companion object {
    /**
     * Opens a positional view over the arguments bound for this run, for a
     * task method declaring [declared] data parameters.
     *
     * The counts must match. Positions carry the whole meaning of a flat
     * binding, so a call site that bound a different number of arguments than
     * the method takes has already shifted them: too few leaves a parameter
     * unbound, and too many means the extras — or the ones ahead of them —
     * are not the arguments the method believes it is reading.
     *
     * A parameter the call site omitted still arrives, carrying the stub
     * signature's default. A method that does not declare it is not reading
     * shifted arguments, so those are dropped before the counts are compared.
     *
     * @throws IllegalStateException if the call site bound a different number
     *    of arguments than the task declares.
     */
    @JvmStatic
    fun of(
      context: Context,
      client: Client,
      declared: Int,
    ): TaskArgs {
      ArgValues.wiredInputs(context)?.let { wired ->
        // Positional binding is strict in both directions: a parameter has no
        // name to fall back on, so a count that does not match cannot be
        // resolved and the run fails here rather than mid-task.
        check(wired.size == declared) {
          "Task '${context.ti.taskId}' declares $declared data parameter(s) " +
            "but the Dag wired ${wired.size} argument(s)"
        }
        // A sequence fetches nothing until the task reads it, so its input is not pulled here.
        val sequences =
          context.taskDef?.let { def -> def.inputNames.indices.filter { def.inputNames[it] in def.sequenceInputNames } }.orEmpty()
        val pulled = wired.mapIndexed { i, arg -> if (i in sequences) Arg.lit(null) else arg }
        return TaskArgs(context, client, emptyList(), wired, ArgValues.resolveWiredAll(pulled, client))
      }
      val bound = client.argBindings
      val arguments = if (bound.size == declared) bound else bound.filterNot { it.fromDefault }
      check(arguments.size == declared) {
        val defaults =
          if (arguments.size == bound.size) {
            ""
          } else {
            "; ${arguments.size} remain after dropping captured defaults"
          }
        "Task '${context.ti.taskId}' declares $declared data parameter(s) " +
          "but the stub call bound ${bound.size} argument(s)$defaults"
      }
      return TaskArgs(context, client, arguments, null, emptyList())
    }
  }

  /**
   * Resolves the argument bound at [position] into [type], passing null
   * through.
   *
   * @throws org.apache.airflow.sdk.ApiError if the underlying XCom read fails.
   */
  fun <T : Any> get(
    position: Int,
    type: Class<T>,
  ): T? = type.cast(valueAt(position, type))

  /**
   * Resolves the argument bound at [position] into the generic [type], passing
   * null through.
   *
   * @throws org.apache.airflow.sdk.ApiError if the underlying XCom read fails.
   */
  @Suppress("UNCHECKED_CAST")
  fun <T : Any> get(
    position: Int,
    type: TypeRef<T>,
  ): T? = valueAt(position, type.type) as T?

  /**
   * Resolves the argument bound at [position] into [type], which must not be
   * null.
   *
   * @throws MissingXComException if the binding resolves to nothing — a null
   *    literal, or an upstream that pushed no XCom.
   * @throws org.apache.airflow.sdk.ApiError if the underlying XCom read fails.
   */
  fun <T : Any> require(
    position: Int,
    type: Class<T>,
  ): T = get(position, type) ?: throw missingAt(position)

  /**
   * Resolves the argument bound at [position] into the generic [type], which
   * must not be null.
   *
   * @throws MissingXComException if the binding resolves to nothing — a null
   *    literal, or an upstream that pushed no XCom.
   * @throws org.apache.airflow.sdk.ApiError if the underlying XCom read fails.
   */
  fun <T : Any> require(
    position: Int,
    type: TypeRef<T>,
  ): T = get(position, type) ?: throw missingAt(position)

  private fun valueAt(
    position: Int,
    type: Type,
  ): Any? =
    if (type.rawClass() == XComSequence::class.java) {
      sequenceAt(position, type)
    } else if (wired != null) {
      ArgValues.decodeWired(wiredValues[position], type)
    } else {
      ArgValues.valueAt(client, arguments[position], type)
    }

  /** Every value of the upstream task that position [position] reads, fetched as it is read. */
  private fun sequenceAt(
    position: Int,
    type: Type,
  ): XComSequence<Any?> {
    val taskId =
      if (wired != null) {
        (wired[position] as? TaskRef<*>)?.def?.id ?: (wired[position] as? MappedTaskRef<*>)?.def?.id
      } else {
        when (val binding = arguments[position]) {
          is ArgBinding.XCom -> binding.taskId
          is ArgBinding.Sequence -> binding.taskId
          else -> {
            // A param or kwargs binding refuses itself here, as it does everywhere it is read.
            client.resolveBinding(binding)
            null
          }
        }
      }
    requireNotNull(taskId) {
      "Task '${context.ti.taskId}' reads parameter #$position as an XComSequence, which reads the results of a " +
        "task, but the Dag passes it a literal"
    }
    return ArgValues.sequenceOf(client, taskId, type)
  }

  // A bound argument is labelled with the stub signature's own parameter name,
  // which is what the Dag author has to change. A wired one has no such name,
  // so it is labelled by the position it feeds.
  private fun missingAt(at: Int): MissingXComException =
    if (wired != null) {
      ArgValues.missingWired(wired[at], "#$at")
    } else {
      ArgValues.missing(arguments[at], context.ti.taskId)
    }
}
