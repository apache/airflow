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

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.airflow.sdk.execution.comm.LoopContext
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.internal.ArgValues
import java.lang.reflect.ParameterizedType
import java.lang.reflect.Type
import java.lang.reflect.WildcardType

/**
 * The iteration of a task loop that a task runs in.
 *
 * A body task or a gate gets it from [Context.loop]. On the annotation surface,
 * a task method declares a `Loop<T>` parameter instead, where `T` is the type
 * the loop's terminal task returns, and [previous] is then decoded into `T`.
 *
 * @param T The type of the terminal task's result.
 * @property index Counts the iterations from 1.
 * @property maxIterations The bound the loop was declared with.
 * @property previous The previous iteration's terminal result, or `null` at
 *    iteration 1. An [XComSequence] when the terminal task is mapped.
 * @property result This iteration's terminal result, for a gate, which runs
 *    after the terminal task. `null` in a body task.
 */
class Loop<T> internal constructor(
  @JvmField val index: Int,
  @JvmField val maxIterations: Int,
  @JvmField val previous: T?,
  @JvmField val result: T?,
) {
  /**
   * [previous] decoded into [type], as a task argument is.
   *
   * @return The value, or `null` at iteration 1.
   * @throws IllegalStateException if the terminal task is mapped and [type]
   *    cannot hold the [XComSequence] of its results.
   */
  fun <R> getPrevious(type: Class<R>): R? = decode(previous, type)

  /**
   * [result] decoded into [type], as a task argument is.
   *
   * @return The value, or `null` in a body task.
   * @throws IllegalStateException if the terminal task is mapped and [type]
   *    cannot hold the [XComSequence] of its results.
   */
  fun <R> getResult(type: Class<R>): R? = decode(result, type)

  /** This loop with [previous] and [result] decoded into [type], for a declared `Loop<T>`. */
  internal fun <R> typed(type: Type): Loop<R> = Loop(index, maxIterations, decode(previous, type), decode(result, type))

  override fun toString(): String = "Loop(index=$index, maxIterations=$maxIterations)"

  private companion object {
    /**
     * A mapped terminal's result is a sequence, read as it is used, so a declared
     * `XComSequence<E>` decodes each element into `E` as it is read. Any other
     * type that cannot hold a sequence fails here, rather than as a
     * `ClassCastException` wherever the value is first used.
     */
    @Suppress("UNCHECKED_CAST")
    fun <R> decode(
      value: Any?,
      type: Type,
    ): R? =
      when {
        value is LazyXComSequence<*> && type is ParameterizedType && type.rawType == XComSequence::class.java ->
          value.withElementType<Any?>(type.actualTypeArguments.single()) as R
        value is XComSequence<*> -> {
          val declared = findRawClass(type)
          check(declared == null || declared.isAssignableFrom(XComSequence::class.java)) {
            "The loop's terminal task is mapped, so its result is an XComSequence of every mapped task's " +
              "value, which cannot be read as ${type.typeName}; declare XComSequence<E> instead"
          }
          value as R
        }
        else -> ArgValues.decode(value, type) as R?
      }

    private fun findRawClass(type: Type): Class<*>? =
      when (type) {
        is Class<*> -> type
        is ParameterizedType -> type.rawType as? Class<*>
        is WildcardType -> type.upperBounds.firstOrNull()?.let(::findRawClass)
        else -> null
      }
  }
}

/**
 * What a loop's gate decides after an iteration: whether the loop stops, and why.
 *
 * The reason goes to the task log and to Airflow, which keeps it with the gate's
 * task instance. The supervisor masks the secrets the task registered in it, and
 * cuts it to 512 bytes.
 *
 * @property stop Whether the loop stops after this iteration.
 * @property reason Why, or `null` for no reason.
 */
data class LoopDecision
  @JvmOverloads
  constructor(
    @get:JvmName("stop") val stop: Boolean,
    @get:JvmName("reason") val reason: String? = null,
  )

/**
 * A loop's gate on the interface surface, declared with [LoopRef.until]. It runs
 * after each iteration and decides whether another follows.
 *
 * An exception that [check] throws fails the gate like any other task, so it
 * retries as the task's retries allow. A decision to continue at the loop's last
 * iteration fails the gate without a retry, as does a reason that holds a NUL
 * character or a lone surrogate.
 */
interface UntilTask : Task {
  /**
   * Decides whether the loop stops. This iteration's terminal result is
   * `context.loop().getResult(...)`.
   */
  @Throws(Exception::class)
  fun check(
    context: Context,
    client: Client,
  ): LoopDecision

  /** Never called: the SDK runs a gate through [check], as it runs a condition through `decide`. */
  override fun execute(
    context: Context,
    client: Client,
  ): Unit = throw IllegalStateException("The SDK runs the gate of a task loop through check(), not execute()")
}

/** The gate of a loop with no [LoopRef.until]: it counts, and runs no author code. */
internal class FixedCountGate : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision = throw IllegalStateException("The SDK decides a fixed-count gate itself")
}

/**
 * Reads the loop iteration that [request] runs in, for [Context.loop], or returns
 * `null` for a task outside a loop. [gate] says the task is the loop's gate,
 * which also reads this iteration's terminal result.
 */
internal fun readLoop(
  request: StartupDetails,
  client: Client,
  gate: Boolean,
): Lazy<Loop<Any?>>? {
  val loop = readLoopContext(request) ?: return null
  val ti = request.ti

  fun read(previousIteration: Boolean): Any? =
    when {
      loop.terminalIsMapped == true ->
        LazyXComSequence<Any?>(
          client.impl,
          ti.dagId,
          ti.runId,
          loop.terminalTaskId,
          Client.XCOM_RETURN_KEY,
          previousIteration,
          Any::class.java,
        )
      previousIteration -> client.impl.getPreviousIterationXCom(ti.dagId, ti.runId, loop.terminalTaskId, Client.XCOM_RETURN_KEY)
      else -> client.getXCom(taskId = loop.terminalTaskId)
    }

  return lazy {
    // Iterations count from 1, so the first has no previous result.
    val previous = if (loop.index > 1) read(previousIteration = true) else null
    Loop(loop.index, loop.maxIterations, previous, if (gate) read(previousIteration = false) else null)
  }
}

// The frame decoder leaves ti_context.loop as a map. A newer Airflow may send fields this SDK does not know.
private val LOOP_CONTEXT_MAPPER = ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)

/** The loop iteration that [request] runs in, from `ti_context.loop`, or `null` for a task outside a loop. */
internal fun readLoopContext(request: StartupDetails): LoopContext? =
  when (val raw = request.tiContext?.loop) {
    null -> null
    is LoopContext -> raw
    else -> LOOP_CONTEXT_MAPPER.convertValue(raw, LoopContext::class.java)
  }
