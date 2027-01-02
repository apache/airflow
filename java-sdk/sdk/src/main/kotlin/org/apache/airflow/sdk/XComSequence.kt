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

import com.fasterxml.jackson.annotation.JsonValue
import org.apache.airflow.sdk.internal.ArgValues
import java.lang.reflect.Type
import org.apache.airflow.sdk.execution.Client as Transport

/**
 * Every value a task stored under one key, fetched as it is read: each iteration
 * of a loop body task, read from outside the loop, in iteration order. Nothing is
 * fetched until a method is called, as Python's `LazyXComSequence` does, so a task
 * that needs only the last value reads one. [toList] reads every value in one call.
 *
 * An iteration that stored nothing adds no value, so offset `i` need not be
 * iteration `i + 1`.
 *
 * A sequence that a task pushes as an XCom, on its own or inside another value,
 * is stored as the list of its values, read with one call, as Python stores a
 * `LazyXComSequence`.
 *
 * @param E The type each value is decoded into.
 */
interface XComSequence<E> {
  /** How many values there are. */
  fun length(): Int

  /**
   * The value at [offset], counting from 0; a negative offset counts back from
   * the end.
   *
   * @throws IndexOutOfBoundsException if there is no value at [offset].
   */
  fun get(offset: Int): E?

  /** Every value, in order, fetched in one call rather than one call per value. */
  fun toList(): List<E?>
}

/**
 * Reads the values of task [taskId] under [key] with one supervisor call per read.
 * The server decides which rows the sequence holds and in what order, so a
 * sequence never resolves an iteration itself.
 */
internal class LazyXComSequence<E>(
  private val transport: Transport,
  private val dagId: String,
  private val runId: String,
  private val taskId: String,
  private val key: String,
  private val previousIteration: Boolean,
  private val elementType: Type,
  private val decode: (Any?) -> Any? = { ArgValues.decode(it, elementType) },
) : XComSequence<E> {
  // Every producer that the reading task reads has finished, so the count cannot
  // change while it runs. A failed count is not kept.
  @Volatile private var length: Int? = null

  override fun length(): Int = length ?: transport.getXComCount(dagId, runId, taskId, key, previousIteration).also { length = it }

  override fun get(offset: Int): E? {
    val item =
      transport.getXComSequenceItem(dagId, runId, taskId, key, offset, previousIteration)
        ?: throw IndexOutOfBoundsException("Task '$taskId' has no '$key' value at offset $offset")
    @Suppress("UNCHECKED_CAST")
    return decode(item.root) as E?
  }

  override fun toList(): List<E?> {
    val values = values()
    length = values.size
    @Suppress("UNCHECKED_CAST")
    return values.map { decode(it) as E? }
  }

  /** The same values as this sequence, each decoded into [type] as a task argument is decoded. */
  fun <F> withElementType(type: Type): LazyXComSequence<F> = LazyXComSequence(transport, dagId, runId, taskId, key, previousIteration, type)

  /** What a pushed sequence is stored as. */
  @JsonValue
  fun values(): List<Any?> = transport.getXComSequenceSlice(dagId, runId, taskId, key, previousIteration)
}
