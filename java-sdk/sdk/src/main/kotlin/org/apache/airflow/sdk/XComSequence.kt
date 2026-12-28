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
 * Every value a task stored under one key, fetched as it is read: the result of each
 * instance of a mapped task, or each iteration of a loop body task read from outside
 * the loop, in order. Nothing is fetched until a method is called, as Python's
 * `LazyXComSequence` does, so a task that needs only the last value reads one.
 * [toList] reads every value in one call, and a for-each reads them in pages.
 *
 * An instance or iteration that stored nothing adds no value, so offset `i` need not
 * be instance `i`; a `null` it stored is a value. A for-each into a primitive, such
 * as `for (long size : sizes)`, throws on a `null` value, so read a sequence that can
 * hold one as `Long`.
 *
 * A sequence that a task pushes as an XCom, on its own or inside another value,
 * is stored as the list of its values, read with one call, as Python stores a
 * `LazyXComSequence`.
 *
 * It reads through the call of the task that received it, so it is valid only there.
 *
 * @param E The type each value is decoded into.
 */
interface XComSequence<E> : Iterable<E?> {
  /** How many values there are. */
  fun length(): Int

  /**
   * The value at [offset], counting from 0.
   *
   * @throws IndexOutOfBoundsException if there is no value at [offset], or it is negative.
   */
  fun get(offset: Int): E?

  /**
   * The values from [start] up to [stop], which is exclusive as in [List.subList]. A bound
   * past the end is clamped, as a Python slice and the server do, so a slice can be
   * shorter than asked.
   *
   * @throws IndexOutOfBoundsException if a bound is negative.
   */
  fun slice(
    start: Int,
    stop: Int,
  ): List<E?>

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
) : XComSequence<E> {
  // Every producer that the reading task reads has finished, so the count cannot
  // change while it runs. A failed count is not kept.
  @Volatile private var length: Int? = null

  override fun length(): Int = length ?: transport.getXComCount(dagId, runId, taskId, key, previousIteration).also { length = it }

  override fun get(offset: Int): E? {
    if (offset < 0) throw IndexOutOfBoundsException("Offset $offset is negative; an XComSequence counts from 0")
    val item =
      transport.getXComSequenceItem(dagId, runId, taskId, key, offset, previousIteration)
        ?: throw IndexOutOfBoundsException("Task '$taskId' has no '$key' value at offset $offset")
    @Suppress("UNCHECKED_CAST")
    return ArgValues.decode(item.root, elementType) as E?
  }

  override fun slice(
    start: Int,
    stop: Int,
  ): List<E?> {
    if (start < 0 || stop < 0) {
      throw IndexOutOfBoundsException("Slice bounds [$start, $stop) are negative; an XComSequence counts from 0")
    }
    return transport.getXComSequenceSlice(dagId, runId, taskId, key, previousIteration, start, stop).map(::decoded)
  }

  /** Reads one page after another, stopping at the first that is short. Nothing is read before the first `hasNext`. */
  override fun iterator(): Iterator<E?> =
    object : Iterator<E?> {
      private var page: List<E?> = emptyList()
      private var next = 0
      private var from = 0
      private var done = false

      override fun hasNext(): Boolean {
        if (next < page.size) return true
        if (done) return false
        page = slice(from, from + PAGE_SIZE)
        next = 0
        from += PAGE_SIZE
        done = page.size < PAGE_SIZE
        return next < page.size
      }

      override fun next(): E? {
        if (!hasNext()) throw NoSuchElementException()
        return page[next++]
      }
    }

  override fun toList(): List<E?> {
    val values = values()
    length = values.size
    return values.map(::decoded)
  }

  @Suppress("UNCHECKED_CAST")
  private fun decoded(value: Any?): E? = ArgValues.decode(value, elementType) as E?

  /** The same values, each decoded into [type] as it is read. */
  fun <F> withElementType(type: Type): LazyXComSequence<F> = LazyXComSequence(transport, dagId, runId, taskId, key, previousIteration, type)

  private companion object {
    /** How many values an iterator reads per request. */
    const val PAGE_SIZE = 100
  }

  /** What a pushed sequence is stored as. */
  @JsonValue
  fun values(): List<Any?> = transport.getXComSequenceSlice(dagId, runId, taskId, key, previousIteration)
}
