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

import org.apache.airflow.sdk.internal.MappedArgs

/**
 * What a mapped task can be given for a parameter: everything an unmapped task takes, which is an [Arg], and a
 * [Source], which the task runs once for each element of.
 *
 * @param T The type of the value the parameter receives.
 */
sealed class MapInput<T>

/**
 * What a mapped task runs once for each element of, made by [Deps.expand] or [Deps.expandEntries]. Giving one to
 * an unmapped task, or using one as a value, does not compile: only a parameter of a mapped task takes a source.
 *
 * @param E The type each instance receives.
 */
sealed class Source<E>(
  internal val node: SourceNode,
) : MapInput<E>()

/** A source of a list: the elements of a task's list result, or the results of every instance of a mapped task. */
sealed class ListSource<E>(
  node: SourceNode,
) : Source<E>(node)

/**
 * The elements of a task's list result, as [Deps.expand] makes it. It is a [ListSource], so it can be zipped or
 * concatenated, and it can be mapped.
 */
class ExpandSource<E> internal constructor(
  node: SourceNode,
) : ListSource<E>(node) {
  /** Applies [function] to each element in the runtime, as Python's `XComArg.map()` does. */
  fun <U> map(function: MapFn<in E, out U>): MapSource<U> = MapSource(mapped(node, function))

  /**
   * Takes this source and [others] together by index, as `XComArg.zip()` does: an instance receives a list of one
   * element from each, and the zip is as short as its shortest source unless [ZipSource.fillValue] pads it.
   */
  fun zip(vararg others: ListSource<*>): ZipSource = ZipSource(SourceNode.Zipped(listOf(node) + others.map { it.node }))

  /** Takes the elements of this source, then those of [other], as `XComArg.concat()` does. */
  fun concat(other: ListSource<out E>): ConcatSource<E> = ConcatSource(SourceNode.Concatenated(listOf(node, other.node)))
}

/** The elements of an inline list, or the items of an inline map, as [Deps.expand] and [Deps.expandEntries] make it. */
class LiteralSource<E> internal constructor(
  node: SourceNode,
) : Source<E>(node)

/** The items of a task's map result, each a `Map.Entry`, as [Deps.expandEntries] makes it. */
class EntrySource<K, V> internal constructor(
  node: SourceNode,
) : Source<@JvmSuppressWildcards Map.Entry<K, V>>(node) {
  /** Applies [function] to each item in the runtime, as `map()` over a Python dict does. */
  fun <U> map(function: MapFn<in @JvmSuppressWildcards Map.Entry<K, V>, out U>): MapSource<U> = MapSource(mapped(node, function))
}

/** The elements of a source with a function applied to each, as [ExpandSource.map] makes it. It can be mapped again. */
class MapSource<E> internal constructor(
  node: SourceNode,
) : Source<E>(node) {
  /** Applies [function] to what the function before it returned. */
  fun <U> map(function: MapFn<in E, out U>): MapSource<U> = MapSource(mapped(node, function))
}

/**
 * The sources of [ExpandSource.zip] taken together by index: an instance receives a list with one element from each,
 * and a task that takes one declares a `List<Object>` parameter.
 */
class ZipSource internal constructor(
  node: SourceNode,
) : Source<@JvmSuppressWildcards List<Any?>>(node) {
  /** Applies [function] to the list each instance receives. */
  fun <U> map(function: MapFn<in @JvmSuppressWildcards List<Any?>, out U>): MapSource<U> = MapSource(mapped(node, function))

  /**
   * Pads a source that is shorter than the others with [value], `null` included, so the zip is as long as the longest.
   * Without it the zip is as short as the shortest. The value travels to Airflow as JSON, and a map in it is refused.
   */
  fun fillValue(value: Any?): ZipSource {
    val zipped = node as SourceNode.Zipped
    return ZipSource(
      SourceNode.Zipped(
        zipped.parts,
        hasFill = true,
        fill = snapshot(value, "The value of fillValue(...)"),
        fills = zipped.fills + 1,
      ),
    )
  }
}

/** The sources of [ExpandSource.concat] one after the other. It can be concatenated again, and mapped. */
class ConcatSource<E> internal constructor(
  node: SourceNode,
) : ListSource<E>(node) {
  /** Applies [function] to each element in the runtime. */
  fun <U> map(function: MapFn<in E, out U>): MapSource<U> = MapSource(mapped(node, function))

  /** Adds the elements of [other] after those this source has; `a.concat(b).concat(c)` is one concatenation of three. */
  fun concat(other: ListSource<out E>): ConcatSource<E> =
    ConcatSource(SourceNode.Concatenated((node as SourceNode.Concatenated).parts + other.node))
}

private fun mapped(
  node: SourceNode,
  function: MapFn<*, *>,
): SourceNode {
  // Only the first function's element is decoded; each later one takes what the one before it returned.
  if (node !is SourceNode.Mapped) MappedArgs.checkFirstCallable(function)
  return if (node is SourceNode.Mapped) {
    // A map of a map is one source with both callables, as Python's is.
    SourceNode.Mapped(node.source, node.functions + function)
  } else {
    SourceNode.Mapped(node, listOf(function))
  }
}
