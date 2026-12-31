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

import java.lang.invoke.SerializedLambda

/**
 * What an expand argument of a mapped task reads, as the tree Airflow stores it as. Public types built on top
 * of it make a source; this is what the Dag records and writes.
 */
internal sealed class SourceNode {
  /** The tasks this reads, each an upstream of the mapped task. */
  abstract val tasks: List<TaskDef>

  /** A task's return value: the list an unmapped task returned, or every instance of a mapped one. */
  class Of(
    val def: TaskDef,
  ) : SourceNode() {
    override val tasks get() = listOf(def)
  }

  /** An inline list, or a dict whose items are expanded. It reads no task, and is never nested in another source. */
  class Items(
    val value: Any?,
  ) : SourceNode() {
    override val tasks get() = emptyList<TaskDef>()
  }

  /** [source] with [functions] applied to each element, in order. A `map` of a `map` is one source with both. */
  class Mapped(
    val source: SourceNode,
    val functions: List<MapFn<*, *>>,
  ) : SourceNode() {
    override val tasks get() = source.tasks
  }

  /** The elements of [parts] taken together by index. [fill] pads a shorter part when [hasFill], `null` included. */
  class Zipped(
    val parts: List<SourceNode>,
    val hasFill: Boolean = false,
    val fill: Any? = null,
    /** How many times `fillValue` was called, which the Dag read refuses to be more than once. */
    val fills: Int = 0,
  ) : SourceNode() {
    override val tasks get() = parts.flatMap { it.tasks }
  }

  /** The elements of [parts], one after the other. */
  class Concatenated(
    val parts: List<SourceNode>,
  ) : SourceNode() {
    override val tasks get() = parts.flatMap { it.tasks }
  }
}

/** What a mapped task is given for one of its parameters. */
internal sealed class MappedInput {
  /** The same for every instance: an inline constant. */
  class Value(
    val value: Any?,
  ) : MappedInput()

  /** The same for every instance: the output of [def], or every instance of it when [def] is mapped. */
  class Task(
    val def: TaskDef,
  ) : MappedInput()

  /** One element of [source] for each instance. */
  class Expand(
    val source: SourceNode,
  ) : MappedInput()
}

/** The parameters of a mapped task, in the order the task method declares them. */
internal class MappedSpec(
  val inputs: List<MappedInput>,
) {
  /** The tasks the parameters read, each an upstream of the mapped task. */
  fun upstreams(): List<TaskDef> =
    inputs.flatMap {
      when (it) {
        is MappedInput.Value -> emptyList()
        is MappedInput.Task -> listOf(it.def)
        is MappedInput.Expand -> it.source.tasks
      }
    }
}

/**
 * The name Airflow shows for a `map` callable: the method a lambda or method reference runs, such as
 * `java.lang.String::strip`, read from its [SerializedLambda]. A callable that does not expose one, such as an
 * instance of a named class, or a lambda in a module not opened to the SDK, is named by its class.
 *
 * The name is for display only: the runtime finds the callable in its own Dag, never through this string.
 */
internal fun callableName(function: MapFn<*, *>): String =
  try {
    val writeReplace = function.javaClass.getDeclaredMethod("writeReplace").apply { isAccessible = true }
    val lambda = writeReplace.invoke(function) as SerializedLambda
    "${lambda.implClass.replace('/', '.')}::${lambda.implMethodName}"
  } catch (e: ReflectiveOperationException) {
    function.javaClass.name
  } catch (e: RuntimeException) {
    function.javaClass.name
  }

/**
 * A copy of a literal an author gave, taken when it is given, so that an author who changes the list or the map later
 * does not change the Dag. Collections and maps are copied however deep; anything else is kept as it is, since a
 * value that is not JSON is refused when the Dag is written. A copy keeps the class it was given where it can be built
 * again, so an unmapped task receives the type it was given: an array keeps its component type, and a collection or
 * map keeps its class when that is a JDK class of `java.util` or `java.util.concurrent` with a public no-argument
 * constructor and no comparator. Any other, an author's subclass included, becomes an `ArrayList`, a `LinkedHashSet`
 * or a `LinkedHashMap`.
 *
 * @param label What the value is, for the message of a refusal, as the one of [org.apache.airflow.sdk.internal.copyJson].
 * @throws IllegalArgumentException if a collection or a map holds itself, which has no copy.
 */
internal fun snapshot(
  value: Any?,
  label: String = "The value",
): Any? = snapshot(label, value, java.util.IdentityHashMap())

private fun snapshot(
  label: String,
  value: Any?,
  open: java.util.IdentityHashMap<Any, Boolean>,
): Any? {
  fun <T : Any, C> inside(
    collection: T,
    copy: () -> C,
  ): C {
    require(open.put(collection, true) == null) { "$label refers back to itself, so it cannot be sent" }
    return copy().also { open.remove(collection) }
  }
  return when (value) {
    is Map<*, *> ->
      inside(value) {
        value.entries.associateTo(sameClass<MutableMap<Any?, Any?>>(value) ?: LinkedHashMap()) { it.key to snapshot(label, it.value, open) }
      }
    is Set<*> -> inside(value) { value.mapTo(sameClass<MutableCollection<Any?>>(value) ?: LinkedHashSet()) { snapshot(label, it, open) } }
    is Collection<*> ->
      inside(
        value,
      ) { value.mapTo(sameClass<MutableCollection<Any?>>(value) ?: ArrayList()) { snapshot(label, it, open) } }
    is Array<*> -> inside(value) { sameArray(value.map { snapshot(label, it, open) }, value.javaClass.componentType) }
    is IntArray -> value.clone()
    is LongArray -> value.clone()
    is ShortArray -> value.clone()
    is ByteArray -> value.clone()
    is BooleanArray -> value.clone()
    is DoubleArray -> value.clone()
    is FloatArray -> value.clone()
    else -> value
  }
}

/**
 * A new, empty instance of [value]'s class, or null when that is not a JDK collection or map class, has no public
 * no-argument constructor, as an immutable `List.of` does not, orders by a comparator, which a new instance would not
 * have, or does not start empty.
 */
@Suppress("UNCHECKED_CAST")
private fun <C : Any> sameClass(value: Any): C? {
  val comparator =
    when (value) {
      is java.util.SortedSet<*> -> value.comparator()
      is java.util.SortedMap<*, *> -> value.comparator()
      is java.util.PriorityQueue<*> -> value.comparator()
      is java.util.concurrent.PriorityBlockingQueue<*> -> value.comparator()
      else -> null
    }
  // Only a JDK class is known to start empty: an author's subclass can add elements in its constructor.
  val jdk = value.javaClass.packageName.let { it == "java.util" || it == "java.util.concurrent" }
  if (comparator != null || !jdk) return null
  val made =
    try {
      value.javaClass.getConstructor().newInstance()
    } catch (e: ReflectiveOperationException) {
      return null
    } catch (e: RuntimeException) {
      return null
    }
  val empty = (made as? Collection<*>)?.isEmpty() ?: (made as? Map<*, *>)?.isEmpty() ?: false
  return if (empty) made as C else null
}

/** [elements] as an array of [component], or as a list when one of them does not fit it. */
private fun sameArray(
  elements: List<Any?>,
  component: Class<*>,
): Any =
  try {
    java.lang.reflect.Array.newInstance(component, elements.size).also { array ->
      elements.forEachIndexed { index, element ->
        java.lang.reflect.Array
          .set(array, index, element)
      }
    }
  } catch (e: IllegalArgumentException) {
    ArrayList(elements)
  }
