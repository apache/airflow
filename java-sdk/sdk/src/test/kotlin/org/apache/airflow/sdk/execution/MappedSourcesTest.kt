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

package org.apache.airflow.sdk.execution

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.Deps
import org.apache.airflow.sdk.MapInput
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskRef
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private class SourcesNoop : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

/** The sources an author builds from `expand`, and what the Dag writes for each. */
internal class MappedSourcesTest {
  private val deps = object : Deps {}
  private val strip = "java.lang.String::strip"

  private fun bare(id: String) = mapOf("task_id" to id, "key" to "return_value")

  /** The expand input of mapped task `m`, built by [source] from the producers `a`, `b` and `c`, a list of strings each. */
  @Suppress("UNCHECKED_CAST")
  private fun written(source: (TaskRef<List<String>>, TaskRef<List<String>>, TaskRef<List<String>>) -> MapInput<*>): Any? {
    val dag = DagDef("d")
    Refs.record(dag, listOf("a", "b", "c", "m"), emptyList()) {
      val a = Refs.node<List<String>>("", TaskDef("a", SourcesNoop::class.java))
      val b = Refs.node<List<String>>("", TaskDef("b", SourcesNoop::class.java))
      val c = Refs.node<List<String>>("", TaskDef("c", SourcesNoop::class.java))
      Refs.callMapped<Any>("", TaskDef("m", SourcesNoop::class.java), listOf("x"), source(a, b, c))
    }
    val tasks = serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>
    val m = tasks.map { it["__var"] as Map<String, Any?> }.first { it["task_id"] == "m" }
    return (((m["op_kwargs_expand_input"] as Map<*, *>)["value"] as Map<*, *>)["__var"] as Map<*, *>)["x"]
  }

  private fun ref(body: Map<String, Any?>) = mapOf("__type" to "xcomref", "__var" to body)

  @Test
  @DisplayName("Should write map, a chained map as one wrapper, and a map of a zip or a concat")
  fun shouldWriteMaps() {
    assertEquals(
      ref(mapOf("type" to "map", "arg" to bare("a"), "callables" to listOf(strip))),
      written { a, _, _ -> deps.expand(a).map(MapFns.methodReference()) },
    )
    val chained =
      written { a, _, _ ->
        deps
          .expand(a)
          .map(MapFns.length())
          .map(MapFns.twice())
          .map(MapFns.describe())
      }
    val callables = ((chained as Map<*, *>)["__var"] as Map<*, *>)["callables"] as List<*>
    assertEquals(3, callables.size)
    assertEquals(bare("a"), ((chained["__var"]) as Map<*, *>)["arg"])
    assertEquals(
      ref(
        mapOf(
          "type" to "map",
          "arg" to mapOf("type" to "zip", "args" to listOf(bare("a"), bare("b"))),
          "callables" to
            listOf(
              org.apache.airflow.sdk
                .callableName(MapFns.joined()),
            ),
        ),
      ),
      written { a, b, _ -> deps.expand(a).zip(deps.expand(b)).map(MapFns.joined()) },
    )
    assertEquals(
      ref(mapOf("type" to "map", "arg" to mapOf("type" to "concat", "args" to listOf(bare("a"), bare("b"))), "callables" to listOf(strip))),
      written { a, b, _ -> deps.expand(a).concat(deps.expand(b)).map(MapFns.methodReference()) },
    )
  }

  @Test
  @DisplayName("Should write zip of one, two and three sources, and a zip of a concatenation")
  fun shouldWriteZips() {
    assertEquals(ref(mapOf("type" to "zip", "args" to listOf(bare("a")))), written { a, _, _ -> deps.expand(a).zip() })
    assertEquals(
      ref(mapOf("type" to "zip", "args" to listOf(bare("a"), bare("b")))),
      written { a, b, _ -> deps.expand(a).zip(deps.expand(b)) },
    )
    assertEquals(
      ref(mapOf("type" to "zip", "args" to listOf(bare("a"), bare("b"), bare("c")))),
      written { a, b, c -> deps.expand(a).zip(deps.expand(b), deps.expand(c)) },
    )
    assertEquals(
      ref(mapOf("type" to "zip", "args" to listOf(bare("c"), mapOf("type" to "concat", "args" to listOf(bare("a"), bare("b")))))),
      written { a, b, c -> deps.expand(c).zip(deps.expand(a).concat(deps.expand(b))) },
    )
  }

  @Test
  @DisplayName("Should write concat, and a chain of concats as one concatenation of all the sources")
  fun shouldWriteConcats() {
    assertEquals(
      ref(mapOf("type" to "concat", "args" to listOf(bare("a"), bare("b")))),
      written { a, b, _ -> deps.expand(a).concat(deps.expand(b)) },
    )
    assertEquals(
      ref(mapOf("type" to "concat", "args" to listOf(bare("a"), bare("b"), bare("c")))),
      written { a, b, c -> deps.expand(a).concat(deps.expand(b)).concat(deps.expand(c)) },
    )
  }

  @Test
  @DisplayName("Should write the fill value bare when it was set and not otherwise, null and falsy values included")
  fun shouldWriteFillValue() {
    fun zipOf(fill: (org.apache.airflow.sdk.ZipSource) -> org.apache.airflow.sdk.ZipSource) =
      (written { a, b, _ -> fill(deps.expand(a).zip(deps.expand(b))) } as Map<*, *>)["__var"] as Map<*, *>

    assertFalse("fillvalue" in zipOf { it })
    for (fill in listOf(null, 0L, "", false, emptyList<Any?>(), listOf(1L, "a"), listOf(listOf(2L)))) {
      val zip = zipOf { it.fillValue(fill) }
      assertTrue("fillvalue" in zip, "$fill")
      assertEquals(fill, zip["fillvalue"], "$fill")
    }
  }

  @Test
  @DisplayName("Should refuse a fill value set twice, and one that holds a map at any depth, empty included")
  fun shouldRefuseBadFillValues() {
    assertEquals(
      "fillValue was called twice on one zip() of task 'm'; call it once",
      assertThrows(IllegalArgumentException::class.java) {
        written { a, b, _ ->
          deps
            .expand(a)
            .zip(deps.expand(b))
            .fillValue(1L)
            .fillValue(2L)
        }
      }.message,
    )
    for (fill in listOf(mapOf("a" to 1L), emptyMap<String, Any?>(), listOf(mapOf("a" to 1L)), listOf(listOf(mapOf<String, Any?>())))) {
      assertEquals(
        "The fillValue of a zip() of task 'm' holds a map, which the Dag processor cannot read from a zip(); " +
          "pad with a value that is not and holds no map",
        assertThrows(IllegalArgumentException::class.java) {
          written {
            a,
            b,
            _,
            ->
            deps.expand(a).zip(deps.expand(b)).fillValue(fill)
          }
        }.message,
        "$fill",
      )
    }
  }

  @Test
  @DisplayName("Should refuse the fill value of a zip nested in a map or a concat too")
  fun shouldRefuseNestedFillValue() {
    assertThrows(IllegalArgumentException::class.java) {
      written { a, b, _ ->
        deps
          .expand(a)
          .zip(deps.expand(b))
          .fillValue(mapOf("a" to 1L))
          .map(MapFn<List<Any?>, String> { "" })
      }
    }
  }

  @Test
  @DisplayName("Should write the fill value as a sorted list when it is a Set, whatever order the set iterates in")
  fun shouldSortFillValueSet() {
    val orders = listOf(listOf("pear", "apple", "fig"), listOf("fig", "pear", "apple"), listOf("apple", "fig", "pear"))
    val fills =
      orders
        .map { order ->
          val zip = written { a, b, _ -> deps.expand(a).zip(deps.expand(b)).fillValue(LinkedHashSet(order)) } as Map<*, *>
          (zip["__var"] as Map<*, *>)["fillvalue"]
        }.toSet()

    assertEquals(setOf<Any?>(listOf("apple", "fig", "pear")), fills)
  }

  @Test
  @DisplayName("Should refuse a map inside a fill value given as an array, and keep the fill value as given")
  fun shouldRefuseMapInFillValueArray() {
    assertThrows(IllegalArgumentException::class.java) {
      written { a, b, _ -> deps.expand(a).zip(deps.expand(b)).fillValue(arrayOf<Any?>(1L, arrayOf<Any?>(mapOf("a" to 1L)))) }
    }
    val mutable = mutableListOf<Any?>(1L)
    val zip = deps.expand(TaskRef<List<String>>(TaskDef("a", SourcesNoop::class.java))).zip().fillValue(mutable)
    mutable += 2L

    assertEquals(listOf(1L), ((zip.node as org.apache.airflow.sdk.SourceNode.Zipped).fill))
  }

  @Test
  @DisplayName("Should write the entries of a task's map, mapped, and draw an edge from every task a source reads")
  fun shouldWriteEntriesAndEdges() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("owners", "files", "m"), emptyList()) {
      val owners = Refs.node<Map<String, Int>>("", TaskDef("owners", SourcesNoop::class.java))
      val files = Refs.node<List<String>>("", TaskDef("files", SourcesNoop::class.java))
      Refs.callMapped<Any>(
        "",
        TaskDef("m", SourcesNoop::class.java),
        listOf("e", "f"),
        deps.expandEntries(owners).map(MapFn<Map.Entry<String, Int>, String> { it.key }),
        deps.expand(files).zip(),
      )
    }

    @Suppress("UNCHECKED_CAST")
    val tasks = (serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>).map { it["__var"] as Map<String, Any?> }
    assertEquals(listOf("m"), tasks.first { it["task_id"] == "owners" }["downstream_task_ids"])
    assertEquals(listOf("m"), tasks.first { it["task_id"] == "files" }["downstream_task_ids"])
  }
}

private typealias MapFn<T, U> = org.apache.airflow.sdk.MapFn<T, U>
