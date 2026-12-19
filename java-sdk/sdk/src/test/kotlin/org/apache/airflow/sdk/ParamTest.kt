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

import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.util.Collections
import java.util.TreeMap
import java.util.Map as JavaMap

internal class ParamTest {
  private class NoOp : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  @Suppress("UNCHECKED_CAST")
  private fun paramsOf(serialized: Map<String, Any?>): List<List<Any?>> = serialized["params"] as List<List<Any?>>

  @Suppress("UNCHECKED_CAST")
  private fun taskData(
    serialized: Map<String, Any?>,
    index: Int,
  ): Map<String, Any?> = ((serialized["tasks"] as List<Map<String, Any?>>)[index])["__var"] as Map<String, Any?>

  @Test
  @DisplayName("Should write the Dag's params as Python's list of [name, param] pairs, in the order declared")
  fun shouldSerializeDagParamsInPythonFormat() {
    val dag =
      DagDef("d")
        .param("region", Param.of("us").schema(mapOf("enum" to listOf("us", "eu"))))
        .param("days", Param.of(7).description("Days to report").schema(mapOf("type" to "integer", "minimum" to 1)))
        .param("plain", Param.of(true))

    val params = paramsOf(serializeDag(dag, "", "."))

    assertEquals(listOf("region", "days", "plain"), params.map { it[0] })
    assertEquals(
      mapOf(
        "__class" to "airflow.sdk.definitions.param.Param",
        "default" to "us",
        "description" to null,
        "schema" to mapOf("__type" to "dict", "__var" to mapOf("enum" to listOf("us", "eu"))),
        "source" to null,
      ),
      params[0][1],
    )
    assertEquals(
      mapOf(
        "__class" to "airflow.sdk.definitions.param.Param",
        "default" to 7,
        "description" to "Days to report",
        "schema" to mapOf("__type" to "dict", "__var" to mapOf("type" to "integer", "minimum" to 1)),
        "source" to null,
      ),
      params[1][1],
    )
    // Python writes the schema of a Param with none as an empty dict.
    assertEquals(mapOf("__type" to "dict", "__var" to emptyMap<String, Any?>()), (params[2][1] as Map<*, *>)["schema"])
  }

  @Test
  @DisplayName("Should write a required param's default as arg_not_set, and a null default as null")
  fun shouldEncodeRequiredParamAsArgNotSet() {
    val dag = DagDef("d").param("owner", Param.required()).param("note", Param.of(null))

    val params = paramsOf(serializeDag(dag, "", "."))

    assertEquals(
      mapOf("__type" to "arg_not_set", "__var" to null),
      (params[0][1] as Map<*, *>)["default"],
    )
    val note = params[1][1] as Map<*, *>
    assertTrue(note.containsKey("default"))
    assertNull(note["default"])
  }

  @Test
  @DisplayName("Should type-encode a map default as Python does")
  fun shouldEncodeMapDefault() {
    val dag = DagDef("d").param("opts", Param.of(mapOf("a" to listOf(1, 2))))

    val default = (paramsOf(serializeDag(dag, "", "."))[0][1] as Map<*, *>)["default"]

    assertEquals(mapOf("__type" to "dict", "__var" to mapOf("a" to listOf(1, 2))), default)
  }

  @Test
  @DisplayName("Should write no params for a Dag that declares none")
  fun shouldWriteEmptyParamsWhenNoneDeclared() {
    assertEquals(emptyList<Any?>(), paramsOf(serializeDag(DagDef("d"), "", ".")))
  }

  @Test
  @DisplayName("Should write a task's own params on the task, and leave the key out when it has none")
  fun shouldSerializeTaskParams() {
    val dag = DagDef("d").param("days", Param.of(7))
    dag.task<Any?>("report", NoOp::class.java).param("dry_run", Param.of(false).description("Skip writes"))
    dag.task<Any?>("other", NoOp::class.java)

    val serialized = serializeDag(dag, "", ".")

    val report = taskData(serialized, 0)["params"] as List<*>
    assertEquals(listOf("days", "dry_run"), report.map { (it as List<*>)[0] })
    assertEquals(
      mapOf(
        "__class" to "airflow.sdk.definitions.param.Param",
        "default" to false,
        "description" to "Skip writes",
        "schema" to mapOf("__type" to "dict", "__var" to emptyMap<String, Any?>()),
        "source" to "task",
      ),
      (report[1] as List<*>)[1],
    )
    assertEquals(listOf("days"), paramsOf(serialized).map { it[0] })
    // A task without params of its own still has the Dag's.
    assertEquals(listOf("days"), (taskData(serialized, 1)["params"] as List<List<Any?>>).map { it[0] })
  }

  @Test
  @DisplayName("Should write the params of a task that starts a Dag run")
  fun shouldSerializeTriggerTaskParams() {
    val dag = DagDef("d")
    dag.task("trigger", TriggerDagRun("other")).param("flag", Param.of(1))

    assertEquals(1, (taskData(serializeDag(dag, "", "."), 0)["params"] as List<*>).size)
  }

  @Test
  @DisplayName("Should keep a Param unchanged by description and schema, and copy what it was given")
  fun shouldBeImmutable() {
    val base = Param.of(listOf(1))
    val described = base.description("d")
    val source = mutableListOf<Any?>("a")
    val copied = Param.of(source)
    source += "b"

    assertNull(base.description)
    assertEquals("d", described.description)
    assertEquals(listOf("a"), copied.default)
    assertThrows(UnsupportedOperationException::class.java) { (copied.default as MutableList<*>).clear() }
  }

  @Test
  @DisplayName("Should reject a default or schema that is not JSON")
  fun shouldRejectNonJsonValues() {
    assertThrows(IllegalArgumentException::class.java) { Param.of(Any()) }
    assertThrows(IllegalArgumentException::class.java) { Param.of(Double.NaN) }
    assertThrows(IllegalArgumentException::class.java) { Param.of(listOf(Float.POSITIVE_INFINITY)) }
    assertThrows(IllegalArgumentException::class.java) { Param.of(mapOf(1 to "a")) }
    assertThrows(IllegalArgumentException::class.java) { Param.of(mapOf("a" to Any())) }
    assertThrows(IllegalArgumentException::class.java) { Param.of(1).schema(mapOf("type" to Any())) }
  }

  @Test
  @DisplayName("Should reject a schema key the server reads as the param's own")
  fun shouldRejectReservedSchemaKeys() {
    listOf("default", "description", "source").forEach {
      assertThrows(IllegalArgumentException::class.java) { Param.of(1).schema(mapOf(it to "x")) }
    }
  }

  @Test
  @DisplayName("Should give every task the Dag's params marked dag, with its own on top marked task")
  fun shouldMergeDagParamsIntoTasks() {
    val dag = DagDef("d").param("region", Param.of("us")).param("days", Param.of(7))
    dag.task<Any?>("t", NoOp::class.java).param("region", Param.of("eu")).param("dry_run", Param.of(false))
    dag.task<Any?>("plain", NoOp::class.java)

    val serialized = serializeDag(dag, "", ".")

    fun summary(index: Int) =
      (taskData(serialized, index)["params"] as List<List<Any?>>).map {
        val param = it[1] as Map<*, *>
        Triple(it[0], param["default"], param["source"])
      }

    assertEquals(
      listOf(Triple("region", "eu", "task"), Triple("days", 7, "dag"), Triple("dry_run", false, "task")),
      summary(0),
    )
    assertEquals(listOf(Triple("region", "us", "dag"), Triple("days", 7, "dag")), summary(1))
    assertEquals(listOf(null, null), paramsOf(serialized).map { (it[1] as Map<*, *>)["source"] })
  }

  @Test
  @DisplayName("Should reject a required param on a Dag with a schedule, as Python does")
  fun shouldRejectRequiredParamOnScheduledDag() {
    val dag = DagDef("d").config("schedule", "@daily").param("owner", Param.required())

    assertThrows(IllegalArgumentException::class.java) { serializeDag(dag, "", ".") }
    serializeDag(DagDef("e").param("owner", Param.required()), "", ".")
  }

  @Test
  @DisplayName("Should reject a second param with the same name")
  fun shouldRejectDuplicateName() {
    val dag = DagDef("d").param("a", Param.of(1))
    val task = dag.task<Any?>("t", NoOp::class.java).param("a", Param.of(1))

    assertEquals(
      "Dag 'd' already has a param named: a",
      assertThrows(IllegalArgumentException::class.java) { dag.param("a", Param.of(2)) }.message,
    )
    assertEquals(
      "Task 't' already has a param named: a",
      assertThrows(IllegalArgumentException::class.java) { task.param("a", Param.of(2)) }.message,
    )
  }

  @Test
  @DisplayName("Should reject an empty or blank param name")
  fun shouldRejectBlankName() {
    val dag = DagDef("d")
    val task = dag.task<Any?>("t", NoOp::class.java)
    dag.task<Any?>("u", NoOp::class.java)

    listOf("", " ", "\t").forEach { name ->
      assertThrows(IllegalArgumentException::class.java) { dag.param(name, Param.of(1)) }
      assertThrows(IllegalArgumentException::class.java) { task.param(name, Param.of(1)) }
      assertThrows(IllegalArgumentException::class.java) { Refs.dagParams(dag, mapOf(name to Param.of(1))) }
      assertThrows(IllegalArgumentException::class.java) { Refs.taskParams(dag, "u", mapOf(name to Param.of(1))) }
    }
    val tasks = dag.tasks
    assertTrue(dag.params.isEmpty())
    assertTrue(tasks.getValue("t").params.isEmpty())
    assertTrue(tasks.getValue("u").params.isEmpty())
    assertEquals(
      "A param of Dag 'd' needs a name, but got an empty or blank one",
      assertThrows(IllegalArgumentException::class.java) { dag.param("", Param.of(1)) }.message,
    )
  }

  @Test
  @DisplayName("Should keep the order of a LinkedHashMap or SortedMap, and sort any other map by name")
  fun shouldGiveParamMapsADeterministicOrder() {
    val params = listOf("zeta", "alpha", "mid", "beta", "omega").associateWith { Param.of(1) }

    fun declared(map: Map<String, Param?>): List<String> {
      val dag = DagDef("d")
      dag.task<Any?>("t", NoOp::class.java)
      Refs.dagParams(dag, map)
      Refs.taskParams(dag, "t", map)
      val task = dag.tasks.getValue("t")
      val onTask = task.params.keys.toList()
      assertEquals(dag.params.keys.toList(), onTask)
      return onTask
    }

    assertEquals(listOf("zeta", "alpha", "mid", "beta", "omega"), declared(LinkedHashMap(params)))
    assertEquals(listOf("alpha", "beta", "mid", "omega", "zeta"), declared(TreeMap(params)))
    assertEquals(
      listOf("zeta", "omega", "mid", "beta", "alpha"),
      declared(TreeMap<String, Param?>(Comparator.reverseOrder()).apply { putAll(params) }),
    )
    // Maps that iterate in a per-JVM order, such as Map.of, are sorted by name so the Dag's hash is stable.
    val sorted = listOf("alpha", "beta", "mid", "omega", "zeta")
    assertEquals(sorted, declared(HashMap(params)))
    assertEquals(sorted, declared(JavaMap.copyOf(params)))
    assertEquals(sorted, declared(Collections.unmodifiableMap(LinkedHashMap(params))))
  }

  @Test
  @DisplayName("Should apply params that a generated builder gets from an @Airflow.Params method")
  fun shouldApplyParamMaps() {
    val dag = DagDef("d")
    dag.task<Any?>("t", NoOp::class.java)

    Refs.dagParams(dag, linkedMapOf("b" to Param.of(1), "a" to Param.required()))
    Refs.taskParams(dag, "t", mapOf("x" to Param.of(2)))

    assertEquals(listOf("b", "a"), dag.params.keys.toList())
    assertEquals(
      listOf("x"),
      dag.tasks
        .getValue("t")
        .params.keys
        .toList(),
    )
    assertThrows(IllegalArgumentException::class.java) {
      Refs.taskParams(dag, "missing", emptyMap())
    }
    assertThrows(IllegalArgumentException::class.java) {
      Refs.dagParams(dag, null)
    }
    assertThrows(IllegalArgumentException::class.java) {
      Refs.dagParams(DagDef("e"), mapOf("n" to null))
    }
  }
}
