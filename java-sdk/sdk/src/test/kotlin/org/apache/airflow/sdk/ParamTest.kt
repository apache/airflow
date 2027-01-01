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

import org.apache.airflow.sdk.execution.packAny
import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.execution.unpackAny
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.msgpack.core.MessagePack
import java.math.BigDecimal
import java.math.BigInteger
import java.util.Collections
import java.util.TreeMap
import java.util.concurrent.atomic.AtomicInteger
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
    listOf("@daily", "@once", "@continuous").forEach { schedule ->
      val dag = DagDef("d").config("schedule", schedule).param("owner", Param.required())

      assertEquals(
        "Dag 'd' is not allowed to define a schedule, as the param(s) 'owner' are required and have no default value",
        assertThrows(IllegalArgumentException::class.java) { serializeDag(dag, "", ".") }.message,
        schedule,
      )
    }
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
  @DisplayName("Should reject an empty param name, and accept a blank one as Python does")
  fun shouldRejectEmptyName() {
    val dag = DagDef("d")
    val task = dag.task<Any?>("t", NoOp::class.java)
    dag.task<Any?>("u", NoOp::class.java)

    assertThrows(IllegalArgumentException::class.java) { dag.param("", Param.of(1)) }
    assertThrows(IllegalArgumentException::class.java) { task.param("", Param.of(1)) }
    assertThrows(IllegalArgumentException::class.java) { Refs.dagParams(dag, mapOf("" to Param.of(1))) }
    assertThrows(IllegalArgumentException::class.java) { Refs.taskParams(dag, "u", mapOf("" to Param.of(1))) }
    val tasks = dag.tasks
    assertTrue(dag.params.isEmpty())
    assertTrue(tasks.getValue("t").params.isEmpty())
    assertTrue(tasks.getValue("u").params.isEmpty())

    dag.param(" ", Param.of(1))
    task.param("\t", Param.of(2))
    assertEquals(listOf(" "), dag.params.keys.toList())
    val blankTask = dag.tasks.getValue("t")
    assertEquals(listOf("\t"), blankTask.params.keys.toList())
    assertEquals(
      "A param of Dag 'd' needs a name, but got an empty one",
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

  private class Custom : Number() {
    override fun toInt() = 1

    override fun toLong() = 1L

    override fun toFloat() = 1f

    override fun toDouble() = 1.0

    override fun toByte() = 1.toByte()

    override fun toShort() = 1.toShort()
  }

  @Test
  @DisplayName("Should accept the numbers the SDK can send, and turn a BigInteger within a Long into a Long")
  fun shouldAcceptSendableNumbers() {
    listOf<Number>(1.toByte(), 2.toShort(), 3, 4L, 2.5).forEach { assertEquals(it, Param.of(it).default) }
    // A Float goes through its decimal form, so 0.1f reaches Airflow as 0.1, not 0.10000000149011612.
    assertEquals(0.1, Param.of(0.1f).default)
    assertEquals(mapOf("minimum" to 0.1), Param.of(1).schema(mapOf("minimum" to 0.1f)).schema)
    assertEquals(
      listOf<Any>(7L, Long.MAX_VALUE, Long.MIN_VALUE),
      listOf(
        BigInteger.valueOf(7),
        BigInteger.valueOf(Long.MAX_VALUE),
        BigInteger.valueOf(Long.MIN_VALUE),
      ).map { Param.of(it).default },
    )
    assertTrue(Param.of(BigInteger.TEN).default is Long)
    assertEquals(mapOf("maximum" to 9L), Param.of(1).schema(mapOf("maximum" to BigInteger.valueOf(9))).schema)
  }

  @Test
  @DisplayName("Should reject a number the SDK cannot send, in a default and in a schema")
  fun shouldRejectUnsendableNumbers() {
    val beyondLong = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE)
    val belowLong = BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE)
    listOf(BigDecimal("1.5"), AtomicInteger(1), Custom()).forEach { number ->
      val name = number.javaClass.name
      listOf(
        { Param.of(number) },
        { Param.of(listOf(mapOf("a" to number))) },
        { Param.of(1).schema(mapOf("maximum" to number)) },
        { Param.of(1).schema(mapOf("enum" to listOf(number))) },
      ).forEach { call ->
        val message = assertThrows(IllegalArgumentException::class.java) { call() }.message!!
        assertTrue(message.contains(name) && message.contains("Double or a String"), message)
      }
    }
    listOf(beyondLong, belowLong).forEach { number ->
      val message = assertThrows(IllegalArgumentException::class.java) { Param.of(number) }.message!!
      assertTrue(message.contains("$number") && message.contains("Long"), message)
      assertThrows(IllegalArgumentException::class.java) { Param.of(1).schema(mapOf("maximum" to number)) }
    }
  }

  @Test
  @DisplayName("Should pack a serialized Dag with params, so that no param fails the whole bundle")
  fun shouldPackSerializedDagWithParams() {
    val dag =
      DagDef("d")
        .param("big", Param.of(BigInteger.valueOf(Long.MAX_VALUE)).schema(mapOf("maximum" to BigInteger.TEN)))
        .param("small", Param.of(1.toByte()))
        .param("float", Param.of(1.5f))
        .param("mixed", Param.of(listOf(1.toShort(), mapOf("a" to 2L), null)).description("d"))
        .param("owner", Param.required())
    dag.task<Any?>("t", NoOp::class.java).param("x", Param.of(2.5))

    val packer = MessagePack.newDefaultBufferPacker()
    packer.packAny(serializeDag(dag, "", "."))
    val unpacked = MessagePack.newDefaultUnpacker(packer.toByteArray()).unpackAny() as Map<*, *>

    assertEquals(listOf("big", "small", "float", "mixed", "owner"), (unpacked["params"] as List<*>).map { (it as List<*>)[0] })
    val big = ((unpacked["params"] as List<*>)[0] as List<*>)[1] as Map<*, *>
    assertEquals(Long.MAX_VALUE, big["default"])
  }

  @Test
  @DisplayName("Should reject a raw schema map with a key that is not a string with an IllegalArgumentException")
  fun shouldRejectNonStringSchemaKeyWithoutClassCast() {
    @Suppress("UNCHECKED_CAST")
    val raw = mapOf(1 to "a", "default" to "x") as Map<String, Any?>

    val message = assertThrows(IllegalArgumentException::class.java) { Param.of(1).schema(raw) }.message
    assertEquals("The schema of a Param has a map key that is not a string: 1", message)
  }

  @Test
  @DisplayName("Should reject the schema key self, which the server cannot pass on")
  fun shouldRejectSelfSchemaKey() {
    val message = assertThrows(IllegalArgumentException::class.java) { Param.of(1).schema(mapOf("self" to 1)) }.message!!
    assertTrue(message.contains("'self'") && message.contains("fail to load"), message)
    // Only the top level: a nested key is data for the schema's own keywords.
    Param.of(1).schema(mapOf("properties" to mapOf("self" to mapOf("type" to "string"))))
  }

  @Test
  @DisplayName("Should declare a task's param on TaskDef, TaskRef, ConditionRef and SwitchRef, through one check")
  fun shouldDeclareParamOnEveryTaskHandle() {
    val dag = DagDef("d")
    val def = TaskDef("plain", NoOp::class.java)
    dag.addTask(def)
    assertSame(def, def.param("a", Param.of(1)))
    val ref = dag.task<Any?>("ref", NoOp::class.java)
    assertSame(ref, ref.param("a", Param.of(2)))
    val condition = dag.If(HasRows::class.java)
    assertSame(condition, condition.param("a", Param.of(3)))
    val switch = dag.Switch(PickPath::class.java)
    assertSame(switch, switch.param("a", Param.of(4)))

    val defaults =
      dag.tasks.mapValues { (_, task) -> task.params.getValue("a").default }
    assertEquals(mapOf("plain" to 1, "ref" to 2, "hasRows" to 3, "pickPath" to 4), defaults)
    listOf<(String, Param) -> Any>(def::param, ref::param, condition::param, switch::param).forEach { declare ->
      assertThrows(IllegalArgumentException::class.java) { declare("a", Param.of(0)) }
      assertThrows(IllegalArgumentException::class.java) { declare("", Param.of(0)) }
    }
    assertEquals(
      "Task 'plain' already has a param named: a",
      assertThrows(IllegalArgumentException::class.java) { def.param("a", Param.of(0)) }.message,
    )
  }

  @Test
  @DisplayName("Should accept an empty list and an empty map as defaults")
  fun shouldAcceptEmptyCollections() {
    val dag = DagDef("d").param("l", Param.of(emptyList<Any?>())).param("m", Param.of(emptyMap<String, Any?>()))

    assertEquals(emptyList<Any?>(), Param.of(emptyList<Any?>()).default)
    assertEquals(emptyMap<String, Any?>(), Param.of(emptyMap<String, Any?>()).default)
    val params = paramsOf(serializeDag(dag, "", "."))
    assertEquals(emptyList<Any?>(), (params[0][1] as Map<*, *>)["default"])
    assertEquals(mapOf("__type" to "dict", "__var" to emptyMap<String, Any?>()), (params[1][1] as Map<*, *>)["default"])
  }

  @Test
  @DisplayName("Should not change a Param when the map it was given or the schema it holds is changed")
  fun shouldNotChangeAfterSchema() {
    val source = linkedMapOf<String, Any?>("type" to "array", "items" to mutableListOf<Any?>("a"))
    val param = Param.of(1).schema(source)
    source["type"] = "string"
    (source["items"] as MutableList<Any?>) += "b"

    assertEquals(mapOf("type" to "array", "items" to listOf("a")), param.schema)
    assertThrows(UnsupportedOperationException::class.java) { (param.schema as MutableMap<String, Any?>)["x"] = 1 }
    assertThrows(UnsupportedOperationException::class.java) { (param.schema["items"] as MutableList<Any?>).clear() }
    assertEquals(mapOf("type" to "array", "items" to listOf("a")), param.description("d").schema)
  }

  @Test
  @DisplayName("Should reject a list or map that contains itself, naming where, and accept a shared object")
  fun shouldRejectCycles() {
    val list = mutableListOf<Any?>()
    list.add(list)
    val map = linkedMapOf<String, Any?>()
    map["me"] = map
    val outer = mutableListOf<Any?>(1)
    val inner = linkedMapOf<String, Any?>("limit" to outer)
    outer.add(inner)
    val schemaCycle = linkedMapOf<String, Any?>()
    schemaCycle["properties"] = linkedMapOf("a" to schemaCycle)

    assertEquals(
      "The default of a Param contains itself at [0], so it cannot be sent as JSON",
      assertThrows(IllegalArgumentException::class.java) { Param.of(list) }.message,
    )
    assertEquals(
      "The default of a Param contains itself at me, so it cannot be sent as JSON",
      assertThrows(IllegalArgumentException::class.java) { Param.of(map) }.message,
    )
    assertEquals(
      "The default of a Param contains itself at [1].limit[1], so it cannot be sent as JSON",
      assertThrows(IllegalArgumentException::class.java) { Param.of(listOf(0, inner)) }.message,
    )
    assertEquals(
      "The schema of a Param contains itself at properties.a, so it cannot be sent as JSON",
      assertThrows(IllegalArgumentException::class.java) { Param.of(1).schema(schemaCycle) }.message,
    )

    val emptyKey = linkedMapOf<String, Any?>()
    emptyKey[""] = emptyKey
    assertEquals(
      "The default of a Param contains itself at [\"\"], so it cannot be sent as JSON",
      assertThrows(IllegalArgumentException::class.java) { Param.of(emptyKey) }.message,
    )

    val shared = listOf(1, 2)
    assertEquals(
      mapOf("a" to listOf(1, 2), "b" to listOf(1, 2)),
      Param.of(mapOf("a" to shared, "b" to shared)).default,
    )
  }

  @Test
  @DisplayName("Should print a Param readably")
  fun shouldPrintParam() {
    assertEquals(
      "Param.of(7, description=d, schema={type=integer})",
      Param
        .of(7)
        .description("d")
        .schema(mapOf("type" to "integer"))
        .toString(),
    )
    assertEquals("Param.required(description=null, schema={})", Param.required().toString())
  }
}
