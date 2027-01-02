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
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private class WiringNoop : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

/** The wiring a generated view does for `@Airflow.Mapped` tasks, as the Dag read checks it. */
internal class MappedWiringTest {
  private val deps = object : Deps {}

  private fun def(
    id: String,
    configure: (TaskDef) -> Unit = {},
  ) = TaskDef(id, WiringNoop::class.java).also(configure)

  private fun record(
    ids: List<String>,
    body: () -> Unit,
  ): DagDef = Refs.record(DagDef("d"), ids, emptyList()) { body() }

  @Suppress("UNCHECKED_CAST")
  private fun task(
    dag: DagDef,
    id: String,
  ) = ((serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>).map { it["__var"] as Map<String, Any?> }).first {
    it["task_id"] ==
      id
  }

  @Test
  @DisplayName("Should record a mapped task from the arguments a view passes: sources expand, the rest are the same for every instance")
  fun shouldRecordMappedTask() {
    val dag =
      record(listOf("files", "measure")) {
        val files = Refs.node<List<String>>("", def("files"))
        Refs.callMapped<Long>("", def("measure"), listOf("bucket", "path", "limit"), Arg.lit("raw"), deps.expand(files), files)
      }

    val measure = task(dag, "measure")

    assertEquals(true, measure["_is_mapped"])
    assertEquals(
      listOf("path"),
      ((measure["op_kwargs_expand_input"] as Map<*, *>)["value"] as Map<*, *>).let {
        (it["__var"] as Map<*, *>).keys.toList()
      },
    )
    assertEquals(listOf("measure"), task(dag, "files")["downstream_task_ids"])
    assertEquals(
      listOf("bucket", "limit"),
      (((measure["partial_kwargs"] as Map<*, *>)["op_kwargs"] as Map<*, *>)["__var"] as Map<*, *>).keys.toList(),
    )
  }

  @Test
  @DisplayName("Should write returns_dag_result on a mapped result task itself, not in its partial_kwargs, as Python does")
  fun shouldMarkMappedResult() {
    val dag =
      record(listOf("files", "measure")) {
        val files = Refs.node<List<String>>("", def("files"))
        Refs.callMapped<Long>("", Refs.returnsDagResult(def("measure")), listOf("path"), deps.expand(files))
      }

    val measure = task(dag, "measure")

    assertEquals(true, measure["returns_dag_result"])
    assertTrue("returns_dag_result" !in (measure["partial_kwargs"] as Map<*, *>), measure.toString())
  }

  @Test
  @DisplayName("Should make the sources of an inline list, an inline map, a task's map and a mapped task's results")
  fun shouldMakeSources() {
    val files = TaskRef<List<String>>(def("files"))
    val owners = TaskRef<Map<String, Int>>(def("owners"))
    val mapped = MappedTaskRef<Long>(def("m").also { it.mapped = MappedSpec(emptyList()) })

    assertTrue(deps.expand(files) is ExpandSource<String>)
    assertTrue(deps.expand(listOf("a")) is LiteralSource<String>)
    assertTrue(deps.expandEntries(owners) is EntrySource<String, Int>)
    assertTrue(deps.expandEntries(mapOf("a" to 1)) is LiteralSource<Map.Entry<String, Int>>)
    assertTrue(deps.expand(mapped) is ExpandSource<Long>)
  }

  @Test
  @DisplayName("Should refuse a mapped task whose call has no source")
  fun shouldRefuseNothingToExpand() {
    val error =
      assertThrows(IllegalArgumentException::class.java) {
        record(listOf("measure")) { Refs.callMapped<Long>("", def("measure"), listOf("bucket"), Arg.lit("raw")) }
      }

    assertEquals(
      "Task 'measure' is @Airflow.Mapped, but its call has no expand(...) among its arguments, so nothing varies per instance; " +
        "wrap an argument that varies in expand(...)",
      error.message,
    )
  }

  @Test
  @DisplayName("Should refuse a raw null argument and a task wired twice")
  fun shouldRefuseNullAndTwice() {
    assertEquals(
      "Argument 1 of task 'measure' is null; wrap a null constant as lit(null)",
      assertThrows(IllegalArgumentException::class.java) {
        record(listOf("measure")) { Refs.callMapped<Long>("", def("measure"), listOf("a"), null) }
      }.message,
    )
    val error =
      assertThrows(IllegalArgumentException::class.java) {
        record(listOf("measure")) {
          val measure = def("measure")
          Refs.callMapped<Long>("", measure, listOf("a"), deps.expand(listOf(1)))
          Refs.callMapped<Long>("", measure, listOf("a"), deps.expand(listOf(1)))
        }
      }
    assertEquals("Task 'measure' is wired more than once with arguments; call it once and reuse the handle it returned", error.message)
  }

  @Test
  @DisplayName("Should refuse always as the trigger rule of a task that expands over an output, and nothing else")
  fun shouldRefuseAlwaysTriggerRule() {
    val over = { id: String, rule: String? ->
      record(listOf("files", id)) {
        val files = Refs.node<List<String>>("", def("files"))
        Refs.callMapped<Long>("", def(id) { d -> rule?.let { d.config("trigger_rule", it) } }, listOf("path"), deps.expand(files))
      }
    }

    assertEquals(
      "Task 'measure' expands over the output of task 'files', which triggerRule = \"always\" does not allow: " +
        "the task would run even when 'files' failed and left nothing to expand over",
      assertThrows(IllegalArgumentException::class.java) { over("measure", "always") }.message,
    )
    for (rule in listOf(null, "all_success", "all_done", "none_failed", "one_failed", "none_skipped")) over("ok", rule)
    // An inline list, or a task's output given to every instance, reads no upstream to expand over.
    record(
      listOf("lit"),
    ) { Refs.callMapped<Long>("", def("lit") { it.config("trigger_rule", "always") }, listOf("p"), deps.expand(listOf(1))) }
    record(listOf("files", "whole")) {
      val files = Refs.node<List<String>>("", def("files"))
      Refs.callMapped<Long>("", def("whole") { it.config("trigger_rule", "always") }, listOf("a", "p"), files, deps.expand(listOf(1)))
    }
  }

  @Test
  @DisplayName("Should refuse a boxed mapped result into a primitive parameter, naming both, and allow it from a primitive one")
  fun shouldRefuseNullableIntoPrimitive() {
    val over = { returnsPrimitive: Boolean ->
      record(listOf("measure", "audit")) {
        val measure = Refs.mappedTypes(def("measure"), "Long", returnsPrimitive, emptyMap())
        val source = Refs.callMapped<Long>("", measure, listOf("p"), deps.expand(listOf(1)))
        Refs.callMapped<Unit>(
          "",
          Refs.mappedTypes(def("audit"), "Void", true, mapOf("size" to "long")),
          listOf("size"),
          deps.expand(source),
        )
      }
    }

    assertEquals(
      "Parameter 'size' of task 'audit' is the primitive long, but task 'measure' is mapped and returns Long, which can be null; " +
        "declare the parameter as Long",
      assertThrows(IllegalArgumentException::class.java) { over(false) }.message,
    )
    over(true)
  }

  @Test
  @DisplayName("Should refuse a mapped task's whole output for a parameter javac let through, and take it for an XComSequence")
  fun shouldRefuseWholeOutputForLookalike() {
    val reduce = { lookalike: Boolean, mappedReader: Boolean ->
      record(listOf("measure", "report")) {
        val measure = def("measure")
        val sizes = Refs.callMapped<Long>("", Refs.mappedTypes(measure, "Long", false, emptyMap()), listOf("p"), deps.expand(listOf(1)))
        val reader =
          Refs.sequenceLookalikes(
            def("report"),
            *(if (lookalike) arrayOf("sizes", "java.lang.Iterable<java.lang.Long>", "Long") else emptyArray()),
          )
        if (mappedReader) {
          Refs.callMapped<Unit>("", reader, listOf("sizes", "n"), sizes, deps.expand(listOf(1)))
        } else {
          Refs.call<Unit>("", reader, listOf("sizes"), sizes)
        }
      }
    }

    for (mappedReader in listOf(false, true)) {
      val perInstance = if (mappedReader) "pass expand(measure)" else "mark task 'report' @Airflow.Mapped and pass expand(measure)"
      assertEquals(
        "Parameter 'sizes' of task 'report' is java.lang.Iterable<java.lang.Long>, but it is wired to the mapped task 'measure', " +
          "which passes the results of every instance; declare the parameter as XComSequence<Long>, " +
          "or $perInstance to run once per instance",
        assertThrows(IllegalArgumentException::class.java) { reduce(true, mappedReader) }.message,
        "mapped reader $mappedReader",
      )
      reduce(false, mappedReader)
    }
  }

  @Test
  @DisplayName("Should write a reduce of a mapped handle as a sequence binding, draw its edge, and keep ordering on the handle")
  fun shouldReduce() {
    val dag =
      record(listOf("files", "measure", "report", "after")) {
        val files = Refs.node<List<String>>("", def("files"))
        val sizes = Refs.callMapped<Long>("", def("measure"), listOf("p"), deps.expand(files))
        Refs.call<Unit>("", def("report"), listOf("sizes"), sizes)
        val after = Refs.node<Unit>("", def("after"))
        sizes.before(after)
      }

    assertEquals(listOf(mapOf("name" to "sizes", "kind" to "sequence", "task_id" to "measure")), task(dag, "report")["_arg_bindings"])
    assertEquals(listOf("after", "report"), task(dag, "measure")["downstream_task_ids"])
  }

  @Test
  @DisplayName("Should keep the literals as they were given, whatever the author changes in the list or map afterwards")
  fun shouldCopyLiteralsWhenGiven() {
    val items = mutableListOf<Any?>("a", mutableListOf<Any?>("x"))
    val entries = mutableMapOf<String, Any?>("k" to mutableListOf<Any?>(1L))
    val constant = mutableMapOf<String, Any?>("c" to mutableListOf<Any?>("one"))
    val expanded = deps.expand(items)
    val owned = deps.expandEntries(entries)
    val given = Arg.lit(constant)
    (items[1] as MutableList<Any?>).add("y")
    items += "b"
    (entries["k"] as MutableList<Any?>).add(2L)
    entries["later"] = 3L
    (constant["c"] as MutableList<Any?>).add("two")

    val dag =
      record(listOf("m")) {
        Refs.callMapped<Long>("", def("m"), listOf("a", "b", "c"), expanded, owned, given)
      }

    val m = task(dag, "m")

    @Suppress("UNCHECKED_CAST")
    val expand = ((m["op_kwargs_expand_input"] as Map<*, *>)["value"] as Map<*, *>)["__var"] as Map<String, Any?>
    assertEquals(listOf("a", listOf("x")), expand["a"])
    assertEquals(mapOf("__type" to "dict", "__var" to mapOf("k" to listOf(1L))), expand["b"])
    assertEquals(
      mapOf("__type" to "dict", "__var" to mapOf("c" to listOf("one"))),
      (((m["partial_kwargs"] as Map<*, *>)["op_kwargs"] as Map<*, *>)["__var"] as Map<*, *>)["c"],
    )
  }

  @Test
  @DisplayName("Should refuse a literal that holds itself, where it is given, and keep one that shares a list twice")
  fun shouldRefuseALiteralThatHoldsItself() {
    val loop = mutableListOf<Any?>("a")
    loop.add(loop)
    val loopMap = mutableMapOf<String, Any?>()
    loopMap["self"] = loopMap
    val shared = listOf("x")

    assertEquals("The items of expand(...) refers back to itself, so it cannot be sent", thrown { deps.expand(loop) })
    assertEquals("The items of expandEntries(...) refers back to itself, so it cannot be sent", thrown { deps.expandEntries(loopMap) })
    assertEquals("The value of lit(...) refers back to itself, so it cannot be sent", thrown { Arg.lit(loopMap) })
    assertEquals(
      "The value of fillValue(...) refers back to itself, so it cannot be sent",
      thrown {
        record(listOf("a", "b")) {
          val a = Refs.node<List<String>>("", def("a"))
          val b = Refs.node<List<String>>("", def("b"))
          deps.expand(a).zip(deps.expand(b)).fillValue(loop)
        }
      },
    )
    Arg.lit(listOf(shared, shared))
  }

  private fun thrown(call: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java) { call() }.message

  @Test
  @DisplayName("Should take a mapped task as the side of a condition and the case of a switch, as a whole")
  fun shouldBranchToMappedTask() {
    val dag = DagDef("d")
    val handles = mutableListOf<MappedTaskRef<Long>>()
    Refs.record(dag, listOf("m", "n"), emptyList()) {
      handles += Refs.callMapped<Long>("", def("m"), listOf("p"), deps.expand(listOf(1)))
      handles += Refs.callMapped<Long>("", def("n"), listOf("p"), deps.expand(listOf(1)))
    }
    dag.If("c", WiringCondition::class.java).Then(handles[0])
    dag.Switch("s", WiringSwitch::class.java).Case(handles[1])

    assertEquals(listOf("m"), task(dag, "c")["downstream_task_ids"])
    assertEquals(listOf("n"), task(dag, "s")["downstream_task_ids"])
  }
}

private class WiringCondition : ConditionTask {
  override fun decide(
    context: Context,
    client: Client,
  ) = true
}

private class WiringSwitch : SwitchTask {
  override fun choose(
    context: Context,
    client: Client,
  ) = WiringNoop::class.java
}
