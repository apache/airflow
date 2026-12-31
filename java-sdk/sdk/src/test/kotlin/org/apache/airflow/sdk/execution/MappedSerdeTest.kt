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

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationFeature
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.MapFn
import org.apache.airflow.sdk.MappedInput
import org.apache.airflow.sdk.Param
import org.apache.airflow.sdk.SourceNode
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
import java.time.Duration
import java.time.OffsetDateTime

private class MappedNoopTask : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

private fun ref(id: String) = mapOf("__type" to "xcomref", "__var" to bare(id))

private fun bare(id: String) = mapOf("task_id" to id, "key" to "return_value")

private fun dict(vararg items: Pair<String, Any?>) = mapOf("__type" to "dict", "__var" to linkedMapOf(*items))

@Suppress("UNCHECKED_CAST")
private fun Map<String, Any?>.map(key: String) = this[key] as Map<String, Any?>

@Suppress("UNCHECKED_CAST")
private fun Map<String, Any?>.list(key: String) = this[key] as List<Any?>

/** Serialization of a mapped task, as Python's decorated mapped operator writes one. */
internal class MappedSerdeTest {
  /** A Dag whose producers are `files` and `names`, and whose mapped task `measure` is built by [mapped]. */
  private fun dag(
    parameters: List<String> = listOf("bucket", "path"),
    configure: (TaskDef) -> Unit = {},
    mapped: (producers: Map<String, TaskDef>) -> List<MappedInput>,
  ): DagDef {
    val dag = DagDef("d")
    Refs.record(dag, listOf("files", "names", "measure"), emptyList()) {
      val producers =
        listOf("files", "names").associateWith { Refs.node<Any>("", TaskDef(it, MappedNoopTask::class.java)).def }
      val def = TaskDef("measure", MappedNoopTask::class.java).also(configure)
      Refs.callMapped<Any>("", def, parameters, mapped(producers))
    }
    return dag
  }

  @Suppress("UNCHECKED_CAST")
  private fun task(
    dag: DagDef,
    id: String = "measure",
  ): Map<String, Any?> {
    val tasks = serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>
    return tasks.map { it["__var"] as Map<String, Any?> }.first { it["task_id"] == id }
  }

  private fun expandInput(task: Map<String, Any?>) = task.map("op_kwargs_expand_input").map("value").map("__var")

  private fun jsonOf(dag: DagDef): String =
    ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, false).writeValueAsString(serializeDag(dag, "", "."))

  @Test
  @DisplayName("Should write a mapped task as Python's mapped operator, with the expand input and partial kwargs")
  fun shouldWriteMappedTask() {
    val dag =
      dag { listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Of(it.getValue("files")))) }

    val task = task(dag)

    assertEquals(true, task["_is_mapped"])
    assertEquals(true, task["_needs_expansion"])
    assertEquals(true, task["is_stub"])
    assertEquals("op_kwargs_expand_input", task["_expand_input_attr"])
    assertEquals(false, task["_disallow_kwargs_override"])
    assertEquals(
      mapOf("type" to "dict-of-lists", "value" to dict("path" to ref("files"))),
      task["op_kwargs_expand_input"],
    )
    assertEquals(
      mapOf("op_kwargs" to dict("bucket" to "raw"), "op_args" to emptyList<Any?>()),
      task["partial_kwargs"],
    )
    assertEquals(
      listOf(mapOf("name" to "bucket", "kind" to "param"), mapOf("name" to "path", "kind" to "param")),
      task["_arg_bindings"],
    )
  }

  @Test
  @DisplayName("Should write a mapped task's params at the top level, as Python does, and none in partial_kwargs")
  fun shouldWriteMappedTaskParamsAtTheTopLevel() {
    val dag =
      dag(configure = { it.param("limit", Param.of(3)) }) {
        listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Of(it.getValue("files"))))
      }.param("region", Param.of("eu"))

    val task = task(dag)

    assertEquals(listOf("region", "limit"), task.list("params").map { (it as List<*>)[0] })
    assertFalse("params" in task.map("partial_kwargs"))
  }

  @Test
  @DisplayName("Should keep every other task unmapped, with its binding spec and no mapping keys")
  fun shouldNotMarkOtherTasksMapped() {
    val dag = dag { listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Of(it.getValue("files")))) }

    val files = task(dag, "files")

    assertEquals(false, files["_needs_expansion"])
    for (key in listOf("_is_mapped", "_expand_input_attr", "op_kwargs_expand_input", "partial_kwargs", "_disallow_kwargs_override")) {
      assertFalse(key in files, key)
    }
    assertEquals(listOf("measure"), files["downstream_task_ids"])
  }

  @Test
  @DisplayName("Should write the parameters in the order the task declares them, not sorted")
  fun shouldKeepParameterOrder() {
    val dag =
      dag(listOf("zeta", "alpha", "mid", "beta")) {
        listOf(
          MappedInput.Expand(SourceNode.Of(it.getValue("files"))),
          MappedInput.Value("p"),
          MappedInput.Value(1L),
          MappedInput.Expand(SourceNode.Of(it.getValue("names"))),
        )
      }

    val task = task(dag)

    assertEquals(listOf("zeta", "beta"), expandInput(task).keys.toList())
    assertEquals(
      listOf("alpha", "mid"),
      task
        .map("partial_kwargs")
        .map("op_kwargs")
        .map("__var")
        .keys
        .toList(),
    )
    assertEquals(listOf("zeta", "alpha", "mid", "beta"), task.list("_arg_bindings").map { (it as Map<*, *>)["name"] })
  }

  @Test
  @DisplayName("Should write a task output given to every instance as a reference, a mapped one included")
  fun shouldWritePartialReferences() {
    val dag = dag { listOf(MappedInput.Task(it.getValue("names")), MappedInput.Expand(SourceNode.Of(it.getValue("files")))) }

    assertEquals(dict("bucket" to ref("names")), task(dag).map("partial_kwargs")["op_kwargs"])
    assertEquals(listOf("measure"), task(dag, "names")["downstream_task_ids"])
  }

  @Test
  @DisplayName("Should write the shapes of a source: map, chained map, zip, concat and inline collections")
  fun shouldWriteSourceShapes() {
    val trim = MapFns.methodReference()
    val prefix = MapFns.capturing("p-")
    val cases =
      mapOf<String, (Map<String, TaskDef>) -> SourceNode>(
        "map" to { SourceNode.Mapped(SourceNode.Of(it.getValue("files")), listOf(trim)) },
        "chained map" to { SourceNode.Mapped(SourceNode.Of(it.getValue("files")), listOf(trim, prefix)) },
        "zip one" to { SourceNode.Zipped(listOf(SourceNode.Of(it.getValue("files")))) },
        "zip two" to { SourceNode.Zipped(listOf(SourceNode.Of(it.getValue("files")), SourceNode.Of(it.getValue("names")))) },
        "concat" to { SourceNode.Concatenated(listOf(SourceNode.Of(it.getValue("files")), SourceNode.Of(it.getValue("names")))) },
        "zip of concat" to {
          SourceNode.Zipped(
            listOf(
              SourceNode.Concatenated(listOf(SourceNode.Of(it.getValue("files")), SourceNode.Of(it.getValue("names")))),
              SourceNode.Of(it.getValue("names")),
            ),
          )
        },
        "map of zip" to {
          SourceNode.Mapped(
            SourceNode.Zipped(listOf(SourceNode.Of(it.getValue("files")), SourceNode.Of(it.getValue("names")))),
            listOf(trim),
          )
        },
        "list" to { SourceNode.Items(listOf("a", 1L, null, listOf(true))) },
        "entries" to { SourceNode.Items(mapOf("b" to 2L, "a" to mapOf("z" to 1L, "y" to listOf(1L)))) },
      )
    val trimName = "java.lang.String::strip"
    val prefixName = "org.apache.airflow.sdk.execution.MapFns::lambda\$capturing\$"
    val expected =
      mapOf(
        "map" to
          ref("files").let {
            mapOf(
              "__type" to "xcomref",
              "__var" to mapOf("type" to "map", "arg" to bare("files"), "callables" to listOf(trimName)),
            )
          },
        "chained map" to null,
        "zip one" to mapOf("__type" to "xcomref", "__var" to mapOf("type" to "zip", "args" to listOf(bare("files")))),
        "zip two" to mapOf("__type" to "xcomref", "__var" to mapOf("type" to "zip", "args" to listOf(bare("files"), bare("names")))),
        "concat" to mapOf("__type" to "xcomref", "__var" to mapOf("type" to "concat", "args" to listOf(bare("files"), bare("names")))),
        "zip of concat" to
          mapOf(
            "__type" to "xcomref",
            "__var" to
              mapOf(
                "type" to "zip",
                "args" to listOf(mapOf("type" to "concat", "args" to listOf(bare("files"), bare("names"))), bare("names")),
              ),
          ),
        "map of zip" to
          mapOf(
            "__type" to "xcomref",
            "__var" to
              mapOf(
                "type" to "map",
                "arg" to mapOf("type" to "zip", "args" to listOf(bare("files"), bare("names"))),
                "callables" to listOf(trimName),
              ),
          ),
        "list" to listOf("a", 1L, null, listOf(true)),
        "entries" to dict("a" to dict("y" to listOf(1L), "z" to 1L), "b" to 2L),
      )
    for ((label, build) in cases) {
      val task = task(dag { listOf(MappedInput.Value("raw"), MappedInput.Expand(build(it))) })

      val actual = expandInput(task)["path"]
      if (label == "chained map") {
        // Two callables of one map: one wrapper, both names, in order.
        val map = ((actual as Map<*, *>)["__var"] as Map<*, *>)
        assertEquals("map", map["type"], label)
        assertEquals(bare("files"), map["arg"], label)
        val names = map["callables"] as List<*>
        assertEquals(trimName, names[0], label)
        assertTrue((names[1] as String).startsWith(prefixName), "$names")
        assertEquals(2, names.size, label)
      } else {
        assertEquals(expected[label], actual, label)
      }
    }
  }

  @Test
  @DisplayName("Should write the fill value of a zip bare and exactly when it was set, null included")
  fun shouldWriteFillValueBare() {
    val files = { p: Map<String, TaskDef> -> SourceNode.Of(p.getValue("files")) }

    fun zipWith(fill: SourceNode.() -> SourceNode): Map<*, *> {
      val task =
        task(
          dag {
            listOf(
              MappedInput.Value("raw"),
              MappedInput.Expand(
                files(it).let { f ->
                  SourceNode.Zipped(listOf(f)).fill()
                },
              ),
            )
          },
        )
      return (expandInput(task)["path"] as Map<*, *>)["__var"] as Map<*, *>
    }

    assertFalse("fillvalue" in zipWith { this })
    for (fill in listOf(null, 0L, "", false, emptyList<Any?>(), listOf(1L, "a"), listOf(listOf(2L)))) {
      val zipped = zipWith { SourceNode.Zipped((this as SourceNode.Zipped).parts, hasFill = true, fill = fill) }
      assertTrue("fillvalue" in zipped, "$fill")
      assertEquals(fill, zipped["fillvalue"], "$fill")
    }
  }

  @Test
  @DisplayName("Should write the settings of a mapped task in partial kwargs, and keep its dates on the task")
  fun shouldWriteSettingsInPartialKwargs() {
    val dag =
      dag(
        configure = {
          it.config("retries", 2)
          it.config("queue", "java")
          it.config("retry_delay", Duration.ofSeconds(30))
          it.config("start_date", OffsetDateTime.parse("2026-01-01T00:00:00Z"))
          it.config("end_date", OffsetDateTime.parse("2026-02-01T00:00:00Z"))
        },
      ) { listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Of(it.getValue("files")))) }

    val task = task(dag)

    assertEquals(
      mapOf(
        "op_kwargs" to dict("bucket" to "raw"),
        "op_args" to emptyList<Any?>(),
        "retries" to 2,
        "queue" to "java",
        "retry_delay" to 30.0,
      ),
      task["partial_kwargs"],
    )
    assertEquals(1767225600.0, task["start_date"])
    assertEquals(1769904000.0, task["end_date"])
    for (key in listOf("retries", "queue", "retry_delay")) assertFalse(key in task, key)
  }

  @Test
  @DisplayName("Should write the Dag's queue into the partial kwargs of a mapped task that sets none")
  fun shouldWriteDagQueueInPartialKwargs() {
    val dag = dag { listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Of(it.getValue("files")))) }
    dag.config("queue", "java-queue")

    assertEquals("java-queue", task(dag).map("partial_kwargs")["queue"])
  }

  @Test
  @DisplayName("Should write a task that reads a mapped task as a sequence binding and any other as xcom")
  fun shouldWriteReduceAsSequence() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("files", "measure", "summarize", "report"), emptyList()) {
      val files = Refs.node<Any>("", TaskDef("files", MappedNoopTask::class.java))
      val measure = TaskDef("measure", MappedNoopTask::class.java)
      Refs.callMapped<Any>("", measure, listOf("path"), listOf(MappedInput.Expand(SourceNode.Of(files.def))))
      val measureRef = TaskRef<Any>(measure)
      val summarize = Refs.call<Any>("", TaskDef("summarize", MappedNoopTask::class.java), listOf("sizes", "files"), measureRef, files)
      Refs.call<Any>("", TaskDef("report", MappedNoopTask::class.java), listOf("total"), summarize)
    }

    assertEquals(
      listOf(
        mapOf("name" to "sizes", "kind" to "sequence", "task_id" to "measure"),
        mapOf("name" to "files", "kind" to "xcom", "task_id" to "files"),
      ),
      task(dag, "summarize")["_arg_bindings"],
    )
    assertEquals(
      listOf(mapOf("name" to "total", "kind" to "xcom", "task_id" to "summarize")),
      task(dag, "report")["_arg_bindings"],
    )
    assertEquals(false, task(dag, "summarize")["_needs_expansion"])
  }

  @Test
  @DisplayName("Should draw an upstream edge from every task a source reads")
  fun shouldDrawEdges() {
    val dag =
      dag(listOf("path")) {
        listOf(
          MappedInput.Expand(
            SourceNode.Mapped(
              SourceNode.Zipped(
                listOf(SourceNode.Of(it.getValue("files")), SourceNode.Concatenated(listOf(SourceNode.Of(it.getValue("names"))))),
              ),
              listOf(MapFns.lambda()),
            ),
          ),
        )
      }

    assertEquals(listOf("measure"), task(dag, "files")["downstream_task_ids"])
    assertEquals(listOf("measure"), task(dag, "names")["downstream_task_ids"])
    assertEquals(null, task(dag)["downstream_task_ids"])
  }

  @Test
  @DisplayName("Should write the same bytes however the literal maps order their keys, over 200 serializations")
  fun shouldWriteLiteralMapsDeterministically() {
    fun literals(): List<Map<String, Any?>> {
      val entries = (0 until 40).map { "key-$it" to it.toLong() }
      return listOf(
        java.util.Map.ofEntries(*entries.map { java.util.Map.entry(it.first, it.second) }.toTypedArray()),
        HashMap(entries.toMap()),
        LinkedHashMap(entries.reversed().toMap()),
        java.util.Collections.unmodifiableMap(entries.toMap()),
        java.util.TreeMap(entries.toMap()).descendingMap(),
      )
    }
    val results =
      (1..200)
        .map { n ->
          jsonOf(
            dag {
              listOf(
                MappedInput.Value(literals()[n % 5] + ("nested" to literals()[(n + 1) % 5])),
                MappedInput.Expand(SourceNode.Items(literals()[(n + 2) % 5])),
              )
            },
          )
        }.toSet()

    assertEquals(1, results.size)
    val keys = Regex("\"key-(\\d+)\"").findAll(results.single()).map { it.groupValues[1] }.toList()
    assertEquals(keys.take(40).map { it.toInt() }.sortedBy { "key-$it" }, keys.take(40).map { it.toInt() })
  }

  @Test
  @DisplayName("Should sort a literal map of an unmapped task's call too, since the Dag version must not change per JVM")
  fun shouldSortLiteralOfUnmappedTask() {
    val dag = DagDef("d")
    Refs.record(dag, listOf("t"), emptyList()) {
      Refs.call<Any>(
        "",
        TaskDef("t", MappedNoopTask::class.java),
        listOf("m"),
        org.apache.airflow.sdk.Arg.lit(
          linkedMapOf(
            "b" to 1L,
            "a" to linkedMapOf("z" to 1L, "y" to 2L),
          ),
        ),
      )
    }

    val value = (task(dag, "t")["_arg_bindings"] as List<Map<String, Any?>>).single()["value"] as Map<*, *>

    assertEquals(listOf("a", "b"), value.keys.toList())
    assertEquals(listOf("y", "z"), (value["a"] as Map<*, *>).keys.toList())
  }

  @Test
  @DisplayName("Should encode literals as Python's serializer does: dicts tagged, lists and scalars bare")
  fun shouldEncodeLiterals() {
    val dag =
      dag {
        listOf(
          MappedInput.Value(mapOf("n" to 1L, "f" to 1.5, "i" to 2, "s" to "x", "b" to true, "z" to null, "l" to listOf(mapOf("k" to 1L)))),
          MappedInput.Expand(SourceNode.Items(listOf(mapOf("k" to listOf(1L, 2L))))),
        )
      }

    val task = task(dag)

    assertEquals(
      dict(
        "b" to true,
        "f" to 1.5,
        "i" to 2,
        "l" to listOf(dict("k" to 1L)),
        "n" to 1L,
        "s" to "x",
        "z" to null,
      ),
      task.map("partial_kwargs").map("op_kwargs").map("__var")["bucket"],
    )
    assertEquals(listOf(dict("k" to listOf(1L, 2L))), expandInput(task)["path"])
  }

  @Test
  @DisplayName("Should refuse a literal that has no JSON form, in a partial argument, an expanded one and a fill value")
  fun shouldRefuseNonJsonLiterals() {
    val badText = { name: String, type: String ->
      "Argument '$name' of task 'measure' is a $type, which has no JSON form; the Dag's call arguments travel as JSON, " +
        "so pass a string, number, boolean, list, or map"
    }
    val partial =
      assertThrows(IllegalArgumentException::class.java) {
        task(dag { listOf(MappedInput.Value(java.util.Date(0)), MappedInput.Expand(SourceNode.Of(it.getValue("files")))) })
      }
    val expanded =
      assertThrows(IllegalArgumentException::class.java) {
        task(dag { listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Items(listOf(java.math.BigDecimal.ONE)))) })
      }
    val fill =
      assertThrows(IllegalArgumentException::class.java) {
        task(
          dag {
            listOf(
              MappedInput.Value("raw"),
              MappedInput.Expand(SourceNode.Zipped(listOf(SourceNode.Of(it.getValue("files"))), hasFill = true, fill = Double.NaN)),
            )
          },
        )
      }

    assertEquals(badText("bucket", "java.util.Date"), partial.message)
    assertEquals(badText("path", "java.math.BigDecimal"), expanded.message)
    assertEquals("Argument 'path' of task 'measure' is NaN, which JSON has no form for; pass it as a string", fill.message)
  }

  @Test
  @DisplayName("Should name a callable by the method behind a lambda or method reference, else by its class")
  fun shouldNameCallables() {
    assertEquals("java.lang.String::strip", callableNameOf(MapFns.methodReference()))
    assertTrue(callableNameOf(MapFns.lambda()).startsWith("org.apache.airflow.sdk.execution.MapFns::lambda\$lambda\$"))
    assertTrue(callableNameOf(MapFns.capturing("p")).startsWith("org.apache.airflow.sdk.execution.MapFns::lambda\$capturing\$"))
    assertEquals("org.apache.airflow.sdk.execution.MapFns\$Upper", callableNameOf(MapFns.Upper()))
    // A Kotlin lambda is a class of its own: named by its class, never by an invented method.
    val kotlinFn = MapFn<String, String> { it }
    assertTrue(callableNameOf(kotlinFn).isNotEmpty())
  }

  private fun callableNameOf(fn: MapFn<*, *>): String =
    org.apache.airflow.sdk
      .callableName(fn)

  private fun permutations(vararg items: Any?): List<Set<Any?>> {
    val all = mutableListOf<Set<Any?>>()

    fun permute(
      rest: List<Any?>,
      chosen: List<Any?>,
    ) {
      if (rest.isEmpty()) all += LinkedHashSet(chosen) else rest.forEach { permute(rest - it, chosen + it) }
    }
    permute(items.toList(), emptyList())
    return all
  }

  @Test
  @DisplayName("Should write a Set as a sorted JSON list in every literal position, whatever order it iterates in")
  fun shouldSortSets() {
    val sets = permutations("pear", "apple", "fig", "Zed")
    val positions =
      mapOf<String, (Set<Any?>) -> DagDef>(
        "an unmapped lit" to { set ->
          DagDef("d").also { dag ->
            Refs.record(dag, listOf("t"), emptyList()) {
              Refs.call<Any>(
                "",
                TaskDef("t", MappedNoopTask::class.java),
                listOf("s"),
                org.apache.airflow.sdk.Arg
                  .lit(set),
              )
            }
          }
        },
        "a partial argument" to { set -> dag { listOf(MappedInput.Value(set), MappedInput.Expand(SourceNode.Of(it.getValue("files")))) } },
        "an item of an expanded list" to { set -> dag(listOf("p")) { listOf(MappedInput.Expand(SourceNode.Items(listOf(set)))) } },
        "an expanded list of sets" to { set -> dag(listOf("p")) { listOf(MappedInput.Expand(SourceNode.Items(listOf(1L, set)))) } },
      )
    for ((position, build) in positions) {
      val bytes = sets.map { jsonOf(build(it)) }.toSet()
      assertEquals(1, bytes.size, position)
      assertTrue(bytes.single().contains("[\"Zed\",\"apple\",\"fig\",\"pear\"]"), "$position: ${bytes.single()}")
    }
  }

  @Test
  @DisplayName("Should order the numbers and booleans of a Set as Python does, and a string by code point")
  fun shouldOrderSetElements() {
    fun sorted(set: Set<Any?>): Any? {
      val dag = dag(listOf("p")) { listOf(MappedInput.Expand(SourceNode.Items(listOf(set)))) }
      return (expandInput(task(dag))["p"] as List<*>).single()
    }

    assertEquals(listOf(-1L, 0.5, 2L, 10L), sorted(setOf(10L, 2L, -1L, 0.5)))
    assertEquals(listOf(false, 1L, 2.5), sorted(setOf(2.5, false, 1L)))
    // A character past U+FFFF sorts after one in U+E000..U+FFFF by code point, though its UTF-16 form sorts before it.
    assertEquals(listOf("a", "b", "\uE000", "\uD83D\uDE00"), sorted(setOf("\uD83D\uDE00", "\uE000", "b", "a")))
    assertEquals(emptyList<Any?>(), sorted(emptySet()))
    assertEquals(listOf(null), sorted(setOf<Any?>(null)))
  }

  @Test
  @DisplayName("Should refuse a Set whose elements Python could not order, naming the argument")
  fun shouldRefuseUnorderableSets() {
    val bad =
      listOf(
        setOf<Any?>("a", 1L),
        setOf<Any?>("a", null),
        setOf<Any?>(mapOf("k" to 1L), mapOf("k" to 2L)),
        setOf<Any?>(listOf(1L), listOf(2L)),
        setOf<Any?>(true, "x"),
      )
    for (set in bad) {
      val error =
        assertThrows(
          IllegalArgumentException::class.java,
        ) { task(dag(listOf("p")) { listOf(MappedInput.Expand(SourceNode.Items(listOf(set)))) }) }

      assertEquals(
        "Argument 'p' of task 'measure' is a set whose elements have no fixed order (a mix of types, null with others, a list or a map), " +
          "so its JSON list would change from one JVM to the next; pass a List, or sort the elements yourself",
        error.message,
        "$set",
      )
    }
  }

  @Test
  @DisplayName("Should refuse a Set holding two numbers Python counts as one element, such as 1 and true")
  fun shouldRefuseSetsOfEqualNumbers() {
    val bad =
      listOf(
        setOf<Any?>(1L, true) to "1 and true",
        setOf<Any?>(true, 1L) to "1 and true",
        setOf<Any?>(1L, 1.0) to "1 and 1.0",
        setOf<Any?>(0.0, -0.0) to "-0.0 and 0.0",
      )
    for ((set, pair) in bad) {
      val error =
        assertThrows(IllegalArgumentException::class.java) {
          task(dag(listOf("p")) { listOf(MappedInput.Expand(SourceNode.Items(listOf(set)))) })
        }
      assertEquals(
        "Argument 'p' of task 'measure' is a set holding both $pair, which Python counts as one element; keep only one of them",
        error.message,
        "$set",
      )
    }
  }

  @Test
  @DisplayName("Should write a collection that is not a set, such as a queue, as a list in the order it iterates in")
  fun shouldWriteOtherCollectionsInOrder() {
    val queue = java.util.ArrayDeque<Any?>(listOf(2L, true, "a", 1L))
    val dag = dag(listOf("p")) { listOf(MappedInput.Expand(SourceNode.Items(listOf(queue)))) }
    assertEquals(listOf(2L, true, "a", 1L), (expandInput(task(dag))["p"] as List<*>).single())
  }

  @Test
  @DisplayName("Should write the arrays of primitives as lists of numbers and booleans, as the arrays of boxed values are")
  fun shouldWritePrimitiveArrays() {
    val arrays =
      listOf<Pair<Any, List<String>>>(
        intArrayOf(1, 2) to listOf("1", "2"),
        longArrayOf(3L, 4L) to listOf("3", "4"),
        shortArrayOf(5, 6) to listOf("5", "6"),
        byteArrayOf(7, 8) to listOf("7", "8"),
        doubleArrayOf(1.5, 2.0) to listOf("1.5", "2.0"),
        floatArrayOf(0.5f) to listOf("0.5"),
        booleanArrayOf(true, false) to listOf("true", "false"),
      )
    for ((array, expected) in arrays) {
      val value =
        task(
          dag(listOf("p")) {
            listOf(MappedInput.Expand(SourceNode.Items(listOf(array))))
          },
        ).let { (expandInput(it)["p"] as List<*>).single() }

      assertEquals(expected, (value as List<*>).map { it.toString() }, array.javaClass.simpleName)
    }
    assertThrows(IllegalArgumentException::class.java) {
      task(dag(listOf("p")) { listOf(MappedInput.Expand(SourceNode.Items(listOf(doubleArrayOf(Double.NaN))))) })
    }
  }
}
