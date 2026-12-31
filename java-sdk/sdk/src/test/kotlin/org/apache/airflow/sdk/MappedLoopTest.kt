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
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** A mapped task in the body of a task loop, and the tasks that read it. */
internal class MappedLoopTest {
  private val deps = object : Deps {}

  private fun def(id: String) = TaskDef(id, NoopTask::class.java)

  private fun serialized(dag: DagDef): Map<String, Any?> {
    Bundle().register(dag)
    return serializeDag(dag, "", ".")
  }

  @Suppress("UNCHECKED_CAST")
  private fun task(
    data: Map<String, Any?>,
    id: String,
  ) = (data["tasks"] as List<Map<String, Any?>>).map { it["__var"] as Map<String, Any?> }.single { it["task_id"] == id }

  /** `refine` is a loop of `files` (a list), and a mapped terminal task `score` over it; `report` reads outside. */
  private fun refine(reader: (files: TaskRef<List<String>>, score: MappedTaskRef<Long>) -> Unit = { _, _ -> }): DagDef =
    Refs.record(DagDef("d"), emptyList(), listOf("refine"), mapOf("refine" to 3)) {
      val files = Refs.node<List<String>>("refine", def("refine.files"))
      val score = Refs.callMapped<Long>("refine", def("refine.score"), listOf("path"), deps.expand(files))
      reader(files, score)
    }

  @Test
  @DisplayName("Should run a mapped task as the terminal task of a loop, which Airflow reads as a mapped terminal")
  fun shouldMapTheTerminalTask() {
    val data = serialized(refine())

    assertEquals(true, task(data, "refine.score")["_needs_expansion"])
    assertEquals(false, task(data, "refine.files")["_needs_expansion"])
    assertEquals(listOf("refine.__loop_gate"), task(data, "refine.score")["downstream_task_ids"])
  }

  @Test
  @DisplayName("Should let a mapped task outside the loop read every iteration of a body task through a sequence")
  fun shouldReadLoopHistoryFromAMappedTask() {
    val dag =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), listOf("lp"), mapOf("lp" to 3)) {
          val names = Refs.node<List<String>>("", def("names"))
          val step = LoopTaskRef.of(Refs.node<Long>("lp", def("lp.step")))
          Refs.callMapped<String>(
            "",
            Refs.readsSequences(def("fmt"), listOf("history")),
            listOf("name", "history"),
            deps.expand(names),
            step,
          )
        }
      }
    val fmt = task(serialized(dag), "fmt")
    assertEquals(listOf(mapOf("name" to "name", "kind" to "param"), mapOf("name" to "history", "kind" to "param")), fmt["_arg_bindings"])
    val partial = (fmt["partial_kwargs"] as Map<*, *>)["op_kwargs"] as Map<*, *>
    assertEquals(
      mapOf("history" to mapOf("__type" to "xcomref", "__var" to mapOf("task_id" to "lp.step", "key" to "return_value"))),
      partial["__var"],
    )
  }

  @Test
  @DisplayName("Should let one task read every iteration of a loop task and every instance of a mapped task together")
  fun shouldReadLoopAndMappedSequencesTogether() {
    val dag =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), listOf("lp"), mapOf("lp" to 3)) {
          val names = Refs.node<List<String>>("", def("names"))
          val step = LoopTaskRef.of(Refs.node<Long>("lp", def("lp.step")))
          val sizes = Refs.callMapped<Long>("", def("size"), listOf("name"), deps.expand(names))
          Refs.call<Unit>("", Refs.readsSequences(def("reduce"), listOf("a", "b")), listOf("a", "b"), step, sizes)
          Refs.callMapped<Unit>(
            "",
            Refs.readsSequences(def("each"), listOf("a", "b")),
            listOf("name", "a", "b"),
            deps.expand(names),
            sizes,
            step,
          )
        }
      }
    val data = serialized(dag)
    assertEquals(
      listOf(
        mapOf("name" to "a", "kind" to "xcom", "task_id" to "lp.step"),
        mapOf("name" to "b", "kind" to "sequence", "task_id" to "size"),
      ),
      task(data, "reduce")["_arg_bindings"],
    )
    val partial = ((task(data, "each")["partial_kwargs"] as Map<*, *>)["op_kwargs"] as Map<*, *>)["__var"] as Map<*, *>
    assertEquals(setOf("a", "b"), partial.keys)
  }

  @Test
  @DisplayName("Should let a task outside the loop reduce a mapped body task, which waits for the gate")
  fun shouldReduceFromOutside() {
    val dag =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), listOf("refine"), mapOf("refine" to 3)) {
          val files = Refs.node<List<String>>("refine", def("refine.files"))
          val score = Refs.callMapped<Long>("refine", def("refine.score"), listOf("path"), deps.expand(files))
          Refs.call<Unit>("", Refs.readsSequences(def("report"), listOf("history")), listOf("history"), score)
        }
      }

    val data = serialized(dag)

    assertEquals(
      listOf(mapOf("name" to "history", "kind" to "sequence", "task_id" to "refine.score")),
      task(data, "report")["_arg_bindings"],
    )
    assertEquals(listOf("report"), task(data, "refine.__loop_gate")["downstream_task_ids"])
  }

  @Test
  @DisplayName("Should let a task of the same loop reduce, or expand over, a mapped body task")
  fun shouldReadWithinTheLoop() {
    val dag =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), listOf("refine"), mapOf("refine" to 3)) {
          val files = Refs.node<List<String>>("refine", def("refine.files"))
          val first = Refs.callMapped<Long>("refine", def("refine.first"), listOf("path"), deps.expand(files))
          val second = Refs.callMapped<Long>("refine", def("refine.second"), listOf("size"), deps.expand(first))
          Refs.call<Unit>("refine", Refs.readsSequences(def("refine.total"), listOf("sizes")), listOf("sizes"), second)
        }
      }

    assertEquals(true, task(serialized(dag), "refine.second")["_is_mapped"])
  }

  @Test
  @DisplayName("Should refuse to expand over a body task from outside its loop, whichever is wired first")
  fun shouldRefuseExpandFromOutside() {
    val message =
      "Task 'over' cannot expand over task 'refine.files' of loop 'refine' from outside the loop; " +
        "only a task of the same loop can expand over its output"
    val before =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), listOf("refine"), mapOf("refine" to 3)) {
          val files = Refs.node<List<String>>("refine", def("refine.files"))
          Refs.callMapped<Long>("", def("over"), listOf("path"), deps.expand(files))
          Refs.callMapped<Long>("refine", def("refine.score"), listOf("path"), deps.expand(files))
        }
      }
    val after =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), listOf("refine"), mapOf("refine" to 3)) {
          val files = Refs.node<List<String>>("refine", def("refine.files"))
          Refs.callMapped<Long>("refine", def("refine.score"), listOf("path"), deps.expand(files))
          Refs.callMapped<Long>("", def("over"), listOf("path"), deps.expand(files))
        }
      }

    for (dag in listOf(before, after)) {
      assertEquals(message, assertThrows(IllegalArgumentException::class.java) { Bundle().register(dag) }.message)
    }
  }

  @Test
  @DisplayName("Should take a mapped terminal task's iteration as a sequence for Loop<T>")
  fun shouldTypeLoopOfMappedTerminal() {
    val declared = { type: Class<*> ->
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), listOf("refine"), mapOf("refine" to 3)) {
          val files = Refs.node<List<String>>("refine", def("refine.files"))
          Refs.callMapped<Long>(
            "refine",
            Refs.loopTypes(def("refine.score"), Long::class.javaObjectType, type),
            listOf("path"),
            deps.expand(files),
          )
        }
      }
    }

    serialized(declared(XComSequence::class.java))
    serialized(declared(Any::class.java))
    assertEquals(
      "Task 'refine.score' of Dag 'd' declares Loop<Long>, but the terminal task 'refine.score' of loop 'refine' returns XComSequence",
      assertThrows(IllegalArgumentException::class.java) { serialized(declared(Long::class.javaObjectType)) }.message,
    )
  }
}
