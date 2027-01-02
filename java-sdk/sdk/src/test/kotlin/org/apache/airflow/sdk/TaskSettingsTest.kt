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

/** Task settings whose rules Python's operator applies when it is built. */
internal class TaskSettingsTest {
  private val deps = object : Deps {}

  @Suppress("UNCHECKED_CAST")
  private fun task(
    dag: DagDef,
    id: String,
  ): Map<String, Any?> {
    Bundle().register(dag)
    return (serializeDag(dag, "", ".")["tasks"] as List<Map<String, Any?>>)
      .map { it["__var"] as Map<String, Any?> }
      .single { it["task_id"] == id }
  }

  @Test
  @DisplayName("Should write depends_on_past for a task that sets wait_for_downstream, as Python's operator does")
  fun shouldDependOnPastWhenWaitingForDownstream() {
    for (dependsOnPast in listOf(null, false)) {
      val def = TaskDef("t", NoopTask::class.java).config("wait_for_downstream", true)
      if (dependsOnPast != null) def.config("depends_on_past", dependsOnPast)
      val dag = DagDef("d").also { it.addTask(def) }

      val written = task(dag, "t")

      assertEquals(true, written["depends_on_past"], "depends_on_past set to $dependsOnPast")
      assertEquals(true, written["wait_for_downstream"])
    }
  }

  @Test
  @DisplayName("Should write depends_on_past into a mapped task's partial_kwargs when it sets wait_for_downstream")
  fun shouldDependOnPastForMappedTask() {
    val dag =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), emptyList()) {
          val files = Refs.node<List<String>>("", TaskDef("files", NoopTask::class.java))
          Refs.callMapped<Long>(
            "",
            TaskDef("measure", NoopTask::class.java).config("wait_for_downstream", true),
            listOf("path"),
            deps.expand(files),
          )
        }
      }

    val partial = task(dag, "measure")["partial_kwargs"] as Map<*, *>

    assertEquals(true, partial["depends_on_past"])
  }

  @Test
  @DisplayName("Should refuse pool_slots below 1 when it is set, as Python's operator does")
  fun shouldRefusePoolSlotsBelowOne() {
    for (slots in listOf(0, -1, 0L)) {
      val error = assertThrows(IllegalArgumentException::class.java) { TaskDef("t", NoopTask::class.java).config("pool_slots", slots) }
      assertEquals("pool_slots of task 't' cannot be less than 1, got $slots", error.message)
    }
    TaskDef("t", NoopTask::class.java).config("pool_slots", 1)
  }
}
