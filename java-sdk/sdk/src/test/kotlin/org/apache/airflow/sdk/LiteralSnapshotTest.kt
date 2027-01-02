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
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** The Dag keeps what a `lit` value held when `lit` was called, whatever the author does with the object later. */
internal class LiteralSnapshotTest {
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
  @DisplayName("Should write the Dag from a lit value as it was when lit was called, for an unmapped and a mapped task")
  fun shouldWriteTheSnapshot() {
    val regions = mutableListOf("eu")
    val limits = mutableMapOf("eu" to 1L)
    val dag =
      DagDef("d").also { dag ->
        Refs.record(dag, emptyList(), emptyList()) {
          Refs.call<Unit>("", TaskDef("report", NoopTask::class.java), listOf("regions"), Arg.lit(regions))
          val files = Refs.node<List<String>>("", TaskDef("files", NoopTask::class.java))
          Refs.callMapped<Long>("", TaskDef("measure", NoopTask::class.java), listOf("limits", "path"), Arg.lit(limits), deps.expand(files))
        }
      }
    regions += "us"
    limits["us"] = 2L

    assertEquals(
      listOf(mapOf("name" to "regions", "kind" to "literal", "value" to listOf("eu"))),
      task(dag, "report")["_arg_bindings"],
    )
    val partial = (task(dag, "measure")["partial_kwargs"] as Map<*, *>)["op_kwargs"] as Map<*, *>
    val written = (partial["__var"] as Map<*, *>)["limits"] as Map<*, *>
    assertEquals(mapOf("eu" to 1L), written["__var"] ?: written)
  }
}
