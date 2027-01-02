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
import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.Deps
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.internal.Refs
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.io.File

private class FixtureNoop : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) = Unit
}

/** Set to `1` to rewrite the fixtures from what the SDK writes now, instead of checking them. */
private const val REGENERATE = "AIRFLOW_REGENERATE_FIXTURES"

/**
 * Checks the mapped Dags that core's own tests read, `mapped-dag.json` and `mapped-loop-dag.json`, against what the
 * SDK writes now, so that the Dag processor's checks and the sidecar run on the SDK's real output, not only this
 * module's tests.
 */
internal class MappedFixtureTest {
  private val deps = object : Deps {}
  private val mapper = ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT).enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)

  private fun def(id: String) = TaskDef(id, FixtureNoop::class.java)

  private fun write(
    name: String,
    dag: DagDef,
  ) {
    Bundle().register(dag)
    val document = mapOf("__version" to 3, "dag" to serializeDag(dag, "mapped.jar", "mapped.jar"))
    val text = mapper.writeValueAsString(document) + "\n"
    val file = File("src/test/resources/$name")
    if (System.getenv(REGENERATE) == "1") file.writeText(text)
    assertEquals(
      text,
      if (file.exists()) file.readText() else "",
      "$name is not what the SDK writes now; run the tests with $REGENERATE=1 to rewrite it, and commit it with " +
        "the change, since core's tests read the committed file",
    )
  }

  @Test
  @DisplayName("Should write a Dag with every shape of a mapped task for core's tests to check")
  fun shouldWriteMappedDag() {
    val dag = DagDef("java_mapped_fixture")
    Refs.record(dag, listOf("files", "names", "measure", "tag", "pair", "cat", "total", "owners", "owner", "summarize"), emptyList()) {
      val files = Refs.node<List<String>>("", def("files"))
      val names = Refs.node<List<String>>("", def("names"))
      val owners = Refs.node<Map<String, Int>>("", def("owners"))
      val measure =
        Refs.callMapped<Long>(
          "",
          def("measure").also { it.config("retries", 2) },
          listOf("bucket", "path"),
          Arg.lit("raw"),
          deps.expand(files).map(MapFns.methodReference()),
        )
      Refs.callMapped<Any>(
        "",
        def("tag"),
        listOf("kind", "tags"),
        Arg.lit(mapOf("b" to 1L, "a" to listOf(1L))),
        deps.expandEntries(mapOf("z" to 1L, "y" to 2L)),
      )
      Refs.callMapped<Any>("", def("pair"), listOf("both"), deps.expand(files).zip(deps.expand(names)).fillValue(null))
      Refs.callMapped<Any>("", def("cat"), listOf("each"), deps.expand(files).concat(deps.expand(names)).map(MapFns.methodReference()))
      Refs.callMapped<Any>("", def("total"), listOf("x", "names"), deps.expand(listOf("a", "b")), names)
      Refs.callMapped<Any>("", def("owner"), listOf("entry"), deps.expandEntries(owners))
      Refs.call<Any>("", Refs.readsSequences(def("summarize"), listOf("sizes")), listOf("sizes"), measure)
    }

    write("mapped-dag.json", dag)
  }

  @Test
  @DisplayName("Should write a Dag whose loop ends in a mapped task, which a task outside the loop reduces")
  fun shouldWriteMappedLoopDag() {
    val dag = DagDef("java_mapped_loop_fixture")
    Refs.record(dag, emptyList(), listOf("refine"), mapOf("refine" to 3)) {
      val files = Refs.node<List<String>>("refine", def("refine.files"))
      val score = Refs.callMapped<Long>("refine", def("refine.score"), listOf("path"), deps.expand(files))
      Refs.call<Any>("", Refs.readsSequences(def("report"), listOf("history")), listOf("history"), score)
    }

    write("mapped-loop-dag.json", dag)
  }
}
