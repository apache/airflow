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

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

internal class ArgBindingTest {
  private fun decode(vararg entries: Map<String, Any?>) = decodeArgBindings(entries.toList())

  private fun refusal(vararg entries: Map<String, Any?>): String {
    val error = assertThrows(UnsupportedArgBindingException::class.java) { decode(*entries) }
    return error.message!!
  }

  @Test
  @DisplayName("Should decode the sequence kind with its task id")
  fun shouldDecodeSequence() {
    val bindings = decode(mapOf("kind" to "sequence", "name" to "sizes", "task_id" to "measure", "value_schema" to null))

    assertEquals(listOf<ArgBinding>(ArgBinding.Sequence("sizes", "measure")), bindings)
  }

  @Test
  @DisplayName("Should fail a sequence binding that has no task id")
  fun shouldRejectSequenceWithoutTaskId() {
    val error = assertThrows(IllegalStateException::class.java) { decode(mapOf("kind" to "sequence", "name" to "sizes")) }

    assertEquals("sequence arg binding 'sizes' has no task_id", error.message)
  }

  @Test
  @DisplayName("Should keep the stored form of a mapped task as a param binding")
  fun shouldDecodeStoredForms() {
    val bindings = decode(mapOf("kind" to "param", "name" to "arg0", "default" to 1L, "group_arg" to null, "value_schema" to null))

    assertEquals(listOf<ArgBinding>(ArgBinding.Param("arg0")), bindings)
  }

  @Test
  @DisplayName("Should refuse a kwargs binding as soon as the bindings are decoded, without a retry")
  fun shouldRefuseKwargsAtDecode() {
    assertEquals(
      "Task argument \"**\" has binding kind \"kwargs\", which this version of java-sdk cannot bind; " +
        "upgrade it to match this Airflow release",
      refusal(mapOf("kind" to "param", "name" to "a"), mapOf("kind" to "kwargs")),
    )
  }

  @Test
  @DisplayName("Should decode every field the schema defines on a binding it can honour")
  fun shouldAcceptSchemaFields() {
    val bindings =
      decode(
        mapOf(
          "kind" to "literal",
          "name" to "x",
          "value" to 1L,
          "value_schema" to null,
          "from_default" to true,
          "apply_map" to false,
          "kwarg" to null,
          "spread" to false,
        ),
      )

    assertEquals(listOf<ArgBinding>(ArgBinding.Literal("x", 1L, fromDefault = true)), bindings)
  }

  @Test
  @DisplayName("Should refuse an unknown binding kind without a retry")
  fun shouldRefuseUnknownKind() {
    assertEquals(
      "Task argument \"x\" has binding kind \"mystery\", which this version of java-sdk cannot bind; " +
        "upgrade it to match this Airflow release",
      refusal(mapOf("kind" to "mystery", "name" to "x")),
    )
  }

  @Test
  @DisplayName("Should refuse a field this SDK does not implement, set or not")
  fun shouldRefuseUnimplementedFields() {
    fun cannotBind(field: String) =
      "Task argument \"x\" has the field \"$field\", which this version of java-sdk cannot bind; " +
        "upgrade it to match this Airflow release"
    val literal = mapOf("kind" to "literal", "name" to "x", "value" to 1L)

    assertEquals(cannotBind("kwarg"), refusal(literal + ("kwarg" to "dst")))
    assertEquals(cannotBind("spread"), refusal(literal + ("spread" to true)))
    assertEquals(cannotBind("fallback"), refusal(literal + ("fallback" to 2L)))
    // fallback is present exactly when it is set, so a null one is a set one.
    assertEquals(cannotBind("fallback"), refusal(literal + ("fallback" to null)))
  }

  @Test
  @DisplayName("Should refuse a field outside the schema, such as the coordinates a draft sent")
  fun shouldRefuseUnknownFields() {
    val xcom = mapOf("kind" to "xcom", "name" to "x", "task_id" to "up")

    for (field in listOf("map_index", "element_index", "other")) {
      assertEquals(
        "Task argument \"x\" has the field \"$field\", which this version of java-sdk cannot bind; " +
          "upgrade it to match this Airflow release",
        refusal(xcom + (field to 1L)),
      )
    }
  }

  @Test
  @DisplayName("Should refuse apply_map, because a task handler has no Map callables")
  fun shouldRefuseApplyMap() {
    assertEquals(
      "Task argument \"x\" asks the runtime to apply Map callables, but a task handler has none",
      refusal(mapOf("kind" to "literal", "name" to "x", "value" to 1L, "apply_map" to true)),
    )
  }
}
