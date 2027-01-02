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

import org.apache.airflow.sdk.execution.MapFns
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private fun rowName(row: MapFns.Row): String = row.name

/** Which callables `map` takes, decided when the Dag is declared. */
internal class MapCallableTest {
  private val deps = object : Deps {}
  private val rows = TaskRef<List<MapFns.Row>>(TaskDef("rows", NoopTask::class.java))

  private fun refused(
    why: String,
    declare: () -> Unit,
  ) {
    val error = assertThrows(IllegalArgumentException::class.java) { declare() }
    assertTrue(error.message!!.startsWith("The first function passed to map() "), error.message)
    assertTrue(error.message!!.contains(why), error.message)
  }

  private val kotlin =
    "is a Kotlin lambda or function reference, which does not say what class its element is. Give MapFn " +
      "its classes instead, as in map(MapFn<Row, String> { it.name })"

  @Test
  @DisplayName("Should refuse a Kotlin lambda or function reference passed first to map, which names no element class")
  fun shouldRefuseKotlinCallablesWithNoElementClass() {
    refused(kotlin) { deps.expand(rows).map { it.name } }
    refused(kotlin) { deps.expand(rows).map(::rowName) }
    refused(kotlin) { deps.expand(rows).map(MapFns.Row::name) }
    assertDoesNotThrow { deps.expand(rows).map(MapFn<MapFns.Row, String> { it.name }) }
  }

  @Test
  @DisplayName("Should take a Kotlin lambda later in a map chain, which is handed what the function before returned")
  fun shouldTakeALaterKotlinLambda() {
    assertDoesNotThrow { deps.expand(rows).map(MapFn<MapFns.Row, String> { it.name }).map { it.length } }
  }

  @Test
  @DisplayName("Should name the Dag being wired in the refusal")
  fun shouldNameTheDag() {
    val error =
      assertThrows(IllegalArgumentException::class.java) {
        org.apache.airflow.sdk.internal.Refs
          .record(DagDef("etl"), emptyList(), emptyList()) { deps.expand(rows).map { it.name } }
      }
    assertTrue(error.message!!.startsWith("The first function passed to map() in Dag 'etl' is a Kotlin lambda"), error.message)
  }

  @Test
  @DisplayName("Should take a callable that names nothing but is no Kotlin wrapper, whose element decodes untyped")
  fun shouldTakeAnUntypedCallable() {
    // A raw MapFn stands in for a Java lambda in a module not opened to the SDK, which names nothing either.
    assertDoesNotThrow { deps.expand(rows).map(MapFns.RawFn()) }
  }

  @Test
  @DisplayName("Should refuse a named class whose element keeps a type variable no class or bound fixes, and take the rest")
  fun shouldRefuseUnfixedTypeVariables() {
    val lists = TaskRef<List<List<MapFns.Row>>>(TaskDef("lists", NoopTask::class.java))
    val unfixed = "whose element keeps the type variable T, which neither a subclass nor a bound fixes"
    refused(unfixed) { deps.expand(lists).map(MapFns.AnyLister<MapFns.Row>()) }
    refused(unfixed) { deps.expand(rows).map(MapFns.Ident<MapFns.Row>()) }
    val names = TaskRef<List<String>>(TaskDef("names", NoopTask::class.java))
    refused(unfixed) { deps.expand(names).map(MapFns.SelfBound<String>()) }
    // An inner class made from the enclosing class itself has nothing that fixes the enclosing class's variable.
    refused(unfixed) { deps.expand(rows).map(MapFns.Outer<MapFns.Row>().Inner()) }
    assertDoesNotThrow { deps.expand(lists).map(MapFns.FirstName()) }
    assertDoesNotThrow { deps.expand(rows).map(MapFns.Label<MapFns.Row>()) }
    assertDoesNotThrow { deps.expand(lists).map(MapFns.ListBound<List<MapFns.Row>>()) }
    assertDoesNotThrow { deps.expand(rows).map(MapFns.Chained<MapFns.Row, MapFns.Row>()) }
    assertDoesNotThrow { deps.expand(rows).map(MapFns.OuterRow().RowInner()) }
  }
}
