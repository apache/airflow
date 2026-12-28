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

import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.apache.airflow.sdk.execution.comm.TaskInstance as CommTaskInstance

internal class XComSequenceTest {
  private fun details() =
    StartupDetails().also { details ->
      details.ti =
        CommTaskInstance().also {
          it.dagId = "d"
          it.runId = "r"
          it.taskId = "t"
          it.tryNumber = 1
        }
      details.tiContext = TIRunContext()
    }

  private fun sequenceOf(
    values: List<Any?>,
    elementType: Class<*> = Any::class.java,
  ): Pair<XComSequence<Any?>, LoopTransport> {
    val transport = LoopTransport(sequence = values)

    @Suppress("UNCHECKED_CAST")
    val sequence = Client(details(), transport).getXComSequence(elementType, taskId = "measure") as XComSequence<Any?>
    return sequence to transport
  }

  @Test
  @DisplayName("Should read a slice with one request, stop exclusive")
  fun shouldSlice() {
    val (sequence, transport) = sequenceOf(listOf(10L, 11L, 12L, 13L, 14L))

    assertEquals(listOf(11L, 12L), sequence.slice(1, 3))
    assertEquals(listOf("slice measure previous=false [1:3]"), transport.requests)
  }

  @Test
  @DisplayName("Should clamp a bound past the end as Python and the server do")
  fun shouldClampSlice() {
    val (sequence, transport) = sequenceOf(listOf(10L, 11L, 12L))

    assertEquals(listOf(11L, 12L), sequence.slice(1, 99))
    assertEquals(emptyList<Any?>(), sequence.slice(7, 9))
    assertEquals(
      listOf("slice measure previous=false [1:99]", "slice measure previous=false [7:9]"),
      transport.requests,
    )
  }

  @Test
  @DisplayName("Should decode each element of a slice into the sequence's element type, a null one included")
  fun shouldDecodeSlice() {
    val (sequence, _) = sequenceOf(listOf(mapOf("estimate" to 1.5), null, mapOf("estimate" to 1.4)), LoopMetrics::class.java)

    assertEquals(listOf(1.5, null, 1.4), sequence.slice(0, 3).map { (it as LoopMetrics?)?.estimate })
  }

  @Test
  @DisplayName("Should refuse a negative bound before any request, since no Java indexing takes one")
  fun shouldRefuseNegativeBounds() {
    val (sequence, transport) = sequenceOf(listOf(10L, 11L))

    assertEquals(
      "Slice bounds [-1, 2) are negative; an XComSequence counts from 0",
      assertThrows(IndexOutOfBoundsException::class.java) { sequence.slice(-1, 2) }.message,
    )
    assertEquals(
      "Slice bounds [0, -1) are negative; an XComSequence counts from 0",
      assertThrows(IndexOutOfBoundsException::class.java) { sequence.slice(0, -1) }.message,
    )
    assertEquals(emptyList<String>(), transport.requests)
  }

  @Test
  @DisplayName("Should refuse a negative offset before any request")
  fun shouldRefuseNegativeOffset() {
    val (sequence, transport) = sequenceOf(listOf(10L, 11L))

    assertEquals(
      "Offset -1 is negative; an XComSequence counts from 0",
      assertThrows(IndexOutOfBoundsException::class.java) { sequence.get(-1) }.message,
    )
    assertEquals(emptyList<String>(), transport.requests)
  }

  @Test
  @DisplayName("Should throw IndexOutOfBoundsException for an offset past the end")
  fun shouldRefuseOffsetPastEnd() {
    val (sequence, _) = sequenceOf(listOf(10L))

    assertEquals(
      "Task 'measure' has no 'return_value' value at offset 1",
      assertThrows(IndexOutOfBoundsException::class.java) { sequence.get(1) }.message,
    )
  }

  @Test
  @DisplayName("Should iterate in pages of 100 through slice: 250 elements take three requests")
  fun shouldIterateInPages() {
    val values = (0L until 250L).toList()
    val (sequence, transport) = sequenceOf(values)

    assertEquals(values, sequence.iterator().asSequence().toList())
    assertEquals(
      listOf(
        "slice measure previous=false [0:100]",
        "slice measure previous=false [100:200]",
        "slice measure previous=false [200:300]",
      ),
      transport.requests,
    )
  }

  @Test
  @DisplayName("Should end on a short page, and on an empty one after a full last page")
  fun shouldEndIteration() {
    val (full, fullTransport) = sequenceOf((0L until 200L).toList())
    assertEquals(200, full.iterator().asSequence().count())
    assertEquals(3, fullTransport.requests.size)

    val (empty, emptyTransport) = sequenceOf(emptyList())
    assertFalse(empty.iterator().hasNext())
    assertEquals(listOf("slice measure previous=false [0:100]"), emptyTransport.requests)
  }

  @Test
  @DisplayName("Should yield a null element, which is a value, and read nothing until the first hasNext")
  fun shouldIterateNulls() {
    val (sequence, transport) = sequenceOf(listOf(1L, null, 3L))
    val iterator = sequence.iterator()
    assertEquals(emptyList<String>(), transport.requests)

    assertEquals(1L, iterator.next())
    assertNull(iterator.next())
    assertEquals(3L, iterator.next())
    assertFalse(iterator.hasNext())
    assertThrows(NoSuchElementException::class.java) { iterator.next() }
  }

  @Test
  @DisplayName("Should decode each element an iterator yields into the element type")
  fun shouldDecodeIteration() {
    val (sequence, _) = sequenceOf(listOf(mapOf("estimate" to 1.5), mapOf("estimate" to 1.4)), LoopMetrics::class.java)

    assertEquals(
      listOf(1.5, 1.4),
      sequence
        .iterator()
        .asSequence()
        .map { (it as LoopMetrics).estimate }
        .toList(),
    )
  }

  @Test
  @DisplayName("Should let the error of a page reach the loop that reads it")
  fun shouldSurfacePageError() {
    val failing =
      object : org.apache.airflow.sdk.execution.Client by FakeXComTransport() {
        override fun getXComSequenceSlice(
          dagId: String,
          runId: String,
          taskId: String,
          key: String,
          previousIteration: Boolean,
          start: Int?,
          stop: Int?,
        ): List<Any?> = throw IllegalStateException("supervisor went away")
      }
    val sequence = Client(details(), failing).getXComSequence(Any::class.java, taskId = "measure")

    assertEquals(
      "supervisor went away",
      assertThrows(IllegalStateException::class.java) { sequence.iterator().next() }.message,
    )
  }
}
