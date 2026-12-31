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

package org.apache.airflow.sdk.internal

import com.fasterxml.jackson.annotation.JsonCreator
import com.fasterxml.jackson.annotation.JsonProperty
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

/** What one element of a mapped task's source becomes in the parameter that receives it. */
internal class DecodeTest {
  class Score
    @JsonCreator
    constructor(
      @JsonProperty("name") val name: String,
      @JsonProperty("points") val points: Long,
    ) {
      override fun equals(other: Any?) = other is Score && other.name == name && other.points == points

      override fun hashCode() = name.hashCode() * 31 + points.hashCode()
    }

  /** A reference-typed key an object can leave out: Jackson reads a missing one as null unless it is told not to. */
  class Tag
    @JsonCreator
    constructor(
      @JsonProperty("label") val label: String?,
      @JsonProperty("weight") val weight: Long,
    )

  private val entryOfLong = object : TypeRef<Map.Entry<String, Long>>() {}.type
  private val entryOfScore = object : TypeRef<Map.Entry<String, Score>>() {}.type

  @Test
  @DisplayName("Should decode a dict element's two-item array into a Map.Entry")
  fun shouldDecodeEntry() {
    val entry = ArgValues.decode(listOf("size", 5L), entryOfLong) as Map.Entry<*, *>

    assertEquals("size", entry.key)
    assertEquals(5L, entry.value)
    assertEquals(java.util.Map.entry("size", 5L), entry)
  }

  @Test
  @DisplayName("Should decode the value of an entry into its declared type, a number and an object included")
  fun shouldDecodeEntryValue() {
    val asDouble = ArgValues.decode(listOf("ratio", 2L), object : TypeRef<Map.Entry<String, Double>>() {}.type) as Map.Entry<*, *>
    val asObject = ArgValues.decode(listOf("a", mapOf("name" to "x", "points" to 3L)), entryOfScore) as Map.Entry<*, *>

    assertEquals(2.0, asDouble.value)
    assertEquals(Score("x", 3L), asObject.value)
  }

  @Test
  @DisplayName("Should keep a null value as the entry's value, which Map.entry would refuse")
  fun shouldDecodeEntryWithNullValue() {
    val entry = ArgValues.decode(listOf("size", null), entryOfLong) as Map.Entry<*, *>

    assertEquals("size", entry.key)
    assertNull(entry.value)
  }

  @Test
  @DisplayName("Should decode an entry declared raw with untyped parts")
  fun shouldDecodeRawEntry() {
    val entry = ArgValues.decode(listOf("size", 5L), Map.Entry::class.java) as Map.Entry<*, *>

    assertEquals("size", entry.key)
    assertEquals(5L, entry.value)
  }

  @Test
  @DisplayName("Should refuse an element that is not a two-item array, naming what a dict element is")
  fun shouldRefuseWhatIsNotAPair() {
    for (bad in listOf<Any?>(listOf("size"), listOf("size", 1L, 2L), emptyList<Any?>(), mapOf("size" to 1L), "size", 5L)) {
      val error = assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(bad, entryOfLong) }

      assertTrue(
        error.message!!.contains("a dict element of a mapped task is a [key, value] array"),
        "$bad -> ${error.message}",
      )
    }
  }

  @Test
  @DisplayName("Should refuse a value that does not fit the entry's value type")
  fun shouldRefuseValueOfTheWrongType() {
    assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(listOf("size", "five"), entryOfLong) }
  }

  @Test
  @DisplayName("Should decode a zip element's array as a List of Object, a null part and each number kind included")
  fun shouldDecodeZipElement() {
    val parts = ArgValues.decode(listOf(1L, 2.5, "x", null), object : TypeRef<List<Any?>>() {}.type)

    assertEquals(listOf(1L, 2.5, "x", null), parts)
  }

  @Test
  @DisplayName("Should decode a zip element into a List of Number, widening nothing")
  fun shouldDecodeZipElementOfNumbers() {
    val parts = ArgValues.decode(listOf(1L, 2.5), object : TypeRef<List<Number>>() {}.type)

    assertEquals(listOf<Number>(1L, 2.5), parts)
  }

  @Test
  @DisplayName("Should fail an instance whose object leaves out a key its constructor needs")
  fun shouldFailOnMissingKey() {
    val error =
      assertThrows(IllegalArgumentException::class.java) { ArgValues.decodeObject(mapOf("name" to "x"), Score::class.java) }

    assertTrue(error.message!!.contains("points"), error.message)
    // Decoding any other argument is as lenient as before: a missing key is zero.
    assertEquals(Score("x", 0L), ArgValues.decode(mapOf("name" to "x"), Score::class.java))
  }

  @Test
  @DisplayName("Should fail an instance whose object leaves out a key of a reference type, which reads as null elsewhere")
  fun shouldFailOnMissingReferenceKey() {
    val error =
      assertThrows(IllegalArgumentException::class.java) { ArgValues.decodeObject(mapOf("weight" to 1L), Tag::class.java) }

    assertTrue(error.message!!.contains("label"), error.message)
    assertNull((ArgValues.decode(mapOf("weight" to 1L), Tag::class.java) as Tag).label)
  }

  @Test
  @DisplayName("Should fail an instance whose object has null for a primitive field")
  fun shouldFailOnNullForPrimitive() {
    val error =
      assertThrows(IllegalArgumentException::class.java) {
        ArgValues.decodeObject(mapOf("name" to "x", "points" to null), Score::class.java)
      }

    assertTrue(error.message!!.contains("points"), error.message)
    assertEquals(Score("x", 0L), ArgValues.decode(mapOf("name" to "x", "points" to null), Score::class.java))
  }

  @Test
  @DisplayName("Should decode a complete object, and still fail one that carries a key nothing claims")
  fun shouldDecodeCompleteObject() {
    assertEquals(Score("x", 3L), ArgValues.decodeObject(mapOf("name" to "x", "points" to 3L), Score::class.java))
    assertThrows(IllegalArgumentException::class.java) {
      ArgValues.decodeObject(mapOf("name" to "x", "points" to 3L, "extra" to 1L), Score::class.java)
    }
  }

  @Test
  @DisplayName("Should apply the same rule to an object nested in an entry or a list")
  fun shouldApplyRuleToNestedObjects() {
    val error =
      assertThrows(IllegalArgumentException::class.java) {
        ArgValues.decodeObject(listOf("a", mapOf("name" to "x")), entryOfScore)
      }
    assertTrue(error.message!!.contains("points"), error.message)
    assertEquals(
      java.util.Map.entry("a", Score("x", 1L)),
      ArgValues.decodeObject(listOf("a", mapOf("name" to "x", "points" to 1L)), entryOfScore),
    )
  }

  @Test
  @DisplayName("Should fail loudly when a number does not fit the integer type it is read into")
  fun shouldRefuseNarrowingThatLosesTheValue() {
    val cases =
      listOf(
        4294967297L to Integer::class.java,
        70000L to java.lang.Short::class.java,
        300L to java.lang.Byte::class.java,
        -129L to java.lang.Byte::class.java,
      )
    for ((value, type) in cases) {
      val error = assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(value, type) }
      assertEquals("The number $value does not fit ${type.simpleName}", error.message, "$value into ${type.simpleName}")
      assertThrows(IllegalArgumentException::class.java) { ArgValues.decodeObject(value, type) }
    }
    assertThrows(IllegalArgumentException::class.java) {
      ArgValues.decode(
        java.math.BigInteger.TWO
          .pow(70),
        java.lang.Long::class.java,
      )
    }
    assertEquals(2147483647, ArgValues.decode(2147483647L, Integer::class.java))
    assertEquals((-128).toByte(), ArgValues.decode(-128L, java.lang.Byte::class.java))
    assertEquals(7L, ArgValues.decode(7, java.lang.Long::class.java))
  }

  @Test
  @DisplayName("Should refuse lossy coercion in an object an instance receives: a fraction into a long, a string into a long")
  fun shouldRefuseLossyCoercion() {
    val long = java.lang.Long::class.java
    for (value in listOf(1.9, "7", 1.0e3)) {
      assertThrows(IllegalArgumentException::class.java) { ArgValues.decodeObject(value, long) }
      assertThrows(
        IllegalArgumentException::class.java,
      ) { ArgValues.decodeObject(mapOf("name" to "x", "points" to value), Score::class.java) }
    }
    assertEquals(
      "The number 5.0 is a float, which cannot be read into Long",
      assertThrows(IllegalArgumentException::class.java) { ArgValues.decodeObject(5.0, long) }.message,
    )
    for (type in listOf(java.math.BigInteger::class.java, java.util.concurrent.atomic.AtomicLong::class.java)) {
      assertThrows(IllegalArgumentException::class.java) { ArgValues.decodeObject(2.0, type) }
    }
    // A BigDecimal holds a fraction, so a float reaches it as one does a double.
    assertEquals(java.math.BigDecimal("2.5"), ArgValues.decodeObject(2.5, java.math.BigDecimal::class.java))
    // The lenient decode of every other argument keeps reading them as before.
    assertEquals(Score("x", 7L), ArgValues.decode(mapOf("name" to "x", "points" to "7"), Score::class.java))
    assertEquals(Score("x", 1L), ArgValues.decode(mapOf("name" to "x", "points" to 1.9), Score::class.java))
    assertEquals(7L, ArgValues.decodeObject(7L, long))
  }
}
