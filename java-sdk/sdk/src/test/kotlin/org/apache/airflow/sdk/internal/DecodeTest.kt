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

  /** Primitive fields Jackson wraps or overflows on its own: a byte takes up to 255, a float reads 1e100 as infinity. */
  class Small
    @JsonCreator
    constructor(
      @JsonProperty("b") val b: Byte,
      @JsonProperty("f") val f: Float,
    )

  /** Arrays and a long, whose elements and value Jackson reads past their range on its own. */
  class Many
    @JsonCreator
    constructor(
      @JsonProperty("bytes") val bytes: ByteArray?,
      @JsonProperty("floats") val floats: FloatArray?,
      @JsonProperty("boxedBytes") val boxedBytes: Array<Byte>?,
      @JsonProperty("boxedFloats") val boxedFloats: Array<Float>?,
      @JsonProperty("longs") val longs: LongArray?,
      @JsonProperty("count") val count: Long?,
    )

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
  @DisplayName("Should refuse what is not a Map.Entry: a typed one as Jackson does, a raw one naming both forms")
  fun shouldRefuseWhatIsNotAPair() {
    val bad =
      listOf<Any?>(
        listOf("size"),
        listOf("size", 1L, 2L),
        emptyList<Any?>(),
        mapOf("a" to 1L, "b" to 2L),
        emptyMap<String, Any?>(),
        "size",
        5L,
      )
    // What the SDK's mapper did before it read the array form: Jackson's own deserializer, with the bundle's modules.
    val base =
      com.fasterxml.jackson.databind.json.JsonMapper
        .builder()
        .build()
        .registerDiscoveredModules()
    for (value in bad) {
      val error = assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(value, entryOfLong) }
      val expected = assertThrows(IllegalArgumentException::class.java) { base.convertValue<Any?>(value, base.constructType(entryOfLong)) }
      assertEquals(expected.message, error.message, "$value")

      val raw = assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(value, Map.Entry::class.java) }
      assertTrue(raw.message!!.contains("it is a [key, value] array, or an object with one key"), "$value -> ${raw.message}")
    }
  }

  @Test
  @DisplayName("Should read a raw Map.Entry from an object with one key, untyped")
  fun shouldReadARawEntryObject() {
    assertEquals(java.util.Map.entry("size", 5L), ArgValues.decode(mapOf("size" to 5L), Map.Entry::class.java))
  }

  @Test
  @DisplayName("Should unwrap a one-item array into a Map.Entry where the mapper unwraps, as Jackson did")
  fun shouldUnwrapAOneItemArray() {
    fun mapper(withSdk: Boolean) =
      com.fasterxml.jackson.databind.json.JsonMapper
        .builder()
        .enable(com.fasterxml.jackson.databind.DeserializationFeature.UNWRAP_SINGLE_VALUE_ARRAYS)
        .build()
        .also { if (withSdk) it.registerModule(MapEntryValues()) }
    val wrapped = listOf(mapOf("a" to 1L))
    for (withSdk in listOf(false, true)) {
      val mapper = mapper(withSdk)
      assertEquals(java.util.Map.entry("a", 1L), mapper.convertValue<Any?>(wrapped, mapper.constructType(entryOfLong)), "$withSdk")
    }
  }

  @Test
  @DisplayName("Should refuse a long[] inside an array, a float past a double's range, and check a merged array")
  fun shouldCheckNestedMergedAndHugeNumbers() {
    assertThrows(IllegalArgumentException::class.java) {
      ArgValues.decode(listOf(listOf(1L), listOf(9.223372036854775808E18)), Array<LongArray>::class.java)
    }
    assertEquals(
      listOf(1L, 2L),
      (ArgValues.decode(listOf(listOf(1L, 2L)), Array<LongArray>::class.java) as Array<*>)
        .map {
          (it as LongArray).toList()
        }.single(),
    )

    for (huge in listOf<Any>(
      java.math.BigInteger.TEN
        .pow(400),
      java.math.BigDecimal("1e400"),
    )) {
      assertThrows(IllegalArgumentException::class.java, { ArgValues.decode(mapOf("b" to 1L, "f" to huge), Small::class.java) }, "$huge")
      assertThrows(
        IllegalArgumentException::class.java,
        { ArgValues.decodeObject(mapOf("b" to 1L, "f" to huge), Small::class.java) },
        "$huge",
      )
    }

    assertEquals(
      listOf(1L, 2L),
      (ArgValues.decode(mapOf("longs" to listOf(2L)), DecodeFixtures.Merged::class.java) as DecodeFixtures.Merged).longs.toList(),
    )
    assertThrows(IllegalArgumentException::class.java) {
      ArgValues.decode(mapOf("longs" to listOf(9.223372036854775808E18)), DecodeFixtures.Merged::class.java)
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

  @Test
  @DisplayName("Should read a Map.Entry a Java task returned, stored as an object with one key, as well as a dict item")
  fun shouldReadStoredMapEntries() {
    val entry = object : TypeRef<Map.Entry<String, Long>>() {}.type
    val entries = object : TypeRef<List<Map.Entry<String, Long>>>() {}.type
    // Unmapped: what a task that returned Map.entry("k", 1L), or a list of them, stored.
    assertEquals(java.util.Map.entry("k", 1L), ArgValues.decode(mapOf("k" to 1L), entry))
    assertEquals(listOf(java.util.Map.entry("k", 1L)), ArgValues.decode(listOf(mapOf("k" to 1L)), entries))
    // Mapped: an element of such a list, and a dict item of a Python Dag.
    assertEquals(java.util.Map.entry("k", 1L), ArgValues.decodeObject(mapOf("k" to 1L), entry))
    assertEquals(java.util.Map.entry("k", 1L), ArgValues.decodeObject(listOf("k", 1L), entry))
    assertThrows(IllegalArgumentException::class.java) { ArgValues.decodeObject(mapOf("a" to 1L, "b" to 2L), entry) }
    // The key of the object form is a string in JSON, read into the entry's key type in both paths.
    val byNumber = object : TypeRef<Map.Entry<Int, String>>() {}.type
    assertEquals(java.util.Map.entry(42, "x"), ArgValues.decodeObject(mapOf("42" to "x"), byNumber))
    assertEquals(java.util.Map.entry(42, "x"), ArgValues.decode(mapOf("42" to "x"), byNumber))
  }

  @Test
  @DisplayName("Should refuse a byte or a float that does not fit, in an object and as a parameter, rather than wrap it")
  fun shouldRefuseByteAndFloatOutOfRange() {
    val bad = listOf(mapOf("b" to 128L, "f" to 1.0), mapOf("b" to -129L, "f" to 1.0), mapOf("b" to 1L, "f" to 1e100))
    for (value in bad) {
      assertThrows(IllegalArgumentException::class.java, { ArgValues.decode(value, Small::class.java) }, "$value")
      assertThrows(IllegalArgumentException::class.java, { ArgValues.decodeObject(value, Small::class.java) }, "$value")
    }
    // The lenient decode reads a float into a byte, and refuses one past its range too.
    assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(mapOf("b" to 200.0, "f" to 1.0), Small::class.java) }
    assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(1e100, java.lang.Float::class.java) }

    val edges = ArgValues.decodeObject(mapOf("b" to -128L, "f" to Double.POSITIVE_INFINITY), Small::class.java) as Small
    assertEquals((-128).toByte(), edges.b)
    assertEquals(Float.POSITIVE_INFINITY, edges.f)
    assertEquals(127.toByte(), (ArgValues.decode(mapOf("b" to 127L, "f" to 2.5), Small::class.java) as Small).b)
    assertEquals(Float.POSITIVE_INFINITY, ArgValues.decode(Double.POSITIVE_INFINITY, java.lang.Float::class.java))
  }

  @Test
  @DisplayName("Should refuse an array element or a long that does not fit, rather than wrap or saturate it")
  fun shouldRefuseArrayElementsAndLongsOutOfRange() {
    // A complete object, so the strict decode of an instance refuses only the value that does not fit.
    val valid =
      mapOf(
        "bytes" to listOf(1L),
        "floats" to listOf(1.0),
        "boxedBytes" to listOf(1L),
        "boxedFloats" to listOf(1.0),
        "longs" to listOf(1L),
        "count" to 1L,
      )
    ArgValues.decodeObject(valid, Many::class.java)
    val bad =
      listOf(
        "bytes" to listOf(1L, 128L),
        "floats" to listOf(1.0, 1e100),
        "boxedBytes" to listOf(128L),
        "boxedFloats" to listOf(1e100),
        "longs" to listOf(9.223372036854775808E18),
        "count" to 9.223372036854775808E18,
      )
    for ((key, value) in bad) {
      val one = valid + (key to value)
      // The lenient decode of an unmapped task's argument, and the strict one of a mapped instance's element.
      assertThrows(IllegalArgumentException::class.java, { ArgValues.decode(one, Many::class.java) }, key)
      val error = assertThrows(IllegalArgumentException::class.java, { ArgValues.decodeObject(one, Many::class.java) }, key)
      // The range check refuses a value; a float into a long the strict decode refuses before it.
      val refused = listOf("does not fit", "Cannot coerce Floating-point").any { error.message!!.contains(it) }
      assertTrue(refused, "$key: ${error.message}")
    }
    val good =
      ArgValues.decode(
        mapOf("bytes" to listOf(-128L, 127L), "floats" to listOf(2.5), "longs" to listOf(-9.223372036854775808E18), "count" to 7.0),
        Many::class.java,
      ) as Many
    assertEquals(listOf<Byte>(-128, 127), good.bytes!!.toList())
    assertEquals(listOf(2.5f), good.floats!!.toList())
    assertEquals(listOf(Long.MIN_VALUE), good.longs!!.toList())
    assertEquals(7L, good.count)
    // A byte[] still reads from base64, as Jackson writes one.
    assertEquals(listOf<Byte>(1, 2), (ArgValues.decode(mapOf("bytes" to "AQI="), Many::class.java) as Many).bytes!!.toList())
  }

  @Test
  @DisplayName("Should read a null array element as zero for an unmapped task, as 1.0.0 did, and refuse it for an instance")
  fun shouldTreatNullArrayElementsAlike() {
    val types = listOf(IntArray::class.java, LongArray::class.java, ByteArray::class.java, FloatArray::class.java)
    for (type in types) {
      val read = ArgValues.decode(listOf(1L, null), type)
      assertEquals(
        listOf("1", "0"),
        java.lang.reflect.Array.getLength(read).let { n ->
          (0 until n).map { i ->
            java.lang.reflect.Array
              .get(read, i)
              .toString()
              .removeSuffix(".0")
          }
        },
        type.simpleName,
      )
      assertThrows(IllegalArgumentException::class.java, { ArgValues.decodeObject(listOf(1L, null), type) }, type.simpleName)
    }
  }

  @Test
  @DisplayName("Should refuse an atomic number that does not fit, rather than saturate it")
  fun shouldRefuseAtomicNumbersOutOfRange() {
    val atomicLong = java.util.concurrent.atomic.AtomicLong::class.java
    val atomicInt = java.util.concurrent.atomic.AtomicInteger::class.java
    assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(9.223372036854775808E18, atomicLong) }
    assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(2147483648L, atomicInt) }
    assertThrows(IllegalArgumentException::class.java) { ArgValues.decode(5000000000L, atomicInt) }
    assertEquals(7L, (ArgValues.decode(7L, atomicLong) as java.util.concurrent.atomic.AtomicLong).get())
    assertEquals(-3, (ArgValues.decode(-3L, atomicInt) as java.util.concurrent.atomic.AtomicInteger).get())
  }

  @Test
  @DisplayName("Should read a number type with the deserializer a bundle's own module gives it, as the SDK did before")
  fun shouldKeepABundlesNumberDeserializer() {
    // A bundle that counts its Longs in seconds and reads them as milliseconds.
    val seconds =
      com.fasterxml.jackson.databind.module.SimpleModule("seconds").addDeserializer(
        java.lang.Long::class.java,
        object : com.fasterxml.jackson.databind.deser.std.StdDeserializer<java.lang.Long>(java.lang.Long::class.java) {
          override fun deserialize(
            p: com.fasterxml.jackson.core.JsonParser,
            ctxt: com.fasterxml.jackson.databind.DeserializationContext,
          ): java.lang.Long = (p.longValue * 1000) as java.lang.Long
        },
      )
    // As ArgValues builds its mapper: the bundle's modules first, then the SDK's.
    val mapper =
      com.fasterxml.jackson.databind.json.JsonMapper
        .builder()
        .build()
        .registerDiscoveredModules { listOf<com.fasterxml.jackson.databind.Module>(seconds).iterator() }
        .registerModule(MapEntryValues())
        .registerModule(NumberRangeValues())

    assertEquals(12000L, mapper.convertValue(mapOf("millis" to 12L), DecodeFixtures.Timed::class.java).millis)
  }

  @Test
  @DisplayName("Should keep the content-null and single-value settings a bundle gives a primitive array")
  fun shouldKeepArraySettings() {
    val skipped =
      ArgValues.decode(
        mapOf("longs" to listOf(1L, null, 3L), "bytes" to listOf(1L, null), "floats" to listOf(null, 2.5)),
        DecodeFixtures.Skipping::class.java,
      ) as DecodeFixtures.Skipping
    assertEquals(listOf(1L, 3L), skipped.longs.toList())
    assertEquals(listOf<Byte>(1), skipped.bytes.toList())
    assertEquals(listOf(2.5f), skipped.floats.toList())

    assertThrows(IllegalArgumentException::class.java) {
      ArgValues.decode(mapOf("longs" to listOf(1L, null)), DecodeFixtures.Failing::class.java)
    }

    assertEquals(
      listOf(4L),
      (ArgValues.decode(mapOf("longs" to 4L), DecodeFixtures.Single::class.java) as DecodeFixtures.Single).longs.toList(),
    )
    // The range is still checked on what the setting reads.
    assertThrows(
      IllegalArgumentException::class.java,
    ) { ArgValues.decode(mapOf("bytes" to listOf(128L)), DecodeFixtures.Skipping::class.java) }
    assertThrows(IllegalArgumentException::class.java) {
      ArgValues.decode(mapOf("longs" to 9.223372036854775808E18), DecodeFixtures.Single::class.java)
    }
  }

  @Test
  @DisplayName("Should read a Map.Entry stored as an object with Jackson's own deserializer, a date's time zone included")
  fun shouldReadAnEntrysDateWithItsZone() {
    // 08:00 in Los Angeles in January, UTC-8, which read without the field's zone would be 8 hours early.
    val dated =
      ArgValues.decode(
        mapOf("at" to mapOf("t" to "2024-01-01T08:00:00.000")),
        DecodeFixtures.Dated::class.java,
      ) as DecodeFixtures.Dated

    assertEquals("t", dated.at.key)
    assertEquals(java.util.Date.from(java.time.Instant.parse("2024-01-01T16:00:00Z")), dated.at.value)

    // A dict item's [key, value] array reads with the field's zone too.
    val pair =
      ArgValues.decode(
        mapOf("at" to listOf("t", "2024-01-01T08:00:00.000")),
        DecodeFixtures.Dated::class.java,
      ) as DecodeFixtures.Dated
    assertEquals(java.util.Map.entry("t", java.util.Date.from(java.time.Instant.parse("2024-01-01T16:00:00Z"))), pair.at)
  }
}
