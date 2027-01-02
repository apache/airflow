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

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.annotation.JsonProperty
import com.fasterxml.jackson.core.JsonGenerator
import com.fasterxml.jackson.databind.BeanDescription
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.JsonSerializer
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializationConfig
import com.fasterxml.jackson.databind.SerializationFeature
import com.fasterxml.jackson.databind.SerializerProvider
import com.fasterxml.jackson.databind.jsontype.TypeSerializer
import com.fasterxml.jackson.databind.module.SimpleModule
import com.fasterxml.jackson.databind.ser.BeanSerializerModifier
import com.fasterxml.jackson.databind.ser.impl.UnknownSerializer
import com.fasterxml.jackson.databind.ser.std.BeanSerializerBase
import com.fasterxml.jackson.databind.ser.std.StdSerializer
import com.fasterxml.jackson.databind.util.StdDateFormat
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import org.apache.airflow.sdk.execution.comm.Discriminator
import org.apache.airflow.sdk.execution.comm.GetXComSequenceSlice
import org.apache.airflow.sdk.execution.comm.PutVariable
import org.apache.airflow.sdk.execution.comm.SetTaskStateStore
import org.apache.airflow.sdk.execution.comm.SetXCom
import org.apache.airflow.sdk.internal.registerDiscoveredModules
import org.msgpack.core.MessagePack
import org.msgpack.core.MessageUnpacker
import org.msgpack.core.buffer.ArrayBufferInput
import org.msgpack.core.buffer.MessageBuffer
import org.msgpack.core.buffer.MessageBufferInput

data class RawFrame(
  val id: Int,
  val rawBody: Any?,
  val rawError: Any?,
)

/**
 * jsonschema2pojo stamps every model with `@JsonInclude(NON_NULL)`, so
 * Jackson drops null fields from the wire map. The supervisor requires these
 * fields to be present. When one is missing it fails validation, logs the
 * frame and never replies, so the caller blocks forever.
 */
private val REQUIRED_NULLABLE_REQUESTS =
  setOf(PutVariable::class.java, SetTaskStateStore::class.java, SetXCom::class.java, GetXComSequenceSlice::class.java)

@JsonInclude(JsonInclude.Include.ALWAYS)
private abstract class KeepNullFields

object Frame {
  internal const val MAX_FRAME_LENGTH = 0xFFFF_FFFFL

  private val mapper =
    ObjectMapper().apply {
      configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
      disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      registerModule(JavaTimeModule())
      registerModule(TimestampToJavaOffsetDateTimeModule())
      setDateFormat(StdDateFormat().withColonInTimeZone(true))
      REQUIRED_NULLABLE_REQUESTS.forEach { addMixIn(it, KeepNullFields::class.java) }
    }

  /**
   * Encodes values that task code hands to Airflow, using every Jackson module
   * on the classpath and rejecting objects that have no properties to encode.
   */
  private val userValueMapper: ObjectMapper by lazy {
    mapper.copy().apply {
      registerModule(SimpleModule().setSerializerModifier(RejectEmptyBeans))
      registerDiscoveredModules()
    }
  }

  /**
   * Converts a user value into JSON-shaped data (maps, lists, strings, numbers,
   * booleans, null) with [valueMapper].
   *
   * The value is written as the property of a [UserValue], declared as an
   * Object, as [SetXCom] declares it. Written as the root value instead,
   * Jackson would add a type id to a class annotated with `@JsonTypeInfo`.
   *
   * The tree is read back with [mapper], which has no discovered modules:
   * jackson-module-scala replaces untyped deserialization with Scala
   * collections, which [packAny] cannot send.
   *
   * @throws IllegalArgumentException if [value] is or contains an object with no
   *   properties to encode, or a byte array.
   */
  internal fun encodeUserValue(
    value: Any?,
    valueMapper: ObjectMapper,
  ): Any? =
    value?.let {
      mapper.treeToValue(valueMapper.valueToTree<JsonNode>(UserValue(it)).get("value"), Any::class.java)
    }

  fun encodeRequest(
    id: Int,
    body: Any,
  ): List<MessageBuffer> = encodeFrame(id, body)

  /**
   * Decode the structural envelope of a frame, streaming the payload from
   * [input] so a large frame never has to be held in one contiguous array.
   */
  fun decodeRaw(input: MessageBufferInput): RawFrame = MessagePack.newDefaultUnpacker(input).use { decodeRawFrom(it) }

  private fun decodeRawFrom(unpacker: MessageUnpacker): RawFrame {
    val headerSize = unpacker.unpackArrayHeader()
    check(headerSize >= 1) { "Unexpected Task SDK frame arity $headerSize" }

    val id = unpacker.unpackInt()
    val rawBody = if (headerSize >= 2) unpacker.unpackAny() else null
    val rawError = if (headerSize >= 3) unpacker.unpackAny() else null

    return RawFrame(id, rawBody, rawError)
  }

  fun decodeBody(raw: RawFrame): Any? = decodeMessage(raw.rawError) ?: decodeMessage(raw.rawBody)

  fun decode(input: MessageBufferInput): IncomingFrame {
    val raw = decodeRaw(input)
    return IncomingFrame(raw.id, decodeBody(raw))
  }

  fun decode(bytes: ByteArray): IncomingFrame = decode(ArrayBufferInput(bytes))

  fun lengthPrefix(length: UInt) =
    byteArrayOf(
      (length shr 24).toByte(),
      (length shr 16).toByte(),
      (length shr 8).toByte(),
      length.toByte(),
    )

  fun payloadLength(buffers: List<MessageBuffer>): UInt {
    val total = buffers.sumOf { it.size().toLong() }
    require(total <= MAX_FRAME_LENGTH) {
      "Frame payload $total bytes exceeds protocol maximum $MAX_FRAME_LENGTH"
    }
    return total.toUInt()
  }

  fun parseLengthPrefix(prefix: ByteArray): UInt {
    check(prefix.size == 4) { "Need 4 prefix bytes" }
    return prefix.fold(0u) { acc, byte -> (acc shl 8) or (byte.toUInt() and 0xffu) }
  }

  private fun encodeFrame(
    id: Int,
    body: Any?,
  ): List<MessageBuffer> {
    val packer = MessagePack.newDefaultBufferPacker()
    packer.packArrayHeader(2)
    packer.packInt(id)
    packer.packAny(body?.let(::toBody))
    packer.close()
    return packer.toBufferList()
  }

  private fun decodeMessage(raw: Any?): Any? {
    val body = raw as? Map<*, *> ?: return raw
    return mapper.convertValue(body, Discriminator.discriminate(body) ?: return raw)
  }

  @Suppress("UNCHECKED_CAST")
  private fun toBody(value: Any): Map<String, Any?> {
    if (value is Map<*, *>) return value as Map<String, Any?>
    // Encode the user value first, so [mapper] never sees the raw object.
    when (value) {
      is SetXCom -> value.value = encodeUserValue(value.value, userValueMapper)
      is SetTaskStateStore -> value.value = encodeUserValue(value.value, userValueMapper)
    }
    return mapper.convertValue(value, MutableMap::class.java) as MutableMap<String, Any?>
  }
}

/** Holds a user value in a property declared as an Object. See [Frame.encodeUserValue]. */
private class UserValue(
  @get:JsonProperty("value") val value: Any,
)

private object RejectEmptyBeans : BeanSerializerModifier() {
  override fun modifySerializer(
    config: SerializationConfig,
    beanDesc: BeanDescription,
    serializer: JsonSerializer<*>,
  ): JsonSerializer<*> {
    val empty =
      serializer is UnknownSerializer ||
        (serializer is BeanSerializerBase && !serializer.properties().hasNext() && beanDesc.findAnyGetter() == null)
    return if (empty) EmptyBeanSerializer(beanDesc.beanClass) else serializer
  }
}

private class EmptyBeanSerializer(
  private val type: Class<*>,
) : StdSerializer<Any>(Any::class.java) {
  override fun serialize(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
  ) {
    provider.reportBadDefinition<Unit>(
      type,
      "Cannot send ${type.name} to Airflow: Jackson finds no properties to encode, so it would be stored as {}. " +
        "Convert it to a java.util.Map, a java.util.List or a JSON scalar, or add a Jackson module for the type " +
        "to the bundle (jackson-module-scala for Scala collections, Option and case classes).",
    )
  }

  // Jackson calls this instead of serialize when the field holding the value declares a type with
  // @JsonTypeInfo; the default fails with "Type id handling not implemented", which hides the
  // message above.
  override fun serializeWithType(
    value: Any,
    gen: JsonGenerator,
    provider: SerializerProvider,
    typeSer: TypeSerializer,
  ) = serialize(value, gen, provider)
}

private fun Discriminator.discriminate(body: Map<*, *>): Class<*>? {
  val name = body["type"] as? String ?: return null
  return types[name] ?: error("Unsupported supervisor message type: $name")
}
