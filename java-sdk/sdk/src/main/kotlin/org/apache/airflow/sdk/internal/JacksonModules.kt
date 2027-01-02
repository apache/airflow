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

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.core.JsonToken
import com.fasterxml.jackson.databind.BeanDescription
import com.fasterxml.jackson.databind.BeanProperty
import com.fasterxml.jackson.databind.DeserializationConfig
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.JavaType
import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.KeyDeserializer
import com.fasterxml.jackson.databind.Module
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.deser.BeanDeserializerModifier
import com.fasterxml.jackson.databind.deser.Deserializers
import com.fasterxml.jackson.databind.deser.std.ContainerDeserializerBase
import com.fasterxml.jackson.databind.deser.std.DelegatingDeserializer
import com.fasterxml.jackson.databind.deser.std.MapEntryDeserializer
import com.fasterxml.jackson.databind.deser.std.StdDeserializer
import com.fasterxml.jackson.databind.deser.std.UntypedObjectDeserializer
import com.fasterxml.jackson.databind.jsontype.TypeDeserializer
import com.fasterxml.jackson.databind.module.SimpleModule
import com.fasterxml.jackson.databind.type.ArrayType
import com.fasterxml.jackson.databind.util.TokenBuffer
import org.apache.airflow.sdk.execution.Logger
import java.util.AbstractMap
import java.util.ServiceConfigurationError
import java.util.ServiceLoader

private val logger = Logger("org.apache.airflow.sdk.internal.JacksonModules")

/**
 * How many providers in a row may fail before discovery stops. [ServiceLoader]
 * only makes a best effort to move past a provider that fails, so this keeps a
 * provider that fails on every call from looping forever.
 */
internal const val MAX_CONSECUTIVE_PROVIDER_FAILURES = 10

/**
 * Registers every Jackson module that [providers] yields, by default each one
 * on the classpath, found as [ObjectMapper.findModules] finds them.
 *
 * A provider that cannot be loaded, and a module that fails to register, such
 * as one built for a different Jackson version, is skipped with a warning, and
 * the rest still register. [ObjectMapper.findModules] would instead stop at the
 * first provider that fails, losing every module after it.
 *
 * A value declared as `Object` still reads as it does without modules: a JSON
 * object becomes a `java.util.Map` and an array a `java.util.List`. Some modules
 * change that, such as `jackson-module-scala`, which builds Scala collections, so
 * Java code that casts the value to a `Map` or `List` would fail. Registering
 * [JavaUntypedValues] after the discovered modules takes that back.
 */
internal fun ObjectMapper.registerDiscoveredModules(
  providers: () -> Iterator<Module> = { ServiceLoader.load(Module::class.java).iterator() },
): ObjectMapper {
  val modules =
    try {
      providers()
    } catch (e: Throwable) {
      rethrowIfFatal(e)
      logger.warning("Skipping Jackson module discovery, which failed to start", mapOf("error" to e.toString()))
      return this
    }
  var consecutiveFailures = 0
  while (consecutiveFailures < MAX_CONSECUTIVE_PROVIDER_FAILURES) {
    val module =
      try {
        if (!modules.hasNext()) break
        modules.next()
      } catch (e: Throwable) {
        rethrowIfFatal(e)
        consecutiveFailures++
        logger.warning("Skipping a Jackson module provider that failed to load", mapOf("error" to e.toString()))
        continue
      }
    consecutiveFailures = 0
    try {
      // A module that fails partway through setup keeps whatever it added before failing, so it
      // is tried on a copy first and only registered here once that succeeds.
      copy().registerModule(module)
      registerModule(module)
    } catch (e: Throwable) {
      rethrowIfFatal(e)
      // The module's own getModuleName() may fail too, so name it by its class.
      logger.warning(
        "Skipping a Jackson module that failed to register",
        mapOf("module" to module.javaClass.name, "error" to e.toString()),
      )
    }
  }
  if (consecutiveFailures >= MAX_CONSECUTIVE_PROVIDER_FAILURES) {
    logger.warning(
      "Stopped Jackson module discovery after repeated provider failures",
      mapOf("failures" to consecutiveFailures),
    )
  }
  // Jackson asks the module registered last first, so this one wins.
  registerModule(JavaUntypedValues())
  return this
}

/**
 * Reads a value declared as `Object` with Jackson's own deserializer, so that a
 * JSON object becomes a `java.util.Map` and an array a `java.util.List` whatever
 * other modules are registered.
 */
internal class JavaUntypedValues : SimpleModule(JavaUntypedValues::class.java.name) {
  override fun setupModule(context: SetupContext) {
    super.setupModule(context)
    context.addDeserializers(
      object : Deserializers.Base() {
        // Jackson's default for Object. A new one for each lookup, because it keeps
        // state once resolved. Null list and map types mean java.util collections.
        override fun findBeanDeserializer(
          type: JavaType,
          config: DeserializationConfig,
          beanDesc: BeanDescription,
        ): JsonDeserializer<*>? = if (type.rawClass == Any::class.java) UntypedObjectDeserializer(null, null) else null
      },
    )
  }
}

/**
 * Reads a dict element of a mapped task into a [Map.Entry] too. Airflow hands a dict's items to the task as
 * `[key, value]` arrays, which Jackson's own deserializer does not read; an object with one key, as Jackson writes an
 * entry, is still read by Jackson's own deserializer, with its key, value and date settings.
 *
 * The entry read from an array is immutable and may hold a `null` value, as a dict's item can, which [Map.entry]
 * refuses. Its `equals` and `hashCode` are the ones every [Map.Entry] shares, so it equals `Map.entry(key, value)`.
 */
internal class MapEntryValues : SimpleModule(MapEntryValues::class.java.name) {
  init {
    setDeserializerModifier(
      object : BeanDeserializerModifier() {
        override fun modifyDeserializer(
          config: DeserializationConfig,
          beanDesc: BeanDescription,
          deserializer: JsonDeserializer<*>,
        ): JsonDeserializer<*> = if (deserializer is MapEntryDeserializer) EntryOrPair(deserializer, beanDesc.type) else deserializer
      },
    )
  }

  override fun setupModule(context: SetupContext) {
    super.setupModule(context)
    // Jackson's own deserializer refuses a raw Map.Entry before any modifier sees it.
    context.addDeserializers(
      object : Deserializers.Base() {
        override fun findBeanDeserializer(
          type: JavaType,
          config: DeserializationConfig,
          beanDesc: BeanDescription,
        ): JsonDeserializer<*>? = if (type.rawClass == Map.Entry::class.java && type.containedTypeCount() < 2) RawEntry(type) else null
      },
    )
  }
}

/**
 * Jackson's own [Map.Entry] deserializer, with a `[key, value]` array read beside it. The array's key and value are
 * read with what the field gives the object form, such as a `@JsonFormat` time zone, so both forms read alike. Any
 * other value, a one-item array that `UNWRAP_SINGLE_VALUE_ARRAYS` unwraps included, goes to Jackson's deserializer.
 */
private class EntryOrPair(
  delegate: JsonDeserializer<*>,
  private val type: JavaType,
  private val keyReader: KeyDeserializer? = null,
  private val valueReader: JsonDeserializer<Any?>? = null,
  private val valueTypeReader: TypeDeserializer? = null,
) : DelegatingDeserializer(delegate) {
  override fun newDelegatingInstance(newDelegatee: JsonDeserializer<*>): JsonDeserializer<*> =
    EntryOrPair(newDelegatee, type, keyReader, valueReader, valueTypeReader)

  @Suppress("UNCHECKED_CAST")
  override fun createContextual(
    ctxt: DeserializationContext,
    property: BeanProperty?,
  ): JsonDeserializer<*> {
    val contextual = (super.createContextual(ctxt, property) as EntryOrPair).delegatee
    val valueType = type.containedTypeOrUnknown(1)
    // As Jackson's entry deserializer finds its own, so the two forms read the key and value alike.
    return EntryOrPair(
      contextual,
      type,
      ctxt.findKeyDeserializer(type.containedTypeOrUnknown(0), property),
      ((contextual as? ContainerDeserializerBase<*>)?.contentDeserializer ?: ctxt.findContextualValueDeserializer(valueType, property))
        as JsonDeserializer<Any?>,
      ctxt.factory.findTypeDeserializer(ctxt.config, valueType)?.forProperty(property),
    )
  }

  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Any? {
    if (p.currentToken != JsonToken.START_ARRAY) return super.deserialize(p, ctxt)
    val buffer = ctxt.bufferAsCopyOfValue(p)
    val pair = buffer.asParserOnFirstToken().use { countItems(it) == 2 }
    return buffer.asParserOnFirstToken().use { if (pair) readPair(it, ctxt) else super.deserialize(it, ctxt) }
  }

  private fun countItems(p: JsonParser): Int {
    var items = 0
    while (p.nextToken() != JsonToken.END_ARRAY) {
      items++
      p.skipChildren()
    }
    return items
  }

  private fun readPair(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Map.Entry<*, *> {
    p.nextToken()
    val keyType = type.containedTypeOrUnknown(0)
    // A dict's key is a string in JSON, so it is read as a map's key is, "42" into an Integer included.
    val key =
      when {
        p.currentToken == JsonToken.VALUE_NULL -> null
        p.currentToken.isScalarValue -> (keyReader ?: ctxt.findKeyDeserializer(keyType, null)).deserializeKey(p.text, ctxt)
        else -> ctxt.readValue<Any?>(p, keyType)
      }
    p.nextToken()
    val reader = valueReader
    val value =
      when {
        reader == null -> readEntryPart(p, ctxt, type.containedTypeOrUnknown(1))
        p.currentToken == JsonToken.VALUE_NULL -> reader.getNullValue(ctxt)
        valueTypeReader != null -> reader.deserializeWithType(p, ctxt, valueTypeReader)
        else -> reader.deserialize(p, ctxt)
      }
    p.nextToken()
    return AbstractMap.SimpleImmutableEntry(key, value)
  }
}

/** A raw `Map.Entry`, whose key and value are read untyped, from either form. */
private class RawEntry(
  private val type: JavaType,
) : StdDeserializer<Map.Entry<*, *>>(type) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Map.Entry<*, *> =
    when (p.currentToken) {
      JsonToken.START_OBJECT, JsonToken.FIELD_NAME -> {
        val key =
          (if (p.currentToken == JsonToken.START_OBJECT) p.nextFieldName() else p.currentName)
            ?: refuseEntry<String>(ctxt, this, "an empty object")
        p.nextToken()
        val value = readEntryPart(p, ctxt, type.containedTypeOrUnknown(1))
        if (p.nextToken() != JsonToken.END_OBJECT) refuseEntry<Unit>(ctxt, this, "an object with more than one key")
        AbstractMap.SimpleImmutableEntry(key, value)
      }
      JsonToken.START_ARRAY -> readEntryPair(p, ctxt, this, type)
      else -> refuseEntry(ctxt, this, "a ${p.currentToken}")
    }
}

private fun readEntryPair(
  p: JsonParser,
  ctxt: DeserializationContext,
  owner: JsonDeserializer<*>,
  type: JavaType,
): Map.Entry<*, *> {
  if (p.nextToken() == JsonToken.END_ARRAY) refuseEntry<Unit>(ctxt, owner, "an empty array")
  val keyType = type.containedTypeOrUnknown(0)
  // A dict's key is a string in JSON, so it is read as a map's key is, "42" into an Integer included.
  val key =
    if (p.currentToken == JsonToken.VALUE_STRING) {
      ctxt.findKeyDeserializer(keyType, null).deserializeKey(p.text, ctxt)
    } else {
      readEntryPart(p, ctxt, keyType)
    }
  if (p.nextToken() == JsonToken.END_ARRAY) refuseEntry<Unit>(ctxt, owner, "an array of one item")
  val value = readEntryPart(p, ctxt, type.containedTypeOrUnknown(1))
  if (p.nextToken() != JsonToken.END_ARRAY) refuseEntry<Unit>(ctxt, owner, "an array of more than two items")
  return AbstractMap.SimpleImmutableEntry(key, value)
}

private fun readEntryPart(
  p: JsonParser,
  ctxt: DeserializationContext,
  partType: JavaType,
): Any? = if (p.currentToken == JsonToken.VALUE_NULL) null else ctxt.readValue<Any?>(p, partType)

private fun <T> refuseEntry(
  ctxt: DeserializationContext,
  owner: JsonDeserializer<*>,
  what: String,
): T = ctxt.reportInputMismatch(owner, "Cannot read a Map.Entry from $what: it is a [key, value] array, or an object with one key")

/**
 * @suppress
 *
 * Refuses a number that the type it is read into cannot hold, where Jackson's own deserializers would wrap 128 into
 * a `byte` as -128, saturate 2^63 read from a float into a `long`, or read 1e100 into a `float` as infinity. Jackson's
 * deserializer still reads the value, with every setting the bundle gave it, such as `@JsonSetter(contentNulls = ...)`
 * or `ACCEPT_SINGLE_VALUE_AS_ARRAY`; the range of the number it was given is checked first. A deserializer a bundle
 * registers for one of these types is left as it is, since it decides what a number means.
 */
internal class NumberRangeValues : SimpleModule(NumberRangeValues::class.java.name) {
  init {
    setDeserializerModifier(
      object : BeanDeserializerModifier() {
        override fun modifyDeserializer(
          config: DeserializationConfig,
          beanDesc: BeanDescription,
          deserializer: JsonDeserializer<*>,
        ): JsonDeserializer<*> {
          val range = NumberRange.of(beanDesc.type.rawClass)
          return if (range != null && isJacksons(deserializer)) ScalarInRange(deserializer, range) else deserializer
        }

        override fun modifyArrayDeserializer(
          config: DeserializationConfig,
          valueType: ArrayType,
          beanDesc: BeanDescription,
          deserializer: JsonDeserializer<*>,
        ): JsonDeserializer<*> {
          // A boxed array, such as Byte[], reads each element through the scalar check already.
          val range = NumberRange.of(valueType.contentType.rawClass)?.takeIf { valueType.contentType.isPrimitive }
          return if (range != null && isJacksons(deserializer)) ArrayInRange(deserializer, range) else deserializer
        }
      },
    )
  }
}

private fun isJacksons(deserializer: JsonDeserializer<*>): Boolean =
  deserializer.javaClass.name.startsWith("com.fasterxml.jackson.databind.")

/** -2^63 is a long and 2^63 is not; both are exact doubles, so the bounds compare without rounding. */
private const val TWO_TO_63 = 9.223372036854775808E18

/** The numbers a type holds, checked on the number token a value is read from. */
private enum class NumberRange(
  private val typeName: String,
) {
  BYTE("Byte") {
    override fun fits(p: JsonParser) =
      if (p.currentToken == JsonToken.VALUE_NUMBER_INT) {
        p.bigIntegerValue.bitLength() < 8
      } else {
        p.doubleValue.let { it.isFinite() && it > -129.0 && it < 128.0 }
      }
  },
  INT("Integer") {
    override fun fits(p: JsonParser) =
      if (p.currentToken == JsonToken.VALUE_NUMBER_INT) {
        p.bigIntegerValue.bitLength() < 32
      } else {
        p.doubleValue.let { it.isFinite() && it > -2147483649.0 && it < 2147483648.0 }
      }
  },
  LONG("Long") {
    override fun fits(p: JsonParser) =
      if (p.currentToken == JsonToken.VALUE_NUMBER_INT) {
        p.bigIntegerValue.bitLength() < 64
      } else {
        p.doubleValue.let { it >= -TWO_TO_63 && it < TWO_TO_63 }
      }
  },
  FLOAT("Float") {
    // A finite number too large for a float would read as infinity; a number that was infinite already stays so. A
    // number too large even for a double, such as 10^400, reads as an infinite double too, but its text is finite.
    override fun fits(p: JsonParser) =
      p.doubleValue.let { number ->
        if (number.isFinite()) {
          !number.toFloat().isInfinite()
        } else {
          p.currentToken == JsonToken.VALUE_NUMBER_FLOAT && p.text.toBigDecimalOrNull() == null
        }
      }
  }, ;

  abstract fun fits(p: JsonParser): Boolean

  /** Refuses the number token [p] is on if it does not fit, and lets any other token through. */
  fun check(
    p: JsonParser,
    ctxt: DeserializationContext,
    deserializer: JsonDeserializer<*>,
  ) {
    if (p.currentToken.isNumeric &&
      !fits(p)
    ) {
      ctxt.reportInputMismatch<Unit>(deserializer, "The number ${p.numberValue} does not fit $typeName")
    }
  }

  companion object {
    fun of(type: Class<*>): NumberRange? =
      when (type) {
        java.lang.Byte.TYPE, java.lang.Byte::class.java -> BYTE
        java.util.concurrent.atomic.AtomicInteger::class.java -> INT
        java.lang.Long.TYPE, java.lang.Long::class.java, java.util.concurrent.atomic.AtomicLong::class.java -> LONG
        java.lang.Float.TYPE, java.lang.Float::class.java -> FLOAT
        else -> null
      }
  }
}

/** Jackson's own deserializer of a number type, reading only a number that fits [range]. */
private class ScalarInRange(
  delegate: JsonDeserializer<*>,
  private val range: NumberRange,
) : DelegatingDeserializer(delegate) {
  override fun newDelegatingInstance(newDelegatee: JsonDeserializer<*>): JsonDeserializer<*> = ScalarInRange(newDelegatee, range)

  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Any? {
    range.check(p, ctxt, this)
    return super.deserialize(p, ctxt)
  }
}

/** Jackson's own deserializer of a primitive array, reading only numbers that fit [range]. */
private class ArrayInRange(
  delegate: JsonDeserializer<*>,
  private val range: NumberRange,
) : DelegatingDeserializer(delegate) {
  override fun newDelegatingInstance(newDelegatee: JsonDeserializer<*>): JsonDeserializer<*> = ArrayInRange(newDelegatee, range)

  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Any? = checked(p, ctxt).asParserOnFirstToken().use { super.deserialize(it, ctxt) }

  /** What `@JsonMerge` reads into an array a field already holds. */
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
    intoValue: Any?,
  ): Any? = checked(p, ctxt).asParserOnFirstToken().use { super.deserialize(it, ctxt, intoValue) }

  /**
   * A copy of the value [p] is on, with every number in it checked, so that Jackson's deserializer then reads the
   * copy, a single number or a base64 string included, exactly as it would have read the value.
   */
  private fun checked(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): TokenBuffer {
    val buffer = ctxt.bufferAsCopyOfValue(p)
    buffer.asParser(p.codec).use { scan ->
      while (scan.nextToken() != null) range.check(scan, ctxt, this)
    }
    return buffer
  }
}

/**
 * Lets through what a broken module can throw: any [Exception], a
 * [LinkageError] such as [NoClassDefFoundError] for a module built against
 * another Jackson version, and the [ServiceConfigurationError] a provider that
 * fails to load throws. Both of the latter are [Error]s, not [Exception]s.
 * Anything else, such as an [OutOfMemoryError], is rethrown.
 */
private fun rethrowIfFatal(e: Throwable) {
  if (e !is Exception && e !is LinkageError && e !is ServiceConfigurationError) throw e
}
