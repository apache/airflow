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
import com.fasterxml.jackson.databind.DeserializationConfig
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.JavaType
import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.Module
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.deser.Deserializers
import com.fasterxml.jackson.databind.deser.std.NumberDeserializers
import com.fasterxml.jackson.databind.deser.std.PrimitiveArrayDeserializers
import com.fasterxml.jackson.databind.deser.std.StdDeserializer
import com.fasterxml.jackson.databind.deser.std.UntypedObjectDeserializer
import com.fasterxml.jackson.databind.module.SimpleModule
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
 * Reads a dict element of a mapped task into a [Map.Entry]. Airflow hands a dict's
 * items to the task as `[key, value]` arrays, and Jackson has no deserializer that
 * builds an entry from one.
 *
 * The entry is immutable and may hold a `null` value, as a dict's item can, which
 * [Map.entry] refuses. Its `equals` and `hashCode` are the ones every [Map.Entry]
 * shares, so it equals `Map.entry(key, value)`.
 */
internal class MapEntryValues : SimpleModule(MapEntryValues::class.java.name) {
  override fun setupModule(context: SetupContext) {
    super.setupModule(context)
    context.addDeserializers(
      object : Deserializers.Base() {
        override fun findBeanDeserializer(
          type: JavaType,
          config: DeserializationConfig,
          beanDesc: BeanDescription,
        ): JsonDeserializer<*>? =
          if (type.rawClass == Map.Entry::class.java) MapEntryDeserializer(type.containedType(0), type.containedType(1)) else null
      },
    )
  }
}

/**
 * @suppress
 *
 * Refuses a number that a `byte` or a `float` field cannot hold, where Jackson would otherwise wrap 128 to -128 and
 * read 1e100 as infinity. Every other value goes to Jackson's own deserializer, with its coercion rules.
 */
internal class NumberRangeValues : SimpleModule(NumberRangeValues::class.java.name) {
  init {
    for (type in listOf(java.lang.Byte.TYPE, java.lang.Byte::class.java)) {
      @Suppress("UNCHECKED_CAST")
      addDeserializer(type as Class<Byte>, ByteInRange(NumberDeserializers.find(type, type.name) as JsonDeserializer<Byte>))
    }
    for (type in listOf(java.lang.Float.TYPE, java.lang.Float::class.java)) {
      @Suppress("UNCHECKED_CAST")
      addDeserializer(type as Class<Float>, FloatInRange(NumberDeserializers.find(type, type.name) as JsonDeserializer<Float>))
    }
    for (type in listOf(java.lang.Long.TYPE, java.lang.Long::class.java)) {
      @Suppress("UNCHECKED_CAST")
      addDeserializer(type as Class<Long>, LongInRange(NumberDeserializers.find(type, type.name) as JsonDeserializer<Long>))
    }
    // Jackson reads an atomic number itself, so it is read as the number it holds, through the checks above.
    addDeserializer(
      java.util.concurrent.atomic.AtomicLong::class.java,
      Atomic(java.lang.Long::class.java) {
        java.util.concurrent.atomic
          .AtomicLong(it as Long)
      },
    )
    addDeserializer(
      java.util.concurrent.atomic.AtomicInteger::class.java,
      Atomic(java.lang.Integer::class.java) {
        java.util.concurrent.atomic
          .AtomicInteger(it as Int)
      },
    )
    // Jackson reads the elements of a primitive array itself, so they go through the checks above one by one. A
    // boxed array, such as Byte[], already reads each element with them.
    addDeserializer(
      ByteArray::class.java,
      ElementsInRange(ByteArray::class.java, java.lang.Byte::class.java, 0.toByte()) {
        it
          .map { e ->
            e as Byte
          }.toByteArray()
      },
    )
    addDeserializer(
      FloatArray::class.java,
      ElementsInRange(FloatArray::class.java, java.lang.Float::class.java, 0f) {
        it
          .map { e ->
            e as Float
          }.toFloatArray()
      },
    )
    addDeserializer(
      LongArray::class.java,
      ElementsInRange(LongArray::class.java, java.lang.Long::class.java, 0L) {
        it
          .map { e ->
            e as Long
          }.toLongArray()
      },
    )
  }
}

private class LongInRange(
  private val standard: JsonDeserializer<Long>,
) : StdDeserializer<Long>(Long::class.java) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Long? {
    val value = standard.deserialize(p, ctxt)
    // Where floats are allowed, Jackson saturates 2^63 to the largest long rather than refuse it.
    if (value != null && p.currentToken == JsonToken.VALUE_NUMBER_FLOAT) {
      val number = p.doubleValue
      if (!(number >= -TWO_TO_63 && number < TWO_TO_63)) return ctxt.reportInputMismatch(this, "The number $number does not fit Long")
    }
    return value
  }

  override fun getNullValue(ctxt: DeserializationContext): Long? = standard.getNullValue(ctxt)
}

/** An atomic number, read as the [number] it holds and wrapped by [wrap]. */
private class Atomic<A : Any>(
  private val number: Class<*>,
  private val wrap: (Any) -> A,
) : StdDeserializer<A>(Any::class.java) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): A? = (ctxt.readValue(p, number) as Any?)?.let(wrap)
}

/** -2^63 is a long and 2^63 is not; both are exact doubles, so the bounds compare without rounding. */
private const val TWO_TO_63 = 9.223372036854775808E18

/**
 * A primitive array read element by element through the deserializer of [boxed], which checks each one's range. A
 * null element is [zero], as Jackson reads one into an `int[]`, unless nulls for primitives fail, as they do for a
 * mapped instance.
 */
private class ElementsInRange<A : Any>(
  arrayType: Class<A>,
  private val boxed: Class<*>,
  private val zero: Any,
  private val build: (List<Any>) -> A,
) : StdDeserializer<A>(arrayType) {
  private val standard = PrimitiveArrayDeserializers.forType(arrayType.componentType)

  @Suppress("UNCHECKED_CAST")
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): A {
    // A byte[] also reads from a base64 string, which the standard deserializer handles.
    if (!p.isExpectedStartArrayToken) return standard.deserialize(p, ctxt) as A
    val elements = mutableListOf<Any>()
    while (p.nextToken() != JsonToken.END_ARRAY) {
      val element: Any? = if (p.currentToken == JsonToken.VALUE_NULL) null else ctxt.readValue(p, boxed)
      elements +=
        element ?: if (ctxt.isEnabled(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)) {
          return ctxt.reportInputMismatch(this, "A null cannot be read into ${handledType().simpleName}")
        } else {
          zero
        }
    }
    return build(elements)
  }
}

private class ByteInRange(
  private val standard: JsonDeserializer<Byte>,
) : StdDeserializer<Byte>(Byte::class.java) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Byte? {
    val value = standard.deserialize(p, ctxt)
    // Jackson takes up to 255 and wraps it, from a whole number or, where floats are allowed, from a float.
    if (value != null && p.currentToken.isNumeric && !fitsByte(p)) {
      return ctxt.reportInputMismatch(this, "The number ${p.numberValue} does not fit Byte")
    }
    return value
  }

  private fun fitsByte(p: JsonParser): Boolean =
    if (p.currentToken == JsonToken.VALUE_NUMBER_INT) {
      p.bigIntegerValue.bitLength() < 8
    } else {
      p.doubleValue.let { it.isFinite() && it > -129.0 && it < 128.0 }
    }

  override fun getNullValue(ctxt: DeserializationContext): Byte? = standard.getNullValue(ctxt)
}

private class FloatInRange(
  private val standard: JsonDeserializer<Float>,
) : StdDeserializer<Float>(Float::class.java) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Float? {
    val value = standard.deserialize(p, ctxt)
    // Jackson reads a finite number too large for a float as infinity; a number that was infinite already stays so.
    if (value != null && value.isInfinite() && p.currentToken.isNumeric && !p.doubleValue.isInfinite()) {
      return ctxt.reportInputMismatch(this, "The number ${p.numberValue} does not fit Float")
    }
    return value
  }

  override fun getNullValue(ctxt: DeserializationContext): Float? = standard.getNullValue(ctxt)
}

private class MapEntryDeserializer(
  private val keyType: JavaType?,
  private val valueType: JavaType?,
) : StdDeserializer<Map.Entry<*, *>>(Map.Entry::class.java) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Map.Entry<*, *> {
    val node = p.readValueAsTree<JsonNode>()
    val untyped = ctxt.constructType(Any::class.java)
    // A dict element of a mapped task is a [key, value] array; a Map.Entry a Java task returned is stored as Jackson
    // writes one, an object with one key.
    val (key, valueNode) =
      when {
        node.isArray && node.size() == 2 -> ctxt.readTreeAsValue<Any?>(node[0], keyType ?: untyped) to node[1]
        // A JSON key is a string, so it is read as a map's key is, "42" into an Integer included.
        node.isObject && node.size() == 1 ->
          node.fields().next().let { (name, value) ->
            (if (keyType == null) name else ctxt.findKeyDeserializer(keyType, null).deserializeKey(name, ctxt)) to value
          }
        else ->
          return ctxt.reportInputMismatch(
            Map.Entry::class.java,
            "Cannot read a Map.Entry from $node: it is a [key, value] array, or an object with one key",
          )
      }
    val value = ctxt.readTreeAsValue<Any?>(valueNode, valueType ?: untyped)
    return AbstractMap.SimpleImmutableEntry(key, value)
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
