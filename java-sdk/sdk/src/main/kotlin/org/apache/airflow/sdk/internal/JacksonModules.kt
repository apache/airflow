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
import com.fasterxml.jackson.databind.BeanDescription
import com.fasterxml.jackson.databind.DeserializationConfig
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.JavaType
import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.Module
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.deser.Deserializers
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

private class MapEntryDeserializer(
  private val keyType: JavaType?,
  private val valueType: JavaType?,
) : StdDeserializer<Map.Entry<*, *>>(Map.Entry::class.java) {
  override fun deserialize(
    p: JsonParser,
    ctxt: DeserializationContext,
  ): Map.Entry<*, *> {
    val node = p.readValueAsTree<JsonNode>()
    if (!node.isArray || node.size() != 2) {
      return ctxt.reportInputMismatch(
        Map.Entry::class.java,
        "Cannot read a Map.Entry from $node: a dict element of a mapped task is a [key, value] array",
      )
    }
    val untyped = ctxt.constructType(Any::class.java)
    val key = ctxt.readTreeAsValue<Any?>(node[0], keyType ?: untyped)
    val value = ctxt.readTreeAsValue<Any?>(node[1], valueType ?: untyped)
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
