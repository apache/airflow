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
import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.JsonDeserializer
import com.fasterxml.jackson.databind.JsonMappingException
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.Module
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.module.SimpleModule
import org.apache.airflow.sdk.execution.ModuleEncoded
import org.apache.airflow.sdk.execution.TestValueModule
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.util.ServiceConfigurationError

class JacksonModulesTest {
  /** Fails like a module built for another Jackson version. */
  private class FailingModule(
    private val error: Throwable,
  ) : SimpleModule("FailingModule") {
    override fun setupModule(context: SetupContext): Unit = throw error
  }

  /** Adds TestValueModule's serializer, then fails, as a module can partway through its setup. */
  private class HalfSetUpModule : SimpleModule("HalfSetUpModule") {
    override fun setupModule(context: SetupContext) {
      TestValueModule().setupModule(context)
      throw NoClassDefFoundError("com/fasterxml/jackson/Missing")
    }
  }

  /** Reads a value declared as `Object` as its JSON text, as jackson-module-scala reads one as Scala collections. */
  private class UntypedAsTextModule : SimpleModule("UntypedAsTextModule") {
    init {
      addDeserializer(
        Any::class.java,
        object : JsonDeserializer<Any>() {
          override fun deserialize(
            p: JsonParser,
            ctxt: DeserializationContext,
          ): Any = p.readValueAsTree<JsonNode>().toString()
        },
      )
    }
  }

  /** A module so broken that even its name cannot be read. */
  private class UnnamedModule : SimpleModule() {
    override fun getModuleName(): String = throw IllegalStateException("no name")
  }

  /** Providers that each yield a module, or throw as a provider that fails to load does. */
  private fun providersOf(vararg providers: () -> Module): () -> Iterator<Module> =
    {
      val each = providers.iterator()
      object : Iterator<Module> {
        override fun hasNext() = each.hasNext()

        override fun next() = each.next()()
      }
    }

  private fun ObjectMapper.encodesThroughTestValueModule() =
    assertEquals("\"encoded by TestValueModule\"", writeValueAsString(ModuleEncoded()))

  @Test
  @DisplayName("registerDiscoveredModules skips a module that throws an Exception and registers the rest")
  fun skipsModuleThatThrowsException() {
    ObjectMapper()
      .registerDiscoveredModules(
        providersOf({ FailingModule(IllegalStateException("incompatible Jackson version")) }, { TestValueModule() }),
      ).encodesThroughTestValueModule()
  }

  @Test
  @DisplayName("registerDiscoveredModules skips a module that throws a LinkageError and registers the rest")
  fun skipsModuleThatThrowsLinkageError() {
    ObjectMapper()
      .registerDiscoveredModules(
        providersOf({ FailingModule(NoClassDefFoundError("com/fasterxml/jackson/Missing")) }, { TestValueModule() }),
      ).encodesThroughTestValueModule()
  }

  @Test
  @DisplayName("registerDiscoveredModules keeps nothing from a module that fails partway through its setup")
  fun keepsNothingFromModuleThatFailsPartway() {
    val mapper = ObjectMapper().registerDiscoveredModules(providersOf({ HalfSetUpModule() }))

    assertEquals(setOf(JavaUntypedValues::class.java.name), mapper.registeredModuleIds)
    assertThrows(JsonMappingException::class.java) { mapper.writeValueAsString(ModuleEncoded()) }
  }

  @Test
  @DisplayName("registerDiscoveredModules reads a value declared as Object as Java collections when a module replaces that")
  fun readsUntypedValuesAsJavaCollections() {
    val mapper = ObjectMapper().registerDiscoveredModules(providersOf({ UntypedAsTextModule() }))

    val json = """{"rows": [{"key": "a"}]}"""

    // A top-level Object and the values of a Map<String, Object> reach the deserializer by different lookups.
    assertEquals(mapOf("rows" to listOf(mapOf("key" to "a"))), mapper.readValue(json, Any::class.java))
    assertEquals(
      mapOf("rows" to listOf(mapOf("key" to "a"))),
      mapper.readValue(json, object : TypeReference<Map<String, Any?>>() {}),
    )
  }

  @Test
  @DisplayName("registerDiscoveredModules skips a provider that fails to load and registers the modules after it")
  fun skipsProviderThatFailsToLoad() {
    ObjectMapper()
      .registerDiscoveredModules(
        providersOf({ throw ServiceConfigurationError("Provider not found") }, { TestValueModule() }),
      ).encodesThroughTestValueModule()
  }

  @Test
  @DisplayName("registerDiscoveredModules returns the mapper unchanged when discovery fails to start")
  fun returnsMapperWhenDiscoveryFailsToStart() {
    val mapper = ObjectMapper()

    val returned = mapper.registerDiscoveredModules { throw ServiceConfigurationError("cannot read service files") }

    assertEquals(mapper, returned)
    assertEquals(emptySet<Any>(), mapper.registeredModuleIds)
  }

  @Test
  @DisplayName("registerDiscoveredModules stops after repeated provider failures instead of looping")
  fun stopsAfterRepeatedProviderFailures() {
    var attempts = 0
    val alwaysFailing =
      object : Iterator<Module> {
        override fun hasNext() = true

        override fun next(): Module {
          attempts++
          throw ServiceConfigurationError("Provider could not be instantiated")
        }
      }

    ObjectMapper().registerDiscoveredModules { alwaysFailing }

    assertEquals(MAX_CONSECUTIVE_PROVIDER_FAILURES, attempts)
  }

  @Test
  @DisplayName("registerDiscoveredModules skips a module whose name cannot be read")
  fun skipsModuleWhoseNameCannotBeRead() {
    ObjectMapper()
      .registerDiscoveredModules(providersOf({ UnnamedModule() }, { TestValueModule() }))
      .encodesThroughTestValueModule()
  }
}
