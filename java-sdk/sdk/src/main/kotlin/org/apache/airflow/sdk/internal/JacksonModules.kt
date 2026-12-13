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

import com.fasterxml.jackson.databind.Module
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.airflow.sdk.execution.Logger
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
  return this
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
