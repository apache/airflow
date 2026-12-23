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

import java.math.BigInteger
import java.util.Collections

/**
 * A Dag or task param: a default value, a description and a JSON schema. It is
 * Python's `Param`.
 *
 * A [Param] is immutable. [description] and [schema] return a new one:
 *
 * ```java
 * Param.of(7).description("Days to report").schema(Map.of("type", "integer", "minimum", 1));
 * Param.required().schema(Map.of("type", "string"));
 * ```
 *
 * Declare it with [DagDef.param] or [TaskRef.param], or with the
 * [Airflow.Params] annotation. Airflow builds the trigger form from the Dag's
 * params, and when it creates a run it validates the conf against the Dag's
 * params only, so a run that leaves out a required param of a task is still
 * created.
 *
 * The SDK does not check a default against its [schema] when the Dag is defined, because it has no JSON Schema
 * validator. Python's `DAG` rejects a Dag with a schedule whose default does not match its schema, and the SDK
 * rejects only a [required] param there. Airflow validates the params when it creates a run: the scheduler logs
 * "Failed creating DagRun" and creates no run, and a manual trigger without a valid value is refused with a 400.
 */
class Param private constructor(
  internal val isRequired: Boolean,
  internal val default: Any?,
  internal val description: String?,
  internal val schema: Map<String, Any?>,
) {
  /**
   * Returns this param with its help text set to [description].
   *
   * @param description Text that the trigger form shows next to the param.
   */
  fun description(description: String): Param = Param(isRequired, default, description, schema)

  /**
   * Returns this param with its validation schema set to [schema], as Python's
   * `Param(schema=...)` does.
   *
   * @param schema A JSON schema, such as `Map.of("type", "integer", "minimum", 1)`. It holds JSON values only,
   *    which are strings, numbers, booleans, lists, maps with string keys, and null.
   * @throws IllegalArgumentException if [schema] holds a value that is not JSON, or has the key `default`,
   *    `description` or `source`, which the server reads as the param's own, or `self`, which the server cannot
   *    pass on.
   */
  fun schema(schema: Map<String, Any?>): Param {
    // Check the key types first: a raw map may hold a key that is not a string, which the filters below would cast.
    val copy = jsonMap(schema, "schema")
    val reserved = copy.keys.filter { it in RESERVED_SCHEMA_KEYS }
    require(reserved.isEmpty()) {
      "The schema of a Param cannot have the key(s) ${reserved.joinToString { "'$it'" }}, which the server reads as the " +
        "param's own default, description and source"
    }
    require("self" !in copy) {
      "The schema of a Param cannot have the key 'self', which the server cannot pass on as a keyword argument " +
        "when it builds the param, so the Dag would fail to load"
    }
    return Param(isRequired, default, description, copy)
  }

  override fun toString(): String =
    if (isRequired) {
      "Param.required(description=$description, schema=$schema)"
    } else {
      "Param.of($default, description=$description, schema=$schema)"
    }

  companion object {
    private val RESERVED_SCHEMA_KEYS = setOf("default", "description", "source")

    /**
     * A param with the default [value].
     *
     * @param value A string, number, boolean, list, map with string keys, or null. A null default is a default,
     *    so a run whose conf leaves the param out passes when the schema allows null.
     * @throws IllegalArgumentException if [value] is not a JSON value.
     */
    @JvmStatic
    fun of(value: Any?): Param = Param(false, jsonValue(value, "default"), null, emptyMap())

    /**
     * A param with no default, which a run has to set in its conf. For a param of the Dag, a run whose conf
     * leaves it out fails validation, as a Python `Param` with no default does. Airflow checks the conf against
     * the Dag's params only, so a run that leaves out a required param of a task is still created.
     */
    @JvmStatic
    fun required(): Param = Param(true, null, null, emptyMap())
  }
}

/** [value] as an immutable copy, rejecting what JSON has no form for. [what] names it in the message. */
private fun jsonValue(
  value: Any?,
  what: String,
): Any? =
  when (value) {
    null, is String, is Boolean -> value
    is Number -> jsonNumber(value, what)
    is List<*> -> Collections.unmodifiableList(value.map { jsonValue(it, what) })
    is Map<*, *> -> jsonMap(value, what)
    else ->
      throw IllegalArgumentException(
        "The $what of a Param is a ${value.javaClass.name}, which is not a JSON value; use a string, number, " +
          "boolean, list, map with string keys, or null",
      )
  }

/**
 * [value] if the SDK can send it, as a `Long` for a `BigInteger` in the range of one. A `BigDecimal`, which
 * Python's `json.dumps` rejects as a `Decimal`, and any other `Number`, such as an `AtomicInteger`, has no form
 * the SDK can send, and neither has a `BigInteger` beyond a `Long`.
 */
private fun jsonNumber(
  value: Number,
  what: String,
): Number =
  when (value) {
    is Byte, is Short, is Int, is Long -> value
    is Double, is Float -> {
      require(value.toDouble().isFinite()) {
        "The $what of a Param is $value, which JSON has no form for; pass it as a string"
      }
      // A Float widened bit for bit would reach Airflow as 0.10000000149011612 for 0.1f, so it goes through
      // its decimal form, which is the number the author wrote.
      if (value is Float) value.toString().toDouble() else value
    }
    is BigInteger -> {
      require(value.bitLength() <= 63) {
        "The $what of a Param is the BigInteger $value, which is beyond the range of a Long; pass it as a " +
          "Double or a String"
      }
      value.toLong()
    }
    else ->
      throw IllegalArgumentException(
        "The $what of a Param is a ${value.javaClass.name}, which the SDK cannot send; pass a Double or a String",
      )
  }

private fun jsonMap(
  map: Map<*, *>,
  what: String,
): Map<String, Any?> {
  val copy = linkedMapOf<String, Any?>()
  map.forEach { (key, value) ->
    require(key is String) { "The $what of a Param has a map key that is not a string: $key" }
    copy[key] = jsonValue(value, what)
  }
  return Collections.unmodifiableMap(copy)
}

/**
 * Rejects an empty param [name], as the Go and TypeScript SDKs do, although Python allows one. A blank name is
 * accepted, as in Python. [owner] names the Dag or task that declares it, such as `Dag 'report'`.
 */
internal fun requireParamName(
  owner: String,
  name: String,
) = require(name.isNotEmpty()) { "A param of $owner needs a name, but got an empty one" }
