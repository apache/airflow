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

import org.apache.airflow.sdk.execution.comm.ArgBindingsFailed

/**
 * One stub-task argument bound at the `@task.stub` TaskFlow call site in the
 * Python Dag file, delivered via `TIRunContext.arg_bindings`.
 *
 * The supervisor schema models this as a `kind`-discriminated union
 * (`XComArgBinding`, `LiteralArgBinding`, `XComSequenceArgBinding`,
 * `ParamArgBinding`, `KwargsArgBinding`), which jsonSchema2Pojo cannot express
 * as a typed field — the generated `TIRunContext.argBindings` is a plain
 * `Object` holding the msgpack-decoded list of maps — so this hand-written
 * decoder materializes the typed view.
 */
internal sealed class ArgBinding {
  abstract val name: String

  /**
   * Whether the call site omitted this argument, so the value carried here is
   * the stub signature's own default rather than one the Dag author wrote.
   */
  open val fromDefault: Boolean
    get() = false

  /** The return value of [taskId]. */
  internal data class XCom(
    override val name: String,
    val taskId: String,
  ) : ArgBinding()

  /** Every result of the mapped task [taskId]. */
  internal data class Sequence(
    override val name: String,
    val taskId: String,
  ) : ArgBinding()

  internal data class Literal(
    override val name: String,
    val value: Any?,
    override val fromDefault: Boolean = false,
    /** Whether [value] is the element a `map` still has to be applied to, which only the runtime can do. */
    val applyMap: Boolean = false,
    /** Whether [value] is what the callables of a `map` returned: a Java object, not JSON. */
    val fromMap: Boolean = false,
  ) : ArgBinding()

  /**
   * An argument that differs per map index: the form core stores for a mapped
   * task, which Airflow resolves into a [Literal] or a [Sequence] before a stub
   * handler starts. One that reaches a handler unresolved cannot be bound.
   */
  internal data class Param(
    override val name: String,
  ) : ArgBinding()

  internal companion object {
    const val KWARGS_NAME = "**"
  }
}

/** [TaskRunner] fails the task without a retry when a binding cannot be bound: a retry would read the same binding. */
internal class UnsupportedArgBindingException(
  message: String,
) : NonRetryableException(message)

/**
 * Airflow could not resolve the arguments of a mapped instance, or a `map` callable failed. [TaskRunner] ends the
 * instance as [outcome] says: skipped, failed with the task's retries, or failed without a retry.
 */
internal class ArgBindingFailure(
  val outcome: ArgBindingsFailed.Outcome,
  message: String,
  cause: Throwable? = null,
) : RuntimeException(message, cause)

// Every field a binding can carry in this version of the supervisor schema, whatever its kind.
private val KNOWN_FIELDS =
  setOf(
    "name",
    "kind",
    "value",
    "value_schema",
    "from_default",
    "task_id",
    "apply_map",
    "kwarg",
    "fallback",
    "spread",
    "default",
    "group_arg",
  )

private fun cannotBind(
  name: String,
  what: String,
): UnsupportedArgBindingException =
  UnsupportedArgBindingException(
    "Task argument \"$name\" has $what, which this version of java-sdk cannot bind; " +
      "upgrade it to match this Airflow release",
  )

/**
 * Decodes the raw `TIRunContext.argBindings` payload into a list of bindings
 * preserving the stub signature's parameter order — flat task parameters
 * bind by that position, input-bundle fields by [ArgBinding.name].
 *
 * @param allowApplyMap Whether `apply_map` is a field this task can honour, which is so for the bindings Airflow
 *    resolved for a mapped task of a Dag definition and not for a stub handler's.
 * @throws UnsupportedArgBindingException on a binding kind, or a field, that
 *    this SDK cannot honour. It fails the task without a retry, since the
 *    binding is the same on every try.
 * @throws IllegalStateException on a malformed payload or a duplicate argument
 *    name; the task cannot bind its arguments correctly, so it must fail
 *    rather than run with wrong inputs.
 */
internal fun decodeArgBindings(
  raw: Any?,
  allowApplyMap: Boolean = false,
): List<ArgBinding> {
  if (raw == null) return emptyList()
  check(raw is List<*>) { "arg_bindings payload is not a list: ${raw.javaClass.name}" }
  val seen = mutableSetOf<String>()
  return raw.map { entry ->
    check(entry is Map<*, *>) { "arg_bindings entry is not a map: $entry" }
    val kind = entry["kind"]
    // A kwargs binding is the one kind with no name.
    val name = (entry["name"] as? String) ?: if (kind == "kwargs") ArgBinding.KWARGS_NAME else null
    checkNotNull(name) { "arg_bindings entry has no name: $entry" }
    check(seen.add(name)) { "arg_bindings entries have duplicate name: '$name'" }
    rejectUnbindableFields(name, entry, allowApplyMap)
    when (kind) {
      "literal" ->
        ArgBinding.Literal(
          name = name,
          value = entry["value"],
          fromDefault = entry["from_default"] == true,
          applyMap = entry["apply_map"] == true,
        )
      "xcom" ->
        ArgBinding.XCom(
          name = name,
          taskId = checkNotNull(entry["task_id"] as? String) { "xcom arg binding '$name' has no task_id" },
        )
      "sequence" ->
        ArgBinding.Sequence(
          name = name,
          taskId = checkNotNull(entry["task_id"] as? String) { "sequence arg binding '$name' has no task_id" },
        )
      "param" -> ArgBinding.Param(name)
      else -> throw cannotBind(name, "binding kind \"$kind\"")
    }
  }
}

private fun rejectUnbindableFields(
  name: String,
  entry: Map<*, *>,
  allowApplyMap: Boolean,
) {
  entry.keys.firstOrNull { it !in KNOWN_FIELDS }?.let { throw cannotBind(name, "the field \"$it\"") }
  if (entry["kwarg"] != null) throw cannotBind(name, "the field \"kwarg\"")
  if (entry["spread"] == true) throw cannotBind(name, "the field \"spread\"")
  if ("fallback" in entry) throw cannotBind(name, "the field \"fallback\"")
  // A stub handler has no Map callables of its own: the Python Dag's stay in Python. A Dag definition's mapped task
  // has them, and finds them in its own Dag.
  if (entry["apply_map"] == true && !allowApplyMap) {
    throw UnsupportedArgBindingException(
      "Task argument \"$name\" asks the runtime to apply Map callables, but a task handler has none",
    )
  }
}
