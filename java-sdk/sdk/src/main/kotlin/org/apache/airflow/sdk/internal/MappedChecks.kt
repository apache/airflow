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

import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.LiteralArg
import org.apache.airflow.sdk.MappedInput
import org.apache.airflow.sdk.MappedTaskRef
import org.apache.airflow.sdk.SourceNode
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskRef

/**
 * Rejects the wiring of a mapped task that Airflow, or the task's own parameters, cannot run. It runs after the whole
 * `depends()` call, so it sees every call and every setting.
 */
internal fun checkMapped(dag: DagDef) {
  for (task in dag.tasks.values) {
    task.mapped?.let { checkTriggerRule(task, it.inputs) }
    task.mapped?.let { checkNullableElements(task, it.inputs) }
    task.mapped?.let { checkFillValues(task, it.inputs) }
    checkWholeOutputs(task)
  }
}

private fun checkTriggerRule(
  task: TaskDef,
  inputs: List<MappedInput>,
) {
  if (task.configValues["trigger_rule"] != "always") return
  val upstream = inputs.filterIsInstance<MappedInput.Expand>().flatMap { it.source.tasks }.firstOrNull() ?: return
  throw IllegalArgumentException(
    "Task '${task.id}' expands over the output of task '${upstream.id}', which triggerRule = \"always\" does not allow: " +
      "the task would run even when '${upstream.id}' failed and left nothing to expand over",
  )
}

/** A primitive parameter cannot hold the `null` a mapped task's boxed result may be. */
private fun checkNullableElements(
  task: TaskDef,
  inputs: List<MappedInput>,
) {
  task.inputNames.zip(inputs).forEach { (name, input) ->
    val source = (input as? MappedInput.Expand)?.source as? SourceNode.Of ?: return@forEach
    val primitive = task.primitiveParams[name] ?: return@forEach
    val producer = source.def
    if (producer.isMapped && !producer.returnsPrimitive) {
      throw IllegalArgumentException(
        "Parameter '$name' of task '${task.id}' is the primitive $primitive, but task '${producer.id}' is mapped and " +
          "returns ${producer.returnTypeName}, which can be null; declare the parameter as ${producer.returnTypeName}",
      )
    }
  }
}

/** A mapped task's whole output reaches only a parameter that says it is a sequence. */
private fun checkWholeOutputs(task: TaskDef) {
  val readers: List<Pair<String, TaskDef>> =
    task.mapped?.let { mapped ->
      task.inputNames.zip(mapped.inputs).mapNotNull { (name, input) -> (input as? MappedInput.Task)?.let { name to it.def } }
    } ?: task.inputNames.zip(task.inputs).mapNotNull { (name, input) ->
      when (input) {
        is TaskRef<*> -> name to input.def
        is MappedTaskRef<*> -> name to input.def
        is LiteralArg<*> -> null
      }
    }
  for ((name, producer) in readers) {
    if (!producer.isMapped) continue
    val (declared, element) = task.sequenceLookalikes[name] ?: continue
    // An unmapped reader runs once per instance only once it is mapped too.
    val perInstance =
      if (task.isMapped) "pass expand(${producer.id})" else "mark task '${task.id}' @Airflow.Mapped and pass expand(${producer.id})"
    throw IllegalArgumentException(
      "Parameter '$name' of task '${task.id}' is $declared, but it is wired to the mapped task '${producer.id}', " +
        "which passes the results of every instance; declare the parameter as " +
        "XComSequence<${element.ifEmpty { producer.returnTypeName ?: "E" }}>, or $perInstance to run once per instance",
    )
  }
}

/** A fill value is written once, and holds no map, which core's check of a zip cannot read from the Dag. */
private fun checkFillValues(
  task: TaskDef,
  inputs: List<MappedInput>,
) {
  inputs.filterIsInstance<MappedInput.Expand>().flatMap { zips(it.source) }.forEach { zip ->
    require(zip.fills <= 1) { "fillValue was called twice on one zip() of task '${task.id}'; call it once" }
    require(!holdsMap(zip.fill)) {
      "The fillValue of a zip() of task '${task.id}' holds a map, which the Dag processor cannot read from a zip(); " +
        "pad with a value that is not and holds no map"
    }
  }
}

private fun zips(source: SourceNode): List<SourceNode.Zipped> =
  when (source) {
    is SourceNode.Zipped -> listOf(source) + source.parts.flatMap(::zips)
    is SourceNode.Mapped -> zips(source.source)
    is SourceNode.Concatenated -> source.parts.flatMap(::zips)
    is SourceNode.Of, is SourceNode.Items -> emptyList()
  }

private fun holdsMap(value: Any?): Boolean =
  when (value) {
    is Map<*, *> -> true
    is Collection<*> -> value.any(::holdsMap)
    is Array<*> -> value.any(::holdsMap)
    else -> false
  }
