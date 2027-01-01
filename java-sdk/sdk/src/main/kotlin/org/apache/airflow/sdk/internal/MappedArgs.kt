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

import org.apache.airflow.sdk.AirflowSkipException
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.MapFn
import org.apache.airflow.sdk.MappedInput
import org.apache.airflow.sdk.SourceNode
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.execution.ArgBinding
import org.apache.airflow.sdk.execution.ArgBindingFailure
import org.apache.airflow.sdk.execution.ArgBindingsReply
import org.apache.airflow.sdk.execution.UnsupportedArgBindingException
import org.apache.airflow.sdk.execution.comm.ArgBindingsFailed
import org.apache.airflow.sdk.execution.decodeArgBindings
import org.apache.airflow.sdk.execution.serializeDagDocument
import java.lang.invoke.MethodType
import java.lang.invoke.SerializedLambda
import java.lang.reflect.ParameterizedType
import java.lang.reflect.Type
import java.lang.reflect.TypeVariable

/**
 * @suppress
 *
 * The arguments of one instance of a mapped task of a Dag definition.
 *
 * Airflow reads the sources the task expands over and picks this instance's element for each parameter, in a Python
 * process it starts on request, so the runtime never reads an upstream's result itself or counts instances. It sends
 * its own serialized Dag, which is what the Dag processor stored, and gets one binding per parameter back. A
 * parameter whose source ends in `map` arrives as the element before `map`, for the runtime to apply the callables
 * its own Dag holds, since only the runtime has them.
 */
internal object MappedArgs {
  /**
   * Resolves the arguments of this instance and puts them where the task's parameters read them: [Client.argBindings].
   *
   * @throws ArgBindingFailure if Airflow could not resolve them, or a callable of a `map` failed.
   * @throws AirflowSkipException if a callable of a `map` skipped this instance.
   * @throws UnsupportedArgBindingException if what Airflow answered cannot be bound.
   */
  fun resolve(
    taskDef: TaskDef,
    mapped: org.apache.airflow.sdk.MappedSpec,
    client: Client,
  ) {
    val stored = client.storedBindings
    val dag = checkNotNull(taskDef.owner) { "Task '${taskDef.id}' belongs to no Dag" }
    val reply = client.impl.resolveArgBindings(serializeDagDocument(dag, client.details.dagRelPath))
    val bindings =
      when (reply) {
        is ArgBindingsReply.Failed -> throw ArgBindingFailure(reply.outcome, "Failed to resolve the task's arguments: ${reply.error}")
        is ArgBindingsReply.Resolved -> decodeArgBindings(reply.bindings, allowApplyMap = true)
      }
    // Airflow writes one binding for each stored one, in order, and a parameter binds by its position.
    if (bindings.map { it.name } != stored.map { it.name }) {
      throw UnsupportedArgBindingException(
        "Airflow resolved the arguments ${bindings.map { it.name }} of task '${taskDef.id}', but the Dag declares " +
          "${stored.map { it.name }}; this Airflow and this SDK disagree about its parameters",
      )
    }
    client.resolvedBindings =
      bindings.mapIndexed { index, binding ->
        if (binding is ArgBinding.Literal && binding.applyMap) {
          ArgBinding.Literal(binding.name, applyMap(mapped, index, binding), binding.fromDefault, fromMap = true)
        } else {
          binding
        }
      }
  }

  /**
   * Runs the callables of the source that fills parameter [index], once, on the element Airflow picked.
   *
   * The element is decoded into the class the first callable takes, and each later callable gets the result of the
   * one before it, as it is.
   */
  private fun applyMap(
    mapped: org.apache.airflow.sdk.MappedSpec,
    index: Int,
    binding: ArgBinding.Literal,
  ): Any? {
    val functions =
      ((mapped.inputs[index] as? MappedInput.Expand)?.source as? SourceNode.Mapped)?.functions
        ?: throw UnsupportedArgBindingException(
          "Task argument \"${binding.name}\" asks the runtime to apply Map callables, but this Dag holds none for it",
        )
    var value = ArgValues.decodeObject(binding.value, elementTypeOf(functions.first()))
    functions.forEachIndexed { position, function ->
      @Suppress("UNCHECKED_CAST")
      value =
        try {
          (function as MapFn<Any?, Any?>).apply(value)
        } catch (e: AirflowSkipException) {
          throw e
        } catch (e: Exception) {
          throw ArgBindingFailure(
            ArgBindingsFailed.Outcome.FAIL,
            "Map callable ${position + 1} of argument \"${binding.name}\" failed: $e",
            e,
          )
        }
    }
    return value
  }

  /**
   * The type a callable takes: the erased class a lambda or method reference was compiled for, so its `List<Row>`
   * decodes untyped, else the `T`, with its type arguments, of the `MapFn<T, U>` a named class implements, else any.
   */
  private fun elementTypeOf(function: MapFn<*, *>): Type = fromLambda(function) ?: fromInterface(function.javaClass) ?: Any::class.java

  private fun fromLambda(function: MapFn<*, *>): Type? =
    try {
      val writeReplace = function.javaClass.getDeclaredMethod("writeReplace").apply { isAccessible = true }
      val lambda = writeReplace.invoke(function) as SerializedLambda
      MethodType.fromMethodDescriptorString(lambda.instantiatedMethodType, function.javaClass.classLoader).parameterType(0)
    } catch (e: ReflectiveOperationException) {
      null
    } catch (e: RuntimeException) {
      null
    } catch (e: LinkageError) {
      null
    }

  private fun fromInterface(type: Class<*>): Type? = mapFnElement(type, emptyMap())

  /**
   * The `T` that [type] gives `MapFn<T, U>`, found through its interfaces and superclasses, with each type variable
   * replaced by what the class below it gave it: `RowFn extends MapFn<Row, String>`, or `Base<T> implements MapFn<T,
   * String>` under `Sub extends Base<Row>`. A variable left unfixed gives its bound, and null where that is `Object`.
   */
  private fun mapFnElement(
    type: Type,
    given: Map<TypeVariable<*>, Type>,
  ): Type? {
    val raw: Class<*>
    val own: Map<TypeVariable<*>, Type>
    when (type) {
      is Class<*> -> {
        raw = type
        own = emptyMap()
      }
      is ParameterizedType -> {
        raw = type.rawType as? Class<*> ?: return null
        own = raw.typeParameters.zip(type.actualTypeArguments.map { (it as? TypeVariable<*>)?.let(given::get) ?: it }).toMap()
      }
      else -> return null
    }
    if (raw == MapFn::class.java) {
      // A variable no subclass fixed, as in `Label<T extends Row> implements MapFn<T, String>`, takes its bound.
      return own[raw.typeParameters[0]]?.let { element ->
        if (element is TypeVariable<*>) {
          element.bounds.firstOrNull()?.takeUnless {
            it == Any::class.java || it is TypeVariable<*>
          }
        } else {
          element
        }
      }
    }
    for (supertype in raw.genericInterfaces.toList() + listOfNotNull(raw.genericSuperclass)) {
      mapFnElement(supertype, own)?.let { return it }
    }
    return null
  }
}
