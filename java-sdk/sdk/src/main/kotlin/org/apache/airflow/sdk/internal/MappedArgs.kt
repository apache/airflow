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

import com.fasterxml.jackson.databind.JavaType
import com.fasterxml.jackson.databind.type.TypeFactory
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
import java.lang.reflect.GenericArrayType
import java.lang.reflect.ParameterizedType
import java.lang.reflect.Type
import java.lang.reflect.TypeVariable
import java.lang.reflect.WildcardType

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
   * Refuses the first function of a `map` chain where the runtime could only hand it the element as a map for an
   * object, which it could not work with: a Kotlin lambda or function reference passed to `map`, which Kotlin wraps in
   * a class that names no types, and a named class whose element keeps a type variable that neither a subclass nor a
   * bound fixes. Only the first function's element is decoded; each later one takes what the one before returned.
   *
   * @throws IllegalArgumentException if [function] is one of those.
   */
  fun checkFirstCallable(function: MapFn<*, *>) {
    val element = elementOf(function)
    if (element !is Element.Refused) return
    val where = Refs.recordingDagId()?.let { " in Dag '$it'" } ?: ""
    throw IllegalArgumentException("The first function passed to map()$where ${element.reason}")
  }

  /** What the SDK can tell of the element a callable takes. */
  private sealed class Element {
    class Known(
      val type: Type,
    ) : Element()

    /** Nothing is known, as for a Java lambda in a module not opened to the SDK; the element decodes untyped. */
    object Untyped : Element()

    class Refused(
      val reason: String,
    ) : Element()
  }

  /**
   * The type a callable takes: the erased class a lambda or method reference was compiled for, so its `List<Row>`
   * decodes untyped, or the `T`, with its type arguments, of the `MapFn<T, U>` a named class implements. Where neither
   * says it, the element decodes untyped, with Jackson's defaults.
   */
  private fun elementTypeOf(function: MapFn<*, *>): Type = (elementOf(function) as? Element.Known)?.type ?: Any::class.java

  private fun elementOf(function: MapFn<*, *>): Element {
    fromLambda(function)?.let { return Element.Known(it) }
    val type = function.javaClass
    return try {
      mapFnElement(type, emptyMap())?.let { Element.Known(if (it.containedTypeCount() == 0 && !it.isArrayType) it.rawClass else it) }
        ?: if (type.interfaces.any { it.name == KOTLIN_SAM_WRAPPER }) {
          Element.Refused(
            "is a Kotlin lambda or function reference, which does not say what class its element is. Give MapFn its " +
              "classes instead, as in map(MapFn<Row, String> { it.name })",
          )
        } else {
          Element.Untyped
        }
    } catch (e: Unresolved) {
      Element.Refused(
        "is a ${type.name}, whose element keeps the type variable ${e.variable}, which neither a subclass nor a bound " +
          "fixes, so the element's class is unknown. Give the variable a class in a subclass, or a bound",
      )
    }
  }

  private fun fromLambda(function: MapFn<*, *>): Type? =
    try {
      val writeReplace = function.javaClass.getDeclaredMethod("writeReplace").apply { isAccessible = true }
      val lambda = writeReplace.invoke(function) as SerializedLambda
      MethodType.fromMethodDescriptorString(lambda.instantiatedMethodType, function.javaClass.classLoader).parameterType(0)
    } catch (e: ReflectiveOperationException) {
      null
    } catch (e: RuntimeException) {
      // setAccessible refuses a lambda in a module not opened to the SDK.
      null
    } catch (e: LinkageError) {
      null
    }

  /**
   * The `T` that [type] gives `MapFn<T, U>`, found through its interfaces and superclasses, with every type variable,
   * however deep in it, replaced by what the class below gave it: `RowFn extends MapFn<Row, String>`, `Base<T>
   * implements MapFn<List<T>, String>` under `Sub extends Base<Row>`, or an inner class's `T` from `Outer<Row>.Inner`.
   * [given] holds the variables of the class below, each resolved only when it is used.
   */
  private fun mapFnElement(
    type: Type,
    given: Map<TypeVariable<*>, () -> JavaType>,
  ): JavaType? {
    val raw =
      when (type) {
        is Class<*> -> type
        is ParameterizedType -> type.rawType as? Class<*> ?: return null
        else -> return null
      }
    val own = if (type is ParameterizedType) bindings(type, given) else emptyMap()
    if (raw == MapFn::class.java) return own[raw.typeParameters[0]]?.invoke()
    for (supertype in raw.genericInterfaces.toList() + listOfNotNull(raw.genericSuperclass)) {
      mapFnElement(supertype, own)?.let { return it }
    }
    return null
  }

  /** The variables [type] gives its raw class, and, for an inner class, those its owner gives the enclosing class. */
  private fun bindings(
    type: ParameterizedType,
    given: Map<TypeVariable<*>, () -> JavaType>,
  ): Map<TypeVariable<*>, () -> JavaType> {
    val raw = type.rawType as Class<*>
    val own: Map<TypeVariable<*>, () -> JavaType> =
      raw.typeParameters.zip(type.actualTypeArguments).associate { (param, arg) -> param to { resolve(arg, given) } }
    val owner = type.ownerType as? ParameterizedType ?: return own
    return bindings(owner, given) + own
  }

  private fun resolve(
    type: Type,
    given: Map<TypeVariable<*>, () -> JavaType>,
    bounding: Set<TypeVariable<*>> = emptySet(),
  ): JavaType =
    when (type) {
      is Class<*> -> types.constructType(type)
      is ParameterizedType ->
        types.constructParametricType(
          type.rawType as Class<*>,
          *type.actualTypeArguments.map { resolve(it, given, bounding) }.toTypedArray(),
        )
      is GenericArrayType -> types.constructArrayType(resolve(type.genericComponentType, given, bounding))
      is WildcardType -> resolve(type.upperBounds.firstOrNull() ?: Any::class.java, given, bounding)
      is TypeVariable<*> -> given[type]?.invoke() ?: bound(type, given, bounding)
      else -> throw Unresolved(type.typeName)
    }

  /**
   * A variable no class fixes, as in `Label<T extends Row> implements MapFn<T, String>`, takes its bound, as erasure
   * does, resolved as any other type is: `T extends List<Row>` is a `List<Row>`, and `T extends U` takes `U`'s. A bound
   * of `Object` says nothing of the element, and nor does one that leads back to the variable, as `T extends
   * Comparable<T>` does.
   */
  private fun bound(
    variable: TypeVariable<*>,
    given: Map<TypeVariable<*>, () -> JavaType>,
    bounding: Set<TypeVariable<*>>,
  ): JavaType {
    val bound = variable.bounds.firstOrNull() ?: Any::class.java
    if (bound == Any::class.java || variable in bounding) throw Unresolved(variable.name)
    return resolve(bound, given, bounding + variable)
  }

  private val types = TypeFactory.defaultInstance()

  /** A type variable left that no class fixes and no bound names. */
  private class Unresolved(
    val variable: String,
  ) : RuntimeException(null, null, false, false)

  /** The interface Kotlin gives the class it wraps a lambda or function reference in to pass it as a Java interface. */
  private const val KOTLIN_SAM_WRAPPER = "kotlin.jvm.internal.FunctionAdapter"
}
