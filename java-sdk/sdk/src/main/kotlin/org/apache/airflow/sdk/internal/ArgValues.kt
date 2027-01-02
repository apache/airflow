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

@file:Suppress("PLATFORM_CLASS_MAPPED_TO_KOTLIN")

package org.apache.airflow.sdk.internal

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.MapperFeature
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.json.JsonMapper
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.apache.airflow.sdk.Arg
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.LazyXComSequence
import org.apache.airflow.sdk.LiteralArg
import org.apache.airflow.sdk.MappedTaskRef
import org.apache.airflow.sdk.MissingXComException
import org.apache.airflow.sdk.TaskInput
import org.apache.airflow.sdk.TaskRef
import org.apache.airflow.sdk.XComSequence
import org.apache.airflow.sdk.execution.ArgBinding
import org.apache.airflow.sdk.execution.Logger
import org.apache.airflow.sdk.execution.UnsupportedArgBindingException
import java.lang.reflect.Field
import java.lang.reflect.ParameterizedType
import java.lang.reflect.Type

/**
 * @suppress
 *
 * Resolves a task's data parameters from the arg bindings the supervisor
 * delivered, and decodes their raw wire values into the declared types. Public
 * so that processor-generated task classes can call it; not user-facing API.
 *
 * The bindings come from the Python `@task.stub` call site, which is also the
 * graph the scheduler ordered the run by. Flat data parameters resolve the
 * binding at their position (through [TaskArgs]); [TaskInput] fields resolve
 * bindings by name.
 *
 * A natively authored Dag resolves its own arguments instead: the bundle that
 * holds the task also holds the call that wired it, so a task that wired any
 * input reads those and never the bindings.
 *
 * A count that does not match is fatal for flat parameters and a warning for a
 * [TaskInput]: a position has no name to fall back on, while a field does, so
 * the task still runs on what it can bind.
 */
object ArgValues {
  private val mapper: ObjectMapper =
    JsonMapper
      .builder()
      .build()
      .registerDiscoveredModules()
      .registerModule(MapEntryValues())
      .registerModule(NumberRangeValues())

  // For one object per instance of a mapped task: a key the object leaves out is an error, as Python fails a missing
  // argument, and so is null for a primitive field. Only a type Jackson builds through its constructor can tell, as
  // a record is, so a class with a field a task leaves unset still defaults it.
  private val strictMapper: ObjectMapper =
    mapper
      .copy()
      .configure(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES, true)
      .configure(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, true)
      // A fraction into a long, or a string into a number, is a different value, not the one the Dag meant.
      .configure(DeserializationFeature.ACCEPT_FLOAT_AS_INT, false)
      .configure(MapperFeature.ALLOW_COERCION_OF_SCALARS, false)
  private val logger = Logger(ArgValues::class)

  /**
   * Materializes a [TaskInput] with every field bound by the argument name it
   * claims.
   *
   * The single populator behind both authoring APIs — the annotation processor
   * emits a call to it for an `@Airflow.Task` [TaskInput] parameter, and
   * [org.apache.airflow.sdk.InputTask] calls it before handing the input to a
   * task written against the interface.
   *
   * Every field has to find an argument: a field nothing binds means the input
   * and the stub signature disagree. Neither direction of that disagreement
   * fails the task, because a field binds by name: a field nothing supplies
   * keeps its Java default, and an argument no field claims changes nothing
   * the task reads. Both are logged so the mismatch stays visible.
   *
   * @throws IllegalArgumentException if the input cannot be populated.
   * @throws MissingXComException if a field's argument resolves to nothing and
   *    the field is primitive.
   */
  @JvmStatic
  fun <I : TaskInput> bindInput(
    context: Context,
    client: Client,
    type: Class<I>,
  ): I {
    // Runtime bindings carry argument names to match fields against. A wired
    // input carries none, so it decodes into the whole input at once -- which
    // is well defined because a TaskInput is a task's only data parameter.
    wiredInputs(context)?.let { wired ->
      warnWiredArity(client, type, wired.size)
      return type.cast(decode(resolveWiredAll(wired.take(1), client).single(), type))
        ?: throw missingInput(wired[0], type.simpleName)
    }
    // A mapped instance's one binding is the object it takes, whole: its fields are the object's own keys.
    if (client.isMappedInstance) {
      val binding = client.argBindings.singleOrNull()
      if (binding == null) {
        throw UnsupportedArgBindingException(
          "Task '${client.details.ti.taskId}' takes a TaskInput, so it must have exactly one parameter, but Airflow " +
            "resolved ${client.argBindings.size}",
        )
      }
      return type.cast(resolve(client, binding, type) ?: throw missing(binding, client.details.ti.taskId, type.simpleName))
    }
    val input = newInput(type)
    val arguments = ArgIndex(client.argBindings)
    val unfilled = mutableListOf<String>()
    bindableFields(type).forEach { field ->
      val argName = argNameOf(field)
      val pinned = isPinned(field)
      val binding = arguments.claim(argName, pinned)
      if (binding == null) {
        unfilled += unfilledField(arguments, field, argName, pinned)
      } else {
        field.set(input, resolveClaimed(client, binding, field))
      }
    }
    warnUnfilled(client, type, unfilled, arguments)
    warnUnclaimed(client, type, arguments)
    return input
  }

  /**
   * Reports the fields the call site supplied nothing for. Each keeps its Java
   * default, so the task runs on a value nobody passed.
   */
  private fun warnUnfilled(
    client: Client,
    type: Class<*>,
    unfilled: List<String>,
    arguments: ArgIndex,
  ) {
    if (unfilled.isEmpty()) return
    logger.warning(
      "Task handler declares argument(s) the Dag's call did not pass",
      mapOf(
        "task_id" to client.details.ti.taskId,
        "input" to type.simpleName,
        "declared_not_passed" to unfilled,
        "passed" to arguments.passed(),
      ),
    )
  }

  /**
   * Reports the arguments the call site passed that no field took. A captured
   * default is not one of them: the Dag author did not write it, so a field
   * has no reason to exist for it.
   */
  private fun warnUnclaimed(
    client: Client,
    type: Class<*>,
    arguments: ArgIndex,
  ) {
    val unclaimed = arguments.unclaimed()
    if (unclaimed.isEmpty()) return
    logger.warning(
      "Dag's call passed argument(s) the task handler does not declare",
      mapOf(
        "task_id" to client.details.ti.taskId,
        "input" to type.simpleName,
        "passed_not_declared" to unclaimed,
        "declared" to bindableFields(type).map(::argNameOf),
      ),
    )
  }

  /**
   * Resolves one data parameter into [type], passing null through. Backs
   * [TaskArgs]; a parameter that cannot be null goes through
   * [TaskArgs.require], which turns null into [missing].
   *
   * @param binding The argument [TaskArgs] holds for that position.
   */
  internal fun valueAt(
    client: Client,
    binding: ArgBinding,
    type: Type,
  ): Any? = resolve(client, binding, type)

  /**
   * Resolves [binding] into [type]. A sequence is not read here: a parameter
   * that declares an `XComSequence` gets a lazy one over the binding's task, and
   * a parameter that does not is refused by [Client.resolveBinding].
   */
  private fun resolve(
    client: Client,
    binding: ArgBinding,
    type: Type,
  ): Any? =
    if (binding is ArgBinding.Sequence && rawClassOf(type) == XComSequence::class.java) {
      sequenceOf(client, binding.taskId, type)
    } else if (client.isMappedInstance) {
      // What a map callable returned reaches the task unchanged, as in Python, when it is an instance of the
      // parameter's raw class: a Map.Entry or an Optional has no JSON form to read it back from. Only the raw class is
      // checked, so the elements of a generic type are not converted: a List of maps reaches a List<Row> as it is.
      if (binding is ArgBinding.Literal && binding.fromMap && rawClassOf(type)?.isInstance(binding.value) == true) {
        binding.value
      } else {
        decodeObject(client.resolveBinding(binding), type)
      }
    } else {
      decode(client.resolveBinding(binding), type)
    }

  /**
   * Every value of task [taskId] this run can read, fetched as it is read, with
   * each decoded into the element type of [type], an `XComSequence<E>`.
   */
  internal fun sequenceOf(
    client: Client,
    taskId: String,
    type: Type,
  ): XComSequence<Any?> {
    val ti = client.details.ti
    val element = (type as? ParameterizedType)?.actualTypeArguments?.firstOrNull() ?: Any::class.java
    return LazyXComSequence(
      client.impl,
      ti.dagId,
      ti.runId,
      taskId,
      Client.XCOM_RETURN_KEY,
      previousIteration = false,
      elementType = element,
    )
  }

  private fun rawClassOf(type: Type): Class<*>? =
    when (type) {
      is Class<*> -> type
      is ParameterizedType -> type.rawType as? Class<*>
      else -> null
    }

  /**
   * Reports a Dag that wired more inputs than a [TaskInput] can take. A
   * [TaskInput] is a task's only data parameter, so exactly one input feeds
   * it; the extras are ignored and the first input is used, leaving the task
   * to run on what it can bind rather than failing the run outright.
   */
  private fun warnWiredArity(
    client: Client,
    type: Class<*>,
    wired: Int,
  ) {
    if (wired <= 1) return
    logger.warning(
      "Dag's call passed argument(s) the task handler does not declare",
      mapOf(
        "task_id" to client.details.ti.taskId,
        "input" to type.simpleName,
        "declared" to 1,
        "wired" to wired,
      ),
    )
  }

  /**
   * Resolves every wired input at once: each upstream is read once however
   * many parameters it feeds, and several upstreams are read concurrently.
   * The supervisor protocol matches responses to requests by id, so a task
   * wired to several upstreams waits roughly one round trip rather than one
   * per parameter.
   */
  internal fun resolveWiredAll(
    inputs: List<Arg<*>>,
    client: Client,
  ): List<Any?> {
    val upstreams = inputs.filterIsInstance<TaskRef<*>>().map { it.def.id }.distinct()
    val fetched =
      when (upstreams.size) {
        0 -> emptyMap()
        1 -> mapOf(upstreams[0] to client.getXCom(taskId = upstreams[0]))
        else ->
          runBlocking {
            upstreams.map { taskId -> async(Dispatchers.IO) { taskId to client.getXCom(taskId = taskId) } }.awaitAll()
          }.toMap()
      }
    return inputs.map { input ->
      when (input) {
        is TaskRef<*> -> fetched[input.def.id]
        // A reduce is read as a sequence, as it is used, and never pulled here.
        is MappedTaskRef<*> -> null
        is LiteralArg<*> -> input.value
      }
    }
  }

  /** Decodes an already-resolved wired value into [type], passing null through. */
  internal fun decodeWired(
    value: Any?,
    type: Type,
  ): Any? = decode(value, type)

  /**
   * The inputs the Dag wired for this task, or null when it wired none and the
   * arguments come from the stub call site instead.
   *
   * A natively authored Dag always answers here, so its serialized binding
   * spec is what Airflow records and shows rather than something read back at
   * run time. A task handler wires nothing, so it reads the bindings and keeps
   * its own diagnostics.
   */
  internal fun wiredInputs(context: Context): List<Arg<*>>? = context.taskDef?.inputs?.takeIf { it.isNotEmpty() }

  /**
   * The failure for a wired argument that resolved to nothing where a value is
   * required, naming [target] — the position of the parameter it feeds.
   */
  internal fun missingWired(
    input: Arg<*>,
    target: String,
  ): MissingXComException =
    when (input) {
      is TaskRef<*> -> MissingXComException(input.def.id, target)
      is MappedTaskRef<*> -> MissingXComException(input.def.id, target)
      is LiteralArg<*> ->
        MissingXComException(
          "Task parameter '$target' is wired to a null literal, but has a primitive type that cannot " +
            "be null; declare a boxed type (e.g. Integer instead of int) to receive null.",
        )
    }

  /** The failure for a wired input that resolved to nothing for a [TaskInput]. */
  private fun missingInput(
    input: Arg<*>,
    target: String,
  ): MissingXComException =
    when (input) {
      is TaskRef<*> ->
        MissingXComException(
          "Input '$target' requires an XCom from task '${input.def.id}', but none was pushed.",
        )
      is MappedTaskRef<*> ->
        MissingXComException(
          "Input '$target' reads the results of mapped task '${input.def.id}', which cannot be bound whole.",
        )
      is LiteralArg<*> -> MissingXComException("Input '$target' is wired to a null literal, so there is nothing to bind.")
    }

  /**
   * Builds the failure for a binding that resolved to nothing where a value is
   * required, naming [target] — the stub argument, or the [TaskInput] field
   * that claimed it.
   */
  internal fun missing(
    binding: ArgBinding,
    taskId: String,
    target: String = binding.name,
  ): MissingXComException =
    when (binding) {
      is ArgBinding.XCom -> MissingXComException(binding.taskId, target)
      // A sequence always has a value, an empty one at worst, and a param binding never gets this far.
      is ArgBinding.Sequence -> MissingXComException(binding.taskId, target)
      is ArgBinding.Param ->
        MissingXComException("Task parameter '$target' of task '$taskId' has no value: its binding arrived unresolved.")
      is ArgBinding.Literal ->
        MissingXComException(
          "Task parameter '$target' of task '$taskId' is bound to a null literal, but has a primitive " +
            "type that cannot be null; declare a boxed type (e.g. Integer instead of int) to receive null.",
        )
    }

  /**
   * Resolves one [TaskInput] field from the argument it claimed.
   *
   * An argument that resolves to nothing is a value, not a mistake: a boxed or
   * reference field takes null, and a primitive field cannot, so it fails with
   * a clear [MissingXComException].
   */
  private fun resolveClaimed(
    client: Client,
    binding: ArgBinding,
    field: Field,
  ): Any? {
    if (!field.type.isPrimitive) return resolve(client, binding, field.genericType)
    // The msgpack decoder yields boxed values, so a primitive field decodes
    // into its wrapper and unboxes on assignment.
    return decode(client.resolveBinding(binding), field.type.kotlin.javaObjectType)
      ?: throw missing(binding, client.details.ti.taskId, field.name)
  }

  /**
   * Names a field the call site supplied nothing for, saying which of the two
   * reasons it was: no argument of that name, or two that the fold cannot tell
   * apart, where `@ArgName` is the way to say which one is meant.
   */
  private fun unfilledField(
    arguments: ArgIndex,
    field: Field,
    argName: String,
    pinned: Boolean,
  ): String =
    if (arguments.foldIsShared(argName, pinned)) {
      "${field.name} (argument '$argName' matches more than one passed argument differing only " +
        "in case or underscores; add @ArgName)"
    } else {
      "${field.name} (argument '$argName')"
    }

  /**
   * Decodes a raw wire value into [type], which carries the full generic type
   * where the declared type has one, so an element type survives the decode.
   */
  internal fun decode(
    value: Any?,
    type: Type,
  ): Any? {
    if (value == null) return null
    if (type is Class<*>) {
      if (type.isInstance(value)) return value
      // The msgpack decoder yields Long for wire integers and Double for wire
      // floats, so widen numerics via Number instead of casting.
      if (value is Number) numberConverter(type)?.let { return it(value) }
    }
    // Structured wire values (maps, lists) convert into the declared POJO or
    // collection type; unknown fields fail the task, mirroring the Go SDK's
    // strict decode of task inputs.
    return mapper.convertValue(value, mapper.constructType(type))
  }

  /**
   * Decodes one element of a mapped task's source into the object a parameter declares, failing on a key the
   * object leaves out and on null for a primitive field, where [decode] reads the first as zero. It also refuses a
   * fraction read into an integer and a string read into a number.
   *
   * Only a type that Jackson builds through its constructor, such as a record or a class with a `@JsonCreator`
   * constructor, can tell that a key is missing. A [org.apache.airflow.sdk.TaskInput] or a class of public fields
   * defaults a missing key.
   *
   * @throws IllegalArgumentException if the element does not fit [type].
   */
  internal fun decodeObject(
    value: Any?,
    type: Type,
  ): Any? {
    if (value == null) return null
    if (type is Class<*>) {
      if (type.isInstance(value)) return value
      if (value is Number) {
        require(!((value is Double || value is Float) && type in INTEGER_TYPES)) {
          "The number $value is a float, which cannot be read into ${type.simpleName}"
        }
        numberConverter(type)?.let { return it(value) }
      }
    }
    return strictMapper.convertValue(value, strictMapper.constructType(type))
  }

  /**
   * The run's bindings, addressable by the exact argument name and by the
   * cross-language fold, and tracking which of them a field has taken. A fold
   * two arguments share matches neither: either could be the one meant, and
   * handing a field the wrong value is worse than failing.
   */
  private class ArgIndex(
    private val bindings: List<ArgBinding>,
  ) {
    private val byName = bindings.associateBy { it.name }
    private val byFold = mutableMapOf<String, ArgBinding>()
    private val sharedFolds = mutableSetOf<String>()
    private val claimed = mutableSetOf<String>()

    init {
      bindings.forEach { binding ->
        val fold = foldArgName(binding.name)
        if (byFold.put(fold, binding) != null) sharedFolds += fold
      }
    }

    /**
     * Takes the argument a field claims, marking it claimed. An
     * `@ArgName`-pinned name is taken literally, which is what makes the
     * annotation an escape hatch for a Python name no Java identifier folds
     * to.
     */
    fun claim(
      name: String,
      pinned: Boolean,
    ): ArgBinding? {
      val match = byName[name] ?: foldMatch(name, pinned)
      return match?.also { claimed += it.name }
    }

    private fun foldMatch(
      name: String,
      pinned: Boolean,
    ): ArgBinding? {
      if (pinned) return null
      val fold = foldArgName(name)
      return if (fold in sharedFolds) null else byFold[fold]
    }

    /** Whether [name] reaches two arguments the fold cannot tell apart. */
    fun foldIsShared(
      name: String,
      pinned: Boolean,
    ): Boolean = !pinned && name !in byName && foldArgName(name) in sharedFolds

    /** Explicitly passed argument names no field took. */
    fun unclaimed(): List<String> = bindings.filterNot { it.fromDefault || it.name in claimed }.map { it.name }

    /** Every argument name the call site passed, captured defaults included. */
    fun passed(): List<String> = bindings.map { it.name }
  }

  private const val TWO_TO_63 = 9.223372036854775808E18

  /** The number types that hold no fraction, which [decodeObject] reads no float into, `5.0` included. */
  private val INTEGER_TYPES: Set<Class<*>> =
    setOf(
      java.lang.Byte::class.java,
      java.lang.Short::class.java,
      java.lang.Integer::class.java,
      java.lang.Long::class.java,
      java.lang.Byte.TYPE,
      java.lang.Short.TYPE,
      java.lang.Integer.TYPE,
      java.lang.Long.TYPE,
      java.math.BigInteger::class.java,
      java.util.concurrent.atomic.AtomicInteger::class.java,
      java.util.concurrent.atomic.AtomicLong::class.java,
    )

  private fun numberConverter(type: Class<*>): ((Number) -> Any)? =
    when (type) {
      java.lang.Byte::class.java -> { n -> fitting(n, Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong(), type).toByte() }
      java.lang.Short::class.java -> { n -> fitting(n, Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong(), type).toShort() }
      java.lang.Integer::class.java -> { n -> fitting(n, Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong(), type).toInt() }
      java.lang.Long::class.java -> { n -> fitting(n, Long.MIN_VALUE, Long.MAX_VALUE, type) }
      java.lang.Float::class.java -> { n ->
        n.toFloat().also { f ->
          // A float holds less than a double: a finite number it reads as infinity does not fit.
          require(!f.isInfinite() || n.toDouble().isInfinite()) { "The number $n does not fit Float" }
        }
      }
      java.lang.Double::class.java -> { n -> n.toDouble() }
      else -> null
    }

  /**
   * [n] as a long within [min] and [max], so a number that does not fit its type fails rather than wraps, saturates
   * or turns NaN into zero. A fraction keeps its whole part, as [Number.toLong] gives it.
   */
  private fun fitting(
    n: Number,
    min: Long,
    max: Long,
    type: Class<*>,
  ): Long {
    val value =
      when (n) {
        is java.math.BigInteger -> if (n.bitLength() < 64) n.toLong() else null
        // A long has at most 19 digits before the point, so a larger exponent is refused before it is expanded.
        is java.math.BigDecimal ->
          if (n.precision() - n.scale() > 19) null else n.toBigInteger().takeIf { it.bitLength() < 64 }?.toLong()
        // -2^63 is a long and 2^63 is not; both are exact doubles, so the bounds compare without rounding.
        is Double, is Float -> n.toDouble().takeIf { it.isFinite() && it >= -TWO_TO_63 && it < TWO_TO_63 }?.toLong()
        else -> n.toLong()
      }
    require(value != null && value in min..max) { "The number $n does not fit ${type.simpleName}" }
    return value
  }
}
