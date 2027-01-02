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

import com.fasterxml.jackson.annotation.JsonCreator
import com.fasterxml.jackson.annotation.JsonProperty
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.FakeXComTransport
import org.apache.airflow.sdk.LoopTransport
import org.apache.airflow.sdk.MapFn
import org.apache.airflow.sdk.MappedInput
import org.apache.airflow.sdk.MissingXComException
import org.apache.airflow.sdk.SourceNode
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskInput
import org.apache.airflow.sdk.XComSequence
import org.apache.airflow.sdk.execution.comm.ArgBindingsFailed
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.internal.Refs
import org.apache.airflow.sdk.internal.TaskArgs
import org.apache.airflow.sdk.internal.TypeRef
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.util.UUID
import org.apache.airflow.sdk.execution.Client as Transport

/** The shape the annotation processor generates for a task method: it reads its parameters, then does its work. */
internal class ProbeTask : Task {
  override fun execute(
    context: Context,
    client: Client,
  ) {
    body(context, client)
  }

  companion object {
    var body: (Context, Client) -> Unit = { _, _ -> }
  }
}

/** A TaskInput, which a mapped task takes whole: one object for each instance. */
internal class MeasureInput : TaskInput {
  @JvmField var name: String? = null

  @JvmField var size: Long = 0
}

internal class Scored
  @JsonCreator
  constructor(
    @JsonProperty("name") val name: String?,
    @JsonProperty("points") val points: Long,
  )

/** Answers [ResolveArgBindings][Transport.resolveArgBindings] from [answer], and serves sequences like a loop does. */
internal class ResolvingTransport(
  sequence: List<Any?> = emptyList(),
  val answer: (Map<String, Any?>) -> ArgBindingsReply,
) : Transport by LoopTransport(sequence = sequence) {
  val documents = mutableListOf<Map<String, Any?>>()

  override fun resolveArgBindings(document: Map<String, Any?>): ArgBindingsReply {
    documents += document
    return answer(document)
  }
}

internal class MappedRuntimeTest {
  private val stored = listOf(param("bucket"), param("path"))

  private fun param(name: String) = mapOf("name" to name, "kind" to "param")

  private fun literal(
    name: String,
    value: Any?,
    applyMap: Boolean = false,
  ) = mapOf("name" to name, "kind" to "literal", "value" to value, "apply_map" to applyMap)

  private fun resolved(vararg bindings: Map<String, Any?>) = ArgBindingsReply.Resolved(bindings.toList())

  @BeforeEach
  fun reset() {
    ProbeTask.body = { _, _ -> }
    MapFns.CALLS.set(0)
  }

  /** A bundle whose Dag `test_dag` has the mapped task `measure`, over the parameters [names] and what they are given. */
  private fun bundleOf(
    names: List<String>,
    inputs: (producer: TaskDef) -> List<MappedInput>,
  ): Bundle {
    val dag = DagDef("test_dag")
    Refs.record(dag, listOf("files", "measure"), emptyList()) {
      val producer = Refs.node<Any>("", TaskDef("files", ProbeTask::class.java)).def
      Refs.callMapped<Any>("", TaskDef("measure", ProbeTask::class.java), names, inputs(producer))
    }
    return Bundle(listOf(dag))
  }

  private val defaultInputs = { files: TaskDef -> listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Of(files))) }

  private fun literalsOf(vararg items: Any?) = { _: TaskDef -> items.map { MappedInput.Expand(SourceNode.Items(listOf(it))) } }

  private fun details(
    mapIndex: Int = 1,
    bindings: List<Map<String, Any?>>? = stored,
    shouldRetry: Boolean = false,
  ) = StartupDetails().also {
    it.ti =
      TaskInstance().also { ti ->
        ti.id = UUID.randomUUID()
        ti.dagId = "test_dag"
        ti.taskId = "measure"
        ti.runId = "r"
        ti.tryNumber = 1
        ti.mapIndex = mapIndex
      }
    it.dagRelPath = "dags/test.jar"
    it.tiContext =
      TIRunContext().also { ctx ->
        ctx.dagRun =
          DagRun().also { run ->
            run.dagId = "test_dag"
            run.runId = "r"
          }
        ctx.argBindings = bindings
        ctx.shouldRetry = shouldRetry
      }
  }

  private fun run(
    bundle: Bundle,
    transport: ResolvingTransport,
    details: StartupDetails = details(),
  ): Any =
    runTask(
      bundle,
      details,
      org.apache.airflow.sdk
        .Client(details, transport),
    )

  private fun state(result: Any) = (result as TaskState).state

  @Test
  @DisplayName("Should resolve a mapped instance through the supervisor and give the task what came back")
  fun shouldBindResolvedLiterals() {
    var seen: List<Any?>? = null
    ProbeTask.body = { context, client ->
      val args = TaskArgs.of(context, client, 2)
      seen = listOf(args.get(0, String::class.java), args.get(1, String::class.java))
    }
    val transport = ResolvingTransport { resolved(literal("bucket", "raw"), literal("path", "b")) }

    val result = run(bundleOf(listOf("bucket", "path"), defaultInputs), transport)

    assertInstanceOf(SucceedTask::class.java, result)
    assertEquals(listOf("raw", "b"), seen)
    assertEquals(1, transport.documents.size)
  }

  @Test
  @DisplayName("Should send the Dag as the Dag processor stored it, in the document the sidecar reads")
  fun shouldSendTheDagDocument() {
    val transport = ResolvingTransport { resolved(literal("bucket", "raw"), literal("path", "a")) }

    run(bundleOf(listOf("bucket", "path"), defaultInputs), transport)

    val document = transport.documents.single()
    assertEquals(3, document["__version"])
    @Suppress("UNCHECKED_CAST")
    val dag = document["dag"] as Map<String, Any?>
    assertEquals("test_dag", dag["dag_id"])
    assertEquals("dags/test.jar", dag["fileloc"])
    assertEquals("dags/test.jar", dag["relative_fileloc"])
    @Suppress("UNCHECKED_CAST")
    val task = (dag["tasks"] as List<Map<String, Any?>>).map { it["__var"] as Map<String, Any?> }.single { it["task_id"] == "measure" }
    assertEquals(true, task["_is_mapped"])
    // What the Dag processor stored and what the runtime sends must agree, or Airflow refuses the instance.
    assertEquals(stored, task["_arg_bindings"])
  }

  @Test
  @DisplayName("Should send nothing for a task that is not mapped, a stub handler, no map index or no stored bindings")
  fun shouldSendNothingWhenNotAMappedInstance() {
    val unmapped = Bundle(listOf(DagDef("test_dag").addTask(TaskDef("measure", ProbeTask::class.java))))
    val mapped = bundleOf(listOf("bucket", "path"), defaultInputs)
    val cases =
      listOf(
        "unmapped task" to { transport: ResolvingTransport -> run(unmapped, transport, details(-1, null)) },
        "unmapped task with a map index" to { t: ResolvingTransport -> run(unmapped, t, details(2, listOf(literal("bucket", "x")))) },
        "map index -1" to { t: ResolvingTransport -> run(mapped, t, details(mapIndex = -1)) },
        "no stored bindings" to { t: ResolvingTransport -> run(mapped, t, details(bindings = null)) },
        "empty bindings" to { t: ResolvingTransport -> run(mapped, t, details(bindings = emptyList())) },
      )
    for ((label, execute) in cases) {
      val transport = ResolvingTransport { error("nothing should be asked") }

      execute(transport)

      assertEquals(emptyList<Any?>(), transport.documents, label)
    }
  }

  @Test
  @DisplayName("Should give a sequence binding to an XComSequence parameter, reading nothing until it is used")
  fun shouldBindSequence() {
    var sizes: XComSequence<Long>? = null
    ProbeTask.body = { context, client ->
      sizes = TaskArgs.of(context, client, 2).require(1, object : TypeRef<XComSequence<Long>>() {})
    }
    val transport =
      ResolvingTransport(sequence = listOf(1L, 2L)) {
        resolved(literal("bucket", "raw"), mapOf("name" to "path", "kind" to "sequence", "task_id" to "producer"))
      }

    run(bundleOf(listOf("bucket", "path"), defaultInputs), transport)

    assertEquals(listOf(1L, 2L), sizes!!.toList())
  }

  @Test
  @DisplayName("Should end the instance as Airflow says when it cannot resolve the arguments, whatever retries allow")
  fun shouldEndAsTheOutcomeSays() {
    val cases =
      listOf(
        Triple(ArgBindingsFailed.Outcome.SKIP, true, TaskState.State.SKIPPED),
        Triple(ArgBindingsFailed.Outcome.SKIP, false, TaskState.State.SKIPPED),
        Triple(ArgBindingsFailed.Outcome.FAIL, false, TaskState.State.FAILED),
        Triple(ArgBindingsFailed.Outcome.FAIL_WITHOUT_RETRY, false, TaskState.State.FAILED),
        Triple(ArgBindingsFailed.Outcome.FAIL_WITHOUT_RETRY, true, TaskState.State.FAILED),
      )
    for ((outcome, shouldRetry, expected) in cases) {
      var ran = false
      ProbeTask.body = { _, _ -> ran = true }
      val transport = ResolvingTransport { ArgBindingsReply.Failed(outcome, "no such file") }

      val result = run(bundleOf(listOf("bucket", "path"), defaultInputs), transport, details(shouldRetry = shouldRetry))

      assertEquals(expected, state(result), "$outcome shouldRetry=$shouldRetry")
      assertEquals(false, ran, "$outcome shouldRetry=$shouldRetry")
    }
    val retried =
      run(
        bundleOf(listOf("bucket", "path"), defaultInputs),
        ResolvingTransport { ArgBindingsReply.Failed(ArgBindingsFailed.Outcome.FAIL, "boom") },
        details(shouldRetry = true),
      )
    assertInstanceOf(RetryTask::class.java, retried)
  }

  @Test
  @DisplayName("Should apply the callables of the map that fills a parameter, in order, once per instance")
  fun shouldApplyCallables() {
    val cases =
      mapOf(
        listOf(MapFns.length()) to 5,
        listOf(MapFns.length(), MapFns.twice()) to 10,
        listOf(MapFns.length(), MapFns.twice(), MapFns.describe()) to "n=10",
      )
    for ((functions, expected) in cases) {
      MapFns.CALLS.set(0)
      var seen: List<Any?>? = null
      ProbeTask.body = { context, client ->
        val args = TaskArgs.of(context, client, 2)
        // Read twice: the callables run once per instance, not once per read.
        args.get(1, Any::class.java)
        seen = listOf(args.get(0, String::class.java), args.get(1, Any::class.java))
      }
      val inputs = { files: TaskDef ->
        listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Mapped(SourceNode.Of(files), functions)))
      }
      val transport = ResolvingTransport { resolved(literal("bucket", "raw"), literal("path", "hello", applyMap = true)) }

      val result = run(bundleOf(listOf("bucket", "path"), inputs), transport)

      assertInstanceOf(SucceedTask::class.java, result, "${functions.size} callables")
      assertEquals(listOf("raw", expected), seen, "${functions.size} callables")
      assertEquals(1, MapFns.CALLS.get(), "${functions.size} callables")
    }
  }

  internal fun runWithCallable(
    function: MapFn<*, *>,
    element: Any?,
    shouldRetry: Boolean = false,
    transport: ResolvingTransport = ResolvingTransport { resolved(literal("bucket", "raw"), literal("path", element, applyMap = true)) },
  ): Any {
    val inputs = { files: TaskDef ->
      listOf(MappedInput.Value("raw"), MappedInput.Expand(SourceNode.Mapped(SourceNode.Of(files), listOf(function))))
    }
    return run(bundleOf(listOf("bucket", "path"), inputs), transport, details(shouldRetry = shouldRetry))
  }

  @Test
  @DisplayName("Should skip the instance when a callable throws AirflowSkipException, though retries allow")
  fun shouldSkipFromCallable() {
    var ran = false
    ProbeTask.body = { _, _ -> ran = true }

    val result = runWithCallable(MapFns.skipEmpty(), "", shouldRetry = true)

    assertEquals(TaskState.State.SKIPPED, state(result))
    assertEquals(false, ran)
  }

  @Test
  @DisplayName("Should fail the instance with the task's retries when a callable throws, a checked exception included")
  fun shouldFailFromCallable() {
    for ((function, element) in listOf(MapFns.checkedFailure() to "x", MapFns.uncheckedFailure() to 3L)) {
      var ran = false
      ProbeTask.body = { _, _ -> ran = true }

      val retried = runWithCallable(function, element, shouldRetry = true)
      val failed = runWithCallable(function, element, shouldRetry = false)

      assertInstanceOf(RetryTask::class.java, retried)
      assertEquals(TaskState.State.FAILED, state(failed))
      assertEquals(false, ran)
    }
  }

  @Test
  @DisplayName("Should log the stack trace of the exception a failing callable threw, as a failing task's is logged")
  fun shouldLogCallableTrace() {
    ProbeTask.body = { _, _ -> }
    LogSender.messages.clear()

    runWithCallable(MapFns.uncheckedFailure(), 3L)

    val logged = LogSender.messages.single { it.event.startsWith("Map callable 1 of argument") }
    assertTrue((logged.arguments["trace"] as String).contains("MapFns"), "${logged.arguments}")
  }

  @Test
  @DisplayName("Should hand a task what a callable returned unchanged, a Map.Entry or an Optional, as Python does")
  fun shouldPassCallableResultThrough() {
    var seen: Any? = null
    ProbeTask.body = { context, client ->
      seen = TaskArgs.of(context, client, 2).get(1, object : TypeRef<Map.Entry<String, Long>>() {})
    }
    runWithCallable(MapFns.entry(), "a")
    assertEquals(java.util.Map.entry("a", 1L), seen)

    ProbeTask.body = { context, client ->
      seen = TaskArgs.of(context, client, 2).get(1, object : TypeRef<java.util.Optional<String>>() {})
    }
    runWithCallable(MapFns.optional(), "b")
    assertEquals(java.util.Optional.of("b"), seen)
  }

  @Test
  @DisplayName("Should decode the element into the class the first callable takes: a number, an object, a named class")
  fun shouldDecodeElementForCallable() {
    var seen: Any? = null
    ProbeTask.body = { context, client -> seen = TaskArgs.of(context, client, 2).get(1, Any::class.java) }

    runWithCallable(MapFns.twice(), 21L)
    assertEquals(42, seen)

    runWithCallable(MapFns.rowName(), mapOf("name" to "x", "size" to 3L))
    assertEquals("x:3", seen)

    // A named class finds the element class through a sub-interface or a generic base class too.
    runWithCallable(MapFns.RowNameViaInterface(), mapOf("name" to "y", "size" to 4L))
    assertEquals("y/4", seen)

    runWithCallable(MapFns.RowNameViaBase(), mapOf("name" to "z", "size" to 5L))
    assertEquals("z|5", seen)

    // A variable a subclass fixes is replaced wherever it is, inside a List<T> included.
    seen = null
    runWithCallable(MapFns.FirstName(), listOf(mapOf("name" to "v", "size" to 7L)))
    assertEquals("v", seen)

    // A Kotlin lambda given to MapFn with its classes, the form the SDK reads.
    seen = null
    runWithCallable(MapFn<MapFns.Row, String> { it.name + "!" }, mapOf("name" to "k", "size" to 1L))
    assertEquals("k!", seen)

    // A bound with type arguments, a bound reached through another variable, and an owner type's variable.
    seen = null
    runWithCallable(MapFns.ListBound<List<MapFns.Row>>(), listOf(mapOf("name" to "b", "size" to 2L)))
    assertEquals("b*", seen)
    seen = null
    runWithCallable(MapFns.Chained<MapFns.Row, MapFns.Row>(), mapOf("name" to "c", "size" to 3L))
    assertEquals("c~", seen)
    seen = null
    runWithCallable(MapFns.OuterRow().RowInner(), mapOf("name" to "o", "size" to 4L))
    assertEquals("o^", seen)

    // A callable that names nothing gets the element untyped, a map for an object.
    seen = null
    runWithCallable(MapFns.RawFn(), mapOf("name" to "r"))
    assertEquals("a map", seen)

    // A type variable no class fixes takes its bound.
    seen = null
    runWithCallable(MapFns.Label<MapFns.Row>(), mapOf("name" to "w", "size" to 6L))
    assertEquals("w#6", seen)

    runWithCallable(MapFns.Describe(), 7L)
    assertEquals("int 7", seen)

    // A callable that exposes no class takes the element as it came.
    runWithCallable(MapFn<Any?, Any?> { it.toString() + "!" }, 7L)
    assertEquals("7!", seen)
  }

  @Test
  @DisplayName("Should fail the instance when the element does not fit the class the callable takes")
  fun shouldFailWhenElementDoesNotFitCallable() {
    // A key the object leaves out is an error, as Python fails a missing argument.
    for (element in listOf(mapOf("name" to "x"), mapOf("points" to 1L), mapOf("name" to "x", "points" to null))) {
      val result = runWithCallable(MapFns.scoredName(), element, shouldRetry = true)

      assertInstanceOf(RetryTask::class.java, result, "$element")
    }
    assertEquals(TaskState.State.FAILED, state(runWithCallable(MapFns.scoredName(), mapOf("name" to "x"))))
  }

  @Test
  @DisplayName("Should refuse apply_map for a parameter whose source has no map, without a retry")
  fun shouldRefuseApplyMapWithoutCallables() {
    val transport = ResolvingTransport { resolved(literal("bucket", "raw"), literal("path", "a", applyMap = true)) }

    val result = run(bundleOf(listOf("bucket", "path"), defaultInputs), transport, details(shouldRetry = true))

    assertEquals(TaskState.State.FAILED, state(result))
  }

  @Test
  @DisplayName("Should refuse a result that holds a kind or a field the SDK cannot bind, or an unresolved param, without a retry")
  fun shouldRefuseUnbindableResults() {
    val bad =
      listOf(
        listOf(literal("bucket", "raw"), mapOf("name" to "path", "kind" to "kwargs")),
        listOf(literal("bucket", "raw"), mapOf("name" to "path", "kind" to "mystery")),
        listOf(literal("bucket", "raw"), literal("path", "a") + ("spread" to true)),
        listOf(literal("bucket", "raw"), literal("path", "a") + ("kwarg" to "x")),
        listOf(literal("bucket", "raw"), literal("path", "a") + ("fallback" to 1L)),
        listOf(literal("bucket", "raw"), literal("path", "a") + ("surprise" to 1L)),
        listOf(literal("bucket", "raw"), param("path")),
      )
    for (bindings in bad) {
      var ran = false
      ProbeTask.body = { context, client ->
        TaskArgs.of(context, client, 2).get(1, String::class.java)
        ran = true
      }
      val transport = ResolvingTransport { resolved(*bindings.toTypedArray()) }

      val result = run(bundleOf(listOf("bucket", "path"), defaultInputs), transport, details(shouldRetry = true))

      assertEquals(TaskState.State.FAILED, state(result), "$bindings")
      assertEquals(false, ran, "$bindings")
    }
  }

  @Test
  @DisplayName("Should refuse a result whose bindings differ from the stored ones in count, name or order, without a retry")
  fun shouldRefuseMismatchedBindings() {
    val cases =
      listOf(
        listOf(literal("bucket", "raw")),
        listOf(literal("path", "a"), literal("bucket", "raw")),
        listOf(literal("bucket", "raw"), literal("other", "a")),
        listOf(literal("bucket", "raw"), literal("path", "a"), literal("extra", 1L)),
      )
    for (bindings in cases) {
      val transport = ResolvingTransport { resolved(*bindings.toTypedArray()) }

      val result = run(bundleOf(listOf("bucket", "path"), defaultInputs), transport, details(shouldRetry = true))

      assertEquals(TaskState.State.FAILED, state(result), "$bindings")
    }
  }

  @Test
  @DisplayName("Should decode a dict element into Map.Entry, a zip element into a List and a number into its type")
  fun shouldDecodeElements() {
    var seen: List<Any?>? = null
    ProbeTask.body = { context, client ->
      val args = TaskArgs.of(context, client, 4)
      seen =
        listOf(
          args.get(0, object : TypeRef<Map.Entry<String, Long>>() {}),
          args.get(1, object : TypeRef<List<Any?>>() {}),
          args.get(2, object : TypeRef<List<Number>>() {}),
          args.get(3, Integer::class.java),
        )
    }
    val transport =
      ResolvingTransport {
        resolved(
          literal("a", listOf("size", 5L)),
          literal("b", listOf(1L, 2.5, "x", null)),
          literal("c", listOf(1L, 2.5)),
          literal("d", 7L),
        )
      }
    run(
      bundleOf(listOf("a", "b", "c", "d"), literalsOf(1L, 1L, 1L, 1L)),
      transport,
      details(bindings = listOf("a", "b", "c", "d").map(::param)),
    )

    assertEquals(
      listOf(java.util.Map.entry("size", 5L), listOf(1L, 2.5, "x", null), listOf<Number>(1L, 2.5), 7),
      seen,
    )
  }

  @Test
  @DisplayName("Should read a null element as null for a boxed parameter and refuse it for a primitive one")
  fun shouldReadNullElement() {
    var boxed: Any? = "unset"
    var failure: Throwable? = null
    ProbeTask.body = { context, client ->
      val args = TaskArgs.of(context, client, 1)
      boxed = args.get(0, java.lang.Long::class.java)
      failure = runCatching { args.require(0, java.lang.Long::class.java) }.exceptionOrNull()
    }
    val transport = ResolvingTransport { resolved(literal("x", null)) }

    run(bundleOf(listOf("x"), literalsOf(1L)), transport, details(bindings = listOf(param("x"))))

    assertNull(boxed)
    assertInstanceOf(MissingXComException::class.java, failure)
  }

  @Test
  @DisplayName("Should fail the instance for an object that leaves out a key or has null for a primitive field")
  fun shouldFailObjectsThatDoNotFit() {
    val bad =
      listOf(
        mapOf("points" to 1L),
        mapOf("name" to "x"),
        mapOf("name" to "x", "points" to null),
        mapOf(
          "name" to "x",
          "points" to 1L,
          "more" to 2L,
        ),
      )
    for (element in bad) {
      var ran = false
      ProbeTask.body = { context, client ->
        TaskArgs.of(context, client, 1).get(0, Scored::class.java)
        ran = true
      }
      val transport = ResolvingTransport { resolved(literal("x", element)) }

      val result =
        run(
          bundleOf(listOf("x"), literalsOf(1L)),
          transport,
          details(bindings = listOf(param("x")), shouldRetry = true),
        )

      assertInstanceOf(RetryTask::class.java, result, "$element")
      assertEquals(false, ran, "$element")
    }
  }

  @Test
  @DisplayName("Should give a TaskInput parameter its one binding as a whole object")
  fun shouldBindTaskInputAsWholeObject() {
    var seen: MeasureInput? = null
    ProbeTask.body =
      { context, client ->
        seen =
          org.apache.airflow.sdk.internal.ArgValues
            .bindInput(context, client, MeasureInput::class.java)
      }
    val transport = ResolvingTransport { resolved(literal("input", mapOf("name" to "x", "size" to 3L))) }

    run(
      bundleOf(listOf("input"), literalsOf(1L)),
      transport,
      details(bindings = listOf(param("input"))),
    )

    assertEquals("x", seen!!.name)
    assertEquals(3L, seen!!.size)
  }

  @Test
  @DisplayName("Should default a key a TaskInput object leaves out: only constructor-built types fail on a missing key")
  fun shouldDefaultMissingKeyOfTaskInputFields() {
    var seen: MeasureInput? = null
    ProbeTask.body =
      { context, client ->
        seen =
          org.apache.airflow.sdk.internal.ArgValues
            .bindInput(context, client, MeasureInput::class.java)
      }
    val transport = ResolvingTransport { resolved(literal("input", mapOf("name" to "x"))) }

    run(bundleOf(listOf("input"), literalsOf(1L)), transport, details(bindings = listOf(param("input"))))

    assertEquals("x", seen!!.name)
    assertEquals(0L, seen!!.size)
  }

  @Test
  @DisplayName("Should fail without a retry a TaskInput task that has more than one parameter, which is a Dag-shape error")
  fun shouldRefuseTaskInputWithOtherParameters() {
    var ran = false
    ProbeTask.body = { context, client ->
      org.apache.airflow.sdk.internal.ArgValues
        .bindInput(context, client, MeasureInput::class.java)
      ran = true
    }
    val transport = ResolvingTransport { resolved(literal("a", mapOf("name" to "x")), literal("b", 1L)) }

    val result =
      run(bundleOf(listOf("a", "b"), literalsOf(1L, 1L)), transport, details(bindings = listOf(param("a"), param("b")), shouldRetry = true))

    assertEquals(TaskState.State.FAILED, state(result))
    assertEquals(false, ran)
  }

  @Test
  @DisplayName("Should keep binding a TaskInput by field name for a stub handler of a Python Dag")
  fun shouldKeepStubTaskInputByName() {
    var seen: MeasureInput? = null
    ProbeTask.body =
      { context, client ->
        seen =
          org.apache.airflow.sdk.internal.ArgValues
            .bindInput(context, client, MeasureInput::class.java)
      }
    val unmapped = Bundle(listOf(DagDef("test_dag").addTask(TaskDef("measure", ProbeTask::class.java))))
    val transport = ResolvingTransport { error("nothing should be asked") }

    run(unmapped, transport, details(bindings = listOf(literal("name", "x"), literal("size", 3L))))

    assertEquals("x", seen!!.name)
    assertEquals(3L, seen!!.size)
    assertEquals(emptyList<Any?>(), transport.documents)
  }

  @Test
  @DisplayName("Should let a skip from the task itself end the instance as skipped, as for any task")
  fun shouldSkipFromTask() {
    ProbeTask.body = { _, _ ->
      throw org.apache.airflow.sdk
        .AirflowSkipException("nothing to do")
    }
    val transport = ResolvingTransport { resolved(literal("bucket", "raw"), literal("path", "a")) }

    val result = run(bundleOf(listOf("bucket", "path"), defaultInputs), transport)

    assertEquals(TaskState.State.SKIPPED, state(result))
  }

  @Test
  @DisplayName("Should fail an instance Airflow answers with an error, with the task's retries")
  fun shouldFailWhenTheSupervisorErrors() {
    val transport =
      ResolvingTransport {
        throw org.apache.airflow.sdk
          .ApiError("[API_SERVER_ERROR] {status_code=503}")
      }

    val result = run(bundleOf(listOf("bucket", "path"), defaultInputs), transport, details(shouldRetry = true))

    assertInstanceOf(RetryTask::class.java, result)
  }

  @Test
  @DisplayName("Should leave FakeXComTransport unused: a mapped instance never reads an upstream's XCom itself")
  fun shouldNotReadXComsItself() {
    val reads = mutableListOf<String>()
    val inner = ResolvingTransport { resolved(literal("bucket", "raw"), literal("path", "a")) }
    val transport =
      object : Transport by inner {
        override fun getXCom(
          key: String,
          dagId: String,
          taskId: String,
          runId: String,
          mapIndex: Int?,
          includePriorDates: Boolean,
        ) = FakeXComTransport().getXCom(key, dagId, taskId, runId, mapIndex, includePriorDates).also { reads += taskId }
      }
    ProbeTask.body = { context, client -> TaskArgs.of(context, client, 2).get(1, String::class.java) }
    val details = details()

    runTask(
      bundleOf(listOf("bucket", "path"), defaultInputs),
      details,
      org.apache.airflow.sdk
        .Client(details, transport),
    )

    assertTrue(reads.isEmpty(), "$reads")
  }
}
