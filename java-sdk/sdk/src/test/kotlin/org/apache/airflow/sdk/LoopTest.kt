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

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.airflow.sdk.execution.comm.LoopContext
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.XComResult
import org.apache.airflow.sdk.execution.comm.XComSequenceIndexResult
import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.Loops
import org.apache.airflow.sdk.internal.Refs
import org.apache.airflow.sdk.internal.TaskArgs
import org.apache.airflow.sdk.internal.TypeRef
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Instant
import org.apache.airflow.sdk.execution.Client as Transport
import org.apache.airflow.sdk.execution.comm.TaskInstance as CommTaskInstance

class LoopMetrics {
  @JvmField var estimate: Double = 0.0
}

class LoopUntil : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true)
}

/** Serves the loop reads from canned values and records each request. */
internal class LoopTransport(
  private val xcoms: Map<String, Any?> = emptyMap(),
  private val previous: Map<String, Any?> = emptyMap(),
  private val sequence: List<Any?> = emptyList(),
) : Transport by FakeXComTransport(xcoms) {
  val requests = mutableListOf<String>()
  val xcomReads = mutableListOf<String>()

  override fun getXCom(
    key: String,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int?,
    includePriorDates: Boolean,
  ): XComResult {
    xcomReads += "$key $dagId/$runId/$taskId map=$mapIndex prior=$includePriorDates"
    return XComResult().also {
      it.key = key
      it.value = xcoms[taskId]
    }
  }

  override fun getXComCount(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    previousIteration: Boolean,
  ): Int {
    requests += "count $dagId/$runId/$taskId/$key previous=$previousIteration"
    return sequence.size
  }

  override fun getXComSequenceItem(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    offset: Int,
    previousIteration: Boolean,
  ): XComSequenceIndexResult? {
    requests += "item $taskId $offset previous=$previousIteration"
    // The supervisor counts a negative offset back from the end.
    val index = if (offset < 0) offset + sequence.size else offset
    return sequence.getOrNull(index)?.let { value -> XComSequenceIndexResult().also { it.root = value } }
  }

  override fun getXComSequenceSlice(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
    previousIteration: Boolean,
    start: Int?,
    stop: Int?,
  ): List<Any?> {
    requests += "slice $taskId previous=$previousIteration" + if (start == null && stop == null) "" else " [$start:$stop]"
    // The supervisor slices as Python does: a bound past the end is clamped.
    return sequence.subList((start ?: 0).coerceIn(0, sequence.size), (stop ?: sequence.size).coerceIn(0, sequence.size))
  }

  override fun getPreviousIterationXCom(
    dagId: String,
    runId: String,
    taskId: String,
    key: String,
  ): Any? {
    requests += "previous $dagId/$runId/$taskId/$key"
    return previous[taskId]
  }
}

class LoopTest {
  private fun refineDag(): Pair<DagDef, LoopRef> {
    val dag = DagDef("refine_dag")
    val refine = dag.loop("refine", 10)
    val improve = refine.task<Void>("improve", NoopTask::class.java)
    val evaluate = refine.task<Void>("evaluate", NoopTask::class.java)
    improve.before(evaluate)
    refine.until("accurate_enough", LoopUntil::class.java)
    refine.before(dag.task<Void>("cleanup", NoopTask::class.java))
    return dag to refine
  }

  @Suppress("UNCHECKED_CAST")
  private fun serialized(dag: DagDef): Map<String, Any?> {
    Bundle().register(dag)
    return serializeDag(dag, "", ".")
  }

  @Suppress("UNCHECKED_CAST")
  private fun task(
    data: Map<String, Any?>,
    taskId: String,
  ): Map<String, Any?> =
    (data["tasks"] as List<Map<String, Any?>>)
      .map { it["__var"] as Map<String, Any?> }
      .single { it["task_id"] == taskId }

  @Suppress("UNCHECKED_CAST")
  private fun group(
    data: Map<String, Any?>,
    groupId: String,
  ): Map<String, Any?> {
    val children = (data["task_group"] as Map<String, Any?>)["children"] as Map<String, List<Any?>>
    return children.getValue(groupId)[1] as Map<String, Any?>
  }

  @Test
  fun `a loop serializes its bound, its gate and its terminal task`() {
    val (dag, _) = refineDag()
    val data = serialized(dag)

    Assertions.assertEquals(
      mapOf(
        "max_iterations" to 10,
        "has_until" to true,
        "terminal_task_id" to "refine.evaluate",
        "gate_task_id" to "refine.accurate_enough",
      ),
      group(data, "refine")["loop"],
    )
    Assertions.assertEquals("LoopGateOperator", task(data, "refine.accurate_enough")["task_type"])
    Assertions.assertEquals("JavaOperator", task(data, "refine.improve")["task_type"])
    Assertions.assertEquals(listOf("refine.accurate_enough"), task(data, "refine.evaluate")["downstream_task_ids"])
    // An edge from the loop leaves from its gate, the only task of the loop that nothing in it runs after.
    Assertions.assertEquals(listOf("cleanup"), task(data, "refine.accurate_enough")["downstream_task_ids"])
  }

  @Test
  fun `every task of a loop says it does not expand, which Airflow reads off the terminal task`() {
    val (dag, _) = refineDag()
    val data = serialized(dag)
    for (taskId in listOf("refine.improve", "refine.evaluate", "refine.accurate_enough", "cleanup")) {
      Assertions.assertEquals(false, task(data, taskId)["_needs_expansion"], taskId)
    }
  }

  @Test
  fun `a loop without until counts with a gate named as Python names it`() {
    val dag = DagDef("poll_dag")
    val poll = dag.loop("poll", 3)
    poll.task<Void>("__loop_gate", NoopTask::class.java)
    val data = serialized(dag)

    Assertions.assertEquals(
      mapOf(
        "max_iterations" to 3,
        "has_until" to false,
        "terminal_task_id" to "poll.__loop_gate",
        "gate_task_id" to "poll.__loop_gate__1",
      ),
      group(data, "poll")["loop"],
    )
  }

  @Test
  fun `a gate whose ID is taken is refused`() {
    val dag = DagDef("collide")
    val refine = dag.loop("refine", 4)
    refine.task<Void>("check", NoopTask::class.java)

    Assertions.assertEquals(
      "Tasks in Dag have duplicate ID: refine.check",
      assertThrows<IllegalArgumentException> { refine.until("check", LoopUntil::class.java) }.message,
    )
    Assertions.assertNull(refine.gate)
  }

  @Test
  fun `registration refuses a gate setting that would change when the gate runs`() {
    val settings =
      mapOf<String, Any>(
        "trigger_rule" to "all_done",
        "depends_on_past" to true,
        "start_date" to Instant.EPOCH,
        "end_date" to Instant.EPOCH,
      )
    for ((key, value) in settings) {
      val dag = DagDef("etl")
      val body = dag.loop("body", 2)
      body.task<Void>("a", NoopTask::class.java)
      body.until("check", LoopUntil::class.java).config(key, value)
      Assertions.assertEquals(
        "The gate 'body.check' of loop 'body' of Dag 'etl' sets '$key', which would change when the gate runs; " +
          "the gate has to run after every iteration",
        assertThrows<IllegalArgumentException> { Bundle().register(dag) }.message,
      )
      Assertions.assertEquals(emptySet<TaskDef>(), dag.tasks.getValue("body.check").upstreams, key)
    }
  }

  @Test
  fun `registration refuses a gate that waits for downstream, which sets depends_on_past, and keeps one that does not`() {
    fun gated(value: Boolean): DagDef =
      DagDef("etl").also { dag ->
        val body = dag.loop("body", 2)
        body.task<Void>("a", NoopTask::class.java)
        body.until("check", LoopUntil::class.java).config("wait_for_downstream", value)
      }
    Assertions.assertEquals(
      "The gate 'body.check' of loop 'body' of Dag 'etl' sets 'wait_for_downstream', which sets depends_on_past and " +
        "would change when the gate runs; the gate has to run after every iteration",
      assertThrows<IllegalArgumentException> { Bundle().register(gated(true)) }.message,
    )
    Bundle().register(gated(false))
  }

  @Test
  fun `a task outside the loop that reads a body task waits for the gate`() {
    val dag = DagDef("data_edge")
    val refine = dag.loop("refine", 5)
    val improve = refine.task<Void>("improve", NoopTask::class.java)
    val evaluate = refine.task<Void>("evaluate", NoopTask::class.java)
    improve.before(evaluate)
    val report = dag.task<Void>("report", NoopTask::class.java)
    report.after(Label.of("history").on(evaluate))
    report.def.inputs += evaluate
    val data = serialized(dag)

    Assertions.assertEquals(listOf("report"), task(data, "refine.__loop_gate")["downstream_task_ids"])
    Assertions.assertEquals(listOf("refine.__loop_gate"), task(data, "refine.evaluate")["downstream_task_ids"])
    Assertions.assertEquals(mapOf("refine.__loop_gate" to mapOf("report" to mapOf("label" to "history"))), data["edge_info"])
  }

  @Test
  fun `registration rejects a loop that Airflow cannot run`() {
    val cases: Map<String, (DagDef) -> Unit> =
      mapOf(
        "end in exactly one task, its terminal task, but it ends in 'body.a', 'body.b'" to { dag ->
          val body = dag.loop("body", 2)
          body.task<Void>("a", NoopTask::class.java)
          body.task<Void>("b", NoopTask::class.java)
        },
        "Loop 'body' of Dag 'etl' holds no task besides its gate" to { dag -> dag.loop("body", 2) },
        "task 'body.a' is in the body of loop 'body', so an edge that only orders cannot lead from it to task 'after'" to
          { dag -> dag.loop("body", 2).task<Void>("a", NoopTask::class.java).before(dag.task<Void>("after", NoopTask::class.java)) },
        "task group 'body.inner' is in the body of loop 'body', so an edge that only orders cannot lead from it" to
          { dag ->
            val inner = dag.loop("body", 2).taskGroup("inner")
            inner.task<Void>("a", NoopTask::class.java)
            inner.before(dag.task<Void>("after", NoopTask::class.java))
          },
        "Task 'check' runs 'org.apache.airflow.sdk.LoopUntil', which decides whether a task loop goes on, but it is " +
          "not a loop's gate" to { dag -> dag.task<Void>("check", LoopUntil::class.java) },
      )
    cases.forEach { (message, build) ->
      val dag = DagDef("etl").also(build)
      val error = assertThrows<IllegalArgumentException> { Bundle().register(dag) }
      Assertions.assertTrue(message in error.message!!, "expected '$message' in '${error.message}'")
    }
  }

  @Test
  fun `a gate wired again returns the handle it was first wired as`() {
    val dag = DagDef("etl")
    val handles = mutableListOf<TaskRef<Void>>()
    Refs.record(dag, emptyList(), listOf("body"), mapOf("body" to 2)) {
      Refs.call<Any>("body", TaskDef("body.check", NoopTask::class.java), emptyList())
      repeat(2) { handles += Refs.gate("body", TaskDef("body.done", LoopUntil::class.java), emptyList()) }
    }
    Assertions.assertSame(handles[0], handles[1])
    val loop = group(serialized(dag), "body")["loop"] as Map<*, *>
    Assertions.assertEquals("body.done", loop["gate_task_id"])
  }

  @Test
  fun `a registration that fails leaves the loop to be settled again`() {
    val dag = DagDef("etl")
    val body = dag.loop("body", 2)
    val a = body.task<Void>("a", NoopTask::class.java)
    val taken = Bundle().register(DagDef("etl"))
    assertThrows<IllegalArgumentException> { taken.register(dag) }
    Assertions.assertEquals(setOf("body.a"), dag.tasks.keys)
    a.before(body.task<Void>("b", NoopTask::class.java))
    val loop = group(serialized(dag), "body")["loop"] as Map<*, *>
    Assertions.assertEquals("body.b", loop["terminal_task_id"])
    Assertions.assertEquals("body.__loop_gate", loop["gate_task_id"])
  }

  @Test
  fun `a registered loop takes no more tasks`() {
    val (dag, refine) = refineDag()
    Bundle().register(dag)
    Assertions.assertEquals(
      "Loop 'refine' of Dag 'refine_dag' is already registered, so its body cannot change; add task 'refine.late' before then",
      assertThrows<IllegalStateException> { refine.task<Void>("late", NoopTask::class.java) }.message,
    )
  }

  @Test
  fun `a loop in a task group is named under the group`() {
    val loop = DagDef("etl").taskGroup("outer").loop("inner", 3)
    Assertions.assertEquals("outer.inner", loop.id)
    Assertions.assertEquals(3, loop.maxIterations)
  }

  @Test
  fun `a loop rejects a bound below one, a loop inside it and a second gate`() {
    val dag = DagDef("etl")
    Assertions.assertEquals(
      "Loop 'body' of Dag 'etl' got maxIterations 0; a loop runs at least once",
      assertThrows<IllegalArgumentException> { dag.loop("body", 0) }.message,
    )
    val outer = dag.loop("outer", 2)
    Assertions.assertEquals(
      "Loop 'inner' of Dag 'etl' is inside loop 'outer', and loops do not nest",
      assertThrows<IllegalArgumentException> { outer.taskGroup("group").loop("inner", 2) }.message,
    )
    outer.until("check", LoopUntil::class.java)
    Assertions.assertEquals(
      "Loop 'outer' of Dag 'etl' already has gate 'outer.check'; call until once",
      assertThrows<IllegalStateException> { outer.until("again", LoopUntil::class.java) }.message,
    )
  }

  private fun details(
    loop: LoopContext?,
    taskId: String = "refine.improve",
  ) = StartupDetails().also { details ->
    details.ti =
      CommTaskInstance().also {
        it.dagId = "refine_dag"
        it.runId = "run1"
        it.taskId = taskId
        it.tryNumber = 1
      }
    details.tiContext = TIRunContext().also { it.loop = loop }
  }

  private fun loopAt(
    index: Int,
    mapped: Boolean = false,
  ) = LoopContext().also {
    it.index = index
    it.maxIterations = 10
    it.terminalTaskId = "refine.evaluate"
    it.terminalIsMapped = mapped
  }

  private fun loopOf(
    details: StartupDetails,
    transport: Transport,
    gate: Boolean = false,
  ): Context = taskContext().also { it.loopReader = readLoop(details, Client(details, transport), gate) }

  @Test
  fun `loop reads the previous iteration once`() {
    val transport = LoopTransport(previous = mapOf("refine.evaluate" to mapOf("estimate" to 1.5)))
    val context = loopOf(details(loopAt(2)), transport)

    val loop = context.loop()
    Assertions.assertSame(loop, context.loop())
    Assertions.assertEquals(2, loop.index)
    Assertions.assertEquals(10, loop.maxIterations)
    Assertions.assertEquals(1.5, loop.getPrevious(LoopMetrics::class.java)!!.estimate)
    Assertions.assertNull(loop.result)
    Assertions.assertEquals(listOf("previous refine_dag/run1/refine.evaluate/return_value"), transport.requests)
  }

  @Test
  fun `the first iteration has no previous result`() {
    val transport = LoopTransport()
    val loop = loopOf(details(loopAt(1)), transport).loop()
    Assertions.assertNull(loop.previous)
    Assertions.assertNull(loop.getPrevious(LoopMetrics::class.java))
    Assertions.assertEquals(emptyList<String>(), transport.requests)
  }

  @Test
  fun `a gate reads this iteration's result`() {
    val transport = LoopTransport(xcoms = mapOf("refine.evaluate" to mapOf("estimate" to 2.5)))
    val loop = loopOf(details(loopAt(1), "refine.check"), transport, gate = true).loop()
    Assertions.assertEquals(2.5, loop.getResult(LoopMetrics::class.java)!!.estimate)
  }

  @Test
  fun `a mapped terminal task's previous result is a sequence`() {
    val transport = LoopTransport(sequence = listOf(1, 2))
    val previous = loopOf(details(loopAt(2, mapped = true)), transport).loop().previous
    Assertions.assertInstanceOf(XComSequence::class.java, previous)
    Assertions.assertEquals(2, (previous as XComSequence<*>).length())
    Assertions.assertEquals(listOf("count refine_dag/run1/refine.evaluate/return_value previous=true"), transport.requests)
  }

  @Test
  fun `a declared Loop of XComSequence of T decodes each element of a mapped terminal's result`() {
    val transport = LoopTransport(sequence = listOf(mapOf("estimate" to 1.25)))
    val context = loopOf(details(loopAt(2, mapped = true)), transport)
    val loop = Loops.of(context, object : TypeRef<XComSequence<LoopMetrics>>() {})
    Assertions.assertEquals(1.25, loop.previous!!.get(0)!!.estimate)
  }

  @Test
  fun `a mapped terminal's result read as a type that cannot hold a sequence fails at the read`() {
    val transport = LoopTransport(sequence = listOf(mapOf("estimate" to 1.25)))
    val context = loopOf(details(loopAt(2, mapped = true)), transport)
    val message =
      "The loop's terminal task is mapped, so its result is an XComSequence of every mapped task's value, which " +
        "cannot be read as org.apache.airflow.sdk.LoopMetrics; declare XComSequence<E> instead"
    Assertions.assertEquals(
      message,
      assertThrows<IllegalStateException> { Loops.of(context, object : TypeRef<LoopMetrics>() {}) }.message,
    )
    val loop = context.loop()
    Assertions.assertEquals(message, assertThrows<IllegalStateException> { loop.getPrevious(LoopMetrics::class.java) }.message)
    Assertions.assertInstanceOf(XComSequence::class.java, loop.getPrevious(XComSequence::class.java))
    Assertions.assertInstanceOf(XComSequence::class.java, loop.getPrevious(Any::class.java))
  }

  @Test
  fun `loop fails outside a loop`() {
    val context = loopOf(details(null), LoopTransport())
    Assertions.assertEquals(
      "Task 't' does not run in a task loop",
      assertThrows<IllegalStateException> { context.loop() }.message,
    )
  }

  @Test
  fun `a sequence reads its values when asked and decodes each`() {
    val transport = LoopTransport(sequence = listOf(mapOf("estimate" to 1.5), mapOf("estimate" to 1.4)))
    val details = details(null)
    val sequence = Client(details, transport).getXComSequence(LoopMetrics::class.java, taskId = "refine.evaluate")
    Assertions.assertEquals(emptyList<String>(), transport.requests)

    Assertions.assertEquals(2, sequence.length())
    Assertions.assertEquals(2, sequence.length())
    Assertions.assertEquals(1.4, sequence.get(1)!!.estimate)
    Assertions.assertEquals(
      "Task 'refine.evaluate' has no 'return_value' value at offset 5",
      assertThrows<IndexOutOfBoundsException> { sequence.get(5) }.message,
    )
    Assertions.assertEquals(
      listOf(
        "count refine_dag/run1/refine.evaluate/return_value previous=false",
        "item refine.evaluate 1 previous=false",
        "item refine.evaluate 5 previous=false",
      ),
      transport.requests,
    )
  }

  @Test
  fun `toList reads every value in one call and decodes each`() {
    val transport = LoopTransport(sequence = listOf(mapOf("estimate" to 1.5), null, mapOf("estimate" to 1.4)))
    val sequence = Client(details(null), transport).getXComSequence(LoopMetrics::class.java, taskId = "refine.evaluate")

    Assertions.assertEquals(listOf(1.5, null, 1.4), sequence.toList().map { it?.estimate })
    Assertions.assertEquals(3, sequence.length())
    Assertions.assertEquals(listOf("slice refine.evaluate previous=false"), transport.requests)
  }

  @Test
  fun `a pushed sequence is stored as its values`() {
    val transport = LoopTransport(sequence = listOf(1, "two"))
    val sequence = Client(details(null), transport).getXComSequence(Any::class.java, taskId = "refine.evaluate")
    Assertions.assertEquals("""{"history":[1,"two"]}""", ObjectMapper().writeValueAsString(mapOf("history" to sequence)))
  }

  @Test
  fun `getXCom decodes the value into the type it is given`() {
    val transport = LoopTransport(xcoms = mapOf("evaluate" to mapOf("estimate" to 3.0)))
    Assertions.assertEquals(3.0, Client(details(null), transport).getXCom(LoopMetrics::class.java, taskId = "evaluate")!!.estimate)
  }

  @Test
  fun `the typed reads take the rest of getXCom's parameters`() {
    val transport = LoopTransport(xcoms = mapOf("evaluate" to mapOf("estimate" to 3.0)), sequence = listOf(1))
    val client = Client(details(null), transport)
    val read = client.getXCom(LoopMetrics::class.java, "metrics", "other_dag", "evaluate", "run2", 1, true)
    Assertions.assertEquals(3.0, read!!.estimate)
    Assertions.assertEquals(listOf("metrics other_dag/run2/evaluate map=1 prior=true"), transport.xcomReads)

    client.getXComSequence(Int::class.javaObjectType, "metrics", "other_dag", "evaluate", "run2").length()
    Assertions.assertEquals(listOf("count other_dag/run2/evaluate/metrics previous=false"), transport.requests)
  }

  @Test
  fun `a wired XComSequence parameter reads every iteration without pulling the upstream`() {
    val transport = LoopTransport(sequence = listOf(mapOf("estimate" to 1.5)))
    val dag = DagDef("refine_dag")
    val refine = dag.loop("refine", 3)
    val evaluate = refine.task<Any>("evaluate", NoopTask::class.java)
    val report = TaskDef("report", NoopTask::class.java)
    Refs.record(dag, listOf("report"), emptyList()) {
      Refs.call<Unit>("", Refs.readsSequences(report, listOf("history")), listOf("history"), evaluate)
    }
    val details = details(null, "report")
    val context = taskContext().also { it.taskDef = report }

    val history =
      TaskArgs.of(context, Client(details, transport), 1).get(0, object : TypeRef<XComSequence<LoopMetrics>>() {})!!
    Assertions.assertEquals(emptyList<String>(), transport.requests)
    Assertions.assertEquals(1.5, history.get(0)!!.estimate)
    Assertions.assertEquals(listOf("item refine.evaluate 0 previous=false"), transport.requests)
  }

  @Test
  fun `a declared Loop of T decodes the previous result into T`() {
    val transport = LoopTransport(previous = mapOf("refine.evaluate" to mapOf("estimate" to 1.25)))
    val context = loopOf(details(loopAt(3)), transport)
    val loop = Loops.of(context, LoopMetrics::class.java)
    Assertions.assertEquals(3, loop.index)
    Assertions.assertEquals(1.25, loop.previous!!.estimate)
  }

  @Test
  fun `registration checks how a task reads a loop task and what Loop of T it declares`() {
    fun wired(build: (DagDef) -> Unit): DagDef = DagDef("etl").also(build)
    val cases: Map<String, DagDef> =
      mapOf(
        "Task 'report' of Dag 'etl' reads task 'body.a' of loop 'body' from outside the loop, so it reads every " +
          "iteration; declare parameter 'value' as an XComSequence" to
          wired { dag ->
            val a = dag.loop("body", 2).task<Any>("a", NoopTask::class.java)
            Refs.record(dag, emptyList(), emptyList()) { Refs.call<Unit>("", TaskDef("report", NoopTask::class.java), listOf("value"), a) }
          },
        "Task 'report' of Dag 'etl' reads task 'a', which is in no loop, as an XComSequence" to
          wired { dag ->
            val a = dag.task<Any>("a", NoopTask::class.java)
            val report = Refs.readsSequences(TaskDef("report", NoopTask::class.java), listOf("history"))
            Refs.record(dag, emptyList(), emptyList()) { Refs.call<Unit>("", report, listOf("history"), a) }
          },
        "Task 'body.b' of Dag 'etl' reads task 'body.a' in the same loop 'body', so parameter 'value' takes one " +
          "iteration's result, not an XComSequence" to
          wired { dag ->
            val a = dag.loop("body", 2).task<Any>("a", NoopTask::class.java)
            val b = Refs.readsSequences(TaskDef("body.b", NoopTask::class.java), listOf("value"))
            Refs.record(dag, emptyList(), emptyList()) { Refs.call<Unit>("body", b, listOf("value"), a) }
          },
        "Task 'body.b' of Dag 'etl' declares Loop<String>, but the terminal task 'body.b' of loop 'body' returns Double" to
          wired { dag ->
            val body = dag.loop("body", 2)
            val b = Refs.loopTypes(TaskDef("body.b", NoopTask::class.java), Double::class.javaObjectType, String::class.java)
            body.adopt(b)
          },
      )
    cases.forEach { (message, dag) ->
      val error = assertThrows<IllegalArgumentException> { Bundle().register(dag) }
      Assertions.assertTrue(message in error.message!!, "expected '$message' in '${error.message}'")
    }
  }
}
