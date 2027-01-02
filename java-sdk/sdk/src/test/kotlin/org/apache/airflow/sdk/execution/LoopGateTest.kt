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

import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.LoopDecision
import org.apache.airflow.sdk.LoopTransport
import org.apache.airflow.sdk.NoopTask
import org.apache.airflow.sdk.UntilTask
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.LoopContext
import org.apache.airflow.sdk.execution.comm.LoopDecisionPayload
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.TaskState
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit

class StopWithReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "error 1e-07")
}

class ContinueWithReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(false, "error 0.5")
}

class FailingUntil : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision = throw IllegalStateException("model unavailable")
}

class NulReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "a\u0000b")
}

class LoneSurrogateReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "a\uD800b")
}

class EmptyReason : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ) = LoopDecision(true, "")
}

/** A gate written in Java can return null although [UntilTask.check] declares a LoopDecision. */
class NullDecision : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision = nothing()

  @Suppress("UNCHECKED_CAST")
  private fun <T> nothing(): T = null as T
}

/** Decides to continue, after [delay]. */
class SlowContinue : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision {
    Thread.sleep(delay.toMillis())
    return LoopDecision(false)
  }

  companion object {
    var delay: Duration = Duration.ofMillis(500)
  }
}

/** A clock that a log line moves past any timeout, once [check] has decided, standing for a slow log. */
object SlowLogClock {
  var now = 0L
  var decided = false

  fun nanoTime(): Long = now

  /** Log thresholds whose lookup moves the clock an hour once the gate has decided. */
  val thresholds =
    object : Map<String, Level> by emptyMap() {
      override fun get(key: String): Level? {
        if (decided) now += 3_600_000_000_000L
        return null
      }
    }
}

/** Decides to stop, at once, and lets a log line after it take an hour. */
class DecideThenSlowLog : UntilTask {
  override fun check(
    context: Context,
    client: Client,
  ): LoopDecision {
    SlowLogClock.decided = true
    return LoopDecision(true)
  }
}

class LoopGateTest {
  /** A loop whose gate is [gate], or a counting one when [gate] is null, and the gate's task ID. */
  private fun bundle(gate: Class<out UntilTask>?): Pair<Bundle, String> {
    val dag = DagDef("loop_dag")
    val refine = dag.loop("refine", 3)
    refine.task<Void>("evaluate", NoopTask::class.java)
    val gateId = gate?.let { refine.until("check", it).def.id } ?: "refine.__loop_gate"
    return Bundle(listOf(dag)) to gateId
  }

  private fun run(
    gate: Class<out UntilTask>?,
    index: Int?,
    shouldRetry: Boolean = false,
    executionTimeout: Double? = null,
    nanoTime: () -> Long = System::nanoTime,
  ): Any {
    val (bundle, gateId) = bundle(gate)
    val details =
      StartupDetails().also {
        it.ti =
          TaskInstance().also { ti ->
            ti.id = UUID.randomUUID()
            ti.dagId = "loop_dag"
            ti.runId = "run1"
            ti.taskId = gateId
            ti.tryNumber = 1
          }
        it.tiContext =
          TIRunContext().also { context ->
            context.dagRun =
              DagRun().also { run ->
                run.dagId = "loop_dag"
                run.runId = "run1"
              }
            context.shouldRetry = shouldRetry
            context.executionTimeout = executionTimeout
            context.loop =
              index?.let { i ->
                LoopContext().also { loop ->
                  loop.index = i
                  loop.maxIterations = 3
                  loop.terminalTaskId = "refine.evaluate"
                }
              }
          }
      }
    return runTask(bundle, details, Client(details, LoopTransport()), nanoTime)
  }

  private fun decision(
    stop: Boolean,
    reason: String? = null,
  ) = LoopDecisionPayload().also {
    it.stop = stop
    it.reason = reason
  }

  @Test
  fun `a counting gate continues until the last iteration`() {
    for ((index, stop) in listOf(2 to false, 3 to true)) {
      val result = run(null, index)
      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Assertions.assertEquals(decision(stop), (result as SucceedTask).loopDecision, "iteration $index")
    }
  }

  @Test
  fun `a gate sends the decision of its until task`() {
    val result = run(StopWithReason::class.java, 1)
    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(decision(true, "error 1e-07"), (result as SucceedTask).loopDecision)
  }

  @Test
  fun `a gate sends an empty reason as no reason`() {
    val result = run(EmptyReason::class.java, 1)
    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(decision(true), (result as SucceedTask).loopDecision)
  }

  @Test
  fun `a gate fails without a retry when it can decide nothing valid`() {
    val cases =
      listOf(
        Triple(ContinueWithReason::class.java, 3, decision(false, "error 0.5")),
        Triple(StopWithReason::class.java, null, null),
        Triple(NullDecision::class.java, 1, null),
        Triple(NulReason::class.java, 1, null),
        Triple(LoneSurrogateReason::class.java, 1, null),
      )
    for ((gate, index, sent) in cases) {
      val result = run(gate, index, shouldRetry = true)
      Assertions.assertInstanceOf(TaskState::class.java, result, "${gate.simpleName} at $index")
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
      Assertions.assertEquals(sent, result.loopDecision, "${gate.simpleName} at $index")
    }
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun `a gate that decides after its execution_timeout fails and starts no iteration`() {
    val result = run(SlowContinue::class.java, 1, executionTimeout = 0.1)

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertNull(result.loopDecision, "the decision to continue never reaches Airflow")
  }

  @Test
  fun `a gate that decides in time keeps its decision however long logging it takes`() {
    val savedNamed = Log.namedThresholds
    Log.namedThresholds = SlowLogClock.thresholds
    try {
      val result = run(DecideThenSlowLog::class.java, 1, executionTimeout = 10.0, nanoTime = SlowLogClock::nanoTime)

      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Assertions.assertEquals(decision(true), (result as SucceedTask).loopDecision)
    } finally {
      SlowLogClock.decided = false
      Log.namedThresholds = savedNamed
    }
  }

  @Test
  fun `a gate whose until task throws retries`() {
    Assertions.assertInstanceOf(RetryTask::class.java, run(FailingUntil::class.java, 1, shouldRetry = true))
  }
}
