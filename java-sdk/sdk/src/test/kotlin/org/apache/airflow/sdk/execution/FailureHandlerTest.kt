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

import org.apache.airflow.sdk.AirflowFailException
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.RetryContext
import org.apache.airflow.sdk.RetryDecision
import org.apache.airflow.sdk.RetryPolicies
import org.apache.airflow.sdk.RetryPolicy
import org.apache.airflow.sdk.RetryRule
import org.apache.airflow.sdk.StoppableTask
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskTimeoutException
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.BundleInfo
import org.apache.airflow.sdk.execution.comm.ConnectionResult
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.RescheduleTask
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.execution.comm.TaskStateStoreResult
import org.apache.airflow.sdk.execution.comm.VariableResult
import org.apache.airflow.sdk.execution.comm.XComResult
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import sun.misc.Signal
import java.io.IOException
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.TimeUnit
import org.apache.airflow.sdk.Client as SdkClient

private val FAILED_AT: OffsetDateTime = OffsetDateTime.parse("2026-03-01T12:00:00Z")

/** A supervisor client that answers only the reschedule lookup, with [startDate], and records the try asked for. */
private class RescheduleClient(
  private val startDate: () -> OffsetDateTime?,
) : Client {
  val asked = mutableListOf<Int>()
  val executionTimeouts = mutableListOf<Double>()

  override fun setExecutionTimeout(seconds: Double) {
    executionTimeouts += seconds
  }

  override fun getTaskRescheduleStartDate(
    tiId: UUID,
    tryNumber: Int,
  ): OffsetDateTime? {
    asked += tryNumber
    return startDate()
  }

  override fun getConnection(id: String): ConnectionResult = throw UnsupportedOperationException()

  override fun getVariable(key: String): VariableResult? = throw UnsupportedOperationException()

  override fun setVariable(
    key: String,
    value: String,
    description: String?,
  ): Unit = throw UnsupportedOperationException()

  override fun deleteVariable(key: String): Unit = throw UnsupportedOperationException()

  override fun getXCom(
    key: String,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int?,
    includePriorDates: Boolean,
  ): XComResult = throw UnsupportedOperationException()

  override fun setXCom(
    key: String,
    value: Any?,
    dagId: String,
    taskId: String,
    runId: String,
    mapIndex: Int,
    dagResult: Boolean,
  ) = Unit

  override fun getTaskStateStore(
    tiId: UUID,
    key: String,
  ): TaskStateStoreResult? = throw UnsupportedOperationException()

  override fun setTaskStateStore(
    tiId: UUID,
    key: String,
    value: Any,
    expiresAt: OffsetDateTime?,
  ): Unit = throw UnsupportedOperationException()

  override fun deleteTaskStateStore(
    tiId: UUID,
    key: String,
  ): Unit = throw UnsupportedOperationException()

  override fun clearTaskStateStore(tiId: UUID): Unit = throw UnsupportedOperationException()

  override fun skipDownstreamTasks(taskIds: List<String>): Unit = throw UnsupportedOperationException()

  override fun triggerDagRun(
    dagId: String,
    runId: String,
    logicalDate: OffsetDateTime?,
    runAfter: OffsetDateTime?,
    conf: Map<String, Any?>?,
    resetDagRun: Boolean,
    note: String?,
  ): Boolean = throw UnsupportedOperationException()

  override fun getDagRunState(
    dagId: String,
    runId: String,
  ): String = throw UnsupportedOperationException()

  override fun isDagPaused(dagId: String): Boolean = true
}

private fun startupDetails(
  taskId: String = "task",
  adjust: TIRunContext.() -> Unit = {},
): StartupDetails =
  StartupDetails().also {
    it.ti =
      TaskInstance().also { o ->
        o.id = UUID.randomUUID()
        o.taskId = taskId
        o.dagId = "test_dag"
        o.runId = "run"
        o.tryNumber = 2
        o.dagVersionId = UUID.randomUUID()
      }
    it.dagRelPath = "/dev/null"
    it.bundleInfo =
      BundleInfo().also { info ->
        info.name = "bundle"
        info.version = "1"
      }
    it.startDate = FAILED_AT
    it.tiContext =
      TIRunContext().apply {
        dagRun =
          DagRun().apply {
            dagId = "test_dag"
            runId = "run"
          }
        maxTries = 3
        shouldRetry = true
        adjust()
      }
    it.sentryIntegration = ""
  }

private fun decide(decision: RetryDecision) = RetryPolicy { _, _ -> decision }

private fun failureHandler(
  settings: RetrySettings,
  client: Client = RescheduleClient { null },
  env: Map<String, String> = emptyMap(),
  adjust: TIRunContext.() -> Unit = {},
) = FailureHandler(startupDetails(adjust = adjust), settings, client, now = { FAILED_AT }, env = env::get)

private fun policy(p: RetryPolicy) = RetrySettings(p, null, null)

private fun failed(reason: String? = null) =
  TaskState().also {
    it.state = TaskState.State.FAILED
    it.endDate = FAILED_AT
    it.retryReason = reason
  }

private fun retried(
  delaySeconds: Double? = null,
  reason: String? = null,
) = RetryTask().also {
  it.endDate = FAILED_AT
  it.retryDelaySeconds = delaySeconds
  it.retryReason = reason
}

/** A message's fields, since the generated models compare by identity. */
private fun fields(message: Any): Map<String, Any?> =
  when (message) {
    is TaskState -> mapOf("type" to "TaskState", "state" to message.state, "end" to message.endDate, "reason" to message.retryReason)
    is RetryTask ->
      mapOf("type" to "RetryTask", "end" to message.endDate, "delay" to message.retryDelaySeconds, "reason" to message.retryReason)
    is RescheduleTask -> mapOf("type" to "RescheduleTask", "date" to message.rescheduleDate, "end" to message.endDate)
    else -> mapOf("type" to message.javaClass.simpleName)
  }

private fun assertMessage(
  want: Any,
  got: Any,
) = assertEquals(fields(want), fields(got))

class FailureHandlerTest {
  @Test
  @DisplayName("Should send what the decision says, and keep the error out of the retry reason")
  fun shouldSendWhatTheDecisionSays() {
    val error = IOException("boom")
    assertMessage(failed("bad credentials"), failureHandler(policy(decide(RetryDecision.fail("bad credentials")))).fail(error))
    assertMessage(
      retried(30.0, "rate limited"),
      failureHandler(policy(decide(RetryDecision.retry().delay(Duration.ofSeconds(30)).reason("rate limited")))).fail(error),
    )
    assertMessage(retried(0.0), failureHandler(policy(decide(RetryDecision.retry().delay(Duration.ZERO)))).fail(error))
    assertMessage(
      failed("rate limited"),
      failureHandler(policy(decide(RetryDecision.retry().reason("rate limited")))) { shouldRetry = false }.fail(error),
    )
    assertMessage(retried(), failureHandler(policy(decide(RetryDecision.useDefault()))).fail(error))
    assertMessage(retried(), failureHandler(RetrySettings(null, null, null)).fail(error))
    assertMessage(failed(), failureHandler(RetrySettings(null, null, null)) { shouldRetry = false }.fail(error))
    assertMessage(failed("bad �"), failureHandler(policy(decide(RetryDecision.fail("bad \uD800")))).fail(error))
  }

  @Test
  @DisplayName("Should send a retry with no wait as a retry_delay_seconds of 0, and leave an unset delay out")
  fun shouldSendAnImmediateRetryOnTheWire() {
    // The supervisor reads a missing retry_delay_seconds as the task's retry_delay, so a 0 must reach it.
    val wire = { message: Any ->
      val bytes = Frame.encodeRequest(1, message).flatMap { it.toByteArray().toList() }.toByteArray()
      Frame
        .decodeRaw(
          org.msgpack.core.buffer
            .ArrayBufferInput(bytes),
        ).rawBody as Map<*, *>
    }
    val now = failureHandler(policy(decide(RetryDecision.retry().delay(Duration.ZERO)))).fail(IOException())
    val unset = failureHandler(policy(decide(RetryDecision.retry()))).fail(IOException())

    assertEquals(0.0, wire(now)["retry_delay_seconds"])
    assertTrue("retry_delay_seconds" in wire(now))
    assertFalse("retry_delay_seconds" in wire(unset))
  }

  @Test
  @DisplayName("Should fail an AirflowFailException without asking the policy")
  fun shouldFailFastWithoutAskingThePolicy() {
    var asked = false
    val settings =
      policy { _, _ ->
        asked = true
        RetryDecision.retry()
      }

    assertMessage(failed(), failureHandler(settings).fail(object : AirflowFailException("REGION is not set") {}))
    assertFalse(asked)
  }

  @Test
  @DisplayName("Should give the policy the error and the try that failed")
  fun shouldGiveThePolicyTheTry() {
    var seen: Pair<Throwable, RetryContext>? = null
    val error = IOException("boom")
    failureHandler(
      policy { e, context ->
        seen = e to context
        RetryDecision.useDefault()
      },
    ).fail(error)

    val (gotError, context) = seen!!
    assertSame(error, gotError)
    assertEquals(2, context.tryNumber)
    assertEquals(3, context.maxTries)
    assertEquals("task", context.ti.taskId)
  }

  @Test
  @DisplayName("Should reschedule after the decision's delay, the task's retry_delay or [core] default_task_retry_delay")
  fun shouldRescheduleWithinItsBounds() {
    val reschedule = decide(RetryDecision.reschedule(3, null))
    val configured = mapOf(DEFAULT_TASK_RETRY_DELAY_ENV to "60")
    val cases =
      listOf(
        Triple(
          RetrySettings(decide(RetryDecision.reschedule(3, null).delay(Duration.ofMinutes(5))), null, null),
          configured,
          Duration.ofMinutes(5),
        ),
        Triple(RetrySettings(reschedule, null, Duration.ofMinutes(1)), configured, Duration.ofMinutes(1)),
        Triple(RetrySettings(reschedule, null, null), configured, Duration.ofSeconds(60)),
        // Python's conf.getint takes a float with a whole value.
        Triple(RetrySettings(reschedule, null, null), mapOf(DEFAULT_TASK_RETRY_DELAY_ENV to "60.0"), Duration.ofSeconds(60)),
        Triple(RetrySettings(reschedule, null, null), mapOf(DEFAULT_TASK_RETRY_DELAY_ENV to " "), Duration.ofSeconds(300)),
        Triple(RetrySettings(reschedule, null, null), emptyMap(), Duration.ofSeconds(300)),
      )
    cases.forEach { (settings, env, after) ->
      assertMessage(
        RescheduleTask().also {
          it.rescheduleDate = FAILED_AT.plus(after)
          it.endDate = FAILED_AT
        },
        failureHandler(settings, env = env) { taskRescheduleCount = 2 }.fail(IOException()),
      )
    }
  }

  @Test
  @DisplayName("Should read a [core] retry option as Python's conf.getint does")
  fun shouldReadAnOptionAsPython() {
    mapOf(
      "3" to 3,
      "+3" to 3,
      "-2" to -2,
      "3.0" to 3,
      "3." to 3,
      ".0" to 0,
      "1e3" to 1000,
      "1_000" to 1000,
      "1_000.0" to 1000,
      "2147483647" to Int.MAX_VALUE,
      "-2147483648" to Int.MIN_VALUE,
      "2147483647.0" to Int.MAX_VALUE,
    ).forEach { (raw, want) -> assertEquals(want, parseWholeNumber(raw), raw) }
    listOf(
      "3.5",
      ".5",
      "inf",
      "nan",
      "NaN",
      "Infinity",
      "1e400",
      "0x10",
      "0x1p4",
      "3d",
      "3f",
      "3.0d",
      "_1",
      "1_",
      "1__0",
      "1._0",
      "2147483648",
      "-2147483649",
      "2147483648.0",
      "",
      "three",
      "5m",
      "1e",
    ).forEach { raw -> assertNull(parseWholeNumber(raw), raw) }
  }

  @Test
  @DisplayName("Should take the standard logic when a [core] retry option is not a whole number")
  fun shouldTakeTheStandardLogicForABadRetryOption() {
    val lookUp = RetrySettings(decide(RetryDecision.reschedule(0, Duration.ofHours(1))), null, null)
    val delayed = RetrySettings(decide(RetryDecision.reschedule(3, null)), null, null)
    val cases =
      listOf(
        Triple(lookUp, DEFAULT_TASK_RETRIES_ENV to "three", 1),
        Triple(delayed, DEFAULT_TASK_RETRY_DELAY_ENV to "5m", 0),
        Triple(delayed, DEFAULT_TASK_RETRY_DELAY_ENV to "2147483648", 0),
        Triple(delayed, DEFAULT_TASK_RETRY_DELAY_ENV to "2147483648.0", 0),
        Triple(delayed, DEFAULT_TASK_RETRY_DELAY_ENV to "3.5", 0),
        Triple(lookUp, DEFAULT_TASK_RETRIES_ENV to "NaN", 1),
      )
    cases.forEach { (settings, option, count) ->
      val client = RescheduleClient { OffsetDateTime.parse("2026-03-01T11:30:00Z") }
      LogCapture.drain()
      assertMessage(retried(), failureHandler(settings, client, mapOf(option)) { taskRescheduleCount = count }.fail(IOException()))
      assertEquals(emptyList<Int>(), client.asked)
      val logs = LogCapture.drain().filter { it.level.value >= Level.WARNING.value }
      assertEquals(listOf("Cannot read ${option.first}, so the standard retry logic applies"), logs.map { it.event })
      assertEquals(Level.WARNING, logs.single().level)
    }
  }

  @Test
  @DisplayName("Should take the standard logic past a reschedule bound, naming the bound")
  fun shouldNameTheReachedBound() {
    val firstAt = FAILED_AT.minusHours(2)
    assertMessage(
      retried(reason = "Reschedule limit reached (max_reschedules=2): cluster busy"),
      failureHandler(policy(decide(RetryDecision.reschedule(2, Duration.ofHours(1)).reason("cluster busy")))) {
        taskRescheduleCount = 2
        firstTaskRescheduleStartDate = firstAt.toString()
      }.fail(IOException()),
    )
    assertMessage(
      retried(reason = "Reschedule limit reached (reschedule_timeout=2:00:00)"),
      failureHandler(policy(decide(RetryDecision.reschedule(0, Duration.ofHours(2))))) {
        taskRescheduleCount = 1
        firstTaskRescheduleStartDate = firstAt.toString()
      }.fail(IOException()),
    )
    assertMessage(
      failed("Reschedule limit reached (max_reschedules=1)"),
      failureHandler(policy(decide(RetryDecision.reschedule(1, null)))) {
        taskRescheduleCount = 1
        shouldRetry = false
      }.fail(IOException()),
    )
    assertInstanceOf(
      RescheduleTask::class.java,
      failureHandler(policy(decide(RetryDecision.reschedule(0, Duration.ofHours(1))))) {
        taskRescheduleCount = 4
        firstTaskRescheduleStartDate = FAILED_AT.minusHours(1).plusSeconds(1).toString()
      }.fail(IOException()),
      "a second before the timeout, the task still reschedules",
    )
  }

  @Test
  @DisplayName("Should ask the supervisor for the first reschedule of try max_tries - retries + 1 when the server sends none")
  fun shouldLookUpTheFirstReschedule() {
    // A task that sets no retries has [core] default_task_retries, as core fills it, or else 0.
    val configured = mapOf(DEFAULT_TASK_RETRIES_ENV to "1")
    val cases =
      listOf(
        Triple(2, configured, 2),
        Triple(null, configured, 3),
        Triple(null, mapOf(DEFAULT_TASK_RETRIES_ENV to "1.0"), 3),
        Triple(null, emptyMap(), 4),
      )
    cases.forEach { (retries, env, wantTry) ->
      val client = RescheduleClient { OffsetDateTime.parse("2026-03-01T10:00:00Z") }
      val got =
        failureHandler(RetrySettings(decide(RetryDecision.reschedule(0, Duration.ofHours(1))), retries, null), client, env) {
          taskRescheduleCount = 1
        }.fail(IOException())

      assertEquals(listOf(wantTry), client.asked)
      assertInstanceOf(RetryTask::class.java, got)
    }

    val never = RescheduleClient { null }
    val got =
      failureHandler(policy(decide(RetryDecision.reschedule(0, Duration.ofHours(1)))), client = never) {
        taskRescheduleCount = 1
      }.fail(IOException())
    assertInstanceOf(RescheduleTask::class.java, got, "a try with no reschedule has no timeout to reach")
  }

  @Test
  @DisplayName("Should not ask for the first reschedule of a try that has none, and take the standard logic when asking fails")
  fun shouldLookUpOnlyWhenItCan() {
    val client = RescheduleClient { throw IllegalStateException("must not ask") }
    assertInstanceOf(
      RescheduleTask::class.java,
      failureHandler(policy(decide(RetryDecision.reschedule(0, Duration.ofHours(1)))), client = client).fail(IOException()),
    )
    assertMessage(
      retried(),
      failureHandler(
        policy(decide(RetryDecision.reschedule(0, Duration.ofHours(1)))),
        client = client,
      ) { taskRescheduleCount = 1 }.fail(IOException()),
    )
  }

  @Test
  @DisplayName("Should end the task by the standard logic when a setting cannot be applied, rather than throw")
  fun shouldNotThrowForADelayItCannotApply() {
    val endless = RetrySettings(decide(RetryDecision.reschedule(3, null)), null, Duration.ofSeconds(Long.MAX_VALUE))

    assertMessage(retried(), failureHandler(endless).fail(IOException()))
  }

  @Test
  @DisplayName("Should send, date and name the longest delay a decision takes")
  fun shouldHandleTheLongestDelay() {
    val longest = Duration.ofNanos(Long.MAX_VALUE)
    val retry = failureHandler(policy(decide(RetryDecision.retry().delay(longest)))).fail(IOException()) as RetryTask
    assertEquals(longest.seconds + longest.nano / 1e9, retry.retryDelaySeconds)

    val rescheduled = failureHandler(policy(decide(RetryDecision.reschedule(1, null).delay(longest)))).fail(IOException()) as RescheduleTask
    assertTrue(rescheduled.rescheduleDate.year < 9999, "the supervisor and core store years up to 9999")

    assertMessage(
      retried(reason = "Reschedule limit reached (reschedule_timeout=106751 days, 23:47:16.854776)"),
      failureHandler(policy(decide(RetryDecision.reschedule(0, longest)))) {
        taskRescheduleCount = 1
        firstTaskRescheduleStartDate = FAILED_AT.minus(longest).toString()
      }.fail(IOException()),
    )
  }

  @Test
  @DisplayName("Should read retries of any integral type, and keep an explicit 0")
  fun shouldReadRetriesOfAnyIntegralType() {
    val dag = DagDef("test_dag")
    val long = dag.task<Void>("long", PolicyTask::class.java).config("retries", 4L)
    val short = dag.task<Void>("short", PolicyTask::class.java).config("retries", 2.toShort())
    val zero = dag.task<Void>("zero", PolicyTask::class.java).config("retries", 0)

    assertEquals(4, RetrySettings.of(long.def).retries)
    assertEquals(2, RetrySettings.of(short.def).retries)
    assertEquals(0, RetrySettings.of(zero.def).retries, "Airflow reads a left-out retries as 0 too")
  }

  @Test
  @DisplayName("Should send a fractional delay in seconds")
  fun shouldSendAFractionalDelay() {
    assertMessage(retried(1.5), failureHandler(policy(decide(RetryDecision.retry().delay(Duration.ofMillis(1500))))).fail(IOException()))
  }

  @Test
  @DisplayName("Should give no retry reason for a null reason, so a policy can pass a missing exception message")
  fun shouldTakeANullReason() {
    val noMessage = IOException()
    assertMessage(failed(), failureHandler(policy { e, _ -> RetryDecision.fail(e.message) }).fail(noMessage))
    assertMessage(retried(), failureHandler(policy(decide(RetryDecision.retry().reason(null)))).fail(noMessage))
  }

  @Test
  @DisplayName("Should replace a NUL and a lone surrogate in the reason, which core cannot store")
  fun shouldReplaceWhatCoreCannotStore() {
    assertMessage(failed("a\uFFFDb\uFFFD"), failureHandler(policy(decide(RetryDecision.fail("a\u0000b\uDC00")))).fail(IOException()))
  }

  @Test
  @DisplayName("Should fail at once for an AirflowFailException made from no arguments or a cause")
  fun shouldFailFastForEveryConstructor() {
    val settings = policy(decide(RetryDecision.retry()))
    assertMessage(failed(), failureHandler(settings).fail(AirflowFailException()))
    assertMessage(failed(), failureHandler(settings).fail(AirflowFailException(IOException("cause"))))
  }

  @Test
  @DisplayName("Should write a duration with ASCII digits whatever the JVM's locale")
  fun shouldWriteATimedeltaInAnyLocale() {
    val saved = java.util.Locale.getDefault()
    try {
      java.util.Locale.setDefault(java.util.Locale.forLanguageTag("ar-EG"))
      assertEquals("1:00:00.500000", pythonTimedelta(Duration.ofHours(1).plusMillis(500)))
    } finally {
      java.util.Locale.setDefault(saved)
    }
  }

  /** A [System.nanoTime] that moves only when the test moves it, so that no real clock decides the outcome. */
  private class FakeClock {
    var now = 1_000_000_000L
    val events = mutableListOf<String>()

    fun nanoTime(): Long {
      events += "read clock"
      return now
    }

    fun advance(seconds: Double) {
      now += (seconds * 1e9).toLong()
    }
  }

  /** The Cancellations [timed] made, closed after each test so that no signal trap outlives it. */
  private val opened = mutableListOf<Cancellation>()

  @AfterEach
  fun closeCancellations() = opened.forEach { it.close() }

  private class Timed(
    val handler: FailureHandler,
    val timeout: ExecutionTimeout,
    val seen: MutableList<Throwable>,
  )

  private fun timed(
    clock: FakeClock,
    seconds: Double = 0.5,
    arm: (Double) -> Unit = { clock.events += "told supervisor $it" },
  ): Timed {
    val request = startupDetails { executionTimeout = seconds }
    val timeout = ExecutionTimeout.of(request, clock::nanoTime)!!
    timeout.start(arm)
    val seen = mutableListOf<Throwable>()
    val handler =
      FailureHandler(
        request,
        policy { e, _ ->
          seen += e
          RetryDecision.fail("asked")
        },
        RescheduleClient { null },
        Cancellation().also { opened += it },
        timeout,
        now = { FAILED_AT },
      )
    return Timed(handler, timeout, seen)
  }

  @Test
  @DisplayName("Should ask the policy about a timeout that passed before the task threw")
  fun shouldAskThePolicyAboutATimeout() {
    val clock = FakeClock()
    val timed = timed(clock)
    val cause = IOException("stopped")
    clock.advance(0.5)

    assertMessage(failed("asked"), timed.handler.failTask(cause, clock.now))
    val timeout = timed.seen.single()
    assertInstanceOf(TaskTimeoutException::class.java, timeout)
    assertSame(cause, timeout.cause, "what the task threw stays the cause")
  }

  @Test
  @DisplayName("Should count a failure as a timeout from the deadline on, and not a nanosecond before")
  fun shouldCountATimeoutFromTheDeadline() {
    val clock = FakeClock()
    val timed = timed(clock)
    val deadline = clock.now + 500_000_000
    val early = IOException("early")

    timed.handler.failTask(early, deadline - 1)
    timed.handler.failTask(IOException("late"), deadline)

    assertSame(early, timed.seen[0], "a stop before the timeout is not a timeout")
    assertInstanceOf(TaskTimeoutException::class.java, timed.seen[1])
  }

  @Test
  @DisplayName("Should fail at once for an AirflowFailException after the timeout, without asking the policy")
  fun shouldFailFastPastTheTimeout() {
    val clock = FakeClock()
    val timed = timed(clock)
    clock.advance(1.0)

    val result = timed.handler.failTask(AirflowFailException("give up"), clock.now)

    assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    assertEquals(emptyList<Throwable>(), timed.seen, "Python fails an AirflowFailException at once")
  }

  @Test
  @DisplayName("Should not count a timeout that passed after the task threw")
  fun shouldNotCountALaterTimeout() {
    val clock = FakeClock()
    val timed = timed(clock)
    val failedAt = clock.now
    val error = IOException("boom")
    clock.advance(1.0)

    assertMessage(failed("asked"), timed.handler.failTask(error, failedAt))
    assertSame(error, timed.seen.single(), "the policy is asked about what the task threw, not about a timeout")
  }

  @Test
  @DisplayName("Should start the clock once the supervisor has answered, and none for a task with no timeout")
  fun shouldStartTheClockOnceTheSupervisorAnswered() {
    val clock = FakeClock()
    val slowAnswer = { _: Double ->
      clock.events += "told supervisor"
      clock.advance(0.4)
    }
    val timed = timed(clock, seconds = 0.1, arm = slowAnswer)
    clock.advance(0.05)

    assertEquals(listOf("told supervisor", "read clock"), clock.events)
    assertDoesNotThrow { timed.timeout.check() }
    assertNull(ExecutionTimeout.of(startupDetails()))
    assertNull(ExecutionTimeout.of(startupDetails { executionTimeout = 0 }), "a zero timeout is none")
  }

  @Test
  @DisplayName("Should still time the task when the supervisor refuses the timeout")
  fun shouldTimeWhenTheSupervisorRefuses() {
    val clock = FakeClock()
    val timed = timed(clock, seconds = 1.0, arm = { throw IllegalStateException("not supported") })
    clock.advance(1.0)

    assertTrue(timed.timeout.firedBy(clock.now))
    assertThrows(TaskTimeoutException::class.java) { timed.timeout.check() }
  }

  @Test
  @DisplayName("Should hold a deadline past the end of System.nanoTime's range")
  fun shouldHoldAFarDeadline() {
    val clock = FakeClock().also { it.now = Long.MAX_VALUE - 10 }
    val timed = timed(clock, seconds = 1e12)

    assertFalse(timed.timeout.firedBy(clock.now + 5), "the deadline wraps past Long.MAX_VALUE")
  }

  @Test
  @DisplayName("Should write a duration as Python's str(timedelta) does")
  fun shouldWriteAPythonTimedelta() {
    mapOf(
      Duration.ofHours(1) to "1:00:00",
      Duration.ofSeconds(90) to "0:01:30",
      Duration.ofDays(1) to "1 day, 0:00:00",
      Duration.ofHours(50).plusMinutes(30) to "2 days, 2:30:00",
      Duration.ofMillis(1500) to "0:00:01.500000",
      Duration.ofSeconds(1).plusNanos(1500) to "0:00:01.000002",
      Duration.ofSeconds(1).plusNanos(2500) to "0:00:01.000002",
      Duration.ofSeconds(1).plusNanos(999_999_600) to "0:00:02",
      Duration.ofDays(106_751) to "106751 days, 0:00:00",
    ).forEach { (duration, want) -> assertEquals(want, pythonTimedelta(duration), duration.toString()) }
  }
}

class RetryPolicyEvaluationTest {
  private val context =
    RetryContext(
      2,
      3,
      org.apache.airflow.sdk
        .TaskInstance("d", "r", "t", null, 2),
    )

  class RateLimitException : IOException("rate limited")

  @Test
  @DisplayName("Should try each rule in order, and name the error's class when the rule gives no reason")
  fun shouldTryRulesInOrder() {
    val rules =
      RetryPolicies.rules(
        RetryRule.on(RateLimitException::class.java).then(RetryDecision.retry().delay(Duration.ofMinutes(1))),
        RetryRule.on(IOException::class.java).exactType().then(RetryDecision.fail("io")),
        RetryRule.on(IllegalStateException::class.java, IllegalArgumentException::class.java).then(RetryDecision.fail()),
      )

    assertEquals(
      RetryDecision.retry().delay(Duration.ofMinutes(1)).reason("Matched rule for ${RateLimitException::class.java.name}"),
      evaluatePolicy(rules, RateLimitException(), context),
    )
    assertEquals(RetryDecision.fail("io"), evaluatePolicy(rules, IOException(), context))
    assertEquals(
      RetryDecision.fail("Matched rule for java.lang.NumberFormatException"),
      evaluatePolicy(rules, NumberFormatException(), context),
      "a rule matches a subclass, as instanceof does",
    )
    assertEquals(
      RetryDecision.useDefault(),
      evaluatePolicy(rules, java.io.FileNotFoundException(), context),
      "exactType() skips a subclass",
    )
    assertEquals(RetryDecision.useDefault(), evaluatePolicy(RetryPolicies.rules(), IOException(), context))
  }

  @Test
  @DisplayName("Should name the policy that decided and the ones before it, as ChainRetryPolicy does")
  fun shouldNameTheChain() {
    val undecided = RetryPolicy { _, _ -> RetryDecision.useDefault() }
    val chain =
      RetryPolicies.chain(
        undecided,
        RetryPolicy { _, _ -> throw IllegalStateException("broken policy") },
        RetryPolicy { _, _ -> null },
        RetryPolicies.rules(RetryRule.otherwise().then(RetryDecision.retry())),
        RetryPolicy { _, _ -> error("never asked") },
      )

    assertEquals(
      RetryDecision.retry().reason(
        "RetryRules: Matched rule for java.io.IOException (after RetryPolicyFunc: no decision; " +
          "RetryPolicyFunc: raised java.lang.IllegalStateException; RetryPolicyFunc: invalid decision)",
      ),
      evaluatePolicy(chain, IOException(), context),
    )
    assertEquals(
      RetryDecision.fail("RetryPolicyFunc: fail"),
      evaluatePolicy(RetryPolicies.chain(RetryPolicy { _, _ -> RetryDecision.fail() }), IOException(), context),
    )
    assertEquals(
      "no policy decided (RetryPolicyFunc: no decision; RetryRules: no decision)",
      evaluatePolicy(RetryPolicies.chain(undecided, RetryPolicies.rules()), IOException(), context).reason,
    )
  }

  @Test
  @DisplayName("Should decide the same when a policy of its own asks a rule or chain policy directly")
  fun shouldEvaluateBuiltPoliciesDirectly() {
    val rules = RetryPolicies.rules(RetryRule.on(IOException::class.java).then(RetryDecision.fail()))
    val chain = RetryPolicies.chain(RetryPolicy { _, _ -> RetryDecision.useDefault() }, rules)
    val wrapping = RetryPolicy { e, c -> chain.evaluate(e, c) }

    assertEquals(RetryDecision.fail("Matched rule for java.io.IOException"), rules.evaluate(IOException(), context))
    assertEquals(evaluatePolicy(chain, IOException(), context), chain.evaluate(IOException(), context))
    assertEquals(
      RetryDecision.fail("RetryRules: Matched rule for java.io.IOException (after RetryPolicyFunc: no decision)"),
      evaluatePolicy(wrapping, IOException(), context),
    )
  }

  @Test
  @DisplayName("Should reject a null policy, rule or class when the policy is built")
  fun shouldRejectNullsAtBuildTime() {
    val nullPolicy: RetryPolicy? = null
    val nullRule: RetryRule? = null
    val nullClass: Class<out Throwable>? = null
    listOf<Pair<String, () -> Any>>(
      "policies[1] is null" to { RetryPolicies.chain(RetryPolicies.rules(), nullPolicy) },
      "rules[0] is null" to { RetryPolicies.rules(nullRule) },
      "RetryRule.on(): types[1] is null" to { RetryRule.on(IOException::class.java, nullClass) },
    ).forEach { (want, build) ->
      assertEquals(want, assertThrows(IllegalArgumentException::class.java) { build() }.message)
    }
  }

  @Test
  @DisplayName("Should keep a reschedule's bounds, delay and reason when a rule or a chain decides it")
  fun shouldKeepARescheduleThroughRulesAndChains() {
    val reschedule = RetryDecision.reschedule(2, Duration.ofHours(1)).delay(Duration.ofMinutes(5))
    val rules = RetryPolicies.rules(RetryRule.on(IOException::class.java).then(reschedule))

    assertEquals(reschedule.reason("Matched rule for java.io.IOException"), evaluatePolicy(rules, IOException(), context))
    assertEquals(
      reschedule.reason("RetryRules: Matched rule for java.io.IOException"),
      evaluatePolicy(RetryPolicies.chain(rules), IOException(), context),
    )
    assertEquals(
      RetryDecision.reschedule(2, null).delay(Duration.ofMinutes(1)).reason("busy"),
      RetryDecision.reschedule(2, null).reason("busy").delay(Duration.ofMinutes(1)),
      "delay() keeps the reason and the bounds",
    )
  }

  @Test
  @DisplayName("Should name a rule's class when its decision has an empty reason")
  fun shouldNameTheClassForAnEmptyReason() {
    val rules = RetryPolicies.rules(RetryRule.on(IOException::class.java).then(RetryDecision.fail("")))

    assertEquals(RetryDecision.fail("Matched rule for java.io.IOException"), evaluatePolicy(rules, IOException(), context))
  }

  @Test
  @DisplayName("Should name a nested chain RetryChain in the trail")
  fun shouldNameANestedChain() {
    val nested = RetryPolicies.chain(RetryPolicy { _, _ -> RetryDecision.useDefault() })
    val chain = RetryPolicies.chain(nested, RetryPolicies.rules(RetryRule.otherwise().then(RetryDecision.retry())))

    assertEquals(
      RetryDecision.retry().reason(
        "RetryRules: Matched rule for java.io.IOException (after RetryChain: no policy decided (RetryPolicyFunc: no decision))",
      ),
      evaluatePolicy(chain, IOException(), context),
    )
  }

  @Test
  @DisplayName("Should list the superclass chain of an error, without interfaces")
  fun shouldListErrorTypes() {
    assertEquals(
      listOf(
        "java.net.SocketTimeoutException",
        "java.io.InterruptedIOException",
        "java.io.IOException",
        "java.lang.Exception",
        "java.lang.Throwable",
      ),
      errorTypes(java.net.SocketTimeoutException()),
    )
  }
}

/** Runs whatever [behavior] holds when the runtime runs it. */
class PolicyTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ) = behavior()

  companion object {
    var behavior: () -> Unit = {}
  }
}

/** Asks Airflow to stop it, waits until the SDK has seen the request, then fails as a stopped task does. */
class StoppedTask : StoppableTask {
  override fun execute(
    context: Context,
    client: SdkClient,
  ) {
    Thread.sleep(waitBefore.toMillis())
    Signal.raise(Signal("TERM"))
    context.awaitCancellation(Duration.ofSeconds(10))
    throw throwing()
  }

  override fun onKill(context: Context) = Unit

  companion object {
    @Volatile
    var throwing: () -> Throwable = { IOException("stopped") }

    @Volatile
    var waitBefore: Duration = Duration.ZERO
  }
}

/** Fails to initialize, as a task class whose static initializer throws does. */
class FailingInitializerTask : Task {
  override fun execute(
    context: Context,
    client: SdkClient,
  ) = Unit

  companion object {
    @JvmStatic
    val broken: Int = throw IllegalStateException("static initializer failed")
  }
}

/** Fails at once, and records whether the SDK asked it to stop. */
class StoppableFailingTask : StoppableTask {
  override fun execute(
    context: Context,
    client: SdkClient,
  ): Unit = throw IOException("boom")

  override fun onKill(context: Context) {
    killed = true
  }

  companion object {
    @Volatile
    var killed = false
  }
}

class FailureWiringTest {
  private fun run(
    dag: DagDef,
    taskId: String,
    client: RescheduleClient = RescheduleClient { null },
    adjust: TIRunContext.() -> Unit = {},
  ): Any {
    val request = startupDetails(taskId, adjust)
    return TaskRunner.runTask(Bundle(listOf(dag)), request, SdkClient(request, client))
  }

  @Test
  @DisplayName("Should ask the task's policy, or else its Dag's, unless the task opts out")
  fun shouldAskTheEffectivePolicy() {
    PolicyTask.behavior = { throw IOException("boom") }
    val dag =
      DagDef("test_dag").retryPolicy(decide(RetryDecision.fail("from the Dag")))
    dag.task<Void>("inherits", PolicyTask::class.java)
    dag.task<Void>("own", PolicyTask::class.java).retryPolicy(decide(RetryDecision.fail("its own")))
    dag.task<Void>("opts_out", PolicyTask::class.java).retryPolicy(RetryPolicies.none())

    assertEquals("from the Dag", (run(dag, "inherits") as TaskState).retryReason)
    assertEquals("its own", (run(dag, "own") as TaskState).retryReason)
    val optedOut = run(dag, "opts_out")
    assertInstanceOf(RetryTask::class.java, optedOut)
    assertNull((optedOut as RetryTask).retryReason)
  }

  @Test
  @DisplayName("Should ask the policy of a task that triggers a Dag run about its failure")
  fun shouldAskATriggerTasksPolicy() {
    val dag = DagDef("test_dag")
    var seen: Throwable? = null
    dag
      .task("trigger", TriggerDagRun("downstream").config("fail_when_dag_is_paused", true))
      .retryPolicy { e, _ ->
        seen = e
        RetryDecision.fail("paused downstream")
      }

    assertEquals("paused downstream", (run(dag, "trigger") as TaskState).retryReason)
    assertEquals("Dag downstream is paused", seen?.message)
  }

  @Test
  @DisplayName("Should ask the policy about a timeout that elapsed before a task could trigger its Dag run")
  fun shouldNotTriggerPastAnElapsedTimeout() {
    val dag = DagDef("test_dag")
    var seen: Throwable? = null
    dag.task("trigger", TriggerDagRun("downstream")).retryPolicy { e, _ ->
      seen = e
      RetryDecision.fail("elapsed")
    }
    val client = RescheduleClient { null }

    assertEquals("elapsed", (run(dag, "trigger", client) { executionTimeout = -1 } as TaskState).retryReason)
    assertInstanceOf(TaskTimeoutException::class.java, seen, "the client of this test throws if asked to trigger")
    assertEquals(emptyList<Double>(), client.executionTimeouts)
  }

  @Test
  @DisplayName("Should ask the policy about an exception from triggering the Dag run")
  fun shouldAskAboutATriggerException() {
    val dag = DagDef("test_dag")
    var seen: Throwable? = null
    dag.task("trigger", TriggerDagRun("downstream")).retryPolicy { e, _ ->
      seen = e
      RetryDecision.fail("could not trigger")
    }

    assertEquals("could not trigger", (run(dag, "trigger") as TaskState).retryReason)
    assertInstanceOf(UnsupportedOperationException::class.java, seen, "the client of this test cannot trigger")
  }

  @Test
  @DisplayName("Should not call onKill for a stop signal while the policy of a failed task runs")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotCallOnKillDuringThePolicy() =
    withSignalRecorder("TERM") {
      StoppableFailingTask.killed = false
      val dag = DagDef("test_dag")
      val cancellation = Cancellation()
      dag.task<Void>("stoppable", StoppableFailingTask::class.java).retryPolicy { _, _ ->
        Signal.raise(Signal("TERM"))
        // The signal is handled on a thread of its own, so wait until the SDK has seen it.
        val deadline = System.nanoTime() + 10_000_000_000
        while (!cancellation.check() && System.nanoTime() < deadline) Thread.sleep(10)
        RetryDecision.fail("after the signal")
      }
      val request = startupDetails("stoppable")
      val result =
        cancellation.use {
          val result = TaskRunner.runTask(Bundle(listOf(dag)), request, SdkClient(request, RescheduleClient { null }), it)
          it.finish()
          result
        }

      assertEquals("after the signal", (result as TaskState).retryReason)
      assertFalse(StoppableFailingTask.killed, "the task had already failed, so there was nothing to stop")
    }

  @Test
  @DisplayName("Should run the policy with the interrupt flag the task left cleared")
  fun shouldClearTheInterruptFlagForThePolicy() {
    PolicyTask.behavior = {
      Thread.currentThread().interrupt()
      throw IOException("boom")
    }
    val dag = DagDef("test_dag")
    dag.task<Void>("task", PolicyTask::class.java).retryPolicy { _, _ ->
      Thread.sleep(1)
      RetryDecision.fail("slept")
    }

    assertEquals("slept", (run(dag, "task") as TaskState).retryReason)
  }

  @Test
  @DisplayName("Should retry a task class whose static initializer fails without asking the policy")
  fun shouldRetryAFailingStaticInitializerWithoutThePolicy() {
    var asked = false
    val dag = DagDef("test_dag")
    dag.task<Void>("task", FailingInitializerTask::class.java).retryPolicy { _, _ ->
      asked = true
      RetryDecision.fail()
    }

    assertInstanceOf(RetryTask::class.java, run(dag, "task"))
    assertFalse(asked)
  }

  /** Runs the task [StoppedTask] of [dag], which signals itself to stop, with a Cancellation that catches it. */
  private fun runStopped(
    dag: DagDef,
    adjust: TIRunContext.() -> Unit = {},
  ): Any {
    val request = startupDetails("stopped", adjust)
    return Cancellation().use {
      val result = TaskRunner.runTask(Bundle(listOf(dag)), request, SdkClient(request, RescheduleClient { null }), it)
      it.finish()
      result
    }
  }

  @Test
  @DisplayName("Should ask the policy about what a task threw after Airflow asked it to stop, as Python does")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldAskThePolicyAfterAStopRequest() =
    withSignalRecorder("TERM") {
      val seen = mutableListOf<Throwable>()
      val dag = DagDef("test_dag")
      dag.task<Void>("stopped", StoppedTask::class.java).retryPolicy { e, _ ->
        seen += e
        RetryDecision.fail("asked")
      }

      assertEquals("asked", (runStopped(dag) as TaskState).retryReason)
      assertEquals("asked", (runStopped(dag) { executionTimeout = 30 } as TaskState).retryReason, "a stop before the timeout")
      assertEquals(listOf("stopped", "stopped"), seen.map { it.message })
      assertTrue(seen.none { it is TaskTimeoutException })
    }

  @Test
  @DisplayName("Should fail at once for an AirflowFailException after a stop request, without a retry")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldFailFastAfterAStopRequest() =
    withSignalRecorder("TERM") {
      StoppedTask.throwing = { AirflowFailException("stopped for good") }
      try {
        val dag = DagDef("test_dag")
        dag.task<Void>("stopped", StoppedTask::class.java).retryPolicy { _, _ -> RetryDecision.retry() }

        val result = runStopped(dag)

        assertEquals(TaskState.State.FAILED, (result as TaskState).state)
      } finally {
        StoppedTask.throwing = { IOException("stopped") }
      }
    }

  @Test
  @DisplayName("Should ask the policy about a timeout for a task that Airflow stopped past its execution_timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldAskThePolicyAtExecutionTimeout() =
    withSignalRecorder("TERM") {
      var seen: Throwable? = null
      val dag = DagDef("test_dag")
      dag.task<Void>("stopped", StoppedTask::class.java).retryPolicy { e, _ ->
        seen = e
        RetryDecision.fail("timed out")
      }

      StoppedTask.waitBefore = Duration.ofMillis(1000)
      try {
        // The stop comes well past the timeout, as the supervisor's SIGTERM does.
        val result = runStopped(dag) { executionTimeout = 0.1 }

        assertEquals("timed out", (result as TaskState).retryReason)
        assertInstanceOf(TaskTimeoutException::class.java, seen)
      } finally {
        StoppedTask.waitBefore = Duration.ZERO
      }
    }

  @Test
  @DisplayName("Should not let a task that ran past its execution_timeout succeed, and ask the policy")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotSucceedPastTheTimeout() {
    PolicyTask.behavior = { Thread.sleep(1000) }
    var seen: Throwable? = null
    val dag = DagDef("test_dag")
    dag.task<Void>("task", PolicyTask::class.java).retryPolicy { e, _ ->
      seen = e
      RetryDecision.fail("timed out")
    }

    val result = run(dag, "task") { executionTimeout = 0.1 }

    assertEquals("timed out", (result as TaskState).retryReason)
    assertInstanceOf(TaskTimeoutException::class.java, seen)
  }

  @Test
  @DisplayName("Should ask the policy about a timeout that has already elapsed, without running the task")
  fun shouldAskThePolicyAboutAnElapsedTimeout() {
    var ran = false
    PolicyTask.behavior = { ran = true }
    val dag = DagDef("test_dag")
    dag.task<Void>("task", PolicyTask::class.java).retryPolicy(
      RetryPolicies.rules(RetryRule.on(TaskTimeoutException::class.java).then(RetryDecision.fail("elapsed"))),
    )

    val result = run(dag, "task") { executionTimeout = -1 }

    assertEquals("elapsed", (result as TaskState).retryReason)
    assertFalse(ran, "the timeout had passed before the task started")
  }

  @Test
  @DisplayName("Should tell the supervisor the execution_timeout of a task, and a task with none nothing")
  fun shouldTellTheSupervisorTheTimeout() {
    PolicyTask.behavior = {}
    val dag = DagDef("test_dag")
    dag.task<Void>("task", PolicyTask::class.java)
    val timed = RescheduleClient { null }
    val untimed = RescheduleClient { null }

    assertInstanceOf(SucceedTask::class.java, run(dag, "task", timed) { executionTimeout = 30 })
    assertInstanceOf(SucceedTask::class.java, run(dag, "task", untimed))

    assertEquals(listOf(30.0), timed.executionTimeouts)
    assertEquals(emptyList<Double>(), untimed.executionTimeouts)
  }

  @Test
  @DisplayName("Should hold a stop signal while the policy of a task that is not a StoppableTask runs")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldHoldASignalForAnyTasksPolicy() =
    withSignalRecorder("TERM") { recorded ->
      PolicyTask.behavior = { throw IOException("boom") }
      val dag = DagDef("test_dag")
      val cancellation = Cancellation()
      dag.task<Void>("task", PolicyTask::class.java).retryPolicy { _, _ ->
        LogCapture.drain()
        Signal.raise(Signal("TERM"))
        val deadline = System.nanoTime() + 5_000_000_000
        var held = false
        while (!held && System.nanoTime() < deadline) {
          held = LogCapture.drain().any { it.event == "Holding the signal until the SDK has sent the task's result" }
          if (!held) Thread.sleep(10)
        }
        assertTrue(held, "the SDK took the signal")
        RetryDecision.fail("decided")
      }
      val request = startupDetails("task")
      val result =
        cancellation.use {
          val result = TaskRunner.runTask(Bundle(listOf(dag)), request, SdkClient(request, RescheduleClient { null }), it)
          it.finish()
          result
        }

      assertEquals("decided", (result as TaskState).retryReason)
      assertTrue(recorded.isEmpty(), "the SDK held the signal, so the JVM's own handler never saw it: $recorded")
    }

  @Test
  @DisplayName("Should fail a misuse of the SDK without asking the policy")
  fun shouldNotAskAboutAnSdkMisuse() {
    var asked = false
    PolicyTask.behavior = { throw TaskCannotSeeStopRequestException("not a StoppableTask") }
    val dag = DagDef("test_dag")
    dag.task<Void>("task", PolicyTask::class.java).retryPolicy { _, _ ->
      asked = true
      RetryDecision.retry()
    }

    val got = run(dag, "task")
    assertEquals(TaskState.State.FAILED, (got as TaskState).state)
    assertFalse(asked)
  }
}
