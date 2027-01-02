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
import org.apache.airflow.sdk.ConditionTask
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DagDef
import org.apache.airflow.sdk.InputTask
import org.apache.airflow.sdk.PlainCheckingTask
import org.apache.airflow.sdk.PlainWaitingTask
import org.apache.airflow.sdk.RetryDecision
import org.apache.airflow.sdk.StoppableTask
import org.apache.airflow.sdk.SummaryInput
import org.apache.airflow.sdk.SwitchTask
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskTimeoutException
import org.apache.airflow.sdk.TriggerDagRun
import org.apache.airflow.sdk.execution.comm.BundleInfo
import org.apache.airflow.sdk.execution.comm.DagRun
import org.apache.airflow.sdk.execution.comm.DeferTask
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TIRunContext
import org.apache.airflow.sdk.execution.comm.TaskInstance
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.execution.comm.XComResult
import org.apache.airflow.sdk.internal.PreparedTask
import org.apache.airflow.sdk.internal.TaskArgs
import org.apache.airflow.sdk.internal.ValueTask
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import sun.misc.Signal
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.TimeUnit

class TaskTest {
  @Test
  @DisplayName("Should execute task and return success")
  fun shouldExecuteTaskAndReturnSuccess() {
    val result = runTask(bundleWith("success", SuccessTask::class.java), startupDetails(taskId = "success"), noOpClient())

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
  }

  @Test
  @DisplayName("Should return failed when a task throws CancellationException, as a future it waits for does")
  fun shouldReturnFailedWhenTaskThrowsCancellationException() {
    val result = runTask(bundleWith("cancelled", CancelledTask::class.java), startupDetails(taskId = "cancelled"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should leave signals alone when a stoppable task runs without a server")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldLeaveSignalsAloneWithoutServer() =
    withSignalRecorder("TERM") { recorded ->
      val result = runTask(bundleWith("stoppable", StoppableSuccessTask::class.java), startupDetails(taskId = "stoppable"), noOpClient())

      Assertions.assertInstanceOf(SucceedTask::class.java, result)
      Signal.raise(Signal("TERM"))
      Assertions.assertEquals(listOf("SIGTERM"), pollSignals(recorded, 1), "running the task should not leave a trap open")
    }

  @Test
  @DisplayName("Should push a null result as a null XCom")
  fun shouldPushNullResult() {
    val transport = RecordingTransport()

    val details = startupDetails(taskId = "null_result")
    val result = runTask(bundleWith("null_result", NullResultTask::class.java), details, Client(details, transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("return_value" to null), transport.xComs)
  }

  @Test
  @DisplayName("Should return removed when task is missing")
  fun shouldReturnRemovedWhenTaskIsMissing() {
    val result = runTask(bundleWith("other", SuccessTask::class.java), startupDetails(taskId = "missing"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.REMOVED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should return failed when task throws")
  fun shouldReturnFailedWhenTaskThrows() {
    val result = runTask(bundleWith("failing", FailingTask::class.java), startupDetails(taskId = "failing"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should return retry when task throws and should_retry is true")
  fun shouldReturnRetryWhenTaskThrowsAndShouldRetryIsTrue() {
    val details = startupDetails(taskId = "failing")
    details.tiContext?.shouldRetry = true
    val result = runTask(bundleWith("failing", FailingTask::class.java), details, noOpClient())

    Assertions.assertInstanceOf(RetryTask::class.java, result)
  }

  @Test
  @DisplayName("Should return failed when task throws an Error")
  fun shouldReturnFailedWhenTaskThrowsError() {
    val result = runTask(bundleWith("erroring", ErrorThrowingTask::class.java), startupDetails(taskId = "erroring"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
  }

  @Test
  @DisplayName("Should not duplicate the stack trace to stderr when task fails")
  fun shouldNotDuplicateStackTraceToStderrWhenTaskFails() {
    val captured = ByteArrayOutputStream()
    val original = System.err
    System.setErr(PrintStream(captured))
    try {
      runTask(bundleWith("failing", FailingTask::class.java), startupDetails(taskId = "failing"), noOpClient())
    } finally {
      System.setErr(original)
    }

    Assertions.assertEquals("", captured.toString())
  }

  @Test
  @DisplayName("Should return failed and log an actionable message when task class has no public no-argument constructor")
  fun shouldReturnFailedWhenTaskClassHasNoNoArgConstructor() {
    LogSender.messages.clear()
    val result =
      runTask(bundleWith("uninstantiable", NoDefaultConstructorTask::class.java), startupDetails(taskId = "uninstantiable"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    val message = LogSender.messages.single { it.level == Level.ERROR }
    Assertions.assertTrue(message.event.contains("public no-argument constructor")) { "unexpected event: ${message.event}" }
    Assertions.assertEquals(NoDefaultConstructorTask::class.java.name, message.arguments["taskClass"])
  }

  @Test
  @DisplayName("Should return failed and log the constructor failure when task class constructor throws")
  fun shouldReturnFailedWhenTaskClassConstructorThrows() {
    LogSender.messages.clear()
    val result =
      runTask(bundleWith("throwing", ThrowingConstructorTask::class.java), startupDetails(taskId = "throwing"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    val message = LogSender.messages.single { it.level == Level.ERROR }
    Assertions.assertEquals("Task class constructor threw an exception", message.event)
    Assertions.assertEquals(ThrowingConstructorTask::class.java.name, message.arguments["taskClass"])
    Assertions.assertInstanceOf(IllegalStateException::class.java, message.arguments["error"])
    Assertions.assertEquals("constructor boom", (message.arguments["error"] as Throwable).message)
  }

  @Test
  @DisplayName("Should return failed and log an initialization failure when the task class static initializer throws")
  fun shouldReturnFailedWhenTaskClassStaticInitializerThrows() {
    LogSender.messages.clear()
    val result =
      runTask(bundleWith("static_init", StaticInitFailureTask::class.java), startupDetails(taskId = "static_init"), noOpClient())

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    val message = LogSender.messages.single { it.level == Level.ERROR }
    Assertions.assertEquals("Error initializing task class", message.event)
    Assertions.assertEquals(StaticInitFailureTask::class.java.name, message.arguments["taskClass"])
  }

  @Test
  @DisplayName("Should return retry when the task class fails to initialize and should_retry is true")
  fun shouldReturnRetryWhenTaskClassFailsToInitializeAndShouldRetryIsTrue() {
    val details = startupDetails(taskId = "static_init")
    details.tiContext?.shouldRetry = true
    val result = runTask(bundleWith("static_init", StaticInitFailureTask::class.java), details, noOpClient())

    Assertions.assertInstanceOf(RetryTask::class.java, result)
  }

  @Test
  @DisplayName("Should return failed and never retry when task class cannot be instantiated, even if should_retry is true")
  fun shouldReturnFailedEvenIfShouldRetryIsTrueWhenTaskClassCannotBeInstantiated() {
    for (taskClass in listOf(NoDefaultConstructorTask::class.java, ThrowingConstructorTask::class.java)) {
      val details = startupDetails(taskId = "uninstantiable")
      details.tiContext?.shouldRetry = true
      val result = runTask(bundleWith("uninstantiable", taskClass), details, noOpClient())

      Assertions.assertInstanceOf(TaskState::class.java, result) { "unexpected result for ${taskClass.simpleName}: $result" }
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    }
  }

  @Test
  @DisplayName("Should fail a plain task that checks for a stop request, without a retry even if should_retry is true")
  fun shouldReturnFailedWithoutRetryWhenPlainTaskChecksForStopRequest() {
    for (taskClass in listOf(PlainCheckingTask::class.java, PlainWaitingTask::class.java)) {
      val details = startupDetails(taskId = "checking")
      details.tiContext?.shouldRetry = true
      val result = Cancellation().use { TaskRunner.runTask(bundleWith("checking", taskClass), details, noOpClient(), it) }

      Assertions.assertInstanceOf(TaskState::class.java, result) { "unexpected result for ${taskClass.simpleName}: $result" }
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    }
  }

  @Test
  @DisplayName("Should thread the task definition into the execution context")
  fun shouldThreadTaskDefIntoContext() {
    val result =
      runTask(
        bundleWith("asserting", TaskDefAssertingTask::class.java),
        startupDetails(taskId = "asserting"),
        noOpClient(),
      )

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
  }

  @Test
  @DisplayName("Should push a condition's result and skip the side it did not take")
  fun shouldSkipTheSideNotTaken() {
    TestCondition.decision = true
    val transport = RecordingTransport()

    val result =
      runTask(conditionBundle(withElse = true), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("report_empty"), transport.skipped)
    Assertions.assertEquals(
      listOf("skipmixin_key" to mapOf("skipped" to listOf("report_empty")), "return_value" to true),
      transport.xComs,
    )
    Assertions.assertEquals(
      listOf("xcom:skipmixin_key", "skip:[report_empty]", "xcom:return_value"),
      transport.events,
    )
  }

  @Test
  @DisplayName("Should skip the then side when a condition does not hold")
  fun shouldSkipThenSideWhenConditionIsFalse() {
    TestCondition.decision = false
    val transport = RecordingTransport()

    runTask(conditionBundle(withElse = true), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertEquals(listOf("load"), transport.skipped)
    Assertions.assertEquals(false, transport.xComs.last().second)
    Assertions.assertEquals(listOf("xcom:skipmixin_key", "skip:[load]", "xcom:return_value"), transport.events)
  }

  @Test
  @DisplayName("Should skip nothing when a one-sided condition holds")
  fun shouldSkipNothingWhenOneSidedConditionHolds() {
    TestCondition.decision = true
    val transport = RecordingTransport()

    runTask(conditionBundle(withElse = false), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(listOf("return_value" to true), transport.xComs)
    Assertions.assertEquals(listOf("xcom:return_value"), transport.events)
  }

  @Test
  @DisplayName("Should fail a condition that throws, without pushing or skipping anything")
  fun shouldFailConditionThatThrows() {
    TestCondition.decision = null
    val transport = RecordingTransport()

    val result =
      runTask(conditionBundle(withElse = true), startupDetails(taskId = "gate"), Client(startupDetails("gate"), transport))

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(emptyList<Pair<String, Any>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should push the case a switch chose and skip every other one")
  fun shouldSkipTheCasesNotChosen() {
    TestSwitch.choice = HandleLongTask::class.java
    val transport = RecordingTransport()

    val result = runTask(switchBundle(), startupDetails(taskId = "pick"), Client(startupDetails("pick"), transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("handle_short"), transport.skipped)
    Assertions.assertEquals(
      listOf("skipmixin_key" to mapOf("skipped" to listOf("handle_short")), "return_value" to "handle_long"),
      transport.xComs,
    )
  }

  @Test
  @DisplayName("Should fail a switch that chose a task it cannot run")
  fun shouldFailSwitchThatChoseAnUnknownCase() {
    TestSwitch.choice = SuccessTask::class.java
    val transport = RecordingTransport()

    val result = runTask(switchBundle(), startupDetails(taskId = "pick"), Client(startupDetails("pick"), transport))

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(emptyList<Pair<String, Any>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should fail a generated switch that chose a task of the Dag that is not one of its cases")
  fun shouldFailGeneratedSwitchThatChoseANonCase() {
    val dag = DagDef("test_dag")
    val long = dag.task<Unit>("handle_long", HandleLongTask::class.java)
    val short = dag.task<Unit>("handle_short", HandleShortTask::class.java)
    dag.task<Unit>("unlisted", UnlistedTask::class.java)
    dag.Switch("pick", TestGeneratedSwitch::class.java).Case(long).Case(short)
    val transport = RecordingTransport()

    val result = runTask(Bundle(listOf(dag)), startupDetails(taskId = "pick"), Client(startupDetails("pick"), transport))

    Assertions.assertInstanceOf(TaskState::class.java, result)
    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.skipped)
    Assertions.assertEquals(emptyList<Pair<String, Any>>(), transport.xComs)
  }

  @Test
  @DisplayName("Should push and skip nothing when a condition decides after its execution_timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotSkipPastTheTimeout() {
    TestCondition.decision = true
    TestCondition.delay = Duration.ofMillis(500)
    try {
      val transport = RecordingTransport()
      val request = startupDetails("gate").also { it.tiContext.executionTimeout = 0.1 }

      val result = runTask(conditionBundle(withElse = true), request, Client(request, transport))

      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
      Assertions.assertEquals(emptyList<String>(), transport.events, "the next try can still take either side")
    } finally {
      TestCondition.delay = Duration.ZERO
    }
  }

  @Test
  @DisplayName("Should let a condition succeed when its execution_timeout passes after it sent the skip")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldKeepADecisionSentBeforeTheTimeout() {
    TestCondition.decision = true
    // The task writes two XComs, so the timeout passes during the second, after the skip.
    val transport = RecordingTransport().also { it.xComDelay = Duration.ofMillis(600) }
    val request = startupDetails("gate").also { it.tiContext.executionTimeout = 1.0 }

    val result = runTask(conditionBundle(withElse = true), request, Client(request, transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("report_empty"), transport.skipped)
  }

  @Test
  @DisplayName("Should stop waiting for a triggered Dag run once the task's execution_timeout has passed")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldStopWaitingPastTheTimeout() {
    val dag = DagDef("test_dag")
    dag.task(
      "trigger",
      TriggerDagRun(
        "downstream",
      ).config("wait_for_completion", true).config("deferrable", false).config("poke_interval", Duration.ofSeconds(1)),
    )
    val transport = RecordingTransport().also { it.dagRunStates += "success" }
    val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

    val result = runTask(Bundle(listOf(dag)), request, Client(request, transport))

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(listOf("success"), transport.dagRunStates, "it did not read the run's state again")
  }

  @Test
  @DisplayName("Should let a trigger task that does not wait succeed when its run was triggered past its execution_timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldKeepARunTriggeredPastTheTimeout() {
    // As in Python, whose timer covers only execute(): failing here would make a retry trigger a second run.
    val transport = RecordingTransport().also { it.triggerDelay = Duration.ofMillis(500) }
    val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

    val result = runOnClock(triggerBundle(), request, transport)

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("downstream"), transport.triggered)
  }

  @Test
  @DisplayName("Should trigger no run once the task's execution_timeout has passed")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotTriggerPastTheTimeout() {
    val dag = DagDef("test_dag")
    dag.task("trigger", TriggerDagRun("downstream").config("fail_when_dag_is_paused", true))
    val transport = RecordingTransport().also { it.pausedDelay = Duration.ofMillis(500) }
    val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

    val result = runTask(Bundle(listOf(dag)), request, Client(request, transport))

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.triggered)
  }

  @Test
  @DisplayName("Should time out a trigger task that waits when it reads its run's state past the execution_timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldTimeOutOnAStateReadPastTheTimeout() {
    val seen = mutableListOf<Throwable>()
    val dag = DagDef("test_dag")
    dag
      .task(
        "trigger",
        TriggerDagRun(
          "downstream",
        ).config("wait_for_completion", true).config("deferrable", false).config("poke_interval", Duration.ofSeconds(1)),
      ).retryPolicy { e, _ ->
        seen += e
        RetryDecision.fail("asked")
      }
    // The read starts before the deadline and returns after it.
    val transport =
      RecordingTransport().also {
        it.dagRunStates += "success"
        it.stateDelay = Duration.ofSeconds(1)
      }
    val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 1.5 }

    val result = runTask(Bundle(listOf(dag)), request, Client(request, transport))

    Assertions.assertEquals("asked", (result as TaskState).retryReason)
    Assertions.assertInstanceOf(TaskTimeoutException::class.java, seen.single(), "asked once, about the timeout")
  }

  @Test
  @DisplayName("Should keep the deferral of a trigger task whose run was triggered past its execution_timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldDeferARunTriggeredPastTheTimeout() {
    val dag = DagDef("test_dag")
    dag.task("trigger", TriggerDagRun("downstream").config("wait_for_completion", true).config("deferrable", true))
    val transport = RecordingTransport().also { it.triggerDelay = Duration.ofMillis(500) }
    val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

    val result = runOnClock(Bundle(listOf(dag)), request, transport)

    Assertions.assertInstanceOf(DeferTask::class.java, result)
    Assertions.assertEquals(listOf("downstream"), transport.triggered)
  }

  @Test
  @DisplayName("Should trigger no run when the execution_timeout passes while the run's link is written")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotTriggerAfterASlowLink() {
    val transport = RecordingTransport().also { it.xComDelay = Duration.ofMillis(500) }
    val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

    val result = runTask(triggerBundle(), request, Client(request, transport))

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(emptyList<String>(), transport.triggered)
  }

  @Test
  @DisplayName("Should read a task's arguments before its execution_timeout starts, however slow the read")
  fun shouldReadArgumentsBeforeTheTimeout() {
    for (taskClass in listOf(ArgumentTask::class.java, InputArgumentTask::class.java)) {
      val transport = RecordingTransport().also { it.xComReadDelay = Duration.ofMillis(300) }
      val request =
        startupDetails("value").also {
          it.tiContext.executionTimeout = 0.1
          it.tiContext.argBindings =
            listOf(
              mapOf("kind" to "literal", "name" to "region_code", "value" to "emea"),
              mapOf("kind" to "xcom", "name" to "threshold", "task_id" to "upstream"),
            )
        }

      val result = runOnClock(bundleWith("value", taskClass), request, transport)

      Assertions.assertInstanceOf(SucceedTask::class.java, result, taskClass.simpleName)
      Assertions.assertEquals(listOf("return_value" to 0.5), transport.xComs, taskClass.simpleName)
    }
  }

  @Test
  @DisplayName("Should call an InputTask's own two-argument execute when its class overrides it")
  fun shouldCallAnOverriddenInputTaskExecute() {
    val transport = RecordingTransport()
    val request = startupDetails("value")

    val result = runTask(bundleWith("value", OverridingInputTask::class.java), request, Client(request, transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("return_value" to "own"), transport.xComs)
  }

  @Test
  @DisplayName("Should push nothing for a task that returns its value after its execution_timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotPushALateValue() {
    SlowValueTask.delay = Duration.ofMillis(500)
    try {
      val transport = RecordingTransport()
      val request = startupDetails("value").also { it.tiContext.executionTimeout = 0.1 }

      val result = runTask(bundleWith("value", SlowValueTask::class.java), request, Client(request, transport))

      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
      Assertions.assertEquals(emptyList<String>(), transport.events, "Python pushes what execute returns only after its timer")
    } finally {
      SlowValueTask.delay = Duration.ZERO
    }
  }

  @Test
  @DisplayName("Should not time the push of a value that a task returned within its execution_timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotTimeThePush() {
    val transport = RecordingTransport().also { it.xComDelay = Duration.ofMillis(500) }
    val request = startupDetails("value").also { it.tiContext.executionTimeout = 0.1 }

    val result = runOnClock(bundleWith("value", SlowValueTask::class.java), request, transport)

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("return_value" to 42), transport.xComs)
  }

  @Test
  @DisplayName("Should ask the policy about a push that fails after the execution_timeout, not about a timeout")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldAskAboutAFailedPushPastTheTimeout() {
    val seen = mutableListOf<Throwable>()
    val dag = DagDef("test_dag").addTask(TaskDef("value", SlowValueTask::class.java))
    dag.retryPolicy { e, _ ->
      seen += e
      RetryDecision.fail("asked")
    }
    val transport =
      RecordingTransport().also {
        it.xComDelay = Duration.ofMillis(500)
        it.xComFailure = IllegalStateException("cannot push")
      }
    val request = startupDetails("value").also { it.tiContext.executionTimeout = 0.1 }

    runOnClock(Bundle(listOf(dag)), request, transport)

    Assertions.assertEquals("cannot push", seen.single().message)
  }

  @Test
  @DisplayName("Should ask the policy about a trigger request that fails after the execution_timeout, about the request's own error")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldAskAboutAFailedRequestPastTheTimeout() {
    // Not waiting, deferring the wait, and polling: Python's timer has stopped before the request in each.
    for ((wait, deferrable) in listOf(false to false, true to true, true to false)) {
      val seen = mutableListOf<Throwable>()
      val dag = DagDef("test_dag")
      dag
        .task("trigger", TriggerDagRun("downstream").config("wait_for_completion", wait).config("deferrable", deferrable))
        .retryPolicy { e, _ ->
          seen += e
          RetryDecision.fail("asked")
        }
      val transport =
        RecordingTransport().also {
          it.triggerDelay = Duration.ofMillis(500)
          it.triggerFailure = IllegalStateException("api down")
        }
      val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

      runOnClock(Bundle(listOf(dag)), request, transport)

      Assertions.assertEquals("api down", seen.single().message, "wait_for_completion=$wait, deferrable=$deferrable")
    }
  }

  @Test
  @DisplayName("Should time out a task that polls, without reading the run's state, when its request returns after the deadline")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldPollAgainstTheOriginalDeadline() {
    val dag = DagDef("test_dag")
    dag.task(
      "trigger",
      TriggerDagRun(
        "downstream",
      ).config("wait_for_completion", true).config("deferrable", false).config("poke_interval", Duration.ofSeconds(1)),
    )
    val transport =
      RecordingTransport().also {
        it.triggerDelay = Duration.ofMillis(500)
        it.dagRunStates += "success"
      }
    val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

    val result = runOnClock(Bundle(listOf(dag)), request, transport)

    Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state)
    Assertions.assertEquals(listOf("success"), transport.dagRunStates, "the untimed request does not extend the deadline")
  }

  @Test
  @DisplayName("Should skip or fail a trigger task whose run already exists, past the timeout too, without asking the policy")
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  fun shouldNotAskWhenTheRunExists() {
    for ((skip, state) in listOf(false to TaskState.State.FAILED, true to TaskState.State.SKIPPED)) {
      var asked = false
      val dag = DagDef("test_dag")
      dag
        .task(
          "trigger",
          TriggerDagRun(
            "downstream",
          ).config("wait_for_completion", true).config("deferrable", false).config("skip_when_already_exists", skip),
        ).retryPolicy { _, _ ->
          asked = true
          RetryDecision.retry()
        }
      val transport =
        RecordingTransport().also {
          it.triggerDelay = Duration.ofMillis(500)
          it.alreadyExists = true
        }
      val request = startupDetails("trigger").also { it.tiContext.executionTimeout = 0.1 }

      val result = runOnClock(Bundle(listOf(dag)), request, transport)

      Assertions.assertEquals(state, (result as TaskState).state, "skip_when_already_exists=$skip")
      Assertions.assertFalse(asked, "as in Python, which neither times nor asks about an existing run")
    }
  }

  @Test
  @DisplayName("Should run a trigger task itself and push the ID of the run it started")
  fun shouldRunTriggerTask() {
    val transport = RecordingTransport()

    val result = runTask(triggerBundle(), startupDetails(taskId = "trigger"), Client(startupDetails("trigger"), transport))

    Assertions.assertInstanceOf(SucceedTask::class.java, result)
    Assertions.assertEquals(listOf("downstream"), transport.triggered)
    Assertions.assertTrue("trigger_run_id" in transport.xComs.map { it.first }) { "pushed: ${transport.xComs}" }
  }

  @Test
  @DisplayName("Should fail a trigger task whose client throws, including when the client throws CancellationException")
  fun shouldFailTriggerTaskWhenClientThrows() {
    for (failure in listOf(IllegalStateException("boom"), CancellationException("the request was cancelled"))) {
      val transport = RecordingTransport().also { it.triggerFailure = failure }

      val result = runTask(triggerBundle(), startupDetails(taskId = "trigger"), Client(startupDetails("trigger"), transport))

      Assertions.assertInstanceOf(TaskState::class.java, result, failure.javaClass.simpleName)
      Assertions.assertEquals(TaskState.State.FAILED, (result as TaskState).state, failure.javaClass.simpleName)
      Assertions.assertFalse("trigger_run_id" in transport.xComs.map { it.first }, failure.javaClass.simpleName)
    }
  }

  private fun triggerBundle(): Bundle {
    val dag = DagDef("test_dag")
    dag.task("trigger", TriggerDagRun("downstream"))
    return Bundle(listOf(dag))
  }

  private fun switchBundle(): Bundle {
    val dag = DagDef("test_dag")
    val long = dag.task<Unit>("handle_long", HandleLongTask::class.java)
    val short = dag.task<Unit>("handle_short", HandleShortTask::class.java)
    dag.Switch("pick", TestSwitch::class.java).Case(long).Case(short)
    return Bundle(listOf(dag))
  }

  private fun conditionBundle(withElse: Boolean): Bundle {
    val dag = DagDef("test_dag")
    val load = dag.task<Unit>("load", SuccessTask::class.java)
    val reportEmpty = dag.task<Unit>("report_empty", SuccessTask::class.java)
    val condition = dag.If("gate", TestCondition::class.java).Then(load)
    if (withElse) condition.Else(reportEmpty)
    return Bundle(listOf(dag))
  }

  private fun bundleWith(
    taskId: String,
    taskClass: Class<out Task>,
  ): Bundle {
    val dag = DagDef("test_dag").addTask(TaskDef(taskId, taskClass))
    return Bundle(listOf(dag))
  }

  private fun startupDetails(taskId: String): StartupDetails =
    StartupDetails().also {
      it.ti =
        TaskInstance().also { o ->
          o.id = UUID.randomUUID()
          o.taskId = taskId
          o.dagId = "test_dag"
          o.runId = "manual__2026-03-31T00:00:00+00:00"
          o.tryNumber = 1
          o.dagVersionId = UUID.randomUUID()
        }
      it.dagRelPath = "/dev/null"
      it.bundleInfo =
        BundleInfo().also { info ->
          info.name = "bundle"
          info.version = "1"
        }
      it.startDate = OffsetDateTime.parse("2026-03-31T00:00:00Z")
      it.tiContext =
        TIRunContext().apply {
          dagRun =
            DagRun().apply {
              dagId = "test_dag"
              runId = "manual__2026-03-31T00:00:00+00:00"
            }
        }
      it.sentryIntegration = ""
    }

  private fun noOpClient() =
    Client(
      startupDetails(taskId = "unused"),
      object : org.apache.airflow.sdk.execution.Client {
        override fun getConnection(id: String) = throw UnsupportedOperationException("not used in test")

        override fun getVariable(key: String) = throw UnsupportedOperationException("not used in test")

        override fun setVariable(
          key: String,
          value: String,
          description: String?,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun deleteVariable(key: String): Unit = throw UnsupportedOperationException("not used in test")

        override fun getXCom(
          key: String,
          dagId: String,
          taskId: String,
          runId: String,
          mapIndex: Int?,
          includePriorDates: Boolean,
        ) = throw UnsupportedOperationException("not used in test")

        override fun setXCom(
          key: String,
          value: Any?,
          dagId: String,
          taskId: String,
          runId: String,
          mapIndex: Int,
          dagResult: Boolean,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun getTaskStateStore(
          tiId: UUID,
          key: String,
        ) = throw UnsupportedOperationException("not used in test")

        override fun setTaskStateStore(
          tiId: UUID,
          key: String,
          value: Any,
          expiresAt: OffsetDateTime?,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun deleteTaskStateStore(
          tiId: UUID,
          key: String,
        ): Unit = throw UnsupportedOperationException("not used in test")

        override fun clearTaskStateStore(tiId: UUID): Unit = throw UnsupportedOperationException("not used in test")

        override fun skipDownstreamTasks(taskIds: List<String>): Unit = throw UnsupportedOperationException("not used in test")

        override fun triggerDagRun(
          dagId: String,
          runId: String,
          logicalDate: OffsetDateTime?,
          runAfter: OffsetDateTime?,
          conf: Map<String, Any?>?,
          resetDagRun: Boolean,
          note: String?,
        ): Boolean = throw UnsupportedOperationException("not used in test")

        override fun getDagRunState(
          dagId: String,
          runId: String,
        ): String = throw UnsupportedOperationException("not used in test")

        override fun isDagPaused(dagId: String): Boolean = throw UnsupportedOperationException("not used in test")
      },
    )

  /** Decides what [decision] holds; a null one throws, standing for a condition body that fails. */
  class TestCondition : ConditionTask {
    override fun decide(
      context: Context,
      client: Client,
    ): Boolean {
      Thread.sleep(delay.toMillis())
      return decision ?: throw IllegalStateException("boom")
    }

    companion object {
      var decision: Boolean? = true
      var delay: Duration = Duration.ZERO
    }
  }

  class HandleLongTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  class HandleShortTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  /** Chooses whatever [choice] holds, so a test can drive it to a case or past one. */
  class TestSwitch : SwitchTask {
    override fun choose(
      context: Context,
      client: Client,
    ): Class<out Task> = choice

    companion object {
      var choice: Class<out Task> = HandleLongTask::class.java
    }
  }

  class UnlistedTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) = Unit
  }

  /** The shape the annotation processor generates: it returns the class of a task, here one that is no case. */
  class TestGeneratedSwitch : SwitchTask {
    override fun choose(
      context: Context,
      client: Client,
    ): Class<out Task> = UnlistedTask::class.java
  }

  /** A [System.nanoTime] that only the transport's delays move. */
  class TestClock {
    var now = 0L

    fun nanoTime(): Long = now
  }

  /** Runs [request] against [transport] on a fake clock, so that the task's work takes no real time. */
  private fun runOnClock(
    bundle: Bundle,
    request: StartupDetails,
    transport: RecordingTransport,
  ): Any {
    val clock = TestClock().also { transport.clock = it }
    return runTask(bundle, request, Client(request, transport), clock::nanoTime)
  }

  /** Records what a deciding task pushed and asked to skip, and the order of the two. */
  private class RecordingTransport : org.apache.airflow.sdk.execution.Client {
    val xComs = mutableListOf<Pair<String, Any?>>()
    val skipped = mutableListOf<String>()
    val events = mutableListOf<String>()
    val triggered = mutableListOf<String>()
    var triggerFailure: Throwable? = null
    val dagRunStates = ArrayDeque<String>()
    var triggerDelay: Duration = Duration.ZERO
    var stateDelay: Duration = Duration.ZERO
    var pausedDelay: Duration = Duration.ZERO
    var xComDelay: Duration = Duration.ZERO
    var xComReadDelay: Duration = Duration.ZERO

    /** When set, a delay moves this clock instead of sleeping, so a test does not race a real one. */
    var clock: TestClock? = null

    fun pause(delay: Duration) {
      clock?.let { it.now += delay.toNanos() } ?: Thread.sleep(delay.toMillis())
    }

    var xComFailure: Throwable? = null
    var alreadyExists = false

    override fun setXCom(
      key: String,
      value: Any?,
      dagId: String,
      taskId: String,
      runId: String,
      mapIndex: Int,
      dagResult: Boolean,
    ) {
      pause(xComDelay)
      xComFailure?.let { throw it }
      xComs += key to value
      events += "xcom:$key"
    }

    override fun skipDownstreamTasks(taskIds: List<String>) {
      skipped += taskIds
      events += "skip:$taskIds"
    }

    override fun getConnection(id: String) = throw UnsupportedOperationException("not used in test")

    override fun getVariable(key: String) = throw UnsupportedOperationException("not used in test")

    override fun setVariable(
      key: String,
      value: String,
      description: String?,
    ): Unit = throw UnsupportedOperationException("not used in test")

    override fun deleteVariable(key: String): Unit = throw UnsupportedOperationException("not used in test")

    override fun getXCom(
      key: String,
      dagId: String,
      taskId: String,
      runId: String,
      mapIndex: Int?,
      includePriorDates: Boolean,
    ): XComResult {
      pause(xComReadDelay)
      return XComResult().also {
        it.key = key
        it.value = 0.5
      }
    }

    override fun getTaskStateStore(
      tiId: UUID,
      key: String,
    ) = throw UnsupportedOperationException("not used in test")

    override fun setTaskStateStore(
      tiId: UUID,
      key: String,
      value: Any,
      expiresAt: OffsetDateTime?,
    ): Unit = throw UnsupportedOperationException("not used in test")

    override fun deleteTaskStateStore(
      tiId: UUID,
      key: String,
    ): Unit = throw UnsupportedOperationException("not used in test")

    override fun clearTaskStateStore(tiId: UUID): Unit = throw UnsupportedOperationException("not used in test")

    override fun triggerDagRun(
      dagId: String,
      runId: String,
      logicalDate: OffsetDateTime?,
      runAfter: OffsetDateTime?,
      conf: Map<String, Any?>?,
      resetDagRun: Boolean,
      note: String?,
    ): Boolean {
      triggered += dagId
      pause(triggerDelay)
      triggerFailure?.let { throw it }
      return alreadyExists
    }

    override fun getDagRunState(
      dagId: String,
      runId: String,
    ): String {
      pause(stateDelay)
      return dagRunStates.removeFirst()
    }

    override fun isDagPaused(dagId: String): Boolean {
      pause(pausedDelay)
      return false
    }
  }

  /** What the processor generates for a task method that takes two arguments and returns the second. */
  class ArgumentTask :
    ValueTask,
    PreparedTask {
    private var threshold: Double? = null

    override fun prepare(
      context: Context,
      client: Client,
    ) {
      val args = TaskArgs.of(context, client, 2)
      threshold = args.get(1, Double::class.javaObjectType)
    }

    override fun call(
      context: Context,
      client: Client,
    ): Any? = threshold
  }

  /** A task written against the interface, which pushes the threshold its input binds. */
  class InputArgumentTask : InputTask<SummaryInput> {
    override fun execute(
      context: Context,
      client: Client,
      input: SummaryInput,
    ) {
      client.setXCom(value = input.threshold)
    }
  }

  /** An input task written before the SDK bound inputs itself, which does its own work in the two-argument execute. */
  class OverridingInputTask : InputTask<SummaryInput> {
    override fun execute(
      context: Context,
      client: Client,
    ) {
      client.setXCom(value = "own")
    }

    override fun execute(
      context: Context,
      client: Client,
      input: SummaryInput,
    ): Unit = throw IllegalStateException("the SDK bypassed the task's own execute")
  }

  /** A task method that returns 42, after [delay], as the processor generates one. */
  class SlowValueTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any {
      Thread.sleep(delay.toMillis())
      return 42
    }

    companion object {
      var delay: Duration = Duration.ZERO
    }
  }

  class SuccessTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) {
    }
  }

  class StoppableSuccessTask : StoppableTask {
    override fun execute(
      context: Context,
      client: Client,
    ) {
    }

    override fun onKill(context: Context) = Unit
  }

  class CancelledTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw CancellationException("the future this task waits for was cancelled")
  }

  /** What the processor generates for a task method that returns a reference type and returns null. */
  class NullResultTask : ValueTask {
    override fun call(
      context: Context,
      client: Client,
    ): Any? = null
  }

  class FailingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw IllegalStateException("boom")
  }

  class ErrorThrowingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw NoClassDefFoundError("simulated")
  }

  class ThrowingConstructorTask : Task {
    init {
      throw IllegalStateException("constructor boom")
    }

    override fun execute(
      context: Context,
      client: Client,
    ) {
    }
  }

  class StaticInitFailureTask : Task {
    companion object {
      init {
        throw IllegalStateException("static init boom")
      }
    }

    override fun execute(
      context: Context,
      client: Client,
    ) {
    }
  }

  class NoDefaultConstructorTask(
    unused: String,
  ) : Task {
    override fun execute(
      context: Context,
      client: Client,
    ): Unit = throw IllegalStateException("should not be reachable")
  }

  class TaskDefAssertingTask : Task {
    override fun execute(
      context: Context,
      client: Client,
    ) {
      check(context.taskDef?.id == context.ti.taskId) {
        "expected the runner to thread the task definition into the context"
      }
    }
  }
}
