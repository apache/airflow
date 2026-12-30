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

import kotlinx.coroutines.runBlocking
import org.apache.airflow.sdk.Bundle
import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.DeciderDef
import org.apache.airflow.sdk.FixedCountGate
import org.apache.airflow.sdk.LoopDecision
import org.apache.airflow.sdk.SKIPMIXIN_SKIPPED
import org.apache.airflow.sdk.SKIPMIXIN_XCOM_KEY
import org.apache.airflow.sdk.StoppableTask
import org.apache.airflow.sdk.Task
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.UntilTask
import org.apache.airflow.sdk.execution.comm.AssetProfile
import org.apache.airflow.sdk.execution.comm.LoopDecisionPayload
import org.apache.airflow.sdk.execution.comm.RetryTask
import org.apache.airflow.sdk.execution.comm.SetExecutionTimeout
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.SucceedTask
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.readLoop
import org.apache.airflow.sdk.readLoopContext
import java.lang.reflect.InvocationTargetException
import java.time.OffsetDateTime
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

internal object TaskResult {
  fun success(
    endDate: OffsetDateTime = OffsetDateTime.now(),
    taskOutlets: List<AssetProfile> = emptyList(),
    outletEvents: List<Map<String, Any?>> = emptyList(),
    renderedMapIndex: String? = null,
  ) = SucceedTask().also {
    it.state = "success"
    it.endDate = endDate
    it.taskOutlets = taskOutlets
    it.outletEvents = outletEvents
    it.renderedMapIndex = renderedMapIndex
  }

  fun retry(
    endDate: OffsetDateTime = OffsetDateTime.now(),
    renderedMapIndex: String? = null,
  ) = RetryTask().also {
    it.endDate = endDate
    it.renderedMapIndex = renderedMapIndex
  }

  fun of(
    state: TaskState.State,
    endDate: OffsetDateTime = OffsetDateTime.now(),
    renderedMapIndex: String? = null,
  ) = TaskState().also {
    it.state = state
    it.endDate = endDate
    it.renderedMapIndex = renderedMapIndex
  }

  fun failure(shouldRetry: Boolean) = if (shouldRetry) retry() else of(TaskState.State.FAILED)
}

/**
 * Runs a deciding task: Airflow skips every case it did not choose, and its
 * choice becomes the task's return value.
 */
private fun decide(
  decider: DeciderDef,
  taskDef: TaskDef,
  instance: Task,
  context: Context,
  client: Client,
) {
  val decision = decider.decide(taskDef, instance, context, client)
  if (decision.skipped.isNotEmpty()) {
    // Written before the skip so a cleared case is skipped again, as SkipMixin does.
    client.setXCom(SKIPMIXIN_XCOM_KEY, mapOf(SKIPMIXIN_SKIPPED to decision.skipped))
    client.impl.skipDownstreamTasks(decision.skipped)
  }
  client.setXCom(value = decision.value)
}

/**
 * Runs the gate of a task loop and returns the message that ends it, which carries
 * the gate's decision (ADR-0017 decision 5). It pushes no XCom: core creates the
 * next iteration in the transaction that accepts the decision.
 *
 * An exception from [UntilTask.check] reaches the caller, and fails the gate like
 * any other task. A gate that Airflow runs with no loop context, a `null`
 * decision, a reason that the supervisor cannot decode, and a decision to
 * continue at the last iteration fail it without a retry, as Python's `LoopMaxIterationsExceeded` does. The
 * supervisor masks the reason, in the task log and in the decision alike.
 */
private fun runLoopGate(
  request: StartupDetails,
  gate: UntilTask,
  context: Context,
  client: Client,
): Any {
  val loop = readLoopContext(request)
  if (loop == null) {
    TaskRunner.logger.error(
      "Task is the gate of a task loop, but Airflow ran it with no loop context; the Dag version it ran " +
        "against does not declare the loop",
      mapOf("ti" to request.ti),
    )
    return TaskResult.of(TaskState.State.FAILED)
  }
  // A gate written in Java can return null although check() declares a LoopDecision.
  val decision: LoopDecision? =
    if (gate is FixedCountGate) LoopDecision(loop.index >= loop.maxIterations) else gate.check(context, client)
  if (decision == null) {
    TaskRunner.logger.error("The gate of a task loop returned no LoopDecision", mapOf("ti" to request.ti))
    return TaskResult.of(TaskState.State.FAILED)
  }
  // An empty reason is no reason, as Python's `result.reason or None` makes it.
  val reason = decision.reason?.takeIf { it.isNotEmpty() }
  reason?.let { reason ->
    // A NUL is refused by core, and a lone surrogate has no UTF-8 encoding for the supervisor to decode.
    if ('\u0000' in reason || reason.hasLoneSurrogate()) {
      TaskRunner.logger.error(
        "The reason of a loop decision cannot hold a NUL character or a lone surrogate",
        mapOf("ti" to request.ti),
      )
      return TaskResult.of(TaskState.State.FAILED)
    }
  }
  val payload =
    LoopDecisionPayload().also {
      it.stop = decision.stop
      it.reason = reason
    }
  val suffix = reason?.let { ": $it" } ?: ""
  if (!decision.stop && loop.index >= loop.maxIterations) {
    TaskRunner.logger.error(
      "Loop condition remained false at max_iterations=${loop.maxIterations}$suffix",
      mapOf("ti" to request.ti),
    )
    return TaskResult.of(TaskState.State.FAILED).also { it.loopDecision = payload }
  }
  TaskRunner.logger.info(
    "Loop iteration ${loop.index}: ${if (decision.stop) "stop" else "continue"}$suffix",
    mapOf("index" to loop.index, "max_iterations" to loop.maxIterations),
  )
  return TaskResult.success().also { it.loopDecision = payload }
}

private fun String.hasLoneSurrogate(): Boolean =
  indices.any { i ->
    val c = this[i]
    (c.isHighSurrogate() && (i + 1 >= length || !this[i + 1].isLowSurrogate())) ||
      (c.isLowSurrogate() && (i == 0 || !this[i - 1].isHighSurrogate()))
  }

internal object TaskRunner {
  val logger = Logger(TaskRunner::class)

  private fun withTimeout(
    request: StartupDetails,
    cancellation: Cancellation?,
    armSupervisor: (Double) -> Unit,
    execute: () -> Any,
  ): Any {
    val raw = request.tiContext.executionTimeout ?: return execute()
    val seconds = (raw as Number).toDouble()
    if (seconds == 0.0) return execute()

    fun failure(reason: String): Any {
      logger.error(reason, mapOf("ti" to request.ti))
      return if (request.tiContext.shouldRetry) {
        TaskResult.retry().also { it.retryReason = reason }
      } else {
        TaskResult.of(TaskState.State.FAILED).also { it.retryReason = reason }
      }
    }

    if (seconds < 0) return failure("execution_timeout of $seconds seconds has already elapsed")
    armSupervisor(seconds)
    val task = Thread.currentThread()
    val finished = CountDownLatch(1)
    val expired = CompletableFuture<Boolean>()
    val nanos = (seconds * 1e9).toLong()
    val start = System.nanoTime()
    thread(isDaemon = true, name = "airflow-execution-timeout") {
      val remaining = nanos - (System.nanoTime() - start)
      val timedOut = !finished.await(remaining, TimeUnit.NANOSECONDS)
      try {
        if (timedOut) {
          if (cancellation == null) task.interrupt() else cancellation.timeout(task)
        }
      } finally {
        expired.complete(timedOut)
      }
    }
    val result = runCatching(execute)
    val elapsed = System.nanoTime() - start
    finished.countDown()
    // Wait for the timer so a late interrupt cannot reach the next coordinator call.
    if (expired.join() || elapsed >= nanos) {
      Thread.interrupted()
      return failure("task timed out after $seconds seconds")
    }
    return result.getOrThrow()
  }

  internal fun runTask(
    bundle: Bundle,
    request: StartupDetails,
    client: Client,
    cancellation: Cancellation? = null,
    armSupervisor: (Double) -> Unit = {},
  ): Any {
    val taskDef =
      bundle.taskDef(request.ti.dagId, request.ti.taskId)
        ?: return TaskResult.of(TaskState.State.REMOVED)
    taskDef.trigger?.let { trigger ->
      return try {
        withTimeout(request, null, armSupervisor) { TriggerRunner.run(trigger, request, client) }
      } catch (e: Throwable) {
        logger.error(
          "Error triggering Dag run",
          mapOf("ti" to request.ti, "error" to e, "trace" to e.stackTraceToString()),
        )
        TaskResult.failure(request.tiContext.shouldRetry)
      }
    }
    val definition = taskDef.definition
    val instance =
      try {
        definition.getDeclaredConstructor().newInstance()
      } catch (e: InvocationTargetException) {
        val cause = e.cause ?: e
        logger.error(
          "Task class constructor threw an exception",
          mapOf("ti" to request.ti, "taskClass" to definition.name, "error" to cause, "trace" to cause.stackTraceToString()),
        )
        // Retrying cannot help: instantiation fails the same way on every try.
        return TaskResult.failure(shouldRetry = false)
      } catch (e: ReflectiveOperationException) {
        logger.error(
          "Cannot instantiate task class. A task class must be public, concrete, and declare a public no-argument constructor",
          mapOf("ti" to request.ti, "taskClass" to definition.name, "error" to e, "trace" to e.stackTraceToString()),
        )
        return TaskResult.failure(shouldRetry = false)
      } catch (e: Throwable) {
        // A valid class can still fail to initialize (static initializer, linkage); a fresh JVM may succeed.
        logger.error(
          "Error initializing task class",
          mapOf("ti" to request.ti, "taskClass" to definition.name, "error" to e, "trace" to e.stackTraceToString()),
        )
        return TaskResult.failure(request.tiContext.shouldRetry)
      }
    return try {
      val context = Context.from(request, taskDef, cancellation)
      context.loopReader = readLoop(request, client, gate = taskDef.loopGate != null)
      if (instance is StoppableTask) cancellation?.hold(instance, context)
      withTimeout(request, cancellation, armSupervisor) {
        if (taskDef.loopGate != null) return@withTimeout runLoopGate(request, instance as UntilTask, context, client)
        val decider = taskDef.decider
        if (decider == null) instance.execute(context, client) else decide(decider, taskDef, instance, context, client)
        TaskResult.success()
      }
    } catch (e: Throwable) {
      // Throwable includes CancellationException, which a task gets from a future that onKill cancelled.
      // The serve coroutine's own cancellation cannot reach this blocking call, so the exception comes
      // from the task.
      logger.error("Error executing task", mapOf("ti" to request.ti, "error" to e, "trace" to e.stackTraceToString()))
      TaskResult.failure(request.tiContext.shouldRetry && e !is NonRetryableException)
    }
  }
}

internal fun runTask(
  bundle: Bundle,
  request: StartupDetails,
  comm: CoordinatorComm,
  cancellation: Cancellation,
): Any =
  TaskRunner.runTask(bundle, request, Client(request, CoordinatorClient(comm)), cancellation) { seconds ->
    runBlocking { comm.communicate<Unit>(SetExecutionTimeout().apply { timeoutSeconds = seconds }) }
  }

internal fun runTask(
  bundle: Bundle,
  request: StartupDetails,
  client: Client,
) = TaskRunner.runTask(bundle, request, client)
