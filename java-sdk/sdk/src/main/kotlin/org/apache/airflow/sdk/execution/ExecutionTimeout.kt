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

import org.apache.airflow.sdk.TaskTimeoutException
import org.apache.airflow.sdk.execution.comm.StartupDetails
import java.time.Duration
import java.util.concurrent.TimeUnit

/**
 * Times a task against its `execution_timeout`, so that a failure is told to be a timeout by when it
 * happened and not by when a stop signal arrived. It stops only a `TriggerDagRun` task that waits
 * for its run, which [TriggerRunner] ends at the deadline. Any other task runs until the supervisor's
 * `SIGTERM`, `killed_task_cleanup_time` after the timeout.
 *
 * The deadline counts from the supervisor's answer to `SetExecutionTimeout`. The supervisor restarts
 * its own deadline when the message arrives, so its `SIGTERM` comes after this deadline has passed.
 */
internal class ExecutionTimeout private constructor(
  private val seconds: Double,
  private val nanoTime: () -> Long,
) {
  @Volatile
  private var deadline: Long? = null

  @Volatile
  private var stoppedDeadline: Long? = null

  /**
   * Tells the supervisor the timeout through [arm], then starts the clock, so that the time the
   * supervisor takes to answer does not count. Throws [TaskTimeoutException] for a timeout that has
   * already elapsed, as Python does.
   */
  fun start(arm: (seconds: Double) -> Unit) {
    if (seconds < 0) {
      deadline = nanoTime()
      throw timeoutException(null)
    }
    try {
      arm(seconds)
    } catch (e: Exception) {
      // The supervisor keeps the deadline it started when it sent the task, which is earlier, so a
      // stop at the timeout can come before this deadline.
      TaskRunner.logger.warning("Cannot tell the supervisor the task's execution_timeout", mapOf("error" to e))
    }
    deadline = nanoTime() + seconds.toNanos()
  }

  /** Whether the timeout passed at [at], a [System.nanoTime] reading, or before. */
  fun firedBy(at: Long): Boolean = deadline?.let { at - it >= 0 } == true

  /** The time left before the deadline, zero once it has passed, or null while the clock is not running. */
  fun remaining(): Duration? = deadline?.let { Duration.ofNanos((it - nanoTime()).coerceAtLeast(0)) }

  /** Throws [TaskTimeoutException] when the timeout has passed. */
  fun check() {
    if (firedBy(nanoTime())) throw timeoutException(null)
  }

  /**
   * Stops the clock, so that nothing from here on is a timeout, as Python's timer stops when
   * `execute()` returns. Throws [TaskTimeoutException] when the timeout has already passed.
   */
  fun stop() {
    check()
    stoppedDeadline = deadline
    deadline = null
  }

  /**
   * Starts the clock again after [stop], against the deadline it had, for a `TriggerDagRun` task
   * that polls for its run once its untimed trigger request has returned.
   */
  fun resume() {
    deadline = stoppedDeadline
  }

  /** [error], or a [TaskTimeoutException] caused by it when the timeout passed at [at] or before. */
  fun asTimeout(
    error: Throwable,
    at: Long,
  ): Throwable = if (error !is TaskTimeoutException && firedBy(at)) timeoutException(error) else error

  fun timeoutException(cause: Throwable?) =
    TaskTimeoutException("The task ran past its execution_timeout of ${formatSeconds(seconds)} seconds", cause)

  companion object {
    /** The timeout of the task [request] starts, or null when it has none: unset, and 0, mean none. */
    fun of(
      request: StartupDetails,
      nanoTime: () -> Long = System::nanoTime,
    ): ExecutionTimeout? {
      val seconds = (request.tiContext?.executionTimeout as? Number)?.toDouble() ?: return null
      return if (seconds == 0.0 || seconds.isNaN()) null else ExecutionTimeout(seconds, nanoTime)
    }
  }
}

// About 146 years. Deadlines are compared by difference, so one past Long.MAX_VALUE still works.
private const val MAX_DELAY_NANOS = Long.MAX_VALUE / 2

private fun Double.toNanos(): Long = (this * TimeUnit.SECONDS.toNanos(1)).coerceAtMost(MAX_DELAY_NANOS.toDouble()).toLong()

private fun formatSeconds(seconds: Double): String = if (seconds % 1.0 == 0.0) seconds.toLong().toString() else seconds.toString()
