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
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * Times a task against its `execution_timeout` and records that the timeout passed, so that a
 * failure is told to be a timeout by what happened and not by when a stop signal arrived. It does not
 * stop the task: the supervisor's `SIGTERM` does, `killed_task_cleanup_time` after the timeout.
 *
 * The supervisor's own deadline is restarted when the clock starts, after this one, so its `SIGTERM`
 * never comes before the timeout is recorded.
 */
internal class ExecutionTimeout private constructor(
  private val seconds: Double,
  private val schedule: (delayNanos: Long, action: Runnable) -> AutoCloseable,
) : AutoCloseable {
  @Volatile
  private var firedAt: Long? = null

  @Volatile
  private var pending: AutoCloseable? = null

  /**
   * Starts the clock and then tells the supervisor, through [arm], so that both deadlines count from
   * about the same moment. Throws [TaskTimeoutException] for a timeout that has already elapsed, as
   * Python does.
   */
  fun start(arm: (seconds: Double) -> Unit) {
    if (seconds < 0) {
      firedAt = System.nanoTime()
      throw timeoutException(null)
    }
    pending = schedule(seconds.toNanos()) { firedAt = System.nanoTime() }
    try {
      arm(seconds)
    } catch (e: Exception) {
      // The supervisor keeps the deadline it started when it sent the task, which is earlier, so a
      // stop at the timeout can come before this clock fires.
      TaskRunner.logger.warning("Cannot tell the supervisor the task's execution_timeout", mapOf("error" to e))
    }
  }

  /** Whether the timeout passed at [nanoTime] or before. */
  fun firedBy(nanoTime: Long): Boolean = firedAt?.let { it <= nanoTime } == true

  /** Stops the clock, and throws [TaskTimeoutException] when the timeout passed while the task ran. */
  fun finish() {
    close()
    if (firedAt != null) throw timeoutException(null)
  }

  fun timeoutException(cause: Throwable?) =
    TaskTimeoutException("The task ran past its execution_timeout of ${formatSeconds(seconds)} seconds", cause)

  override fun close() {
    pending?.close()
  }

  companion object {
    /** The timeout of the task [request] starts, or null when it has none: unset, and 0, mean none. */
    fun of(
      request: StartupDetails,
      schedule: (Long, Runnable) -> AutoCloseable = ::scheduleOnDaemonThread,
    ): ExecutionTimeout? {
      val seconds = (request.tiContext?.executionTimeout as? Number)?.toDouble() ?: return null
      return if (seconds == 0.0 || seconds.isNaN()) null else ExecutionTimeout(seconds, schedule)
    }
  }
}

// About 146 years, so a very long timeout cannot overflow the executor's clock.
private const val MAX_DELAY_NANOS = Long.MAX_VALUE / 2

private fun Double.toNanos(): Long = (this * TimeUnit.SECONDS.toNanos(1)).coerceAtMost(MAX_DELAY_NANOS.toDouble()).toLong()

private fun formatSeconds(seconds: Double): String = if (seconds % 1.0 == 0.0) seconds.toLong().toString() else seconds.toString()

private fun scheduleOnDaemonThread(
  delayNanos: Long,
  action: Runnable,
): AutoCloseable {
  val executor =
    Executors.newSingleThreadScheduledExecutor { runnable ->
      Thread(runnable, "airflow-execution-timeout").also { it.isDaemon = true }
    }
  executor.schedule(action, delayNanos, TimeUnit.NANOSECONDS)
  return AutoCloseable { executor.shutdownNow() }
}
