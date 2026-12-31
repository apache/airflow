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
import org.apache.airflow.sdk.ChainPolicy
import org.apache.airflow.sdk.RetryAction
import org.apache.airflow.sdk.RetryContext
import org.apache.airflow.sdk.RetryDecision
import org.apache.airflow.sdk.RetryPolicy
import org.apache.airflow.sdk.RulesPolicy
import org.apache.airflow.sdk.TaskDef
import org.apache.airflow.sdk.TaskInstance
import org.apache.airflow.sdk.TaskTimeoutException
import org.apache.airflow.sdk.effectiveRetryPolicy
import org.apache.airflow.sdk.execution.comm.RescheduleTask
import org.apache.airflow.sdk.execution.comm.StartupDetails
import org.apache.airflow.sdk.execution.comm.TaskState
import org.apache.airflow.sdk.toDateTime
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Locale

// [core] default_task_retries and default_task_retry_delay, in seconds, which the coordinator passes
// once core ADR-0021 decision 6 is in. Airflow fills a task's missing retries and retry_delay from
// the same options, so the runtime then counts a task's retries as the server does.
internal const val DEFAULT_TASK_RETRIES_ENV = "AIRFLOW__CORE__DEFAULT_TASK_RETRIES"
internal const val DEFAULT_TASK_RETRY_DELAY_ENV = "AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY"

// TODO: drop the fallback once the coordinator passes these (core ADR-0021 decision 6).
private const val FALLBACK_TASK_RETRIES = 0
private const val FALLBACK_TASK_RETRY_DELAY_SECONDS = 300L

// Python's int() and float() literals: single underscores between digits, no hex, inf or nan.
private const val DIGITS = "[0-9](?:_?[0-9])*"
private val INT_LITERAL = Regex("[+-]?$DIGITS")
private val FLOAT_LITERAL = Regex("[+-]?(?:$DIGITS\\.(?:$DIGITS)?|\\.$DIGITS|$DIGITS)(?:[eE][+-]?$DIGITS)?")

/**
 * [raw] as Python's `conf.getint` reads it, an integer or a float with a whole value such as "3.0"
 * or "1e3", or null when it is neither or does not fit an [Int].
 */
internal fun parseWholeNumber(raw: String): Int? {
  val digits = raw.replace("_", "")
  if (INT_LITERAL.matches(raw)) return digits.toBigInteger().takeIf { it.bitLength() < Int.SIZE_BITS }?.toInt()
  if (!FLOAT_LITERAL.matches(raw)) return null
  val value = digits.toDouble()
  return if (value % 1.0 == 0.0 && value >= Int.MIN_VALUE && value <= Int.MAX_VALUE) value.toInt() else null
}

/** A `[core]` retry option in the environment that is not a whole number. */
private class InvalidRetryOption(
  message: String,
) : IllegalArgumentException(message)

/** What a Dag says about retrying one of its tasks. */
internal class RetrySettings(
  /** The task's policy, or else its Dag's; null for a task without one. */
  val policy: RetryPolicy?,
  /**
   * The task's `retries`, null when it sets none. An explicit 0 stays 0: the serializer writes it, so
   * Airflow does not replace it with `[core] default_task_retries`.
   */
  val retries: Int?,
  /** The task's `retry_delay`, null when it sets none. */
  val retryDelay: Duration?,
) {
  companion object {
    /** The settings of [def], or none for a task without a [TaskDef]. */
    fun of(def: TaskDef?): RetrySettings =
      if (def == null) {
        RetrySettings(null, null, null)
      } else {
        RetrySettings(
          effectiveRetryPolicy(def, def.owner?.retryPolicy),
          (def.configValues["retries"] as? Number)?.toInt(),
          def.configValues["retry_delay"] as? Duration,
        )
      }
  }
}

/**
 * Ends a task that failed. It asks the task's retry policy what to do and builds the message from
 * the decision, as Python's `_handle_current_task_failed` does. The throwable itself goes to the
 * task log only: only a decision's reason, or the bound a reschedule reached, becomes the retry
 * reason (core ADR-0021 decision 6).
 */
internal class FailureHandler(
  private val request: StartupDetails,
  private val settings: RetrySettings,
  private val impl: Client,
  /**
   * Holds a stop signal while the policy runs; null when the task runs without a server, as in a
   * test.
   */
  private val cancellation: Cancellation? = null,
  /** The task's `execution_timeout`, or null when it has none. */
  private val executionTimeout: ExecutionTimeout? = null,
  private val now: () -> OffsetDateTime = { OffsetDateTime.now(ZoneOffset.UTC) },
  private val env: (String) -> String? = System::getenv,
) {
  private val shouldRetry: Boolean get() = request.tiContext?.shouldRetry == true

  /**
   * The message that ends a task whose code threw [error] at [failedAt], by [System.nanoTime]:
   *
   * - A misuse of the SDK fails the same way on every try, so neither the policy nor a retry can help.
   * - An [AirflowFailException] fails the task at once, even when Airflow had asked it to stop.
   * - A task that ran past its `execution_timeout` asks the policy about a [TaskTimeoutException], as
   *   Python's policy sees `AirflowTaskTimeout`, even when Airflow asked it to stop.
   * - Any other failure asks the policy about [error], also after Airflow asked the task to stop, as
   *   Python asks it about what a task throws after its `on_kill`.
   */
  fun failTask(
    error: Throwable,
    failedAt: Long,
  ): Any =
    when (error) {
      is NonRetryableException -> TaskResult.failure(shouldRetry = false)
      is AirflowFailException -> fail(error)
      else -> fail(executionTimeout?.asTimeout(error, failedAt) ?: error)
    }

  /**
   * The message that ends a task that failed with [error]. An [AirflowFailException] fails it at
   * once, and a task without a policy takes the standard logic: a retry when it has one left.
   */
  fun fail(error: Throwable): Any =
    try {
      decide(error)
    } catch (e: Exception) {
      // Nothing a policy or a setting holds may stop the task from ending, so the standard logic applies.
      TaskRunner.logger.error(
        "Cannot apply the retry policy's decision, so the standard retry logic applies",
        mapOf("error" to e, "trace" to e.stackTraceToString()),
      )
      standardFailure(shouldRetry, null, null)
    }

  private fun decide(error: Throwable): Any {
    if (error is AirflowFailException) return failedState(null)
    val policy = settings.policy ?: return standardFailure(shouldRetry, null, null)
    val ti = with(request.ti) { TaskInstance(dagId, runId, taskId, mapIndex, tryNumber) }
    val context = RetryContext(request.ti.tryNumber, request.tiContext?.maxTries ?: 0, ti)
    // A task can leave its thread's interrupt flag set, which would make a policy that waits, or the
    // reschedule lookup, throw and count as default.
    if (Thread.interrupted()) {
      TaskRunner.logger.info("Cleared the interrupt flag that the task left on its thread, so its retry policy can run")
    }
    cancellation?.holdForPolicy()
    val decision = evaluatePolicy(policy, error, context)
    TaskRunner.logger.info(
      "Retry policy decision",
      mapOf("action" to decision.action().name.lowercase(), "reason" to (decision.reason ?: "")),
    )
    return outcome(decision)
  }

  private fun outcome(decision: RetryDecision): Any {
    // TODO: retry_reason is sent unmasked until the supervisor masks and truncates it (core ADR-0021 decision 11).
    val reason = decision.reason?.wellFormed()
    return when (decision.action()) {
      RetryAction.FAIL -> failedState(reason)
      RetryAction.RETRY -> standardFailure(shouldRetry, decision.delay, reason)
      RetryAction.RESCHEDULE -> reschedule(decision, reason)
      RetryAction.DEFAULT -> standardFailure(shouldRetry, null, null)
    }
  }

  private fun reschedule(
    decision: RetryDecision,
    reason: String?,
  ): Any {
    val limit =
      try {
        rescheduleLimit(decision)
      } catch (e: InvalidRetryOption) {
        return standardFailure(shouldRetry, null, null)
      } catch (e: Exception) {
        // Python would raise here. A failed lookup must not decide the task's fate, so the
        // standard logic applies.
        TaskRunner.logger.warning(
          "Cannot read when the task was first rescheduled, so the standard retry logic applies",
          mapOf("error" to e),
        )
        return standardFailure(shouldRetry, null, null)
      }
    val at = now()
    if (limit == null) {
      val delay =
        decision.delay ?: try {
          retryDelay()
        } catch (e: InvalidRetryOption) {
          return standardFailure(shouldRetry, null, null)
        }
      val date = at.plus(delay)
      TaskRunner.logger.info(
        "Retry policy rescheduled the task",
        mapOf<String, Any>(
          "reschedule_date" to date,
          "reschedule_count" to rescheduleCount(),
          "max_reschedules" to decision.maxReschedules,
          "reschedule_timeout" to (decision.rescheduleTimeout?.toString() ?: ""),
        ),
      )
      return RescheduleTask().also {
        it.rescheduleDate = date
        it.endDate = at
      }
    }
    TaskRunner.logger.info("Reschedule limit reached, applying the standard retry logic", mapOf("limit" to limit))
    val text = "Reschedule limit reached ($limit)" + (reason?.takeIf { it.isNotEmpty() }?.let { ": $it" } ?: "")
    return standardFailure(shouldRetry, null, text, at)
  }

  /**
   * The bound that stops a reschedule, or null when it may go ahead. Both bounds count every
   * reschedule of the try, whatever caused it, and `max_reschedules` is checked first, as in Python.
   */
  private fun rescheduleLimit(decision: RetryDecision): String? {
    val count = rescheduleCount()
    if (decision.maxReschedules > 0 && count >= decision.maxReschedules) {
      return "max_reschedules=${decision.maxReschedules}"
    }
    val timeout = decision.rescheduleTimeout ?: return null
    if (count == 0) return null
    // A server that does not send the date has the supervisor look it up, for the first try of the
    // task's current run of retries, as Python's get_first_reschedule_date does.
    val first =
      request.tiContext?.firstTaskRescheduleStartDate.toDateTime()
        ?: impl.getTaskRescheduleStartDate(request.ti.id, (request.tiContext?.maxTries ?: 0) - retries() + 1)
        ?: return null
    return if (Duration.between(first, now()) >= timeout) "reschedule_timeout=${pythonTimedelta(timeout)}" else null
  }

  private fun rescheduleCount(): Int = request.tiContext?.taskRescheduleCount ?: 0

  private fun retries(): Int = settings.retries ?: intEnv(DEFAULT_TASK_RETRIES_ENV) ?: FALLBACK_TASK_RETRIES

  private fun retryDelay(): Duration =
    settings.retryDelay
      ?: Duration.ofSeconds(intEnv(DEFAULT_TASK_RETRY_DELAY_ENV)?.toLong() ?: FALLBACK_TASK_RETRY_DELAY_SECONDS)

  /**
   * A whole-number option from the environment (`retries`, or `retry_delay` as a whole number of
   * seconds), or null when it is unset or empty. Any other value is logged and throws, so the task
   * ends by the standard logic.
   */
  private fun intEnv(name: String): Int? {
    val raw = env(name)?.trim()
    if (raw.isNullOrEmpty()) return null
    parseWholeNumber(raw)?.let { return it }
    val error = InvalidRetryOption("$name is \"$raw\", which is not a whole number")
    TaskRunner.logger.warning("Cannot read $name, so the standard retry logic applies", mapOf("error" to error))
    throw error
  }

  private fun standardFailure(
    shouldRetry: Boolean,
    delay: Duration?,
    reason: String?,
    at: OffsetDateTime = now(),
  ): Any {
    if (!shouldRetry) return failedState(reason, at)
    return TaskResult.retry(at).also {
      if (delay != null) it.retryDelaySeconds = delay.seconds + delay.nano / 1_000_000_000.0
      if (!reason.isNullOrEmpty()) it.retryReason = reason
    }
  }

  private fun failedState(
    reason: String?,
    at: OffsetDateTime = now(),
  ): TaskState =
    TaskResult.of(TaskState.State.FAILED, at).also {
      if (!reason.isNullOrEmpty()) it.retryReason = reason
    }
}

/**
 * The decision of [policy] for a task that failed with [error], as Python's `ExceptionRetryPolicy`
 * and `ChainRetryPolicy` decide. A policy that throws, or returns `null`, counts as default, so this
 * never throws for what a policy did. The reason of the decision is the one to report: a chain's
 * names the policy that decided.
 */
internal fun evaluatePolicy(
  policy: RetryPolicy,
  error: Throwable,
  context: RetryContext,
): RetryDecision {
  val decided: RetryDecision? =
    try {
      policy.evaluate(error, context)
    } catch (e: Throwable) {
      TaskRunner.logger.error(
        "Retry policy threw",
        mapOf("policy" to policyName(policy), "error" to e, "trace" to e.stackTraceToString()),
      )
      return RetryDecision.defaultWith("raised ${errorTypes(e).first()}")
    }
  if (decided == null) {
    TaskRunner.logger.error("Retry policy returned no decision", mapOf("policy" to policyName(policy)))
    return RetryDecision.defaultWith("invalid decision")
  }
  return decided
}

internal fun evaluateRules(
  policy: RulesPolicy,
  error: Throwable,
): RetryDecision {
  val rule = policy.rules.firstOrNull { it.matches(error) } ?: return RetryDecision.useDefault()
  val decision = rule.decision!!
  return if (decision.reason.isNullOrEmpty()) {
    RetryDecision.withReason(decision, "Matched rule for ${errorTypes(error).first()}")
  } else {
    decision
  }
}

internal fun evaluateChain(
  policy: ChainPolicy,
  error: Throwable,
  context: RetryContext,
): RetryDecision {
  val trail = mutableListOf<String>()
  for (member in policy.policies) {
    val name = policyName(member)
    val decision = evaluatePolicy(member, error, context)
    if (decision.action() == RetryAction.DEFAULT) {
      trail += "$name: ${decision.reason.orIfEmpty("no decision")}"
      continue
    }
    var reason = "$name: ${decision.reason.orIfEmpty(decision.action().name.lowercase())}"
    if (trail.isNotEmpty()) reason += " (after ${trail.joinToString("; ")})"
    return RetryDecision.withReason(decision, reason)
  }
  return RetryDecision.defaultWith("no policy decided (${trail.joinToString("; ")})")
}

private fun String?.orIfEmpty(fallback: String): String = if (isNullOrEmpty()) fallback else this

/** How a chain's reason names [policy], the same in every SDK. */
internal fun policyName(policy: RetryPolicy): String =
  when (policy) {
    is RulesPolicy -> "RetryRules"
    is ChainPolicy -> "RetryChain"
    else -> "RetryPolicyFunc"
  }

/**
 * The superclass chain of [error] by fully qualified name, from its own class to
 * `java.lang.Throwable`, as core ADR-0021 decision 7 says. Interfaces are left out.
 */
internal fun errorTypes(error: Throwable): List<String> =
  generateSequence<Class<*>>(error.javaClass) { it.superclass }
    .takeWhile { it != Any::class.java }
    .map { it.name }
    .toList()

/**
 * [this] with each NUL and lone surrogate replaced: the supervisor cannot decode a lone surrogate,
 * and a database such as Postgres cannot store a NUL.
 */
private fun String.wellFormed(): String {
  val out = StringBuilder(length)
  var i = 0
  while (i < length) {
    val c = this[i]
    when {
      c.isHighSurrogate() && i + 1 < length && this[i + 1].isLowSurrogate() -> {
        out.append(c).append(this[i + 1])
        i += 2
        continue
      }
      c.isSurrogate() || c == '\u0000' -> out.append('�')
      else -> out.append(c)
    }
    i++
  }
  return out.toString()
}

/** [duration] as Python's `str(timedelta)` writes it, such as `1:00:00` or `2 days, 0:30:00`. */
internal fun pythonTimedelta(duration: Duration): String {
  // Seconds and microseconds apart, so a long duration cannot overflow a count of nanoseconds.
  var seconds = duration.seconds
  // Half to even, as Python's timedelta rounds a fraction of a microsecond.
  var micros = duration.nano / 1_000L
  val rest = duration.nano % 1_000L
  if (rest > 500L || (rest == 500L && micros % 2L == 1L)) micros += 1
  if (micros == 1_000_000L) {
    seconds += 1
    micros = 0
  }
  val days = seconds / 86_400
  val inDay = seconds % 86_400
  // Locale.ROOT keeps the digits ASCII, as Python's are, whatever the JVM's locale.
  var text = "%d:%02d:%02d".format(Locale.ROOT, inDay / 3600, inDay % 3600 / 60, inDay % 60)
  if (micros > 0) text += ".%06d".format(Locale.ROOT, micros)
  return when {
    days == 1L -> "1 day, $text"
    days > 1 -> "$days days, $text"
    else -> text
  }
}
