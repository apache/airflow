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

import org.apache.airflow.sdk.execution.evaluateChain
import org.apache.airflow.sdk.execution.evaluateRules
import java.time.Duration

/** What a [RetryPolicy] decides to do with a failed task. */
enum class RetryAction {
  /** Leave the task to its `retries`. */
  DEFAULT,

  /** Run the task again, if it has a retry left. */
  RETRY,

  /** Fail the task without using its retries. */
  FAIL,

  /** Run the task again without using a retry, within the decision's bounds. */
  RESCHEDULE,
}

/**
 * What a [RetryPolicy] decides for a failed task. Start one with [retry], [fail], [reschedule] or
 * [useDefault]. The builders reject what Python's `RetryDecision` rejects, and also a negative
 * delay and a delay or reschedule timeout longer than about 292 years, the longest the Go SDK can
 * hold too, so that every date it leads to is one Airflow can store. A decision is immutable, so
 * [delay] and [reason] return a copy.
 *
 * The reason of a [retry] or [fail] decision, and of a reschedule past its bound, is stored as the
 * task instance's retry reason. A reschedule past its bound names the bound, such as
 * `Reschedule limit reached (max_reschedules=12)` or `Reschedule limit reached
 * (reschedule_timeout=1:00:00)`, and adds the decision's reason after a colon. The reason of any other
 * decision is only logged, and so is the exception itself.
 */
class RetryDecision private constructor(
  private val action: RetryAction,
  internal val delay: Duration? = null,
  internal val reason: String? = null,
  internal val maxReschedules: Int = 0,
  internal val rescheduleTimeout: Duration? = null,
) {
  /** What this decision does. */
  fun action(): RetryAction = action

  /**
   * A copy that waits [delay] before the next try, instead of the task's `retry_delay`.
   *
   * @throws IllegalArgumentException if [delay] is negative or longer than about 292 years
   *    (`Long.MAX_VALUE` nanoseconds), or this is a fail or default decision, which waits for nothing.
   */
  fun delay(delay: Duration): RetryDecision {
    require(action == RetryAction.RETRY || action == RetryAction.RESCHEDULE) {
      "A ${action.spelling} decision takes no delay; only retry() and reschedule() do"
    }
    require(!delay.isNegative) { "The delay of a retry decision is $delay; use zero or more" }
    require(delay <= MAX_DURATION) { "The delay of a retry decision is $delay; use at most $MAX_DURATION" }
    return RetryDecision(action, delay, reason, maxReschedules, rescheduleTimeout)
  }

  /**
   * A copy that says why, or gives no reason for a `null` [reason]. Airflow stores it as the task
   * instance's retry reason for a retry, a fail, and a reschedule past its bound. A reschedule within
   * its bounds only logs it.
   *
   * @throws IllegalArgumentException on a default decision, which reports no reason.
   */
  fun reason(reason: String?): RetryDecision {
    require(action != RetryAction.DEFAULT) { "A useDefault() decision takes no reason" }
    return RetryDecision(action, delay, reason, maxReschedules, rescheduleTimeout)
  }

  override fun equals(other: Any?): Boolean =
    other is RetryDecision &&
      action == other.action &&
      delay == other.delay &&
      reason == other.reason &&
      maxReschedules == other.maxReschedules &&
      rescheduleTimeout == other.rescheduleTimeout

  override fun hashCode(): Int = listOf(action, delay, reason, maxReschedules, rescheduleTimeout).hashCode()

  override fun toString(): String =
    "RetryDecision(action=$action, delay=$delay, reason=$reason, maxReschedules=$maxReschedules, " +
      "rescheduleTimeout=$rescheduleTimeout)"

  companion object {
    /** Runs the task again if it has a retry left. A retry never adds to the task's `retries`. */
    @JvmStatic
    fun retry(): RetryDecision = RetryDecision(RetryAction.RETRY)

    /** Fails the task without using its retries, saying why, or giving no reason for a `null` [reason]. */
    @JvmStatic
    fun fail(reason: String?): RetryDecision = RetryDecision(RetryAction.FAIL, reason = reason)

    /** Fails the task without using its retries. */
    @JvmStatic
    fun fail(): RetryDecision = RetryDecision(RetryAction.FAIL)

    /**
     * Runs the task again without using a retry, until the try was rescheduled [maxReschedules] times
     * or [timeout] has passed since its first reschedule. A [maxReschedules] of `0` and a `null`
     * [timeout] leave a bound unset. Past a bound the task's retries apply.
     *
     * @throws IllegalArgumentException if both bounds are unset, [maxReschedules] is negative, or
     *    [timeout] is zero or negative, as Python rejects them, or if [timeout] is longer than about
     *    292 years (`Long.MAX_VALUE` nanoseconds).
     */
    @JvmStatic
    fun reschedule(
      maxReschedules: Int,
      timeout: Duration?,
    ): RetryDecision {
      require(maxReschedules >= 0) { "maxReschedules is $maxReschedules; use 1 or more, or 0 for no bound" }
      require(timeout == null || !(timeout.isNegative || timeout.isZero)) {
        "The reschedule timeout is $timeout; use a positive duration, or null for no bound"
      }
      require(timeout == null || timeout <= MAX_DURATION) {
        "The reschedule timeout is $timeout; use at most $MAX_DURATION"
      }
      require(maxReschedules > 0 || timeout != null) {
        "A reschedule needs maxReschedules, a timeout or both, so that it cannot go on forever"
      }
      return RetryDecision(RetryAction.RESCHEDULE, maxReschedules = maxReschedules, rescheduleTimeout = timeout)
    }

    /** Leaves the task to its `retries`. `default` is a Java keyword, hence the name. */
    @JvmStatic
    fun useDefault(): RetryDecision = DEFAULT_DECISION

    private val DEFAULT_DECISION = RetryDecision(RetryAction.DEFAULT)

    /**
     * The longest delay or reschedule timeout a decision takes: `Long.MAX_VALUE` nanoseconds, about
     * 292 years, which is what Go's `time.Duration` holds. Every date it leads to fits the year 9999
     * that the supervisor and core can store, and its seconds fit core's retry deadline arithmetic.
     */
    internal val MAX_DURATION: Duration = Duration.ofNanos(Long.MAX_VALUE)

    /** A default decision that says why, which only the runtime makes, for a chain's trail. */
    internal fun defaultWith(reason: String): RetryDecision = RetryDecision(RetryAction.DEFAULT, reason = reason)

    /** [decision] with [reason] in place of its own, which only the runtime makes, for a chain's trail. */
    internal fun withReason(
      decision: RetryDecision,
      reason: String,
    ): RetryDecision = RetryDecision(decision.action, decision.delay, reason, decision.maxReschedules, decision.rescheduleTimeout)
  }
}

private val RetryAction.spelling: String
  get() = if (this == RetryAction.DEFAULT) "useDefault()" else "${name.lowercase()}()"

/**
 * Decides what to do with a task that failed, from the [Throwable] it failed with: retry it, fail
 * it, reschedule it, or leave it to its `retries`. A lambda or a method reference is a policy, and
 * [RetryPolicies] builds rule and chain policies. Set one with [DagDef.retryPolicy] for every task
 * of a Dag, or with `retryPolicy` on a task's handle.
 *
 * A policy that throws counts as [RetryDecision.useDefault], and so does one that returns `null`.
 *
 * A policy is asked when a task's method or `execute` throws, when reading the task's arguments
 * throws, when a task that triggers a Dag run fails, when the `@Airflow.Until` method or [UntilTask]
 * of a loop's gate throws, and for a task that ran past its `execution_timeout`, which gets a
 * [TaskTimeoutException]. These failures do not ask it:
 *
 * - A task class whose constructor fails, or that has no public no-argument constructor, fails
 *   without a retry.
 * - A task class whose static initializer fails retries as its `retries` allow.
 * - A task that uses the SDK in a way it does not allow, such as calling [Context.isCancelled]
 *   outside a [StoppableTask], fails without a retry.
 * - A task that is not a [StoppableTask] and runs past its `execution_timeout` is ended by the
 *   supervisor's `SIGTERM` while it still runs, so its policy is never asked and its `retries` apply.
 *
 * A [StoppableTask] that fails after Airflow asked it to stop, such as when a user marked it failed,
 * asks its policy about what it threw, as Python asks about what a task throws after its `on_kill`.
 * A task that fails after its `execution_timeout` has passed asks it about a [TaskTimeoutException],
 * whether or not Airflow asked it to stop. An [AirflowFailException] still fails the task at once,
 * after a stop request or a timeout, and a misuse of the SDK still fails it without a retry.
 *
 * The policy runs after the task's code has returned, and its [RetryContext] gives the try that
 * failed. While it runs, the SDK holds a first stop signal for any task, so that the decision still
 * reaches Airflow, and a second one stops the JVM. A policy still running when Airflow stops the task
 * has until the supervisor's `SIGKILL`, `[core] killed_task_cleanup_time` seconds after its `SIGTERM`,
 * to decide.
 */
fun interface RetryPolicy {
  /**
   * Decides what to do with a task that failed with [error].
   *
   * @param error What the task threw.
   * @param context The try that failed.
   */
  @Throws(Exception::class)
  fun evaluate(
    error: Throwable,
    context: RetryContext,
  ): RetryDecision?
}

/**
 * What a [RetryPolicy] reads besides the error.
 *
 * @property tryNumber The try that failed, 1 for the first.
 * @property maxTries The task instance's `max_tries`: the retries it allows.
 * @property ti The task instance that failed.
 */
class RetryContext internal constructor(
  @JvmField val tryNumber: Int,
  @JvmField val maxTries: Int,
  @JvmField val ti: TaskInstance,
)

/**
 * One rule of [RetryPolicies.rules]: the throwables it matches and the decision for them. Start one
 * with [on] or [otherwise], and complete it with [then].
 */
class RetryRule private constructor(
  internal val types: List<Class<out Throwable>>?,
  internal val exact: Boolean,
  internal val decision: RetryDecision?,
) {
  /** A copy that matches only the exact classes of [on], not their subclasses. */
  fun exactType(): RetryRule {
    check(types != null) { "RetryRule.otherwise() matches every Throwable, so it has no exact type" }
    return RetryRule(types, true, decision)
  }

  /** A copy that decides [decision] for a throwable this rule matches. */
  fun then(decision: RetryDecision): RetryRule = RetryRule(types, exact, decision)

  internal fun matches(error: Throwable): Boolean =
    types == null || types.any { if (exact) error.javaClass == it else it.isInstance(error) }

  companion object {
    /**
     * Matches a throwable of one of [types], or of a subclass of one, as `instanceof` does. A rule
     * looks at the thrown throwable itself, not at its cause.
     *
     * @throws IllegalArgumentException if [types] is empty or holds `null`.
     */
    @JvmStatic
    @SafeVarargs
    fun on(vararg types: Class<out Throwable>?): RetryRule {
      require(types.isNotEmpty()) { "RetryRule.on() needs at least one Throwable class" }
      types.forEachIndexed { i, type -> require(type != null) { "RetryRule.on(): types[$i] is null" } }
      return RetryRule(types.filterNotNull(), false, null)
    }

    /** Matches any throwable. Put it last, since the first rule that matches decides. */
    @JvmStatic
    fun otherwise(): RetryRule = RetryRule(null, false, null)
  }
}

/** Builders of the rule, chain and none policies. */
object RetryPolicies {
  /**
   * Tries [rules] in order, and the first that matches decides. A rule's decision without a reason
   * gets `Matched rule for <type>`, where `<type>` is the throwable's class named as `Class.getName`
   * names it, such as `Matched rule for java.net.ConnectException`, and `Outer$Inner` for a nested
   * class. When no rule matches, the policy decides [RetryDecision.useDefault].
   *
   * @throws IllegalArgumentException if a rule is `null` or has no decision from [RetryRule.then].
   */
  @JvmStatic
  fun rules(vararg rules: RetryRule?): RetryPolicy {
    rules.forEachIndexed { i, rule ->
      require(rule != null) { "rules[$i] is null" }
      require(rule.decision != null) {
        "rules[$i] has no decision; complete it with then(RetryDecision)"
      }
    }
    return RulesPolicy(rules.filterNotNull())
  }

  /**
   * Asks [policies] in order, and the first decision other than [RetryDecision.useDefault] wins. A
   * policy that throws counts as useDefault, so the next one is still asked. The winner's reason
   * names it and the policies before it, as Python's `ChainRetryPolicy` does, such as
   * `RetryRules: bad credentials (after RetryPolicyFunc: no decision)`.
   *
   * @throws IllegalArgumentException if [policies] is empty, or holds `null` or [none].
   */
  @JvmStatic
  fun chain(vararg policies: RetryPolicy?): RetryPolicy {
    require(policies.isNotEmpty()) { "RetryPolicies.chain() needs at least one policy" }
    policies.forEachIndexed { i, policy ->
      require(policy != null) { "policies[$i] is null" }
      require(policy !== NonePolicy) {
        "policies[$i] is RetryPolicies.none(), which only opts a task out of its Dag's policy; leave it out of the chain"
      }
    }
    return ChainPolicy(policies.filterNotNull())
  }

  /**
   * Opts a task out of its Dag's policy, as `retry_policy=None` does in Python. Only a task's
   * handle takes it.
   */
  @JvmStatic
  fun none(): RetryPolicy = NonePolicy
}

internal class RulesPolicy(
  val rules: List<RetryRule>,
) : RetryPolicy {
  override fun evaluate(
    error: Throwable,
    context: RetryContext,
  ): RetryDecision = evaluateRules(this, error)
}

internal class ChainPolicy(
  val policies: List<RetryPolicy>,
) : RetryPolicy {
  override fun evaluate(
    error: Throwable,
    context: RetryContext,
  ): RetryDecision = evaluateChain(this, error, context)
}

internal object NonePolicy : RetryPolicy {
  override fun evaluate(
    error: Throwable,
    context: RetryContext,
  ): RetryDecision = RetryDecision.useDefault()
}

/**
 * Fails the task without consulting its [RetryPolicy] and without using its retries, as
 * `AirflowFailException` does in Python. A subclass does the same. As in Python, the task has to
 * throw it itself: one that is only the cause of what the task throws does not count.
 */
open class AirflowFailException : RuntimeException {
  constructor() : super()
  constructor(message: String) : super(message)
  constructor(cause: Throwable) : super(cause)
  constructor(message: String, cause: Throwable) : super(message, cause)
}

/**
 * What a task's [RetryPolicy] gets for a task that ran past its `execution_timeout`, as Python's
 * policy gets `AirflowTaskTimeout`. It also gets it for a timeout that had already elapsed when the
 * task was due to start. [cause] is what the task threw after the timeout, if it did. A rule looks at
 * this exception, not at its cause, so `RetryRule.on(TaskTimeoutException.class)` matches a timeout.
 */
open class TaskTimeoutException(
  message: String,
  cause: Throwable? = null,
) : RuntimeException(message, cause)

/**
 * The policy [def] ends up with: its own, or else [dagPolicy], its Dag's. `null` for a task without
 * one, none included.
 */
internal fun effectiveRetryPolicy(
  def: TaskDef,
  dagPolicy: RetryPolicy?,
): RetryPolicy? = (def.retryPolicy ?: dagPolicy)?.takeUnless { it === NonePolicy }
