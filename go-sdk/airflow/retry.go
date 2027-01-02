// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package airflow

import (
	"time"

	"github.com/apache/airflow/go-sdk/internal/retry"
)

type (
	// RetryPolicy decides what to do with a task that failed, from the error it failed with: retry
	// it, fail it, reschedule it, or leave it to the task's Retries. Set one on a TaskSpec, or on a
	// DagSpec for every task that sets none. It is a [RetryPolicyFunc], [RetryRules], [RetryChain]
	// or [RetryNone], and no other type implements it.
	//
	// A policy is asked about an error or a panic of the task's function, of reading its arguments,
	// of a task from [TriggerDagRun], and of the Until function of a loop's gate, about a task that
	// ran past its ExecutionTimeout, or found it had already elapsed, and about the error a task
	// returns after Airflow stops it, as in Python, and when the supervisor rejects its
	// ExecutionTimeout. It is not asked when the runtime cannot read what Airflow sent to start the
	// task, such as a malformed argument binding or execution_timeout: that takes the task's
	// Retries. Nor is it asked when the gate of a loop fails on its own, which is never retried. A policy that panics,
	// or returns a decision that the builders would reject, counts as [DecideDefault], and a
	// [RetryChain] asks its next policy.
	//
	// The reason of a [DecideRetry] or [DecideFail] becomes the task instance's retry_reason, and so
	// does a reschedule past its bound, with a reason that names the bound, such as "Reschedule
	// limit reached (max_reschedules=12)". The reason of [DecideDefault], and of a reschedule within
	// its bounds, only goes to the task log. The error itself only goes to the task log too, so a
	// task that fails without a decision has no retry_reason.
	RetryPolicy = retry.Policy

	// RetryPolicyFunc is a retry policy written as a function. A function that panics counts as
	// [DecideDefault], and so does one that returns a decision the builders would reject.
	RetryPolicyFunc = retry.Func

	// RetryContext is what a retry policy reads besides the error. It is a context.Context that the
	// task's SIGTERM does not cancel, so a call the policy makes, such as an HTTP request, is not cut
	// short when Airflow stops the task, at its ExecutionTimeout for one. It gives the TryNumber,
	// MaxTries and TaskInstance of the try that failed.
	//
	// The policy runs once the task's function has returned. A function that has not returned when
	// Airflow's SIGTERM arrives after its ExecutionTimeout is left running, and its policy runs
	// beside it, so a policy that shares state with its task has to synchronize with it. After an
	// ExecutionTimeout the context is not cancelled, but the policy has only what is left of
	// [core] killed_task_cleanup_time: a policy still running then is stopped with the task, which
	// takes the state its exit gives it.
	RetryContext = retry.Context

	// RetryDecision is what a retry policy decides. Build one with [DecideRetry], [DecideFail],
	// [DecideReschedule] or [DecideDefault].
	RetryDecision = retry.Decision

	// RetryAction is the Action of a [RetryDecision].
	RetryAction = retry.Action

	// RetryOption sets an optional field of a [RetryDecision].
	RetryOption = retry.Option

	// RetryRule is one rule of [RetryRules]. Build one with [RetryOn], [RetryOnIs] or
	// [RetryOtherwise].
	RetryRule = retry.Rule

	// FailTaskError fails the task without consulting its retry policy and without using its
	// retries, as AirflowFailException does in Python. [FailTask] returns one.
	FailTaskError = retry.FailTaskError
)

const (
	// RetryActionDefault leaves the failed task to its Retries.
	RetryActionDefault = retry.ActionDefault
	// RetryActionRetry runs the task again, if it has a retry left.
	RetryActionRetry = retry.ActionRetry
	// RetryActionFail fails the task without using its retries.
	RetryActionFail = retry.ActionFail
	// RetryActionReschedule runs the task again without using a retry, within the decision's
	// bounds.
	RetryActionReschedule = retry.ActionReschedule
)

// WithRetryDelay sets how long to wait before the next try, instead of the task's RetryDelay. It
// panics on a negative d.
func WithRetryDelay(d time.Duration) RetryOption { return retry.WithDelay(d) }

// WithRetryReason sets the reason of a decision. Airflow stores it as the task instance's
// retry_reason for a retry, a fail and a reschedule past its bound, and only logs it otherwise.
func WithRetryReason(reason string) RetryOption { return retry.WithReason(reason) }

// DecideRetry runs the task again if it has a retry left, and otherwise fails it. A retry never
// adds to the task's Retries.
func DecideRetry(opts ...RetryOption) RetryDecision { return retry.Retry(opts...) }

// DecideFail fails the task without using its retries.
func DecideFail(reason string) RetryDecision { return retry.Fail(reason) }

// DecideReschedule runs the task again without using a retry, after the delay of WithRetryDelay or
// else the task's RetryDelay. It stops at maxReschedules reschedules of the try, or timeout after
// its first reschedule, and 0 leaves a bound unset. Past a bound the task's Retries apply, and its
// retry_reason says which bound it reached. It panics when both are 0 or either is negative.
func DecideReschedule(
	maxReschedules int,
	timeout time.Duration,
	opts ...RetryOption,
) RetryDecision {
	return retry.Reschedule(maxReschedules, timeout, opts...)
}

// DecideDefault leaves the failed task to its Retries.
func DecideDefault() RetryDecision { return retry.Default() }

// RetryOn matches an error when errors.As finds a T on its chain, as Python's isinstance does:
//
//	airflow.RetryOn[*url.Error](airflow.DecideRetry(airflow.WithRetryDelay(time.Minute)))
//
// It panics on a decision the builders would reject.
func RetryOn[T error](d RetryDecision) RetryRule { return retry.On[T](d) }

// RetryOnIs matches an error when errors.Is(err, target) is true, for a sentinel error such as
// context.DeadlineExceeded. It panics on a nil target, or a decision the builders would reject.
func RetryOnIs(target error, d RetryDecision) RetryRule { return retry.OnIs(target, d) }

// RetryOtherwise matches any error. Put it last, since the first rule that matches decides. It
// panics on a decision the builders would reject.
func RetryOtherwise(d RetryDecision) RetryRule { return retry.Otherwise(d) }

// RetryRules tries the rules in order, and the first that matches decides. A rule's decision with
// no reason gets "Matched rule for <type>", where <type> is the error's type, such as
// *net/url.Error. When no rule matches, the policy decides [DecideDefault].
func RetryRules(rules ...RetryRule) RetryPolicy { return retry.Rules(rules...) }

// RetryChain asks the policies in order, and the first decision other than [DecideDefault] wins. A
// member that panics counts as DecideDefault, so the next one is still asked. The winner's reason
// names it and the members before it, as Python's ChainRetryPolicy does, such as
// "RetryRules: Matched rule for *net/url.Error (after RetryPolicyFunc: no decision)". It panics
// when it gets no policy, a nil one, or [RetryNone].
func RetryChain(policies ...RetryPolicy) RetryPolicy { return retry.Chain(policies...) }

// RetryNone opts a task out of its Dag's policy, as retry_policy=None does in Python. Only a
// TaskSpec takes it.
func RetryNone() RetryPolicy { return retry.None() }

// FailTask wraps err in a *[FailTaskError]. Return it from a task, wrapped or not, to fail the task
// without consulting its retry policy and without using its retries. FailTask(nil) fails the task
// too, with "task failed" as its error.
func FailTask(err error) error { return retry.FailTask(err) }
