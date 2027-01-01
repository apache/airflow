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

// Package retry holds the retry policies of Go Dags: the decision a policy returns, the rule, chain
// and function policies, and how the runtime evaluates one on a task's error. Package airflow
// exports all of it under names with a Retry or Decide prefix. See go-sdk/adr/0013 and
// airflow-core/adr/lang-sdk/0021.
package retry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/apache/airflow/go-sdk/sdk"
)

// Action is what a retry policy decides to do with a failed task.
type Action string

const (
	// ActionDefault applies the task's own retries.
	ActionDefault Action = "default"
	// ActionRetry runs the task again, if it has a retry left.
	ActionRetry Action = "retry"
	// ActionFail fails the task without using its retries.
	ActionFail Action = "fail"
	// ActionReschedule runs the task again without using a retry, within the decision's bounds.
	ActionReschedule Action = "reschedule"
)

// Decision is what a retry policy decides for a failed task. Build one with Retry, Fail, Reschedule
// or Default, which reject what Python's RetryDecision rejects.
type Decision struct {
	Action Action
	// Delay is how long to wait before the next try. nil means the task's retry_delay. Only a retry
	// or a reschedule takes one.
	Delay *time.Duration
	// Reason says why. Airflow stores it as the task instance's retry_reason for a retry, a fail and
	// a reschedule past its bound. For a default and a reschedule within its bounds it is only
	// logged.
	Reason string
	// MaxReschedules is how many reschedules of the try a reschedule allows. 0 means unset.
	MaxReschedules int
	// RescheduleTimeout is how long after the try's first reschedule a reschedule is allowed. 0
	// means unset.
	RescheduleTimeout time.Duration
}

// Option sets an optional field of a Decision.
type Option func(*Decision)

// WithDelay sets the Delay of a decision. It panics on a negative d, which core ADR-0021 rejects in
// every SDK's builders.
func WithDelay(d time.Duration) Option {
	if d < 0 {
		panic(fmt.Sprintf("airflow.WithRetryDelay: the delay is %v; use 0 or more", d))
	}
	return func(decision *Decision) { decision.Delay = &d }
}

// WithReason sets the Reason of a decision.
func WithReason(reason string) Option {
	return func(decision *Decision) { decision.Reason = reason }
}

// Retry runs the task again, if it has a retry left, after the delay of WithDelay or else the
// task's retry_delay.
func Retry(opts ...Option) Decision {
	return build("airflow.DecideRetry", Decision{Action: ActionRetry}, opts)
}

// Fail fails the task without using its retries.
func Fail(reason string) Decision {
	return Decision{Action: ActionFail, Reason: reason}
}

// Reschedule runs the task again without using a retry, until maxReschedules reschedules of the
// try or timeout after its first reschedule. 0 leaves a bound unset. It panics when both are 0 or
// either is negative, since a reschedule needs a bound and Python rejects 0 for both.
func Reschedule(maxReschedules int, timeout time.Duration, opts ...Option) Decision {
	return build("airflow.DecideReschedule", Decision{
		Action: ActionReschedule, MaxReschedules: maxReschedules, RescheduleTimeout: timeout,
	}, opts)
}

// Default applies the task's own retries.
func Default() Decision { return Decision{Action: ActionDefault} }

func build(name string, decision Decision, opts []Option) Decision {
	for i, opt := range opts {
		if opt == nil {
			panic(fmt.Sprintf("%s: opts[%d] is nil", name, i))
		}
		opt(&decision)
	}
	if problem := decision.problem(); problem != "" {
		panic(fmt.Sprintf("%s: %s", name, problem))
	}
	return decision
}

// problem says what makes d an invalid decision, or returns "" for a valid one. The runtime checks
// what a policy returns with it, since a Decision literal skips the builders.
func (d Decision) problem() string {
	switch d.Action {
	case ActionDefault, ActionRetry, ActionFail, ActionReschedule:
	default:
		return fmt.Sprintf(
			"the Action is %q; use airflow.RetryActionRetry, RetryActionFail, "+
				"RetryActionReschedule or RetryActionDefault", d.Action,
		)
	}
	if d.Delay != nil {
		if d.Action != ActionRetry && d.Action != ActionReschedule {
			return fmt.Sprintf("a %s takes no Delay; only a retry or a reschedule does", d.Action)
		}
		if *d.Delay < 0 {
			return fmt.Sprintf("the Delay is %v; use 0 or more", *d.Delay)
		}
	}
	if d.Action != ActionReschedule {
		if d.MaxReschedules != 0 || d.RescheduleTimeout != 0 {
			return fmt.Sprintf(
				"a %s takes no MaxReschedules or RescheduleTimeout; only a reschedule does",
				d.Action,
			)
		}
		return ""
	}
	if d.MaxReschedules < 0 {
		return fmt.Sprintf(
			"MaxReschedules is %d; use 1 or more, or 0 for no bound",
			d.MaxReschedules,
		)
	}
	if d.RescheduleTimeout < 0 {
		return fmt.Sprintf(
			"RescheduleTimeout is %v; use a positive duration, or 0 for no bound",
			d.RescheduleTimeout,
		)
	}
	if d.MaxReschedules == 0 && d.RescheduleTimeout == 0 {
		return "a reschedule needs MaxReschedules, RescheduleTimeout or both, " +
			"so that it cannot go on forever"
	}
	return ""
}

// Context is what a policy reads besides the error. It is a context.Context that the task's SIGTERM
// does not cancel, so a call the policy makes, such as an HTTP request, is not cut short when Airflow
// stops the task.
type Context struct {
	context.Context

	tryNumber int
	maxTries  int
	ti        sdk.TaskInstance
}

// NewContext returns the Context of one policy call.
func NewContext(ctx context.Context, ti sdk.TaskInstance, maxTries int) Context {
	return Context{Context: ctx, tryNumber: ti.TryNumber, maxTries: maxTries, ti: ti}
}

// TryNumber is the try that failed, 1 for the first.
func (c Context) TryNumber() int { return c.tryNumber }

// MaxTries is the task instance's max_tries: the retries it allows.
func (c Context) MaxTries() int { return c.maxTries }

// TaskInstance is the task instance that failed.
func (c Context) TaskInstance() sdk.TaskInstance { return c.ti }

// Policy is a retry policy: a Func, Rules, a Chain or None. The interface is sealed, so these are
// the only kinds.
type Policy interface{ policy() }

// Settings is what a Dag says about retrying one of its tasks.
type Settings struct {
	// Policy is the task's retry policy, or else its Dag's. It is nil for a task without one.
	Policy Policy
	// Retries is the task's Retries, nil when the TaskSpec sets none.
	Retries *int
	// RetryDelay is the task's RetryDelay, nil when the TaskSpec sets none.
	RetryDelay *time.Duration
}

// Func is a policy written as a function. It gets the error the task failed with.
type Func func(ctx Context, err error) Decision

func (Func) policy() {}

// Unusable says why a non-nil p cannot be evaluated, or returns "" for one that can. A nil Func is
// not a nil Policy, and a type that only embeds a Policy satisfies the interface without being one
// of the kinds Evaluate knows.
func Unusable(p Policy) string {
	switch p := p.(type) {
	case Func:
		if p == nil {
			return "is a nil airflow.RetryPolicyFunc"
		}
		return ""
	case *rules, *chain, none:
		return ""
	}
	return fmt.Sprintf(
		"has type %T; build a policy with airflow.RetryPolicyFunc, RetryRules or RetryChain", p,
	)
}

// Rule is one rule of a Rules policy: what error it matches and the decision for it.
type Rule struct {
	match    func(error) bool
	decision Decision
}

// On matches an error when errors.As finds a T on its chain.
func On[T error](d Decision) Rule {
	return newRule("airflow.RetryOn", func(err error) bool {
		var target T
		return errors.As(err, &target)
	}, d)
}

// OnIs matches an error when errors.Is(err, target) is true, for a sentinel error.
func OnIs(target error, d Decision) Rule {
	if target == nil {
		panic("airflow.RetryOnIs: the target error is nil; pass the sentinel error to match")
	}
	return newRule("airflow.RetryOnIs", func(err error) bool { return errors.Is(err, target) }, d)
}

// Otherwise matches any error, so it goes last.
func Otherwise(d Decision) Rule {
	return newRule("airflow.RetryOtherwise", func(error) bool { return true }, d)
}

func newRule(name string, match func(error) bool, d Decision) Rule {
	if problem := d.problem(); problem != "" {
		panic(fmt.Sprintf("%s: %s", name, problem))
	}
	return Rule{match: match, decision: d}
}

type rules struct{ rules []Rule }

func (*rules) policy() {}

// Rules tries the rules in order. The first that matches decides, and no match gives Default.
func Rules(rs ...Rule) Policy {
	for i, r := range rs {
		if r.match == nil {
			panic(fmt.Sprintf(
				"airflow.RetryRules: rules[%d] is the zero RetryRule; "+
					"build one with airflow.RetryOn, RetryOnIs or RetryOtherwise", i,
			))
		}
	}
	return &rules{rules: append([]Rule(nil), rs...)}
}

type chain struct{ policies []Policy }

func (*chain) policy() {}

// Chain asks the policies in order, and the first decision other than default wins. It panics
// when it gets no policy, a nil one or None.
func Chain(policies ...Policy) Policy {
	if len(policies) == 0 {
		panic("airflow.RetryChain: no policies; pass at least one")
	}
	for i, p := range policies {
		if p == nil {
			panic(fmt.Sprintf("airflow.RetryChain: policies[%d] is nil", i))
		}
		if problem := Unusable(p); problem != "" {
			panic(fmt.Sprintf("airflow.RetryChain: policies[%d] %s", i, problem))
		}
		if IsNone(p) {
			panic(fmt.Sprintf(
				"airflow.RetryChain: policies[%d] is airflow.RetryNone(), "+
					"which only opts a task out of its Dag's policy; leave it out of the chain", i,
			))
		}
	}
	return &chain{policies: append([]Policy(nil), policies...)}
}

type none struct{}

func (none) policy() {}

// None opts a task out of its Dag's policy, as retry_policy=None does in Python.
func None() Policy { return none{} }

// IsNone reports whether p is None.
func IsNone(p Policy) bool {
	_, ok := p.(none)
	return ok
}

// FailTaskError fails the task without consulting its retry policy and without using its retries,
// as AirflowFailException does in Python.
type FailTaskError struct{ Err error }

func (e *FailTaskError) Error() string {
	if e.Err == nil {
		return "task failed"
	}
	return e.Err.Error()
}

func (e *FailTaskError) Unwrap() error { return e.Err }

// FailTask wraps err in a *FailTaskError.
func FailTask(err error) error { return &FailTaskError{Err: err} }

// IsFailTask reports whether err wraps a *FailTaskError. It walks err as errors.As does, one error
// at a time, so an error whose Unwrap panics, as a typed-nil *url.Error's does, ends only its own
// branch: a FailTask beside it in errors.Join is still found.
func IsFailTask(err error) bool {
	if err == nil {
		return false
	}
	if isFailTaskItself(err) {
		return true
	}
	for _, next := range unwrapSafely(err) {
		if IsFailTask(next) {
			return true
		}
	}
	return false
}

// isFailTaskItself reports whether err, without unwrapping it, is a *FailTaskError or says it is
// one through an As method. A method that panics says no.
func isFailTaskItself(err error) (found bool) {
	defer func() {
		if recover() != nil {
			found = false
		}
	}()
	if _, ok := err.(*FailTaskError); ok {
		return true
	}
	if as, ok := err.(interface{ As(any) bool }); ok {
		var failErr *FailTaskError
		return as.As(&failErr)
	}
	return false
}

// unwrapSafely returns the errors err wraps, or none when its Unwrap panics.
func unwrapSafely(err error) (wrapped []error) {
	defer func() {
		if recover() != nil {
			wrapped = nil
		}
	}()
	switch err := err.(type) {
	case interface{ Unwrap() []error }:
		return err.Unwrap()
	case interface{ Unwrap() error }:
		if next := err.Unwrap(); next != nil {
			return []error{next}
		}
	}
	return nil
}
