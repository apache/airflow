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

package retry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func testContext() Context {
	return NewContext(context.Background(), sdk.TaskInstance{TaskID: "t", TryNumber: 2}, 3)
}

func decide(t *testing.T, p Policy, err error) Decision {
	t.Helper()
	return Evaluate(p, testContext(), err, discard())
}

func durationPtr(d time.Duration) *time.Duration { return &d }

func TestBuildersMakeTheDecisionsPythonMakes(t *testing.T) {
	assert.Equal(t, Decision{Action: ActionRetry}, Retry())
	assert.Equal(t,
		Decision{Action: ActionRetry, Delay: durationPtr(0), Reason: "now"},
		Retry(WithDelay(0), WithReason("now")),
		"a zero delay is an immediate retry, not an unset one",
	)
	assert.Equal(t, Decision{Action: ActionFail, Reason: "bad"}, Fail("bad"))
	assert.Equal(t,
		Decision{
			Action: ActionReschedule, MaxReschedules: 3, Delay: durationPtr(time.Minute),
		},
		Reschedule(3, 0, WithDelay(time.Minute)),
	)
	assert.Equal(t,
		Decision{Action: ActionReschedule, RescheduleTimeout: time.Hour},
		Reschedule(0, time.Hour),
	)
	assert.Equal(t, Decision{Action: ActionDefault}, Default())
}

func TestBuildersPanicOnWhatPythonRejects(t *testing.T) {
	tests := map[string]struct {
		build func()
		want  string
	}{
		"a negative delay": {
			func() { WithDelay(-time.Second) },
			"airflow.WithRetryDelay: the delay is -1s; use 0 or more",
		},
		"a reschedule without a bound": {
			func() { Reschedule(0, 0) },
			"airflow.DecideReschedule: a reschedule needs MaxReschedules, RescheduleTimeout or " +
				"both, so that it cannot go on forever",
		},
		"a negative max_reschedules": {
			func() { Reschedule(-1, time.Hour) },
			"airflow.DecideReschedule: MaxReschedules is -1; use 1 or more, or 0 for no bound",
		},
		"a negative reschedule timeout": {
			func() { Reschedule(1, -time.Hour) },
			"airflow.DecideReschedule: RescheduleTimeout is -1h0m0s; use a positive duration, " +
				"or 0 for no bound",
		},
		"a nil option": {
			func() { Retry(nil) },
			"airflow.DecideRetry: opts[0] is nil",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { assert.PanicsWithValue(t, tt.want, tt.build) })
	}
}

func TestProblemRejectsADecisionThatSkipsTheBuilders(t *testing.T) {
	tests := map[string]struct {
		decision Decision
		want     string
	}{
		"no action": {
			Decision{},
			`the Action is ""; use airflow.RetryActionRetry, RetryActionFail, ` +
				"RetryActionReschedule or RetryActionDefault",
		},
		"a delay on a fail": {
			Decision{Action: ActionFail, Delay: durationPtr(time.Second)},
			"a fail takes no Delay; only a retry or a reschedule does",
		},
		"a delay on a default": {
			Decision{Action: ActionDefault, Delay: durationPtr(time.Second)},
			"a default takes no Delay; only a retry or a reschedule does",
		},
		"a negative delay": {
			Decision{Action: ActionRetry, Delay: durationPtr(-time.Second)},
			"the Delay is -1s; use 0 or more",
		},
		"a bound on a retry": {
			Decision{Action: ActionRetry, MaxReschedules: 2},
			"a retry takes no MaxReschedules or RescheduleTimeout; only a reschedule does",
		},
		"a reschedule without a bound": {
			Decision{Action: ActionReschedule},
			"a reschedule needs MaxReschedules, RescheduleTimeout or both, " +
				"so that it cannot go on forever",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tt.want, tt.decision.problem()) })
	}
	assert.Empty(t, Decision{Action: ActionDefault, Reason: "a default may say why"}.problem())
}

type rateLimitError struct{ after time.Duration }

func (e *rateLimitError) Error() string { return "rate limited" }

var errQuota = errors.New("quota exhausted")

func TestRulesTryEachRuleInOrderAndTheFirstMatchDecides(t *testing.T) {
	policy := Rules(
		On[*rateLimitError](Retry(WithDelay(time.Minute))),
		OnIs(errQuota, Fail("no quota left")),
		On[*url.Error](Retry()),
		Otherwise(Fail("")),
	)

	wrapped := fmt.Errorf("fetching: %w", &rateLimitError{})
	assert.Equal(t,
		Decision{
			Action: ActionRetry, Delay: durationPtr(time.Minute),
			Reason: "Matched rule for *fmt.wrapError",
		},
		decide(t, policy, wrapped),
		"errors.As finds the type on the chain, and the reason names the error's own type",
	)
	assert.Equal(t,
		Decision{Action: ActionFail, Reason: "no quota left"},
		decide(t, policy, fmt.Errorf("charging: %w", errQuota)),
		"a rule's own reason is kept",
	)
	assert.Equal(t,
		Decision{Action: ActionFail, Reason: "Matched rule for *errors.errorString"},
		decide(t, policy, errors.New("other")),
		"Otherwise matches what no rule before it did",
	)
	assert.Equal(t,
		Decision{
			Action: ActionRetry, Delay: durationPtr(time.Minute),
			Reason: "Matched rule for *errors.joinError",
		},
		decide(t, policy, errors.Join(&url.Error{Op: "Get", Err: io.EOF}, &rateLimitError{})),
		"the earlier rule wins over the earlier branch of a joined error",
	)
	assert.Equal(t, Default(), decide(t, Rules(On[*url.Error](Retry())), errors.New("x")),
		"no match decides default")
}

func TestRuleBuildersPanicOnAnInvalidDecisionOrTarget(t *testing.T) {
	assert.PanicsWithValue(t,
		"airflow.RetryOnIs: the target error is nil; pass the sentinel error to match",
		func() { OnIs(nil, Retry()) })
	assert.PanicsWithValue(t,
		"airflow.RetryOn: a reschedule needs MaxReschedules, RescheduleTimeout or both, "+
			"so that it cannot go on forever",
		func() { On[*url.Error](Decision{Action: ActionReschedule}) })
	assert.PanicsWithValue(t,
		"airflow.RetryOtherwise: a fail takes no Delay; only a retry or a reschedule does",
		func() { Otherwise(Decision{Action: ActionFail, Delay: durationPtr(0)}) })
	assert.PanicsWithValue(t,
		"airflow.RetryRules: rules[1] is the zero RetryRule; "+
			"build one with airflow.RetryOn, RetryOnIs or RetryOtherwise",
		func() { Rules(Otherwise(Retry()), Rule{}) })
}

func TestChainNamesThePolicyThatDecidedAndTheOnesBefore(t *testing.T) {
	undecided := Func(func(Context, error) Decision { return Default() })
	explained := Func(func(Context, error) Decision {
		return Decision{Action: ActionDefault, Reason: "not mine"}
	})
	policy := Chain(undecided, explained, Rules(Otherwise(Retry())), Func(
		func(Context, error) Decision { panic("never asked") },
	))

	assert.Equal(t,
		Decision{
			Action: ActionRetry,
			Reason: "RetryRules: Matched rule for *errors.errorString " +
				"(after RetryPolicyFunc: no decision; RetryPolicyFunc: not mine)",
		},
		decide(t, policy, errors.New("boom")),
	)
	assert.Equal(t,
		Decision{Action: ActionFail, Reason: "RetryPolicyFunc: fail"},
		decide(t, Chain(Func(func(Context, error) Decision { return Fail("") })),
			errors.New("x")),
		"a decision with no reason is named by its action",
	)
	assert.Equal(t,
		Decision{
			Action: ActionDefault,
			Reason: "no policy decided (RetryPolicyFunc: no decision; RetryRules: no decision)",
		},
		decide(t, Chain(undecided, Rules()), errors.New("x")),
	)
}

func TestAPolicyThatPanicsOrReturnsAnInvalidDecisionCountsAsDefault(t *testing.T) {
	panicsWithError := Func(func(Context, error) Decision { panic(fs.ErrNotExist) })
	panicsWithText := Func(func(Context, error) Decision { panic("boom") })
	invalid := Func(func(Context, error) Decision { return Decision{Action: "later"} })

	assert.Equal(t, Decision{Action: ActionDefault, Reason: "raised *errors.errorString"},
		decide(t, panicsWithError, errors.New("x")))
	assert.Equal(t, Decision{Action: ActionDefault, Reason: "invalid decision"},
		decide(t, invalid, errors.New("x")))
	assert.Equal(t,
		Decision{
			Action: ActionFail,
			Reason: "RetryRules: Matched rule for *errors.errorString (after RetryPolicyFunc: " +
				"raised string; RetryPolicyFunc: invalid decision)",
		},
		decide(t, Chain(panicsWithText, invalid, Rules(Otherwise(Fail("")))), errors.New("x")),
		"the chain still asks the members after one that panicked",
	)
}

func TestAPolicyGetsTheContextOfTheFailedTry(t *testing.T) {
	var got Context
	Evaluate(Func(func(ctx Context, _ error) Decision {
		got = ctx
		return Default()
	}), testContext(), errors.New("x"), discard())

	assert.Equal(t, 2, got.TryNumber())
	assert.Equal(t, 3, got.MaxTries())
	assert.Equal(t, "t", got.TaskInstance().TaskID)
}

func TestChainPanicsOnNoPolicyANilOneOrNone(t *testing.T) {
	assert.PanicsWithValue(t, "airflow.RetryChain: no policies; pass at least one",
		func() { Chain() })
	assert.PanicsWithValue(t, "airflow.RetryChain: policies[0] is nil", func() { Chain(nil) })
	assert.PanicsWithValue(t, "airflow.RetryChain: policies[1] is a nil airflow.RetryPolicyFunc",
		func() { Chain(Rules(), Func(nil)) })
	assert.PanicsWithValue(t,
		"airflow.RetryChain: policies[0] has type retry.loggingPolicy; build a policy with "+
			"airflow.RetryPolicyFunc, RetryRules or RetryChain",
		func() { Chain(loggingPolicy{Rules()}) })
	assert.PanicsWithValue(t,
		"airflow.RetryChain: policies[0] is airflow.RetryNone(), which only opts a task out of "+
			"its Dag's policy; leave it out of the chain",
		func() { Chain(None()) })
}

type wrapper struct{ err error }

func (w wrapper) Error() string { return "wrapper: " + w.err.Error() }
func (w wrapper) Unwrap() error { return w.err }

func TestErrorTypesWalksTheChainAsErrorsAsDoes(t *testing.T) {
	err := wrapper{errors.Join(
		&url.Error{Op: "Get", Err: &rateLimitError{}},
		fmt.Errorf("second: %w", context.DeadlineExceeded),
	)}

	assert.Equal(t, []string{
		"github.com/apache/airflow/go-sdk/internal/retry.wrapper",
		"*errors.joinError",
		"*net/url.Error",
		"*github.com/apache/airflow/go-sdk/internal/retry.rateLimitError",
		"*fmt.wrapError",
		"context.deadlineExceededError",
	}, ErrorTypes(err))
}

type selfWrapping struct{}

func (selfWrapping) Error() string   { return "again" }
func (e selfWrapping) Unwrap() error { return e }

func TestErrorTypesStopsOnAnUnwrapThatNeverEnds(t *testing.T) {
	require.Len(t, ErrorTypes(selfWrapping{}), maxErrorTypes)
}

// loggingPolicy embeds a Policy, so it satisfies the interface without being a kind Evaluate knows.
type loggingPolicy struct{ Policy }

func TestNoneIsOnlyNone(t *testing.T) {
	assert.True(t, IsNone(None()))
	assert.False(t, IsNone(Rules()))
	assert.False(t, IsNone(nil))
	assert.Equal(t, "is a nil airflow.RetryPolicyFunc", Unusable(Func(nil)))
	for _, p := range []Policy{Func(func(Context, error) Decision { return Default() }), Rules(), Chain(Rules()), None()} {
		assert.Empty(t, Unusable(p), "%T", p)
	}
	assert.Equal(t,
		"has type retry.loggingPolicy; build a policy with airflow.RetryPolicyFunc, RetryRules or "+
			"RetryChain",
		Unusable(loggingPolicy{Rules()}),
		"a type that embeds a Policy is not one Evaluate knows",
	)
}

func TestFailTaskErrorIsFoundThroughWrapping(t *testing.T) {
	cause := errors.New("REGION is not set")
	err := fmt.Errorf("starting: %w", FailTask(cause))

	var failErr *FailTaskError
	require.ErrorAs(t, err, &failErr)
	assert.ErrorIs(t, err, cause)
	assert.Equal(t, "starting: REGION is not set", err.Error())
	assert.Equal(t, "task failed", (&FailTaskError{}).Error())
}

// errorTextHandler calls Error() on every error it logs, without recovering, as the runtime's
// socket log handler does. slog's own handlers recover from a panicking Error().
type errorTextHandler struct{}

func (errorTextHandler) Enabled(context.Context, slog.Level) bool { return true }

func (errorTextHandler) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok {
			_ = err.Error()
		}
		return true
	})
	return nil
}

func (h errorTextHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h errorTextHandler) WithGroup(string) slog.Handler { return h }

func TestAChainAsksTheNextPolicyAfterOneThatPanicsWithATypedNil(t *testing.T) {
	var nilURLError *url.Error
	chain := Chain(
		Func(func(Context, error) Decision { panic(nilURLError) }),
		Func(func(Context, error) Decision { return Fail("second") }),
	)

	d := Evaluate(chain, testContext(), errors.New("boom"), slog.New(errorTextHandler{}))

	assert.Equal(t, ActionFail, d.Action)
	assert.Equal(
		t,
		"RetryPolicyFunc: second (after RetryPolicyFunc: raised *net/url.Error)",
		d.Reason,
	)
}

func TestIsFailTaskFindsAFailTaskBesideATypedNil(t *testing.T) {
	var nilURLError *url.Error
	gaveUp := FailTask(errors.New("giving up"))

	assert.True(t, IsFailTask(errors.Join(nilURLError, gaveUp)),
		"a typed nil that panics in Unwrap ends only its own branch")
	assert.True(t, IsFailTask(fmt.Errorf("wrapped: %w", errors.Join(nilURLError, gaveUp))))
	assert.False(t, IsFailTask(errors.Join(nilURLError, errors.New("other"))))
	assert.False(t, IsFailTask(fmt.Errorf("wrapped: %w", nilURLError)))
	assert.False(t, IsFailTask(nil))
}
