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

package execution

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/internal/retry"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

var failedAt = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// policyBundle is a testBundle whose tasks have the retry settings in settings, by task_id.
type policyBundle struct {
	testBundle
	settings map[string]retry.Settings
}

func (b policyBundle) LookupTask(dagID, taskID string) (bundle.Task, bool) {
	task, ok := b.testBundle.LookupTask(dagID, taskID)
	if settings, has := b.settings[taskID]; ok && has {
		bundle.SetRetrySettings(task, &settings)
	}
	return task, ok
}

func decideWith(d retry.Decision) retry.Policy {
	return retry.Func(func(retry.Context, error) retry.Decision { return d })
}

// newFailureHandler returns a failureHandler for a task with settings, at failedAt.
func newFailureHandler(
	t *testing.T,
	settings retry.Settings,
	adjust func(*genmodels.TIRunContext),
	comm *CoordinatorComm,
) *failureHandler {
	t.Helper()
	details := newStartupDetails("task")
	details.TI.TryNumber = 2
	details.TIContext.MaxTries = 3
	details.TIContext.ShouldRetry = true
	if adjust != nil {
		adjust(&details.TIContext)
	}
	if comm == nil {
		comm = NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())
	}
	return &failureHandler{
		details:  details,
		settings: &settings,
		client:   NewCoordinatorClient(comm, details.TI.ID),
		logger:   taskLogger(t),
		now:      func() time.Time { return failedAt },
		getenv:   envOf(nil),
	}
}

// envOf returns a getenv that reads vars.
func envOf(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

func durationPtr(d time.Duration) *time.Duration { return &d }

func TestFailSendsWhatTheDecisionSays(t *testing.T) {
	end := genmodels.Time(failedAt)
	tests := map[string]struct {
		decision    retry.Decision
		shouldRetry bool
		want        any
	}{
		"fail, with a retry left": {
			retry.Fail("bad credentials"), true,
			genmodels.TaskState{
				State: genmodels.TaskStateStateFailed, EndDate: &end, RetryReason: "bad credentials",
			},
		},
		"retry with a delay": {
			retry.Retry(retry.WithDelay(30*time.Second), retry.WithReason("rate limited")), true,
			genmodels.RetryTask{
				EndDate: end, RetryDelaySeconds: ptr(30.0), RetryReason: "rate limited",
			},
		},
		"retry with an immediate delay": {
			retry.Retry(retry.WithDelay(0)), true,
			genmodels.RetryTask{EndDate: end, RetryDelaySeconds: ptr(0.0)},
		},
		"retry without a retry left": {
			retry.Retry(retry.WithReason("rate limited")), false,
			genmodels.TaskState{
				State: genmodels.TaskStateStateFailed, EndDate: &end, RetryReason: "rate limited",
			},
		},
		"default with a reason, which is only logged": {
			retry.Decision{Action: retry.ActionDefault, Reason: "not mine"},
			true,
			genmodels.RetryTask{EndDate: end},
		},
		"a reason with a NUL": {
			retry.Fail("bad\x00name"), false,
			genmodels.TaskState{
				State: genmodels.TaskStateStateFailed, EndDate: &end, RetryReason: "bad\uFFFDname",
			},
		},
		"a reason that is not UTF-8": {
			retry.Fail("bad \xff"), false,
			genmodels.TaskState{
				State: genmodels.TaskStateStateFailed, EndDate: &end, RetryReason: "bad \uFFFD",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFailureHandler(t, retry.Settings{Policy: decideWith(tt.decision)},
				func(c *genmodels.TIRunContext) { c.ShouldRetry = tt.shouldRetry }, nil)

			assert.Equal(t, tt.want, f.fail(context.Background(), errors.New("boom")))
		})
	}
}

func TestAnImmediateRetrySendsItsZeroDelay(t *testing.T) {
	f := newFailureHandler(t, retry.Settings{
		Policy: decideWith(retry.Retry(retry.WithDelay(0))),
	}, nil, nil)

	frame, err := encodeRequest(1, f.fail(context.Background(), errors.New("boom")))
	require.NoError(t, err)
	decoded, err := decodeFrame(frame)
	require.NoError(t, err)
	body := rawToMap(t, decoded.Body)

	assert.Contains(t, body, "retry_delay_seconds",
		"without it, Airflow waits the task's retry_delay instead of retrying at once")
	assert.EqualValues(t, 0, body["retry_delay_seconds"])
}

func TestFailWithoutSettingsTakesTheStandardLogic(t *testing.T) {
	f := newFailureHandler(t, retry.Settings{}, nil, nil)
	f.settings = nil

	assert.Equal(t,
		genmodels.RetryTask{EndDate: genmodels.Time(failedAt)},
		f.fail(context.Background(), errors.New("x")),
	)
	retries, err := f.retries()
	require.Nil(t, err)
	assert.Equal(t, 0, retries)
	delay, err := f.rescheduleDelay(retry.Decision{})
	require.Nil(t, err)
	assert.Equal(t, 300*time.Second, delay)
}

func TestATaskWithoutRetrySettingsTakesThemFromTheCoreConfig(t *testing.T) {
	tests := map[string]struct {
		settings    retry.Settings
		retries     string
		wantRetries int
		wantDelay   time.Duration
	}{
		"a task that sets neither": {retries: " 4 ", wantRetries: 4, wantDelay: 90 * time.Second},
		"a signed number":          {retries: "+4", wantRetries: 4, wantDelay: 90 * time.Second},
		// Python's conf.getint takes a float with a whole value.
		"a whole float": {retries: "3.0", wantRetries: 3, wantDelay: 90 * time.Second},
		// And single underscores between digits.
		"digit separators": {
			retries:     "1_0",
			wantRetries: 10,
			wantDelay:   90 * time.Second,
		},
		"digit separators in a float": {
			retries:     "1_0.0",
			wantRetries: 10,
			wantDelay:   90 * time.Second,
		},
		"a separator in an exponent": {
			retries:     "1e0_1",
			wantRetries: 10,
			wantDelay:   90 * time.Second,
		},
		"a task that sets both": {
			settings: retry.Settings{Retries: ptr(0), RetryDelay: durationPtr(0)},
			retries:  "4", wantRetries: 0, wantDelay: 0,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFailureHandler(t, tt.settings, nil, nil)
			f.getenv = envOf(map[string]string{
				defaultTaskRetriesEnv: tt.retries, defaultTaskRetryDelayEnv: "90",
			})

			retries, err := f.retries()
			require.Nil(t, err)
			assert.Equal(t, tt.wantRetries, retries)
			delay, err := f.rescheduleDelay(retry.Decision{})
			require.Nil(t, err)
			assert.Equal(t, tt.wantDelay, delay)
		})
	}
}

func TestARescheduleWithoutADelayWaitsTheCoreConfigsRetryDelay(t *testing.T) {
	f := newFailureHandler(t, retry.Settings{Policy: decideWith(retry.Reschedule(2, 0))}, nil, nil)
	f.getenv = envOf(map[string]string{defaultTaskRetryDelayEnv: "90"})

	assert.Equal(t,
		genmodels.RescheduleTask{
			RescheduleDate: genmodels.Time(failedAt.Add(90 * time.Second)),
			EndDate:        genmodels.Time(failedAt),
		},
		f.fail(context.Background(), errors.New("busy")),
	)
}

func TestAnUnreadableCoreConfigTakesTheStandardLogic(t *testing.T) {
	tests := map[string]struct {
		env     map[string]string
		adjust  func(*genmodels.TIRunContext)
		wantLog string
	}{
		"retry delay": {
			env: map[string]string{defaultTaskRetryDelayEnv: "5m"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="5m" is not a whole number of seconds`,
		},
		"retry delay with a fraction": {
			env: map[string]string{defaultTaskRetryDelayEnv: "3.5"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="3.5" is not a whole number of seconds`,
		},
		"retry delay with the separator in _1": {
			env: map[string]string{defaultTaskRetryDelayEnv: "_1"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="_1" is not a whole number of seconds`,
		},
		"retry delay with the separator in 1__0": {
			env: map[string]string{defaultTaskRetryDelayEnv: "1__0"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="1__0" is not a whole number of seconds`,
		},
		"retry delay with the separator in 1._0": {
			env: map[string]string{defaultTaskRetryDelayEnv: "1._0"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="1._0" is not a whole number of seconds`,
		},
		"retry delay in hexadecimal": {
			env: map[string]string{defaultTaskRetryDelayEnv: "0x1p4"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="0x1p4" is not a whole number of seconds`,
		},
		"retry delay past the int32 range": {
			env: map[string]string{defaultTaskRetryDelayEnv: "2147483648"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="2147483648" is not a whole number of seconds`,
		},
		"retry delay as a float below the int32 range": {
			env: map[string]string{defaultTaskRetryDelayEnv: "-2147483649.0"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="-2147483649.0" is not a whole number of seconds`,
		},
		"retry delay as a float past the int32 range": {
			env: map[string]string{defaultTaskRetryDelayEnv: "2147483648.0"},
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY, so the standard retry " +
				`logic applies error="2147483648.0" is not a whole number of seconds`,
		},
		"retries": {
			env:    map[string]string{defaultTaskRetriesEnv: "three"},
			adjust: func(c *genmodels.TIRunContext) { c.TaskRescheduleCount = 1 },
			wantLog: "Cannot read AIRFLOW__CORE__DEFAULT_TASK_RETRIES, so the standard retry " +
				`logic applies error="three" is not a whole number`,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			comm := answeringComm(t, func(map[string]any) (map[string]any, map[string]any) {
				t.Error("the runtime must not ask the supervisor")
				return nil, nil
			})
			f := newFailureHandler(t,
				retry.Settings{Policy: decideWith(retry.Reschedule(0, time.Hour))}, tt.adjust, comm)
			f.getenv = envOf(tt.env)

			assert.Equal(t,
				genmodels.RetryTask{EndDate: genmodels.Time(failedAt)},
				f.fail(context.Background(), errors.New("busy")),
			)
			assert.Contains(t, loggedText(t), tt.wantLog)
		})
	}
}

func TestFailLogsTheDecision(t *testing.T) {
	f := newFailureHandler(t, retry.Settings{Policy: decideWith(retry.Fail("bad"))}, nil, nil)

	f.fail(context.Background(), errors.New("boom"))

	assert.Contains(t, loggedText(t), "Retry policy decision action=fail reason=bad")
}

func TestFailWithoutAPolicyTakesTheStandardLogicWithoutAReason(t *testing.T) {
	end := genmodels.Time(failedAt)
	f := newFailureHandler(t, retry.Settings{}, nil, nil)
	assert.Equal(
		t,
		genmodels.RetryTask{EndDate: end},
		f.fail(context.Background(), errors.New("x")),
	)

	f = newFailureHandler(t, retry.Settings{},
		func(c *genmodels.TIRunContext) { c.ShouldRetry = false }, nil)
	assert.Equal(t,
		genmodels.TaskState{State: genmodels.TaskStateStateFailed, EndDate: &end},
		f.fail(context.Background(), errors.New("x")),
	)
}

func TestFailTaskErrorFailsWithoutAskingThePolicy(t *testing.T) {
	asked := false
	f := newFailureHandler(t, retry.Settings{Policy: retry.Func(
		func(retry.Context, error) retry.Decision {
			asked = true
			return retry.Retry()
		},
	)}, nil, nil)

	end := genmodels.Time(failedAt)
	got := f.fail(context.Background(), fmt.Errorf("start: %w", retry.FailTask(errors.New("x"))))

	assert.Equal(t, genmodels.TaskState{State: genmodels.TaskStateStateFailed, EndDate: &end}, got)
	assert.False(t, asked)
}

func TestThePolicyGetsTheTryAndAContextTheTimeoutDoesNotReach(t *testing.T) {
	var got retry.Context
	var gotErr error
	f := newFailureHandler(t, retry.Settings{Policy: retry.Func(
		func(ctx retry.Context, err error) retry.Decision {
			got, gotErr = ctx, err
			return retry.Default()
		},
	)}, nil, nil)
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(sdk.TaskTimeout)

	f.fail(ctx, io.ErrUnexpectedEOF)

	require.NoError(t, got.Err(), "a timed-out task's policy is not cut short")
	assert.Equal(t, 2, got.TryNumber())
	assert.Equal(t, 3, got.MaxTries())
	assert.Equal(t, "task", got.TaskInstance().TaskID)
	assert.Same(t, io.ErrUnexpectedEOF, gotErr)
}

func TestATaskAirflowStoppedAsksThePolicyAboutItsError(t *testing.T) {
	var seen []error
	policy := retry.Func(func(_ retry.Context, err error) retry.Decision {
		seen = append(seen, err)
		return retry.Fail("from the policy")
	})
	f := newFailureHandler(t, retry.Settings{Policy: policy}, nil, nil)

	// Python's SIGTERM handler only calls on_kill, so the error the task raises then reaches the
	// policy.
	stopped, stop := context.WithCancel(context.Background())
	stop()
	state, ok := f.fail(stopped, context.Canceled).(genmodels.TaskState)
	require.True(t, ok)
	assert.Equal(t, "from the policy", state.RetryReason)

	timedOut, timeOut := context.WithCancelCause(context.Background())
	timeOut(sdk.TaskTimeout)
	state, ok = f.fail(timedOut, sdk.TaskTimeout).(genmodels.TaskState)
	require.True(t, ok)
	assert.Equal(t, "from the policy", state.RetryReason)

	require.Len(t, seen, 2)
	assert.Same(t, context.Canceled, seen[0], "a stop hands the policy the task's own error")
	assert.Same(t, sdk.TaskTimeout, seen[1], "a timeout hands it the timeout")
}

func TestFailPanicHandsThePolicyAnError(t *testing.T) {
	var got []error
	f := newFailureHandler(t, retry.Settings{Policy: retry.Func(
		func(_ retry.Context, err error) retry.Decision {
			got = append(got, err)
			return retry.Default()
		},
	)}, nil, nil)

	f.failPanic(context.Background(), io.EOF)
	f.failPanic(context.Background(), 42)

	require.Len(t, got, 2)
	assert.Same(t, io.EOF, got[0], "a panic with an error passes the error itself")
	assert.EqualError(t, got[1], "42", "any other value becomes an error with its text")
}

func TestRescheduleWithinItsBoundsSendsRescheduleTask(t *testing.T) {
	tests := map[string]struct {
		decision retry.Decision
		settings retry.Settings
		after    time.Duration
	}{
		"after the decision's delay": {
			retry.Reschedule(3, 0, retry.WithDelay(5*time.Minute)),
			retry.Settings{RetryDelay: durationPtr(time.Minute)},
			5 * time.Minute,
		},
		"after the task's RetryDelay": {
			retry.Reschedule(3, 0),
			retry.Settings{RetryDelay: durationPtr(time.Minute)},
			time.Minute,
		},
		"after the retry_delay Airflow gives a task without one": {
			retry.Reschedule(3, 0), retry.Settings{}, 300 * time.Second,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			settings := tt.settings
			settings.Policy = decideWith(tt.decision)
			f := newFailureHandler(t, settings,
				func(c *genmodels.TIRunContext) { c.TaskRescheduleCount = 2 }, nil)

			assert.Equal(t, genmodels.RescheduleTask{
				RescheduleDate: genmodels.Time(failedAt.Add(tt.after)),
				EndDate:        genmodels.Time(failedAt),
			}, f.fail(context.Background(), errors.New("busy")))
		})
	}
}

func TestReschedulePastItsBoundTakesTheStandardLogicAndNamesTheBound(t *testing.T) {
	end := genmodels.Time(failedAt)
	firstAt := genmodels.Time(failedAt.Add(-2 * time.Hour))
	tests := map[string]struct {
		decision retry.Decision
		adjust   func(*genmodels.TIRunContext)
		want     any
	}{
		"max_reschedules, checked first": {
			retry.Reschedule(2, time.Hour, retry.WithReason("cluster busy")),
			func(c *genmodels.TIRunContext) {
				c.TaskRescheduleCount = 2
				c.FirstTaskRescheduleStartDate = &firstAt
			},
			genmodels.RetryTask{
				EndDate:     end,
				RetryReason: "Reschedule limit reached (max_reschedules=2): cluster busy",
			},
		},
		"reschedule_timeout from the first reschedule the server sent": {
			retry.Reschedule(0, 2*time.Hour),
			func(c *genmodels.TIRunContext) {
				c.TaskRescheduleCount = 1
				c.FirstTaskRescheduleStartDate = &firstAt
			},
			genmodels.RetryTask{
				EndDate: end, RetryReason: "Reschedule limit reached (reschedule_timeout=2:00:00)",
			},
		},
		"without a retry left": {
			retry.Reschedule(1, 0),
			func(c *genmodels.TIRunContext) {
				c.TaskRescheduleCount = 1
				c.ShouldRetry = false
			},
			genmodels.TaskState{
				State: genmodels.TaskStateStateFailed, EndDate: &end,
				RetryReason: "Reschedule limit reached (max_reschedules=1)",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			f := newFailureHandler(t, retry.Settings{Policy: decideWith(tt.decision)},
				tt.adjust, nil)

			assert.Equal(t, tt.want, f.fail(context.Background(), errors.New("busy")))
		})
	}
}

func TestRescheduleTimeoutStartsAtTheFirstRescheduleOfTheTry(t *testing.T) {
	firstAt := genmodels.Time(failedAt.Add(-time.Hour + time.Second))
	f := newFailureHandler(t, retry.Settings{Policy: decideWith(retry.Reschedule(0, time.Hour))},
		func(c *genmodels.TIRunContext) {
			c.TaskRescheduleCount = 4
			c.FirstTaskRescheduleStartDate = &firstAt
		}, nil)

	_, rescheduled := f.fail(context.Background(), errors.New("busy")).(genmodels.RescheduleTask)
	assert.True(t, rescheduled, "a second before the timeout, the task still reschedules")
}

// answeringComm is a comm whose supervisor answers each request with answer.
func answeringComm(
	t *testing.T,
	answer func(map[string]any) (body, errBody map[string]any),
) *CoordinatorComm {
	t.Helper()
	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	t.Cleanup(func() {
		reqR.Close()
		reqW.Close()
		respR.Close()
		respW.Close()
	})
	go func() {
		for {
			frame, err := readFrame(reqR)
			if err != nil {
				return
			}
			body, errBody := answer(rawToMap(t, frame.Body))
			if err := writeFrame(respW, encodeResponseFrame(t, frame.ID, body, errBody)); err != nil {
				return
			}
		}
	}()
	return NewCoordinatorComm(respR, reqW, discardLogger())
}

func TestRescheduleTimeoutAsksTheSupervisorForAServerThatSendsNoDate(t *testing.T) {
	tests := map[string]struct {
		settings  retry.Settings
		env       map[string]string
		startDate any
		wantTry   int8
		wantLimit bool
	}{
		"the task's retries": {
			settings: retry.Settings{Retries: ptr(2)}, startDate: "2026-03-01T10:00:00Z",
			wantTry: 2, wantLimit: true,
		},
		"a task without retries, and no [core] default_task_retries": {
			startDate: "2026-03-01T10:00:00Z", wantTry: 4, wantLimit: true,
		},
		"the retries of [core] default_task_retries": {
			env:       map[string]string{defaultTaskRetriesEnv: "1"},
			startDate: "2026-03-01T10:00:00Z", wantTry: 3, wantLimit: true,
		},
		"the task's retries over [core] default_task_retries": {
			settings:  retry.Settings{Retries: ptr(2)},
			env:       map[string]string{defaultTaskRetriesEnv: "1"},
			startDate: "2026-03-01T10:00:00Z", wantTry: 2, wantLimit: true,
		},
		"a try that was never rescheduled": {
			settings: retry.Settings{Retries: ptr(2)}, startDate: nil, wantTry: 2,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var asked []map[string]any
			comm := answeringComm(t, func(req map[string]any) (map[string]any, map[string]any) {
				asked = append(asked, req)
				return map[string]any{
					"type": "TaskRescheduleStartDate", "start_date": tt.startDate,
				}, nil
			})
			settings := tt.settings
			settings.Policy = decideWith(retry.Reschedule(0, time.Hour))
			f := newFailureHandler(t, settings,
				func(c *genmodels.TIRunContext) { c.TaskRescheduleCount = 1 }, comm)
			f.getenv = envOf(tt.env)

			got := f.fail(context.Background(), errors.New("busy"))

			require.Len(t, asked, 1)
			assert.Equal(t, "GetTaskRescheduleStartDate", asked[0]["type"])
			assert.EqualValues(t, tt.wantTry, asked[0]["try_number"], "max_tries - retries + 1")
			_, rescheduled := got.(genmodels.RescheduleTask)
			assert.Equal(t, !tt.wantLimit, rescheduled)
		})
	}
}

func TestRescheduleDoesNotAskForTheFirstRescheduleOfATryThatHasNone(t *testing.T) {
	comm := answeringComm(t, func(map[string]any) (map[string]any, map[string]any) {
		t.Error("the runtime must not ask the supervisor")
		return nil, nil
	})
	f := newFailureHandler(t, retry.Settings{Policy: decideWith(retry.Reschedule(0, time.Hour))},
		nil, comm)

	_, rescheduled := f.fail(context.Background(), errors.New("busy")).(genmodels.RescheduleTask)
	assert.True(t, rescheduled)
}

func TestRescheduleTakesTheStandardLogicWhenTheLookupFails(t *testing.T) {
	comm := answeringComm(t, func(map[string]any) (map[string]any, map[string]any) {
		return nil, map[string]any{
			"type": "ErrorResponse", "error": "API_SERVER_ERROR", "detail": map[string]any{},
		}
	})
	f := newFailureHandler(t, retry.Settings{Policy: decideWith(retry.Reschedule(0, time.Hour))},
		func(c *genmodels.TIRunContext) { c.TaskRescheduleCount = 1 }, comm)

	assert.Equal(t,
		genmodels.RetryTask{EndDate: genmodels.Time(failedAt)},
		f.fail(context.Background(), errors.New("busy")),
	)
	assert.Contains(t, loggedText(t), "Cannot read when the task was first rescheduled")
}

func TestPythonTimedeltaWritesADurationAsPythonsStrDoes(t *testing.T) {
	for d, want := range map[time.Duration]string{
		time.Hour:                          "1:00:00",
		90 * time.Second:                   "0:01:30",
		24 * time.Hour:                     "1 day, 0:00:00",
		50*time.Hour + 30*time.Minute:      "2 days, 2:30:00",
		1500 * time.Millisecond:            "0:00:01.500000",
		time.Second + 1500*time.Nanosecond: "0:00:01.000002",
		2500 * time.Nanosecond:             "0:00:00.000002",
	} {
		assert.Equal(t, want, pythonTimedelta(d), d.String())
	}
}

func TestRunTaskAsksTheTasksPolicy(t *testing.T) {
	tests := map[string]struct {
		task func(contexttest.Context) error
		want string
	}{
		"for an error": {
			task: func(contexttest.Context) error { return errors.New("model unavailable") },
			want: "model unavailable",
		},
		"for a panic": {
			task: func(contexttest.Context) error { panic("boom") },
			want: "boom",
		},
		// errors.As panics on a typed-nil *url.Error, whose Unwrap reads a field.
		"for a panic with an error wrapping a typed nil": {
			task: func(contexttest.Context) error {
				var nilURLError *url.Error
				panic(fmt.Errorf("fetch: %w", nilURLError))
			},
			want: "fetch: <nil>",
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var seen error
			b := policyBundle{
				testBundle: testBundle{"test_dag": testDag{}},
				settings: map[string]retry.Settings{"task": {Policy: retry.Func(
					func(_ retry.Context, err error) retry.Decision {
						seen = err
						return retry.Fail("from the policy")
					},
				)}},
			}
			b.testBundle["test_dag"].AddTaskWithName("task", tt.task)
			details := newStartupDetails("task")
			details.TIContext.ShouldRetry = true
			comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())

			result := RunTask(context.Background(), b, details, comm, taskLogger(t))

			state, ok := result.(genmodels.TaskState)
			require.True(t, ok, "expected TaskState, got %#v", result)
			assert.Equal(t, "from the policy", state.RetryReason)
			require.Error(t, seen)
			assert.Equal(t, tt.want, seen.Error())
		})
	}
}

func TestRunTaskReadsTheCoreConfigsRetryDelayFromTheEnvironment(t *testing.T) {
	t.Setenv(defaultTaskRetryDelayEnv, "90")
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{}},
		settings:   map[string]retry.Settings{"task": {Policy: decideWith(retry.Reschedule(2, 0))}},
	}
	b.testBundle["test_dag"].AddTaskWithName("task", func(contexttest.Context) error {
		return errors.New("busy")
	})
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())

	result := RunTask(context.Background(), b, newStartupDetails("task"), comm, taskLogger(t))

	msg, ok := result.(genmodels.RescheduleTask)
	require.True(t, ok, "expected RescheduleTask, got %#v", result)
	assert.Equal(t, 90*time.Second,
		time.Time(msg.RescheduleDate).Sub(time.Time(msg.EndDate)))
}

func TestRunTaskAsksTheTasksPolicyWhenItsExecutionTimeoutHasElapsed(t *testing.T) {
	var seen error
	ran := false
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{}},
		settings: map[string]retry.Settings{"task": {Policy: retry.Func(
			func(_ retry.Context, err error) retry.Decision {
				seen = err
				return retry.Fail("too slow")
			},
		)}},
	}
	b.testBundle["test_dag"].AddTaskWithName("task", func(contexttest.Context) error {
		ran = true
		return nil
	})
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = -5
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())

	result := RunTask(context.Background(), b, details, comm, taskLogger(t))

	assert.False(t, ran, "the task must not run")
	require.ErrorIs(t, seen, sdk.TaskTimeout)
	assert.ErrorContains(t, seen, "execution_timeout of -5 seconds has already elapsed")
	state, ok := result.(genmodels.TaskState)
	require.True(t, ok, "expected TaskState, got %#v", result)
	assert.Equal(t, "too slow", state.RetryReason)
}

func TestRunTaskAsksTheGatesPolicyOnlyAboutItsUntilFunction(t *testing.T) {
	asked := 0
	policy := retry.Func(func(retry.Context, error) retry.Decision {
		asked++
		return retry.Fail("from the policy")
	})
	run := func(gate bundle.Task, loop *genmodels.LoopContext) any {
		b := policyBundle{
			testBundle: testBundle{"test_dag": testDag{"refine.gate": gate}},
			settings:   map[string]retry.Settings{"refine.gate": {Policy: policy}},
		}
		details := newStartupDetails("refine.gate")
		details.TIContext.Loop = loop
		details.TIContext.ShouldRetry = true
		comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())
		return RunTask(context.Background(), b, details, comm, taskLogger(t))
	}

	failing := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
		return gateVerdict{}, errors.New("model unavailable")
	})
	state, ok := run(failing, loopAt(1, 3)).(genmodels.TaskState)
	require.True(t, ok)
	assert.Equal(t, "from the policy", state.RetryReason)
	assert.Equal(t, 1, asked)

	exhausted := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
		return gateVerdict{stop: false}, nil
	})
	state, ok = run(exhausted, loopAt(3, 3)).(genmodels.TaskState)
	require.True(t, ok)
	assert.Equal(t, genmodels.TaskStateStateFailed, state.State)
	assert.Nil(t, state.RetryReason, "a gate's own failure is never retried")
	assert.Equal(t, 1, asked, "a gate's own failure does not ask the policy")
}

// runTriggerTaskWithPolicy runs a task from TriggerDagRun whose retry policy is policy.
func runTriggerTaskWithPolicy(
	t *testing.T,
	spec bundle.TriggerSpec,
	supervisor *triggerSupervisor,
	policy retry.Policy,
	adjust func(*genmodels.StartupDetails),
) any {
	t.Helper()
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{"trigger": &bundle.TriggerTask{Spec: spec}}},
		settings:   map[string]retry.Settings{"trigger": {Policy: policy}},
	}
	details := newStartupDetails("trigger")
	details.TIContext.ShouldRetry = true
	if adjust != nil {
		adjust(details)
	}
	return RunTask(context.Background(), b, details, supervisor.comm(t), taskLogger(t))
}

func TestATriggerTaskHandsItsPolicyTheErrorItself(t *testing.T) {
	triggerTestEnv(t, nil)
	asked := 0
	policy := retry.Chain(
		retry.Func(func(retry.Context, error) retry.Decision {
			asked++
			return retry.Default()
		}),
		retry.Rules(retry.On[*APIError](retry.Fail("the API server failed"))),
	)

	result := runTriggerTaskWithPolicy(t, bundle.TriggerSpec{DagID: "downstream"},
		&triggerSupervisor{triggerErr: "API_SERVER_ERROR"}, policy, nil)

	state, ok := result.(genmodels.TaskState)
	require.True(t, ok, "expected TaskState, got %#v", result)
	assert.Equal(t,
		"RetryRules: the API server failed (after RetryPolicyFunc: no decision)", state.RetryReason,
		"a rule on the error's own type matches it",
	)
	assert.Equal(t, 1, asked)
}

func TestATriggerTaskThatPanicsHandsItsPolicyThePanicValue(t *testing.T) {
	triggerTestEnv(t, nil)
	sentinel := errors.New("the clock broke")
	defaultTriggerEnv.now = func() time.Time { panic(sentinel) }
	var seen error
	policy := retry.Func(func(_ retry.Context, err error) retry.Decision {
		seen = err
		return retry.Fail("panicked")
	})

	result := runTriggerTaskWithPolicy(t, bundle.TriggerSpec{DagID: "downstream"},
		&triggerSupervisor{}, policy, nil)

	assert.Same(t, sentinel, seen, "the policy gets the error the task panicked with")
	state, ok := result.(genmodels.TaskState)
	require.True(t, ok, "expected TaskState, got %#v", result)
	assert.Equal(t, "panicked", state.RetryReason)
}

func TestATriggerTaskAtItsExecutionTimeoutAsksItsPolicyOnce(t *testing.T) {
	triggerTestEnv(t, nil)
	defaultTriggerEnv.sleep = sleepUntilCancelled
	poke := time.Hour
	var seen []error
	policy := retry.Func(func(_ retry.Context, err error) retry.Decision {
		seen = append(seen, err)
		return retry.Fail("too slow")
	})

	result := runTriggerTaskWithPolicy(t,
		bundle.TriggerSpec{DagID: "downstream", WaitForCompletion: true, PokeInterval: &poke},
		&triggerSupervisor{states: []string{"running"}}, policy,
		func(details *genmodels.StartupDetails) { details.TIContext.ExecutionTimeout = 0.05 },
	)

	require.Len(t, seen, 1, "asked once, about the timeout")
	assert.ErrorIs(t, seen[0], sdk.TaskTimeout)
	state, ok := result.(genmodels.TaskState)
	require.True(t, ok, "expected TaskState, got %#v", result)
	assert.Equal(t, "too slow", state.RetryReason)
}

func TestRunTaskAsksThePolicyOfATaskFromTriggerDagRun(t *testing.T) {
	supervisor := &triggerSupervisor{paused: true}
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{"trigger": &bundle.TriggerTask{
			Spec: bundle.TriggerSpec{DagID: "downstream", FailWhenDagIsPaused: true},
		}}},
		settings: map[string]retry.Settings{"trigger": {
			Policy: decideWith(retry.Fail("paused downstream")),
		}},
	}
	details := newStartupDetails("trigger")
	details.TIContext.ShouldRetry = true

	result := RunTask(context.Background(), b, details, supervisor.comm(t), taskLogger(t))

	state, ok := result.(genmodels.TaskState)
	require.True(t, ok, "expected TaskState, got %#v", result)
	assert.Equal(t, "paused downstream", state.RetryReason)
}

// socketLogger is a task logger with the runtime's own handler, which calls Error() on an error
// without recovering.
func socketLogger() *slog.Logger {
	return slog.New(NewSocketLogHandler(io.Discard, slog.LevelDebug))
}

func TestRunTaskHandsThePolicyATypedNilError(t *testing.T) {
	tests := map[string]func(contexttest.Context) error{
		"returned": func(contexttest.Context) error {
			var nilURLError *url.Error
			return nilURLError
		},
		"panicked": func(contexttest.Context) error {
			var nilURLError *url.Error
			panic(error(nilURLError))
		},
	}
	for name, task := range tests {
		t.Run(name, func(t *testing.T) {
			var seen error
			b := policyBundle{
				testBundle: testBundle{"test_dag": testDag{}},
				settings: map[string]retry.Settings{"task": {Policy: retry.Func(
					func(_ retry.Context, err error) retry.Decision {
						seen = err
						return retry.Fail("from the policy")
					},
				)}},
			}
			b.testBundle["test_dag"].AddTaskWithName("task", task)
			details := newStartupDetails("task")
			details.TIContext.ShouldRetry = true
			comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())

			result := RunTask(context.Background(), b, details, comm, socketLogger())

			state, ok := result.(genmodels.TaskState)
			require.True(t, ok, "expected TaskState, got %#v", result)
			assert.Equal(t, "from the policy", state.RetryReason)
			var urlErr *url.Error
			require.ErrorAs(t, seen, &urlErr, "the policy gets the task's own error")
			assert.Nil(t, urlErr)
		})
	}
}

func TestLogTaskErrorLogsATypedNilError(t *testing.T) {
	var nilURLError *url.Error
	var logged bytes.Buffer
	logger := slog.New(NewSocketLogHandler(&logged, slog.LevelDebug))

	logTaskError(context.Background(), logger, nilURLError)
	logTaskError(context.Background(), logger, fmt.Errorf("fetch: %w", nilURLError))

	assert.Contains(t, logged.String(), `"error":"\u003cnil\u003e"`)
	assert.Contains(t, logged.String(), `"error":"fetch: \u003cnil\u003e"`)
}

func TestALoopGateHandsThePolicyATypedNilErrorOfItsUntilFunction(t *testing.T) {
	var seen error
	gate := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
		var nilURLError *url.Error
		return gateVerdict{}, nilURLError
	})
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{"refine.gate": gate}},
		settings: map[string]retry.Settings{"refine.gate": {Policy: retry.Func(
			func(_ retry.Context, err error) retry.Decision {
				seen = err
				return retry.Fail("from the policy")
			},
		)}},
	}
	details := newStartupDetails("refine.gate")
	details.TIContext.Loop = loopAt(1, 3)
	details.TIContext.ShouldRetry = true
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())

	result := RunTask(context.Background(), b, details, comm, socketLogger())

	state, ok := result.(genmodels.TaskState)
	require.True(t, ok, "expected TaskState, got %#v", result)
	assert.Equal(t, "from the policy", state.RetryReason)
	var urlErr *url.Error
	require.ErrorAs(t, seen, &urlErr, "the policy gets the until function's own error")
}

// recordingPolicy returns a policy that records each error it is asked about and leaves the task
// to its retries.
func recordingPolicy(seen *[]error) retry.Policy {
	return retry.Func(func(_ retry.Context, err error) retry.Decision {
		*seen = append(*seen, err)
		return retry.Default()
	})
}

// newTestTask returns the task of a task function fn.
func newTestTask(t *testing.T, fn any) bundle.Task {
	t.Helper()
	task, err := bundle.NewTaskFunction(fn)
	require.NoError(t, err)
	return task
}

func TestAFailTaskErrorAfterTheExecutionTimeoutFailsWithoutAskingThePolicy(t *testing.T) {
	gaveUp := retry.FailTask(errors.New("giving up after the timeout"))
	tests := map[string]struct {
		task   bundle.Task
		taskID string
		loop   *genmodels.LoopContext
	}{
		"a task that returns it": {task: newTestTask(t, func(ctx contexttest.Context) error {
			<-ctx.Done()
			return gaveUp
		}), taskID: "task"},
		"a task that panics with it": {task: newTestTask(t, func(ctx contexttest.Context) error {
			<-ctx.Done()
			panic(gaveUp)
		}), taskID: "task"},
		"a loop gate whose until function returns it": {
			task: newUntilGate(t, func(ctx contexttest.Context) (gateVerdict, error) {
				<-ctx.Done()
				return gateVerdict{}, gaveUp
			}),
			taskID: "refine.gate",
			loop:   loopAt(1, 3),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var seen []error
			b := policyBundle{
				testBundle: testBundle{"test_dag": testDag{tt.taskID: tt.task}},
				settings:   map[string]retry.Settings{tt.taskID: {Policy: recordingPolicy(&seen)}},
			}
			details := newStartupDetails(tt.taskID)
			details.TIContext.ShouldRetry = true
			details.TIContext.ExecutionTimeout = 0.05
			details.TIContext.Loop = tt.loop

			result := RunTask(
				context.Background(), b, details, (&triggerSupervisor{}).comm(t), taskLogger(t),
			)

			state, ok := result.(genmodels.TaskState)
			require.True(t, ok, "expected TaskState, got %#v", result)
			assert.Equal(t, genmodels.TaskStateStateFailed, state.State)
			assert.Empty(t, seen, "FailTask fails the task without asking its policy")
			assert.Contains(t, loggedText(t), "giving up after the timeout")
		})
	}
}

func TestAStopBeforeTheExecutionTimeoutLeavesTheTimeoutRunning(t *testing.T) {
	stopped := make(chan struct{})
	var seen []error
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{}},
		settings:   map[string]retry.Settings{"task": {Policy: recordingPolicy(&seen)}},
	}
	b.testBundle["test_dag"].AddTaskWithName("task", func(ctx contexttest.Context) error {
		close(stopped)
		<-ctx.Done()
		// Returns well after the timeout, which the stop came before.
		time.Sleep(300 * time.Millisecond)
		return nil
	})
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = 0.1
	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	go func() {
		<-stopped
		sigterm()
	}()

	result := RunTask(shutdown, b, details, (&triggerSupervisor{}).comm(t), taskLogger(t))

	_, ok := result.(genmodels.RetryTask)
	require.True(t, ok, "expected RetryTask, got %#v", result)
	require.Len(t, seen, 1)
	assert.ErrorIs(t, seen[0], sdk.TaskTimeout, "Python's timer still fires after a SIGTERM")
}

// timeoutSignal is a log handler that tells when the runtime logs that a task reached its
// execution_timeout, and holds back the record with message hold until then.
type timeoutSignal struct {
	hold    string
	reached chan struct{}
	once    *sync.Once
}

func newTimeoutSignal(hold string) timeoutSignal {
	return timeoutSignal{hold: hold, reached: make(chan struct{}), once: &sync.Once{}}
}

func (timeoutSignal) Enabled(context.Context, slog.Level) bool { return true }

func (h timeoutSignal) Handle(_ context.Context, r slog.Record) error {
	switch r.Message {
	case "Task reached its execution_timeout; waiting for it to stop":
		h.once.Do(func() { close(h.reached) })
	case h.hold:
		<-h.reached
	}
	return nil
}

func (h timeoutSignal) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h timeoutSignal) WithGroup(string) slog.Handler { return h }

// runTriggerTaskPastItsTimeout runs a TriggerDagRun task with spec whose execution_timeout passes
// while it holds back the log record with message hold, or, when hold is empty, while the
// supervisor holds back its answer to the trigger, which is the error code triggerErr if set. The
// task's timing stops before the trigger, so no timeout fires to wait on: the answer comes well
// after the deadline instead.
func runTriggerTaskPastItsTimeout(
	t *testing.T,
	spec bundle.TriggerSpec,
	hold string,
	triggerErr string,
	seen *[]error,
) (any, *triggerSupervisor) {
	t.Helper()
	signal := newTimeoutSignal(hold)
	supervisor := &triggerSupervisor{triggerErr: triggerErr}
	if hold == "" {
		pastTheDeadline := make(chan struct{})
		time.AfterFunc(200*time.Millisecond, func() { close(pastTheDeadline) })
		supervisor.triggerRelease = pastTheDeadline
	}
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{"trigger": &bundle.TriggerTask{Spec: spec}}},
		settings:   map[string]retry.Settings{"trigger": {Policy: recordingPolicy(seen)}},
	}
	details := newStartupDetails("trigger")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = 0.05
	result := RunTask(context.Background(), b, details, supervisor.comm(t), slog.New(signal))
	return result, supervisor
}

func TestATriggerTaskKeepsItsOutcomeOnceItsRunIsCreated(t *testing.T) {
	triggerTestEnv(t, nil)
	tests := map[string]struct {
		spec       bundle.TriggerSpec
		triggerErr string
		want       any
	}{
		"a task that does not wait succeeds": {
			spec: bundle.TriggerSpec{DagID: "downstream"},
			want: genmodels.SucceedTask{},
		},
		"a deferrable task defers": {
			spec: bundle.TriggerSpec{
				DagID: "downstream", WaitForCompletion: true, Deferrable: ptr(true),
			},
			want: genmodels.DeferTask{},
		},
		"a task that waits is skipped when the run already exists": {
			spec: bundle.TriggerSpec{
				DagID: "downstream", WaitForCompletion: true, SkipWhenAlreadyExists: true,
			},
			triggerErr: "DAGRUN_ALREADY_EXISTS",
			want:       genmodels.TaskState{State: genmodels.TaskStateStateSkipped},
		},
		"a task that waits fails when the run already exists": {
			spec:       bundle.TriggerSpec{DagID: "downstream", WaitForCompletion: true},
			triggerErr: "DAGRUN_ALREADY_EXISTS",
			want:       genmodels.TaskState{State: genmodels.TaskStateStateFailed},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var seen []error

			// The supervisor answers the trigger only once the timeout has passed.
			result, supervisor := runTriggerTaskPastItsTimeout(
				t, tt.spec, "", tt.triggerErr, &seen,
			)

			require.IsType(t, tt.want, result)
			if want, ok := tt.want.(genmodels.TaskState); ok {
				assert.Equal(t, want.State, result.(genmodels.TaskState).State)
			}
			assert.Empty(t, seen)
			assert.Contains(t, supervisor.types(), "TriggerDagRun")
		})
	}
}

func TestATriggerTaskPastItsExecutionTimeoutHandsItsPolicyTheErrorOfTheTrigger(t *testing.T) {
	triggerTestEnv(t, nil)
	var seen []error

	// The supervisor rejects the trigger only once the timeout has passed.
	result, _ := runTriggerTaskPastItsTimeout(
		t, bundle.TriggerSpec{DagID: "downstream"}, "", "API_SERVER_ERROR", &seen,
	)

	_, ok := result.(genmodels.RetryTask)
	require.True(t, ok, "expected RetryTask, got %#v", result)
	require.Len(t, seen, 1)
	assert.NotErrorIs(t, seen[0], sdk.TaskTimeout)
}

func TestATriggerTaskPastItsExecutionTimeoutSendsNoTrigger(t *testing.T) {
	triggerTestEnv(t, nil)
	var seen []error

	// The timeout passes between the push of the run's link and the trigger.
	result, supervisor := runTriggerTaskPastItsTimeout(
		t, bundle.TriggerSpec{DagID: "downstream"}, "Triggering Dag Run.", "", &seen,
	)

	_, ok := result.(genmodels.RetryTask)
	require.True(t, ok, "expected RetryTask, got %#v", result)
	require.Len(t, seen, 1)
	assert.ErrorIs(t, seen[0], sdk.TaskTimeout)
	assert.NotContains(t, supervisor.types(), "TriggerDagRun")
}

func TestAMalformedArgBindingDoesNotAskThePolicy(t *testing.T) {
	var seen []error
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{}},
		settings:   map[string]retry.Settings{"task": {Policy: recordingPolicy(&seen)}},
	}
	b.testBundle["test_dag"].AddTaskWithName("task", func(contexttest.Context) error { return nil })
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = true
	details.TIContext.ArgBindings = &genmodels.ArgBindings{"not a binding"}
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())

	result := RunTask(context.Background(), b, details, comm, taskLogger(t))

	_, ok := result.(genmodels.RetryTask)
	require.True(t, ok, "expected RetryTask, got %#v", result)
	assert.Empty(t, seen)
}

// stopThenWait is a log handler that, at the record with message at, stops the task through
// sigterm and then waits well past the task's timeout. After a stop the runtime logs nothing when
// the timeout passes, so only a coarse wait can put the timeout between the two.
type stopThenWait struct {
	at      string
	sigterm context.CancelFunc
}

func (stopThenWait) Enabled(context.Context, slog.Level) bool { return true }

func (h stopThenWait) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.at {
		h.sigterm()
		time.Sleep(300 * time.Millisecond)
	}
	return nil
}

func (h stopThenWait) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h stopThenWait) WithGroup(string) slog.Handler { return h }

func TestATriggerTaskStoppedAndThenPastItsTimeoutSendsNoTrigger(t *testing.T) {
	triggerTestEnv(t, nil)
	supervisor := &triggerSupervisor{}
	var seen []error
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{"trigger": &bundle.TriggerTask{
			Spec: bundle.TriggerSpec{DagID: "downstream"},
		}}},
		settings: map[string]retry.Settings{"trigger": {Policy: recordingPolicy(&seen)}},
	}
	details := newStartupDetails("trigger")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = 0.05
	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	logger := slog.New(stopThenWait{at: "Triggering Dag Run.", sigterm: sigterm})

	result := RunTask(shutdown, b, details, supervisor.comm(t), logger)

	assert.NotContains(t, supervisor.types(), "TriggerDagRun")
	_, ok := result.(genmodels.RetryTask)
	require.True(t, ok, "expected RetryTask, got %#v", result)
	require.Len(t, seen, 1)
	assert.ErrorIs(t, seen[0], sdk.TaskTimeout)
}

// onTimeoutWarning is a log handler that runs do when the runtime logs that a task reached its
// execution_timeout, just before Run waits for the task or the SIGTERM.
type onTimeoutWarning struct{ do func() }

func (onTimeoutWarning) Enabled(context.Context, slog.Level) bool { return true }

func (h onTimeoutWarning) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "Task reached its execution_timeout; waiting for it to stop" {
		h.do()
	}
	return nil
}

func (h onTimeoutWarning) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h onTimeoutWarning) WithGroup(string) slog.Handler { return h }

func TestAFinishedTaskWinsOverASigtermAfterTheTimeout(t *testing.T) {
	// A select picks at random between ready cases, so one run in two would lose without the fix.
	for range 40 {
		shutdown, sigterm := context.WithCancel(context.Background())
		returned := make(chan struct{})
		// Run waits only once the task has returned and the SIGTERM has come.
		logger := slog.New(onTimeoutWarning{do: func() {
			<-returned
			// Lets Run's goroutine hand the outcome over.
			time.Sleep(10 * time.Millisecond)
			sigterm()
		}})
		ctx, timeout := newEnabledTimeout(t, shutdown, 0.01, logger)

		// A task whose outcome stands, as one that returns a FailTask error.
		err := timeout.Run(func() (bool, error) {
			<-ctx.Done()
			close(returned)
			return true, nil
		})

		require.NoError(t, err, "the outcome of a finished task stands over the SIGTERM")
		sigterm()
	}
}

func TestAStoppedTaskThatReturnsAValueSucceeds(t *testing.T) {
	started := make(chan struct{})
	b := testBundle{"test_dag": testDag{}}
	b["test_dag"].AddTaskWithName("task", func(ctx contexttest.Context) (int, error) {
		close(started)
		<-ctx.Done()
		return 42, nil
	})
	details := newStartupDetails("task")
	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	go func() {
		<-started
		sigterm()
	}()
	supervisor := &triggerSupervisor{}

	result := RunTask(shutdown, b, details, supervisor.comm(t), taskLogger(t))

	_, ok := result.(genmodels.SucceedTask)
	require.True(t, ok, "expected SucceedTask, got %#v", result)
	assert.Contains(t, supervisor.types(), "SetXCom:return_value")
}

func TestATypedNilPanicAfterTheTimeoutIsLogged(t *testing.T) {
	var seen []error
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{}},
		settings:   map[string]retry.Settings{"task": {Policy: recordingPolicy(&seen)}},
	}
	b.testBundle["test_dag"].AddTaskWithName("task", func(ctx contexttest.Context) error {
		<-ctx.Done()
		var nilURLError *url.Error
		panic(error(nilURLError))
	})
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = 0.05

	result := RunTask(
		context.Background(), b, details, (&triggerSupervisor{}).comm(t), socketLogger(),
	)

	_, ok := result.(genmodels.RetryTask)
	require.True(t, ok, "expected RetryTask, got %#v", result)
	require.Len(t, seen, 1)
	assert.ErrorIs(t, seen[0], sdk.TaskTimeout, "the panic after the timeout is only logged")
}

func TestATriggerTaskStoppedWhileItsTriggerIsInFlightSucceeds(t *testing.T) {
	triggerTestEnv(t, nil)
	var seen []error
	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	supervisor := &triggerSupervisor{onRequest: func(req map[string]any) {
		switch {
		case req["type"] == "TriggerDagRun":
			// The deadline passes while the trigger is in flight.
			time.Sleep(200 * time.Millisecond)
		case req["type"] == "SetXCom" && req["key"] == triggerRunIDXComKey:
			// Airflow stops the task before the push of the run id is answered.
			sigterm()
			time.Sleep(50 * time.Millisecond)
		}
	}}
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{"trigger": &bundle.TriggerTask{
			Spec: bundle.TriggerSpec{DagID: "downstream"},
		}}},
		settings: map[string]retry.Settings{"trigger": {Policy: recordingPolicy(&seen)}},
	}
	details := newStartupDetails("trigger")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = 0.05

	result := RunTask(shutdown, b, details, supervisor.comm(t), taskLogger(t))

	_, ok := result.(genmodels.SucceedTask)
	require.True(t, ok, "a retry would trigger a second run; got %#v", result)
	assert.Empty(t, seen)
}

func TestAStoppedTaskThatIgnoresItsContextStillReportsItsTimeout(t *testing.T) {
	saved := stoppedCleanup
	stoppedCleanup = 100 * time.Millisecond
	defer func() { stoppedCleanup = saved }()
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var seen []error
	b := policyBundle{
		testBundle: testBundle{"test_dag": testDag{}},
		settings:   map[string]retry.Settings{"task": {Policy: recordingPolicy(&seen)}},
	}
	b.testBundle["test_dag"].AddTaskWithName("task", func(contexttest.Context) error {
		close(started)
		<-release
		return nil
	})
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = 0.2
	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	go func() {
		<-started
		sigterm()
	}()
	results := make(chan any, 1)

	go func() {
		results <- RunTask(shutdown, b, details, (&triggerSupervisor{}).comm(t), taskLogger(t))
	}()

	select {
	case result := <-results:
		_, ok := result.(genmodels.RetryTask)
		require.True(t, ok, "expected RetryTask, got %#v", result)
		require.Len(t, seen, 1)
		assert.ErrorIs(t, seen[0], sdk.TaskTimeout)
	case <-time.After(5 * time.Second):
		t.Fatal("the timeout of a stopped task that never returns was not reported")
	}
}

func TestAnErrorReturnedAfterTheTimeoutIsLogged(t *testing.T) {
	b := testBundle{"test_dag": testDag{}}
	b["test_dag"].AddTaskWithName("task", func(ctx contexttest.Context) error {
		<-ctx.Done()
		return errors.New("could not cancel remote job 42")
	})
	details := newStartupDetails("task")
	details.TIContext.ShouldRetry = true
	details.TIContext.ExecutionTimeout = 0.05

	result := RunTask(
		context.Background(), b, details, (&triggerSupervisor{}).comm(t), taskLogger(t),
	)

	_, ok := result.(genmodels.RetryTask)
	require.True(t, ok, "expected RetryTask, got %#v", result)
	assert.Contains(t, loggedText(t), "could not cancel remote job 42")
}

// slowFinalStateLog is a log handler whose write of the record with message hold takes until the
// runtime logs that the task reached its timeout, or at most 300 ms, well past the test's deadline.
type slowFinalStateLog struct{ timeoutSignal }

func (h slowFinalStateLog) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == h.hold {
		select {
		case <-h.reached:
		case <-time.After(300 * time.Millisecond):
		}
		return nil
	}
	return h.timeoutSignal.Handle(ctx, r)
}

func (h slowFinalStateLog) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h slowFinalStateLog) WithGroup(string) slog.Handler { return h }

func TestATriggerTaskKeepsTheFinalStateItReadInTime(t *testing.T) {
	tests := map[string]struct {
		state   string
		logged  string
		succeed bool
	}{
		"a run that succeeded": {
			state: "success", logged: "DagRun finished with allowed state.", succeed: true,
		},
		"a run that failed": {state: "failed", logged: "DagRun finished with failed state."},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			triggerTestEnv(t, nil)
			var seen []error
			supervisor := &triggerSupervisor{states: []string{tt.state}}
			b := policyBundle{
				testBundle: testBundle{"test_dag": testDag{"trigger": &bundle.TriggerTask{
					Spec: bundle.TriggerSpec{DagID: "downstream", WaitForCompletion: true},
				}}},
				settings: map[string]retry.Settings{"trigger": {Policy: recordingPolicy(&seen)}},
			}
			details := newStartupDetails("trigger")
			details.TIContext.ShouldRetry = true
			details.TIContext.ExecutionTimeout = 0.05
			// Logging the final state takes past the deadline.
			logger := slog.New(slowFinalStateLog{newTimeoutSignal(tt.logged)})

			result := RunTask(context.Background(), b, details, supervisor.comm(t), logger)

			if tt.succeed {
				assert.IsType(
					t,
					genmodels.SucceedTask{},
					result,
					"a retry would trigger a second run",
				)
				assert.Empty(t, seen)
				return
			}
			require.Len(t, seen, 1)
			assert.NotErrorIs(t, seen[0], sdk.TaskTimeout)
			assert.ErrorContains(t, seen[0], "failed with failed state failed")
		})
	}
}
