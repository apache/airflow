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
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/sdk"
)

// TestServeSendsExecutionTimeoutEndToEnd pins that the runtime sends the supervisor the
// execution_timeout in ti_context before the task runs, and sends nothing when there is none or it is
// zero, which means no timeout.
func TestServeSendsExecutionTimeoutEndToEnd(t *testing.T) {
	setTimeout := func(seconds float64) []map[string]any {
		return []map[string]any{{"type": "SetExecutionTimeout", "timeout_seconds": seconds}}
	}
	tests := []struct {
		name         string
		fromContext  any
		wantRequests []map[string]any
	}{
		{name: "whole seconds", fromContext: 30, wantRequests: setTimeout(30)},
		{name: "fractional seconds", fromContext: 1.5, wantRequests: setTimeout(1.5)},
		{name: "zero", fromContext: 0},
		{name: "unset"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ran := false
			task, err := bundle.NewTaskFunction(func(contexttest.Context) error {
				ran = true
				return nil
			})
			require.NoError(t, err)
			tiContext := map[string]any{}
			if tt.fromContext != nil {
				tiContext["execution_timeout"] = tt.fromContext
			}

			requests, terminal := serveTask(t, "task", task, nil, tiContext, answerAll)

			assert.True(t, ran)
			assert.Equal(t, tt.wantRequests, requests)
			assert.Equal(t, "SucceedTask", terminal["type"])
		})
	}
}

// TestServeFailsWithoutRunningOnExecutionTimeoutEndToEnd pins that the task does not run, and
// nothing is sent to the supervisor, when its execution_timeout has already elapsed, as for a Python
// task, or is not a number.
func TestServeFailsWithoutRunningOnExecutionTimeoutEndToEnd(t *testing.T) {
	tests := []struct {
		name        string
		fromContext any
		wantReason  string
	}{
		{
			name:        "negative",
			fromContext: -5,
			wantReason:  "execution_timeout of -5 seconds has already elapsed",
		},
		{
			name:        "not a number",
			fromContext: "30",
			wantReason:  "ti_context.execution_timeout has unexpected wire shape string",
		},
	}
	for _, tt := range tests {
		for _, shouldRetry := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/should_retry=%t", tt.name, shouldRetry), func(t *testing.T) {
				ran := false
				task, err := bundle.NewTaskFunction(func(contexttest.Context) error {
					ran = true
					return nil
				})
				require.NoError(t, err)
				tiContext := map[string]any{
					"should_retry":      shouldRetry,
					"execution_timeout": tt.fromContext,
				}

				requests, terminal := serveTask(t, "task", task, nil, tiContext, answerAll)

				assert.False(t, ran, "the task must not run")
				assert.Empty(t, requests)
				if shouldRetry {
					assert.Equal(t, "RetryTask", terminal["type"])
					assert.NotContains(t, terminal, "retry_reason")
					assert.Contains(t, loggedText(t), tt.wantReason)
				} else {
					assert.Equal(t, "TaskState", terminal["type"])
					assert.Equal(t, "failed", terminal["state"])
				}
			})
		}
	}
}

// TestServeFailsWhenTheSupervisorRejectsExecutionTimeoutEndToEnd pins that the task does not run
// when the supervisor rejects SetExecutionTimeout.
func TestServeFailsWhenTheSupervisorRejectsExecutionTimeoutEndToEnd(t *testing.T) {
	for _, shouldRetry := range []bool{true, false} {
		t.Run(fmt.Sprintf("should_retry=%t", shouldRetry), func(t *testing.T) {
			ran := false
			task, err := bundle.NewTaskFunction(func(contexttest.Context) error {
				ran = true
				return nil
			})
			require.NoError(t, err)

			requests, terminal := serveTask(t, "task", task, nil, map[string]any{
				"execution_timeout": 30,
				"should_retry":      shouldRetry,
			}, func(map[string]any) map[string]any {
				return map[string]any{
					"type":   "ErrorResponse",
					"error":  "GENERIC_ERROR",
					"detail": map[string]any{"message": "boom"},
				}
			})

			assert.False(t, ran, "the task must not run")
			assert.Equal(t, []map[string]any{
				{"type": "SetExecutionTimeout", "timeout_seconds": float64(30)},
			}, requests)
			if shouldRetry {
				assert.Equal(t, "RetryTask", terminal["type"])
				assert.NotContains(t, terminal, "retry_reason")
				assert.Contains(t, loggedText(t), "GENERIC_ERROR")
			} else {
				assert.Equal(t, "TaskState", terminal["type"])
				assert.Equal(t, "failed", terminal["state"])
			}
		})
	}
}

// TestServeFailsATaskAtItsExecutionTimeoutEndToEnd pins that the runtime cancels the task's ctx at
// its execution_timeout with sdk.TaskTimeout as the cause, and fails the task with the timeout
// whatever the task returns after it. A value returned after the timeout is not pushed as an XCom.
func TestServeFailsATaskAtItsExecutionTimeoutEndToEnd(t *testing.T) {
	tests := []struct {
		name  string
		value string
		err   func(ctx contexttest.Context) error
	}{
		{
			name: "returns the ctx error",
			err:  func(ctx contexttest.Context) error { return ctx.Err() },
		},
		{
			name:  "returns a value",
			value: "too late",
			err:   func(contexttest.Context) error { return nil },
		},
	}
	for _, tt := range tests {
		for _, shouldRetry := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/should_retry=%t", tt.name, shouldRetry), func(t *testing.T) {
				causes := make(chan error, 1)
				task, err := bundle.NewTaskFunction(func(ctx contexttest.Context) (string, error) {
					<-ctx.Done()
					causes <- context.Cause(ctx)
					return tt.value, tt.err(ctx)
				})
				require.NoError(t, err)

				requests, terminal := serveTask(t, "task", task, nil, map[string]any{
					"execution_timeout": 0.05,
					"should_retry":      shouldRetry,
				}, answerAll)

				assert.ErrorIs(t, <-causes, sdk.TaskTimeout)
				assert.Equal(t, []map[string]any{
					{"type": "SetExecutionTimeout", "timeout_seconds": 0.05},
				}, requests)
				if shouldRetry {
					assert.Equal(t, "RetryTask", terminal["type"])
					assert.NotContains(t, terminal, "retry_reason")
					assert.Contains(t, loggedText(t), "task timed out after 0.05 seconds")
				} else {
					assert.Equal(t, "TaskState", terminal["type"])
					assert.Equal(t, "failed", terminal["state"])
				}
			})
		}
	}
}

// TestServeDoesNotTimeTheReturnValuePushEndToEnd pins that only the task function counts against
// the execution_timeout: a task that returns in time succeeds even when pushing its return value
// takes longer than the timeout.
func TestServeDoesNotTimeTheReturnValuePushEndToEnd(t *testing.T) {
	task, err := bundle.NewTaskFunction(func(contexttest.Context) (string, error) {
		return "done", nil
	})
	require.NoError(t, err)

	requests, terminal := serveTask(t, "task", task, nil, map[string]any{
		"execution_timeout": 0.05,
	}, func(request map[string]any) map[string]any {
		if request["type"] == "SetXCom" {
			time.Sleep(200 * time.Millisecond)
		}
		return nil
	})

	assert.Equal(t, "SucceedTask", terminal["type"])
	require.Len(t, requests, 2)
	assert.Equal(t, "SetExecutionTimeout", requests[0]["type"])
	assert.Equal(t, "SetXCom", requests[1]["type"])
	assert.Equal(t, "return_value", requests[1]["key"])
}

// TestServeRecoversAPanicUnderAnExecutionTimeoutEndToEnd pins that a task that panics while its
// execution_timeout runs fails, as it does without one, instead of crashing the runtime.
func TestServeRecoversAPanicUnderAnExecutionTimeoutEndToEnd(t *testing.T) {
	for _, shouldRetry := range []bool{true, false} {
		t.Run(fmt.Sprintf("should_retry=%t", shouldRetry), func(t *testing.T) {
			task, err := bundle.NewTaskFunction(func(contexttest.Context) error {
				panic("boom")
			})
			require.NoError(t, err)

			_, terminal := serveTask(t, "task", task, nil, map[string]any{
				"execution_timeout": 30,
				"should_retry":      shouldRetry,
			}, answerAll)

			if shouldRetry {
				assert.Equal(t, "RetryTask", terminal["type"])
				assert.NotContains(t, terminal, "retry_reason")
				assert.Contains(t, loggedText(t), "boom")
			} else {
				assert.Equal(t, "TaskState", terminal["type"])
				assert.Equal(t, "failed", terminal["state"])
			}
		})
	}
}

// newEnabledTimeout returns a timeout of seconds and the task's context it cancels, with a
// supervisor that accepts SetExecutionTimeout.
func newEnabledTimeout(
	t *testing.T,
	shutdown context.Context,
	seconds float64,
	logger *slog.Logger,
) (context.Context, bundle.ExecutionTimeout) {
	t.Helper()
	var responses bytes.Buffer
	require.NoError(t, writeFrame(&responses, encodeResponseFrame(t, 0, map[string]any{}, nil)))
	client := NewCoordinatorClient(
		NewCoordinatorComm(&responses, io.Discard, discardLogger()),
		testTIID,
	)
	ctx, cancel := context.WithCancelCause(shutdown)
	t.Cleanup(func() { cancel(nil) })
	timeout, err := resolveExecutionTimeout(shutdown, ctx, cancel, seconds, logger, client)
	require.NoError(t, err)
	return ctx, timeout
}

// TestRunTaskCancelsTheTaskContextWhenItReturns pins that the context the timeout derives for the
// task is cancelled once RunTask returns, even when the task finishes in time.
func TestRunTaskCancelsTheTaskContextWhenItReturns(t *testing.T) {
	var taskCtx context.Context
	b := buildBundle(t, func(r testBundle) {
		r.AddDag("test_dag").AddTaskWithName("task", func(ctx contexttest.Context) error {
			taskCtx = ctx
			return nil
		})
	})
	details := newStartupDetails("task")
	details.TIContext.ExecutionTimeout = 30
	var responses bytes.Buffer
	require.NoError(t, writeFrame(&responses, encodeResponseFrame(t, 0, map[string]any{}, nil)))
	comm := NewCoordinatorComm(&responses, io.Discard, discardLogger())

	result := RunTask(context.Background(), b, details, comm, discardLogger())

	assertSucceedTask(t, result)
	require.NotNil(t, taskCtx)
	assert.ErrorIs(t, taskCtx.Err(), context.Canceled)
}

// TestRunTaskKeepsTheTerminalStateTheLastFrame pins that a task which ignores its timeout and
// calls the client with its own ctx after the SIGTERM cannot send after the terminal frame. It
// calls SendFinal as Serve does, since reaching this point through Serve needs a real SIGTERM.
func TestRunTaskKeepsTheTerminalStateTheLastFrame(t *testing.T) {
	timedOut := make(chan struct{})
	callAgain := make(chan struct{})
	callErrs := make(chan error, 1)
	b := buildBundle(t, func(r testBundle) {
		r.AddDag("test_dag").AddTaskWithName("task", func(ctx contexttest.Context) error {
			<-ctx.Done()
			close(timedOut)
			<-callAgain
			_, err := ctx.Client().
				GetVariable(context.Background(), "go_sdk_after_terminal_only_key")
			callErrs <- err
			return nil
		})
	})
	details := newStartupDetails("task")
	details.TIContext.ExecutionTimeout = 0.05

	// Keep the reader open: at EOF the dispatcher would fail the call before it reaches the write.
	responses, supervisor := io.Pipe()
	defer supervisor.Close()
	reply := encodeResponseFrame(t, 0, map[string]any{}, nil)
	go func() { _ = writeFrame(supervisor, reply) }()
	var sent chunkWriter
	comm := NewCoordinatorComm(responses, &sent, discardLogger())

	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	go func() {
		<-timedOut
		sigterm()
	}()
	result := RunTask(shutdown, b, details, comm, discardLogger())
	require.NoError(t, comm.SendFinal(0, result))
	close(callAgain)

	select {
	case err := <-callErrs:
		assert.ErrorIs(t, err, ErrCommClosed)
	case <-time.After(2 * time.Second):
		t.Fatal("the task's call after the terminal frame was sent to the supervisor")
	}
	frames := sent.frames(t)
	require.Len(t, frames, 2)
	assert.Equal(t, "SetExecutionTimeout", rawToMap(t, frames[0].Body)["type"])
	terminal := rawToMap(t, frames[1].Body)
	assert.Equal(t, "TaskState", terminal["type"])
	assert.Equal(t, "failed", terminal["state"])
}

// TestEnabledExecutionTimeoutReportsAtTheSupervisorStop pins that the runtime waits for a task that
// ignores its ctx after the timeout until the supervisor's SIGTERM, and then reports the timeout
// without waiting for the task any longer.
func TestEnabledExecutionTimeoutReportsAtTheSupervisorStop(t *testing.T) {
	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	release := make(chan struct{})
	defer close(release)
	_, timeout := newEnabledTimeout(t, shutdown, 0.01, discardLogger())
	errs := make(chan error, 1)
	go func() {
		errs <- timeout.Run(func() (bool, error) { <-release; return false, nil })
	}()

	select {
	case <-errs:
		t.Fatal("the timeout was reported before the supervisor's SIGTERM")
	case <-time.After(100 * time.Millisecond):
	}
	sigterm()

	select {
	case err := <-errs:
		assert.ErrorIs(t, err, sdk.TaskTimeout)
		assert.EqualError(t, err, "task timed out after 0.01 seconds")
	case <-time.After(5 * time.Second):
		t.Fatal("the runtime kept waiting for the task after the supervisor's SIGTERM")
	}
}

// TestEnabledExecutionTimeoutKeepsTheOutcomeOnAStopBeforeTheTimeout pins that a SIGTERM before the
// timeout is not reported as a timeout: the runtime waits for the task and keeps its outcome.
func TestEnabledExecutionTimeoutKeepsTheOutcomeOnAStopBeforeTheTimeout(t *testing.T) {
	shutdown, sigterm := context.WithCancel(context.Background())
	ctx, timeout := newEnabledTimeout(t, shutdown, 3600, discardLogger())
	// Run sends SetExecutionTimeout on shutdown first, so the SIGTERM must come after the task starts.
	started := make(chan struct{})
	causes := make(chan error, 1)
	// The task cannot return before the test closes cleanedUp, so the runtime sees the cancelled
	// ctx first and takes the branch that waits for the task.
	cleanedUp := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		errs <- timeout.Run(func() (bool, error) {
			close(started)
			<-ctx.Done()
			causes <- context.Cause(ctx)
			<-cleanedUp
			return false, nil
		})
	}()

	<-started
	sigterm()
	assert.ErrorIs(t, <-causes, context.Canceled)
	close(cleanedUp)

	select {
	case err := <-errs:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the runtime did not return after the task")
	}
}

func panicWithBoom() (bool, error) { panic("boom") }

// TestEnabledExecutionTimeoutRaisesAPanicInTheCaller pins that a panic in the task function, which
// Run calls in another goroutine, reaches the caller with the stack where it happened.
func TestEnabledExecutionTimeoutRaisesAPanicInTheCaller(t *testing.T) {
	_, timeout := newEnabledTimeout(t, context.Background(), 3600, discardLogger())
	defer func() {
		p, ok := recover().(*taskPanic)
		require.True(t, ok, "Run did not raise the task's panic")
		assert.Equal(t, "boom", p.value)
		assert.Contains(t, string(p.stack), "panicWithBoom")
	}()
	_ = timeout.Run(panicWithBoom)
	t.Fatal("Run returned after the task panicked")
}

// TestEnabledExecutionTimeoutLogsAPanicAfterTheTimeout pins that a panic in the task function once
// the task has timed out is logged, and the task still fails as timed out.
func TestEnabledExecutionTimeoutLogsAPanicAfterTheTimeout(t *testing.T) {
	var logs bytes.Buffer
	ctx, timeout := newEnabledTimeout(
		t, context.Background(), 0.01, slog.New(slog.NewJSONHandler(&logs, nil)),
	)

	err := timeout.Run(func() (bool, error) {
		<-ctx.Done()
		return panicWithBoom()
	})

	assert.ErrorIs(t, err, sdk.TaskTimeout)
	var panics []map[string]any
	for line := range bytes.Lines(logs.Bytes()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal(line, &record))
		if record["level"] == "ERROR" {
			panics = append(panics, record)
		}
	}
	require.Len(t, panics, 1)
	assert.Equal(t, "Task panicked after its execution_timeout", panics[0]["msg"])
	assert.Equal(t, "boom", panics[0]["error"])
	assert.Contains(t, panics[0]["stack"], "panicWithBoom")
}

// lineWriter sends each record that a slog handler writes, so a test can wait for it.
type lineWriter chan []byte

func (w lineWriter) Write(p []byte) (int, error) {
	w <- bytes.Clone(p)
	return len(p), nil
}

// TestEnabledExecutionTimeoutLogsAPanicAfterTheSupervisorStop pins that a panic in the task
// function is logged even when it comes after Run has returned at the supervisor's SIGTERM.
func TestEnabledExecutionTimeoutLogsAPanicAfterTheSupervisorStop(t *testing.T) {
	shutdown, sigterm := context.WithCancel(context.Background())
	defer sigterm()
	lines := make(lineWriter, 4)
	ctx, timeout := newEnabledTimeout(t, shutdown, 0.01, slog.New(slog.NewJSONHandler(lines, nil)))
	release := make(chan struct{})
	errs := make(chan error, 1)
	go func() {
		errs <- timeout.Run(func() (bool, error) {
			<-ctx.Done()
			<-release
			return panicWithBoom()
		})
	}()

	nextRecord := func() map[string]any {
		t.Helper()
		select {
		case line := <-lines:
			var record map[string]any
			require.NoError(t, json.Unmarshal(line, &record))
			return record
		case <-time.After(5 * time.Second):
			t.Fatal("no log record")
			return nil
		}
	}
	// Run logs the timeout before it waits for the task or the SIGTERM.
	require.Equal(t, "WARN", nextRecord()["level"])
	sigterm()
	require.ErrorIs(t, <-errs, sdk.TaskTimeout)
	close(release)

	record := nextRecord()
	assert.Equal(t, "Task panicked after its execution_timeout", record["msg"])
	assert.Equal(t, "boom", record["error"])
	assert.Contains(t, record["stack"], "panicWithBoom")
}

func TestSecondsToDuration(t *testing.T) {
	tests := []struct {
		name    string
		seconds float64
		want    time.Duration
	}{
		{name: "fractional seconds", seconds: 1.5, want: 1500 * time.Millisecond},
		{name: "past the longest duration", seconds: 1e300, want: time.Duration(math.MaxInt64)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, secondsToDuration(tt.seconds))
		})
	}
}

// TestTimeoutClockStopReadsTheDeadlineWhenTheTimerIsLate pins that stop reports a deadline that has
// passed even though the timer's func has not run, as after the process was frozen.
func TestTimeoutClockStopReadsTheDeadlineWhenTheTimerIsLate(t *testing.T) {
	expired := false
	clock := &timeoutClock{expiredC: make(chan struct{})}
	clock.start(time.Hour, func() { expired = true })
	clock.mu.Lock()
	clock.deadline = time.Now().Add(-time.Second)
	clock.mu.Unlock()

	assert.False(t, clock.stop(), "the deadline has passed")
	assert.True(t, expired, "the timeout is applied, as the timer would have")
	select {
	case <-clock.expiredC:
	default:
		t.Fatal("the clock does not say it expired")
	}
	assert.False(t, clock.stop())
}
