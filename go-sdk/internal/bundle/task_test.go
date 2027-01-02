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

package bundle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/suite"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/logging"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

type TaskSuite struct {
	suite.Suite
}

type taskTestClient struct {
	sdk.Client
}

func withTaskClient(ctx context.Context) context.Context {
	return context.WithValue(ctx, sdkcontext.SdkClientContextKey, sdk.Client(&taskTestClient{}))
}

func init() { binding.RegisterTaskContext(contexttest.New) }

func TestTaskSuite(t *testing.T) {
	suite.Run(t, &TaskSuite{})
}

type taskError struct{}

func (*taskError) Error() string { return "task error" }

type errno int

func (errno) Error() string { return "errno" }

type codedError interface {
	error
	Code() int
}

func (s *TaskSuite) TestReturnValidation() {
	cases := map[string]struct {
		fn          any
		errContains string
	}{
		"no-ret-values": {
			func(contexttest.Context) {},
			`func\d+ has 0 return values, must be`,
		},
		"too-many-ret-values": {
			func(contexttest.Context) (a, b, c int) { return },
			`func\d+ has 3 return values, must be`,
		},
		"invalid-ret": {
			func(contexttest.Context) (c chan int) { return },
			`func\d+ last return value to return error but found chan`,
		},
		"pointer-error-ret": {
			func(contexttest.Context) (int, *taskError) { return 0, nil },
			`func\d+ must declare its last result as error, not \*bundle\.taskError$`,
		},
		"value-error-ret": {
			func(contexttest.Context) errno { return 0 },
			`func\d+ must declare its last result as error, not bundle\.errno$`,
		},
		"interface-error-ret": {
			func(contexttest.Context) (int, codedError) { return 0, nil },
			`func\d+ must declare its last result as error, not bundle\.codedError$`,
		},
	}

	for name, tt := range cases {
		s.Run(name, func() {
			_, err := NewTaskFunction(tt.fn)
			if s.Assert().Error(err) {
				s.Assert().Regexp(tt.errContains, err.Error())
			}
		})
	}
}

func (s *TaskSuite) TestRejectsNonFunc() {
	cases := map[string]struct {
		fn      any
		wantErr string
	}{
		"int":     {3, "expected a func as input but was int"},
		"nil":     {nil, "expected a func as input but was invalid"},
		"pointer": {new(int), "expected a func as input but was ptr"},
	}

	for name, tt := range cases {
		s.Run(name, func() {
			_, err := NewTaskFunction(tt.fn)
			s.Assert().EqualError(err, tt.wantErr)
		})
	}
}

// probeKey is an unexported context key used to confirm the live task context
// (not a freshly built one) backs the airflow.Context a task receives.
type probeKeyType struct{}

var probeKey probeKeyType

func (s *TaskSuite) TestExecuteBindsAirflowContext() {
	mapIndex := 3
	ti := sdk.TaskInstance{
		DagID:     "dag1",
		RunID:     "run1",
		TaskID:    "task1",
		MapIndex:  &mapIndex,
		TryNumber: 2,
	}
	dagRun := sdk.DagRun{DagID: "dag1", RunID: "run1"}

	var got contexttest.Context
	task, err := NewTaskFunction(func(actx contexttest.Context) error {
		got = actx
		return nil
	})
	s.Require().NoError(err)

	ctx := context.WithValue(
		withTaskClient(context.Background()),
		sdkcontext.RuntimeContextKey,
		sdk.NewTIRunContext(context.Background(), ti, dagRun),
	)
	ctx = context.WithValue(ctx, probeKey, "probe-value")
	logger := slog.New(logging.NewTeeLogger())
	s.Require().NoError(task.Execute(ctx, logger, nil, NoExecutionTimeout))

	s.Same(logger, got.Logger())
	s.Equal(ctx.Value(sdkcontext.SdkClientContextKey), got.Client())
	s.Equal(ti, got.TaskInstance())
	s.Equal(dagRun, got.DagRun())
	s.Equal(
		"probe-value",
		got.Value(probeKey),
		"the Context must be backed by the one passed to Execute",
	)
}

func (s *TaskSuite) TestExecuteBindsDataParameters() {
	var gotCountry string
	var gotMeta map[string]any
	task, err := NewTaskFunction(
		func(actx contexttest.Context, country string, meta map[string]any) error {
			gotCountry = country
			gotMeta = meta
			return nil
		},
	)
	s.Require().NoError(err)

	err = task.Execute(
		withTaskClient(context.Background()),
		slog.New(logging.NewTeeLogger()),
		[]binding.Arg{
			binding.LiteralArg{Value: "uk"},
			binding.LiteralArg{Value: map[string]any{"k": "v"}},
		},
		NoExecutionTimeout,
	)
	s.Require().NoError(err)
	s.Equal("uk", gotCountry)
	s.Equal(map[string]any{"k": "v"}, gotMeta)
}

func (s *TaskSuite) TestExecuteWithoutSpecFailsForDataParameters() {
	task, err := NewTaskFunction(
		func(actx contexttest.Context, country string) error { return nil },
	)
	s.Require().NoError(err)

	err = task.Execute(
		withTaskClient(context.Background()),
		slog.New(logging.NewTeeLogger()),
		nil,
		NoExecutionTimeout,
	)
	if s.Assert().Error(err) {
		s.Contains(err.Error(), "argument count mismatch")
	}
}

func (s *TaskSuite) TestExecuteArityMismatch() {
	task, err := NewTaskFunction(
		func(actx contexttest.Context, country string) error { return nil },
	)
	s.Require().NoError(err)

	err = task.Execute(
		withTaskClient(context.Background()),
		slog.New(logging.NewTeeLogger()),
		[]binding.Arg{
			binding.LiteralArg{Value: "uk"},
			binding.LiteralArg{Value: "de"},
		},
		NoExecutionTimeout,
	)
	if s.Assert().Error(err) {
		s.Contains(err.Error(), "argument count mismatch")
		s.Contains(err.Error(), "passes 2 positional argument(s)")
	}
}

func (s *TaskSuite) TestExecuteRequiresCoordinatorClient() {
	task, err := NewTaskFunction(func(contexttest.Context) error { return nil })
	s.Require().NoError(err)

	err = task.Execute(
		context.Background(),
		slog.New(logging.NewTeeLogger()),
		nil,
		NoExecutionTimeout,
	)
	if s.Assert().Error(err) {
		s.Contains(err.Error(), "coordinator SDK client is missing")
	}
}

// recordingClient records each XCom that a task pushes and keeps the last value of each key.
// PushXCom fails for the call whose record equals failOn. Its skip method stands in for the
// function that the runtime passes through WithSkipDownstreamTasks. skip records each call in the
// same list as the XComs, so that the tests see the order of the calls. It returns skipErr.
type recordingClient struct {
	sdk.Client
	calls   []string
	values  map[string]any
	failOn  string
	skipErr error
}

func (c *recordingClient) PushXCom(
	_ context.Context,
	ti sdk.TaskInstance,
	key string,
	value any,
) error {
	call := fmt.Sprintf("PushXCom %s %s %v", ti.TaskID, key, value)
	c.calls = append(c.calls, call)
	if c.values == nil {
		c.values = map[string]any{}
	}
	c.values[key] = value
	if call == c.failOn {
		return errors.New("xcom refused")
	}
	return nil
}

func (c *recordingClient) GetXCom(
	_ context.Context,
	_, _, taskID string,
	_ *int,
	key string,
	_ any,
) (any, error) {
	c.calls = append(c.calls, fmt.Sprintf("GetXCom %s %s", taskID, key))
	return "upstream", nil
}

func (c *recordingClient) skip(_ context.Context, taskIDs []string) error {
	c.calls = append(c.calls, fmt.Sprintf("SkipDownstreamTasks %v", taskIDs))
	return c.skipErr
}

// runTask runs task as the task instance decide of dag1 with client. When ti is false, the
// context has no task instance. When canSkip is false, the context has no function to skip
// tasks with.
func runTask(task Task, client *recordingClient, ti, canSkip bool) error {
	return runTaskWithTimeout(task, client, ti, canSkip, nil, NoExecutionTimeout)
}

// runTaskWithTimeout is runTask with args and an execution timeout.
func runTaskWithTimeout(
	task Task,
	client *recordingClient,
	ti, canSkip bool,
	args []binding.Arg,
	timeout ExecutionTimeout,
) error {
	ctx := context.WithValue(
		context.Background(),
		sdkcontext.SdkClientContextKey,
		sdk.Client(client),
	)
	if ti {
		ctx = context.WithValue(ctx, sdkcontext.RuntimeContextKey, sdk.NewTIRunContext(
			context.Background(),
			sdk.TaskInstance{DagID: "dag1", RunID: "run1", TaskID: "decide"},
			sdk.DagRun{DagID: "dag1", RunID: "run1"},
		))
	}
	if canSkip {
		ctx = WithSkipDownstreamTasks(ctx, client.skip)
	}
	return task.Execute(ctx, slog.New(logging.NewTeeLogger()), args, timeout)
}

// recordingTimeout records where Run starts and ends in the client's calls.
type recordingTimeout struct {
	client *recordingClient
}

func (recordingTimeout) StopTiming() bool { return true }

func (recordingTimeout) ResumeTiming() {}

func (r recordingTimeout) Run(fn func() (bool, error)) error {
	r.client.calls = append(r.client.calls, "timeout starts")
	fn()
	r.client.calls = append(r.client.calls, "timeout ends")
	return nil
}

// TestExecuteTimesOnlyTheTaskFunction pins that Execute resolves the arguments before Run and
// pushes the return value and skips downstream tasks after it.
func (s *TaskSuite) TestExecuteTimesOnlyTheTaskFunction() {
	client := &recordingClient{}
	task, err := NewPositionalBranchFunction(
		func(_ contexttest.Context, upstream string) (bool, error) {
			client.calls = append(client.calls, "fn "+upstream)
			return false, nil
		},
		func(any) (any, []string, error) { return "chosen", []string{"load"}, nil },
	)
	s.Require().NoError(err)

	s.Require().NoError(runTaskWithTimeout(
		task,
		client,
		true,
		true,
		[]binding.Arg{binding.XComArg{Kind: "xcom", Name: "upstream", TaskID: "extract"}},
		recordingTimeout{client: client},
	))

	s.Equal([]string{
		"GetXCom extract return_value",
		"timeout starts",
		"fn upstream",
		"timeout ends",
		"PushXCom decide return_value chosen",
		"PushXCom decide skipmixin_key map[skipped:[load]]",
		"SkipDownstreamTasks [load]",
	}, client.calls)
}

// When the execution timeout cannot apply, the task function does not run and nothing is pushed.
func (s *TaskSuite) TestExecuteDoesNotRunTheTaskFunctionWhenTheTimeoutFails() {
	ran := false
	task, err := NewTaskFunction(func(contexttest.Context) (string, error) {
		ran = true
		return "done", nil
	})
	s.Require().NoError(err)
	client := &recordingClient{}

	err = runTaskWithTimeout(task, client, true, false, nil, failingTimeout{})

	s.EqualError(err, "supervisor refused")
	s.False(ran)
	s.Empty(client.calls)
}

type failingTimeout struct{}

func (failingTimeout) StopTiming() bool { return true }

func (failingTimeout) ResumeTiming() {}

func (failingTimeout) Run(func() (bool, error)) error { return errors.New("supervisor refused") }

// The task pushes the value that decide returns, not the result of fn.
func (s *TaskSuite) TestBranchFunctionPushesTheValueAndSkipsTheTasksThatDecideReturns() {
	var got any
	task, err := NewPositionalBranchFunction(
		func(contexttest.Context) (bool, error) { return true, nil },
		func(result any) (any, []string, error) {
			got = result
			return "chosen", []string{"load", "report"}, nil
		},
	)
	s.Require().NoError(err)

	client := &recordingClient{}
	s.Require().NoError(runTask(task, client, true, true))

	s.Equal(true, got)
	s.Equal([]string{
		"PushXCom decide return_value chosen",
		"PushXCom decide skipmixin_key map[skipped:[load report]]",
		"SkipDownstreamTasks [load report]",
	}, client.calls)
}

// The decider's choice is pushed even when it is nil, which stores null.
func (s *TaskSuite) TestBranchFunctionPushesANilPointer() {
	task, err := NewPositionalBranchFunction(
		func(contexttest.Context) (bool, error) { return true, nil },
		func(any) (any, []string, error) { return (*int)(nil), []string{"load"}, nil },
	)
	s.Require().NoError(err)

	client := &recordingClient{}
	s.Require().NoError(runTask(task, client, true, true))

	s.Equal([]string{
		"PushXCom decide return_value <nil>",
		"PushXCom decide skipmixin_key map[skipped:[load]]",
		"SkipDownstreamTasks [load]",
	}, client.calls)
}

func (s *TaskSuite) TestBranchFunctionWithNothingToSkip() {
	for name, skipped := range map[string][]string{"nil": nil, "empty": {}} {
		s.Run(name, func() {
			task, err := NewPositionalBranchFunction(
				func(contexttest.Context) (bool, error) { return true, nil },
				func(result any) (any, []string, error) { return result, skipped, nil },
			)
			s.Require().NoError(err)

			client := &recordingClient{}
			s.Require().NoError(runTask(task, client, true, true))

			s.Equal([]string{"PushXCom decide return_value true"}, client.calls)
		})
	}
}

// A try whose fn fails pushes no XCom and skips nothing, whether fn returns an error or panics.
func (s *TaskSuite) TestBranchFunctionThatFailsPushesAndSkipsNothing() {
	cases := map[string]func(contexttest.Context) (bool, error){
		"error": func(contexttest.Context) (bool, error) { return false, errors.New("no table") },
		"panic": func(contexttest.Context) (bool, error) { panic("no table") },
	}
	for name, fn := range cases {
		s.Run(name, func() {
			called := false
			task, err := NewPositionalBranchFunction(fn, func(result any) (any, []string, error) {
				called = true
				return result, []string{"load"}, nil
			})
			s.Require().NoError(err)

			client := &recordingClient{}
			func() {
				defer func() { _ = recover() }()
				s.Error(runTask(task, client, true, true))
			}()

			s.False(called)
			s.Empty(client.calls)
		})
	}
}

func (s *TaskSuite) TestBranchFunctionFailsWhenDecideReturnsAnError() {
	task, err := NewPositionalBranchFunction(
		func(contexttest.Context) (bool, error) { return true, nil },
		func(any) (any, []string, error) {
			return "chosen", []string{"load"}, errors.New("not one of the cases")
		},
	)
	s.Require().NoError(err)

	client := &recordingClient{}
	s.EqualError(runTask(task, client, true, true), "not one of the cases")
	s.Empty(client.calls)
}

func (s *TaskSuite) TestBranchFunctionFailsWhenItCannotPushTheValue() {
	task, err := NewPositionalBranchFunction(
		func(contexttest.Context) (bool, error) { return true, nil },
		func(any) (any, []string, error) { return "chosen", []string{"load"}, nil },
	)
	s.Require().NoError(err)

	client := &recordingClient{failOn: "PushXCom decide return_value chosen"}
	s.EqualError(
		runTask(task, client, true, true),
		"setting the return value XCom: xcom refused",
	)
	s.Equal([]string{"PushXCom decide return_value chosen"}, client.calls)
}

func (s *TaskSuite) TestBranchFunctionFailsWhenItCannotSkip() {
	cases := map[string]struct {
		client    *recordingClient
		withTI    bool
		canSkip   bool
		wantErr   string
		wantRun   bool
		wantCalls []string
	}{
		"runtime cannot skip": {
			client:  &recordingClient{},
			withTI:  true,
			wantErr: "the task runtime cannot skip downstream tasks",
		},
		"no task instance": {
			client:  &recordingClient{},
			canSkip: true,
			wantErr: "task runtime context is missing",
		},
		"recording the skipped tasks fails": {
			client: &recordingClient{
				failOn: "PushXCom decide skipmixin_key map[skipped:[load]]",
			},
			withTI:  true,
			canSkip: true,
			wantErr: "recording the skipped tasks in the skipmixin_key XCom: xcom refused",
			wantRun: true,
			wantCalls: []string{
				"PushXCom decide return_value false",
				"PushXCom decide skipmixin_key map[skipped:[load]]",
			},
		},
		"skip fails": {
			client:  &recordingClient{skipErr: errors.New("supervisor refused")},
			withTI:  true,
			canSkip: true,
			wantErr: `skipping the downstream tasks ["load"]: supervisor refused`,
			wantRun: true,
			wantCalls: []string{
				"PushXCom decide return_value false",
				"PushXCom decide skipmixin_key map[skipped:[load]]",
				"SkipDownstreamTasks [load]",
			},
		},
	}
	for name, tt := range cases {
		s.Run(name, func() {
			ran := false
			task, err := NewPositionalBranchFunction(
				func(contexttest.Context) (bool, error) {
					ran = true
					return false, nil
				},
				func(result any) (any, []string, error) { return result, []string{"load"}, nil },
			)
			s.Require().NoError(err)

			s.EqualError(runTask(task, tt.client, tt.withTI, tt.canSkip), tt.wantErr)
			s.Equal(tt.wantRun, ran, "whether fn ran")
			s.Equal(tt.wantCalls, tt.client.calls)
		})
	}
}

func (s *TaskSuite) TestPushesTheReturnValue() {
	task, err := NewTaskFunction(func(contexttest.Context) (int, error) { return 7, nil })
	s.Require().NoError(err)

	client := &recordingClient{}
	s.Require().NoError(runTask(task, client, true, false))

	s.Equal([]string{"PushXCom decide return_value 7"}, client.calls)
}

// A function that declares a result pushes it even when it is nil, which stores null.
func (s *TaskSuite) TestPushesANilResult() {
	cases := map[string]any{
		"nil pointer":   func(contexttest.Context) (*int, error) { return nil, nil },
		"nil interface": func(contexttest.Context) (any, error) { return nil, nil },
	}
	for name, fn := range cases {
		s.Run(name, func() {
			task, err := NewTaskFunction(fn)
			s.Require().NoError(err)

			client := &recordingClient{}
			s.Require().NoError(runTask(task, client, true, false))

			s.Equal([]string{"PushXCom decide return_value <nil>"}, client.calls)
		})
	}
}

// A nil slice or map result is Go's empty one, so it pushes an empty list or mapping, not null.
func (s *TaskSuite) TestPushesANilCollectionResultAsEmpty() {
	cases := map[string]struct {
		fn   any
		want any
	}{
		"nil slice": {
			fn:   func(contexttest.Context) ([]string, error) { return nil, nil },
			want: []string{},
		},
		"nil map": {
			fn:   func(contexttest.Context) (map[string]int, error) { return nil, nil },
			want: map[string]int{},
		},
	}
	for name, tt := range cases {
		s.Run(name, func() {
			task, err := NewTaskFunction(tt.fn)
			s.Require().NoError(err)

			client := &recordingClient{}
			s.Require().NoError(runTask(task, client, true, false))

			// %v prints a nil and an empty slice alike, so the value itself is compared.
			s.Equal(tt.want, client.values[sdk.XComReturnValueKey])
		})
	}
}

// textIDs writes itself with MarshalText, and writes a nil value differently from an empty one.
type textIDs []int

func (ids textIDs) MarshalText() ([]byte, error) {
	if ids == nil {
		return []byte("none"), nil
	}
	return fmt.Appendf(nil, "%d ids", len(ids)), nil
}

// A type with its own MarshalJSON or MarshalText decides how its nil value is written, so it is
// pushed as it is.
func (s *TaskSuite) TestPushesANilMarshalerResultUnchanged() {
	tests := map[string]struct {
		fn   any
		want any
	}{
		"MarshalJSON": {
			fn:   func(contexttest.Context) (json.RawMessage, error) { return nil, nil },
			want: json.RawMessage(nil),
		},
		"MarshalText": {
			fn:   func(contexttest.Context) (textIDs, error) { return nil, nil },
			want: textIDs(nil),
		},
	}

	for name, tt := range tests {
		s.Run(name, func() {
			task, err := NewTaskFunction(tt.fn)
			s.Require().NoError(err)

			client := &recordingClient{}
			s.Require().NoError(runTask(task, client, true, false))

			s.Equal(tt.want, client.values[sdk.XComReturnValueKey])
		})
	}
}

// A function that returns only an error has no result, so it pushes nothing.
func (s *TaskSuite) TestErrorOnlyFunctionPushesNothing() {
	task, err := NewTaskFunction(func(contexttest.Context) error { return nil })
	s.Require().NoError(err)

	client := &recordingClient{}
	s.Require().NoError(runTask(task, client, true, false))

	s.Empty(client.calls)
}

func (s *TaskSuite) TestFailsWhenItCannotPushTheReturnValue() {
	cases := map[string]struct {
		client  *recordingClient
		withTI  bool
		wantErr string
	}{
		"push fails": {
			client:  &recordingClient{failOn: "PushXCom decide return_value 7"},
			withTI:  true,
			wantErr: "setting the return value XCom: xcom refused",
		},
		"no task instance": {
			client:  &recordingClient{},
			wantErr: "setting the return value XCom: task runtime context is missing",
		},
	}
	for name, tt := range cases {
		s.Run(name, func() {
			task, err := NewTaskFunction(func(contexttest.Context) (int, error) { return 7, nil })
			s.Require().NoError(err)

			s.EqualError(runTask(task, tt.client, tt.withTI, false), tt.wantErr)
		})
	}
}

func (s *TaskSuite) TestFailedTaskPushesNoReturnValue() {
	task, err := NewTaskFunction(
		func(contexttest.Context) (int, error) { return 0, errors.New("no table") },
	)
	s.Require().NoError(err)

	client := &recordingClient{}
	s.EqualError(runTask(task, client, true, false), "no table")
	s.Empty(client.calls)
}
