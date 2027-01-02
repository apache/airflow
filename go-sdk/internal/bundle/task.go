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
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"

	"github.com/apache/airflow/go-sdk/internal/retry"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// Task is one registered task that the coordinator runtime can execute. Bundle
// authors do not implement this directly. airflow.TaskHandler, airflow.DagRef.Task,
// airflow.DagRef.If and airflow.DagRef.Switch wrap a plain Go function into a Task.
type Task interface {
	Execute(
		ctx context.Context,
		logger *slog.Logger,
		args []binding.Arg,
		timeout ExecutionTimeout,
	) error
}

// ExecutionTimeout runs the task function under the task's execution_timeout. As in the Python
// task runner, only the task function counts against the timeout: resolving its arguments,
// pushing its return value and skipping downstream tasks do not.
type ExecutionTimeout interface {
	// Run calls fn, which returns whether its own outcome stands over a timeout and the error it
	// ended with. Run returns an error wrapping sdk.TaskTimeout when fn runs past the timeout,
	// unless its outcome stands, or the error that kept it from applying the timeout, in which case
	// fn does not run.
	Run(fn func() (stands bool, err error)) error
	// StopTiming stops timing the task, so the timeout no longer applies from here, and reports
	// false when it has already passed. A TriggerDagRun task calls it before its trigger, which
	// Python sends after its timer has stopped.
	StopTiming() bool
	// ResumeTiming times the task again against the deadline it started with.
	ResumeTiming()
}

// NoExecutionTimeout runs the task function without a timeout.
var NoExecutionTimeout ExecutionTimeout = noExecutionTimeout{}

type noExecutionTimeout struct{}

func (noExecutionTimeout) StopTiming() bool { return true }

func (noExecutionTimeout) ResumeTiming() {}

func (noExecutionTimeout) Run(fn func() (bool, error)) error {
	fn()
	return nil
}

// Bundle looks up a registered task by dag_id and task_id. The coordinator
// runtime uses Bundle to find the task the supervisor asked for.
type Bundle interface {
	LookupTask(dagID, taskID string) (Task, bool)
}

// TaskHandlerInfo identifies a registered task handler by its dag_id and task_id.
type TaskHandlerInfo struct {
	DagID  string
	TaskID string
}

// EnumerableBundle lists the registered task handlers in registration order.
// DumpAirflowMetadata in pkg/execution builds the --airflow-metadata manifest
// from that list, which is how airflow-go-pack reads a bundle's Dag and task ids
// without running a task.
type EnumerableBundle interface {
	ListTaskHandlers() []TaskHandlerInfo
}

// SerializedDag is one Dag from airflow.Dag, serialized for the Dag processor. Data is nil when
// Err is set.
type SerializedDag struct {
	DagID string
	Data  map[string]any
	Err   error
}

// DagSerializer serializes the Dags from airflow.Dag that a bundle registered, in registration
// order.
type DagSerializer interface {
	SerializeDags(fileloc, relativeFileloc string) []SerializedDag
}

// DagSourceLister reports the source file that declared each Dag of a bundle, by dag_id.
type DagSourceLister interface {
	ListDagSourceFiles() map[string]string
}

type taskFunction struct {
	RetryCarrier

	fn       reflect.Value
	fullName string
	plan     *binding.Plan
	// decide is nil unless the task comes from NewPositionalBranchFunction.
	decide DecideFunc
}

var _ Task = (*taskFunction)(nil)

// NewTaskFunction validates and wraps a Go function as a Task.
func NewTaskFunction(fn any) (Task, error) { return newTaskFunction(fn, binding.Analyze, nil) }

// NewPositionalTaskFunction is like NewTaskFunction, but the Task binds each argument to one
// parameter, in order, as binding.AnalyzePositional describes.
func NewPositionalTaskFunction(fn any) (Task, error) {
	return newTaskFunction(fn, binding.AnalyzePositional, nil)
}

// DecideFunc takes the result of the function of a task from NewPositionalBranchFunction. It
// returns value, which the task pushes as its return_value XCom, and the task_ids of the tasks to
// skip. value is always pushed: a nil pointer or nil interface stores null, and a nil slice or map
// is pushed as an empty one unless it has its own MarshalJSON or MarshalText method. A non-nil error
// fails the task.
type DecideFunc func(result any) (value any, skipped []string, err error)

// NewPositionalBranchFunction is like NewPositionalTaskFunction, but the Task also skips tasks
// that are downstream of it. fn must return a result and an error. Before fn runs, Execute checks
// that the runtime can skip tasks. When fn returns a nil error, Execute passes the result to
// decide and pushes the value that decide returns. If decide also returns task_ids, Execute
// records them in the skipmixin_key XCom of the task and skips those tasks. When fn or decide
// returns an error, the task fails without pushing an XCom.
func NewPositionalBranchFunction(fn any, decide DecideFunc) (Task, error) {
	return newTaskFunction(fn, binding.AnalyzePositional, decide)
}

func newTaskFunction(
	fn any,
	analyze func(fnType reflect.Type, fnName string) (*binding.Plan, error),
	decide DecideFunc,
) (Task, error) {
	// The kind comes first: Value.Pointer panics on an int, and Value.Type on an untyped nil.
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func {
		return nil, fmt.Errorf("expected a func as input but was %s", v.Kind())
	}
	f := &taskFunction{
		fn:       v,
		fullName: runtime.FuncForPC(v.Pointer()).Name(),
		decide:   decide,
	}
	if err := f.validateFn(v.Type(), analyze); err != nil {
		return nil, err
	}
	return f, nil
}

// Execute binds the supplied TaskFlow arguments and runs the task.
func (f *taskFunction) Execute(
	ctx context.Context,
	logger *slog.Logger,
	args []binding.Arg,
	timeout ExecutionTimeout,
) error {
	sdkClient, err := clientFrom(ctx)
	if err != nil {
		return err
	}
	var branch *branchRun
	if f.decide != nil {
		if branch, err = startBranch(ctx); err != nil {
			return err
		}
	}
	reflectArgs, err := f.plan.Resolve(ctx, logger, sdkClient, args)
	if err != nil {
		return err
	}
	slog.Debug("Attempting to call fn", "fn", f.fn, "args", reflectArgs)
	var retValues []reflect.Value
	// A FailTask error stands over the timeout, as Python's AirflowFailException raised from
	// AirflowTaskTimeout fails the task.
	err = timeout.Run(func() (bool, error) {
		retValues = f.fn.Call(reflectArgs)
		returned, _ := retValues[len(retValues)-1].Interface().(error)
		return retry.IsFailTask(returned), returned
	})
	if err != nil {
		return err
	}
	return f.handleResults(ctx, sdkClient, retValues, logger, branch)
}

func clientFrom(ctx context.Context) (sdk.Client, error) {
	client, ok := ctx.Value(sdkcontext.SdkClientContextKey).(sdk.Client)
	if !ok {
		return nil, errors.New("coordinator SDK client is missing from task context")
	}
	return client, nil
}

func (f *taskFunction) handleResults(
	ctx context.Context,
	sdkClient sdk.Client,
	retValues []reflect.Value,
	logger *slog.Logger,
	branch *branchRun,
) error {
	var err error
	if errResult := retValues[len(retValues)-1].Interface(); errResult != nil {
		var ok bool
		if err, ok = errResult.(error); !ok {
			return fmt.Errorf(
				"failed to extract task error result as it is not of error interface: %v",
				errResult,
			)
		}
	}
	if err != nil {
		return err
	}
	// A task that returns after Airflow stopped it still pushes what it returned, as in Python,
	// whose SIGTERM handler only calls on_kill.
	ctx = context.WithoutCancel(ctx)
	if branch != nil {
		// The task pushes the value that decide returns.
		value, skipped, err := f.decide(retValues[0].Interface())
		if err != nil {
			return err
		}
		if err := pushReturnValue(ctx, value, sdkClient); err != nil {
			return err
		}
		return branch.skipDownstream(ctx, sdkClient, skipped, logger)
	}
	// A function that returns only an error has no result to push.
	if len(retValues) > 1 {
		return pushReturnValue(ctx, retValues[0].Interface(), sdkClient)
	}
	return nil
}

// skipMixinXComKey is the key of the XCom that lists the tasks a task skipped. When one of those
// tasks is cleared, NotPreviouslySkippedDep in Airflow core reads the XCom and skips the cleared
// task again instead of running it. SkipMixin in the standard provider writes the same key.
const skipMixinXComKey = "skipmixin_key"

type skipDownstreamTasksKey struct{}

// WithSkipDownstreamTasks returns a copy of ctx that carries skip, the function that a task from
// NewPositionalBranchFunction calls to skip tasks downstream of it. The runtime passes skip in the
// context and not in sdk.Client, so that task functions cannot call it. Airflow core reads the
// skipmixin_key XCom only from a task that has _can_skip_downstream set in the serialized Dag. A
// task skipped by a task without that flag would run when someone clears it.
func WithSkipDownstreamTasks(
	ctx context.Context,
	skip func(ctx context.Context, taskIDs []string) error,
) context.Context {
	return context.WithValue(ctx, skipDownstreamTasksKey{}, skip)
}

// branchRun holds the skip function and the task instance that a run of a task from
// NewPositionalBranchFunction uses to skip tasks after fn returns.
type branchRun struct {
	skip func(ctx context.Context, taskIDs []string) error
	ti   sdk.TaskInstance
}

// startBranch runs before fn, so that a runtime that cannot skip tasks fails the task before fn
// has any effect.
func startBranch(ctx context.Context) (*branchRun, error) {
	skip, ok := ctx.Value(skipDownstreamTasksKey{}).(func(context.Context, []string) error)
	if !ok {
		return nil, errors.New("the task runtime cannot skip downstream tasks")
	}
	ti, err := taskInstanceFrom(ctx)
	if err != nil {
		return nil, err
	}
	return &branchRun{skip: skip, ti: ti}, nil
}

func taskInstanceFrom(ctx context.Context) (sdk.TaskInstance, error) {
	runtimeContext, ok := ctx.Value(sdkcontext.RuntimeContextKey).(sdk.TIRunContext)
	if !ok {
		return sdk.TaskInstance{}, errors.New("task runtime context is missing")
	}
	return runtimeContext.TaskInstance(), nil
}

// skipDownstream records taskIDs in the skipmixin_key XCom, and then skips those tasks.
func (b *branchRun) skipDownstream(
	ctx context.Context,
	client sdk.Client,
	taskIDs []string,
	logger *slog.Logger,
) error {
	if len(taskIDs) == 0 {
		return nil
	}
	err := client.PushXCom(ctx, b.ti, skipMixinXComKey, map[string][]string{"skipped": taskIDs})
	if err != nil {
		return fmt.Errorf("recording the skipped tasks in the %s XCom: %w", skipMixinXComKey, err)
	}
	logger.InfoContext(ctx, "Skipping downstream tasks", "task_ids", taskIDs)
	if err := b.skip(ctx, taskIDs); err != nil {
		return fmt.Errorf("skipping the downstream tasks %q: %w", taskIDs, err)
	}
	return nil
}

// pushReturnValue pushes the task's return value. A failure fails the task: leaving it successful
// would only move the error to the downstream tasks, which fail later on the XCom that is not there.
func pushReturnValue(ctx context.Context, value any, c sdk.XComClient) error {
	ti, err := taskInstanceFrom(ctx)
	if err != nil {
		return fmt.Errorf("setting the return value XCom: %w", err)
	}
	if err := c.PushXCom(ctx, ti, sdk.XComReturnValueKey, emptyIfNilCollection(value)); err != nil {
		return fmt.Errorf("setting the return value XCom: %w", err)
	}
	return nil
}

// emptyIfNilCollection replaces a nil slice or map with an empty one. Go code
// uses a nil slice as its empty slice, so a task that, say, filters out every
// row means an empty list, not null.
func emptyIfNilCollection(value any) any {
	// A type with its own MarshalJSON or MarshalText decides how its nil value is written,
	// and may not accept an empty one. json.RawMessage does not.
	switch value.(type) {
	case json.Marshaler, encoding.TextMarshaler:
		return value
	}
	rv := reflect.ValueOf(value)
	switch {
	case rv.Kind() == reflect.Slice && rv.IsNil():
		return reflect.MakeSlice(rv.Type(), 0, 0).Interface()
	case rv.Kind() == reflect.Map && rv.IsNil():
		return reflect.MakeMap(rv.Type()).Interface()
	}
	return value
}

func (f *taskFunction) validateFn(
	fnType reflect.Type,
	analyze func(fnType reflect.Type, fnName string) (*binding.Plan, error),
) error {
	// analyze turns a ... tail into one []T parameter, so Execute would have to call
	// the function with CallSlice rather than Call to fill it. That is only worth doing for a
	// signature []T cannot already express, and ...T is not one: both take a single argument.
	if fnType.IsVariadic() {
		return fmt.Errorf(
			"task function %s is variadic; declare the last parameter as []T instead of ...T",
			f.fullName,
		)
	}

	// Return values
	//     `<result>, error`,  or just `error`
	if fnType.NumOut() < 1 || fnType.NumOut() > 2 {
		return fmt.Errorf(
			"task function %s has %d return values, must be `<result>, error` or just `error`",
			f.fullName,
			fnType.NumOut(),
		)
	}
	if fnType.NumOut() > 1 && !isValidResultType(fnType.Out(0)) {
		return fmt.Errorf(
			"expected task function %s first return value to return valid type but found: %v",
			f.fullName,
			fnType.Out(0).Kind(),
		)
	}
	last := fnType.Out(fnType.NumOut() - 1)
	if !isError(last) {
		return fmt.Errorf(
			"expected task function %s last return value to return error but found %v",
			f.fullName,
			last.Kind(),
		)
	}
	// The last result must be error itself, not just a type that implements error. A nil *MyErr,
	// for example, becomes a non-nil error when call converts it. The task would then fail even
	// though the function returned nil.
	if last != errorType {
		return fmt.Errorf(
			"task function %s must declare its last result as error, not %s",
			f.fullName,
			last,
		)
	}

	plan, err := analyze(fnType, f.fullName)
	if err != nil {
		return err
	}
	f.plan = plan
	return nil
}

func isValidResultType(inType reflect.Type) bool {
	// https://golang.org/pkg/reflect/#Kind
	switch inType.Kind() {
	case reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return false
	}

	return true
}

var errorType = reflect.TypeFor[error]()

func isError(inType reflect.Type) bool {
	return inType != nil && inType.Implements(errorType)
}
