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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// RunTask executes a task based on StartupDetails received from the supervisor.
//
// It looks up the task in the bundle, creates a CoordinatorClient for SDK
// calls, executes the task under its execution_timeout, and returns the terminal
// body to ship as the final response frame:
// one of genmodels.SucceedTask, TaskState, RetryTask, or DeferTask. A task that returns
// sdk.SkipTask ends as a skipped TaskState. A task from airflow.TriggerDagRun is the only one that
// defers, and RunTask runs it without a Go function. When RunTask cannot
// resolve the execution_timeout, finds it has already elapsed, or arg_bindings is invalid, the
// task fails without running. It also fails without running when the supervisor does not accept
// the execution_timeout, which the runtime sends after it reads the task's arguments. A task that
// runs past its execution_timeout fails; see enabledExecutionTimeout.Run.
//
// The supervisor owns the Execution-API state transitions, so the runtime only
// invokes the user's task function and returns its terminal response.
//
// ctx is the task's root context; Serve derives it from SIGINT/SIGTERM, so a
// cooperative task that honors ctx returns promptly on a supervisor shutdown.
func RunTask(
	ctx context.Context,
	b bundle.Bundle,
	details *genmodels.StartupDetails,
	comm *CoordinatorComm,
	logger *slog.Logger,
) any {
	task, exists := b.LookupTask(details.TI.DagID, details.TI.TaskID)
	if !exists {
		logger.Error("Task not registered",
			"dag_id", details.TI.DagID,
			"task_id", details.TI.TaskID,
		)
		return genmodels.TaskState{
			State:   genmodels.TaskStateStateRemoved,
			EndDate: genmodels.TimePtr(time.Now().UTC()),
		}
	}

	client := NewCoordinatorClient(comm, details.TI.ID)

	// runtimeContext carries the task instance and Dag run that binding puts
	// on the task's airflow.Context. The scheduling timestamps live on the
	// nested dag_run object in the supervisor's TIRunContext schema. The base
	// context is a placeholder, because binding reads only the task instance
	// and Dag run from this value and builds the airflow.Context around the
	// live task context.
	ti := taskInstanceOf(details)
	dagRun := details.TIContext.DagRun
	var conf map[string]any
	if dagRun.Conf != nil {
		conf = *dagRun.Conf
	}
	runtimeContext := sdk.NewTIRunContext(
		context.Background(),
		ti,
		sdk.DagRun{
			DagID:             details.TI.DagID,
			RunID:             details.TI.RunID,
			LogicalDate:       (*time.Time)(dagRun.LogicalDate),
			DataIntervalStart: (*time.Time)(dagRun.DataIntervalStart),
			DataIntervalEnd:   (*time.Time)(dagRun.DataIntervalEnd),
			RunAfter:          time.Time(dagRun.RunAfter),
			RunType:           dagRun.RunType,
			Conf:              conf,
		},
	)

	ctx = context.WithValue(ctx, sdkcontext.SdkClientContextKey, sdk.Client(client))
	ctx = context.WithValue(ctx, sdkcontext.RuntimeContextKey, runtimeContext)
	ctx = bundle.WithSkipDownstreamTasks(ctx, client.skipDownstreamTasks)
	ctx = context.WithValue(ctx, sdkcontext.XComSequenceKey, sdkcontext.XComSequenceFunc(
		func(ctx context.Context, taskID, key string) sdk.XComSequence {
			return newXComSequence(ctx, client, xcomSequenceRef{
				dagID: ti.DagID, runID: ti.RunID, taskID: taskID, key: key,
			})
		},
	))
	if loop := details.TIContext.Loop; loop != nil {
		ctx = context.WithValue(
			ctx, sdkcontext.LoopRunKey, newLoopRun(client, ti.DagID, ti.RunID, loop),
		)
	}

	// A mapped instance's arguments are resolved before execution_timeout is sent, as Python
	// resolves them before the task function it times. The supervisor's clock starts when the task
	// starts, so the sidecar's start, the Dag rebuild, the XCom reads and the Map callables count
	// against execution_timeout until SetExecutionTimeout restarts the clock for the function.
	var resolved []binding.Arg
	mapped, isMappedInstance := mappedTaskOf(task, details)
	if isMappedInstance {
		var terminal any
		if resolved, terminal = resolveMappedArgs(ctx, b, mapped, details, comm, logger); terminal != nil {
			return terminal
		}
	}

	taskCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timeout, err := resolveExecutionTimeout(
		ctx,
		taskCtx,
		cancel,
		details.TIContext.ExecutionTimeout,
		logger,
		client,
	)
	if err != nil {
		logger.Error("Unable to apply execution_timeout",
			"dag_id", details.TI.DagID,
			"task_id", details.TI.TaskID,
			"error", err,
		)
		return failTask(details.TIContext.ShouldRetry, err)
	}

	return runTask(taskCtx, task, details, client, timeout, logger, resolved, isMappedInstance)
}

func runTask(
	ctx context.Context,
	task bundle.Task,
	details *genmodels.StartupDetails,
	client *CoordinatorClient,
	timeout bundle.ExecutionTimeout,
	logger *slog.Logger,
	resolved []binding.Arg,
	isResolved bool,
) any {
	// The runtime runs a TriggerDagRun task itself. It has no Go function to bind arguments to.
	if trigger, ok := task.(*bundle.TriggerTask); ok {
		var result any
		err := timeout.Run(func() {
			result = runTriggerDagRun(ctx, details, trigger.Spec, client, logger, defaultTriggerEnv)
		})
		if err != nil {
			return failTaskWithError(ctx, logger, details.TIContext.ShouldRetry, err)
		}
		return result
	}

	args, err := resolved, error(nil)
	if !isResolved {
		args, err = convertArgBindings(details.TIContext.ArgBindings)
	}
	if err != nil {
		logger.Error("Invalid arg_bindings spec from supervisor",
			"dag_id", details.TI.DagID,
			"task_id", details.TI.TaskID,
			"error", err,
		)
		var unbindable *unbindableError
		return failTask(details.TIContext.ShouldRetry && !errors.As(err, &unbindable), err)
	}

	if gate, ok := task.(*bundle.LoopGate); ok {
		return runLoopGate(ctx, gate, args, details, timeout, logger)
	}
	return executeTask(ctx, task, args, timeout, details.TIContext.ShouldRetry, logger)
}

func taskInstanceOf(details *genmodels.StartupDetails) sdk.TaskInstance {
	return sdk.TaskInstance{
		DagID:     details.TI.DagID,
		RunID:     details.TI.RunID,
		TaskID:    details.TI.TaskID,
		MapIndex:  mapIndexPtr(details.TI.MapIndex),
		TryNumber: details.TI.TryNumber,
		// nil for an unmapped task: the supervisor sends the count only for a mapped one.
		ExpandedTICount: details.TIContext.ExpandedTICount,
	}
}

// failTaskWithError logs err and returns the terminal body of a task that fails with it.
func failTaskWithError(ctx context.Context, logger *slog.Logger, shouldRetry bool, err error) any {
	if errors.Is(err, sdk.TaskTimeout) {
		logger.ErrorContext(ctx, "Task timed out", "error", err)
	} else {
		logger.ErrorContext(ctx, "Task failed", "error", err)
	}
	return failTask(shouldRetry, err)
}

// failTask returns the terminal body of a task that fails with err: RetryTask when
// ti_context.should_retry is set, otherwise a FAILED TaskState.
func failTask(shouldRetry bool, err error) any {
	if shouldRetry {
		return genmodels.RetryTask{
			EndDate:     genmodels.Time(time.Now().UTC()),
			RetryReason: err.Error(),
		}
	}
	return genmodels.TaskState{
		State:   genmodels.TaskStateStateFailed,
		EndDate: genmodels.TimePtr(time.Now().UTC()),
	}
}

// implementedBindingFields are the fields of an arg_bindings entry that this runtime reads or
// knows to be harmless. Any other field means Airflow expects behaviour that this version of
// go-sdk lacks.
var implementedBindingFields = map[string]bool{
	"name": true, "kind": true, "value": true, "value_schema": true, "from_default": true,
	"task_id": true, "apply_map": true, "kwarg": true, "fallback": true, "spread": true,
	"default": true, "group_arg": true,
}

// unbindableError is an entry that asks for something this runtime cannot do. RunTask fails the
// task without retry for it, because the same entry arrives on every try.
type unbindableError struct{ msg string }

func (e *unbindableError) Error() string { return e.msg }

func unbindablef(format string, a ...any) error {
	return &unbindableError{msg: fmt.Sprintf(format, a...)}
}

func errCannotBind(name, what, value string) error {
	return unbindablef(
		"Task argument %q has %s %q, which this version of go-sdk cannot bind; "+
			"upgrade it to match this Airflow release",
		name, what, value,
	)
}

// checkBindingFields refuses an entry that carries a field this runtime does not implement.
func checkBindingFields(name string, m map[string]any) error {
	if v, ok := m["kwarg"]; ok && v != nil {
		return errCannotBind(name, "the field", "kwarg")
	}
	if v, ok := m["spread"]; ok && v != nil && v != false {
		return errCannotBind(name, "the field", "spread")
	}
	if _, ok := m["fallback"]; ok {
		return errCannotBind(name, "the field", "fallback")
	}
	for _, field := range slices.Sorted(maps.Keys(m)) {
		if !implementedBindingFields[field] {
			return errCannotBind(name, "the field", field)
		}
	}
	if v, ok := m["apply_map"]; ok && v != nil && v != false {
		return unbindablef(
			"Task argument %q asks the runtime to apply Map callables, but a task handler has none",
			name,
		)
	}
	return nil
}

func convertArgBindings(specsPtr *genmodels.ArgBindings) ([]binding.Arg, error) {
	if specsPtr == nil || len(*specsPtr) == 0 {
		return nil, nil
	}
	specs := *specsPtr
	args := make([]binding.Arg, len(specs))
	for i, raw := range specs {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("arg_bindings[%d]: unexpected wire shape %T", i, raw)
		}
		name, ok := m["name"].(string)
		if !ok || name == "" {
			return nil, fmt.Errorf("arg_bindings[%d]: missing or empty name", i)
		}
		valueSchema, err := argValueSchema(m["value_schema"])
		if err != nil {
			return nil, fmt.Errorf("arg_bindings[%d] (%q): %w", i, name, err)
		}
		kind, _ := m["kind"].(string)
		switch kind {
		case "kwargs":
			return nil, errCannotBind(name, "binding kind", kind)
		case "param":
			return nil, unbindablef(
				"Task argument %q arrived unresolved, but Airflow resolves a mapped instance's "+
					"arguments before it starts a stub task, so this Airflow and this SDK "+
					"disagree about who resolves them",
				name,
			)
		case "xcom", "literal", "sequence":
		default:
			return nil, unbindablef("arg_bindings[%d]: unknown kind %q", i, kind)
		}
		if err := checkBindingFields(name, m); err != nil {
			return nil, err
		}
		switch kind {
		case "xcom", "sequence":
			taskID, ok := m["task_id"].(string)
			if !ok || taskID == "" {
				return nil, fmt.Errorf(
					"arg_bindings[%d] (%q): missing or empty task_id for %s kind",
					i,
					name,
					kind,
				)
			}
			if kind == "sequence" {
				args[i] = binding.SequenceArg{
					Kind:        kind,
					Name:        name,
					TaskID:      taskID,
					ValueSchema: valueSchema,
				}
				continue
			}
			args[i] = binding.XComArg{
				Kind:        kind,
				Name:        name,
				TaskID:      taskID,
				ValueSchema: valueSchema,
			}
		case "literal":
			fromDefault, err := optionalBool(m["from_default"])
			if err != nil {
				return nil, fmt.Errorf("arg_bindings[%d] (%q): %w", i, name, err)
			}
			args[i] = binding.LiteralArg{
				Kind:        kind,
				Name:        name,
				Value:       m["value"],
				ValueSchema: valueSchema,
				FromDefault: fromDefault,
			}
		}
	}
	return args, nil
}

func argValueSchema(raw any) (*genmodels.ArgValueSchema, error) {
	if raw == nil {
		return nil, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("value_schema has unexpected wire shape %T", raw)
	}
	if len(m) == 0 {
		return nil, nil
	}
	schema := make(genmodels.ArgValueSchema, len(m))
	for k, v := range m {
		schema[k] = v
	}
	return &schema, nil
}

func optionalBool(raw any) (bool, error) {
	if raw == nil {
		return false, nil
	}
	b, ok := raw.(bool)
	if !ok {
		return false, fmt.Errorf("from_default has unexpected wire shape %T", raw)
	}
	return b, nil
}

// mapIndexPtr normalizes the supervisor's map_index into the optional form
// exposed on sdk.TaskInstance: nil for an unmapped task,
// otherwise a pointer to the index. The wire field is itself optional now, so an
// unmapped task arrives as either nil (key absent) or a pointer to the -1
// sentinel; both collapse to nil here.
func mapIndexPtr(mapIndex *int) *int {
	if mapIndex == nil || *mapIndex < 0 {
		return nil
	}
	idx := *mapIndex
	return &idx
}

// executeTask runs the task, handling success, failure, and panics, and returns
// the terminal body: genmodels.SucceedTask, TaskState, or RetryTask.
func executeTask(
	ctx context.Context,
	task bundle.Task,
	args []binding.Arg,
	timeout bundle.ExecutionTimeout,
	shouldRetry bool,
	logger *slog.Logger,
) (result any) {
	defer func() {
		if r := recover(); r != nil {
			result = failPanickedTask(r, shouldRetry, logger)
		}
	}()

	if err := task.Execute(ctx, logger, args, timeout); err != nil {
		// A skip is not a failure, so it is decided before should_retry is read.
		if errors.Is(err, sdk.SkipTask) {
			return skipTask(ctx, logger, err)
		}
		return failTaskWithError(ctx, logger, shouldRetry, err)
	}

	return succeedTask()
}

// skipTask logs why a task skips itself and returns the terminal body of a task that ends as
// skipped.
func skipTask(ctx context.Context, logger *slog.Logger, err error) genmodels.TaskState {
	logger.InfoContext(ctx, "Task skipped", "reason", err)
	return genmodels.TaskState{
		State:   genmodels.TaskStateStateSkipped,
		EndDate: genmodels.TimePtr(time.Now().UTC()),
	}
}

// failPanickedTask logs the value r that a task panicked with and returns the terminal body of the
// task: RetryTask when ti_context.should_retry is set, otherwise a FAILED TaskState. It is called
// from a deferred recover, so the stack it logs is that of the panic.
func failPanickedTask(r any, shouldRetry bool, logger *slog.Logger) any {
	stack := debug.Stack()
	if p, ok := r.(*taskPanic); ok {
		r, stack = p.value, p.stack
	}
	logger.Error("Recovered panic in task",
		"error", r,
		"stack", string(stack),
	)
	if shouldRetry {
		return genmodels.RetryTask{
			EndDate:     genmodels.Time(time.Now().UTC()),
			RetryReason: fmt.Sprintf("panic: %v", r),
		}
	}
	return genmodels.TaskState{
		State:   genmodels.TaskStateStateFailed,
		EndDate: genmodels.TimePtr(time.Now().UTC()),
	}
}

// succeedTask returns the terminal body of a task that succeeded. task_outlets / outlet_events must
// be sent as empty lists, not omitted: the supervisor's SucceedTask validation rejects a
// null/absent value ("Input should be a valid list"). A task that emits no asset events reports
// empty collections rather than None.
func succeedTask() genmodels.SucceedTask {
	return genmodels.SucceedTask{
		EndDate:      genmodels.Time(time.Now().UTC()),
		TaskOutlets:  &genmodels.TaskOutlets{},
		OutletEvents: &genmodels.OutletEvents{},
	}
}
