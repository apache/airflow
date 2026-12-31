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
	"os"
	"runtime/debug"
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
// one of genmodels.SucceedTask, TaskState, RetryTask, RescheduleTask, or DeferTask. A task from airflow.TriggerDagRun
// is the only one that defers, and RunTask runs it without a Go function. When RunTask cannot
// resolve the execution_timeout, finds it has already elapsed, or arg_bindings is invalid, the
// task fails without running. An execution_timeout that has already elapsed goes to the task's
// retry policy as a timeout. It also fails without running when the supervisor does not accept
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
	handler := &failureHandler{
		details:  details,
		settings: bundle.RetrySettingsOf(task),
		client:   client,
		logger:   logger,
		now:      time.Now,
		getenv:   os.Getenv,
	}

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
		// An execution_timeout that has already elapsed is a timeout, which reaches the policy as
		// AirflowTaskTimeout does.
		if errors.Is(err, sdk.TaskTimeout) {
			return handler.fail(taskCtx, err)
		}
		return standardFailure(details.TIContext.ShouldRetry, time.Now(), nil, "")
	}

	return runTask(taskCtx, task, timeout, handler)
}

func runTask(
	ctx context.Context,
	task bundle.Task,
	timeout bundle.ExecutionTimeout,
	handler *failureHandler,
) any {
	details, logger := handler.details, handler.logger
	// The runtime runs a TriggerDagRun task itself. It has no Go function to bind arguments to.
	if trigger, ok := task.(*bundle.TriggerTask); ok {
		var result any
		err := timeout.Run(func() bool {
			result = runTriggerDagRun(
				ctx, details, trigger.Spec, handler.client, logger, defaultTriggerEnv,
			)
			// Once the run exists, the success of a task that does not wait and the deferral of a
			// deferrable one stand over the timeout: Python's timer stops before it sends the
			// trigger. Only a task that waits here is timed while it waits.
			_, failed := result.(triggerFailure)
			_, deferred := result.(genmodels.DeferTask)
			return !failed && (!trigger.Spec.WaitForCompletion || deferred)
		})
		// The policy is asked once: about the timeout when it ended the task, and otherwise about the
		// error the task failed with.
		if err != nil {
			logTaskError(ctx, logger, err)
			return handler.fail(ctx, err)
		}
		if triggerFail, ok := result.(triggerFailure); ok {
			return handler.fail(ctx, triggerFail.err)
		}
		return result
	}

	args, err := convertArgBindings(details.TIContext.ArgBindings)
	if err != nil {
		logger.Error("Invalid arg_bindings spec from supervisor",
			"dag_id", details.TI.DagID,
			"task_id", details.TI.TaskID,
			"error", err,
		)
		return standardFailure(details.TIContext.ShouldRetry, time.Now(), nil, "")
	}

	if gate, ok := task.(*bundle.LoopGate); ok {
		return runLoopGate(ctx, gate, args, timeout, handler)
	}
	return executeTask(ctx, task, args, timeout, handler)
}

func taskInstanceOf(details *genmodels.StartupDetails) sdk.TaskInstance {
	return sdk.TaskInstance{
		DagID:     details.TI.DagID,
		RunID:     details.TI.RunID,
		TaskID:    details.TI.TaskID,
		MapIndex:  mapIndexPtr(details.TI.MapIndex),
		TryNumber: details.TI.TryNumber,
	}
}

// logTaskError writes the error a task failed with to the task log, which is the only place it
// goes. It logs the error's text, as fmt.Sprint gives it, because the socket log handler calls
// Error() without recovering, and that panics for a typed nil such as a nil *url.Error.
func logTaskError(ctx context.Context, logger *slog.Logger, err error) {
	if walkSafely(func() bool { return errors.Is(err, sdk.TaskTimeout) }) {
		logger.ErrorContext(ctx, "Task timed out", "error", fmt.Sprint(err))
	} else {
		logger.ErrorContext(ctx, "Task failed", "error", fmt.Sprint(err))
	}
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
		switch kind, _ := m["kind"].(string); kind {
		case "xcom":
			taskID, ok := m["task_id"].(string)
			if !ok || taskID == "" {
				return nil, fmt.Errorf(
					"arg_bindings[%d] (%q): missing or empty task_id for xcom kind",
					i,
					name,
				)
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
		default:
			return nil, fmt.Errorf("arg_bindings[%d]: unknown kind %q", i, kind)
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
// the terminal body: genmodels.SucceedTask, TaskState, RetryTask or RescheduleTask.
func executeTask(
	ctx context.Context,
	task bundle.Task,
	args []binding.Arg,
	timeout bundle.ExecutionTimeout,
	handler *failureHandler,
) (result any) {
	logger := handler.logger
	defer func() {
		if r := recover(); r != nil {
			result = handler.failPanic(ctx, recoveredPanic(r, logger))
		}
	}()

	if err := task.Execute(ctx, logger, args, timeout); err != nil {
		logTaskError(ctx, logger, err)
		return handler.fail(ctx, err)
	}

	return succeedTask()
}

// recoveredPanic logs the value r that a task panicked with and returns it. It is called from a
// deferred recover, so the stack it logs is that of the panic.
func recoveredPanic(r any, logger *slog.Logger) any {
	stack := debug.Stack()
	if p, ok := r.(*taskPanic); ok {
		r, stack = p.value, p.stack
	}
	// fmt.Sprint, as in logTaskError: a typed-nil error would panic in the log handler, and a
	// panic inside this deferred recover is fatal.
	logger.Error("Recovered panic in task",
		"error", fmt.Sprint(r),
		"stack", string(stack),
	)
	return r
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
