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
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"unicode/utf8"

	"github.com/apache/airflow/go-sdk/internal/retry"
	"github.com/apache/airflow/go-sdk/pkg/binding"
)

// LoopDecision is what the gate of a task loop decided: whether the loop stops after this
// iteration, and why. Core creates the next iteration when Stop is false (ADR-0017 decision 5).
type LoopDecision struct {
	Stop   bool
	Reason string
}

// LoopIteration is the iteration a gate runs in, as ti_context.loop carries it.
type LoopIteration struct {
	Index         int
	MaxIterations int
}

// DecideLoopFunc turns what an until function returned into a decision. An error fails the gate
// without a retry, since the function would return the same value again.
type DecideLoopFunc func(result any) (LoopDecision, error)

// LoopGate is the task of the gate of a task loop. The runtime runs it with [LoopGate.Decide],
// not Execute, because its outcome is a decision that travels on the message that ends the task.
type LoopGate struct {
	RetryCarrier

	// until is nil for a loop that runs a fixed count.
	until  *taskFunction
	decide DecideLoopFunc
}

var _ Task = (*LoopGate)(nil)

// NewLoopGate wraps until as the gate of a loop. until binds its arguments as a function from
// NewPositionalTaskFunction does, and decide reads its result.
func NewLoopGate(until any, decide DecideLoopFunc) (*LoopGate, error) {
	task, err := newTaskFunction(until, binding.AnalyzePositional, nil)
	if err != nil {
		return nil, err
	}
	fn := task.(*taskFunction)
	if fn.fn.Type().NumOut() != 2 {
		return nil, fmt.Errorf("%s returns only an error, and an until function returns a decision",
			fn.fullName)
	}
	return &LoopGate{until: fn, decide: decide}, nil
}

// NewFixedCountLoopGate returns the gate of a loop that runs a fixed count. It runs no function,
// and stops the loop once the iteration reaches max_iterations (ADR-0017 decision 4).
func NewFixedCountLoopGate() *LoopGate { return &LoopGate{} }

// Execute fails: the runtime runs a gate with Decide.
func (g *LoopGate) Execute(context.Context, *slog.Logger, []binding.Arg, ExecutionTimeout) error {
	return errors.New("the gate of a task loop runs through LoopGate.Decide, not Execute")
}

// GateFailure fails a gate without a retry, as Python's AirflowFailException does. Decision is
// the decision the gate made, when it made one, which goes with the failure so core keeps its
// reason.
type GateFailure struct {
	Err      error
	Decision *LoopDecision
}

func (f *GateFailure) Error() string { return f.Err.Error() }

func (f *GateFailure) Unwrap() error { return f.Err }

// Decide runs the gate for one iteration and returns its decision. It pushes no XCom: core creates
// the next iteration in the transaction that accepts the decision.
//
// An error the until function returns fails the gate like any other task, so its retry policy, or
// else its retries, decide whether it runs again. A *GateFailure fails it without a retry: a result
// that is no valid decision, and a decision to continue at max_iterations, which Python reports as
// LoopMaxIterationsExceeded.
// The supervisor masks the reason, in the task log and in the decision alike.
func (g *LoopGate) Decide(
	ctx context.Context,
	logger *slog.Logger,
	args []binding.Arg,
	timeout ExecutionTimeout,
	iteration LoopIteration,
) (LoopDecision, error) {
	var decision LoopDecision
	if g.until == nil {
		decision.Stop = iteration.Index >= iteration.MaxIterations
	} else {
		var err error
		if decision, err = g.runUntil(ctx, logger, args, timeout); err != nil {
			return LoopDecision{}, err
		}
		if err := checkLoopReason(decision.Reason); err != nil {
			return LoopDecision{}, &GateFailure{Err: err}
		}
	}
	var suffix string
	if decision.Reason != "" {
		suffix = ": " + decision.Reason
	}
	if !decision.Stop && iteration.Index >= iteration.MaxIterations {
		return LoopDecision{}, &GateFailure{
			Err: fmt.Errorf(
				"loop condition remained false at max_iterations=%d%s",
				iteration.MaxIterations, suffix,
			),
			Decision: &decision,
		}
	}
	verdict := "continue"
	if decision.Stop {
		verdict = "stop"
	}
	logger.InfoContext(ctx, fmt.Sprintf("Loop iteration %d: %s", iteration.Index, verdict),
		"index", iteration.Index,
		"max_iterations", iteration.MaxIterations,
		"reason", decision.Reason,
	)
	return decision, nil
}

func (g *LoopGate) runUntil(
	ctx context.Context,
	logger *slog.Logger,
	args []binding.Arg,
	timeout ExecutionTimeout,
) (LoopDecision, error) {
	client, err := clientFrom(ctx)
	if err != nil {
		return LoopDecision{}, err
	}
	reflectArgs, err := g.until.plan.Resolve(ctx, logger, client, args)
	if err != nil {
		return LoopDecision{}, err
	}
	var results []reflect.Value
	// A FailTask error stands over the timeout, as for a task.
	err = timeout.Run(func() (bool, error) {
		results = g.until.fn.Call(reflectArgs)
		returned, _ := results[1].Interface().(error)
		return retry.IsFailTask(returned), returned
	})
	if err != nil {
		return LoopDecision{}, err
	}
	// validateFn has checked that the last result is error itself.
	if err, _ := results[1].Interface().(error); err != nil {
		return LoopDecision{}, err
	}
	decision, err := g.decide(results[0].Interface())
	if err != nil {
		return LoopDecision{}, &GateFailure{Err: err}
	}
	return decision, nil
}

// checkLoopReason rejects a reason that the supervisor could not decode or core would not store.
// It does not check the length: the supervisor masks the reason, then cuts it to core's limit and
// warns in the task log.
func checkLoopReason(reason string) error {
	if !utf8.ValidString(reason) {
		return errors.New("the reason of a loop decision must be valid UTF-8")
	}
	if strings.ContainsRune(reason, 0) {
		return errors.New("the reason of a loop decision cannot hold a NUL character")
	}
	return nil
}
