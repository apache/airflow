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
	"sync"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// newLoopRun returns the loop iteration that ti_context.loop describes, for a task of Dag run
// runID of Dag dagID. The server pins every XCom read to the caller's iteration by its token, so
// the runtime never names an iteration (ADR-0017 decision 7).
func newLoopRun(
	client *CoordinatorClient,
	dagID, runID string,
	loop *genmodels.LoopContext,
) *sdkcontext.LoopRun {
	previous := &previousResult{client: client, dagID: dagID, runID: runID, loop: loop}
	return &sdkcontext.LoopRun{
		Index:         loop.Index,
		MaxIterations: loop.MaxIterations,
		ReadPrevious:  previous.read,
	}
}

// previousResult reads the terminal result of the iteration before the caller's. A plain value is
// read once. A mapped terminal task's result is a sequence, built for each caller so that its
// reads use that caller's context.
type previousResult struct {
	client       *CoordinatorClient
	dagID, runID string
	loop         *genmodels.LoopContext

	mu     sync.Mutex
	value  any
	loaded bool
}

func (p *previousResult) read(ctx context.Context) (any, error) {
	// Iterations count from 1, so the first has no previous result.
	if p.loop.Index <= 1 {
		return nil, nil
	}
	ref := xcomSequenceRef{
		dagID:             p.dagID,
		runID:             p.runID,
		taskID:            p.loop.TerminalTaskID,
		key:               sdk.XComReturnValueKey,
		previousIteration: true,
	}
	if p.loop.TerminalIsMapped {
		return newXComSequence(ctx, p.client, ref), nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loaded {
		return p.value, nil
	}
	value, err := p.client.getPreviousIterationXCom(ctx, ref)
	if err != nil {
		return nil, err
	}
	p.value = value
	p.loaded = true
	return p.value, nil
}

// getPreviousIterationXCom reads the value that ref names in the loop iteration before the
// caller's. A terminal task that pushed nothing reads as nil, as Python's loop.previous does.
func (c *CoordinatorClient) getPreviousIterationXCom(
	ctx context.Context,
	ref xcomSequenceRef,
) (any, error) {
	resp, err := c.comm.Communicate(ctx, genmodels.GetXCom{
		DagID:             ref.dagID,
		RunID:             ref.runID,
		TaskID:            ref.taskID,
		Key:               ref.key,
		PreviousIteration: true,
	})
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.Err == errCodeXComNotFound {
			return nil, nil
		}
		return nil, fmt.Errorf(
			"reading the result of task %q in the previous loop iteration: %w", ref.taskID, err,
		)
	}
	var result genmodels.XComResult
	if err := decodeBody(resp, &result); err != nil {
		return nil, fmt.Errorf("decoding xcom result: %w", err)
	}
	return result.Value, nil
}

// runLoopGate runs the gate of a task loop and returns the message that ends it, which carries the
// gate's decision (ADR-0017 decision 5).
func runLoopGate(
	ctx context.Context,
	gate *bundle.LoopGate,
	args []binding.Arg,
	details *genmodels.StartupDetails,
	timeout bundle.ExecutionTimeout,
	logger *slog.Logger,
) (result any) {
	shouldRetry := details.TIContext.ShouldRetry
	defer func() {
		if r := recover(); r != nil {
			result = failPanickedTask(r, shouldRetry, logger)
		}
	}()

	loop := details.TIContext.Loop
	if loop == nil {
		// A retry would get the same Dag version, so it would fail the same way.
		err := fmt.Errorf(
			"task %q is the gate of a task loop, but Airflow ran it with no loop context; "+
				"the Dag version it ran against does not declare the loop",
			details.TI.TaskID,
		)
		return failTaskWithError(ctx, logger, false, err)
	}
	decision, err := gate.Decide(ctx, logger, args, timeout, bundle.LoopIteration{
		Index:         loop.Index,
		MaxIterations: loop.MaxIterations,
	})
	var failure *bundle.GateFailure
	switch {
	case errors.As(err, &failure):
		logger.ErrorContext(ctx, "Task failed", "error", err)
		return genmodels.TaskState{
			State:        genmodels.TaskStateStateFailed,
			EndDate:      genmodels.TimePtr(time.Now().UTC()),
			LoopDecision: loopDecisionPayload(failure.Decision),
		}
	case errors.Is(err, sdk.SkipTask):
		// The gate is a task, so a skip ends it as skipped, with no decision.
		return skipTask(ctx, logger, err)
	case err != nil:
		return failTaskWithError(ctx, logger, shouldRetry, err)
	}
	succeeded := succeedTask()
	succeeded.LoopDecision = loopDecisionPayload(&decision)
	return succeeded
}

// loopDecisionPayload returns the wire form of decision, or nil for no decision. An empty reason
// is left out, as Python sends None for it.
func loopDecisionPayload(decision *bundle.LoopDecision) *genmodels.LoopDecisionPayload {
	if decision == nil {
		return nil
	}
	payload := &genmodels.LoopDecisionPayload{Stop: decision.Stop}
	if decision.Reason != "" {
		payload.Reason = decision.Reason
	}
	return payload
}
