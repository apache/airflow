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
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// gateVerdict stands in for airflow.LoopDecision, which this package cannot import.
type gateVerdict struct {
	stop   bool
	reason string
}

func decideGateVerdict(result any) (bundle.LoopDecision, error) {
	verdict := result.(gateVerdict)
	return bundle.LoopDecision{Stop: verdict.stop, Reason: verdict.reason}, nil
}

func runGate(
	t *testing.T,
	gate bundle.Task,
	loop *genmodels.LoopContext,
	shouldRetry bool,
) any {
	t.Helper()
	b := testBundle{"test_dag": testDag{"refine.gate": gate}}
	details := newStartupDetails("refine.gate")
	details.TIContext.Loop = loop
	details.TIContext.ShouldRetry = shouldRetry
	comm := NewCoordinatorComm(bytes.NewReader(nil), io.Discard, discardLogger())
	return RunTask(context.Background(), b, details, comm, discardLogger())
}

func loopAt(index, maxIterations int) *genmodels.LoopContext {
	return &genmodels.LoopContext{
		Index:          index,
		MaxIterations:  maxIterations,
		TerminalTaskID: "refine.evaluate",
	}
}

func newUntilGate(t *testing.T, until any) *bundle.LoopGate {
	t.Helper()
	gate, err := bundle.NewLoopGate(until, decideGateVerdict)
	require.NoError(t, err)
	return gate
}

func TestRunTaskSendsTheDecisionOfAGate(t *testing.T) {
	tests := []struct {
		name string
		gate func(t *testing.T) bundle.Task
		loop *genmodels.LoopContext
		want genmodels.LoopDecisionPayload
	}{
		{
			name: "fixed count before the last iteration",
			gate: func(*testing.T) bundle.Task { return bundle.NewFixedCountLoopGate() },
			loop: loopAt(2, 3),
			want: genmodels.LoopDecisionPayload{Stop: false},
		},
		{
			name: "fixed count at the last iteration",
			gate: func(*testing.T) bundle.Task { return bundle.NewFixedCountLoopGate() },
			loop: loopAt(3, 3),
			want: genmodels.LoopDecisionPayload{Stop: true},
		},
		{
			name: "until with a reason",
			gate: func(t *testing.T) bundle.Task {
				return newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
					return gateVerdict{stop: true, reason: "error 1e-07"}, nil
				})
			},
			loop: loopAt(4, 10),
			want: genmodels.LoopDecisionPayload{Stop: true, Reason: "error 1e-07"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := runGate(t, tt.gate(t), tt.loop, false)
			succeeded, ok := result.(genmodels.SucceedTask)
			require.True(t, ok, "expected SucceedTask, got %#v", result)
			assert.Equal(t, &tt.want, succeeded.LoopDecision)
		})
	}
}

func TestRunTaskFailsAGateWithoutARetry(t *testing.T) {
	continueAtTheEnd := func(t *testing.T) bundle.Task {
		return newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
			return gateVerdict{reason: "error 0.5"}, nil
		})
	}
	tests := []struct {
		name string
		gate func(t *testing.T) bundle.Task
		loop *genmodels.LoopContext
		want *genmodels.LoopDecisionPayload
	}{
		{
			name: "decision to continue at the last iteration",
			gate: continueAtTheEnd,
			loop: loopAt(3, 3),
			want: &genmodels.LoopDecisionPayload{Stop: false, Reason: "error 0.5"},
		},
		{
			name: "no loop context",
			gate: func(*testing.T) bundle.Task { return bundle.NewFixedCountLoopGate() },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := runGate(t, tt.gate(t), tt.loop, true)
			failed, ok := result.(genmodels.TaskState)
			require.True(t, ok, "expected TaskState, got %#v", result)
			assert.Equal(t, genmodels.TaskStateStateFailed, failed.State)
			assert.Equal(t, tt.want, failed.LoopDecision)
		})
	}
}

func TestRunTaskRetriesAGateWhoseUntilFails(t *testing.T) {
	gate := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
		return gateVerdict{}, errors.New("model unavailable")
	})
	assertRetryTask(t, runGate(t, gate, loopAt(1, 3), true), "model unavailable")
}

func TestRunTaskRetriesAGateThatPanics(t *testing.T) {
	gate := newUntilGate(t, func(contexttest.Context) (gateVerdict, error) {
		panic("boom")
	})
	assertRetryTask(t, runGate(t, gate, loopAt(1, 3), true), "panic: boom")
}

// runLoopBody runs body as a task in loop, with a supervisor that gives replies, and returns the
// requests the task sent.
func runLoopBody(
	t *testing.T,
	loop *genmodels.LoopContext,
	body func(actx contexttest.Context) error,
	replies ...sequenceReply,
) []map[string]any {
	t.Helper()
	task, err := bundle.NewTaskFunction(body)
	require.NoError(t, err)
	b := testBundle{"test_dag": testDag{"refine.improve": task}}
	details := newStartupDetails("refine.improve")
	details.TIContext.Loop = loop
	comm, sent := newScriptedComm(t, replies...)
	assertSucceedTask(t, RunTask(context.Background(), b, details, comm, discardLogger()))
	return sent()
}

func TestLoopReadsThePreviousIterationOnce(t *testing.T) {
	var loops []sdk.Loop
	body := func(actx contexttest.Context) error {
		for range 2 {
			loop, err := actx.Loop()
			if err != nil {
				return err
			}
			loops = append(loops, loop)
		}
		return nil
	}
	sent := runLoopBody(t, loopAt(2, 10), body, okReply(map[string]any{
		"type": "XComResult", "key": "return_value", "value": map[string]any{"estimate": 1.5},
	}))

	want := sdk.Loop{Index: 2, MaxIterations: 10, Previous: map[string]any{"estimate": 1.5}}
	assert.Equal(t, []sdk.Loop{want, want}, loops)
	assert.Equal(t, []map[string]any{{
		"type":               "GetXCom",
		"dag_id":             "test_dag",
		"run_id":             "run1",
		"task_id":            "refine.evaluate",
		"key":                "return_value",
		"previous_iteration": true,
	}}, sent)
}

func TestLoopPrevious(t *testing.T) {
	tests := []struct {
		name    string
		loop    *genmodels.LoopContext
		replies []sequenceReply
		check   func(t *testing.T, previous any)
	}{
		{
			name:  "first iteration",
			loop:  loopAt(1, 10),
			check: func(t *testing.T, previous any) { assert.Nil(t, previous) },
		},
		{
			name:    "terminal task that pushed nothing",
			loop:    loopAt(2, 10),
			replies: []sequenceReply{errReply("XCOM_NOT_FOUND")},
			check:   func(t *testing.T, previous any) { assert.Nil(t, previous) },
		},
		{
			name: "mapped terminal task",
			loop: &genmodels.LoopContext{
				Index: 2, MaxIterations: 10, TerminalTaskID: "refine.evaluate",
				TerminalIsMapped: true,
			},
			check: func(t *testing.T, previous any) {
				seq, ok := previous.(*xcomSequence)
				require.True(t, ok, "got %T", previous)
				assert.Equal(t, xcomSequenceRef{
					dagID: "test_dag", runID: "run1", taskID: "refine.evaluate",
					key: "return_value", previousIteration: true,
				}, seq.ref)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var previous any
			sent := runLoopBody(t, tt.loop, func(actx contexttest.Context) error {
				loop, err := actx.Loop()
				previous = loop.Previous
				return err
			}, tt.replies...)
			tt.check(t, previous)
			assert.Len(t, sent, len(tt.replies), "a request only for a previous plain value")
		})
	}
}

func TestLoopPreviousSequenceReadsWithEachCallersContext(t *testing.T) {
	previous := &previousResult{
		dagID: "test_dag", runID: "run1",
		loop: &genmodels.LoopContext{
			Index: 2, MaxIterations: 10, TerminalTaskID: "refine.evaluate",
			TerminalIsMapped: true,
		},
	}
	first, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := previous.read(first)
	require.NoError(t, err)

	type callerKey struct{}
	second := context.WithValue(context.Background(), callerKey{}, "second")
	value, err := previous.read(second)
	require.NoError(t, err)
	seq, ok := value.(*xcomSequence)
	require.True(t, ok, "got %T", value)
	assert.Equal(t, second, seq.ctx)
}

func TestLoopFailsOutsideALoop(t *testing.T) {
	var loopErr error
	runLoopBody(t, nil, func(actx contexttest.Context) error {
		_, loopErr = actx.Loop()
		return nil
	})
	assert.ErrorIs(t, loopErr, sdk.NotInLoop)
	assert.EqualError(t, loopErr, `task "refine.improve": not in a loop`)
}

func TestRunTaskBindsAnXComSequenceParameter(t *testing.T) {
	task, err := bundle.NewTaskFunction(
		func(_ contexttest.Context, history sdk.XComSequence) error {
			n, err := history.Len()
			if err != nil {
				return err
			}
			if n != 4 {
				return errors.New("wrong length")
			}
			return nil
		},
	)
	require.NoError(t, err)
	b := testBundle{"test_dag": testDag{"report": task}}
	details := newStartupDetails("report", genmodels.TaskArgBinding(map[string]any{
		"kind": "xcom", "name": "history", "task_id": "refine.evaluate",
	}))
	comm, sent := newScriptedComm(t,
		okReply(map[string]any{"type": "XComCountResponse", "len": 4}))

	assertSucceedTask(t, RunTask(context.Background(), b, details, comm, discardLogger()))
	assert.Equal(t, []map[string]any{{
		"type":    "GetXComCount",
		"dag_id":  "test_dag",
		"run_id":  "run1",
		"task_id": "refine.evaluate",
		"key":     "return_value",
	}}, sent())
}
