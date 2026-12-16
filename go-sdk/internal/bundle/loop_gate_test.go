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
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/contexttest"
)

// untilResult stands in for airflow.LoopDecision, which this package cannot import.
type untilResult struct {
	stop   bool
	reason string
}

func decideUntilResult(result any) (LoopDecision, error) {
	switch result := result.(type) {
	case bool:
		return LoopDecision{Stop: result}, nil
	case untilResult:
		return LoopDecision{Stop: result.stop, Reason: result.reason}, nil
	}
	return LoopDecision{}, errors.New("not a decision")
}

func decideGate(
	t *testing.T,
	gate *LoopGate,
	iteration LoopIteration,
) (LoopDecision, error) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return gate.Decide(withTaskClient(context.Background()), logger, nil, NoExecutionTimeout,
		iteration)
}

func TestFixedCountLoopGateStopsAtTheLastIteration(t *testing.T) {
	gate := NewFixedCountLoopGate()
	for _, tt := range []struct {
		index int
		stop  bool
	}{{1, false}, {2, false}, {3, true}} {
		decision, err := decideGate(t, gate, LoopIteration{Index: tt.index, MaxIterations: 3})
		require.NoError(t, err)
		assert.Equal(t, LoopDecision{Stop: tt.stop}, decision, "iteration %d", tt.index)
	}
}

func TestLoopGateDecidesWithUntil(t *testing.T) {
	tests := []struct {
		name  string
		until any
		want  LoopDecision
	}{
		{
			name:  "bool",
			until: func(contexttest.Context) (bool, error) { return true, nil },
			want:  LoopDecision{Stop: true},
		},
		{
			name: "decision with a reason",
			until: func(contexttest.Context) (untilResult, error) {
				return untilResult{stop: false, reason: "error 0.1"}, nil
			},
			want: LoopDecision{Stop: false, Reason: "error 0.1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gate, err := NewLoopGate(tt.until, decideUntilResult)
			require.NoError(t, err)
			decision, err := decideGate(t, gate, LoopIteration{Index: 1, MaxIterations: 3})
			require.NoError(t, err)
			assert.Equal(t, tt.want, decision)
		})
	}
}

func TestLoopGateFailures(t *testing.T) {
	untilErr := errors.New("model unavailable")
	tests := []struct {
		name  string
		until any
		index int
		// retry says the failure is the until function's own error, which retries.
		retry        bool
		wantMessage  string
		wantDecision *LoopDecision
	}{
		{
			name:        "error from until",
			until:       func(contexttest.Context) (bool, error) { return false, untilErr },
			index:       1,
			retry:       true,
			wantMessage: "model unavailable",
		},
		{
			name:        "result that is no decision",
			until:       func(contexttest.Context) (int, error) { return 1, nil },
			index:       1,
			wantMessage: "not a decision",
		},
		{
			name: "continue at the last iteration",
			until: func(contexttest.Context) (untilResult, error) {
				return untilResult{reason: "error 0.1"}, nil
			},
			index:        3,
			wantMessage:  "loop condition remained false at max_iterations=3: error 0.1",
			wantDecision: &LoopDecision{Reason: "error 0.1"},
		},
		{
			name: "reason with a NUL",
			until: func(contexttest.Context) (untilResult, error) {
				return untilResult{stop: true, reason: "a\x00b"}, nil
			},
			index:       1,
			wantMessage: "the reason of a loop decision cannot hold a NUL character",
		},
		{
			name: "reason that is not UTF-8",
			until: func(contexttest.Context) (untilResult, error) {
				return untilResult{stop: true, reason: "\xff"}, nil
			},
			index:       1,
			wantMessage: "the reason of a loop decision must be valid UTF-8",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gate, err := NewLoopGate(tt.until, decideUntilResult)
			require.NoError(t, err)
			_, err = decideGate(t, gate, LoopIteration{Index: tt.index, MaxIterations: 3})
			require.EqualError(t, err, tt.wantMessage)
			var failure *GateFailure
			if tt.retry {
				assert.False(t, errors.As(err, &failure), "an error of until retries")
				assert.ErrorIs(t, err, untilErr)
				return
			}
			require.ErrorAs(t, err, &failure)
			assert.Equal(t, tt.wantDecision, failure.Decision)
		})
	}
}

func TestNewLoopGateRejectsAFunctionWithNoResult(t *testing.T) {
	_, err := NewLoopGate(func(contexttest.Context) error { return nil }, decideUntilResult)
	assert.ErrorContains(t, err, "returns only an error, and an until function returns a decision")
}

func TestLoopGateRunsOnlyThroughDecide(t *testing.T) {
	err := NewFixedCountLoopGate().Execute(context.Background(), nil, nil, NoExecutionTimeout)
	assert.EqualError(t, err, "the gate of a task loop runs through LoopGate.Decide, not Execute")
}
