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

package airflow

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
)

func TestContextLoopReadsTheIterationTheTaskRunsIn(t *testing.T) {
	logger, client, ti, dagRun := testValues()
	run := &sdkcontext.LoopRun{
		Index:         2,
		MaxIterations: 5,
		ReadPrevious:  func(context.Context) (any, error) { return 1.5, nil },
	}
	actx := NewContext(
		context.WithValue(context.Background(), sdkcontext.LoopRunKey, run),
		logger, client, ti, dagRun,
	)

	loop, err := actx.Loop()
	require.NoError(t, err)
	assert.Equal(t, Loop{Index: 2, MaxIterations: 5, Previous: 1.5}, loop)

	_, err = NewContext(context.Background(), logger, client, ti, dagRun).Loop()
	require.ErrorIs(t, err, NotInLoop)
	assert.ErrorContains(t, err, `task "transform"`)
}

func TestDecideLoop(t *testing.T) {
	tests := []struct {
		name    string
		result  any
		want    bundle.LoopDecision
		wantErr string
	}{
		{name: "bool", result: true, want: bundle.LoopDecision{Stop: true}},
		{
			name:   "LoopDecision",
			result: LoopDecision{Stop: false, Reason: "error 0.5"},
			want:   bundle.LoopDecision{Stop: false, Reason: "error 0.5"},
		},
		{
			name:    "anything else",
			result:  1,
			wantErr: "an until function returns airflow.LoopDecision or bool, not int",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decideLoop(tt.result)
			if tt.wantErr != "" {
				assert.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
