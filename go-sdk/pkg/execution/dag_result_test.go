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
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/internal/contexttest"
	"github.com/apache/airflow/go-sdk/sdk"
)

// pushXComFor pushes one XCom for ti through a client whose running task is self, and returns the
// SetXCom it sent.
func pushXComFor(t *testing.T, self *sdk.TaskInstance, ti sdk.TaskInstance) map[string]any {
	t.Helper()
	var responses bytes.Buffer
	require.NoError(
		t,
		writeFrame(
			&responses,
			encodeResponseFrame(t, 0, map[string]any{"type": "OKResponse"}, nil),
		),
	)
	var requests bytes.Buffer
	comm := NewCoordinatorComm(
		&responses,
		&requests,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	client := NewCoordinatorClient(comm, testTIID)
	client.dagResultOf = self

	require.NoError(t, client.PushXCom(context.Background(), ti, "k", 1))
	sent, err := readFrame(&requests)
	require.NoError(t, err)
	return rawToMap(t, sent.Body)
}

func TestPushXComMarksTheXComsOfADagResultTaskForItself(t *testing.T) {
	zero, two := 0, 2
	self := sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "t", MapIndex: &zero}

	for name, ti := range map[string]sdk.TaskInstance{
		"the running task":                  self,
		"the running task at another index": {DagID: "d", RunID: "r", TaskID: "t", MapIndex: &two},
		"the running task with no index":    {DagID: "d", RunID: "r", TaskID: "t"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, true, pushXComFor(t, &self, ti)["dag_result"])
		})
	}
}

func TestPushXComLeavesUnmarkedAnXComForAnotherTaskOrNoResult(t *testing.T) {
	self := sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "t"}

	for name, tc := range map[string]struct {
		self *sdk.TaskInstance
		ti   sdk.TaskInstance
	}{
		"another task":                  {&self, sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "extract"}},
		"another Dag":                   {&self, sdk.TaskInstance{DagID: "other", RunID: "r", TaskID: "t"}},
		"another run":                   {&self, sdk.TaskInstance{DagID: "d", RunID: "manual__1", TaskID: "t"}},
		"a task that is not the result": {nil, self},
	} {
		t.Run(name, func(t *testing.T) {
			assert.NotContains(t, pushXComFor(t, tc.self, tc.ti), "dag_result")
		})
	}
}

func TestServeMarksTheReturnValueOfADagResultTaskEndToEnd(t *testing.T) {
	for _, returnsDagResult := range []bool{true, false} {
		task, err := bundle.NewTaskFunction(func(contexttest.Context) (int, error) {
			return 16, nil
		})
		require.NoError(t, err)

		requests, terminal := serveTask(t, "total", task, nil, map[string]any{
			"returns_dag_result": returnsDagResult,
		}, answerAll)

		assert.Equal(t, "SucceedTask", terminal["type"])
		require.Len(t, requests, 1)
		assert.Equal(t, "return_value", requests[0]["key"])
		if returnsDagResult {
			assert.Equal(t, true, requests[0]["dag_result"])
		} else {
			assert.NotContains(t, requests[0], "dag_result")
		}
	}
}
