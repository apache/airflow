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

package sdkcontext

import (
	"context"
	"fmt"

	"github.com/apache/airflow/go-sdk/sdk"
)

type (
	loopRunKey      struct{}
	xcomSequenceKey struct{}
)

var (
	// LoopRunKey holds the *LoopRun of a task that runs in a task loop. The coordinator-mode
	// runtime sets it from ti_context.loop, and airflow.Context.Loop reads it. A task outside a
	// loop has none.
	LoopRunKey = loopRunKey{}

	// XComSequenceKey holds the XComSequenceFunc that argument binding builds a lazy sequence
	// with, for a parameter that reads every value of an upstream task.
	XComSequenceKey = xcomSequenceKey{}
)

// LoopRun is the loop iteration that a task runs in.
type LoopRun struct {
	Index         int
	MaxIterations int
	// ReadPrevious returns the result of the loop's terminal task in the iteration before this
	// one: nil at Index 1, and an sdk.XComSequence when the terminal task is mapped. It reads once
	// and keeps a value it read, so every caller in the task gets the same one.
	ReadPrevious func(ctx context.Context) (any, error)
}

// XComSequenceFunc returns a lazy sequence over every value that task taskID stored under key in
// the Dag run of the running task. Its reads use ctx.
type XComSequenceFunc func(ctx context.Context, taskID, key string) sdk.XComSequence

// ReadLoop returns the loop iteration that ctx carries, for airflow.Context.Loop. taskID names the
// task in the error that wraps sdk.NotInLoop, for a task that does not run in a loop.
func ReadLoop(ctx context.Context, taskID string) (sdk.Loop, error) {
	run, ok := ctx.Value(LoopRunKey).(*LoopRun)
	if !ok {
		return sdk.Loop{}, fmt.Errorf("task %q: %w", taskID, sdk.NotInLoop)
	}
	previous, err := run.ReadPrevious(ctx)
	if err != nil {
		return sdk.Loop{}, err
	}
	return sdk.Loop{Index: run.Index, MaxIterations: run.MaxIterations, Previous: previous}, nil
}
