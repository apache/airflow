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
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// NotInLoop is what [Context.Loop] reports for a task that does not run in a task loop. Check it
// with errors.Is(err, airflow.NotInLoop).
var NotInLoop = sdk.NotInLoop

// Loop is the iteration of a task loop that a task runs in, as [Context.Loop] returns it. See
// [sdk.Loop].
type Loop = sdk.Loop

// Loop returns the loop iteration that the task runs in, for a task in the body of a loop or the
// loop's gate:
//
//	loop, err := actx.Loop()
//	if err != nil {
//		return 0, err
//	}
//	actx.Logger().Info("refining", "iteration", loop.Index, "of", loop.MaxIterations)
//
// From the second iteration on, Loop reads the previous iteration's result, so it can fail as a
// read of an XCom can. It reads the result once per task run and keeps it, so a second call makes
// no request. A task that is not in a loop gets an error that wraps [NotInLoop].
func (c Context) Loop() (Loop, error) { return sdkcontext.ReadLoop(c, c.values.ti.TaskID) }
