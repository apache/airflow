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

package sdk

import (
	"errors"
)

// VariableNotFound is an error value used to signal that a variable could not be found (and that there were
// no communication issues with the API server).
//
// See the “GetVariable“ method of [VariableClient] for an example
var VariableNotFound = errors.New("variable not found")

// ConnectionNotFound is an error value used to signal that a connection could not be found (and that there were
// no communication issues with the API server).
//
// See the “GetConnection“ method of [ConnectionClient] for an example
var ConnectionNotFound = errors.New("connection not found")

// XComNotFound is an error value used to signal that an XCom value could not be found (and that there were
// no communication issues with the API server).
//
// [XComClient]'s GetXCom does not return it yet: Airflow reports a missing XCom as a null value, so GetXCom
// returns nil and no error.
var XComNotFound = errors.New("xcom not found")

// TaskStateNotFound is an error value used to signal that a task state value could not be found (and that
// there were no communication issues with the API server).
//
// See the “Get“ method of [TaskStateStore] for an example
var TaskStateNotFound = errors.New("task state not found")

// TaskTimeout is the cause of a task's context when the task runs past its execution_timeout.
// Check errors.Is(context.Cause(ctx), TaskTimeout) to tell a timeout from Airflow stopping the task.
var TaskTimeout = errors.New("task timed out")

// SkipTask ends the task instance as skipped when a handler returns it, or an error that wraps
// it: errors.Is(err, airflow.SkipTask). The handler's result is not pushed. It is named as
// fs.SkipDir is, a sentinel that tells the caller what to do next. Python's AirflowSkipException
// skips too, but only when raised itself, not when it is the cause of another exception.
//
// It lives in package sdk because the runtime that recognises it cannot import package airflow;
// airflow.SkipTask is the same value.
var SkipTask = errors.New("skip this task instance")
