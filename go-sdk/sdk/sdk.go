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
	"context"
	"math"
	"time"
)

const (
	// VariableEnvPrefix is the environment-variable prefix used as a local
	// fallback for Variable lookups. GetVariable first checks the process
	// environment for VariableEnvPrefix plus the uppercased key (so key
	// "my_var" is read from AIRFLOW_VAR_MY_VAR) before asking Airflow,
	// mirroring the Python SDK and making local development and tests easy.
	VariableEnvPrefix = "AIRFLOW_VAR_"

	// ConnectionEnvPrefix is the matching prefix for Connections. The
	// connection env fallback is not wired up yet, so it is currently unused.
	ConnectionEnvPrefix = "AIRFLOW_CONN_"

	// XComReturnValueKey is the key Airflow uses for a task's returned value.
	XComReturnValueKey = "return_value"
)

// NeverExpire, passed to [WithRetention], exempts a task state key from expiry:
// it is kept until deleted or until its Dag run is removed. It is the Go
// equivalent of the Python SDK's “NEVER_EXPIRE“.
const NeverExpire = time.Duration(math.MaxInt64)

// VariableClient reads, writes, and deletes Airflow Variables.
//
// Go has no function overloading, so the "give me the raw string" and
// "give me a decoded struct" cases are split into two methods rather
// than one polymorphic call: GetVariable returns the raw string,
// UnmarshalJSONVariable decodes a JSON-encoded variable into a
// caller-supplied pointer. This mirrors the std-lib split between
// os.LookupEnv and json.Unmarshal — each method has one job, and the
// caller picks based on how the variable was stored.
type VariableClient interface {
	// GetVariable returns the value of an Airflow Variable.
	//
	// It first looks in the process environment for the appropriately named
	// variable and, if absent, asks Airflow through the coordinator.
	//
	// If the variable is not found error will be a wrapped ``VariableNotFound``:
	//
	//		val, err := client.GetVariable(ctx, "my-var")
	//		if errors.Is(err, VariableNotFound) {
	//				// Handle not found, set default, return custom error etc
	//		} else {
	//				// Other errors here, such as transport timeouts etc.
	//		}
	GetVariable(ctx context.Context, key string) (string, error)

	// UnmarshalJSONVariable fetches a variable and unmarshals its value into
	// pointer via json.Unmarshal. Use this when the variable was stored as a
	// JSON object, array, or number; for plain string variables call
	// GetVariable directly.
	//
	// pointer must be a non-nil pointer, as required by encoding/json.
	UnmarshalJSONVariable(ctx context.Context, key string, pointer any) error

	// SetVariable stores value under key, creating the Variable or replacing
	// an existing one. An empty description is sent as null, which clears any
	// description the Variable already had.
	//
	// The value is stored as-is: encode structured data (for example with
	// json.Marshal) before storing it. A value supplied by a secrets backend
	// (for example an AIRFLOW_VAR_<KEY> environment variable) still takes
	// precedence over the stored value when the Variable is read back.
	SetVariable(ctx context.Context, key, value, description string) error

	// DeleteVariable removes the Variable stored under key.
	DeleteVariable(ctx context.Context, key string) error
}

// ConnectionClient reads Airflow Connections.
type ConnectionClient interface {
	// GetConnection returns the value of an Airflow Connection.
	//
	// If the conn is not found error will be a wrapped ``ConnectionNotFound``:
	//
	//		conn, err := client.GetConnection(ctx, "my-db")
	//		if errors.Is(err, ConnectionNotFound) {
	//				// Handle not found, set default, return custom error etc
	//		} else {
	//				// Other errors here, such as transport timeouts etc.
	//		}
	GetConnection(ctx context.Context, connID string) (Connection, error)
}

// XComClient reads and writes XCom values. Most tasks never need this: to
// publish a result, return a value from the task function and the runtime
// pushes it as the return-value XCom. Reach for these methods only to read
// another task's XCom, or to push under a custom key.
type XComClient interface {
	// GetXCom returns the value stored under key by the task identified by
	// dagID/runID/taskID, or nil if none was pushed.
	//
	// A nil mapIndex reads the task's result, which depends on whether the task
	// is mapped, as its definition in the Dag says, not on how many instances it
	// ran:
	//
	//   - For a task that is not mapped, nil reads its value.
	//   - For a mapped task, nil reads the values of all its instances as a
	//     []any ordered by map index. Instances that pushed nothing are left
	//     out. If none pushed a value, including when the task expanded to no
	//     instances, the result is nil.
	//
	// A map index reads that one instance's value. One that selects no task
	// instance of the task, such as any map index of a task that is not
	// mapped, reads nil.
	//
	// value is reserved for future typed decoding and is currently ignored; the
	// stored value is returned as the first result instead.
	GetXCom(
		ctx context.Context,
		dagID, runID, taskID string,
		mapIndex *int,
		key string,
		value any,
	) (any, error)

	// PushXCom stores value under key for the given task instance ti.
	//
	// value is stored as encoding/json writes it, so json struct tags and
	// MarshalJSON methods apply: a time.Time is stored as an RFC 3339 string
	// and a byte slice as a base64 string, which GetXCom returns as a string.
	// A Go float is stored as a float, also when it has no fractional part,
	// such as 5.0. Only its Go type tells such a number apart from an integer.
	// When that type is not known, a number is stored as an integer if it is
	// written without a fractional part or an exponent. This is the case for a
	// number that a method such as MarshalJSON writes, and rarely for others, such
	// as one in a struct field with the embed tag option of Go 1.27. nil,
	// including a nil pointer, slice or map, is allowed and is pushed as null. A
	// value that json.Marshal rejects, such as a non-finite float, is rejected
	// before it is sent, and so is an integer that fits in neither int64 nor
	// uint64, or a number past the range of a float64.
	PushXCom(ctx context.Context, ti TaskInstance, key string, value any) error
}

// TaskStateStoreClient exposes the task state store of the running task
// instance.
type TaskStateStoreClient interface {
	// TaskStateStore returns the store scoped to this task instance.
	TaskStateStore() TaskStateStore
}

// TaskStateStore reads and writes a key/value store private to the running task
// instance. The store is keyed by dag_id, run_id, task_id, and map_index but
// not try_number, so a value written by one attempt is readable by the next — a
// task can record progress and resume after a retry.
type TaskStateStore interface {
	// Get returns the value stored under key for this task instance.
	//
	// If the key is not found error will be a wrapped ``TaskStateNotFound``:
	//
	//		store := client.TaskStateStore()
	//		val, err := store.Get(ctx, "checkpoint")
	//		if errors.Is(err, TaskStateNotFound) {
	//				// Handle not found, set default, return custom error etc
	//		} else {
	//				// Other errors here, such as transport timeouts etc.
	//		}
	Get(ctx context.Context, key string) (any, error)

	// UnmarshalJSONValue fetches a task state value and unmarshals it into
	// pointer via json.Unmarshal. Use it to read a value back into its Go
	// type; pointer must be a non-nil pointer.
	//
	// The name keeps the UnmarshalJSON prefix of [VariableClient] without
	// colliding with encoding/json's UnmarshalJSON, whose signature go vet
	// enforces on any method of that name.
	UnmarshalJSONValue(ctx context.Context, key string, pointer any) error

	// Set stores value under key, creating or replacing the entry. Without
	// [WithRetention] the key expires per the deployment's
	// “[state_store] default_retention_days“; if that setting is invalid or
	// absent the write fails.
	//
	// value must be non-nil. Apart from that, it is stored, and rejected, by
	// the rules [XComClient.PushXCom] documents, so UnmarshalJSONValue reads it
	// back into the same Go type. Get returns the stored form instead.
	Set(ctx context.Context, key string, value any, opts ...SetOption) error

	// Delete removes the value stored under key. Deleting a key that does not
	// exist is not an error.
	Delete(ctx context.Context, key string) error

	// Clear removes every key stored for this task instance.
	Clear(ctx context.Context) error
}

// SetOptions carries the options a [TaskStateStore.Set] call was given.
type SetOptions struct {
	// Retention is nil unless the caller passed [WithRetention], which is what
	// tells Set to follow the deployment default instead.
	Retention *time.Duration
}

// SetOption overrides a default of [TaskStateStore.Set].
type SetOption func(*SetOptions)

// WithRetention sets how long a key is kept, counted from the write. It must be
// positive or [NeverExpire]; zero or negative is rejected.
func WithRetention(retention time.Duration) SetOption {
	return func(opts *SetOptions) {
		opts.Retention = &retention
	}
}

// RenderedMapIndexClient labels the running task instance in the Airflow UI, as Python's
// map_index_template does. It is not part of [Client], so a fake client that implements Client
// keeps compiling; the client the runtime gives a task implements both. See
// airflow.SetRenderedMapIndex.
type RenderedMapIndexClient interface {
	// SetRenderedMapIndex sets the label of the running task instance, which Airflow shows in
	// place of its map index. The server refuses an empty label.
	SetRenderedMapIndex(ctx context.Context, label string) error
}

// Client is the full task-facing API: read/write Variables, read Connections,
// read/write XCom, and read/write the task state store. A task gets one from
// its airflow.Context by calling actx.Client(). A helper that needs only one
// capability can take the narrower VariableClient, ConnectionClient,
// XComClient, or TaskStateStoreClient instead.
type Client interface {
	VariableClient
	ConnectionClient
	XComClient
	TaskStateStoreClient
}
