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

// XComSequence is every value a task stored under one key, fetched as it is read: each instance
// of a mapped task in map-index order, or each iteration of a loop body task, read from outside
// the loop, in iteration order. Nothing is fetched until a method is called, as Python's
// LazyXComSequence does, so a handler that needs only the last value reads one.
//
// An instance or iteration that stored nothing adds no value, so offset i need not be map index
// i or iteration i+1.
//
// The runtime builds an XComSequence for the handler it runs, and its methods use that
// handler's context: they fail once Airflow stops the task. It is not generic, because the
// runtime builds it by reflection for a handler registered as fn any; name the element type at
// the read with [XComSequence.UnmarshalAt].
//
// Returned from a handler, or pushed with [XComClient.PushXCom], a sequence is stored as a JSON
// array of every value, read with one call, as Python stores a LazyXComSequence.
type XComSequence interface {
	// Len returns how many values there are.
	Len() (int, error)

	// At returns the value at offset as it arrived, as [XComClient.GetXCom] returns a stored
	// value. Offsets count from 0, and a negative offset counts back from the end. With no value
	// at offset, the error wraps [XComNotFound].
	At(offset int) (any, error)

	// UnmarshalAt decodes the value at offset into out with encoding/json, as
	// [TaskStateStore.UnmarshalJSONValue] decodes a value. out must be a non-nil pointer.
	UnmarshalAt(offset int, out any) error
}
