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
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"sync"

	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// xcomSequenceRef names the values a sequence reads. The server decides which rows they are and
// in what order, so a sequence never resolves a map index or an iteration itself.
type xcomSequenceRef struct {
	dagID, runID, taskID, key string
	// previousIteration reads the loop iteration before the caller's, which the server works out
	// from the caller's token.
	previousIteration bool
}

// xcomSequence serves sdk.XComSequence with one supervisor call per read.
type xcomSequence struct {
	ctx    context.Context
	client *CoordinatorClient
	ref    xcomSequenceRef

	mu sync.Mutex
	// length is cached once counted: every producer the reading task reads has finished, so the
	// count cannot change while it runs. A failed count is not cached.
	length  int
	counted bool
}

var (
	_ sdk.XComSequence = (*xcomSequence)(nil)
	_ json.Marshaler   = (*xcomSequence)(nil)
)

// newXComSequence returns a sequence over ref whose reads use ctx, the context of the handler it
// is given to.
func newXComSequence(
	ctx context.Context,
	client *CoordinatorClient,
	ref xcomSequenceRef,
) *xcomSequence {
	return &xcomSequence{ctx: ctx, client: client, ref: ref}
}

func (s *xcomSequence) Len() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counted {
		return s.length, nil
	}
	resp, err := s.client.comm.Communicate(s.ctx, genmodels.GetXComCount{
		DagID:             s.ref.dagID,
		RunID:             s.ref.runID,
		TaskID:            s.ref.taskID,
		Key:               s.ref.key,
		PreviousIteration: s.ref.previousIteration,
	})
	if err != nil {
		return 0, err
	}
	var result genmodels.XComCountResponse
	if err := decodeBody(resp, &result); err != nil {
		return 0, fmt.Errorf("decoding XCom count: %w", err)
	}
	s.length, s.counted = result.Len, true
	return s.length, nil
}

// xcomSequencePageSize is how many values All asks for in one call.
const xcomSequencePageSize = 100

func (s *xcomSequence) At(offset int) (any, error) {
	if offset < 0 {
		return nil, fmt.Errorf(
			"xcom sequence: offset %d is negative; offsets count from 0", offset,
		)
	}
	resp, err := s.client.comm.Communicate(s.ctx, genmodels.GetXComSequenceItem{
		DagID:             s.ref.dagID,
		RunID:             s.ref.runID,
		TaskID:            s.ref.taskID,
		Key:               s.ref.key,
		Offset:            offset,
		PreviousIteration: s.ref.previousIteration,
	})
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.Err == errCodeXComNotFound {
			return nil, fmt.Errorf(
				"%w: task %q has no %q value at offset %d",
				sdk.XComNotFound, s.ref.taskID, s.ref.key, offset,
			)
		}
		return nil, err
	}
	var result genmodels.XComSequenceIndexResult
	if err := decodeBody(resp, &result); err != nil {
		return nil, fmt.Errorf("decoding XCom sequence item: %w", err)
	}
	return result.Root, nil
}

func (s *xcomSequence) UnmarshalAt(offset int, out any) error {
	val, err := s.At(offset)
	if err != nil {
		return err
	}
	return unmarshalDecoded(val, out, "XCom sequence item")
}

func (s *xcomSequence) Slice(start, stop int) ([]any, error) {
	if start < 0 {
		return nil, fmt.Errorf(
			"xcom sequence: slice start %d is negative; offsets count from 0", start,
		)
	}
	if stop < 0 {
		return nil, fmt.Errorf(
			"xcom sequence: slice stop %d is negative; offsets count from 0",
			stop,
		)
	}
	if start >= stop {
		return []any{}, nil
	}
	return s.readSlice(&start, &stop)
}

func (s *xcomSequence) UnmarshalSlice(start, stop int, out any) error {
	values, err := s.Slice(start, stop)
	if err != nil {
		return err
	}
	return unmarshalDecoded(values, out, "XCom sequence slice")
}

func (s *xcomSequence) All() iter.Seq2[any, error] {
	return func(yield func(any, error) bool) {
		for start := 0; ; start += xcomSequencePageSize {
			page, err := s.Slice(start, start+xcomSequencePageSize)
			if err != nil {
				yield(nil, err)
				return
			}
			for _, v := range page {
				if !yield(v, nil) {
					return
				}
			}
			if len(page) < xcomSequencePageSize {
				return
			}
		}
	}
}

// MarshalJSON reads every value with one call, so a sequence returned from a handler or pushed
// as part of an XCom is stored as the array it reads as. Without it, encoding/json would write
// the struct's exported fields, of which there are none, and store {}.
func (s *xcomSequence) MarshalJSON() ([]byte, error) {
	values, err := s.readAll()
	if err != nil {
		return nil, err
	}
	return json.Marshal(values)
}

func (s *xcomSequence) readAll() ([]any, error) {
	// start and stop stay nil, which the supervisor reads as Python's [:].
	return s.readSlice(nil, nil)
}

// readSlice asks for the values from start up to stop, where a nil bound is open. The step stays
// nil, which the supervisor reads as 1.
func (s *xcomSequence) readSlice(start, stop *int) ([]any, error) {
	request := genmodels.GetXComSequenceSlice{
		DagID:             s.ref.dagID,
		RunID:             s.ref.runID,
		TaskID:            s.ref.taskID,
		Key:               s.ref.key,
		PreviousIteration: s.ref.previousIteration,
	}
	if start != nil {
		request.Start = *start
	}
	if stop != nil {
		request.Stop = *stop
	}
	resp, err := s.client.comm.Communicate(s.ctx, request)
	if err != nil {
		return nil, err
	}
	var result genmodels.XComSequenceSliceResult
	if err := decodeBody(resp, &result); err != nil {
		return nil, fmt.Errorf("decoding XCom sequence slice: %w", err)
	}
	values := make([]any, len(result.Root))
	for i, v := range result.Root {
		values[i] = v
	}
	return values, nil
}
