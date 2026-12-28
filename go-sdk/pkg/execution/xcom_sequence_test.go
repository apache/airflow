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
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/sdk"
)

var testSequenceRef = xcomSequenceRef{
	dagID:  "loop_dag",
	runID:  "run1",
	taskID: "refine.evaluate",
	key:    sdk.XComReturnValueKey,
}

// sequenceReply is one answer of the supervisor that newSequenceTestClient fakes.
type sequenceReply struct {
	body, errBody map[string]any
}

func okReply(body map[string]any) sequenceReply { return sequenceReply{body: body} }

func errReply(code string) sequenceReply {
	return sequenceReply{errBody: map[string]any{
		"type":   "ErrorResponse",
		"error":  code,
		"detail": map[string]any{"msg": "supervisor said no"},
	}}
}

// newSequenceTestClient returns a client whose supervisor gives replies, one per request in
// order, and a function that returns the requests it was sent.
func newSequenceTestClient(
	t *testing.T,
	replies ...sequenceReply,
) (*CoordinatorClient, func() []map[string]any) {
	t.Helper()
	comm, sent := newScriptedComm(t, replies...)
	return NewCoordinatorClient(comm, testTIID), sent
}

// newScriptedComm returns a comm whose supervisor gives replies, one per request in order, and a
// function that returns the requests it was sent. The supervisor answers a request only once it
// reads it, since the comm drops a reply that arrives before its request.
func newScriptedComm(
	t *testing.T,
	replies ...sequenceReply,
) (*CoordinatorComm, func() []map[string]any) {
	t.Helper()
	reqR, reqW := io.Pipe()
	respR, respW := io.Pipe()
	t.Cleanup(func() {
		reqR.Close()
		reqW.Close()
		respR.Close()
		respW.Close()
	})
	var mu sync.Mutex
	var sent []map[string]any
	go func() {
		for _, reply := range replies {
			frame, err := readFrame(reqR)
			if err != nil {
				return
			}
			mu.Lock()
			sent = append(sent, rawToMap(t, frame.Body))
			mu.Unlock()
			payload := encodeResponseFrame(t, frame.ID, reply.body, reply.errBody)
			if err := writeFrame(respW, payload); err != nil {
				return
			}
		}
		// No reply is left, so a further request fails to be written instead of waiting.
		reqR.Close()
		respW.Close()
	}()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewCoordinatorComm(respR, reqW, logger), func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		return append([]map[string]any(nil), sent...)
	}
}

func TestXComSequenceLen(t *testing.T) {
	tests := []struct {
		name              string
		previousIteration bool
		want              map[string]any
	}{
		{
			name: "this iteration",
			want: map[string]any{
				"type":    "GetXComCount",
				"dag_id":  "loop_dag",
				"run_id":  "run1",
				"task_id": "refine.evaluate",
				"key":     "return_value",
			},
		},
		{
			name:              "previous iteration",
			previousIteration: true,
			want: map[string]any{
				"type":               "GetXComCount",
				"dag_id":             "loop_dag",
				"run_id":             "run1",
				"task_id":            "refine.evaluate",
				"key":                "return_value",
				"previous_iteration": true,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client, sent := newSequenceTestClient(t,
				okReply(map[string]any{"type": "XComCountResponse", "len": 3}),
			)
			ref := testSequenceRef
			ref.previousIteration = tc.previousIteration
			seq := newXComSequence(context.Background(), client, ref)

			for range 2 {
				n, err := seq.Len()
				require.NoError(t, err)
				assert.Equal(t, 3, n)
			}
			assert.Equal(t, []map[string]any{tc.want}, sent(), "the count is asked for once")
		})
	}
}

func TestXComSequenceLenAsksAgainAfterAFailure(t *testing.T) {
	client, sent := newSequenceTestClient(t,
		errReply("API_SERVER_ERROR"),
		okReply(map[string]any{"type": "XComCountResponse", "len": 2}),
	)
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	_, err := seq.Len()
	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)

	n, err := seq.Len()
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Len(t, sent(), 2)
}

func TestXComSequenceAt(t *testing.T) {
	tests := []struct {
		name              string
		offset            int
		previousIteration bool
		want              map[string]any
	}{
		{
			name:   "offset from the start",
			offset: 0,
			want: map[string]any{
				"type":    "GetXComSequenceItem",
				"dag_id":  "loop_dag",
				"run_id":  "run1",
				"task_id": "refine.evaluate",
				"key":     "return_value",
				"offset":  int8(0),
			},
		},
		{
			name:              "offset in the previous iteration",
			offset:            2,
			previousIteration: true,
			want: map[string]any{
				"type":               "GetXComSequenceItem",
				"dag_id":             "loop_dag",
				"run_id":             "run1",
				"task_id":            "refine.evaluate",
				"key":                "return_value",
				"offset":             int8(2),
				"previous_iteration": true,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client, sent := newSequenceTestClient(t, okReply(map[string]any{
				"type": "XComSequenceIndexResult",
				"root": map[string]any{"estimate": 1.5},
			}))
			ref := testSequenceRef
			ref.previousIteration = tc.previousIteration
			seq := newXComSequence(context.Background(), client, ref)

			got, err := seq.At(tc.offset)
			require.NoError(t, err)
			assert.Equal(t, map[string]any{"estimate": 1.5}, got)
			assert.Equal(t, []map[string]any{tc.want}, sent())
		})
	}
}

func TestXComSequenceRejectsANegativeOffsetOrBoundWithoutAskingTheSupervisor(t *testing.T) {
	tests := []struct {
		name string
		read func(seq sdk.XComSequence) error
		want string
	}{
		{
			name: "At",
			read: func(seq sdk.XComSequence) error { _, err := seq.At(-1); return err },
			want: "xcom sequence: offset -1 is negative; offsets count from 0",
		},
		{
			name: "UnmarshalAt",
			read: func(seq sdk.XComSequence) error { var out any; return seq.UnmarshalAt(-2, &out) },
			want: "xcom sequence: offset -2 is negative; offsets count from 0",
		},
		{
			name: "Slice start",
			read: func(seq sdk.XComSequence) error { _, err := seq.Slice(-1, 3); return err },
			want: "xcom sequence: slice start -1 is negative; offsets count from 0",
		},
		{
			name: "Slice stop",
			read: func(seq sdk.XComSequence) error { _, err := seq.Slice(0, -3); return err },
			want: "xcom sequence: slice stop -3 is negative; offsets count from 0",
		},
		{
			name: "UnmarshalSlice",
			read: func(seq sdk.XComSequence) error { var out []int; return seq.UnmarshalSlice(-1, 1, &out) },
			want: "xcom sequence: slice start -1 is negative; offsets count from 0",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client, sent := newSequenceTestClient(t)
			seq := newXComSequence(context.Background(), client, testSequenceRef)

			assert.EqualError(t, tc.read(seq), tc.want)
			assert.Empty(t, sent())
		})
	}
}

func TestXComSequenceAtNoValue(t *testing.T) {
	client, _ := newSequenceTestClient(t, errReply("XCOM_NOT_FOUND"))
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	_, err := seq.At(7)
	require.ErrorIs(t, err, sdk.XComNotFound)
	assert.EqualError(
		t, err, `xcom not found: task "refine.evaluate" has no "return_value" value at offset 7`,
	)
}

func TestXComSequenceAtErrorPassThrough(t *testing.T) {
	client, _ := newSequenceTestClient(t, errReply("API_SERVER_ERROR"))
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	_, err := seq.At(0)
	assert.NotErrorIs(t, err, sdk.XComNotFound)
	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
}

func TestXComSequenceUnmarshalAt(t *testing.T) {
	type metrics struct {
		Estimate float64 `json:"estimate"`
		Error    float64 `json:"error"`
	}
	client, _ := newSequenceTestClient(t,
		okReply(map[string]any{
			"type": "XComSequenceIndexResult",
			"root": map[string]any{"estimate": 1.5, "error": 0.25},
		}),
		errReply("XCOM_NOT_FOUND"),
	)
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	var got metrics
	require.NoError(t, seq.UnmarshalAt(0, &got))
	assert.Equal(t, metrics{Estimate: 1.5, Error: 0.25}, got)

	untouched := metrics{Estimate: 9}
	require.ErrorIs(t, seq.UnmarshalAt(7, &untouched), sdk.XComNotFound)
	assert.Equal(t, metrics{Estimate: 9}, untouched)
}

func TestXComSequencePushedAsItsValues(t *testing.T) {
	client, sent := newSequenceTestClient(t,
		okReply(map[string]any{
			"type": "XComSequenceSliceResult",
			"root": []any{1, "two", map[string]any{"three": 3}},
		}),
		okReply(map[string]any{"type": "OKResponse"}),
	)
	ref := testSequenceRef
	ref.previousIteration = true
	seq := newXComSequence(context.Background(), client, ref)

	ti := sdk.TaskInstance{DagID: "loop_dag", RunID: "run1", TaskID: "report"}
	require.NoError(t, client.PushXCom(
		context.Background(), ti, sdk.XComReturnValueKey, map[string]any{"history": seq},
	))

	requests := sent()
	require.Len(t, requests, 2)
	assert.Equal(t, map[string]any{
		"type":               "GetXComSequenceSlice",
		"dag_id":             "loop_dag",
		"run_id":             "run1",
		"task_id":            "refine.evaluate",
		"key":                "return_value",
		"start":              nil,
		"stop":               nil,
		"step":               nil,
		"previous_iteration": true,
	}, requests[0])
	assert.Equal(t, "SetXCom", requests[1]["type"])
	assert.EqualValues(t, map[string]any{
		"history": []any{int8(1), "two", map[string]any{"three": int8(3)}},
	}, requests[1]["value"])
}

func sliceReply(values ...any) sequenceReply {
	return okReply(map[string]any{"type": "XComSequenceSliceResult", "root": values})
}

func TestXComSequenceSlice(t *testing.T) {
	tests := []struct {
		name              string
		start, stop       int
		previousIteration bool
		reply             []any
		want              []any
	}{
		{
			name: "a range", start: 1, stop: 3,
			reply: []any{"b", "c"}, want: []any{"b", "c"},
		},
		{
			name: "a stop past the end is clamped by the supervisor", start: 2, stop: 100,
			reply: []any{"c"}, want: []any{"c"},
		},
		{
			name: "a start past the end", start: 50, stop: 60,
			reply: []any{}, want: []any{},
		},
		{
			name: "nulls are elements", start: 0, stop: 3,
			reply: []any{nil, 1, nil}, want: []any{nil, int64(1), nil},
		},
		{
			name: "the previous iteration", start: 0, stop: 1, previousIteration: true,
			reply: []any{"a"}, want: []any{"a"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client, sent := newSequenceTestClient(t, sliceReply(tc.reply...))
			ref := testSequenceRef
			ref.previousIteration = tc.previousIteration
			seq := newXComSequence(context.Background(), client, ref)

			got, err := seq.Slice(tc.start, tc.stop)

			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			want := map[string]any{
				"type":    "GetXComSequenceSlice",
				"dag_id":  "loop_dag",
				"run_id":  "run1",
				"task_id": "refine.evaluate",
				"key":     "return_value",
				"start":   int8(tc.start),
				"stop":    int8(tc.stop),
				"step":    nil,
			}
			if tc.previousIteration {
				want["previous_iteration"] = true
			}
			requests := sent()
			require.Len(t, requests, 1)
			assert.EqualValues(t, want, requests[0])
		})
	}
}

func TestXComSequenceSliceOfNothingAsksNothing(t *testing.T) {
	for _, bounds := range [][2]int{{3, 3}, {5, 2}, {0, 0}} {
		client, sent := newSequenceTestClient(t)
		seq := newXComSequence(context.Background(), client, testSequenceRef)

		got, err := seq.Slice(bounds[0], bounds[1])

		require.NoError(t, err)
		assert.Equal(t, []any{}, got)
		assert.Empty(t, sent())
	}
}

func TestXComSequenceSliceErrors(t *testing.T) {
	client, _ := newSequenceTestClient(t, errReply("API_SERVER_ERROR"))
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	_, err := seq.Slice(0, 2)

	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
}

func TestXComSequenceUnmarshalSlice(t *testing.T) {
	type metrics struct {
		Estimate float64 `json:"estimate"`
	}
	t.Run("into pointers, with nulls", func(t *testing.T) {
		client, _ := newSequenceTestClient(t, sliceReply(1, nil, 3))
		seq := newXComSequence(context.Background(), client, testSequenceRef)

		var got []*int
		require.NoError(t, seq.UnmarshalSlice(0, 3, &got))

		one, three := 1, 3
		assert.Equal(t, []*int{&one, nil, &three}, got)
	})
	t.Run("into structs", func(t *testing.T) {
		client, _ := newSequenceTestClient(t,
			sliceReply(map[string]any{"estimate": 1.5}, map[string]any{"estimate": 2.5}))
		seq := newXComSequence(context.Background(), client, testSequenceRef)

		var got []metrics
		require.NoError(t, seq.UnmarshalSlice(0, 2, &got))

		assert.Equal(t, []metrics{{1.5}, {2.5}}, got)
	})
	t.Run("an element of the wrong type", func(t *testing.T) {
		client, _ := newSequenceTestClient(t, sliceReply("a"))
		seq := newXComSequence(context.Background(), client, testSequenceRef)

		var got []int
		err := seq.UnmarshalSlice(0, 1, &got)

		var typeErr *json.UnmarshalTypeError
		assert.ErrorAs(t, err, &typeErr)
	})
	t.Run("a failed read leaves out untouched", func(t *testing.T) {
		client, _ := newSequenceTestClient(t, errReply("API_SERVER_ERROR"))
		seq := newXComSequence(context.Background(), client, testSequenceRef)

		got := []int{9}
		assert.Error(t, seq.UnmarshalSlice(0, 1, &got))
		assert.Equal(t, []int{9}, got)
	})
	t.Run("out is not a pointer", func(t *testing.T) {
		client, _ := newSequenceTestClient(t, sliceReply(1))
		seq := newXComSequence(context.Background(), client, testSequenceRef)

		var got []int
		assert.Error(t, seq.UnmarshalSlice(0, 1, got))
	})
}

func numbers(from, to int) []any {
	values := make([]any, 0, to-from)
	for i := from; i < to; i++ {
		values = append(values, i)
	}
	return values
}

func TestXComSequenceAllReadsInPages(t *testing.T) {
	client, sent := newSequenceTestClient(t,
		sliceReply(numbers(0, 100)...),
		sliceReply(numbers(100, 200)...),
		sliceReply(numbers(200, 250)...),
	)
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	var got []any
	for v, err := range seq.All() {
		require.NoError(t, err)
		got = append(got, v)
	}

	assert.Len(t, got, 250)
	for i, v := range got {
		assert.EqualValues(t, i, v)
	}
	requests := sent()
	require.Len(t, requests, 3, "250 elements in pages of 100")
	for i, r := range requests {
		assert.Equal(t, "GetXComSequenceSlice", r["type"])
		assert.EqualValues(t, i*100, r["start"])
		assert.EqualValues(t, i*100+100, r["stop"])
	}
}

func TestXComSequenceAllOfWholePagesAsksForTheEmptyPageToEnd(t *testing.T) {
	client, sent := newSequenceTestClient(t, sliceReply(numbers(0, 100)...), sliceReply())
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	n := 0
	for _, err := range seq.All() {
		require.NoError(t, err)
		n++
	}

	assert.Equal(t, 100, n)
	assert.Len(t, sent(), 2)
}

func TestXComSequenceAllOfNothing(t *testing.T) {
	client, sent := newSequenceTestClient(t, sliceReply())
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	for range seq.All() {
		t.Fatal("an empty sequence yields nothing")
	}

	assert.Len(t, sent(), 1)
}

func TestXComSequenceAllYieldsTheErrorAndStops(t *testing.T) {
	client, sent := newSequenceTestClient(t,
		sliceReply(numbers(0, 100)...), errReply("API_SERVER_ERROR"))
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	var got []any
	var errs []error
	for v, err := range seq.All() {
		if err != nil {
			assert.Nil(t, v)
			errs = append(errs, err)
			continue
		}
		got = append(got, v)
	}

	assert.Len(t, got, 100)
	require.Len(t, errs, 1, "the loop ends after the error")
	var apiErr *APIError
	require.ErrorAs(t, errs[0], &apiErr)
	assert.Len(t, sent(), 2)
}

func TestXComSequenceAllStopsReadingWhenTheLoopBreaks(t *testing.T) {
	client, sent := newSequenceTestClient(t, sliceReply(numbers(0, 100)...))
	seq := newXComSequence(context.Background(), client, testSequenceRef)

	for v, err := range seq.All() {
		require.NoError(t, err)
		if v == int64(4) {
			break
		}
	}

	assert.Len(t, sent(), 1, "the next page is not asked for")
}
