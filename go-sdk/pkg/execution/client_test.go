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
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

const testTIID = "0199e0e5-1b2c-7c3d-8e4f-5a6b7c8d9e0f"

// TestCoordinatorClientGetVariableEnvOverride verifies that an
// AIRFLOW_VAR_<UPPER(key)> environment override short-circuits the comm
// socket.
func TestCoordinatorClientGetVariableEnvOverride(t *testing.T) {
	t.Setenv("AIRFLOW_VAR_MY_KEY", "env_value")

	// A nil reader would panic if the dispatcher ever read; an empty
	// io.Discard write target would silently accept any request. Use both
	// to assert *no* IO occurred by failing if anything is read or written.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(assertNoReadReader{t: t}, assertNoWriteWriter{t: t}, logger)
	client := NewCoordinatorClient(comm, testTIID)

	val, err := client.GetVariable(context.Background(), "my_key")
	require.NoError(t, err)
	assert.Equal(t, "env_value", val)
}

// TestCoordinatorClientGetVariableNoEnvOverride verifies the supervisor
// round trip still runs when no env override is set.
func TestCoordinatorClientGetVariableNoEnvOverride(t *testing.T) {
	responsePayload, err := encodeRequest(0, map[string]any{
		"type":  "VariableResult",
		"key":   "my_key",
		"value": "supervisor_value",
	})
	require.NoError(t, err)

	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	var requestBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
	client := NewCoordinatorClient(comm, testTIID)

	val, err := client.GetVariable(context.Background(), "my_key")
	require.NoError(t, err)
	assert.Equal(t, "supervisor_value", val)
}

// TestCoordinatorClientErrorTranslation verifies that GetVariable,
// GetConnection, and GetXCom translate the supervisor's *_NOT_FOUND error
// codes into the SDK sentinel errors used by task code.
func TestCoordinatorClientErrorTranslation(t *testing.T) {
	tests := []struct {
		name      string
		errorCode string
		sentinel  error
		call      func(client *CoordinatorClient) error
	}{
		{
			name:      "GetVariable maps VARIABLE_NOT_FOUND",
			errorCode: "VARIABLE_NOT_FOUND",
			sentinel:  sdk.VariableNotFound,
			call: func(client *CoordinatorClient) error {
				_, err := client.GetVariable(context.Background(), "missing")
				return err
			},
		},
		{
			name:      "GetConnection maps CONNECTION_NOT_FOUND",
			errorCode: "CONNECTION_NOT_FOUND",
			sentinel:  sdk.ConnectionNotFound,
			call: func(client *CoordinatorClient) error {
				_, err := client.GetConnection(context.Background(), "missing")
				return err
			},
		},
		{
			name:      "GetXCom maps XCOM_NOT_FOUND",
			errorCode: "XCOM_NOT_FOUND",
			sentinel:  sdk.XComNotFound,
			call: func(client *CoordinatorClient) error {
				_, err := client.GetXCom(
					context.Background(), "dag", "run", "task", nil, "missing", nil,
				)
				return err
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, nil, map[string]any{
				"type":   "ErrorResponse",
				"error":  tc.errorCode,
				"detail": map[string]any{"msg": "supervisor said no"},
			})
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
			client := NewCoordinatorClient(comm, testTIID)

			err := tc.call(client)
			require.Error(t, err)
			require.True(
				t,
				errors.Is(err, tc.sentinel),
				"expected errors.Is(%v, %v) to be true", err, tc.sentinel,
			)
		})
	}
}

// TestCoordinatorClientErrorPassThrough verifies that unrelated *APIError
// values (e.g. a generic API_SERVER_ERROR) are returned unchanged.
func TestCoordinatorClientErrorPassThrough(t *testing.T) {
	responsePayload := encodeResponseFrame(t, 0, nil, map[string]any{
		"type":   "ErrorResponse",
		"error":  "API_SERVER_ERROR",
		"detail": map[string]any{"msg": "boom"},
	})
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
	client := NewCoordinatorClient(comm, testTIID)

	_, err := client.GetVariable(context.Background(), "any_key")
	require.Error(t, err)
	assert.False(t, errors.Is(err, sdk.VariableNotFound),
		"generic supervisor errors must not be translated to VariableNotFound")
	var apiErr *APIError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
}

// TestCoordinatorClientSetVariable verifies the PutVariable frame always
// carries description, sending null when none is given: the supervisor
// validates PutVariable with a required description field.
func TestCoordinatorClientSetVariable(t *testing.T) {
	tests := []struct {
		name            string
		description     string
		wantDescription any
	}{
		{
			name:            "description is sent",
			description:     "row threshold",
			wantDescription: "row threshold",
		},
		{name: "empty description is sent as null", description: "", wantDescription: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, nil, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
			client := NewCoordinatorClient(comm, testTIID)

			require.NoError(
				t,
				client.SetVariable(context.Background(), "my_key", "42", tc.description),
			)

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			assert.Equal(t, map[string]any{
				"type":        "PutVariable",
				"key":         "my_key",
				"value":       "42",
				"description": tc.wantDescription,
			}, rawToMap(t, sent.Body))
		})
	}
}

// TestCoordinatorClientDeleteVariable verifies the DeleteVariable frame sent
// to the supervisor.
func TestCoordinatorClientDeleteVariable(t *testing.T) {
	responsePayload := encodeResponseFrame(
		t,
		0,
		map[string]any{"type": "OKResponse", "ok": true},
		nil,
	)
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	var requestBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
	client := NewCoordinatorClient(comm, testTIID)

	require.NoError(t, client.DeleteVariable(context.Background(), "my_key"))

	sent, err := readFrame(&requestBuf)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"type": "DeleteVariable",
		"key":  "my_key",
	}, rawToMap(t, sent.Body))
}

// TestCoordinatorClientVariableWriteErrors verifies SetVariable and
// DeleteVariable surface a supervisor ErrorResponse to the task.
func TestCoordinatorClientVariableWriteErrors(t *testing.T) {
	tests := []struct {
		name string
		call func(client *CoordinatorClient) error
	}{
		{
			name: "SetVariable",
			call: func(client *CoordinatorClient) error {
				return client.SetVariable(context.Background(), "my_key", "v", "")
			},
		},
		{
			name: "DeleteVariable",
			call: func(client *CoordinatorClient) error {
				return client.DeleteVariable(context.Background(), "my_key")
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, nil, map[string]any{
				"type":   "ErrorResponse",
				"error":  "API_SERVER_ERROR",
				"detail": map[string]any{"status_code": 403},
			})
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
			client := NewCoordinatorClient(comm, testTIID)

			var apiErr *APIError
			require.ErrorAs(t, tc.call(client), &apiErr)
			assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
		})
	}
}

// TestCoordinatorClientGetConnectionPreservesEmptyCredentials verifies the
// coordinator client forwards an explicitly empty login/password as a
// pointer-to-"" on sdk.Connection rather than nil. Connections that use
// empty credentials intentionally (e.g. a default-blank password) would
// otherwise fall back to "no login set" URI behaviour.
func TestCoordinatorClientGetConnectionPreservesEmptyCredentials(t *testing.T) {
	responsePayload := encodeResponseFrame(t, 0, map[string]any{
		"type":     "ConnectionResult",
		"conn_id":  "c",
		"login":    "",
		"password": "",
	}, nil)
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
	client := NewCoordinatorClient(comm, testTIID)

	conn, err := client.GetConnection(context.Background(), "c")
	require.NoError(t, err)
	require.NotNil(t, conn.Login, "explicit empty-string login must round-trip as &\"\"")
	assert.Equal(t, "", *conn.Login)
	require.NotNil(t, conn.Password, "explicit empty-string password must round-trip as &\"\"")
	assert.Equal(t, "", *conn.Password)
}

// TestCoordinatorClientGetConnectionAbsentCredentials verifies the
// coordinator client leaves sdk.Connection's Login/Password as nil when the
// supervisor omits or sends null for those fields.
func TestCoordinatorClientGetConnectionAbsentCredentials(t *testing.T) {
	responsePayload := encodeResponseFrame(t, 0, map[string]any{
		"type":    "ConnectionResult",
		"conn_id": "c",
	}, nil)
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
	client := NewCoordinatorClient(comm, testTIID)

	conn, err := client.GetConnection(context.Background(), "c")
	require.NoError(t, err)
	assert.Nil(t, conn.Login, "absent login must remain nil")
	assert.Nil(t, conn.Password, "absent password must remain nil")
}

// TestCoordinatorClientPushXComMapIndex verifies the SetXCom frame omits
// map_index for unmapped task instances and propagates a real index when the
// task is dynamically mapped. Sending the -1 sentinel on the wire would be
// silently treated as a separate map element by the supervisor.
func TestCoordinatorClientPushXComMapIndex(t *testing.T) {
	mapped := -1
	zero := 0
	dynamic := 3

	tests := []struct {
		name            string
		mapIndex        *int
		wantHasMapIndex bool
		wantMapIndexVal int
	}{
		{name: "nil map_index is omitted", mapIndex: nil, wantHasMapIndex: false},
		{name: "-1 map_index is omitted", mapIndex: &mapped, wantHasMapIndex: false},
		{
			// Regression: map_index 0 is a real mapped index, not "unset". A plain
			// deref into the interface{} field would let omitempty drop it.
			name:            "map_index 0 is sent",
			mapIndex:        &zero,
			wantHasMapIndex: true,
			wantMapIndexVal: 0,
		},
		{
			name:            "non-negative map_index is sent",
			mapIndex:        &dynamic,
			wantHasMapIndex: true,
			wantMapIndexVal: 3,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, map[string]any{"type": "OKResponse"}, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
			client := NewCoordinatorClient(comm, testTIID)

			ti := sdk.TaskInstance{
				DagID:    "d",
				RunID:    "r",
				TaskID:   "t",
				MapIndex: tc.mapIndex,
			}
			require.NoError(t, client.PushXCom(context.Background(), ti, "k", "v"))

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			sentMap := rawToMap(t, sent.Body)
			assert.Equal(t, "SetXCom", sentMap["type"])
			if tc.wantHasMapIndex {
				require.Contains(t, sentMap, "map_index")
				// msgpack decodes small ints as int8.
				assert.EqualValues(t, tc.wantMapIndexVal, sentMap["map_index"])
			} else {
				assert.NotContains(t, sentMap, "map_index",
					"map_index must be omitted for unmapped task instances")
			}
		})
	}
}

// The supervisor drops a SetXCom it cannot decode without replying, so a value
// that is not JSON must be rejected before it is sent or the task hangs.
func TestCoordinatorClientPushXComRejectsNonJSONValues(t *testing.T) {
	tests := []struct {
		name    string
		value   any
		wantErr string
	}{
		{
			name:    "NaN",
			value:   math.NaN(),
			wantErr: "float64 is not JSON representable: json: unsupported value: NaN",
		},
		{
			name:    "integer past 64 bits",
			value:   new(big.Int).Lsh(big.NewInt(1), 64),
			wantErr: "the integer at value is 18446744073709551616, which does not fit in 64 bits",
		},
		{
			name:    "nested deeper than encoding/json decodes",
			value:   buildNestedValue(10001),
			wantErr: "[]interface {} is not JSON representable",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			client := NewCoordinatorClient(
				NewCoordinatorComm(&bytes.Buffer{}, &requestBuf, logger), testTIID,
			)
			ti := sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "t"}

			err := client.PushXCom(context.Background(), ti, "return_value", tc.value)

			require.ErrorContains(t, err, tc.wantErr)
			assert.Zero(t, requestBuf.Len(), "a rejected value must not reach the supervisor")
		})
	}
}

func buildNestedValue(depth int) any {
	var v any = "x"
	for range depth {
		v = []any{v}
	}
	return v
}

// A nil value pushes null, so PushXCom must not inherit the task state store's
// nil rule. Unlike a task's return value, an explicit nil slice or map is not
// turned into an empty one.
func TestCoordinatorClientPushXComNilValues(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  any
	}{
		{name: "nil", value: nil, want: nil},
		{name: "nil pointer", value: (*string)(nil), want: nil},
		{name: "nil slice", value: []string(nil), want: nil},
		{name: "nil map", value: map[string]int(nil), want: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, map[string]any{"type": "OKResponse"}, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			client := NewCoordinatorClient(
				NewCoordinatorComm(&responseBuf, &requestBuf, logger), testTIID,
			)
			ti := sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "t"}

			require.NoError(t, client.PushXCom(context.Background(), ti, "return_value", tc.value))

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			sentMap := rawToMap(t, sent.Body)
			require.Contains(t, sentMap, "value")
			assert.Equal(t, tc.want, sentMap["value"])
		})
	}
}

type roundTripStatus int

func (roundTripStatus) MarshalJSON() ([]byte, error) {
	return json.Marshal("ok")
}

func (s *roundTripStatus) UnmarshalJSON(b []byte) error {
	var name string
	if err := json.Unmarshal(b, &name); err != nil {
		return err
	}
	if name != "ok" {
		return fmt.Errorf("unknown status %q", name)
	}
	*s = 0
	return nil
}

type roundTripStringID struct {
	ID int64 `json:"id,string"`
}

type roundTripMarshaler struct {
	Status roundTripStatus `json:"status"`
}

func TestCoordinatorClientPushXComRoundTripsThroughBinding(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{name: "json string option", value: roundTripStringID{ID: 123}},
		{name: "json marshaler", value: roundTripMarshaler{Status: 0}},
		{name: "datetime", value: time.Date(2026, 5, 15, 0, 0, 0, 0, time.UTC)},
		{name: "uuid", value: uuid.MustParse(testTIID)},
		{name: "byte slice", value: []byte("raw")},
		{name: "uuid map key", value: map[uuid.UUID]string{uuid.MustParse(testTIID): "a"}},
		{name: "integer past 2^53", value: int64(1<<53 + 1)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, map[string]any{"type": "OKResponse"}, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			client := NewCoordinatorClient(
				NewCoordinatorComm(&responseBuf, &requestBuf, logger), testTIID,
			)
			ti := sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "t"}

			require.NoError(t, client.PushXCom(context.Background(), ti, "return_value", tc.value))

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			pushed := rawToMap(t, sent.Body)["value"]

			got, err := binding.DecodeLiteral(pushed, reflect.TypeOf(tc.value))

			require.NoError(t, err)
			assert.Equal(t, tc.value, got.Interface())
		})
	}
}

type wholeFloatInner struct {
	Ratio float64 `json:"ratio"`
	Count int     `json:"count"`
}

type wholeFloatOuter struct {
	wholeFloatInner

	Mean   float64           `json:"mean"`
	Small  float32           `json:"small"`
	Ptr    *float64          `json:"ptr"`
	Any    any               `json:"any"`
	Total  int               `json:"total"`
	Hidden float64           `json:"-"`
	Rows   []wholeFloatInner `json:"rows"`
}

// wholeFloatMarshaler writes itself, so nothing says that its number came from a float.
type wholeFloatMarshaler float64

func (wholeFloatMarshaler) MarshalJSON() ([]byte, error) { return []byte("5"), nil }

type wholeFloatSameName struct {
	OldScore float64 `json:"Score"`
	Score    int
	Rank     int
	OldRank  float64 `json:"Rank"`
}

type wholeFloatHidden struct {
	wholeFloatInner

	Ratio int `json:"ratio"`
}

type wholeFloatUnexported struct {
	wholeFloatInner

	ratio int
}

type wholeFloatEmbeddedPointer struct {
	*wholeFloatInner
}

type wholeFloatEmbeddedTagged struct {
	wholeFloatInner `json:"inner"`
}

type wholeFloatRecursive struct {
	*wholeFloatRecursive

	Value float64
}

type wholeFloatPointerMarshaler struct {
	Mean float64 `json:"mean"`
}

func (*wholeFloatPointerMarshaler) MarshalJSON() ([]byte, error) {
	return []byte(`{"mean":7}`), nil
}

// wholeFloatOtherMethod has a method that encoding/json does not call, because of its parameter.
type wholeFloatOtherMethod struct {
	Mean float64 `json:"mean"`
}

func (wholeFloatOtherMethod) MarshalJSONTo(*slog.Logger) error { return nil }

// wholeFloatTextKey writes the key 1 as 2 and the key 2 as 1.
type wholeFloatTextKey int

func (k wholeFloatTextKey) MarshalText() ([]byte, error) {
	return strconv.AppendInt(nil, int64(3-k), 10), nil
}

// encoding/json writes 5.0 as 5. A downstream task must still get a float, as it did when the
// value was packed without encoding/json.
func TestEncodeJSONValueKeepsWholeFloat(t *testing.T) {
	five := 5.0
	tests := []struct {
		name  string
		value any
		want  any
	}{
		{name: "float64", value: 5.0, want: 5.0},
		{name: "float32", value: float32(5), want: 5.0},
		{name: "pointer", value: &five, want: 5.0},
		{name: "integer", value: 5, want: int64(5)},
		{name: "slice", value: []float64{5, 1.5}, want: []any{5.0, 1.5}},
		{
			name:  "map of any",
			value: map[string]any{"f": 5.0, "i": 5, "list": []any{5.0, 5}},
			want:  map[string]any{"f": 5.0, "i": int64(5), "list": []any{5.0, int64(5)}},
		},
		{
			name: "struct",
			value: wholeFloatOuter{
				wholeFloatInner: wholeFloatInner{Ratio: 2, Count: 2},
				Mean:            5,
				Small:           3,
				Ptr:             &five,
				Any:             7.0,
				Total:           9,
				Rows:            []wholeFloatInner{{Ratio: 1, Count: 1}},
			},
			want: map[string]any{
				"ratio": 2.0,
				"count": int64(2),
				"mean":  5.0,
				"small": 3.0,
				"ptr":   5.0,
				"any":   7.0,
				"total": int64(9),
				"rows":  []any{map[string]any{"ratio": 1.0, "count": int64(1)}},
			},
		},
		{name: "type with MarshalJSON", value: wholeFloatMarshaler(5), want: int64(5)},
		{
			name:  "pointer MarshalJSON that is not called",
			value: wholeFloatPointerMarshaler{Mean: 5},
			want:  map[string]any{"mean": 5.0},
		},
		{
			name:  "pointer MarshalJSON that is called",
			value: &wholeFloatPointerMarshaler{Mean: 5},
			want:  map[string]any{"mean": int64(7)},
		},
		{
			name:  "MarshalJSONTo with another parameter",
			value: wholeFloatOtherMethod{Mean: 5},
			want:  map[string]any{"mean": 5.0},
		},
		{
			name: "tag names that are not plain letters",
			value: struct {
				Snake float64 `json:"mean_value"`
				Kebab float64 `json:"mean-value"`
				Other float64 `json:"é95"`
			}{Snake: 5, Kebab: 5, Other: 5},
			want: map[string]any{"mean_value": 5.0, "mean-value": 5.0, "é95": 5.0},
		},
		{
			name: "tag with an option",
			value: struct {
				Mean float64 `json:"mean,omitempty"`
			}{Mean: 5},
			want: map[string]any{"mean": 5.0},
		},
		{
			name:  "pointer in an any",
			value: map[string]any{"s": &wholeFloatInner{Ratio: 5, Count: 2}},
			want:  map[string]any{"s": map[string]any{"ratio": 5.0, "count": int64(2)}},
		},
		{
			name:  "tagged field wins a shared name",
			value: wholeFloatSameName{OldScore: 5, Score: 7, Rank: 7, OldRank: 5},
			want:  map[string]any{"Score": 5.0, "Rank": 5.0},
		},
		{
			name:  "integer field hides an embedded float",
			value: wholeFloatHidden{wholeFloatInner: wholeFloatInner{Ratio: 5, Count: 2}, Ratio: 7},
			want:  map[string]any{"ratio": int64(7), "count": int64(2)},
		},
		{
			name: "unexported field does not hide an embedded float",
			value: wholeFloatUnexported{
				wholeFloatInner: wholeFloatInner{Ratio: 5, Count: 2},
				ratio:           7,
			},
			want: map[string]any{"ratio": 5.0, "count": int64(2)},
		},
		{
			name:  "embedded pointer",
			value: wholeFloatEmbeddedPointer{&wholeFloatInner{Ratio: 5, Count: 2}},
			want:  map[string]any{"ratio": 5.0, "count": int64(2)},
		},
		{
			name:  "embedded struct with a name",
			value: wholeFloatEmbeddedTagged{wholeFloatInner{Ratio: 5, Count: 2}},
			want:  map[string]any{"inner": map[string]any{"ratio": 5.0, "count": int64(2)}},
		},
		{
			name:  "struct that embeds its own type",
			value: wholeFloatRecursive{wholeFloatRecursive: &wholeFloatRecursive{}, Value: 5},
			want:  map[string]any{"Value": 5.0},
		},
		{name: "array", value: [2]float64{5, 1.5}, want: []any{5.0, 1.5}},
		{
			name: "maps of nested values",
			value: []any{
				map[string]*float64{"k": &five},
				map[string]map[string]any{"k": {"f": 5.0}},
				map[string][]float64{"k": {5}},
				map[string][1]any{"k": {5.0}},
				map[string]struct{ V any }{"k": {5.0}},
			},
			want: []any{
				map[string]any{"k": 5.0},
				map[string]any{"k": map[string]any{"f": 5.0}},
				map[string]any{"k": []any{5.0}},
				map[string]any{"k": []any{5.0}},
				map[string]any{"k": map[string]any{"V": 5.0}},
			},
		},
		{
			name:  "map of floats that write themselves",
			value: map[string]wholeFloatMarshaler{"k": 5},
			want:  map[string]any{"k": int64(5)},
		},
		{
			name:  "map of floats with a pointer MarshalJSON that is not called",
			value: map[string]wholeFloatPointerMethod{"k": 5},
			want:  map[string]any{"k": 5.0},
		},
		{
			name:  "map key that does not equal itself",
			value: map[wholeFloatNaNKey]any{wholeFloatNaNKey(math.NaN()): 5.0},
			want:  map[string]any{"NaN": 5.0},
		},
		{name: "int map key", value: map[int]any{-1: 5.0}, want: map[string]any{"-1": 5.0}},
		{name: "uint map key", value: map[uint8]any{1: 5.0}, want: map[string]any{"1": 5.0}},
		{
			name:  "map key with MarshalText",
			value: map[wholeFloatTextKey]any{1: 5, 2: 5.0},
			want:  map[string]any{"1": 5.0, "2": int64(5)},
		},
		{
			name:  "uuid map key",
			value: map[uuid.UUID]any{uuid.MustParse(testTIID): 5.0},
			want:  map[string]any{testTIID: 5.0},
		},
		{
			name:  "pointer map key",
			value: map[*uuid.UUID]any{nil: 5.0, new(uuid.UUID): 5},
			want:  map[string]any{"": 5.0, uuid.Nil.String(): int64(5)},
		},
		{
			name:  "interface map key",
			value: map[encoding.TextMarshaler]any{wholeFloatTextKey(1): 5.0, uuid.Nil: 5},
			want:  map[string]any{"2": 5.0, uuid.Nil.String(): int64(5)},
		},
		{
			name:  "map of floats with two keys written alike",
			value: map[wholeFloatConstantKey]float64{1: 5, 2: 5},
			want:  map[string]any{"key": 5.0},
		},
		{
			name:  "map of any with two keys written alike",
			value: map[wholeFloatConstantKey]any{1: 5.0, 2: 5.0},
			want:  map[string]any{"key": int64(5)},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encoded, isNull, err := encodeJSONValue(tc.value)
			require.NoError(t, err)
			assert.False(t, isNull)

			var got any
			require.NoError(t, unmarshalNormalized(encoded, &got))
			assert.Equal(t, tc.want, got)
		})
	}
}

type wholeFloatPointerMethod float64

func (*wholeFloatPointerMethod) MarshalJSON() ([]byte, error) { return []byte("7"), nil }

type wholeFloatNaNKey float64

func (k wholeFloatNaNKey) MarshalText() ([]byte, error) { return fmt.Append(nil, float64(k)), nil }

type wholeFloatConstantKey int

func (wholeFloatConstantKey) MarshalText() ([]byte, error) { return []byte("key"), nil }

// wholeFloatStringKey is a string with MarshalText. By default, encoding/json calls the method only
// since Go 1.27.
type wholeFloatStringKey string

func (k wholeFloatStringKey) MarshalText() ([]byte, error) {
	if k == "" {
		panic("no text for an empty key")
	}
	return []byte("T-" + string(k)), nil
}

// wholeFloatAppendKey has two texts. By default, encoding/json writes the one of AppendText since
// Go 1.27.
type wholeFloatAppendKey struct{ name string }

func (k wholeFloatAppendKey) MarshalText() ([]byte, error) { return []byte("M-" + k.name), nil }

func (k wholeFloatAppendKey) AppendText(b []byte) ([]byte, error) {
	return append(b, "A-"+k.name...), nil
}

func TestEncodeJSONValueKeepsWholeFloatUnderKeyThatDependsOnGoVersion(t *testing.T) {
	decode := func(value any) map[string]any {
		encoded, _, err := encodeJSONValue(value)
		require.NoError(t, err)

		var got map[string]any
		require.NoError(t, unmarshalNormalized(encoded, &got))
		return got
	}

	stringKeys := map[wholeFloatStringKey]any{"a": 5.0, "T-a": 5.0, "b": 5}
	appendKeys := map[wholeFloatAppendKey]any{{"f"}: 5.0, {"i"}: 5}
	written, err := json.Marshal(stringKeys)
	require.NoError(t, err)
	if string(written) != `{"T-a":5,"a":5,"b":5}` {
		assert.Equal(
			t,
			map[string]any{"T-a": 5.0, "T-T-a": 5.0, "T-b": int64(5)},
			decode(stringKeys),
		)
		assert.Equal(t, map[string]any{"A-f": 5.0, "A-i": int64(5)}, decode(appendKeys))
		return
	}
	assert.Equal(t, map[string]any{"a": 5.0, "T-a": 5.0, "b": int64(5)}, decode(stringKeys))
	assert.Equal(t, map[string]any{"M-f": 5.0, "M-i": int64(5)}, decode(appendKeys))

	// encoding/json does not call MarshalText here, so a method that panics must not be called.
	assert.Equal(t, map[string]any{"": 5.0}, decode(map[wholeFloatStringKey]any{"": 5.0}))
}

type wholeFloatUntagged struct {
	Count float64
}

// wholeFloatInvalidTagName has a tag name that encoding/json rejects before Go 1.27. It then writes
// the integer as Count, which hides the embedded float.
type wholeFloatInvalidTagName struct {
	wholeFloatUntagged

	Count int `json:"n°"`
}

func TestEncodeJSONValueKeepsIntegerWithInvalidTagName(t *testing.T) {
	value := wholeFloatInvalidTagName{wholeFloatUntagged: wholeFloatUntagged{Count: 5}, Count: 7}
	written, err := json.Marshal(value)
	require.NoError(t, err)
	want := map[string]any{"Count": int64(7)}
	if string(written) != `{"Count":7}` {
		// Since Go 1.27, encoding/json accepts the tag name and writes both fields.
		want = map[string]any{"Count": 5.0, "n°": int64(7)}
	}

	encoded, _, err := encodeJSONValue(value)
	require.NoError(t, err)

	var got any
	require.NoError(t, unmarshalNormalized(encoded, &got))
	assert.Equal(t, want, got)
}

func TestEncodeJSONValueKeepsTypesInEmbeddedStructWithInvalidTagName(t *testing.T) {
	type embedded struct {
		wholeFloatInner `json:"n°"`
	}
	value := embedded{wholeFloatInner{Ratio: 5, Count: 7}}
	written, err := json.Marshal(value)
	require.NoError(t, err)
	want := map[string]any{"ratio": 5.0, "count": int64(7)}
	if string(written) != `{"ratio":5,"count":7}` {
		want = map[string]any{"n°": want}
	}

	encoded, _, err := encodeJSONValue(value)
	require.NoError(t, err)

	var got any
	require.NoError(t, unmarshalNormalized(encoded, &got))
	assert.Equal(t, want, got)
}

func TestEncodeJSONValueSortsMapKeys(t *testing.T) {
	value := map[string]int{"a": 1, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6, "g": 7, "h": 8}

	first, _, err := encodeJSONValue(value)
	require.NoError(t, err)

	for range 50 {
		again, _, err := encodeJSONValue(value)
		require.NoError(t, err)
		require.Equal(t, first, again)
	}
}

func TestTaskStateStoreSetRoundTripsThroughUnmarshalJSONValue(t *testing.T) {
	t.Setenv(defaultRetentionDaysEnv, "30")

	tests := []struct {
		name  string
		value any
	}{
		{name: "json string option", value: roundTripStringID{ID: 123}},
		{name: "json marshaler", value: roundTripMarshaler{Status: 0}},
		{name: "datetime", value: time.Date(2026, 5, 15, 0, 0, 0, 0, time.UTC)},
		{name: "byte slice", value: []byte("raw")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var setResponse bytes.Buffer
			require.NoError(t, writeFrame(&setResponse, encodeResponseFrame(t, 0, nil, nil)))
			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			writer := NewCoordinatorClient(
				NewCoordinatorComm(&setResponse, &requestBuf, logger), testTIID,
			)
			require.NoError(
				t,
				writer.TaskStateStore().Set(context.Background(), "job_id", tc.value),
			)

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			stored := rawToMap(t, sent.Body)["value"]

			var getResponse bytes.Buffer
			require.NoError(t, writeFrame(&getResponse, encodeResponseFrame(t, 0, map[string]any{
				"type":  "TaskStateStoreResult",
				"value": stored,
			}, nil)))
			reader := NewCoordinatorClient(
				NewCoordinatorComm(&getResponse, io.Discard, logger), testTIID,
			)

			got := reflect.New(reflect.TypeOf(tc.value))
			require.NoError(t, reader.TaskStateStore().UnmarshalJSONValue(
				context.Background(), "job_id", got.Interface(),
			))
			assert.Equal(t, tc.value, got.Elem().Interface())
		})
	}
}

// TestCoordinatorClientGetXComMapIndex verifies the GetXCom frame omits
// map_index when none is supplied and propagates a real index otherwise,
// including index 0: a plain deref into the nullable interface{} field would let
// omitempty drop the 0 and the supervisor would resolve the unmapped XCom.
func TestCoordinatorClientGetXComMapIndex(t *testing.T) {
	zero := 0
	dynamic := 5

	tests := []struct {
		name            string
		mapIndex        *int
		wantHasMapIndex bool
		wantMapIndexVal int
	}{
		{name: "nil map_index is omitted", mapIndex: nil, wantHasMapIndex: false},
		{
			name:            "map_index 0 is sent",
			mapIndex:        &zero,
			wantHasMapIndex: true,
			wantMapIndexVal: 0,
		},
		{
			name:            "non-negative map_index is sent",
			mapIndex:        &dynamic,
			wantHasMapIndex: true,
			wantMapIndexVal: 5,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, map[string]any{
				"type":  "XComResult",
				"key":   "k",
				"value": "v",
			}, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
			client := NewCoordinatorClient(comm, testTIID)

			_, err := client.GetXCom(context.Background(), "d", "r", "t", tc.mapIndex, "k", nil)
			require.NoError(t, err)

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			sentMap := rawToMap(t, sent.Body)
			assert.Equal(t, "GetXCom", sentMap["type"])
			if tc.wantHasMapIndex {
				require.Contains(t, sentMap, "map_index")
				assert.EqualValues(t, tc.wantMapIndexVal, sentMap["map_index"])
			} else {
				assert.NotContains(t, sentMap, "map_index",
					"map_index must be omitted when no index is supplied")
			}
		})
	}
}

// The supervisor always passes the setting, so an absent or malformed value must
// fail as Python's TaskStateStoreAccessor.set does rather than be guessed at.
func TestResolveDefaultExpiry(t *testing.T) {
	now := time.Date(2026, 6, 9, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name    string
		env     string
		unset   bool
		want    *genmodels.Time
		wantErr string
		// The timestamp only wraps for day counts that need a 64-bit int.
		needs64BitInt bool
	}{
		{name: "unset is an error", unset: true, wantErr: "is not set"},
		{
			name: "honours supervisor value",
			env:  "7",
			want: genmodels.TimePtr(now.UTC().AddDate(0, 0, 7)),
		},
		{name: "zero days never expires", env: "0", want: nil},
		// Python's config parser accepts a whole-number float spelling.
		{
			name: "whole float accepted",
			env:  "7.0",
			want: genmodels.TimePtr(now.UTC().AddDate(0, 0, 7)),
		},
		{name: "unparsable is an error", env: "abc", wantErr: "failed to convert value to int"},
		// conf.get returns "" for an empty setting, which must not read as unset.
		{name: "empty is an error", env: "", wantErr: "failed to convert value to int"},
		{name: "fractional is an error", env: "7.5", wantErr: "failed to convert value to int"},
		{name: "negative is an error", env: "-1", wantErr: "must be >= 0, got -1"},
		{
			name:    "out of int64 range is an error",
			env:     "1e30",
			wantErr: "failed to convert value to int",
		},
		{
			name:    "out of int range is an error",
			env:     strconv.FormatUint(math.MaxInt+1, 10),
			wantErr: "failed to convert value to int",
		},
		{
			name:          "day count that wraps the timestamp is an error",
			env:           "9223372036854775807",
			wantErr:       "overflows the expiry timestamp",
			needs64BitInt: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.needs64BitInt && strconv.IntSize < 64 {
				t.Skip("requires 64-bit int")
			}
			// Setenv registers the restore, so unsetting it here is undone after.
			t.Setenv(defaultRetentionDaysEnv, tc.env)
			if tc.unset {
				require.NoError(t, os.Unsetenv(defaultRetentionDaysEnv))
			}

			got, err := resolveDefaultExpiry(now)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestTaskStateStoreSetRejectsMisconfiguredRetention(t *testing.T) {
	t.Setenv(defaultRetentionDaysEnv, "-1")

	var requestBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := NewCoordinatorClient(
		NewCoordinatorComm(&bytes.Buffer{}, &requestBuf, logger),
		testTIID,
	)

	err := client.TaskStateStore().Set(context.Background(), "job_id", "app_001")

	require.ErrorContains(t, err, "must be >= 0, got -1")
	assert.Zero(t, requestBuf.Len(), "a rejected write must not reach the supervisor")
}

func TestTaskStateStoreSetRejectsNonJSONValues(t *testing.T) {
	tests := []struct {
		name    string
		value   any
		wantErr string
	}{
		{name: "NaN", value: math.NaN(), wantErr: "json: unsupported value: NaN"},
		{name: "Inf", value: math.Inf(1), wantErr: "json: unsupported value: +Inf"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			client := NewCoordinatorClient(
				NewCoordinatorComm(&bytes.Buffer{}, &requestBuf, logger), testTIID,
			)

			err := client.TaskStateStore().Set(context.Background(), "job_id", tc.value)

			require.ErrorContains(t, err, tc.wantErr)
			assert.Zero(t, requestBuf.Len(), "a rejected write must not reach the supervisor")
		})
	}
}

func TestTaskStateStoreSetAcceptsJSONShapes(t *testing.T) {
	// A default-retention write needs the setting the supervisor passes.
	t.Setenv(defaultRetentionDaysEnv, "30")

	type checkpoint struct {
		Processed int      `json:"processed"`
		Cursors   []string `json:"cursors"`
	}
	type skippedTime struct {
		When time.Time `json:"-"`
		Name string    `json:"name"`
	}
	values := map[string]any{
		"struct":                    checkpoint{Processed: 3, Cursors: []string{"a"}},
		"struct skipping time.Time": skippedTime{When: time.Now(), Name: "x"},
		"nested":                    map[string]any{"rows": []any{1, "two", 3.5, true, nil}},
		"scalar":                    "plain",
		"time.Time":                 time.Date(2026, 5, 15, 0, 0, 0, 0, time.UTC),
		"byte slice":                []byte("raw"),
		"int map key":               map[int]string{1: "a"},
	}

	for name, value := range values {
		t.Run(name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, nil, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			client := NewCoordinatorClient(
				NewCoordinatorComm(&responseBuf, &requestBuf, logger),
				testTIID,
			)

			require.NoError(t, client.TaskStateStore().Set(context.Background(), "job_id", value))
			assert.NotZero(t, requestBuf.Len())
		})
	}
}

func TestTaskStateStoreGet(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{name: "scalar value", value: "abc123"},
		{name: "structured value", value: map[string]any{"cursor": "abc", "done": true}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, map[string]any{
				"type":  "TaskStateStoreResult",
				"value": tc.value,
			}, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
			client := NewCoordinatorClient(comm, testTIID)

			got, err := client.TaskStateStore().Get(context.Background(), "job_id")
			require.NoError(t, err)
			assert.Equal(t, tc.value, got)

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			assert.Equal(t, map[string]any{
				"type":  "GetTaskStateStore",
				"ti_id": testTIID,
				"key":   "job_id",
			}, rawToMap(t, sent.Body))
		})
	}
}

func TestTaskStateStoreGetNotFound(t *testing.T) {
	responsePayload := encodeResponseFrame(t, 0, nil, map[string]any{
		"type":   "ErrorResponse",
		"error":  "TASK_STORE_NOT_FOUND",
		"detail": map[string]any{"msg": "no such key"},
	})
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
	client := NewCoordinatorClient(comm, testTIID)

	_, err := client.TaskStateStore().Get(context.Background(), "missing")
	require.Error(t, err)
	assert.ErrorIs(t, err, sdk.TaskStateNotFound)
	assert.Contains(t, err.Error(), "missing")
}

func TestTaskStateStoreGetErrorPassThrough(t *testing.T) {
	responsePayload := encodeResponseFrame(t, 0, nil, map[string]any{
		"type":   "ErrorResponse",
		"error":  "API_SERVER_ERROR",
		"detail": map[string]any{"msg": "boom"},
	})
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
	client := NewCoordinatorClient(comm, testTIID)

	_, err := client.TaskStateStore().Get(context.Background(), "job_id")
	require.Error(t, err)
	assert.False(t, errors.Is(err, sdk.TaskStateNotFound),
		"generic supervisor errors must not be translated to TaskStateNotFound")
	var apiErr *ApiError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
}

func TestTaskStateStoreUnmarshalJSONValue(t *testing.T) {
	type checkpoint struct {
		Cursor string `json:"cursor"`
		Done   bool   `json:"done"`
	}

	t.Run("decodes into a struct", func(t *testing.T) {
		responsePayload := encodeResponseFrame(t, 0, map[string]any{
			"type":  "TaskStateStoreResult",
			"value": map[string]any{"cursor": "abc", "done": true},
		}, nil)
		var responseBuf bytes.Buffer
		require.NoError(t, writeFrame(&responseBuf, responsePayload))

		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
		client := NewCoordinatorClient(comm, testTIID)

		var got checkpoint
		require.NoError(
			t,
			client.TaskStateStore().UnmarshalJSONValue(context.Background(), "job_id", &got),
		)
		assert.Equal(t, checkpoint{Cursor: "abc", Done: true}, got)
	})

	t.Run("propagates not found", func(t *testing.T) {
		responsePayload := encodeResponseFrame(t, 0, nil, map[string]any{
			"type":   "ErrorResponse",
			"error":  "TASK_STORE_NOT_FOUND",
			"detail": map[string]any{"msg": "no such key"},
		})
		var responseBuf bytes.Buffer
		require.NoError(t, writeFrame(&responseBuf, responsePayload))

		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
		client := NewCoordinatorClient(comm, testTIID)

		var got checkpoint
		err := client.TaskStateStore().UnmarshalJSONValue(context.Background(), "missing", &got)
		assert.ErrorIs(t, err, sdk.TaskStateNotFound)
	})
}

// expires_at is sent even when null: the supervisor requires the field.
func TestTaskStateStoreSet(t *testing.T) {
	tests := []struct {
		name           string
		retentionDays  string
		wantRetention  time.Duration
		wantExpiresNil bool
	}{
		{
			name:          "deployment retention is applied",
			retentionDays: "7",
			wantRetention: 7 * 24 * time.Hour,
		},
		{name: "zero retention sends null", retentionDays: "0", wantExpiresNil: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(defaultRetentionDaysEnv, tc.retentionDays)

			responsePayload := encodeResponseFrame(t, 0, map[string]any{"type": "OKResponse"}, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
			client := NewCoordinatorClient(comm, testTIID)

			before := time.Now()
			require.NoError(
				t,
				client.TaskStateStore().Set(context.Background(), "job_id", "abc123"),
			)
			after := time.Now()

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			sentMap := rawToMap(t, sent.Body)
			assert.Equal(t, "SetTaskStateStore", sentMap["type"])
			assert.Equal(t, testTIID, sentMap["ti_id"])
			assert.Equal(t, "job_id", sentMap["key"])
			assert.Equal(t, "abc123", sentMap["value"])
			require.Contains(t, sentMap, "expires_at",
				"expires_at must be present even when null")
			if tc.wantExpiresNil {
				assert.Nil(t, sentMap["expires_at"])
			} else {
				got, ok := sentMap["expires_at"].(time.Time)
				require.True(t, ok, "expires_at must be a timestamp, got %T", sentMap["expires_at"])
				assert.WithinRange(t, got, before.Add(tc.wantRetention), after.Add(tc.wantRetention))
			}
		})
	}
}

func TestTaskStateStoreSetWithRetention(t *testing.T) {
	tests := []struct {
		name           string
		retention      time.Duration
		wantErr        bool
		wantExpiresNil bool
	}{
		{name: "positive retention is sent", retention: time.Hour},
		{name: "NeverExpire sends null", retention: sdk.NeverExpire, wantExpiresNil: true},
		{name: "zero retention is rejected", retention: 0, wantErr: true},
		{name: "negative retention is rejected", retention: -time.Hour, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, map[string]any{"type": "OKResponse"}, nil)
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
			client := NewCoordinatorClient(comm, testTIID)

			before := time.Now()
			err := client.TaskStateStore().Set(
				context.Background(), "job_id", "abc123", sdk.WithRetention(tc.retention),
			)
			after := time.Now()
			if tc.wantErr {
				require.Error(t, err)
				assert.Zero(t, requestBuf.Len(), "a rejected retention must send no frame")
				return
			}
			require.NoError(t, err)

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			sentMap := rawToMap(t, sent.Body)
			assert.Equal(t, "SetTaskStateStore", sentMap["type"])
			assert.Equal(t, testTIID, sentMap["ti_id"])
			require.Contains(t, sentMap, "expires_at")
			if tc.wantExpiresNil {
				assert.Nil(t, sentMap["expires_at"])
			} else {
				got, ok := sentMap["expires_at"].(time.Time)
				require.True(t, ok, "expires_at must be a timestamp, got %T", sentMap["expires_at"])
				assert.WithinRange(t, got, before.Add(tc.retention), after.Add(tc.retention))
			}
		})
	}
}

func TestTaskStateStoreSetRejectsNilValue(t *testing.T) {
	tests := []struct {
		name string
		call func(client *CoordinatorClient) error
	}{
		{
			name: "Set",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Set(context.Background(), "job_id", nil)
			},
		},
		{
			name: "Set with retention",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Set(
					context.Background(), "job_id", nil, sdk.WithRetention(time.Hour),
				)
			},
		},
		{
			name: "Set typed nil",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Set(context.Background(), "job_id", (*string)(nil))
			},
		},
		{
			name: "Set with retention, typed nil",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Set(
					context.Background(), "job_id", (*string)(nil), sdk.WithRetention(time.Hour),
				)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(bytes.NewReader(nil), &requestBuf, logger)
			client := NewCoordinatorClient(comm, testTIID)

			require.Error(t, tc.call(client))
			assert.Zero(t, requestBuf.Len(), "a nil value must send no frame")
		})
	}
}

func TestTaskStateStoreDelete(t *testing.T) {
	responsePayload := encodeResponseFrame(
		t,
		0,
		map[string]any{"type": "OKResponse", "ok": true},
		nil,
	)
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	var requestBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
	client := NewCoordinatorClient(comm, testTIID)

	require.NoError(t, client.TaskStateStore().Delete(context.Background(), "job_id"))

	sent, err := readFrame(&requestBuf)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"type":  "DeleteTaskStateStore",
		"ti_id": testTIID,
		"key":   "job_id",
	}, rawToMap(t, sent.Body))
}

func TestTaskStateStoreClear(t *testing.T) {
	responsePayload := encodeResponseFrame(
		t,
		0,
		map[string]any{"type": "OKResponse", "ok": true},
		nil,
	)
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, responsePayload))

	var requestBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
	client := NewCoordinatorClient(comm, testTIID)

	require.NoError(t, client.TaskStateStore().Clear(context.Background()))

	sent, err := readFrame(&requestBuf)
	require.NoError(t, err)
	sentMap := rawToMap(t, sent.Body)
	assert.Equal(t, map[string]any{
		"type":  "ClearTaskStateStore",
		"ti_id": testTIID,
	}, sentMap)
	assert.NotContains(t, sentMap, "key")
}

func TestTaskStateStoreWriteErrors(t *testing.T) {
	// A default-retention write needs the setting the supervisor passes.
	t.Setenv(defaultRetentionDaysEnv, "30")

	tests := []struct {
		name string
		call func(client *CoordinatorClient) error
	}{
		{
			name: "Set",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Set(context.Background(), "job_id", "v")
			},
		},
		{
			name: "Set with retention",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Set(
					context.Background(), "job_id", "v", sdk.WithRetention(time.Hour),
				)
			},
		},
		{
			name: "Delete",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Delete(context.Background(), "job_id")
			},
		},
		{
			name: "Clear",
			call: func(client *CoordinatorClient) error {
				return client.TaskStateStore().Clear(context.Background())
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			responsePayload := encodeResponseFrame(t, 0, nil, map[string]any{
				"type":   "ErrorResponse",
				"error":  "API_SERVER_ERROR",
				"detail": map[string]any{"status_code": 403},
			})
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, responsePayload))

			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			comm := NewCoordinatorComm(&responseBuf, io.Discard, logger)
			client := NewCoordinatorClient(comm, testTIID)

			var apiErr *ApiError
			require.ErrorAs(t, tc.call(client), &apiErr)
			assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
		})
	}
}

// assertNoReadReader fails the test on any Read call.
type assertNoReadReader struct{ t *testing.T }

func (f assertNoReadReader) Read(p []byte) (int, error) {
	f.t.Helper()
	f.t.Fatalf("unexpected Read on comm socket: env override should have short-circuited")
	return 0, nil
}

// assertNoWriteWriter fails the test on any Write call.
type assertNoWriteWriter struct{ t *testing.T }

func (f assertNoWriteWriter) Write(p []byte) (int, error) {
	f.t.Helper()
	f.t.Fatalf("unexpected Write on comm socket: env override should have short-circuited")
	return 0, nil
}

// TestCoordinatorClientSkipDownstreamTasks verifies the SkipDownstreamTasks frame sent to the
// supervisor, and that skipDownstreamTasks returns a supervisor ErrorResponse as an error.
func TestCoordinatorClientSkipDownstreamTasks(t *testing.T) {
	tests := []struct {
		name    string
		errBody map[string]any
		wantErr bool
	}{
		{name: "skipped"},
		{
			name: "supervisor error",
			errBody: map[string]any{
				"type":   "ErrorResponse",
				"error":  "API_SERVER_ERROR",
				"detail": map[string]any{"status_code": 404},
			},
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, encodeResponseFrame(t, 0, nil, tc.errBody)))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			client := NewCoordinatorClient(
				NewCoordinatorComm(&responseBuf, &requestBuf, logger),
				testTIID,
			)

			err := client.skipDownstreamTasks(context.Background(), []string{"load", "report"})
			if tc.wantErr {
				var apiErr *APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
			} else {
				require.NoError(t, err)
			}

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			assert.Equal(t, map[string]any{
				"type":  "SkipDownstreamTasks",
				"tasks": []any{"load", "report"},
			}, rawToMap(t, sent.Body))
		})
	}
}

// TestCoordinatorClientDeleteXCom verifies the DeleteXCom frame sent to the supervisor, and that
// deleteXCom returns a supervisor ErrorResponse as an error. Like PushXCom, it leaves map_index out
// for an unmapped task instance and sends index 0.
func TestCoordinatorClientDeleteXCom(t *testing.T) {
	tests := []struct {
		name         string
		mapIndex     *int
		errBody      map[string]any
		wantMapIndex any
	}{
		{name: "nil map_index is omitted"},
		{name: "-1 map_index is omitted", mapIndex: ptr(-1)},
		{name: "map_index 0 is sent", mapIndex: ptr(0), wantMapIndex: int8(0)},
		{name: "map_index 3 is sent", mapIndex: ptr(3), wantMapIndex: int8(3)},
		{
			name: "supervisor error",
			errBody: map[string]any{
				"type":   "ErrorResponse",
				"error":  "API_SERVER_ERROR",
				"detail": map[string]any{"status_code": 500},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var responseBuf bytes.Buffer
			require.NoError(t, writeFrame(&responseBuf, encodeResponseFrame(t, 0, nil, tc.errBody)))

			var requestBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			client := NewCoordinatorClient(
				NewCoordinatorComm(&responseBuf, &requestBuf, logger),
				testTIID,
			)

			ti := sdk.TaskInstance{DagID: "d", RunID: "r", TaskID: "t", MapIndex: tc.mapIndex}
			err := client.deleteXCom(context.Background(), ti, "skipmixin_key")
			if tc.errBody != nil {
				var apiErr *APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, "API_SERVER_ERROR", apiErr.Err)
			} else {
				require.NoError(t, err)
			}

			sent, err := readFrame(&requestBuf)
			require.NoError(t, err)
			want := map[string]any{
				"type":    "DeleteXCom",
				"dag_id":  "d",
				"run_id":  "r",
				"task_id": "t",
				"key":     "skipmixin_key",
			}
			if tc.wantMapIndex != nil {
				want["map_index"] = tc.wantMapIndex
			}
			assert.Equal(t, want, rawToMap(t, sent.Body))
		})
	}
}

// clientWithReply returns a client whose supervisor answers its one request with body and errBody,
// and the buffer that holds the request it sends.
func clientWithReply(
	t *testing.T,
	body, errBody map[string]any,
) (*CoordinatorClient, *bytes.Buffer) {
	t.Helper()
	var responseBuf bytes.Buffer
	require.NoError(t, writeFrame(&responseBuf, encodeResponseFrame(t, 0, body, errBody)))
	var requestBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	comm := NewCoordinatorComm(&responseBuf, &requestBuf, logger)
	return NewCoordinatorClient(comm, testTIID), &requestBuf
}

// TestCoordinatorClientTriggerDagRun verifies the TriggerDagRun frame, that a Dag run which already
// exists is reported instead of returned as an error, and that any other supervisor error is
// returned.
func TestCoordinatorClientTriggerDagRun(t *testing.T) {
	logicalDate := time.Date(2026, 9, 30, 1, 2, 3, 0, time.UTC)
	tests := []struct {
		name              string
		errBody           map[string]any
		wantAlreadyExists bool
		wantErrCode       string
	}{
		{name: "triggered"},
		{
			name: "already exists",
			errBody: map[string]any{
				"type":   "ErrorResponse",
				"error":  "DAGRUN_ALREADY_EXISTS",
				"detail": map[string]any{"message": "exists"},
			},
			wantAlreadyExists: true,
		},
		{
			name: "other error",
			errBody: map[string]any{
				"type":   "ErrorResponse",
				"error":  "API_SERVER_ERROR",
				"detail": map[string]any{"status_code": 500},
			},
			wantErrCode: "API_SERVER_ERROR",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client, requestBuf := clientWithReply(t, nil, tc.errBody)

			alreadyExists, err := client.triggerDagRun(
				context.Background(),
				genmodels.TriggerDagRun{
					DagID:       "downstream",
					RunID:       "run_1",
					LogicalDate: genmodels.TimePtr(logicalDate),
					Conf:        &genmodels.Conf{"k": "v"},
				},
			)
			assert.Equal(t, tc.wantAlreadyExists, alreadyExists)
			if tc.wantErrCode != "" {
				var apiErr *APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, tc.wantErrCode, apiErr.Err)
			} else {
				require.NoError(t, err)
			}

			sent, err := readFrame(requestBuf)
			require.NoError(t, err)
			got := rawToMap(t, sent.Body)
			assert.Equal(t, "TriggerDagRun", got["type"])
			assert.Equal(t, "downstream", got["dag_id"])
			assert.Equal(t, "run_1", got["run_id"])
			assert.Equal(t, map[string]any{"k": "v"}, got["conf"])
			assert.NotContains(t, got, "run_after", "an unset run_after must stay off the wire")
		})
	}
}

func TestCoordinatorClientGetDagRunState(t *testing.T) {
	client, requestBuf := clientWithReply(
		t, map[string]any{"type": "DagRunStateResult", "state": "running"}, nil,
	)

	state, err := client.getDagRunState(context.Background(), "downstream", "run_1")
	require.NoError(t, err)
	assert.Equal(t, "running", state)

	sent, err := readFrame(requestBuf)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{
		"type":   "GetDagRunState",
		"dag_id": "downstream",
		"run_id": "run_1",
	}, rawToMap(t, sent.Body))
}

func TestCoordinatorClientGetDagRunStateError(t *testing.T) {
	client, _ := clientWithReply(t, nil, map[string]any{
		"type":   "ErrorResponse",
		"error":  "DAGRUN_NOT_FOUND",
		"detail": map[string]any{"status_code": 404},
	})

	_, err := client.getDagRunState(context.Background(), "downstream", "run_1")
	var apiErr *APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "DAGRUN_NOT_FOUND", apiErr.Err)
}

func TestCoordinatorClientIsDagPaused(t *testing.T) {
	for _, paused := range []bool{true, false} {
		t.Run(strconv.FormatBool(paused), func(t *testing.T) {
			client, requestBuf := clientWithReply(t, map[string]any{
				"type":      "DagResult",
				"dag_id":    "downstream",
				"is_paused": paused,
			}, nil)

			got, err := client.isDagPaused(context.Background(), "downstream")
			require.NoError(t, err)
			assert.Equal(t, paused, got)

			sent, err := readFrame(requestBuf)
			require.NoError(t, err)
			assert.Equal(t, map[string]any{
				"type":   "GetDag",
				"dag_id": "downstream",
			}, rawToMap(t, sent.Body))
		})
	}
}
