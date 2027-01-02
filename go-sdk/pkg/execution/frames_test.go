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
	"encoding/binary"
	"math"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"

	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
)

func TestEncodeRequest(t *testing.T) {
	body := map[string]any{
		"type": "GetVariable",
		"key":  "my_var",
	}

	data, err := encodeRequest(42, body)
	require.NoError(t, err)

	// Decode and verify structure.
	dec := msgpack.NewDecoder(bytes.NewReader(data))
	arrLen, err := dec.DecodeArrayLen()
	require.NoError(t, err)
	assert.Equal(t, 2, arrLen, "request frame should be 2-element array")

	id, err := dec.DecodeInt64()
	require.NoError(t, err)
	assert.Equal(t, int64(42), id)

	var decodedBody map[string]any
	err = dec.Decode(&decodedBody)
	require.NoError(t, err)
	assert.Equal(t, "GetVariable", decodedBody["type"])
	assert.Equal(t, "my_var", decodedBody["key"])
}

// TestEncodeRequestStampsType verifies encodeRequest stamps the "type"
// discriminator from the body's Go type (via genmodels.EnsureType), so a call
// site that leaves Type unset — or sets the wrong one — still produces a frame
// whose discriminator matches the model. This is the guarantee that keeps the
// type<->model binding from drifting.
func TestEncodeRequestStampsType(t *testing.T) {
	t.Run("unset Type is stamped", func(t *testing.T) {
		data, err := encodeRequest(1, genmodels.GetConnection{ConnID: "c"})
		require.NoError(t, err)
		frame, err := decodeFrame(data)
		require.NoError(t, err)
		assert.Equal(t, genmodels.TypeGetConnection, peekBodyType(frame.Body))
	})

	t.Run("wrong Type is corrected", func(t *testing.T) {
		data, err := encodeRequest(
			2,
			genmodels.SetXCom{Type: genmodels.TypeGetConnection, Key: "k"},
		)
		require.NoError(t, err)
		frame, err := decodeFrame(data)
		require.NoError(t, err)
		assert.Equal(t, genmodels.TypeSetXCom, peekBodyType(frame.Body))
	})
}

func TestWriteAndReadFrame(t *testing.T) {
	body := map[string]any{
		"type":    "GetConnection",
		"conn_id": "my_db",
	}

	payload, err := encodeRequest(7, body)
	require.NoError(t, err)

	// Write to buffer with length prefix.
	var buf bytes.Buffer
	err = writeFrame(&buf, payload)
	require.NoError(t, err)

	// Verify length prefix.
	prefix := buf.Bytes()[:4]
	expectedLen := uint32(len(payload))
	assert.Equal(t, expectedLen, binary.BigEndian.Uint32(prefix))

	// Read back.
	frame, err := readFrame(&buf)
	require.NoError(t, err)
	assert.Equal(t, int64(7), frame.ID)
	bodyMap := rawToMap(t, frame.Body)
	assert.Equal(t, "GetConnection", bodyMap["type"])
	assert.Equal(t, "my_db", bodyMap["conn_id"])
	assert.True(t, isNilRaw(frame.Err))
}

func TestReadFrameRejectsLengthPastPlatformInt(t *testing.T) {
	if strconv.IntSize == 64 {
		t.Skip("a length past a 64-bit int does not fit the 4-byte prefix")
	}
	var buf bytes.Buffer
	require.NoError(t, binary.Write(&buf, binary.BigEndian, uint32(math.MaxInt32)+1))

	_, err := readFrame(&buf)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeds this platform's max")
}

func TestDecodeResponseFrame(t *testing.T) {
	// Encode a 3-element response frame: [id, body, error]
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)

	require.NoError(t, enc.EncodeArrayLen(3))
	require.NoError(t, enc.EncodeInt(5))
	require.NoError(t, enc.Encode(map[string]any{
		"type":    "ConnectionResult",
		"conn_id": "test_conn",
		"host":    "localhost",
	}))
	require.NoError(t, enc.Encode(nil)) // no error

	frame, err := decodeFrame(buf.Bytes())
	require.NoError(t, err)
	assert.Equal(t, int64(5), frame.ID)
	bodyMap := rawToMap(t, frame.Body)
	assert.Equal(t, "ConnectionResult", bodyMap["type"])
	assert.Equal(t, "localhost", bodyMap["host"])
	assert.True(t, isNilRaw(frame.Err))
}

func TestDecodeResponseFrameWithError(t *testing.T) {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)

	require.NoError(t, enc.EncodeArrayLen(3))
	require.NoError(t, enc.EncodeInt(3))
	require.NoError(t, enc.Encode(nil)) // nil body
	require.NoError(t, enc.Encode(map[string]any{
		"type":   "ErrorResponse",
		"error":  "not_found",
		"detail": "Variable 'x' not found",
	}))

	frame, err := decodeFrame(buf.Bytes())
	require.NoError(t, err)
	assert.Equal(t, int64(3), frame.ID)
	assert.True(t, isNilRaw(frame.Body))
	assert.False(t, isNilRaw(frame.Err))
	assert.Equal(t, "not_found", rawToMap(t, frame.Err)["error"])
}

func TestRoundTripMultipleFrames(t *testing.T) {
	var buf bytes.Buffer

	// Write two frames.
	bodies := []map[string]any{
		{"type": "GetVariable", "key": "v1"},
		{"type": "GetVariable", "key": "v2"},
	}
	for i, body := range bodies {
		payload, err := encodeRequest(int64(i), body)
		require.NoError(t, err)
		require.NoError(t, writeFrame(&buf, payload))
	}

	// Read them back.
	for i, expected := range bodies {
		frame, err := readFrame(&buf)
		require.NoError(t, err)
		assert.Equal(t, int64(i), frame.ID)
		assert.Equal(t, expected["key"], rawToMap(t, frame.Body)["key"])
	}
}

func TestEncodeRequestHonoursJSONTags(t *testing.T) {
	type userValue struct {
		GoVersion string `json:"go_version"`
		Ignored   string `json:"-"`
		Untagged  int
	}
	type protocolValue struct {
		Field string `msgpack:"wire_name" json:"json_name"`
	}

	data, err := encodeRequest(1, map[string]any{
		"user":     userValue{GoVersion: "go1.25", Ignored: "dropped", Untagged: 7},
		"protocol": protocolValue{Field: "v"},
	})
	require.NoError(t, err)

	var frame []any
	require.NoError(t, msgpack.Unmarshal(data[:], &frame))
	require.Len(t, frame, 2)
	body, ok := frame[1].(map[string]any)
	require.True(t, ok)

	assert.Equal(
		t,
		map[string]any{"go_version": "go1.25", "Untagged": int8(7)},
		body["user"],
	)
	assert.Equal(t, map[string]any{"wire_name": "v"}, body["protocol"])
}

// dagDocument is a Dag document with maps that a Go map would write in random order: an expand
// input of eight keys, and a literal map of fifty.
func dagDocument() genmodels.Dag {
	expand := map[string]any{}
	for i := range 8 {
		expand["arg"+strconv.Itoa(i)] = []any{i, "x"}
	}
	literal := map[string]any{}
	for i := range 50 {
		literal["k"+strconv.Itoa(i)] = i
	}
	return genmodels.Dag{
		"__version": 3,
		"dag": map[string]any{
			"dag_id": "mapped",
			"tasks": []any{map[string]any{"__var": map[string]any{
				"op_kwargs_expand_input": map[string]any{"value": expand},
				"partial_kwargs":         map[string]any{"op_kwargs": literal},
			}}},
		},
	}
}

func distinctEncodings(t *testing.T, body func() any) int {
	t.Helper()
	seen := map[string]bool{}
	for range 200 {
		data, err := encodeRequest(1, body())
		require.NoError(t, err)
		seen[string(data)] = true
	}
	return len(seen)
}

func TestEncodeRequestWritesADagDocumentInOneOrder(t *testing.T) {
	doc := dagDocument()
	tests := map[string]func() any{
		"ResolveArgBindings":            func() any { return genmodels.ResolveArgBindings{Dag: doc} },
		"pointer to ResolveArgBindings": func() any { return &genmodels.ResolveArgBindings{Dag: doc} },
		"DagFileParsingResult": func() any {
			return genmodels.DagFileParsingResult{
				Fileloc: "f",
				SerializedDags: []genmodels.LazyDeserializedDAG{
					{Data: genmodels.Data{"__version": 3, "dag": doc["dag"]}},
				},
			}
		},
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, 1, distinctEncodings(t, body))
		})
	}
}

func TestEncodeRequestLeavesOtherFramesAlone(t *testing.T) {
	// An XCom keeps the encoder it has: its value is sorted where it is encoded, and the frame is
	// not. The check is that the frame encoder did not turn on sorting for everything.
	body := func() any {
		m := map[string]any{"type": "SetXCom"}
		for i := range 8 {
			m["k"+strconv.Itoa(i)] = i
		}
		return m
	}
	assert.Greater(t, distinctEncodings(t, body), 1)
}

func TestEncodeRequestWritesTheResolveArgBindingsFieldsAsTheSchemaNamesThem(t *testing.T) {
	data, err := encodeRequest(7, genmodels.ResolveArgBindings{
		Dag: genmodels.Dag{"__version": 3, "dag": map[string]any{"dag_id": "mapped"}},
	})
	require.NoError(t, err)

	var frame []any
	require.NoError(t, msgpack.Unmarshal(data, &frame))
	assert.EqualValues(t, 7, frame[0])
	assert.Equal(t, map[string]any{
		"type": "ResolveArgBindings",
		"dag": map[string]any{
			"__version": int8(3),
			"dag":       map[string]any{"dag_id": "mapped"},
		},
	}, frame[1])
}

// A document whose maps nest maps of a defined element type, as genmodels.Dag is, is written in
// one order at every depth, and keeps every field of the frame.
func TestEncodeRequestSortsNestedNamedMaps(t *testing.T) {
	inner := genmodels.Dag{}
	for i := range 20 {
		inner["k"+strconv.Itoa(i)] = genmodels.Dag{
			"x": i,
			"y": genmodels.Dag{"p": 1, "q": 2, "r": 3},
		}
	}
	body := func() any {
		return genmodels.ResolveArgBindings{Dag: genmodels.Dag{"dag": inner, "__version": 3}}
	}

	assert.Equal(t, 1, distinctEncodings(t, body))

	data, err := encodeRequest(1, body())
	require.NoError(t, err)
	var frame []any
	require.NoError(t, msgpack.Unmarshal(data, &frame))
	doc := frame[1].(map[string]any)
	assert.Equal(t, "ResolveArgBindings", doc["type"])
	assert.Len(t, doc["dag"].(map[string]any)["dag"], 20)
}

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

// A Dag definition names its parameters arg0, arg1, ... and a mapped task with 11 or more of them
// writes arg10 between arg1 and arg2 once the keys are sorted. The sidecar takes the order of the
// cross product from the order of the expand input in this document, so the frame has to write
// every instance the same one: arg1, arg10, arg2.
func TestEncodeRequestWritesTheExpandKeysOfElevenParametersInNameOrder(t *testing.T) {
	expand := map[string]any{}
	bindings := []any{}
	for i := range 12 {
		name := "arg" + strconv.Itoa(i)
		bindings = append(bindings, map[string]any{"name": name, "kind": "param"})
		if i == 2 || i == 10 || i == 11 || i == 1 {
			expand[name] = []any{i}
		}
	}
	doc := genmodels.Dag{"__version": 3, "dag": map[string]any{"tasks": []any{map[string]any{
		"__var": map[string]any{
			"_arg_bindings":          bindings,
			"op_kwargs_expand_input": map[string]any{"value": expand},
		},
	}}}}

	key := func(name string) []byte { return append([]byte{0xa0 | byte(len(name))}, name...) }
	for range 100 {
		data, err := encodeRequest(1, genmodels.ResolveArgBindings{Dag: doc})
		require.NoError(t, err)
		// The expand input is the one place the four names appear next to each other.
		start := bytes.Index(data, []byte("op_kwargs_expand_input"))
		require.GreaterOrEqual(t, start, 0)
		window := data[start:]
		at := func(name string) int { return bytes.Index(window, key(name)) }
		assert.Less(t, at("arg1"), at("arg10"))
		assert.Less(t, at("arg10"), at("arg11"))
		assert.Less(t, at("arg11"), at("arg2"), "arg2 comes after arg11, as strings sort")
	}
}

func TestEncodeRequestFailsLoudlyForADagDocumentItCannotSort(t *testing.T) {
	_, err := encodeRequest(1, genmodels.ResolveArgBindings{
		Dag: genmodels.Dag{"dag": map[string]any{"bad": make(chan int)}},
	})

	assert.ErrorContains(t, err, "encoding the Dag document to sort its keys")
}
