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

//go:build go1.27 && goexperiment.jsonv2

// Since Go 1.27, encoding/json writes a map[any]any and calls MarshalJSONTo, unless it is built with
// GOEXPERIMENT=nojsonv2. The type MarshalJSONTo takes does not exist for older versions.

package execution

import (
	"encoding/json/jsontext"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wholeFloatMarshalerTo writes an integer, although it is a float.
type wholeFloatMarshalerTo float64

func (wholeFloatMarshalerTo) MarshalJSONTo(enc *jsontext.Encoder) error {
	return enc.WriteToken(jsontext.Int(5))
}

// wholeFloatAppendOnlyKey writes the key 1 as 2 and the key 2 as 3. It has no MarshalText.
type wholeFloatAppendOnlyKey int

func (k wholeFloatAppendOnlyKey) AppendText(b []byte) ([]byte, error) {
	return strconv.AppendInt(b, int64(k)+1, 10), nil
}

func TestEncodeJSONValueKeepsWholeFloatInGo127Values(t *testing.T) {
	tests := []struct {
		name  string
		value any
		want  any
	}{
		{
			name:  "map of any keys",
			value: map[any]any{"f": 5.0, "i": 5},
			want:  map[string]any{"f": 5.0, "i": int64(5)},
		},
		{
			name:  "any key that is not a string",
			value: map[any]any{1: 5.0},
			want:  map[string]any{"1": 5.0},
		},
		{
			name:  "map key with AppendText only",
			value: map[wholeFloatAppendOnlyKey]any{1: 5, 2: 5.0},
			want:  map[string]any{"2": int64(5), "3": 5.0},
		},
		{name: "type with MarshalJSONTo", value: wholeFloatMarshalerTo(5), want: int64(5)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encoded, _, err := encodeJSONValue(tc.value)
			require.NoError(t, err)

			var got any
			require.NoError(t, unmarshalNormalized(encoded, &got))
			assert.Equal(t, tc.want, got)
		})
	}
}
