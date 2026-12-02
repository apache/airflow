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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wholeFloatMarshalerTo writes an integer, although it is a float.
type wholeFloatMarshalerTo float64

func (wholeFloatMarshalerTo) MarshalJSONTo(enc *jsontext.Encoder) error {
	return enc.WriteToken(jsontext.Int(5))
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
