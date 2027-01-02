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
	"go/ast"
	"go/parser"
	"go/token"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMapIndexTemplateIsDocumentedAsDeprecated parses the generated TaskSpec, so that a
// regeneration that loses the override of internal/genspec is caught. A Deprecated: paragraph is
// what makes gopls and staticcheck flag a caller.
func TestMapIndexTemplateIsDocumentedAsDeprecated(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "spec.gen.go", nil, parser.ParseComments)
	require.NoError(t, err)

	var doc string
	ast.Inspect(file, func(n ast.Node) bool {
		spec, ok := n.(*ast.TypeSpec)
		if !ok || spec.Name.Name != "TaskSpec" {
			return true
		}
		for _, field := range spec.Type.(*ast.StructType).Fields.List {
			for _, name := range field.Names {
				if name.Name == "MapIndexTemplate" {
					doc = field.Doc.Text()
				}
			}
		}
		return false
	})

	assert.Contains(t, doc, "\nDeprecated: ")
	assert.Contains(t, doc, "SetRenderedMapIndex")
}
