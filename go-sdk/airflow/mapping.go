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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"

	"github.com/apache/airflow/go-sdk/pkg/binding"
)

// Entry is one key and its value, from a map that a task expands over. It decodes from the
// two-item [key, value] array that Airflow gives each instance of a dict expansion, so a handler
// reads entry.Key and entry.Value instead of indexing the pair. A map with a named string key
// type still expands, and its key arrives as a string.
//
// Entry only decodes: a task cannot return one, because an XCom is written as encoding/json
// writes it, and the pair would be pushed as an object.
type Entry[V any] struct {
	Key   string
	Value V
}

// UnmarshalJSON decodes a [key, value] array. It leaves e as it was when the data is anything
// else, or when the value does not decode into V.
func (e *Entry[V]) UnmarshalJSON(data []byte) error {
	var pair []json.RawMessage
	if err := json.Unmarshal(data, &pair); err != nil {
		return fmt.Errorf("airflow.Entry: want a [key, value] array: %w", err)
	}
	if len(pair) != 2 {
		return fmt.Errorf(
			"airflow.Entry: want a two-item [key, value] array, got %d item(s)", len(pair),
		)
	}
	var key string
	// encoding/json decodes null into a string without error, and a null key is not a key.
	if err := json.Unmarshal(pair[0], &key); err != nil || bytes.Equal(pair[0], []byte("null")) {
		if err == nil {
			err = errors.New("got null")
		}
		return fmt.Errorf("airflow.Entry: the key must be a string: %w", err)
	}
	var value V
	if bytes.Equal(bytes.TrimSpace(pair[1]), []byte("null")) &&
		!binding.CanHoldNil(reflect.TypeFor[V]()) {
		return fmt.Errorf(
			"airflow.Entry: the value of %q is null, which %s cannot hold; declare V as a "+
				"pointer or any", key, reflect.TypeFor[V](),
		)
	}
	dec := json.NewDecoder(bytes.NewReader(pair[1]))
	// A struct value is checked as an argument is: a key it does not name is an error.
	dec.DisallowUnknownFields()
	if err := dec.Decode(&value); err != nil {
		return fmt.Errorf("airflow.Entry: the value of %q: %w", key, err)
	}
	// encoding/json leaves a missing key or a null at its zero value, where Python fails the call.
	// The numbers are read exactly, so that an integer a float V cannot hold is seen.
	raw := json.NewDecoder(bytes.NewReader(pair[1]))
	raw.UseNumber()
	var element any
	if err := raw.Decode(&element); err == nil {
		if err := binding.CheckElement(element, reflect.TypeFor[V]()); err != nil {
			return fmt.Errorf("airflow.Entry: the value of %q: %w", key, err)
		}
	}
	*e = Entry[V]{Key: key, Value: value}
	return nil
}

// entryValue is what makes a type an Entry for this package and for the runtime, which cannot
// name the generic type: only an Entry instantiation implements it.
type entryValue interface {
	entryValueType() reflect.Type
}

func (Entry[V]) entryValueType() reflect.Type { return reflect.TypeFor[V]() }

// isEntryType reports whether t is an Entry instantiation, or a pointer to one.
func isEntryType(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[entryValue]()) ||
		(t.Kind() != reflect.Pointer && reflect.PointerTo(t).Implements(reflect.TypeFor[entryValue]()))
}

// entryValueType returns V of an Entry[V] type, or of a pointer to one.
func entryValueType(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return reflect.Zero(t).Interface().(entryValue).entryValueType()
}

// The runtime binds a task handler's lone Entry parameter as one value, which pkg/binding cannot
// tell without naming the type.
func init() { binding.RegisterEntryTest(isEntryType) }

// Expandable is an [Input] that [Expand] can expand: a *[TaskRef], or what [Literal] returns. Its
// only method is unexported, so no other type is one.
type Expandable interface {
	Input
	expandable()
}

func (*TaskRef) expandable() {}
func (literal) expandable()  {}

// ExpandRef is the input that [Expand] returns: the values that a mapped task runs over, one
// instance for each. Pass it to [Inputs] of a task that [DagRef.MappedTask] or
// [TaskGroupRef.MappedTask] adds.
type ExpandRef struct {
	src *source
}

func (*ExpandRef) input() {}

// MapRef, ZipRef and ConcatRef are the inputs that [ExpandRef.Map], [ExpandRef.Zip] and
// [ExpandRef.Concat] return. Each is a different type, so that a shape Python refuses, such as a
// map() inside a zip(), has no method to call and does not compile.
type (
	// MapRef is an expanded input whose elements went through Map callables.
	MapRef struct{ src *source }
	// ZipRef is an expanded input that pairs the elements of several sources.
	ZipRef struct{ src *source }
	// ConcatRef is an expanded input that chains several sources.
	ConcatRef struct{ src *source }
)

func (*MapRef) input()    {}
func (*ZipRef) input()    {}
func (*ConcatRef) input() {}

// ListSource is a source that Zip and Concat take: the result of Expand or of Concat. Its methods
// are unexported, so no other type is one.
type ListSource interface {
	Input
	listSource() *source
}

func (e *ExpandRef) listSource() *source { return e.src }
func (c *ConcatRef) listSource() *source { return c.src }

// sourceInput is every input that carries a source: what Expand, Map, Zip and Concat return.
type sourceInput interface {
	Input
	sourceOf() *source
}

func (e *ExpandRef) sourceOf() *source { return e.src }
func (m *MapRef) sourceOf() *source    { return m.src }
func (z *ZipRef) sourceOf() *source    { return z.src }
func (c *ConcatRef) sourceOf() *source { return c.src }

// Map applies fn to each element, as Python's XComArg.map() does. fn is a func(T) (U, error): T
// takes the element, and each later Map takes the U of the one before. A fn that returns
// [SkipTask], or an error that wraps it, skips the instance; any other error fails it, and Airflow
// retries it if the task has retries. The function runs in the SDK, once for each instance, not in
// Airflow.
func (e *ExpandRef) Map(fn any) *MapRef {
	return &MapRef{src: mapOf("airflow.ExpandRef.Map", e.src, fn)}
}

// Map applies another fn after the one before. See [ExpandRef.Map].
func (m *MapRef) Map(fn any) *MapRef { return &MapRef{src: mapOf("airflow.MapRef.Map", m.src, fn)} }

// Map applies fn to each tuple of the zip, which it takes as a slice of the parts' elements. See
// [ExpandRef.Map].
func (z *ZipRef) Map(fn any) *MapRef { return &MapRef{src: mapOf("airflow.ZipRef.Map", z.src, fn)} }

// Map applies fn to each element of the chain. See [ExpandRef.Map].
func (c *ConcatRef) Map(fn any) *MapRef {
	return &MapRef{src: mapOf("airflow.ConcatRef.Map", c.src, fn)}
}

// mapOf returns the source for the map of operand by fn, for the method the author called.
// Chained maps are one source with several callables, as Python flattens them.
func mapOf(method string, operand *source, fn any) *source {
	if operand == nil {
		panic(method + ": the receiver is an airflow.Expand of nothing")
	}
	name := "nil"
	if fn != nil {
		if v := reflect.ValueOf(fn); v.Kind() == reflect.Func && !v.IsNil() {
			name = runtime.FuncForPC(v.Pointer()).Name()
		}
	}
	if operand.kind == sourceMap {
		chained := *operand
		chained.callables = append(slices.Clone(operand.callables), name)
		chained.fns = append(slices.Clone(operand.fns), fn)
		return &chained
	}
	return &source{
		kind: sourceMap, operands: []*source{operand}, callables: []string{name}, fns: []any{fn},
	}
}

// Zip pairs the elements of this source with those of others, element by element, as Python's
// zip() does: an instance gets a slice of one element from each part. The zip stops at the
// shortest part, unless [ZipRef.FillValue] pads the others.
func (e *ExpandRef) Zip(others ...ListSource) *ZipRef {
	return &ZipRef{
		src: &source{kind: sourceZip, operands: partsOf("airflow.ExpandRef.Zip", e.src, others)},
	}
}

// Concat chains this source and others, as Python's concat() does: an instance gets an element of
// the first source, then one of the next, and so on.
func (e *ExpandRef) Concat(others ...ListSource) *ConcatRef {
	return &ConcatRef{src: &source{
		kind: sourceConcat, operands: partsOf("airflow.ExpandRef.Concat", e.src, others),
	}}
}

// Concat chains more sources after those it already chains, as one chain.
func (c *ConcatRef) Concat(others ...ListSource) *ConcatRef {
	return &ConcatRef{src: &source{
		kind: sourceConcat, operands: partsOf("airflow.ConcatRef.Concat", c.src, others),
	}}
}

// partsOf returns the parts of a zip or a concat of first and others, for the method the author
// called. A concat that is a part of a concat is flattened, as Python flattens it.
func partsOf(method string, first *source, others []ListSource) []*source {
	if first == nil {
		panic(method + ": the receiver is an airflow.Expand of nothing")
	}
	var parts []*source
	if first.kind == sourceConcat {
		parts = slices.Clone(first.operands)
	} else {
		parts = []*source{first}
	}
	for i, other := range others {
		if other == nil || reflect.ValueOf(other).IsNil() || other.listSource() == nil {
			panic(fmt.Sprintf("%s: source %d is nil", method, i+1))
		}
		parts = append(parts, other.listSource())
	}
	return parts
}

// FillValue pads the shorter parts of the zip with value, so that the zip is as long as the
// longest, as Python's fillvalue does. Without it the zip is as long as the shortest. value is
// JSON, as an [Literal] is, and nil pads with null.
func (z *ZipRef) FillValue(value any) *ZipRef {
	if z == nil || z.src == nil {
		panic("airflow.ZipRef.FillValue: the receiver is not a Zip that ExpandRef.Zip returned")
	}
	filled := *z.src
	filled.fillCalls++
	if filled.fillCalls == 1 {
		filled.hasFill = true
		filled.fill, filled.fillErr = copyLiteral(value)
	}
	return &ZipRef{src: &filled}
}

// Expand marks an input of a mapped task as the one that varies: the task runs once for each
// element of in, as Python's expand() does for one argument. in is a *[TaskRef], whose result is
// a slice, an array, or a map with string keys, or a [Literal] of one of them.
//
//	files := dag.Task(listFiles)
//	dag.MappedTask(measure, airflow.Inputs(airflow.Literal("raw"), airflow.Expand(files)))
//
// An instance gets one element of a slice or array, or one [Entry] of a map, and every other input
// as it is. The inputs that are not marked Expand are what Python calls partial. With more than
// one Expand, the task runs over their cross product, and the last one varies fastest. The
// arguments are ordered by name, so with 11 or more parameters arg10 sorts before arg2 and the
// cross product varies them in that order; every instance sees the same order, so the instances
// still cover each combination once.
//
// An element that is a JSON object fills a struct parameter as encoding/json fills it, matching a
// key to a field without regard to case. The check follows the encoding/json the bundle is built
// with, v1 or the v2 that is the default from Go 1.27, in two ways: which of several fields that
// differ only in case a key fills, and the key of a field whose tag name v1 treats as invalid,
// such as json:"°C", which v1 writes under the Go name and v2 under the tag name. The instance
// fails when the object leaves out the key of a field that is not tagged omitempty or omitzero, as
// Python fails a missing argument; for an object of a literal, the method that adds the task
// panics. A field that an embedded pointer promotes is optional, and a type with its own
// UnmarshalJSON method is not checked. A whole number that a float parameter or field cannot hold
// exactly fails the same way. A nil slice or map literal expands as an empty one, as a task pushes
// it.
//
// A task whose result is a mapped task's passes it plainly, without Expand, to a parameter of
// type [XComSequence], which reads the results of every instance.
func Expand(in Expandable) *ExpandRef {
	switch in := in.(type) {
	case *TaskRef:
		return &ExpandRef{src: &source{kind: sourceRef, ref: in}}
	case literal:
		return &ExpandRef{src: &source{kind: sourceLiteral, value: expandValue(in), literal: &in}}
	}
	return &ExpandRef{src: nil}
}

// expandValue returns the JSON a literal expands over. A nil slice or map, which encoding/json
// writes as null, is empty, as a task pushes it, so that a value expands the same way from a task
// or a literal.
func expandValue(in literal) any {
	if in.value != nil || in.typ == nil || implementsMarshaler(in.typ) {
		return in.value
	}
	switch in.typ.Kind() {
	case reflect.Slice:
		return []any{}
	case reflect.Map:
		return map[string]any{}
	}
	return in.value
}

// sourceKind says what a source reads.
type sourceKind int

const (
	// sourceRef reads the result of one task.
	sourceRef sourceKind = iota
	// sourceLiteral is a JSON array or object that the Dag holds.
	sourceLiteral
	// sourceMap applies callables to the one operand.
	sourceMap
	// sourceZip pairs the operands, element by element.
	sourceZip
	// sourceConcat chains the operands.
	sourceConcat
)

// source is the tree behind one expanded input of a mapped task, as Python's XComArg tree is
// behind one expand() argument. It is the model the serializer writes, and what the methods that
// build a source record.
type source struct {
	kind sourceKind
	// ref is the task that a sourceRef reads.
	ref *TaskRef
	// value is the JSON copy of a sourceLiteral, and literal is the Literal it came from.
	value   any
	literal *literal
	// operands is the one operand of a sourceMap, and the parts of a sourceZip or sourceConcat,
	// in order.
	operands []*source
	// callables names the functions of a sourceMap, in the order they run. Python writes the
	// source of each; Go has no source to write, so it writes the name, which is for display.
	callables []string
	// fns are the callables themselves, in the same order, for the checks and for the runtime.
	fns []any
	// hasFill is true when FillValue was called on a sourceZip, even for nil: Python pads with
	// None only when it is told to.
	hasFill bool
	fill    any
	// fillCalls counts the calls to FillValue, and fillErr says why the fill value is not JSON.
	fillCalls int
	fillErr   error
}

// refs returns every task the source reads, in the order the tree names them.
func (s *source) refs() []*TaskRef {
	if s.kind == sourceRef {
		return []*TaskRef{s.ref}
	}
	var refs []*TaskRef
	for _, operand := range s.operands {
		refs = append(refs, operand.refs()...)
	}
	return refs
}

// encodeForExpand writes a JSON value the way Python's BaseSerialization writes a plain value that
// a task holds: an object is {"__type": "dict", "__var": {...}}, an array is an array of encoded
// items, and a scalar or null is itself. Airflow's check of a mapped task decodes this form, and so
// does the sidecar that resolves an instance.
func encodeForExpand(value any) any {
	switch v := value.(type) {
	case map[string]any:
		encoded := make(map[string]any, len(v))
		for key, item := range v {
			encoded[key] = encodeForExpand(item)
		}
		return map[string]any{"__type": "dict", "__var": encoded}
	case []any:
		encoded := make([]any, len(v))
		for i, item := range v {
			encoded[i] = encodeForExpand(item)
		}
		return encoded
	}
	return value
}

// xcomRef is the written form of a reference to the result of a task.
func xcomRef(taskID string) map[string]any {
	return map[string]any{"task_id": taskID, "key": "return_value"}
}

// encodeXComRef wraps a written source or task reference as Python writes an XComArg.
func encodeXComRef(body map[string]any) map[string]any {
	return map[string]any{"__type": "xcomref", "__var": body}
}

// encodeExpandValue writes one expanded input of a mapped task: an array or an object for a
// literal, and the outermost xcomref for a task or a source, with the nested sources bare.
func encodeExpandValue(s *source) any {
	if s.kind == sourceLiteral {
		return encodeForExpand(s.value)
	}
	return encodeXComRef(encodeSource(s))
}

// encodeSource writes a source as a core XComArg dict: the reference of a task, or a dict of its
// type, its operands and what it adds. A fill value is written bare, as Python writes it, and
// only when FillValue set one.
func encodeSource(s *source) map[string]any {
	switch s.kind {
	case sourceRef:
		return xcomRef(s.ref.taskID)
	case sourceMap:
		return map[string]any{
			"type":      "map",
			"arg":       encodeSource(s.operands[0]),
			"callables": slices.Clone(s.callables),
		}
	}
	args := make([]any, len(s.operands))
	for i, operand := range s.operands {
		args[i] = encodeSource(operand)
	}
	encoded := map[string]any{"type": "concat", "args": args}
	if s.kind == sourceZip {
		encoded["type"] = "zip"
		if s.hasFill {
			encoded["fillvalue"] = copyJSON(s.fill)
		}
	}
	return encoded
}
