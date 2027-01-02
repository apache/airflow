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
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
)

var (
	jsonMarshalerType   = reflect.TypeFor[json.Marshaler]()
	jsonUnmarshalerType = reflect.TypeFor[json.Unmarshaler]()
	textMarshalerType   = reflect.TypeFor[encoding.TextMarshaler]()
	stringType          = reflect.TypeFor[string]()
)

func implementsMarshaler(t reflect.Type) bool {
	for _, candidate := range []reflect.Type{t, reflect.PointerTo(t)} {
		if candidate.Implements(jsonMarshalerType) || candidate.Implements(textMarshalerType) {
			return true
		}
	}
	return false
}

// implementsUnmarshaler reports whether t, or a pointer to it, decodes itself from JSON.
func implementsUnmarshaler(t reflect.Type) bool {
	for _, candidate := range []reflect.Type{t, reflect.PointerTo(t)} {
		if candidate.Implements(jsonUnmarshalerType) {
			return true
		}
	}
	return false
}

// derefOnce returns the type a pointer points at, and t for anything else.
func derefOnce(t reflect.Type) reflect.Type {
	if t.Kind() == reflect.Pointer {
		return t.Elem()
	}
	return t
}

// isBytes reports a slice of bytes, which encoding/json writes as a string. It writes an array of
// bytes as a list of numbers.
func isBytes(t reflect.Type) bool {
	if t.Kind() != reflect.Slice {
		return false
	}
	elem := t.Elem()
	return elem.Kind() == reflect.Uint8 && !implementsMarshaler(elem)
}

func article(t reflect.Type) string {
	name := t.String()
	if strings.ContainsRune("aeiouAEIOU", rune(name[0])) {
		return "an " + name
	}
	return "a " + name
}

// canPushNull reports whether a task of result type t can push null.
func canPushNull(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Interface:
		return true
	}
	return implementsMarshaler(t)
}

// holdsEntry returns the first airflow.Entry that a value of type t is or holds, which encoding/json
// would write as an object.
func holdsEntry(t reflect.Type, seen map[reflect.Type]bool) (reflect.Type, bool) {
	if seen[t] {
		return nil, false
	}
	seen[t] = true
	if isEntryType(t) && t.Kind() != reflect.Pointer {
		return t, true
	}
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array:
		return holdsEntry(t.Elem(), seen)
	case reflect.Map:
		return holdsEntry(t.Elem(), seen)
	case reflect.Struct:
		for i := range t.NumField() {
			if field := t.Field(i); field.IsExported() {
				if found, ok := holdsEntry(field.Type, seen); ok {
					return found, true
				}
			}
		}
	}
	return nil, false
}

// checkResultType panics for a task whose result is or holds an airflow.Entry, which only decodes.
func (d *DagRef) checkResultType(method, taskID string, result reflect.Type) {
	if result == nil {
		return
	}
	if entry, ok := holdsEntry(result, map[reflect.Type]bool{}); ok {
		panic(fmt.Sprintf(
			"%s: task %q of Dag %q returns %s, which only decodes: an XCom is written as "+
				"encoding/json writes it, so the pair would be pushed as an object; return a "+
				"slice of structs or a map[string]V",
			method, taskID, d.dagID, entry,
		))
	}
}

func jsonKind(v any) string {
	switch v.(type) {
	case string:
		return "a string"
	case bool:
		return "a bool"
	case nil:
		return "null"
	}
	return "a number"
}

// checkExpandInput panics unless every instance of a mapped task can receive the element of the
// source in the parameter of type paramType. param counts from 1, after the Context.
func (d *DagRef) checkExpandInput(
	method, taskID string, param int, paramType reflect.Type, src *source, pre decodeResults,
) {
	prefix := fmt.Sprintf("%s: task %q of Dag %q: ", method, taskID, d.dagID)
	if paramType == xcomSequenceType {
		panic(fmt.Sprintf(
			"%sparameter %d is an airflow.XComSequence, which reads every result of a task, and "+
				"gets an airflow.Expand, which gives each instance one element; pass the task to "+
				"airflow.Inputs itself to read all its results, or declare the element's type",
			prefix, param,
		))
	}
	switch src.kind {
	case sourceLiteral:
		d.checkExpandLiteral(prefix, param, paramType, src, pre)
	case sourceRef:
		d.checkExpandRef(method, taskID, prefix, param, paramType, src.ref)
	default:
		d.checkComposite(method, taskID, prefix, param, paramType, src, pre)
	}
}

func (d *DagRef) checkExpandRef(
	method, taskID, prefix string, param int, paramType reflect.Type, upstream *TaskRef,
) {
	switch {
	case upstream.triggerDagRun != nil:
		panic(fmt.Sprintf(
			"%s: task %q of Dag %q takes parameter %d from task %q, "+
				"but that task comes from airflow.TriggerDagRun and returns no result",
			method, taskID, d.dagID, param, upstream.taskID,
		))
	case upstream.resultType == nil:
		panic(fmt.Sprintf(
			"%s: task %q of Dag %q takes parameter %d from task %q, "+
				"but that task returns only an error",
			method, taskID, d.dagID, param, upstream.taskID,
		))
	case upstream.mapped:
		result := upstream.resultType
		if canPushNull(result) && !binding.CanHoldNil(paramType) {
			panic(fmt.Sprintf(
				"%sparameter %d is %s and cannot hold nil, but task %q is mapped and returns %s, "+
					"which can push null; declare the parameter as %s",
				prefix, param, paramType, upstream.taskID, result, nullSafeName(result),
			))
		}
		if !result.AssignableTo(paramType) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each instance of task %q, which returns %s, "+
					"so each element is %s and cannot be assigned to %s",
				prefix, param, paramType, upstream.taskID, result, article(result), paramType,
			))
		}
		return
	}
	result := upstream.resultType
	notExpandable := func() {
		panic(fmt.Sprintf(
			"%sparameter %d expands over task %q, which returns %s; airflow.Expand reads a "+
				"slice, an array or a map[string]T, so return one of them or declare any",
			prefix, param, upstream.taskID, result,
		))
	}
	if implementsMarshaler(result) {
		notExpandable()
	}
	listed := derefOnce(result)
	switch {
	case isBytes(listed):
		notExpandable()
	case listed.Kind() == reflect.Slice || listed.Kind() == reflect.Array:
		// An element of any is checked when the instance runs.
		elem := listed.Elem()
		if !(elem.Kind() == reflect.Interface && elem.NumMethod() == 0) &&
			!elem.AssignableTo(paramType) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each element of task %q, which returns %s, "+
					"so each element is %s and cannot be assigned to %s",
				prefix, param, paramType, upstream.taskID, result, article(listed.Elem()),
				paramType,
			))
		}
	case listed.Kind() == reflect.Map && listed.Key().Kind() == reflect.String:
		if !pairAccepts(paramType, listed.Elem()) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each entry of task %q, which returns %s, so each "+
					"element is an airflow.Entry holding a string and %s, and %s cannot hold "+
					"it; declare an airflow.Entry[%s], a [2]any or a []any",
				prefix, param, paramType, upstream.taskID, result, article(listed.Elem()),
				paramType, listed.Elem(),
			))
		}
	case listed.Kind() == reflect.Interface && listed.NumMethod() == 0:
		// Checked when the task runs: the supervisor fails a value that is not a list or a dict.
	default:
		notExpandable()
	}
}

func pointerTo(t reflect.Type) reflect.Type { return reflect.PointerTo(t) }

// nullSafeName names a parameter type that takes every element of a mapped task that returns
// result, null included: result itself when it is a pointer or an interface, and any otherwise.
func nullSafeName(result reflect.Type) string {
	switch {
	case result.Kind() == reflect.Interface && result.NumMethod() == 0:
		return "any"
	case result.Kind() == reflect.Pointer || result.Kind() == reflect.Interface:
		return result.String()
	}
	return "any"
}

// literalPairAccepts reports whether a parameter of type param can take the [key, value] pairs of
// a literal map of type literal, as pairAccepts does for a task's map. The values of a map of an
// interface are checked when they decode, so only the shape of the parameter is checked for them.
func literalPairAccepts(param, literal reflect.Type) bool {
	if implementsUnmarshaler(param) {
		// It decodes the pair itself, which the decode of each entry checks.
		return true
	}
	if literal != nil {
		if t := derefOnce(literal); t.Kind() == reflect.Map &&
			t.Elem().Kind() != reflect.Interface {
			return pairAccepts(param, t.Elem())
		}
	}
	switch {
	case param.Kind() == reflect.Interface && param.NumMethod() == 0, isEntryType(param):
		return true
	case param.Kind() == reflect.Slice || (param.Kind() == reflect.Array && param.Len() == 2):
		return stringType.AssignableTo(param.Elem())
	}
	return false
}

// pairAccepts reports whether a parameter of type param can take the [key, value] pair of a map
// whose values have type value: an Entry whose V takes the value, a two-item array or a slice, or
// any.
func pairAccepts(param, value reflect.Type) bool {
	switch {
	case param.Kind() == reflect.Interface && param.NumMethod() == 0:
		return true
	case isEntryType(param):
		return value.AssignableTo(entryValueType(param))
	case param.Kind() == reflect.Slice || (param.Kind() == reflect.Array && param.Len() == 2):
		return stringType.AssignableTo(param.Elem()) && value.AssignableTo(param.Elem())
	}
	return false
}

func (d *DagRef) checkExpandLiteral(
	prefix string, param int, paramType reflect.Type, src *source, pre decodeResults,
) {
	lit := src.literal
	if lit.err != nil {
		panic(fmt.Sprintf(
			"%sthe airflow.Literal for parameter %d is not valid: %v", prefix, param, lit.err,
		))
	}
	if lit.typ != nil {
		t := derefOnce(lit.typ)
		isWrongShape := isBytes(t) || t.Kind() == reflect.Struct || implementsMarshaler(lit.typ) ||
			(t.Kind() == reflect.Map && t.Key().Kind() != reflect.String)
		if isWrongShape {
			panic(fmt.Sprintf(
				"%sthe airflow.Literal for parameter %d has the type %s, which encoding/json "+
					"does not write as a list or a dict; expand a slice or a map[string]T",
				prefix, param, lit.typ,
			))
		}
	}
	switch value := src.value.(type) {
	case []any:
		for i := range value {
			if err := pre.err(param, partItem, i, ""); err != nil {
				panic(fmt.Sprintf(
					"%sparameter %d: item %d of the airflow.Literal cannot be decoded into %s: %v",
					prefix, param, i, paramType, err,
				))
			}
		}
	case map[string]any:
		if !literalPairAccepts(paramType, lit.typ) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each entry of the airflow.Literal, which is a "+
					"[key, value] pair; declare an airflow.Entry[V], a [2]any or a []any",
				prefix, param, paramType,
			))
		}
		keys := make([]string, 0, len(value))
		for key := range value {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			if err := pre.err(param, partEntry, 0, key); err != nil {
				panic(fmt.Sprintf(
					"%sparameter %d: entry %q of the airflow.Literal cannot be decoded into %s: %v",
					prefix, param, key, paramType, err,
				))
			}
		}
	default:
		panic(fmt.Sprintf(
			"%sthe airflow.Literal for parameter %d is %s, but airflow.Expand takes a slice, an "+
				"array or a map with string keys; Python's expand() takes a list, a dict or a "+
				"task's output",
			prefix, param, jsonKind(src.value),
		))
	}
}

// expandRefusal returns the message of the panic for an airflow.Expand among the inputs of a task
// that cannot be mapped, or "" when the task is mapped or has no Expand.
func (d *DagRef) expandRefusal(
	method, taskID string,
	group *TaskGroupRef,
	decider decider,
	isSetup, isTeardown, mapped bool,
	inputs []Input,
) string {
	hasExpand := slices.ContainsFunc(inputs, func(in Input) bool {
		_, ok := in.(sourceInput)
		return ok
	})
	if mapped || !hasExpand {
		return ""
	}
	prefix := fmt.Sprintf(
		"%s: task %q of Dag %q has an airflow.Expand among its inputs, ",
		method,
		taskID,
		d.dagID,
	)
	switch decider.(type) {
	case *LoopRef:
		return fmt.Sprintf(
			"%s: task group %q of Dag %q: the function of airflow.Until has an airflow.Expand "+
				"among its inputs, but the gate of a loop cannot be mapped",
			method, group.groupID, d.dagID,
		)
	case *IfRef:
		return prefix + "but a condition cannot be mapped"
	case *SwitchRef:
		return prefix + "but a switch cannot be mapped"
	}
	switch {
	case isSetup:
		return prefix + "but a setup task cannot be mapped"
	case isTeardown:
		return prefix + "but a teardown task cannot be mapped"
	}
	return prefix + "so it is a mapped task; add it with " + strings.TrimSuffix(
		method,
		"Task",
	) + "MappedTask"
}

// checkMappedSpec panics for the settings of a mapped task that Python refuses.
func (d *DagRef) checkMappedSpec(method, taskID string, spec TaskSpec, inputs []taskInput) {
	if spec.TriggerRule != TriggerRuleAlways {
		return
	}
	for _, input := range inputs {
		if input.expand == nil {
			continue
		}
		if refs := input.expand.refs(); len(refs) > 0 {
			panic(fmt.Sprintf(
				"%s: task %q of Dag %q expands over the output of task %q, which "+
					"airflow.TriggerRuleAlways does not allow: the task would run even when %q "+
					"failed and left nothing to expand over",
				method, taskID, d.dagID, refs[0].taskID, refs[0].taskID,
			))
		}
	}
}

// newMappedTask wraps the task of a mapped task with what the runtime needs to resolve an
// instance: the type each Expand fills.
func newMappedTask(task bundle.Task, inputs []taskInput) *bundle.MappedTask {
	expanded := map[string]reflect.Type{}
	fns := map[string][]bundle.MapFn{}
	for i, input := range inputs {
		if input.expand == nil {
			continue
		}
		expanded[argName(i)] = input.paramType
		if input.expand.kind != sourceMap {
			continue
		}
		for n, fn := range input.expand.fns {
			v := reflect.ValueOf(fn)
			fns[argName(i)] = append(fns[argName(i)], bundle.MapFn{
				Fn: v, In: v.Type().In(0), Out: v.Type().Out(0), Name: input.expand.callables[n],
			})
		}
	}
	return &bundle.MappedTask{Task: task, Expanded: expanded, MapFns: fns}
}

// elemInfo is what an instance receives from a source, before a parameter takes it.
type elemInfo struct {
	// typ is the element type, and nil when it is checked at run time because the producer
	// returns any.
	typ reflect.Type
	// pair is the value type of a map's entries, and nil for any other element.
	pair reflect.Type
	// zipped holds the parts of a zip, whose element is a slice of the parts' elements.
	zipped []elemInfo
	// alternatives holds the parts of a concat, each of which the parameter has to take.
	alternatives []elemInfo
	// task is the producer, for the message.
	task *TaskRef
}

func accepts(param reflect.Type, info elemInfo) bool {
	switch {
	case info.zipped != nil:
		return zipAccepts(param, info.zipped)
	case info.alternatives != nil:
		for _, alternative := range info.alternatives {
			if !accepts(param, alternative) {
				return false
			}
		}
		return true
	case info.pair != nil:
		return pairAccepts(param, info.pair)
	case info.typ == nil:
		return true
	}
	return info.typ.AssignableTo(param)
}

// zipAccepts reports whether param is a slice, or an array of one item per part, that every part's
// element can be assigned to.
func zipAccepts(param reflect.Type, parts []elemInfo) bool {
	switch {
	case param.Kind() == reflect.Slice:
	case param.Kind() == reflect.Array && param.Len() == len(parts):
	default:
		return false
	}
	for _, part := range parts {
		if !accepts(param.Elem(), part) {
			return false
		}
	}
	return true
}

// refInfo returns what an instance gets from one task, for a Map, a Zip or a Concat. forList is
// true for a Zip or Concat part, which cannot read a map.
func (d *DagRef) refInfo(prefix string, param int, upstream *TaskRef, forList bool) elemInfo {
	// Checked before the mapped case: a mapped task that returns only an error pushes nothing.
	switch {
	case upstream.triggerDagRun != nil:
		panic(fmt.Sprintf(
			"%sparameter %d expands over task %q, which comes from airflow.TriggerDagRun and "+
				"returns no result",
			prefix, param, upstream.taskID,
		))
	case upstream.resultType == nil:
		panic(fmt.Sprintf(
			"%sparameter %d expands over task %q, which returns only an error",
			prefix, param, upstream.taskID,
		))
	}
	if upstream.mapped {
		return elemInfo{typ: upstream.resultType, task: upstream}
	}
	result := upstream.resultType
	notExpandable := func() {
		panic(fmt.Sprintf(
			"%sparameter %d expands over task %q, which returns %s; airflow.Expand reads a "+
				"slice, an array or a map[string]T, so return one of them or declare any",
			prefix, param, upstream.taskID, result,
		))
	}
	if implementsMarshaler(result) {
		notExpandable()
	}
	listed := derefOnce(result)
	switch {
	case isBytes(listed):
		notExpandable()
	case listed.Kind() == reflect.Slice || listed.Kind() == reflect.Array:
		elem := listed.Elem()
		if elem.Kind() == reflect.Interface && elem.NumMethod() == 0 {
			return elemInfo{task: upstream}
		}
		return elemInfo{typ: elem, task: upstream}
	case listed.Kind() == reflect.Map && listed.Key().Kind() == reflect.String:
		if forList {
			panic(fmt.Sprintf(
				"%sparameter %d: Zip and Concat cannot read the map that task %q returns, "+
					"because Python hands them a dict's keys and not the airflow.Entry pairs Go "+
					"gives elsewhere; use Map over the map, or return a slice",
				prefix, param, upstream.taskID,
			))
		}
		return elemInfo{pair: listed.Elem(), task: upstream}
	case listed.Kind() == reflect.Interface && listed.NumMethod() == 0:
		return elemInfo{task: upstream}
	}
	notExpandable()
	return elemInfo{}
}

// sourceInfo walks a source that is not a literal at its root.
func (d *DagRef) sourceInfo(prefix string, param int, src *source, forList bool) elemInfo {
	switch src.kind {
	case sourceLiteral:
		panic(fmt.Sprintf(
			"%sparameter %d: Map, Zip and Concat read another task's output, and "+
				"airflow.Expand(airflow.Literal(...)) has no task to read; call them on "+
				"airflow.Expand of a task",
			prefix, param,
		))
	case sourceRef:
		return d.refInfo(prefix, param, src.ref, forList)
	case sourceMap:
		return d.mapInfo(prefix, param, src)
	}
	parts := make([]elemInfo, len(src.operands))
	for i, operand := range src.operands {
		parts[i] = d.sourceInfo(prefix, param, operand, true)
	}
	if src.kind == sourceZip {
		return elemInfo{zipped: parts}
	}
	return elemInfo{alternatives: parts}
}

var errorType = reflect.TypeFor[error]()

// mapInfo checks the callables of a map, and returns the element the last one returns.
func (d *DagRef) mapInfo(prefix string, param int, src *source) elemInfo {
	input := d.sourceInfo(prefix, param, src.operands[0], false)
	var previous reflect.Type
	for n, fn := range src.fns {
		call := n + 1
		if fn == nil ||
			(reflect.ValueOf(fn).Kind() == reflect.Func && reflect.ValueOf(fn).IsNil()) {
			panic(fmt.Sprintf("%sparameter %d: the Map callable %d is nil", prefix, param, call))
		}
		t := reflect.TypeOf(fn)
		if t.Kind() != reflect.Func || t.NumIn() != 1 || t.IsVariadic() || t.NumOut() != 2 ||
			t.Out(1) != errorType {
			panic(fmt.Sprintf(
				"%sparameter %d: the Map callable %d must be a func(T) (U, error), not %s",
				prefix, param, call, t,
			))
		}
		switch {
		case n == 0:
			if !binding.IsDecodableType(t.In(0)) {
				panic(fmt.Sprintf(
					"%sparameter %d: the Map callable 1 takes %s, which an element cannot be "+
						"decoded into; declare its parameter as the element type of the source, "+
						"or as any",
					prefix, param, t.In(0),
				))
			}
			checkMappedNullIn(prefix, param, t.In(0), input)
			if !accepts(t.In(0), input) {
				hint := "the element type of the source, or as any"
				if input.zipped != nil {
					hint = "[]any, or a slice or array that each part's element can be assigned to"
				}
				panic(fmt.Sprintf(
					"%sparameter %d: the Map callable 1 takes %s, which cannot take the elements "+
						"of this source; declare its parameter as %s",
					prefix, param, t.In(0), hint,
				))
			}
		case !previous.AssignableTo(t.In(0)):
			panic(fmt.Sprintf(
				"%sparameter %d: the Map callable %d takes %s, but the callable before it "+
					"returns %s",
				prefix, param, call, t.In(0), previous,
			))
		}
		previous = t.Out(0)
	}
	return elemInfo{typ: previous}
}

// checkComposite checks a Map, a Zip or a Concat that is the input of parameter param.
func (d *DagRef) checkComposite(
	method, taskID, prefix string, param int, paramType reflect.Type, src *source,
	pre decodeResults,
) {
	info := d.sourceInfo(prefix, param, src, false)
	zip := src
	if src.kind == sourceMap {
		zip = src.operands[0]
		if zip.kind != sourceZip {
			zip = nil
		}
		if last := src.fns[len(src.fns)-1]; !info.typ.AssignableTo(paramType) {
			panic(fmt.Sprintf(
				"%sparameter %d: the last Map callable returns %s, which cannot be assigned to %s",
				prefix, param, reflect.TypeOf(last).Out(0), paramType,
			))
		}
		if zip != nil {
			target := reflect.TypeOf(src.fns[0]).In(0)
			d.checkFill(prefix, param, target, zip, pre)
		}
		return
	}
	if info.zipped != nil {
		if !zipAccepts(paramType, info.zipped) {
			panic(fmt.Sprintf(
				"%sparameter %d takes %s, but a Zip of %d parts gives a slice of its parts; "+
					"declare it as []any, or a slice or [%d]T array whose element every part's "+
					"element can be assigned to",
				prefix, param, paramType, len(info.zipped), len(info.zipped),
			))
		}
		checkMappedNullIn(prefix, param, paramType, info)
		d.checkFill(prefix, param, paramType, src, pre)
		return
	}
	for _, part := range concatLeaves(info) {
		if !accepts(paramType, part) {
			if part.task == nil {
				panic(fmt.Sprintf(
					"%sparameter %d takes %s, which cannot take the elements of every part of "+
						"the Concat", prefix, param, paramType,
				))
			}
			panic(fmt.Sprintf(
				"%sparameter %d takes %s from each element of task %q, which returns %s, so "+
					"each element cannot be assigned to %s",
				prefix, param, paramType, part.task.taskID, part.task.resultType, paramType,
			))
		}
		checkMappedNull(prefix, param, paramType, part)
	}
}

// concatLeaves returns the parts of a concat, with the parts of a concat among them in its place.
func concatLeaves(info elemInfo) []elemInfo {
	if info.alternatives == nil {
		return []elemInfo{info}
	}
	var leaves []elemInfo
	for _, part := range info.alternatives {
		leaves = append(leaves, concatLeaves(part)...)
	}
	return leaves
}

// checkMappedNullIn applies checkMappedNull to every task that info reads, where target takes its
// elements: each part of a concat, nested ones too, and each part of a zip, whose tuple target
// holds.
func checkMappedNullIn(prefix string, param int, target reflect.Type, info elemInfo) {
	if info.zipped != nil {
		if target.Kind() != reflect.Slice && target.Kind() != reflect.Array {
			return
		}
		for _, part := range info.zipped {
			checkMappedNullIn(prefix, param, target.Elem(), part)
		}
		return
	}
	for _, leaf := range concatLeaves(info) {
		checkMappedNull(prefix, param, target, leaf)
	}
}

// checkMappedNull panics when part reads every instance of a mapped task that can push null, and
// target, which takes each of its elements, cannot hold nil, as a plain Expand of it panics.
func checkMappedNull(prefix string, param int, target reflect.Type, part elemInfo) {
	if part.task == nil || !part.task.mapped || !canPushNull(part.task.resultType) ||
		binding.CanHoldNil(target) {
		return
	}
	panic(fmt.Sprintf(
		"%sparameter %d takes %s from each instance of task %q, which is mapped and returns %s, "+
			"which can push null; declare it as %s",
		prefix, param, target, part.task.taskID, part.task.resultType,
		nullSafeName(part.task.resultType),
	))
}

// holdsMap reports a JSON value that is or holds an object.
func holdsMap(value any) bool {
	switch v := value.(type) {
	case map[string]any:
		return true
	case []any:
		return slices.ContainsFunc(v, holdsMap)
	}
	return false
}

// checkFill checks the FillValue of a zip against the element type of the slice or array that
// takes the zip's tuples.
func (d *DagRef) checkFill(
	prefix string, param int, target reflect.Type, zip *source, pre decodeResults,
) {
	if zip == nil || zip.kind != sourceZip {
		return
	}
	if zip.fillCalls > 1 {
		panic(fmt.Sprintf(
			"%sparameter %d: FillValue called twice on one Zip; call it once", prefix, param,
		))
	}
	if !zip.hasFill {
		return
	}
	if zip.fillErr != nil {
		panic(fmt.Sprintf(
			"%sparameter %d: the FillValue is not valid: %v", prefix, param, zip.fillErr,
		))
	}
	if holdsMap(zip.fill) {
		panic(fmt.Sprintf(
			"%sparameter %d: the FillValue holds a map, which the Dag processor cannot read from "+
				"a zip(); pad with a scalar, nil or a slice of scalars",
			prefix, param,
		))
	}
	elem := target.Elem()
	if zip.fill == nil {
		if !binding.CanHoldNil(elem) {
			panic(fmt.Sprintf(
				"%sparameter %d: FillValue(nil) pads with null, which %s cannot hold; declare "+
					"the element as any or a pointer",
				prefix, param, elem,
			))
		}
		return
	}
	if err := pre.err(param, partFill, 0, ""); err != nil {
		panic(fmt.Sprintf(
			"%sparameter %d: the FillValue %v cannot be decoded into %s, the element type of "+
				"the parameter: %v",
			prefix, param, zip.fill, elem, err,
		))
	}
}

// The parts of an input that decode, which decodeResults keys tell apart.
const (
	partLiteral = 'l' // a plain literal
	partItem    = 'i' // an item of an expanded literal list
	partEntry   = 'e' // an entry of an expanded literal map
	partFill    = 'f' // the fill value of a zip
)

type decodeKey struct {
	param int
	part  byte
	index int
	key   string
}

// decodeResults holds what decoding each literal of a task's inputs into its parameter gave. The
// decode runs the author's UnmarshalJSON, which may call the Dag, so addTask decodes before it takes
// d.mu and the checks under the lock only read the results. A part that was not decoded has no
// result and no error.
type decodeResults map[decodeKey]error

func (r decodeResults) err(param int, part byte, index int, key string) error {
	return r[decodeKey{param, part, index, key}]
}

// prepassDecode decodes the literals that the inputs in opts pass to fn, with no lock held. It
// reads the same things the checks do, against the parameter types of fn, and leaves out whatever
// the checks refuse before they decode, such as an input count that does not match.
func prepassDecode(fn any, opts []TaskOption) decodeResults {
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func || v.IsNil() {
		return nil
	}
	fnType := v.Type()
	results := decodeResults{}
	for _, opt := range opts {
		in, ok := opt.(inputs)
		if !ok {
			continue
		}
		for i, input := range in {
			param := i + 1
			if param >= fnType.NumIn() {
				continue
			}
			paramType := fnType.In(param)
			switch input := input.(type) {
			case literal:
				if input.err == nil && paramType != xcomSequenceType {
					results.decode(decodeKey{param: param, part: partLiteral}, input.value, paramType)
				}
			case sourceInput:
				if reflect.ValueOf(input).IsNil() || input.sourceOf() == nil {
					continue
				}
				results.prepassSource(param, paramType, input.sourceOf())
			}
		}
	}
	return results
}

func (r decodeResults) decode(key decodeKey, raw any, t reflect.Type) {
	_, err := binding.DecodeLiteral(raw, t)
	if err != nil {
		// Keep only the text: Error() can run the author's code, and the checks read it under the
		// Dag's lock.
		err = errors.New(err.Error())
	}
	r[key] = err
}

func (r decodeResults) prepassSource(param int, paramType reflect.Type, src *source) {
	switch src.kind {
	case sourceLiteral:
		if src.literal == nil || src.literal.err != nil {
			return
		}
		switch value := src.value.(type) {
		case []any:
			for i, item := range value {
				key := decodeKey{param: param, part: partItem, index: i}
				r.decode(key, item, paramType)
				// The runtime fails an instance whose object leaves out a key; Python checks a
				// literal's dicts when it parses the Dag.
				if r[key] == nil {
					r[key] = binding.CheckElement(item, paramType)
				}
			}
		case map[string]any:
			for key, item := range value {
				k := decodeKey{param: param, part: partEntry, key: key}
				r.decode(k, []any{key, item}, paramType)
				if r[k] == nil {
					r[k] = binding.CheckElement([]any{key, item}, paramType)
				}
			}
		}
	case sourceZip:
		r.prepassFill(param, paramType, src)
	case sourceMap:
		// The callable that takes the zip's tuples decides the type the fill value decodes into.
		if len(src.operands) == 1 && src.operands[0].kind == sourceZip && len(src.fns) > 0 {
			if t := reflect.TypeOf(src.fns[0]); t != nil && t.Kind() == reflect.Func &&
				t.NumIn() == 1 {
				r.prepassFill(param, t.In(0), src.operands[0])
			}
		}
	}
}

func (r decodeResults) prepassFill(param int, target reflect.Type, zip *source) {
	if !zip.hasFill || zip.fillErr != nil || zip.fill == nil || holdsMap(zip.fill) {
		return
	}
	if target.Kind() != reflect.Slice && target.Kind() != reflect.Array {
		return
	}
	key := decodeKey{param: param, part: partFill}
	r.decode(key, zip.fill, target.Elem())
	if r[key] == nil {
		r[key] = binding.CheckElement(zip.fill, target.Elem())
	}
}

// expandLoopViolation returns the message of the panic for a task that expands over a task of a loop
// body from outside the loop, or "" when the read is allowed. A task of the same loop reads one
// iteration; from outside, only an XComSequence can read every iteration.
func expandLoopViolation(
	method, taskID, dagID string,
	reader *TaskGroupRef,
	upstream *TaskRef,
) string {
	if upstream.group == nil {
		return ""
	}
	producerLoop := upstream.group.enclosingLoop()
	if producerLoop == nil {
		return ""
	}
	var readerLoop *LoopRef
	if reader != nil {
		readerLoop = reader.enclosingLoop()
	}
	if readerLoop == producerLoop {
		return ""
	}
	return fmt.Sprintf(
		"%s: task %q of Dag %q cannot expand over task %q of loop %q from outside the loop; "+
			"only a task of the same loop can expand over its output",
		method, taskID, dagID, upstream.taskID, producerLoop.group.groupID,
	)
}
