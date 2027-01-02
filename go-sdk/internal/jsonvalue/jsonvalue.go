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

// Package jsonvalue prepares a value decoded from JSON to be sent to Airflow as msgpack.
package jsonvalue

import (
	"bytes"
	"encoding"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// ResolveNumbers replaces each json.Number in value with an int64, a uint64 or a float64, and
// returns value. It changes a map or a slice in value in place. path names value in an error, as
// in ["rows"][2].
func ResolveNumbers(value any, path string) (any, error) {
	return resolveNumbers(value, reflect.Value{}, path)
}

// ResolveNumbersOf is ResolveNumbers for a value decoded from the JSON that encoding/json wrote
// for original. A number that original holds in a Go float becomes a float64, so that 5.0, which
// encoding/json writes as 5, is not turned into an integer.
//
// A float is found by following original along value. Where the two cannot be matched, such as
// under a type with its own MarshalJSON, a number is resolved as ResolveNumbers resolves it.
func ResolveNumbersOf(value, original any, path string) (any, error) {
	return resolveNumbers(value, reflect.ValueOf(original), path)
}

// resolveNumbers resolves the numbers in value. original is the Go value that value was written
// from, or the zero Value when that is not known.
func resolveNumbers(value any, original reflect.Value, path string) (any, error) {
	original = structureOf(original)
	switch v := value.(type) {
	case json.Number:
		if original.IsValid() && original.CanFloat() {
			if f, err := v.Float64(); err == nil {
				return f, nil
			}
		}
		return resolveNumber(v, path)
	case map[string]any:
		member := memberLookupOf(original)
		// The keys are sorted, so that a value with more than one bad number always gets the same
		// error.
		for _, key := range slices.Sorted(maps.Keys(v)) {
			resolved, err := resolveNumbers(v[key], member(key), path+"["+strconv.Quote(key)+"]")
			if err != nil {
				return nil, err
			}
			v[key] = resolved
		}
	case []any:
		isList := original.IsValid() &&
			(original.Kind() == reflect.Slice || original.Kind() == reflect.Array)
		for i, item := range v {
			var element reflect.Value
			if isList && i < original.Len() {
				element = original.Index(i)
			}
			resolved, err := resolveNumbers(item, element, fmt.Sprintf("%s[%d]", path, i))
			if err != nil {
				return nil, err
			}
			v[i] = resolved
		}
	}
	return value, nil
}

var (
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
)

// structureOf follows the pointers and interfaces of v to the value encoding/json writes. It
// returns the zero Value when that value does not say how the JSON is laid out: a nil, or a type
// that writes itself with MarshalJSON or MarshalText.
func structureOf(v reflect.Value) reflect.Value {
	for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) {
		if v.IsNil() {
			return reflect.Value{}
		}
		v = v.Elem()
	}
	if v.IsValid() && writesItself(v) {
		return reflect.Value{}
	}
	return v
}

// writesItself reports whether encoding/json writes v with a method of its type. It calls a pointer
// method only on a value it can take the address of, and writes any other value by its layout. v is
// addressable exactly when it is for encoding/json, because both reach it from the same value in
// the same steps.
func writesItself(v reflect.Value) bool {
	t := v.Type()
	if v.CanAddr() {
		t = reflect.PointerTo(t)
	}
	return t.Implements(jsonMarshalerType) || t.Implements(textMarshalerType) || hasMarshalJSONTo(t)
}

// hasMarshalJSONTo reports whether t has the MarshalJSONTo(*jsontext.Encoder) method that
// encoding/json calls since Go 1.27. It looks at the names, because older versions do not have the
// jsontext package. There, and for a method with another parameter, encoding/json does not call it.
func hasMarshalJSONTo(t reflect.Type) bool {
	method, ok := t.MethodByName("MarshalJSONTo")
	if !ok || method.Type.NumIn() != 2 {
		return false
	}
	encoder := method.Type.In(1)
	return encoder.Kind() == reflect.Pointer && encoder.Elem().PkgPath() == "encoding/json/jsontext"
}

// memberLookupOf returns a function that returns what container, a map or a struct, holds under a JSON
// object key, or the zero Value when that cannot be told.
func memberLookupOf(container reflect.Value) func(key string) reflect.Value {
	switch container.Kind() {
	case reflect.Map:
		elem := container.Type().Elem()
		if !isNested(elem) {
			// Every member has this type, whatever its key is.
			member := reflect.Zero(elem)
			return func(string) reflect.Value { return member }
		}
		if hasPlainKeys(container.Type()) {
			return func(key string) reflect.Value { return memberByPlainKey(container, key) }
		}
		members := membersByWrittenKey(container)
		return func(key string) reflect.Value { return members[key] }
	case reflect.Struct:
		fields := jsonFieldsOf(container.Type())
		return func(key string) reflect.Value {
			index, ok := fields[key]
			if !ok {
				return reflect.Value{}
			}
			// A nil embedded pointer on the way to the field is an error here.
			field, err := container.FieldByIndexErr(index)
			if err != nil {
				return reflect.Value{}
			}
			return field
		}
	}
	return func(string) reflect.Value { return reflect.Value{} }
}

// isNested reports whether a value of type t holds its numbers inside, so that the value has to be
// followed to find their types.
func isNested(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Interface,
		reflect.Pointer,
		reflect.Map,
		reflect.Slice,
		reflect.Array,
		reflect.Struct:
		return true
	}
	return false
}

// hasPlainKeys reports whether the keys of the map type t are strings or integers without methods.
// encoding/json writes them as they are, apart from invalid UTF-8 in a string.
func hasPlainKeys(t reflect.Type) bool {
	key := reflect.Zero(t.Key())
	return t.Key().NumMethod() == 0 &&
		(key.Kind() == reflect.String || key.CanInt() || key.CanUint())
}

// memberByPlainKey returns the member of container, a map with plain keys, under the JSON object key.
func memberByPlainKey(container reflect.Value, key string) reflect.Value {
	mapKey := reflect.New(container.Type().Key()).Elem()
	switch {
	case mapKey.CanInt():
		n, err := strconv.ParseInt(key, 10, 64)
		if err != nil {
			return reflect.Value{}
		}
		mapKey.SetInt(n)
	case mapKey.CanUint():
		n, err := strconv.ParseUint(key, 10, 64)
		if err != nil {
			return reflect.Value{}
		}
		mapKey.SetUint(n)
	default:
		mapKey.SetString(key)
	}
	return container.MapIndex(mapKey)
}

// membersByWrittenKey returns the members of the map container under the JSON object keys that
// encoding/json writes for them. How it writes a key depends on the methods of the key and on the Go
// version, so it is asked: it writes a map with the same keys and the position of each as its value. A
// JSON object key that it writes for more than one map key maps to the zero Value.
func membersByWrittenKey(container reflect.Value) map[string]reflect.Value {
	values := make([]reflect.Value, 0, container.Len())
	positions := reflect.MakeMapWithSize(
		reflect.MapOf(container.Type().Key(), reflect.TypeFor[int]()),
		container.Len(),
	)
	for entries := container.MapRange(); entries.Next(); {
		positions.SetMapIndex(entries.Key(), reflect.ValueOf(len(values)))
		values = append(values, entries.Value())
	}
	written, err := json.Marshal(positions.Interface())
	if err != nil {
		return nil
	}

	members := make(map[string]reflect.Value, len(values))
	dec := json.NewDecoder(bytes.NewReader(written))
	if _, err := dec.Token(); err != nil {
		return nil
	}
	for dec.More() {
		var position int
		name, err := dec.Token()
		if err != nil || dec.Decode(&position) != nil {
			return nil
		}
		member := values[position]
		if _, taken := members[name.(string)]; taken {
			member = reflect.Value{}
		}
		members[name.(string)] = member
	}
	return members
}

// jsonFieldCache maps a struct reflect.Type to the map[string][]int jsonFieldsOf returns for it.
var jsonFieldCache sync.Map

// jsonFieldsOf returns the index of the field that encoding/json writes under each JSON name of
// the struct type t, for reflect.Value.FieldByIndexErr.
//
// It does not follow encoding/json in every case. Examples are the embed tag option of Go 1.27, and
// a tag name with a quote or a backslash in it since that version. A number there can get the wrong
// type.
//
// Of the fields with one name at one embedding depth, a tagged field wins over the others, as it
// does for encoding/json. When that does not leave a single field, encoding/json writes none of
// them, so it does not matter which one is returned.
func jsonFieldsOf(t reflect.Type) map[string][]int {
	if cached, ok := jsonFieldCache.Load(t); ok {
		return cached.(map[string][]int)
	}
	type embedded struct {
		typ   reflect.Type
		index []int
	}
	type candidate struct {
		index  []int
		tagged bool
	}
	found := map[string]candidate{}
	visited := map[reflect.Type]bool{t: true}
	// The fields are read one embedding depth at a time, because a field hides the fields of the
	// same name that are embedded deeper.
	for level := []embedded{{typ: t}}; len(level) > 0; {
		var next []embedded
		atThisDepth := map[string]candidate{}
		for _, e := range level {
			for i := range e.typ.NumField() {
				field := e.typ.Field(i)
				fieldType := field.Type
				if fieldType.Kind() == reflect.Pointer {
					fieldType = fieldType.Elem()
				}
				isStruct := fieldType.Kind() == reflect.Struct
				// An embedded struct of an unexported type still gives its exported fields.
				if !field.IsExported() && (!field.Anonymous || !isStruct) {
					continue
				}
				tag := field.Tag.Get("json")
				if tag == "-" {
					continue
				}
				name, _, _ := strings.Cut(tag, ",")
				name = TagName(name)
				index := append(slices.Clone(e.index), i)
				if field.Anonymous && name == "" && isStruct {
					if !visited[fieldType] {
						visited[fieldType] = true
						next = append(next, embedded{typ: fieldType, index: index})
					}
					continue
				}
				tagged := name != ""
				if !tagged {
					name = field.Name
				}
				if c, ok := atThisDepth[name]; !ok || (tagged && !c.tagged) {
					atThisDepth[name] = candidate{index: index, tagged: tagged}
				}
			}
		}
		for name, c := range atThisDepth {
			if _, hidden := found[name]; !hidden {
				found[name] = c
			}
		}
		level = next
	}
	fields := make(map[string][]int, len(found))
	for name, c := range found {
		fields[name] = c.index
	}
	jsonFieldCache.Store(t, fields)
	return fields
}

// ignoresInvalidTagName reports whether encoding/json writes a field under its Go name when its tag
// name fails isValidTagName. It does before Go 1.27, and later with GOEXPERIMENT=nojsonv2.
var ignoresInvalidTagName = func() bool {
	written, err := json.Marshal(struct {
		A int `json:"°"`
	}{})
	return err == nil && string(written) == `{"A":0}`
}()

// cutsTagNameAtQuote reports whether encoding/json reads a tag name only up to a quote, a backtick
// or a backslash, as the v2 encoder does, the default from Go 1.27: see tagNameV2.
var cutsTagNameAtQuote = func() bool {
	written, err := json.Marshal(struct {
		A int `json:"a'b"`
	}{})
	return err == nil && string(written) == `{"a":0}`
}()

// TagName returns the key encoding/json reads and writes a field under, given the name part of its
// json tag: the name, or "" when there is none or encoding/json does not use it, so that the field
// is under its Go name. The v1 encoder ignores a name that fails isValidTagName, and the v2 encoder
// reads a name up to a quote, a backtick or a backslash, as tagNameV2 does.
func TagName(name string) string {
	switch {
	case ignoresInvalidTagName:
		if !isValidTagName(name) {
			return ""
		}
	case cutsTagNameAtQuote:
		return tagNameV2(name)
	}
	return name
}

// tagNameV2 is the key encoding/json v2 reads from the name part of a json tag, as its
// parseFieldOptions finds it: the whole name when it holds none of the characters it reserves,
// which are a quote, a backtick and a backslash, or else the letters and digits the name starts
// with. A name that holds a reserved character and starts with neither a letter nor an underscore
// is malformed, and the field keeps its Go name.
func tagNameV2(name string) string {
	if !strings.ContainsAny(name, "\\'\"`") {
		return name
	}
	if r, _ := utf8.DecodeRuneInString(name); r != '_' && !unicode.IsLetter(r) {
		return ""
	}
	return name[:len(name)-len(strings.TrimLeftFunc(name, func(r rune) bool {
		return r == '_' || unicode.IsLetter(r) || unicode.IsNumber(r)
	}))]
}

// FoldPrefersShallowest reports how encoding/json gives a key that names no field exactly to one of
// several fields whose names differ from it only in case. The v2 decoder, the default from Go 1.27,
// takes the shallowest, then the first in field order. Before it, and with GOEXPERIMENT=nojsonv2,
// encoding/json takes the first in field order, at any depth.
var FoldPrefersShallowest = func() bool {
	type embedded struct {
		Deep string `json:"KEY,omitempty"`
	}
	var probe struct {
		embedded
		Shallow string `json:"key"`
	}
	return json.Unmarshal([]byte(`{"Key":"x"}`), &probe) == nil && probe.Shallow == "x"
}()

// isValidTagName reports whether encoding/json accepts name as a tag name where it checks tag names:
// letters, digits and most ASCII punctuation, but no quotes, backslash or comma.
func isValidTagName(name string) bool {
	return !strings.ContainsFunc(name, func(c rune) bool {
		return !unicode.IsLetter(c) && !unicode.IsDigit(c) &&
			!strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", c)
	})
}

func resolveNumber(n json.Number, path string) (any, error) {
	if i, err := n.Int64(); err == nil {
		return i, nil
	}
	if u, err := strconv.ParseUint(n.String(), 10, 64); err == nil {
		return u, nil
	}
	f, err := n.Float64()
	// encoding/json writes a float64 such as 1e20 with neither a point nor an exponent, so a number
	// written like an integer can come from a float64. Such a number is read as a float64 only when
	// the float64 formats back to the same digits. Otherwise the number is an integer that does not
	// fit in 64 bits.
	if !strings.ContainsAny(n.String(), ".eE") &&
		(err != nil || strconv.FormatFloat(f, 'f', -1, 64) != n.String()) {
		return nil, fmt.Errorf("the integer at %s is %s, which does not fit in 64 bits", path, n)
	}
	if err != nil {
		return nil, fmt.Errorf(
			"the number at %s is %s, which is past the range of a float64",
			path,
			n,
		)
	}
	return f, nil
}
