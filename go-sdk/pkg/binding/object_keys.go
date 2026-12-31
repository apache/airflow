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

package binding

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// CheckObjectKeys returns an error when value is a JSON object that leaves out a key that
// encoding/json would fill a field of target from, as Python fails a missing argument. A field
// tagged omitempty or omitzero is optional, and so is a field that an embedded pointer promotes,
// since a nil pointer pushes none of its keys. It checks nothing when target is not a struct or a
// pointer to one, when target decodes itself with an UnmarshalJSON method, or when value is not an
// object.
func CheckObjectKeys(value any, target reflect.Type) error {
	object, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	if target.Kind() == reflect.Pointer {
		target = target.Elem()
	}
	if target.Kind() != reflect.Struct || target.Implements(jsonUnmarshalerType) ||
		reflect.PointerTo(target).Implements(jsonUnmarshalerType) {
		return nil
	}
	fields := jsonFields(target)
	claimed := make([]bool, len(fields))
	// Each key fills one field, as encoding/json gives it: the field it names exactly, or else the
	// first whose name differs only in case.
	for key := range object {
		i := slices.IndexFunc(fields, func(f jsonField) bool { return f.key == key })
		if i < 0 {
			i = slices.IndexFunc(
				fields,
				func(f jsonField) bool { return strings.EqualFold(f.key, key) },
			)
		}
		if i >= 0 {
			claimed[i] = true
		}
	}
	for i, field := range fields {
		if !field.optional && !claimed[i] {
			return fmt.Errorf(
				"the object has no key %q for field %s of %s; "+
					"tag the field omitempty or omitzero if it is optional",
				field.key, field.goName, target.Name(),
			)
		}
	}
	return nil
}

// CheckNullElements returns an error when value is a JSON array holding null and target is a slice
// or an array whose element cannot hold nil, which encoding/json would fill with the zero value, as
// a zip padded with None gives. A null for the whole value is refused where it is decoded.
func CheckNullElements(value any, target reflect.Type) error {
	list, ok := value.([]any)
	if !ok || (target.Kind() != reflect.Slice && target.Kind() != reflect.Array) {
		return nil
	}
	elem := target.Elem()
	if isNilableType(elem) || implementsUnmarshaler(elem) {
		return nil
	}
	for i, item := range list {
		if item == nil {
			return fmt.Errorf(
				"item %d is null, which %s cannot hold; declare the element as a pointer or any",
				i, elem,
			)
		}
	}
	return nil
}

type jsonField struct {
	key, goName string
	optional    bool
	tagged      bool
	depth       int
}

// jsonFields lists the fields encoding/json fills from an object, with its rules: exported fields
// not tagged "-", the fields of an untagged embedded struct promoted, and of two fields with one key
// the shallower, then the tagged, wins, while a tie hides both.
func jsonFields(t reflect.Type) []jsonField {
	type level struct {
		typ      reflect.Type
		depth    int
		optional bool
	}
	var all []jsonField
	// A type is read once, at the shallowest depth it is embedded at. Embedded through two paths at
	// that depth, each of its fields is listed twice, so that the tie hides it, as encoding/json does.
	visited := map[reflect.Type]bool{}
	current := []level{{typ: t}}
	count := map[reflect.Type]int{t: 1}
	for len(current) > 0 {
		var next []level
		nextCount := map[reflect.Type]int{}
		for _, l := range current {
			if visited[l.typ] {
				continue
			}
			visited[l.typ] = true
			for i := range l.typ.NumField() {
				sf := l.typ.Field(i)
				if sf.Anonymous {
					ft := sf.Type
					if ft.Kind() == reflect.Pointer {
						ft = ft.Elem()
					}
					if !sf.IsExported() && ft.Kind() != reflect.Struct {
						continue
					}
				} else if !sf.IsExported() {
					continue
				}
				tag := sf.Tag.Get("json")
				if tag == "-" {
					continue
				}
				name, options, _ := strings.Cut(tag, ",")
				ft := sf.Type
				if ft.Name() == "" && ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if name == "" && sf.Anonymous && ft.Kind() == reflect.Struct {
					nextCount[ft]++
					if nextCount[ft] == 1 {
						next = append(next, level{
							typ:      ft,
							depth:    l.depth + 1,
							optional: l.optional || sf.Type.Kind() == reflect.Pointer,
						})
					}
					continue
				}
				field := jsonField{
					key: name, goName: sf.Name, tagged: name != "", depth: l.depth,
					optional: l.optional || isOptionalField(options),
				}
				if name == "" {
					field.key = sf.Name
				}
				all = append(all, field)
				if count[l.typ] > 1 {
					all = append(all, field)
				}
			}
		}
		current, count = next, nextCount
	}
	return dominantFields(all)
}

// dominantFields keeps, for each key, the field encoding/json fills: the shallowest, then the
// tagged one. Two fields left tied hide each other, as encoding/json drops both.
func dominantFields(all []jsonField) []jsonField {
	byKey := map[string][]jsonField{}
	var keys []string
	for _, f := range all {
		if _, seen := byKey[f.key]; !seen {
			keys = append(keys, f.key)
		}
		byKey[f.key] = append(byKey[f.key], f)
	}
	var fields []jsonField
	for _, key := range keys {
		group := byKey[key]
		slices.SortStableFunc(group, func(a, b jsonField) int {
			if a.depth != b.depth {
				return a.depth - b.depth
			}
			switch {
			case a.tagged && !b.tagged:
				return -1
			case b.tagged && !a.tagged:
				return 1
			}
			return 0
		})
		if len(group) > 1 && group[0].depth == group[1].depth &&
			group[0].tagged == group[1].tagged {
			continue
		}
		fields = append(fields, group[0])
	}
	return fields
}

// isOptionalField reports whether the options of a json tag mark the field optional.
func isOptionalField(options string) bool {
	opts := strings.Split(options, ",")
	return slices.Contains(opts, "omitempty") || slices.Contains(opts, "omitzero")
}
