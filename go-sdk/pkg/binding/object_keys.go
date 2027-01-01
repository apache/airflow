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

// CheckElement returns an error when encoding/json would decode value into target with something
// lost, where Python would have failed the call or kept the value. It walks the value with the
// type, as encoding/json does, through pointers, slices, arrays, maps and struct fields:
//   - an object that leaves out the key of a field that is not tagged omitempty or omitzero, as
//     Python fails a missing argument; a field that an embedded pointer promotes is optional;
//   - a null where the type cannot hold nil, which encoding/json leaves at its zero value;
//   - a list whose length is not an array's, which encoding/json pads or cuts.
//
// It stops at a type that decodes itself with UnmarshalJSON, and at an interface. A type that
// decodes itself only with UnmarshalText takes a string, as encoding/json gives it one; it never
// gets a null. A null for the whole value is refused where it is decoded.
func CheckElement(value any, target reflect.Type) error {
	if value == nil {
		return nil
	}
	for target.Kind() == reflect.Pointer && !decodesJSON(target) && !decodesText(target) {
		target = target.Elem()
	}
	switch {
	case decodesJSON(target):
		return nil
	case decodesText(target):
		if _, ok := value.(string); !ok {
			return fmt.Errorf("%s decodes from a string, not %s", target, jsonKindOf(value))
		}
		return nil
	}
	switch target.Kind() {
	case reflect.Slice, reflect.Array:
		return checkList(value, target)
	case reflect.Map:
		return checkMap(value, target)
	case reflect.Struct:
		return checkObject(value, target)
	}
	return nil
}

// holdsNull reports whether a null decodes into t without the value being lost: a nilable type, or
// one whose UnmarshalJSON gets the null. encoding/json never calls UnmarshalText for a null.
func holdsNull(t reflect.Type) bool {
	return isNilableType(t) || decodesJSON(t)
}

// decodesJSON reports whether t, or a pointer to it, has an UnmarshalJSON method.
func decodesJSON(t reflect.Type) bool {
	return t.Implements(jsonUnmarshalerType) || reflect.PointerTo(t).Implements(jsonUnmarshalerType)
}

// decodesText reports whether t, or a pointer to it, has an UnmarshalText method.
func decodesText(t reflect.Type) bool {
	return t.Implements(textUnmarshalerType) || reflect.PointerTo(t).Implements(textUnmarshalerType)
}

// jsonKindOf names the JSON kind of a decoded value, for a message.
func jsonKindOf(value any) string {
	switch value.(type) {
	case map[string]any:
		return "an object"
	case []any:
		return "a list"
	case bool:
		return "a bool"
	case string:
		return "a string"
	}
	return "a number"
}

func checkList(value any, target reflect.Type) error {
	list, ok := value.([]any)
	if !ok {
		return nil
	}
	if target.Kind() == reflect.Array && len(list) != target.Len() {
		return fmt.Errorf(
			"the list has %d items, but %s holds exactly %d", len(list), target, target.Len(),
		)
	}
	elem := target.Elem()
	for i, item := range list {
		if item == nil {
			if !holdsNull(elem) {
				return fmt.Errorf(
					"item %d is null, which %s cannot hold; declare the element as a pointer or any",
					i,
					elem,
				)
			}
			continue
		}
		if err := CheckElement(item, elem); err != nil {
			return fmt.Errorf("item %d: %w", i, err)
		}
	}
	return nil
}

func checkMap(value any, target reflect.Type) error {
	object, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	elem := target.Elem()
	for _, key := range keys {
		if object[key] == nil {
			if !holdsNull(elem) {
				return fmt.Errorf(
					"the value of key %q is null, which %s cannot hold; declare the map's values as "+
						"a pointer or any",
					key,
					elem,
				)
			}
			continue
		}
		if err := CheckElement(object[key], elem); err != nil {
			return fmt.Errorf("the value of key %q: %w", key, err)
		}
	}
	return nil
}

func checkObject(value any, target reflect.Type) error {
	object, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	fields := jsonFields(target)
	// Each key fills one field, as encoding/json gives it: the field it names exactly, or else the
	// first, in jsonFields' order, whose name differs only in case. Several keys can fill one field, and
	// the last in the object wins; the object's order is not known here, so each value is checked.
	byField := make([][]any, len(fields))
	keyOf := make([]string, len(fields))
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		i := slices.IndexFunc(fields, func(f jsonField) bool { return f.key == key })
		if i < 0 {
			i = slices.IndexFunc(
				fields,
				func(f jsonField) bool { return strings.EqualFold(f.key, key) },
			)
		}
		if i >= 0 {
			byField[i] = append(byField[i], object[key])
			if keyOf[i] == "" || object[key] == nil {
				keyOf[i] = key
			}
		}
	}
	for i, field := range fields {
		values := byField[i]
		if len(values) == 0 {
			if !field.optional {
				return fmt.Errorf(
					"the object has no key %q for field %s of %s; "+
						"tag the field omitempty or omitzero if it is optional",
					field.key, field.goName, target.Name(),
				)
			}
			continue
		}
		// encoding/json skips a null for a type that cannot hold it, so a null loses a value only
		// when no other key fills the field.
		if !holdsNull(field.typ) &&
			!slices.ContainsFunc(values, func(v any) bool { return v != nil }) {
			return fmt.Errorf(
				"key %q is null, which field %s of %s cannot hold, as a %s; declare the field "+
					"as a pointer", keyOf[i], field.goName, target.Name(), field.typ,
			)
		}
		for _, item := range values {
			if err := CheckElement(item, field.typ); err != nil {
				return fmt.Errorf("field %s of %s: %w", field.goName, target.Name(), err)
			}
		}
	}
	return nil
}

type jsonField struct {
	key, goName string
	typ         reflect.Type
	optional    bool
	tagged      bool
	depth       int
	// index is the path of field indexes from the struct, which with depth orders the fields as
	// encoding/json orders them.
	index []int
}

// jsonFields lists the fields encoding/json fills from an object, with its rules: exported fields
// not tagged "-", the fields of an untagged embedded struct promoted, and of two fields with one key
// the shallower, then the tagged, wins, while a tie hides both.
func jsonFields(t reflect.Type) []jsonField {
	type level struct {
		typ      reflect.Type
		depth    int
		optional bool
		index    []int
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
							index:    append(slices.Clone(l.index), i),
							depth:    l.depth + 1,
							optional: l.optional || sf.Type.Kind() == reflect.Pointer,
						})
					}
					continue
				}
				field := jsonField{
					key: name, goName: sf.Name, typ: sf.Type, tagged: name != "", depth: l.depth,
					index:    append(slices.Clone(l.index), i),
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
	fields := dominantFields(all)
	// encoding/json gives a key that matches no field exactly to the first field whose name differs
	// only in case, the shallowest first, then in field order.
	slices.SortFunc(fields, func(a, b jsonField) int {
		if a.depth != b.depth {
			return a.depth - b.depth
		}
		return slices.Compare(a.index, b.index)
	})
	return fields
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
