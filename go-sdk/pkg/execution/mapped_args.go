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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/sdk"
)

// mappedTaskOf returns the task as a mapped task when details describe one of its instances: the
// map index is not negative and Airflow stored bindings for it (ADR-0016, Runtime steps 2).
func mappedTaskOf(task bundle.Task, details *genmodels.StartupDetails) (*bundle.MappedTask, bool) {
	mapped, ok := task.(*bundle.MappedTask)
	if !ok || details.TI.MapIndex == nil || *details.TI.MapIndex < 0 {
		return nil, false
	}
	stored := details.TIContext.ArgBindings
	return mapped, stored != nil && len(*stored) > 0
}

// resolveMappedArgs asks the supervisor to resolve the arguments of one instance of a mapped task,
// binds what comes back, and runs the Map callables of the Dag. It returns either the arguments to
// bind or the terminal body that ends the instance.
func resolveMappedArgs(
	ctx context.Context,
	b bundle.Bundle,
	mapped *bundle.MappedTask,
	details *genmodels.StartupDetails,
	comm *CoordinatorComm,
	logger *slog.Logger,
) (args []binding.Arg, terminal any) {
	shouldRetry := details.TIContext.ShouldRetry
	fail := func(retry bool, err error) (any, any) {
		logger.ErrorContext(ctx, "Unable to resolve the task's arguments", "error", err)
		return nil, failTask(retry && shouldRetry, err)
	}
	// A panic of a Map callable fails the instance with retry, as a panic of the handler does.
	defer func() {
		if r := recover(); r != nil {
			args, terminal = nil, failPanickedTask(r, shouldRetry, logger)
		}
	}()

	stored, err := storedBindingNames(*details.TIContext.ArgBindings)
	if err != nil {
		_, t := fail(retryable(err), err)
		return nil, t
	}
	documenter, ok := b.(bundle.DagDocumenter)
	if !ok {
		_, t := fail(false, errors.New("this bundle cannot serialize its Dag for the supervisor"))
		return nil, t
	}
	doc, err := documenter.SerializeDag(
		details.TI.DagID, details.DagRelPath, details.DagRelPath,
	)
	if err != nil {
		_, t := fail(false, fmt.Errorf("serializing the Dag: %w", err))
		return nil, t
	}
	dag := make(genmodels.Dag, len(doc))
	for key, value := range doc {
		dag[key] = value
	}
	// No limit of its own: the supervisor's wait is bounded by the Dag file import limit, which
	// is configurable, and by the context of the task.
	resp, err := comm.Communicate(ctx, genmodels.ResolveArgBindings{Dag: dag})
	if err != nil {
		_, t := fail(true, fmt.Errorf("resolving the task's arguments: %w", err))
		return nil, t
	}
	var head struct {
		Type string `msgpack:"type"`
	}
	if err := decodeBody(resp, &head); err != nil {
		_, t := fail(true, fmt.Errorf("decoding the supervisor's reply: %w", err))
		return nil, t
	}
	if head.Type == genmodels.TypeArgBindingsFailed {
		return nil, argBindingsFailure(ctx, resp, shouldRetry, logger)
	}
	var result genmodels.ArgBindingsResult
	if err := decodeBody(resp, &result); err != nil ||
		head.Type != genmodels.TypeArgBindingsResult {
		_, t := fail(
			true,
			fmt.Errorf("unexpected reply %q to ResolveArgBindings: %v", head.Type, err),
		)
		return nil, t
	}
	args, err = bindResolved(result.Bindings, stored)
	if err != nil {
		_, t := fail(retryable(err), err)
		return nil, t
	}
	args, err = applyMapFns(mapped, args)
	if err != nil {
		if errors.Is(err, sdk.SkipTask) {
			return nil, skipTask(ctx, logger, err)
		}
		var unbindable *unbindableError
		_, t := fail(!errors.As(err, &unbindable), err)
		return nil, t
	}
	return args, nil
}

// retryable reports whether a failure to read the entries follows should_retry. An entry that
// asks for something this runtime cannot do is met again on every try, and does not.
func retryable(err error) bool {
	var unbindable *unbindableError
	return !errors.As(err, &unbindable)
}

// storedBindingNames returns the names of the entries Airflow stored for the task, which are all
// param entries that the sidecar fills: any other kind is something this runtime cannot do.
func storedBindingNames(stored genmodels.ArgBindings) ([]string, error) {
	names := make([]string, len(stored))
	for i, raw := range stored {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("arg_bindings[%d]: unexpected wire shape %T", i, raw)
		}
		names[i], _ = m["name"].(string)
		if kind, _ := m["kind"].(string); kind != "param" {
			if kind == "kwargs" {
				return nil, errCannotBind(names[i], "binding kind", kind)
			}
			return nil, unbindablef("arg_bindings[%d]: unknown kind %q", i, kind)
		}
	}
	return names, nil
}

// argBindingsFailure ends the instance as the supervisor says: a skip, or a failure with or
// without retry.
func argBindingsFailure(
	ctx context.Context,
	resp msgpack.RawMessage,
	shouldRetry bool,
	logger *slog.Logger,
) any {
	var failed genmodels.ArgBindingsFailed
	if err := decodeBody(resp, &failed); err != nil {
		return failTask(shouldRetry, fmt.Errorf("decoding ArgBindingsFailed: %w", err))
	}
	err := fmt.Errorf("Failed to resolve the task's arguments: %s", failed.Error)
	switch failed.Outcome {
	case genmodels.ArgBindingsFailedOutcomeSkip:
		return skipTask(ctx, logger, err)
	case genmodels.ArgBindingsFailedOutcomeFailWithoutRetry:
		logger.ErrorContext(ctx, "Task arguments could not be resolved", "error", err)
		return failTask(false, err)
	default:
		logger.ErrorContext(ctx, "Task arguments could not be resolved", "error", err)
		return failTask(shouldRetry, err)
	}
}

// bindResolved turns the bindings of an ArgBindingsResult into arguments. They must be the stored
// entries, in order, because Go binds by position. The entries are read as raw maps, so that a
// field the supervisor wrote only when it is set stays visible.
func bindResolved(bindings []any, stored []string) ([]binding.Arg, error) {
	if len(bindings) != len(stored) {
		return nil, unbindablef(
			"the supervisor resolved %d argument(s) for the %d that Airflow stored",
			len(bindings), len(stored),
		)
	}
	args := make([]binding.Arg, len(bindings))
	for i, raw := range bindings {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("resolved arg_bindings[%d]: unexpected wire shape %T", i, raw)
		}
		name, _ := m["name"].(string)
		if name != stored[i] {
			return nil, unbindablef(
				"the supervisor resolved argument %q at position %d, where Airflow stored %q",
				name, i, stored[i],
			)
		}
		valueSchema, err := argValueSchema(m["value_schema"])
		if err != nil {
			return nil, fmt.Errorf("resolved arg_bindings[%d] (%q): %w", i, name, err)
		}
		switch kind, _ := m["kind"].(string); kind {
		case "literal", "sequence":
			if err := checkResolvedFields(name, m); err != nil {
				return nil, err
			}
			if kind == "sequence" {
				taskID, _ := m["task_id"].(string)
				if taskID == "" {
					return nil, fmt.Errorf(
						"resolved arg_bindings[%d] (%q): missing or empty task_id for sequence kind",
						i,
						name,
					)
				}
				args[i] = binding.SequenceArg{
					Kind:        kind,
					Name:        name,
					TaskID:      taskID,
					ValueSchema: valueSchema,
				}
				continue
			}
			applyMap, _ := m["apply_map"].(bool)
			args[i] = binding.ResolvedArg{
				Name: name, Value: m["value"], ValueSchema: valueSchema, ApplyMap: applyMap,
			}
		case "param", "kwargs":
			return nil, unbindablef(
				"Task argument %q arrived unresolved, but Airflow resolves a mapped instance's "+
					"arguments before it starts a stub task, so this Airflow and this SDK "+
					"disagree about who resolves them",
				name,
			)
		default:
			return nil, unbindablef("resolved arg_bindings[%d]: unknown kind %q", i, kind)
		}
	}
	return args, nil
}

// checkResolvedFields refuses a resolved entry with a field this runtime does not implement.
// apply_map is implemented, so it is not refused here.
func checkResolvedFields(name string, m map[string]any) error {
	rest := make(map[string]any, len(m))
	for key, value := range m {
		if key != "apply_map" {
			rest[key] = value
		}
	}
	return checkBindingFields(name, rest)
}

// applyMapFns runs the Map callables of each argument that asks for them, and replaces the
// argument with the final value. A callable runs once per instance.
func applyMapFns(mapped *bundle.MappedTask, args []binding.Arg) ([]binding.Arg, error) {
	for i, arg := range args {
		resolved, ok := arg.(binding.ResolvedArg)
		if !ok {
			continue
		}
		fns := mapped.MapFns[resolved.Name]
		if resolved.ApplyMap && len(fns) == 0 {
			return nil, unbindablef(
				"Task argument %q asks the runtime to apply Map callables, but this Dag holds none for it",
				resolved.Name,
			)
		}
		if len(fns) == 0 {
			if t, expanded := mapped.Expanded[resolved.Name]; expanded {
				if err := checkObjectKeys(resolved.Name, resolved.Value, t); err != nil {
					return nil, err
				}
			}
			continue
		}
		value, err := runMapFns(resolved, fns)
		if err != nil {
			return nil, err
		}
		args[i] = binding.ValueArg{Name: resolved.Name, Value: value}
	}
	return args, nil
}

func runMapFns(resolved binding.ResolvedArg, fns []bundle.MapFn) (reflect.Value, error) {
	value, err := binding.DecodeLiteral(resolved.Value, fns[0].In)
	if err != nil {
		return reflect.Value{}, fmt.Errorf(
			"Task argument %q: decoding the element into %s for the first Map callable: %w",
			resolved.Name, fns[0].In, err,
		)
	}
	for n, fn := range fns {
		out := fn.Fn.Call([]reflect.Value{value})
		if errValue := out[1].Interface(); errValue != nil {
			err := errValue.(error)
			// The wrap keeps errors.Is(err, sdk.SkipTask) true for the skip.
			return reflect.Value{}, fmt.Errorf(
				"Map callable %d of argument %q failed: %w", n+1, resolved.Name, err,
			)
		}
		value = out[0]
	}
	return value, nil
}

// checkObjectKeys fails an instance whose element is a JSON object that leaves out a key of the
// struct the parameter takes, as Python fails a missing argument. A field tagged omitempty or
// omitzero is optional. It applies only when the parameter is a struct or a pointer to one, and
// the element an object.
func checkObjectKeys(name string, value any, target reflect.Type) error {
	object, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	if target.Kind() == reflect.Pointer {
		target = target.Elem()
	}
	if target.Kind() != reflect.Struct {
		return nil
	}
	for _, field := range jsonFields(target) {
		if !hasKey(object, field.key) && !field.optional {
			return fmt.Errorf(
				"Task argument %q: the object has no key %q for field %s of %s; "+
					"tag the field omitempty or omitzero if it is optional",
				name, field.key, field.goName, target.Name(),
			)
		}
	}
	return nil
}

// hasKey reports whether the object has the key, or one that differs only in case, as
// encoding/json binds a key to a field.
func hasKey(object map[string]any, key string) bool {
	if _, ok := object[key]; ok {
		return true
	}
	for k := range object {
		if strings.EqualFold(k, key) {
			return true
		}
	}
	return false
}

type jsonField struct {
	key, goName string
	optional    bool
}

// jsonFields lists the fields encoding/json reads from a struct: exported, not tagged "-", with
// an untagged embedded struct flattened.
func jsonFields(t reflect.Type) []jsonField {
	var fields []jsonField
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, options, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			embedded := f.Type
			if embedded.Kind() == reflect.Pointer {
				embedded = embedded.Elem()
			}
			if embedded.Kind() == reflect.Struct {
				fields = append(fields, jsonFields(embedded)...)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		fields = append(fields, jsonField{
			key: name, goName: f.Name,
			optional: isOptionalField(options),
		})
	}
	return fields
}

// isOptionalField reports whether the options of a json tag mark the field optional.
func isOptionalField(options string) bool {
	opts := strings.Split(options, ",")
	return slices.Contains(opts, "omitempty") || slices.Contains(opts, "omitzero")
}
