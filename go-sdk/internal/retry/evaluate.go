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

package retry

import (
	"fmt"
	"log/slog"
	"reflect"
	"runtime/debug"
	"strings"
)

// Evaluate returns the decision of p for a task that failed with err, as Python's
// ExceptionRetryPolicy and ChainRetryPolicy decide. A policy that panics, or returns a decision
// that problem rejects, counts as default, so Evaluate never panics for what a policy did. The
// reason of the decision is the one to report: a chain's names the policy that decided.
func Evaluate(p Policy, ctx Context, err error, logger *slog.Logger) Decision {
	return evaluateRecovering(p, ctx, err, logger)
}

func evaluateRecovering(p Policy, ctx Context, err error, logger *slog.Logger) (d Decision) {
	defer func() {
		if r := recover(); r != nil {
			// fmt.Sprint, not r: a log handler calls Error() on an error, which panics for a typed
			// nil such as a nil *url.Error and would end the chain.
			logger.ErrorContext(ctx, "Retry policy panicked",
				"policy", Name(p), "panic", fmt.Sprint(r), "stack", string(debug.Stack()),
			)
			d = Decision{Action: ActionDefault, Reason: "raised " + panicType(r)}
		}
	}()
	d = evaluate(p, ctx, err, logger)
	if problem := d.problem(); problem != "" {
		logger.ErrorContext(ctx, "Retry policy returned a decision that is not valid",
			"policy", Name(p), "problem", problem,
		)
		return Decision{Action: ActionDefault, Reason: "invalid decision"}
	}
	return d
}

func evaluate(p Policy, ctx Context, err error, logger *slog.Logger) Decision {
	switch p := p.(type) {
	case Func:
		return p(ctx, err)
	case *rules:
		for _, r := range p.rules {
			if !r.match(err) {
				continue
			}
			d := r.decision
			if d.Reason == "" {
				d.Reason = "Matched rule for " + ErrorTypes(err)[0]
			}
			return d
		}
		return Default()
	case *chain:
		var trail []string
		for _, member := range p.policies {
			name := Name(member)
			d := evaluateRecovering(member, ctx, err, logger)
			if d.Action == ActionDefault {
				trail = append(trail, name+": "+reasonOr(d.Reason, "no decision"))
				continue
			}
			d.Reason = name + ": " + reasonOr(d.Reason, string(d.Action))
			if len(trail) > 0 {
				d.Reason += " (after " + strings.Join(trail, "; ") + ")"
			}
			return d
		}
		return Decision{
			Action: ActionDefault,
			Reason: "no policy decided (" + strings.Join(trail, "; ") + ")",
		}
	}
	// Policy is sealed, and None never reaches the runtime.
	panic(fmt.Sprintf("retry.Evaluate: policy of type %T", p))
}

func reasonOr(reason, fallback string) string {
	if reason == "" {
		return fallback
	}
	return reason
}

// Name is how a chain's reason names p, the same in every SDK.
func Name(p Policy) string {
	switch p.(type) {
	case Func:
		return "RetryPolicyFunc"
	case *rules:
		return "RetryRules"
	case *chain:
		return "RetryChain"
	}
	return fmt.Sprintf("%T", p)
}

// maxErrorTypes bounds ErrorTypes for an error whose Unwrap never ends.
const maxErrorTypes = 100

// ErrorTypes lists the type of each error that errors.As walks for err, in the same depth-first
// order through Unwrap and every branch of a joined error, as the package path and type name, such
// as "*net/url.Error". The first entry is err's own type.
func ErrorTypes(err error) []string {
	var types []string
	var walk func(error)
	walk = func(e error) {
		if e == nil || len(types) >= maxErrorTypes {
			return
		}
		types = append(types, typeName(reflect.TypeOf(e)))
		for _, child := range unwrapAll(e) {
			walk(child)
		}
	}
	walk(err)
	return types
}

// unwrapAll returns the errors that e wraps. A typed nil pointer such as a nil *url.Error is a
// non-nil error whose Unwrap panics, so it wraps nothing here.
func unwrapAll(e error) (children []error) {
	defer func() {
		if recover() != nil {
			children = nil
		}
	}()
	switch u := e.(type) {
	case interface{ Unwrap() error }:
		return []error{u.Unwrap()}
	case interface{ Unwrap() []error }:
		return u.Unwrap()
	}
	return nil
}

// panicType names the type of a value a policy panicked with: its error type when it is an error.
func panicType(r any) string {
	if err, ok := r.(error); ok {
		return ErrorTypes(err)[0]
	}
	return typeName(reflect.TypeOf(r))
}

func typeName(t reflect.Type) string {
	if t == nil {
		return "nil"
	}
	if t.Kind() == reflect.Pointer && t.Elem().Name() != "" {
		return "*" + qualifiedName(t.Elem())
	}
	if t.Name() != "" {
		return qualifiedName(t)
	}
	return t.String()
}

func qualifiedName(t reflect.Type) string {
	if t.PkgPath() == "" {
		return t.Name()
	}
	return t.PkgPath() + "." + t.Name()
}
