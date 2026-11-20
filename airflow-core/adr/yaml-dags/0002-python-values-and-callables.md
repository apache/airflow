<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# ADR-0002: Python Values and Callables

## Status

Proposed.

## Context

The YAML Dag importer builds a Python Dag, but a document has no way to name a Python object. Callbacks (`on_*_callback` at Dag and task level) are rejected for that reason, and so is any argument whose value must be a Python object, such as a notifier, a `Param`, or a custom class instance.

Task-level `uses:` and `schedule: {uses: ..., with: ...}` already import a Python path and call it with `with:` as keyword arguments. This ADR adds a value marker, `$uses`, that reuses the same vocabulary anywhere a value is accepted:

```yaml
# Equivalent to on_failure_callback=page_oncall
on_failure_callback: {$uses: my_pkg.alerts.page_oncall}

# Equivalent to on_success_callback=SlackNotifier(slack_conn_id="slack", channel="#etl", text=...)
on_success_callback:
  $uses: airflow.providers.slack.notifications.slack.SlackNotifier
  with:
    slack_conn_id: slack
    channel: "#etl"
    text: {$t: "{{ dag.dag_id }} succeeded"}
```

The format otherwise avoids anything specific to Python. `$uses` is a deliberate exception: the importer is Python-backed, so a Python reference is the only thing that can run at build time. The exception is limited to this one marker (Decision 9).

## Decision

1. **`$uses` gives a Python value, or the result of calling one.**
   - A class is a callable, so constructing an object is a call. No separate constructor marker is needed.

2. **`with` decides whether the operand is called.**
   - Without `with`, the operand is used as-is: `{$uses: f}` is `f`.
   - With `with`, the operand is called with `with`'s entries as keyword arguments: `{$uses: f, with: {x: 1}}` is `f(x=1)`.
   - `with: null` and `with: {}` both call with no arguments. YAML reads a bare `with:` as null, so `{$uses: f, with:}` is `f()`.
   - This differs from task-level `uses:`, which always constructs the operator, even without `with:`.

3. **`with` is the marker's only option.**
   - A marker's operand is the value of its `$` key, and its options are plain keys beside it. A key that is not one of that marker's options is an error. For `$uses`, the error suggests moving the key under `with:`.
   - Keyword arguments are never written beside `$uses`, so options can be added later without clashing with a callee's parameter names.

4. **The operand is an import path or a nested `$uses`.**
   - A nested `$uses` is evaluated first, and the outer marker applies Decision 2 to its result. `{$uses: {$uses: f, with: {x: 1}}, with:}` is `f(x=1)()`.
   - Any other operand is an error, so a string operand is always an import path.
   - There is no spelling for attribute access, subscripts, or other expressions on a result. A function in the bundle that returns the wanted value covers them.

5. **An import path resolves as task-level `uses:` does.**
   - The same `sys.path` applies: the bundle root, and the archive for a definition read from one. The directory of the YAML file is not added.
   - The resolver imports the longest importable module prefix, then walks the remaining attributes, so `pkg.mod.Class.method` and nested classes resolve. This applies to `uses:` as well.

6. **`$uses` is evaluated when the Dag is built, every time the file is parsed.**
   - An import or call failure is reported as a Dag import error. Whether a called operand is callable is not checked separately; calling it is the check.
   - Each occurrence is evaluated on its own, after `extends` is merged. A template holding a called `$uses` gives every task that extends it its own object.
   - `with` values get the date, datetime, and duration coercion that operator and timetable arguments get, matched against the callee's annotations.

7. **`$uses` may appear wherever a value is accepted, except in `run:`.**
   - This includes operator arguments under `with:`, Dag-level and task-level attributes including callbacks and lists of callbacks, and a timetable's `with:`.
   - A `run:` argument crosses the language boundary as JSON, so `$uses` there is an error.
   - In an operator's templated field, the result is marked literal, as with `$f` and `$const`, so the operator does not render into it.

8. **Markers inside `with` follow the callee.**
   - `$const`, `$f`, and nested `$uses` are allowed anywhere.
   - `$x` is an error. It would pass an XCom reference into arbitrary code while the Dag is built.
   - `$t` is allowed only when the callee is a `Templater` class, such as a notifier, and only on an argument in its `template_fields`. A plain value on such an argument is marked literal. This is the rule operators follow, applied to the callee, so values stay literal by default inside a notifier as well.

9. **`$uses` is specific to Python.**
   - A callback in another language would be a handler dispatched to its runtime, as a `run:` task is, rather than a value obtained when the Dag is built. When that is added, callback keys accept a second, separate form; `$uses` does not gain a language option.

## More examples

```yaml
# A list of callbacks
on_retry_callback:
  - {$uses: my_pkg.alerts.log_retry}
  - {$uses: my_pkg.alerts.Notify, with: {level: warn}}

# A zero-argument call: executor_config=default_pod_config()
executor_config: {$uses: my_pkg.k8s.default_pod_config, with:}

# Calling a call result: make_handler(env="prod")()
on_failure_callback:
  $uses:
    $uses: my_pkg.alerts.make_handler
    with: {env: prod}
  with:
```

| Written | Python equivalent |
|---|---|
| `{$uses: a.b.f}` | `f` |
| `{$uses: a.b.f, with:}` | `f()` |
| `{$uses: a.b.f, with: {x: 1}}` | `f(x=1)` |
| `{$uses: {$uses: a.b.f, with: {x: 1}}, with:}` | `f(x=1)()` |
| `{$uses: a.b.f, x: 1}` | error: `x` belongs under `with:` |

## Consequences

- **Callbacks and Python-object arguments can be written in YAML**, including notifiers, through one resolution rule shared with `uses:`.
- **A call that is not deterministic gives a different Dag on each parse.** A callee that reads the clock, the environment, or remote state can change the Dag between parses, and where the value reaches serialization, create new Dag versions. This matches top-level code in a Python Dag file, but readers of a declarative file may not expect it, so the documentation says so.
- **Calls run on every parse**, so an expensive or side-effecting callee costs every parse, in the Dag processor and on workers.
- **Any importable function can be called while the Dag is built.** `uses:` could already import and construct any class, so this is not a new capability, but `$uses` makes it a one-liner. YAML Dags must not be presented as safe for untrusted authors.
- **An installed package shadows a bundle module of the same name**, because the bundle root is appended to `sys.path`. This is existing behavior for `uses:`.
- **`$map` gets a Python callable reference.** [ADR-0001](0001-task-mapping-authoring-interface.md) Decision 4 defers `$map` until a callable can be referenced. `$uses` can be the value of `apply:` for a Python callable; whether that is enough for `run:` tasks, or `$map` keeps waiting for a reference in the handler's language, is left to an amendment of ADR-0001.
- **A positional-only callable cannot be called.** A list as the value of `with` is left free for positional arguments.

## Rejected Alternatives

- **Keyword arguments beside `$uses`**, as `{$uses: f, x: 1}`. It is shorter, but the keys beside the marker would become an open set: a misspelled option silently becomes an argument, no option can ever be added, and a call with no arguments cannot be written because `{$uses: f}` already means the value.
- **Two markers, `$import` for the value and `$uses` that always calls.** This keeps "uses" meaning a call everywhere, as on tasks and timetables. It costs one more marker for an asymmetry that one sentence in the documentation covers, and can still be added later.
- **A separate constructor marker (`$type`)** for objects. Constructing an object is a call to a class, so it would duplicate the called form of `$uses`.
- **A `bundle:` prefix, or a Python file and function name.** The prefix duplicates what `sys.path` already provides, and naming a Python file puts a Python layout into the format.
- **A list of argument sets as `with`**, as `with: [{env: prod}, null]` for `f(env="prod")()`. It takes the list form that positional arguments need.
- **A chaining option such as `then:`.** It adds a concept for a rare case and still cannot express `f().attr` or `f()[0]`, which a function in the bundle handles.
- **Checking at parse time that a called operand is callable.** Building the Dag already calls it, and reports the failure the same way.
