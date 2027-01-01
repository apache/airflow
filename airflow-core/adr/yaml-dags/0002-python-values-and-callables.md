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

Accepted

## Context

Some parts of a Dag are Python objects since they are executed by Airflow Core, regardless of the language used to write the Dag object. A Dag in any format therefore needs a way to name a Python object. A native Dag written with a Language SDK has the same need; [Language SDK ADR-0004](../lang-sdk/0004-dag-parsing.md) already writes a timetable by its Python class path.

A YAML document also cannot define custom logic, so it needs Python objects in more places. Callbacks (`on_*_callback` at Dag and task level) are rejected today for that reason, and so is any operator argument whose value must be a Python object, such as a client or a custom class instance.

This ADR adds a value marker, `$import`, for operator arguments and callbacks. It imports a Python object by its import path, and calls it when arguments are given:

```yaml
# Equivalent to on_failure_callback=page_oncall in Python.
on_failure_callback: {$import: my_pkg.alerts.page_oncall}

# Equivalent Python:
# on_success_callback=SlackNotifier(slack_conn_id="slack", channel="#etl", text=...)
on_success_callback:
  $import: airflow.providers.slack.notifications.slack.SlackNotifier
  kwargs:
    slack_conn_id: slack
    channel: "#etl"
    text: {$t: "{{ dag.dag_id }} succeeded"}
```

How a `$t` inside a notifier's arguments renders is specified in [ADR-0004](./0004-templated-objects.md).

The format otherwise avoids anything specific to one language. This ADR covers referencing Python objects only. Referencing objects in other languages is drafted in [ADR-0003](./0003-references-in-other-languages.md); this ADR leaves room for it (Decision 9).

## Decision

1. **`$import` gives a Python object, or the result of calling it.**
   - A class is a callable, so constructing an object is a call. No separate constructor marker is needed.

2. **`args` and `kwargs` decide whether the object is called.**
   - Without either, the object is used as-is: `{$import: f}` is `f`.
   - With either, the object is called, with `args` as positional arguments and `kwargs` as keyword arguments: `{$import: f, args: [1], kwargs: {x: 2}}` is `f(1, x=2)`.
   - Either may be left out when it would be empty: `{$import: f, args: [1]}` is `f(1)`, and `{$import: f, kwargs: {x: 1}}` is `f(x=1)`. Both are needed only when both kinds of arguments are given.
   - `args` is a list or null, and `kwargs` a mapping or null. Null and empty both mean no arguments of that kind, so `{$import: f, args:}`, `{$import: f, kwargs:}`, and a mapping with both empty all mean `f()`.

3. **`args` and `kwargs` are the marker's only options.**
   - A marker's operand is the value of its `$` key, and its options are plain keys beside it. A key that is not one of that marker's options is an error. For `$import`, the error suggests moving the key under `kwargs:`.
   - Arguments are never written beside `$import`, so options can be added later without clashing with a callee's parameter names.

4. **The operand is an import path or a nested `$import`.**
   - A nested `$import` is evaluated first, and the outer marker applies Decision 2 to its result. `{$import: {$import: f, kwargs: {x: 1}}, args: []}` is `f(x=1)()`.
   - Any other operand is an error, so a string operand is always an import path.
   - There is no spelling for attribute access, subscripts, or other expressions on a result. A function in the bundle that returns the wanted value covers them.

5. **A Python import path resolves as task-level `uses:` does.**
   - The same `sys.path` applies: the bundle root, and the archive for a definition read from one. The directory of the YAML file is not added.
   - The path is split at its last dot into a module and a name. The module is imported, and the name is looked up on it, as Airflow's `import_string` does. An error raised while importing the module, such as a missing dependency, is reported as-is.
   - A nested attribute, such as a class's method or a nested class, cannot be named. A function or module-level name in the bundle that refers to it covers this. A separate spelling for nested attributes, such as `module.path:attr.path`, can be added later beside the dotted form.

6. **`$import` is evaluated when the Dag is built, every time the file is parsed.**
   - An import or call failure is reported as a Dag import error. Whether a called object is callable is not checked separately; calling it is the check.
   - Each occurrence is evaluated on its own, after `extends` is merged. A template holding a called `$import` gives every task that extends it its own object.
   - Arguments get the date, datetime, and duration coercion that operator and timetable arguments get, matched against the annotation of the parameter each one binds to.

7. **`$import` is recognized under `with:`, on callback keys, and on a task's `inlets` and `outlets`.**
   - Under a `uses:` task's `with:`, `$import` may be an argument's value or nested in one, on any field, as `$const` may. It does not make the field render. If the field renders because of a `$t` elsewhere in it, the result is marked literal, whether the object was called or not and whatever its type, so the operator never renders into it. A `$t` inside an `$import` never makes the enclosing field render.
   - At Dag and task level, `$import` is recognized only as the whole value of an `on_*_callback` key, or as an item of a list given there. Any other value on a callback key is an error. Null means no callback, as when the key is left out, so a task can clear a callback set by a template it extends. Other Dag- and task-level keys, and a timetable's `with:`, take their values without markers, as they do today, so an `$import` mapping in them is a literal mapping.
   - A task's `inlets` and `outlets` take an `$import`, or a list of them, the same way, and are passed to the operator as in a Python Dag. Any other value is an error, and null means none. This leaves room for a language-neutral asset spelling beside it, such as an asset identified by its URI or name, which is left to a later decision on assets.
   - On a callback key, a called `$import` must return a callable, such as a notifier instance. Otherwise the error suggests dropping `args` and `kwargs`, so that a function written as `{$import: f, args: []}` by mistake is caught when the Dag is built rather than when the callback fires.
   - A called `$import` that returns an operator, or anything else that registers itself with the Dag being built, such as a task group, is an error. The Dag is built inside its context, so constructing one would add it to the Dag as a side effect.
   - In `run:`, `$import` is an error. A `run:` argument crosses the language boundary as JSON.
   - `$import` is not a source to expand over ([ADR-0001](0001-task-mapping-authoring-interface.md) Decision 2), and it is an error in a literal list being expanded, whose items are literal. In a literal row of a `$expand` key, it follows the rules of a value under `with:` on a `uses:` task, and is an error on a `run:` task.

8. **Markers inside `args` and `kwargs` follow the callee.**
   - `$const`, `$f`, and nested `$import` are allowed anywhere.
   - `$x` is an error. It would pass an XCom reference into arbitrary code while the Dag is built.
   - `$expand` is an error. The call happens once, when the Dag is built.
   - `$t` is an error, except in the arguments of a call that returns a templated object, such as a notifier. [ADR-0004](./0004-templated-objects.md) specifies that case.

9. **`$import` references Python objects, and leaves room for other languages.**
   - A task-level callback given with `$import` is a Python callback, as one on the equivalent Python task.
   - A `run:` task may not have callbacks, `inlets` or `outlets` for now. It is built as `@task.stub`. A stub task gets no task callbacks until a task handler can declare them, as proposed in [Language SDK ADR-0020](../lang-sdk/0020-callbacks-deadline-alerts-and-listeners-across-lang-sdks.md), and its outlets are not reported, since the task handler reports its own, as discussed in [Language SDK ADR-0019](../lang-sdk/0019-assets-and-timetables-across-lang-sdks.md). Any of these on a `run:` task, including one from a template it extends, is an error; null is allowed. This may be amended when those are implemented. Even if nothing else is added, a `run:` task whose task handler is written in Python could then take these Python objects with `$import`, without new syntax.
   - `args` and `kwargs` are the only options, and options are a closed set (Decision 3), so an option that selects another language's runtime can be added later without changing any document written now.
   - Callback keys, `inlets` and `outlets` accept nothing but `$import` and lists of it (Decision 7), so another form, such as a callback dispatched through a queue or an asset identified by its URI, can be added beside it later.
   - [ADR-0003](./0003-references-in-other-languages.md) sketches how these are used. It is not part of this decision.

## More examples

```yaml
# A list of callbacks
on_retry_callback:
  - {$import: my_pkg.alerts.log_retry}
  - {$import: my_pkg.alerts.Notify, kwargs: {level: warn}}

# Calls in operator arguments:
# IngestOperator(client=make_client(), target=ObjectStoragePath("s3://bucket/incoming", conn_id="aws"))
tasks:
  - id: ingest
    uses: my_company.operators.IngestOperator
    with:
      client: {$import: my_pkg.clients.make_client, args: []}
      target:
        $import: airflow.sdk.ObjectStoragePath
        args: ["s3://bucket/incoming"]
        kwargs: {conn_id: aws}

# Calling a call result: make_handler(env="prod")()
on_failure_callback:
  $import:
    $import: my_pkg.alerts.make_handler
    kwargs: {env: prod}
  args: []
```

| Written | Python equivalent |
|---|---|
| `{$import: a.b.f}` | `f` |
| `{$import: a.b.f, args: []}` | `f()` |
| `{$import: a.b.f, kwargs: {}}` | `f()` |
| `{$import: a.b.f, args: [1]}` | `f(1)` |
| `{$import: a.b.f, kwargs: {x: 1}}` | `f(x=1)` |
| `{$import: a.b.f, args: [1], kwargs: {x: 2}}` | `f(1, x=2)` |
| `{$import: {$import: a.b.f, kwargs: {x: 1}}, args: []}` | `f(x=1)()` |
| `{$import: a.b.f, kwargs: {x: {$import: a.b.g, args: []}}}` | `f(x=g())` |
| `{$import: a.b.f, x: 1}` | error: `x` belongs under `kwargs:` |

## Consequences

- **Callbacks, a task's `inlets` and `outlets`, and Python-object operator arguments can be written in YAML**, including notifiers, through one resolution rule shared with `uses:`.
- **Operators that take a callable, such as `PythonOperator`, become usable.** A `python_callable` is given with `$import`, and its `op_kwargs` take `$x` and `$t` as any templated field does. This unblocks migrating DagFactory Dags that use these operators, which `run:` cannot replace without rewriting each function as a task handler. `run:` stays the recommended way to run new Python code.
- **DagFactory's custom objects translate directly.** A `__type__` mapping becomes `$import` with its other keys under `kwargs:`, and `__args__` becomes `args`.
- **A DagFactory callback given as a mapping does not always translate to a call.** DagFactory constructs `{callback: path, ...}` when the object has `notify`, as a notifier does, and that becomes `$import` with `kwargs`. For any other callable it builds `functools.partial(callback, ...)` without calling it, which becomes `{$import: functools.partial, args: [{$import: path}], kwargs: {...}}`. A migration that turned these into calls would call each callback when the Dag is built.
- **Only syntax is added, in format version 2027-02-28.** Under `with:`, a `$` key the format did not know was already an error, and callback keys, `inlets` and `outlets` were rejected, so no existing document changes meaning and nothing is migrated. A document pinned to an older version that writes `$import` in one of these places is still rejected, now with an error naming the version to move to. Elsewhere, its `$import` mappings stay literal, as they were.
- **Python objects on other Dag- and task-level keys still cannot be written**, such as `executor_config` or a `Param` in `params`, and neither can timetable arguments. Those keys already accept an `$import` mapping as a literal, so recognizing it there changes what an existing document means, and needs a format version change.
- **An `$import` mapping nested in another Dag- or task-level key is taken literally, not flagged.** Rejecting it, as `$x`, `$t`, `$f` and `$const` are rejected there, would also change an existing document's meaning, so it is left to the same later version change.
- **The callback check catches a function called by mistake, not a factory left uncalled.** `{$import: make_handler}` and `{$import: make_handler, args: []}` both give a callable, so both pass Decision 7's check. The first registers the factory itself as the callback, and fails only when the callback fires, where the error is logged rather than raised. The examples write calls with no arguments as `args: []` so the call is visible.
- **A call that is not deterministic gives a different Dag on each parse.** A callee that reads the clock, the environment, or remote state can change the Dag between parses, and where the value reaches serialization, create new Dag versions. This matches top-level code in a Python Dag file, but readers of a declarative file may not expect it, so the documentation says so.
- **Calls run on every parse**, so an expensive or side-effecting callee costs every parse, wherever the Dag file is parsed: the Dag processor, and workers that load the Dag to run a task or a callback. The callee must be importable in all of them.
- **Any importable function can be called while the Dag is built.** `uses:` could already import and construct any class, so this is not a new capability, but `$import` makes it a one-liner. YAML Dags must not be presented as safe for untrusted authors.
- **An installed package shadows a bundle module of the same name**, because the bundle root is appended to `sys.path`. This is existing behavior for `uses:`.
- **`$map` gets a Python callable reference.** [ADR-0001](0001-task-mapping-authoring-interface.md) Decision 4 defers `$map` until a callable can be referenced. `$import` can be the value of `apply:` for a Python callable; whether that is enough for `run:` tasks, or `$map` keeps waiting for a reference in the handler's language, is left to an amendment of ADR-0001. The current `$map` error, which says YAML cannot reference a callable, is reworded.
- **A Language SDK can follow the same model** for its own spelling: an import path, used as-is or called with arguments. That spelling is left to the Language SDK ADRs.

## Rejected Alternatives

- **Arguments beside the marker**, as `{$import: f, x: 1}`. It is shorter, but the keys beside the marker would become an open set: a misspelled option silently becomes an argument, no option can ever be added, and a call with no arguments cannot be written because `{$import: f}` already means the object.
- **`$uses` with `with:`**, after task-level `uses:` and `with:`. The likeness is only on the surface: a task's `uses:` always constructs, while this marker may not call at all, and positional arguments under another name beside `with:` read oddly.
- **Two markers, one to import and one to call.** Every verb tried (`$call`, `$invoke`) reads on a callback key as what happens when the event fires, so a function given to the call marker looks right but is called while the Dag is built. Nouns (`$make`, `$new`, `$result`, `$instance`) each fit only constructors or only functions. One marker reads better, and Decision 7 catches the mistake on callback keys.
- **Positional arguments as a `$args` key inside `kwargs`**, as DagFactory places `__args__` beside keyword arguments. It saves one option, but gives a `$` key inside an argument mapping a meaning only in this one place.
- **A separate constructor marker (`$type`)**, after DagFactory's `__type__`. Constructing an object is a call to a class, so it would duplicate the called form of `$import`, and it cannot give a function as-is.
- **A `bundle:` prefix, or a Python file and function name.** The prefix duplicates what `sys.path` already provides, and naming a Python file puts a Python layout into the format.
- **Chaining calls without nesting**, as a list of argument sets (`[{env: prod}, null]` for `f(env="prod")()`) or a `then:` option. Nesting already expresses it, and neither covers `f().attr` or `f()[0]`, which a function in the bundle handles.
- **Recognizing `$import` in every Dag- and task-level key and in a timetable's `with:`.** These values do not go through the marker grammar, and a `$` key other than a marker's is kept as a literal, such as a JSON Schema `$ref` in a param default. An `$import` mapping there is accepted today, so giving it a meaning is a breaking change, not an addition.
- **Expression strings**, such as DagFactory's `*_check_lambda` keys, which parse a `lambda` string into a callable. They put code in strings, so it is not checked or linted as code. A function in the bundle, given with `$import`, replaces each one.
- **Walking nested attributes after the longest importable module prefix**, so `pkg.mod.Class.method` resolves. A dotted path does not say where the module ends, so the resolver has to guess by trying imports, and an import that fails inside the module would have to be told apart from a module that does not exist. `uses:` already resolves with `import_string`, and a `module:attr` spelling says where the module ends without guessing.
- **Checking that an object is callable before calling it.** Building the Dag already calls it, and reports the failure the same way.
