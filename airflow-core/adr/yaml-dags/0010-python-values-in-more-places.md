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

# ADR-0010: Python Values in More Places

## Status

Proposed.

## Context

[ADR-0002](0002-python-values-and-callables.md) Decision 7 recognizes `$import` under a `uses:` task's `with:`, on callback keys, and on a task's `inlets` and `outlets`. Some values that must be Python objects still cannot be written in YAML, such as a task's `executor_config` or an argument of a timetable. A Dag's `deadline` and `user_defined_macros`, and a task's `retry_policy`, have the same problem.

ADR-0002 left these keys out because they already accept an `$import` mapping as a literal, so giving it a meaning needs a format version change. [ADR-0007](0007-environment-variables.md) has since recognized `$envsub` and `$const` on the same keys, and keeps the meaning of older documents by wrapping literal mappings in `$const`. The same approach works for `$import`.

ADR-0002 also makes `$import` an error in `run:`, because a `run:` argument crosses the language boundary as JSON. But `$import` is evaluated when the Dag is built, before anything crosses, so only its result has to be JSON. `$f` is already read at that point, and is allowed.

With this ADR, `$import` can be used anywhere in the arguments of a Dag, a task, a timetable, or a task handler:

```yaml
schedule:
  uses: my_pkg.timetables.WorkdayTimetable
  with:
    calendar: {$import: my_pkg.calendars.TAIPEI}
tasks:
  - id: load
    uses: my_pkg.operators.LoadOperator
    executor_config:
      pod_override: {$import: my_pkg.pods.large_pod, args: []}
  - id: report
    run:
      columns: {$import: my_pkg.schemas.REPORT_COLUMNS}
```

## Decision

1. **`$import` can be used anywhere in an argument.**
   - An argument is a value the document gives to the Dag, a task, a timetable, or a task handler: a Dag- or task-level key such as `executor_config`, `deadline`, or `retry_policy`, or a key under `with:` or `run:`. `$import` may be the whole value or nested in it, at any depth.
   - Keys that make up the document's structure are not arguments. `$import` stays an error in `dag_id`, a task's `id`, `needs`, `extends`, and `uses`, and in a group's id.
   - Some arguments have a form of their own, and keep it. Callback keys, `inlets` and `outlets` take `$import` only as a whole value or an item of a list. The Dag's `doc_md` and a group's display arguments do not take it. `$import` as the whole `schedule` is left to the decision on asset schedules ([#80008](https://github.com/apache/airflow/pull/80008)).
   - This amends ADR-0002 Decision 7, and ADR-0007 Decision 8, which recognizes only `$envsub` and `$const` in Dag- and task-level keys and in a timetable's `with:`.

2. **It works there as it does under a `uses:` task's `with:`.**
   - ADR-0002 applies. `$import` is evaluated each time the Dag is built, after `extends` is merged, and a call that creates a task or a task group is an error. The markers allowed in `args` and `kwargs` are the same.
   - The result is passed on as it is, without conversion to the type the argument expects. The importer does not check its type either, except in `run:` (Decision 4). `DAG`, the operator, or the timetable does, as for a Python Dag.

3. **Every `$` key in an argument is reserved, at any depth.**
   - `with:` and `run:` already work this way. Dag- and task-level keys and a timetable's `with:` now do too.
   - A `$` key that is not a marker supported there is an error, whether it is a marker used in the wrong place, such as `$t`, a misspelled one, or a key the format does not know, such as a JSON Schema `$ref`.
   - `$const` is the only way to write a literal one: `{$const: {$ref: "#/$defs/region"}}` is the mapping `{"$ref": "#/$defs/region"}`. The error suggests it.

4. **In `run:`, the result must be JSON-serializable.**
   - `$import` may also be a value in a literal row of a `$expand` key, or the `default` of `{$: expand}`, or reach the argument through a group's `with:` and `$arg`.
   - It always names a Python object, and is evaluated when the Dag is built, whatever language the task handler is written in. The handler receives the resulting JSON value, not a reference it resolves itself.
   - A result that JSON cannot carry, such as a function, a class, or a client, is an error when the Dag is built. For a callable, the error says that `args` or `kwargs` is needed to call it.
   - A call that returns a reference to a task's output is an error. `$x` is the only way to pass one, so that the document shows every dependency.

5. **`$import` is still not something to expand over.**
   - It is an error as the source of a `$expand`, as an item of a literal list being expanded, and as the `default` of a `$zip`, for both `uses:` and `run:` tasks.

6. **On a `run:` task, a task-level key takes `$import`, but a stub task decides which keys it supports.**
   - `executor_config` works, since the executor reads it whatever the task runs.
   - A `run:` task is built as `@task.stub`. An argument a stub task does not support, such as `retry_policy`, is rejected there, for Python and YAML Dags alike. The importer adds no list of its own. This includes `pre_execute` and `post_execute`, which a stub task never runs, and `@task.stub` is to reject.

7. **The change is part of the first unreleased format version.**
   - At the time of writing, that is `2027-02-28`.
   - When an older document is upgraded, each literal mapping with a `$` key in a Dag- or task-level key or a timetable's `with:` is wrapped in `$const`, so the document keeps its meaning. ADR-0007 Decision 10 does this for `$envsub`, and this extends it to every `$` key. Only the outermost such mapping is wrapped, and nothing inside it is changed.
   - A marker that was already an error in a Dag- or task-level key, such as `$t`, is not wrapped, and is still an error.
   - In `run:`, `$import` was an error, so nothing is upgraded. A document of an older version that uses it is still rejected, with an error naming the version to move to.

## More examples

```yaml
# Functions for templates to use.
user_defined_macros:
  fiscal_year: {$import: my_pkg.dates.get_fiscal_year}
```

```yaml
# A "$" key that is data is written inside $const.
params:
  region: {$const: {$ref: "#/$defs/region"}}
```

| Written in `run:` | The handler receives |
|---|---|
| `{$import: my_pkg.settings.BUCKET}`, a string | the string |
| `{$import: my_pkg.settings.get_limits, args: []}`, returning a dict | a mapping |
| `[{$import: my_pkg.settings.BUCKET}, other]` | a list of two strings |
| `{$import: my_pkg.settings.get_limits}` | error: a function is not JSON-serializable |

## Consequences

- **The remaining Dag- and task-level arguments can be written in YAML**, including `executor_config` and timetable arguments. A key needs a decision of its own only if it should get a dedicated syntax.
- **A deadline alert, a retry policy, or template macros need no new marker.** Later decisions can still add a form that does not name Python objects.
- **A deadline's callback must be a function or class at the top level of a module.** It is stored as a dotted path and imported again when the deadline is missed. [ADR-0009](0009-nested-import-paths.md) lets `$import` name a class's method, but one cannot be used as a callback. The Task SDK is to report it when the Dag is built ([#80249](https://github.com/apache/airflow/pull/80249)), for Python and YAML Dags alike, so the importer adds no check of its own.
- **A literal mapping with a `$` key needs `$const` from this version on**, such as a param whose default contains a JSON Schema `$ref`. This affects only a document that is written for, or moved by hand to, the new version. An older document is upgraded when it is read.
- **A marker can be added later without changing what a document means.** Every unknown `$` key is an error, so no valid document of this version can hold one as a literal.
- **A misspelled marker is an error everywhere in an argument**, instead of being passed on as data in some places.
- **A `run:` task can share constants with Python code**, instead of repeating them in the document.
- **The handler cannot tell that a value came from Python.** It sees the JSON form, so a tuple arrives as a list, and a mapping's keys as strings.
- **A `run:` value from `$import` is stored in the serialized Dag.** It is visible to anyone who can view the Dag, and a value that differs between parses creates new Dag versions. A callee must not return a secret.
- **A Python module is needed to build the Dag even if every task runs in another language.** It must be importable wherever the Dag file is parsed, but not in the handler's runtime.
- **`$import` in `run:` is not available for a reference in the handler's language.** [ADR-0003](0003-references-in-other-languages.md), a draft, resolves an `$import` under `with:` in the operator's runtime, and does not cover `run:`. A reference the handler resolves needs an option or a marker that says so.

## Rejected Alternatives

- **Deciding key by key.** Each key raises the same questions about nesting, literals and older documents, and each answer would need a format version change of its own once this version is released.
- **Allowing `$import` only as a whole value.** It keeps nested mappings literal, but `executor_config` and `user_defined_macros` would need a function that builds the whole mapping.
- **Reserving only the format's own markers on these keys**, and keeping any other `$` key as data. A JSON Schema `$ref` would need no `$const`, but the same mapping would mean different things under `with:` and in `params`, a misspelled marker would be passed on as data, and each marker added later would need older documents upgraded again.
- **Keeping `$import` an error in `run:`.** The result can be checked when the Dag is built, and `$import` working on a `run:` task's own keys but not in its arguments would be surprising.
- **Rejecting unsupported task-level keys of a `run:` task in the importer.** It would duplicate the check in `@task.stub`, and the two lists could come to disagree.
