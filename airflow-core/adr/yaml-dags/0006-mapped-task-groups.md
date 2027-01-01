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

# ADR-0006: Mapped Task Groups

## Status

Accepted

## Context

[ADR-0005](0005-task-groups.md) adds task groups to YAML. A group takes arguments in `with:`, and the tasks inside it read them with `{$arg: name}`, as the body of a `@task_group` function reads the function's arguments.

In Python, calling a `@task_group` function with `expand()` or `expand_kwargs()` maps the whole group: every task in it runs once per element, and each instance reads its own element through the group's arguments ([Language SDK ADR-0016](../lang-sdk/0016-mapped-tasks-across-lang-sdks.md)). [ADR-0001](0001-task-mapping-authoring-interface.md) spells task mapping in YAML, with `$expand` marking an expanded argument in place, and leaves mapped task groups out until YAML has groups.

This ADR maps a group with the markers ADR-0001 defines for a task, written in the group's `with:`:

```yaml
tasks:
  # Equivalent to: load_region.partial(bucket="raw").expand(region=["eu", "us"])
  - group: load_region
    with:
      bucket: raw
      region: {$expand: [eu, us]}
    tasks:
      - id: extract
        run:
          bucket: {$arg: bucket}
          region: {$arg: region}
      - id: load
        run:
          rows: {$x: .extract}    # this instance's extract
```

Python does not yet allow mapping inside a mapped task group, neither a mapped task nor a mapped group. This ADR rejects both, and reserves what they will mean.

## Decision

1. **A group is mapped by ADR-0001's markers in its `with:`, as a task is in its `with:` or `run:`.**
   - `{$expand: <source>}` on an argument is Python's `.expand()` on the group function, and every unmarked argument is a `.partial()`. Several `$expand` arguments give a cross product.
   - The source is a literal list, a `$x`, `$zip` or `$concat`, as in ADR-0001 Decisions 2 and 3. `$map` stays deferred, as in its Decision 4.

2. **A `$expand` key in the group's `with:` is Python's `.expand_kwargs()`. Each element fills the group's arguments by name, and the tasks read them with `$arg`.**
   - The arguments each element sets are marked `{$: expand}`, with the meaning ADR-0001 Decisions 5 and 6 give it in a `run:` task. ADR-0001 Decision 6 allows `{$: expand}` only in a `run:` task with a `$expand` key; this ADR also allows it in a group's `with:` with a `$expand` key. They are the group's signature, as the parameters of a `@task_group` function are. A group may use this form or argument-level `$expand`s, never both.
   - An element never targets a task. It fills the group's arguments, and each task decides through `{$arg: name}` which of them it reads, and under which of its own argument names.
   - As in Python, a group's argument reads its key from the element when a task reads it. An element without that key fails the task instances that read it, not the whole group instance. A key that is no argument of the group is ignored.
   - `default` on a group's `{$: expand}` is an error. Python fills every argument of a group mapped by `expand_kwargs()` from the element, so a group has no default to fall back to. Allowing it later is an addition.
   - In a literal list of elements, `$t` and `$x` inside an element are errors. A task reads an element's value as it is, so neither would be rendered or resolved. An element that comes from an upstream is a `$x` for the whole element, or for the whole list.

3. **A mapping marker belongs to the item it is written on.**
   - A group's `$expand` key and `{$: expand}` arguments are in the group's `with:`, and describe the group's elements. A task's are in its own `with:` or `run:`, and describe the task's elements.
   - A group's element reaches its tasks only through `{$arg: name}`, and the output of a task in the same group through `$x`. A task's `{$: expand}` never reads the group's element, so a task that has `{$: expand}` but no `$expand` key of its own is an error, as ADR-0001 Decision 6 says, whose message points to `$arg`.

4. **Every task in a mapped group runs once per element. It is built as Python builds it.**
   - `{$arg: name}` of an argument that is mapped reads this instance's value. An argument that is not mapped is passed as in an unmapped group (ADR-0005 Decision 7).
   - `at` on an argument that is mapped is an error. Its value is known only when a task runs, as for a `$x`, which ADR-0005 Decision 7 does not let `at` go into either.
   - An element of a mapped argument reaches the task as written, without the field conversion a task's own `$expand` applies (ADR-0001). The argument is not tied to one field: tasks may read it into fields of different types, or into a `run:` argument with no field type, and the element is chosen per instance only at run time. A Python `@task_group` passes its elements through the same way. An argument that is not mapped is substituted when the document is parsed, so the field reading it converts it as usual.
   - The group runs after every task it expands over, as Python adds those edges when it creates a mapped group. A group cannot expand over one of its own tasks.
   - The importer builds the group as `@task_group` does: a `MappedTaskGroup` with its expand input, and a `MappedArgument` wherever a task reads a mapped argument. Such an argument serializes as Language SDK ADR-0016's `param` binding with `group_arg`, so nothing new reaches the server.

5. **A `$x` inside a mapped group reads one instance, and a `$x` from outside reads them all.**
   - A `$x` from one task in the mapped group to another reads this instance's result, which the server narrows as ADR-0016 specifies.
   - A `$x` to a task in the group from outside it reads every instance's result, ADR-0001 Decision 7's reduce. A `$expand` over it expands over each non-null result, as over a mapped task (ADR-0001 Decision 2).

6. **Mapping inside a mapped group is an error for now, with its meaning reserved.**
   - Python does not allow a mapped task, or a mapped group, inside a mapped group. A `$expand`, as a key or a value, on any task or group nested at any depth in a mapped group is an error that says this is not supported yet.
   - When Python allows it, `{$arg: name}` becomes a source of `$expand`: on a task, the task expands over this group instance's value of `name`, through `.expand()` or `.expand_kwargs()`. A nested mapped group follows Language SDK ADR-0016 Decision 4's rules, which also reject an argument that a `run:` task takes from a more deeply nested mapped group.
   - Every document that would use these is an error today, so allowing them changes no document's meaning. The scoping of Decision 3 already gives a task's own `$expand` and `{$: expand}` one meaning inside a mapped group.

7. **A template may declare a group's signature, but cannot map it.**
   - A template may carry `{$: expand}` in its `with:`, so groups can share a signature. `$expand`, as a key or a value, is allowed only on the group that extends it, as ADR-0001 Decision 10 says for a task.
   - Whether a group is mapped is therefore always visible on the group itself.

8. **A task loop inside a mapped group is refused** by the Dag processor (Language SDK ADR-0017 Decision 3), whatever its YAML spelling turns out to be.

9. **An error in the document is reported when it is validated, before anything is built. An element's keys are checked only at run time, as in Python.**

   | Error | Where |
   |---|---|
   | both forms of `$expand` on one group | model validation |
   | `default` on a group's `{$: expand}` | model validation |
   | `{$: expand}` on a task without its own `$expand` key | model validation; the message suggests `$arg` |
   | `at` on `{$arg: name}` of a mapped argument | model validation; the message says its value is known only at run time |
   | `$t` or `$x` inside an element of a literal list of elements | model validation |
   | a group that expands over one of its own tasks | model validation |
   | a `$expand` on a task or group inside a mapped group | model validation |
   | a `$expand` in a template, as a key or a value | model validation, after merging; the message names the template |
   | a `run:` task reading an argument that an element of a literal list of elements lacks | model validation, as the Dag processor rejects it when serializing the stub |
   | a task with `trigger_rule: always` directly in a mapped group that is connected to another task | build, as Python raises it |
   | otherwise, an element without a key a task reads | run time, in the task instances that read it, as in Python |

## More examples

A mapped group, and a reduce over it from outside:

```yaml
tasks:
  - id: list_regions              # returns e.g. ["eu", "us", "apac"]
    run: {}

  # load_region.partial(bucket="raw").expand(region=list_regions)
  - group: load_region
    with:
      bucket: raw
      region: {$expand: {$x: list_regions}}
    tasks:
      - id: extract
        run:
          bucket: {$arg: bucket}
          region: {$arg: region}
      - id: load
        run:
          rows: {$x: .extract}    # this instance's extract

  - id: summarize
    run:
      loaded: {$x: load_region.load}   # every instance's result
```

A group mapped with `expand_kwargs()`. Each element fills `source` and `target`, and each task reads the ones it needs:

```yaml
tasks:
  # copy_tables.partial(mode="append").expand_kwargs(pairs)
  - group: copy_tables
    with:
      source: {$: expand}
      target: {$: expand}
      mode: append
      $expand: {$x: pairs}        # e.g. [{source: a, target: b}, ...]
    tasks:
      - id: check
        run:
          table: {$arg: source}   # reads only source, as its argument table
      - id: copy
        run:
          src: {$arg: source}
          dst: {$arg: target}
          mode: {$arg: mode}
```

A signature shared through a template. Each group gives its own source:

```yaml
templates:
  copy_table:
    with:
      source: {$: expand}
      target: {$: expand}
      mode: append
    tasks:
      - id: copy
        run:
          source: {$arg: source}
          target: {$arg: target}
          mode: {$arg: mode}

tasks:
  - group: copy_daily
    extends: [copy_table]
    with:
      $expand: {$x: daily_pairs}

  - group: copy_hourly
    extends: [copy_table]
    with:
      mode: overwrite             # replaces the partial
      $expand: {$x: hourly_pairs}
```

Mapping inside a mapped group, which is an error until Python allows it:

```yaml
tasks:
  - group: per_region
    with:
      region: {$: expand}
      tables: {$: expand}
      $expand: {$x: regions}
    tasks:
      - id: copy
        run:
          src: {$: expand}         # this task's own element, not the group's
          dst: {$: expand}
          region: {$arg: region}   # the group's element, by name
          $expand: {$arg: tables}  # error for now; reserved: one instance per entry of this group instance's tables
```

| Written | Python equivalent |
|---|---|
| `with: {n: {$expand: [1, 2]}, m: 0}` on group `g` | `g.partial(m=0).expand(n=[1, 2])` |
| `with: {n: {$expand: [1, 2]}, k: {$expand: [a, b]}}` on group `g` | `g.expand(n=[1, 2], k=["a", "b"])`, four instances |
| `with: {n: {$: expand}, m: 0, $expand: {$x: rows}}` on group `g` | `g.partial(m=0).expand_kwargs(rows)` |
| `{$arg: n}` inside mapped group `g` | the `MappedArgument` for `n` |
| `{$x: .a}` inside mapped group `g` | the output of `g.a` in this instance |
| `{$x: g.a}` outside mapped group `g` | every instance's output of `g.a` |
| `default` on a group's `{$: expand}` | error: a group mapped by `expand_kwargs()` has no default |
| a `$expand` inside a mapped group | error: not supported yet |

## Consequences

- **A mapped group reads like an unmapped one with marked arguments**, as ADR-0001 makes a mapped task read like an unmapped one. No marker changes meaning.
- **The server receives the bindings a Python `@task_group` already produces.** Nothing YAML-specific reaches the Dag processor or the UI.
- **A group's signature can be shared through a template, but its source cannot.** Each group repeats its `$expand`, as a task does.
- **An element is checked against the group less strictly than against a `run:` task.** A missing key fails only the tasks that read it, and an extra key is ignored, as in Python. The exception is a `run:` task reading a key that an element of a literal list lacks: the Dag processor checks a stub's bindings against each literal element, so the document is rejected. ADR-0001 fails a `run:` task's instance on both, since a task's element is checked against one call.
- **Mapping inside a mapped group waits for Python.** Its YAML meaning is fixed now, so supporting it later is a change to validation only.
- **ADR-0001's text is not changed.** This ADR extends its Decision 6 to a group's `with:`, and its consequence that mapped task groups wait for task groups is settled by ADR-0005 and this ADR.

## Rejected Alternatives

- **A separate marker for a group's per-element arguments**, such as `{$: group_expand}`, so a group's and a task's never look alike. Decision 3 already scopes each marker to its item, and a group is mapped exactly as a task is, so a second spelling would only make the two differ.
- **Letting a task's `{$: expand}` read the group's element.** The element would reach a task by matching the task's argument names, which a task in a group does not choose, and a task inside a mapped group could not later map over its own elements.
- **Failing a group instance on an element's missing or extra key**, as ADR-0001 does for a `run:` task. Python resolves a group's argument only when a task reads it, and checks no keys, so a YAML group would fail where the same Python group runs.
- **Taking a default from the template or the importer** when an element leaves out an argument. Python has no place for it in a mapped group, so the YAML group would run differently from the Python group it serializes as.
- **Allowing mapping inside a mapped group ahead of Python.** The Dag processor and the scheduler do not support it, so the YAML document would parse and then fail.
