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

# ADR-0005: Task Groups

## Status

Accepted

## Context

A Python Dag arranges tasks into task groups. A group can prefix the ids of its tasks (optionally, on by default), be the source or target of an edge, and show as one collapsible node in the UI. This ADR specifies the counterpart in YAML.

Task groups are also a component in both task mapping and task loops.

This ADR adds groups as items of `tasks:`, each holding its own `tasks:`. Like a `@task_group` function, a group can also take arguments in `with:`, which its tasks read with `{$arg: name}`:

```yaml
tasks:
  - id: start

  # Equivalent to: start >> extract(source="warehouse"), extract being a @task_group function
  - group: extract
    needs: [start]  # start >> extract
    with:
      source: warehouse  # an argument of the group
    tasks:
      - id: orders  # extract.orders
        run: {source: {$arg: source}, table: orders}
      - id: customers  # extract.customers
        run: {source: {$arg: source}, table: customers}

  - id: join
    needs: [extract]  # extract >> join
    run:
      orders: {$x: extract.orders}
      customers: {$x: extract.customers}
```

Mapping a group over its arguments is specified in [ADR-0006](0006-mapped-task-groups.md). Task loops and group-level callbacks are not specified here. This ADR reserves room for both.

## Decision

1. **A group is an item of `tasks:` with a `group:` key, and holds its own `tasks:`.**
   - The value of `group:` is the group's id, Python's `group_id`. An item with `id:` is a task, as before. An item with both keys, or with neither, is an error.
   - A group's `tasks:` holds tasks and groups under the same rules as the Dag's, so groups nest. The Dag's `tasks:` is the root group's.
   - `group:` alone makes the item a group, so `tasks:` may instead come from a template the group extends (Decision 6). After merging, a group must hold at least one task or group. An empty group is an error.
   - Tasks and groups are created in document order, which is the order Python creates them in a `with` block, and the order the UI lists a group's children.

2. **An `id:` or `group:` inside a group is a short id. Its id in the Dag is the one Python gives it.**
   - Inside a group with `prefix_group_id` true, the default, the id is prefixed with the group's id and a dot: `orders` in `extract` is `extract.orders`. Inside a group with `prefix_group_id: false`, the id is not prefixed. This applies at every level, so a group's own id is prefixed by its parent in the same way.
   - A group id is letters, digits, `_` and `-`, as Python's `group_id`. A task id keeps Python's rule, which also allows dots, except that it may not start with a dot (Decision 3).
   - Tasks and groups share one namespace, as in Python: no two may have the same id in the Dag.

3. **`needs:` and `$x` name a task or group by its id in the Dag, or relative to the group they are written in.**
   - A reference without a leading dot is an id in the Dag, such as `extract.orders`. This is the id the UI shows, and the one `ti.xcom_pull` takes in a `$t` template.
   - A reference with a leading dot is relative, as in Python's relative imports. It starts from the group whose `tasks:` holds the item the reference is written on: `.load` is `load` in that group, `..load` is `load` one group up, and each further dot goes up one more. After the dots comes a short id, or a path of short ids joined by dots, such as `.checks.row_count`.
   - A relative reference is resolved through the document's structure, not by building a string, so it reaches the same task whether or not a group on the way sets `prefix_group_id: false`. Going above the Dag's root is an error.
   - A task id may not start with a dot, so a relative reference is never also an id. Python allows such an id; YAML does not, from the format version that adds groups.
   - `$x` names a task. Naming a group is an error, since a group has no output of its own.

4. **`needs:` may name a group, and a group may have `needs:` of its own.**
   - A task that needs group `g` is Python's `g >> task`: every leaf of `g` is upstream of the task.
   - A group with `needs: [x]` is Python's `x >> group`: `x` is upstream of every root of the group. `x` may be a task or a group.
   - The importer adds these edges between the group objects once every task is built, as a Python Dag file does, so the group serializes with the same `upstream_group_ids` and `upstream_task_ids` as in Python.
   - A `$x` that refers to a task in another group adds an edge between the two tasks only, as in Python. It is not an edge to or from either group.
   - A group cannot need itself, one of its own tasks or groups, or a group that encloses it, and a task cannot need a group that encloses it. In Python each of these makes a cycle, or an edge from a group into itself.

5. **Besides its structure, a group takes only `TaskGroup`'s display arguments. Any other key is an error.**
   - `group`, `tasks` and `needs` are described above, `extends` in Decision 6, and `with` in Decision 7. The others are `TaskGroup`'s display arguments, under the same names: `tooltip`, `group_display_name`, `doc_md`, `ui_color`, `ui_fgcolor` and `prefix_group_id`.
   - A display argument is taken as written. It is a string, except for `prefix_group_id`, which is a boolean. A marker in one is an error, as it is in a task's task-level arguments. The exception is `doc_md`, which may be a `$f` that reads it from a file, as the Dag's `doc_md` may.
   - The importer sets `group_id` from `group:`, `parent_group` from the nesting, and `dag` itself. Writing any of them is an error naming the key that replaces it.
   - `default_args` is an error suggesting a template with `extends` on the group's tasks, as `default_args` is at Dag level. `add_suffix_on_collision` is an error: an id that a suffix may change cannot be referenced. `on_*_callback` keys are an error: callbacks belong on the tasks.
   - This includes every key that starts with `$`. A task passes unknown keys to its operator, but a group passes nothing through, so a key can be added later, group-level callbacks included, without changing what an existing document means.

6. **A group may extend a template, as a task may. The template is merged into the group, not into its tasks.**
   - A template is not declared as a task or a group. The item that extends it decides, and a key that does not fit that item is an error naming the template: `run:` merged into a group, or `tasks:` merged into a task.
   - The group's keys merge as a task's do. `with:` merges key by key, as a task's `with:` and `run:` do, so a group can replace one argument of a template. A group whose template gives it `tasks:` cannot write `tasks:` itself, which is an error for now, since neither replacing nor appending the tasks is clearly what is meant.
   - A group template is self-contained. Every `needs:` and `$x` in what it supplies, in its tasks and their templates included, is relative, and resolves to one of its own tasks or groups. An id in the Dag, or a relative reference that leaves the template, is an error. What a group template needs from outside comes in through the group's own `needs:` and `with:`, written on the group that extends it.
   - A reference from outside may still name a task inside such a group by its id in the Dag, such as `eu.load`, since the group that extends the template gives its tasks concrete ids.
   - Defaults shared by a group's tasks still go through each task's own `extends`. A template on the group does not reach its tasks, so `extends` is not `default_args` under another name.
   - Template names and ids are separate namespaces, and the same name may appear in both, such as `group: load_region` extending a template `load_region`. A template's name where an id is expected, in `needs:` or `$x`, or an id in `extends`, is an error that says which of the two it named.
   - A template that comes to contain itself, through a group nested in its `tasks:`, is reported as a template cycle.
   - A group is written only as a `group:` item, never created by a value. [ADR-0002](0002-python-values-and-callables.md) Decision 7 likewise rejects an `$import` that creates a task group.

7. **A group takes arguments in `with:`, and the tasks inside it read them with `{$arg: name}`.**
   - A group's `with:` is the call of a `@task_group` function: each key is an argument, and its value is anything a task's argument may be.
   - `{$arg: name}` reads a name bound by the `with:` of an enclosing scope. The innermost scope that binds the name wins, as a nested Python function reads its enclosing function's argument. A name no enclosing scope binds is an error.
   - A group is the only scope that binds names. A task's own `with:` binds nothing, since nothing is nested in a task, so `$arg` never reads an argument of the task it is written on. A later scope, such as a template that takes arguments, can bind names under the same rule without a new marker.
   - `{$arg: name}` may be the whole value of an argument in a task's `with:` or `run:`, or in a nested group's `with:`. A marker inside it, or using it as part of a value, such as an item of a list or the source of a `$expand`, is an error.
   - The importer passes the value itself, a literal or the upstream output of a `$x`, as calling a `@task_group` function does.
   - `at` reads part of a list or mapping argument: `{$arg: sources, at: 0}`. It takes a key or an index, or a list of them to go further in, such as `at: [buckets, -1]`. An index counts from 0, and a negative one from the end. A key or index that does not exist is an error.
   - `at` goes into a literal list or mapping only, not into a marker such as `$x`, whose value is known only when the task runs. A task depends only on the `$x` in the part it reads, and a `$x` read this way is a whole value, so a `run:` task can take it.
   - Group arguments are what a group template is reused with: each group that extends the template gives its own `with:`. [ADR-0006](0006-mapped-task-groups.md) maps a group through them.

8. **Task loops are left for later, with room reserved.**
   - A loop will be a group item with a few more keys, as Language SDK ADR-0017 requires. Python already spells a loop as a method on a `@task_group` function, next to `expand()`, so the YAML spelling will sit on the group item next to its `with:`.
   - This ADR uses none of the words ADR-0001 keeps free for loops, and since a group rejects every key it does not list (Decision 5), they remain available.

9. **An error in the document is reported when it is validated, before anything is built. An id that only Python reserves is reported when the Dag is built.**

    | Error | Where |
    |---|---|
    | an item with both `id:` and `group:`, or neither | model validation |
    | a group with no tasks or groups, after merging its templates | model validation, after merging |
    | an unknown or misplaced key on a group | model validation |
    | a group id that is not letters, digits, `_` and `-`, or a task id that starts with a dot | model validation |
    | two tasks or groups with the same id in the Dag | model validation |
    | a reference to an id that is not in the Dag, or a relative reference that goes above the root | model validation; the message suggests the full id when the reference matches a short id |
    | `$x` naming a group, or `needs:`/`$x` naming a template, or `extends` naming an id | model validation |
    | a group or task that needs itself, its own member, or an enclosing group | model validation |
    | a cycle, including one through a group's `needs:` | model validation, after group edges are expanded to edges between tasks; the message names the groups |
    | a key merged from a template that does not fit the item, `tasks:` on a group whose template has them, a reference that leaves a group template, or a template cycle | model validation, after merging; the message names the template |
    | `{$arg: name}` with no enclosing scope binding `name`, or not the whole value of an argument | model validation |
    | an id that clashes with one Python makes for a group, such as its join ids | build, as Python raises it |

10. **A YAML group is built as a `TaskGroup`, and serializes as one.**
    - The importer creates each group with its id, its parent and its display arguments, and passes each task its group as `task_group`. The serialized `task_group` is produced by the same code as for a Python Dag.
    - The Dag processor and the UI need nothing specific to YAML. A YAML Dag and the equivalent Python Dag serialize to the same `task_group`.

## More examples

A group of tasks, and an edge out of it:

```yaml
tasks:
  - group: extract
    tasks:
      - id: orders
        run: {table: orders}
      - id: customers
        run: {table: customers}

  - id: load
    needs: [extract]  # extract >> load: both orders and customers
```

Nested groups, with relative references. Each level prefixes the ids inside it, unless it sets `prefix_group_id: false`; a relative reference does not depend on that:

```yaml
tasks:
  - group: transform
    tasks:
      - id: join  # transform.join
      - group: checks  # transform.checks
        prefix_group_id: false
        tooltip: Data quality checks
        tasks:
          - id: row_count
            needs: [..join]          # transform.join
          - id: null_check
            needs: [transform.join]  # the same task, by its id in the Dag
```

`needs:` on a group, and a task that needs one:

```yaml
tasks:
  - id: start

  - group: extract
    needs: [start]                # start >> extract: start before orders and customers
    tasks:
      - id: orders
      - id: customers

  - group: report
    needs: [extract]              # extract >> report: both leaves before every root
    tasks:
      - id: render
      - id: send
        needs: [.render]          # report.render
```

A `$x` across groups, and its implicit edge:

```yaml
tasks:
  - group: extract
    tasks:
      - id: orders
        run: {table: orders}

  - group: transform
    tasks:
      - id: clean
        run:
          rows: {$x: extract.orders}   # extract.orders >> transform.clean
      - id: dedupe
        run:
          rows: {$x: .clean}           # transform.clean
```

A group template, reused with different arguments. It refers only to its own tasks, relatively:

```yaml
templates:
  regional_load:
    tooltip: Load one region
    tasks:
      - id: extract
        run: {region: {$arg: region}}
      - id: load
        run: {rows: {$x: .extract}}

tasks:
  - group: eu                     # eu.extract, eu.load
    extends: [regional_load]
    with: {region: eu}

  - group: us                     # us.extract, us.load
    extends: [regional_load]
    with: {region: us}

  - id: publish
    needs: [eu, us]
    run:
      eu_rows: {$x: eu.load}
```

| Written | Python equivalent |
|---|---|
| `{group: g, tasks: [{id: a}]}` | `with TaskGroup("g"): EmptyOperator(task_id="a")`, whose id is `g.a` |
| `{group: g, prefix_group_id: false, tasks: [{id: a}]}` | `with TaskGroup("g", prefix_group_id=False): EmptyOperator(task_id="a")`, whose id is `a` |
| `{group: g, tooltip: t, tasks: [...]}` | `TaskGroup("g", tooltip="t")` |
| a group `h` inside `g` | `with TaskGroup("g"): with TaskGroup("h"): ...`, whose id is `g.h` |
| `needs: [g]` on task `t` | `g >> t` |
| `needs: [s]` on group `g` | `s >> g` |
| `{$x: g.a}`, or `{$x: .a}` from inside `g` | the output of task `g.a` |
| `{group: g, with: {n: 1}, tasks: [...]}` | `@task_group def g(n): ...`, called as `g(n=1)` |
| `{$arg: n}` inside `g` | the argument `n` inside the body of `g` |
| `{$x: g}` | error: `$x` names a task |
| `default_args:` on a group | error: use a template and `extends` on the tasks |

## Migrating from DagFactory

DagFactory writes groups under a separate `task_groups:` key, as a mapping keyed by name or a list of entries with `group_name`, and places tasks in them by name. A converter moves each task under its group:

| DagFactory | YAML |
|---|---|
| a `task_groups:` key `g`, or an entry with `group_name: g` | a `group: g` item |
| `parent_group_name: p` on a group | the group item is placed in `p`'s `tasks:` |
| `task_group_name: g` on a task | the task item is placed in `g`'s `tasks:`; its `id` stays the same, and references to it use its full id |
| `dependencies: [x]` on a group | `needs: [<full id of x>]` on the group |
| `dependencies: [g]` on a task, naming a group | `needs: [<full id of g>]` |
| `tooltip`, `prefix_group_id`, `ui_color`, and the other display arguments | the same keys on the group |
| `default_args` on a group, without callbacks | a task template per group, extended by each of its tasks; a nested group's template extends its parent's |
| `default_args` on a group, with `on_*_callback` keys | reported for a manual change: move the callbacks onto the tasks, or into a template |
| `add_suffix_on_collision` | dropped: DagFactory's group names are unique, so it never adds a suffix, and every id stays the same |

DagFactory resolves `dependencies` by adding the group's id as a prefix even under `prefix_group_id: false`. A converter uses the id the task actually has. It writes full ids rather than relative references, so a converted document reads the same as the ids in the UI.

## Consequences

- **Grouped Dags can be written in YAML**, including those converted from DagFactory, and they serialize and display exactly as the equivalent Python Dag.
- **Mapped task groups can be specified.** [ADR-0006](0006-mapped-task-groups.md) maps a group through its arguments, which settles ADR-0001's consequence that mapped task groups wait for task groups.
- **A subgraph can be reused** by extending a group template with different arguments, as a `@task_group` function is called more than once. Unlike Python, each use is given its id; no suffix is added.
- **A reference has two spellings.** An id in the Dag matches the UI and templates, and a relative one survives moving or reusing a group. A group template must use the second.
- **Moving a task into or out of a group changes its id**, and so every reference to it by id, as in Python. A reference to the old id is reported, and suggests the new full id when it matches a short id.
- **Existing documents keep their meaning, except one with a task id that starts with a dot.** Groups only add syntax: an item without `id:` was already an error, and `task_group` is still rejected as a task argument, now with a message that points to `group:` items. A task id that starts with a dot fails validation from the format version that adds groups, and no migration rewrites it, since that would change the Dag.
- **Shared defaults are repeated per task.** Each task in a group lists the template it extends, since a group's template does not reach its tasks.
- **Group-level callbacks cannot be written.** Each task carries its own, directly or through a template. They can be added later as group keys.
- **`doc_md` on a group is a string or a `$f`**, as the Dag's `doc_md` is. A string is used as written: the builder sets it past `TaskGroup`'s converter, which would otherwise read a value ending in `.md` from a file.
- **An empty group is rejected, though Python allows one.** An empty group is of questionable value at best, and the restriction can be lifted later if someone asks for it.
- **The JSON Schema becomes recursive**: an item of `tasks:` is a task or a group, and a group holds `tasks:`.

## Rejected Alternatives

- **Flat membership**, with each task naming its group as DagFactory's `task_group_name` does, and groups declared in a separate list. It keeps `tasks:` a single list and is closer to DagFactory. But the structure is only visible by collecting tasks across the document, `extends` could move a task into a group through a template without the task showing it, and a loop's body, which Language SDK ADR-0017 makes a group, would be scattered among other tasks. A converter can move tasks under their groups mechanically.
- **A separate `groups:` key** holding nested groups beside the Dag's `tasks:`. It splits one ordered set of children into two lists, and a group's position relative to the tasks around it would be lost.
- **A separate `groups:` key for reusable definitions**, used by name from `tasks:`, as a `@task_group` function is defined once and called. It would add a second kind of fragment beside `templates:`, as a mapping beside the list of `tasks:`, and make an inline group the exception. A template already is a fragment used by name, and most groups are used once, so a group extends a template only when it is reused, as a task does.
- **`id:` for groups as well, with a group told apart by having `tasks:`.** The item would have no key that says what it is. A misspelled `tasks:` would turn a group into a task with an unknown argument, and a group whose tasks come from a template would look like a task.
- **Renaming `tasks:`**, such as to `nodes:` or `children:`, now that it holds groups, **or `id:` to `task:`**, for symmetry with `group:`. The Dag's `tasks:` is the root group's, as in Python, where a group sits among the tasks of a Dag file. Ansible's `tasks:` holds `block:` items in the same way. A rename would change every existing document, and the new names are internal (`nodes`, `children`) or fit only grouped Dags.
- **References relative by default**, where a plain `a` inside a group means its sibling and an id in the Dag needs a marker, as Bazel labels and Azure Pipelines' `dependsOn` work. A group template would need no marker. But a reference would stop matching the id in the UI and in a `$t` template, and a document converted from DagFactory, whose references name tasks across groups, would need the marker on most of them.
- **Not prefixing ids by default**, so the id written is always the id in the Dag. A task's id keys its run history, its XComs and every outside reference to it, so a Dag converted from Python or DagFactory, where prefixing is the default, would need `prefix_group_id: true` on nearly every group. Two groups with tasks of the same name, such as each use of a group template, would also collide. A YAML Dag and a Python Dag that look alike would get different ids.
- **Looking up a plain reference in the enclosing group first, then outward.** A short id could match a sibling and a task at the root at once, and which one wins would depend on what else exists.
- **`./a` and `../a` for relative references**, or Bazel's `:a`. A task id cannot contain `/` or `:`, so neither needs a rule about ids. But neither fits ids joined by dots, and a leading dot is what Python's relative imports already use.
- **A group template referring to tasks outside it.** It would work only where the outside task exists, at a place the template does not show. Every system reviewed that reuses a subgraph, such as Terraform modules, GitHub's reusable workflows and Argo's templates, keeps it to its own members and its inputs.
- **Forbidding a template's name from equalling a task or group id.** The two are never used in the same place, and a template made for one group is naturally named after it. The mistake worth catching, one written where the other belongs, gets its own error.
- **`$x` naming a group**, to read the output of its leaves. A group has no output of its own in Python. A mapped group's results are read through the task that produces them, and a loop's will be as Language SDK ADR-0017 specifies.
- **Reading a group argument with `$x`, or with a keyword such as `{$: arg, name: n}`.** `$x` names a task, and an argument is not one. ADR-0001 Decision 6 keeps `{$: ...}` for markers without an operand of their own, and an argument's name is one.
- **Naming the group in `$arg`**, such as `{$arg: n, group: g}`. The innermost scope that binds the name is always the one meant, as with a nested Python function's arguments.
- **`$group` for the marker.** Every marker is named for what its operand is, as `$x` names a task, so `{$group: region}` would read as the group called `region`.
- **`$group_arg` for the marker**, the name Language SDK ADR-0016 gives the binding. It ties the marker to one kind of scope, so a template that takes arguments would need a second marker.
- **`$var` or `$param` for the marker.** In Airflow, `var` is an Airflow Variable and `params` are the Dag's params, both read in templates, and either reading would be wrong.
- **`path` for the option `at`.** A path in this format is already a file path, the operand of `$f`, so `{$f: path}` and `{$arg: x, path: [...]}` next to each other would mean two different things.
- **`default_args` on a group.** The format has no `default_args` anywhere. Templates and `extends` already cover shared defaults, and a group-level `default_args` would be a second way to do the same.
- **`extends` on a group applying to its tasks.** It would be `default_args` under another name, and its order against a task's own `extends`, and across nested groups, would have to be defined.
- **`add_suffix_on_collision`.** The suffix depends on which groups already exist, so the id a reference must use would not be known from the document.
- **Allowing empty groups, as Python does.** An empty group has questionable value at best, and allowing it would mean deciding how edges into and out of it behave. Rejecting it now leaves that open, and lifting the restriction later changes no valid document.
