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

# ADR-0009: Nested Attributes in Import Paths

## Status

Accepted.

## Context

[ADR-0002](0002-python-values-and-callables.md) Decision 5 resolves a Python import path by splitting it at its last dot into a module and a name, so only a module's top-level names can be referenced. It leaves a separate spelling for nested attributes to be added later.

Some objects a Dag needs are nested, such as a class's attribute or classmethod, a nested class, or an enum member. The built-in deadline references of the Task SDK are all class attributes and classmethods of `DeadlineReference`. Naming one needs a wrapper in the bundle.

The colon is an established spelling in Python for this, so the format follows it rather than inventing one:

- [Entry points](https://packaging.python.org/en/latest/specifications/entry-points/) write an object reference as `importable.module:object.attr`.
- [`pkgutil.resolve_name`](https://docs.python.org/3/library/pkgutil.html#pkgutil.resolve_name) accepts the same form.
- ASGI and WSGI servers, such as Uvicorn and Gunicorn, name the application to run as `module:app`.

These look up each name after the colon as an attribute, and `pkgutil.resolve_name` takes a path that ends in a colon as the module itself. Decision 1 also imports a submodule for the first name, as a `from` import does.

This ADR adds that spelling:

```yaml
with:
  region: {$import: "my_company.settings:Region.EUROPE"}
  client: {$import: "my_company.clients:ApiClient.from_env", args: []}
```

## Decision

1. **A colon separates a module from an attribute path, as `module.path:attr.path`.**
   - `x.y:a.b` means `from x.y import a` in Python, then `a.b`.
   - As in a `from` import, the first name is an attribute of the module or, if there is none, a submodule, which is imported. Each later name is an attribute.
   - `x.y:`, with nothing after the colon, means `import x.y` in Python, and gives the module `x.y`. This is how a module is referenced. `x:y` also imports the submodule `x.y`, but gives an attribute of `x` instead if there is one with that name.
   - The colon says where the module ends, so the importer never guesses by trying imports.
   - An error raised while importing a module or submodule is reported as-is, as ADR-0002 Decision 5 does for a dotted path.
   - A path with no module, a name that is not a Python identifier (an empty one included, so a relative module too), or a second colon is an error, and so is a name that is not found.

2. **A dotted path is unchanged.**
   - It is still split at its last dot, never looks up more than one name, and never imports the last name as a submodule.

3. **`uses:` accepts both forms, for tasks and timetables.**
   - `$import` and `uses:` keep resolving a path the same way.

4. **The form is part of format version 2027-02-28.**
   - A document pinned to an older version that writes it in `uses:` is rejected, with an error naming the version to move to. `$import` needs that version already.

## Consequences

- **Nested attributes can be referenced without a wrapper in the bundle.**
- **A module can be referenced, and only with a colon.** `math:` is the module `math`, and `email.mime:` the module `email.mime`, while the dotted `email.mime` works only if something has already imported it.
- **No working document changes meaning.** A path with a colon always failed to import, so nothing is migrated.
- **A nested callable cannot be stored by its dotted path.** Something that keeps a callable as a dotted path and imports it again later, as a deadline's `AsyncCallback` and `SyncCallback` do, cannot import a class's method back. A decision that lets `$import` supply such a callable has to handle this.
- **Only the YAML importer reads the colon form.** Airflow's shared `import_string` does not.

## Rejected Alternatives

- **Walking attributes after the longest importable module prefix**, so `pkg.mod.Class.method` resolves. ADR-0002 rejects it, since the resolver has to guess where the module ends.
- **Importing a submodule for a dotted path too.** It would stop resolving the same way as `import_string`, which DagFactory also uses, and can be added later since it only makes failing paths work.
- **Adding nested attribute support to `import_string`.** It is shared by much of Airflow, and only the YAML format has a use for this.
- **Accepting the colon form in `$import` only.** It needs no check for older format versions, but the same path would work in `$import` and fail in `uses:`.
