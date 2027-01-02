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

# ADR-0011: File Paths

## Status

Proposed.

## Context

`$f` reads a file when the Dag is built. Its path is relative to the directory of the YAML document, and a path that resolves outside that directory is an error. A common layout keeps Dags and the files they use in separate directories of one bundle:

```text
<bundle root>
├── dags/
│   └── sales/report.yaml
└── include/
    └── sql/report.sql
```

`report.yaml` cannot read `report.sql`. DagFactory users reach such files with `template_searchpath`, which a YAML Dag rejects: an absolute entry could point anywhere, and a relative one depended on the working directory of the process that parses the file.

A Dag bundle is the unit Airflow fetches and versions, and its root is already where `uses:` and `$import` find Python modules. A file elsewhere in the bundle is therefore as available as the document itself, in every process that parses it.

This ADR lets `$f` read any file in the document's bundle, and adds an option, `relative_to`, to choose where its path starts:

```yaml
tasks:
  - id: report
    uses: airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator
    with:
      conn_id: warehouse
      sql: {$t: {$f: include/sql/report.sql, relative_to: bundle}}
```

## Decision

1. **`relative_to` is an option of `$f` that says where the path starts.** It takes one of three values:

   | `relative_to` | Document on disk | Document in a zip archive |
   | --- | --- | --- |
   | `document` (default) | the document's directory | the document's directory in the archive |
   | `bundle` | the bundle root | the bundle root, on disk |
   | `archive` | an error | the top level of the archive |

   - `$file`, the long form of `$f`, takes it too. It is available wherever `$f` is, including under `$t` and in `doc_md`.
   - Any other value is an error.

2. **A path relative to the document may leave the document's directory, but not the bundle.**
   - For a document on disk, the path must be in the bundle root. `{$f: ../../include/sql/report.sql}` in the example above is valid.
   - For a document in an archive, the path may go up to the top level of the archive, and no further. `..` never leads from the archive to the disk; `relative_to: bundle` does that explicitly.

3. **`bundle` always means the root of the Dag bundle**, whether or not the document is in an archive.
   - The path must be in the bundle root.
   - The root is the path the bundle gives Airflow. For a Git bundle with a `subdir`, it is that subdirectory, not the root of the repository.
   - Where a single file is parsed without a bundle, there is no bundle root. `relative_to: bundle` is then an error, and a path relative to the document stays limited to the document's directory.

4. **`archive` is an error for a document that is not in an archive.**
   - The error suggests a path relative to the document, which works in both cases.
   - The path may not leave the archive.

5. **A path is checked as written, and symlinks are then followed.**
   - `.` and `..` are resolved in the text of the path, without reading the file system, and the result must be in the directory Decisions 2 to 4 allow. `..` therefore always means the parent directory as it appears in the bundle, also in a symlinked directory.
   - The file is then opened normally. A symlink in the bundle may lead to a file outside it.
   - This is how Airflow treats bundles elsewhere: Dag discovery follows symlinks, as does the lookup of a language SDK's files, and Jinja follows them for an include. A bundle type that rejects symlinks, as those that publish a manifest do, still rejects them.
   - It applies to every bundle type. In an archive there are no symlinks to follow.

6. **An absolute path gains no new meaning.**
   - With `relative_to: bundle` or `relative_to: archive`, it is an error.
   - Without the option, or with `document`, it is accepted only where it is today: for a document on disk, when it is inside the document's directory with symlinks resolved. It is not extended to the rest of the bundle, because the location of a bundle differs between machines and versions.

7. **Jinja looks up templates in the document's directory, then in the bundle root.**
   - This covers `{% include %}`, `{% import %}` and `{% extends %}` in a `$t` value. `{% include 'include/sql/header.sql' %}` finds the file from the bundle root, unless the document's directory has a file at the same path.
   - The lookup path does not depend on `relative_to`. An include in a file read with `$f` is looked up the same way, not relative to that file.
   - An include cannot use `..`, although `$f` can. Jinja rejects it and reports that the template was not found, even if the file is in the bundle. Use the path from the bundle root instead: `include/sql/header.sql`, not `../../include/sql/header.sql`. The documentation says so.
   - The bundle root is set when the Dag is built and is not serialized, so its location does not create Dag versions.
   - `template_searchpath` stays an error.

8. **`relative_to` is added in the first unreleased format version.**
   - At the time of writing, that is `2027-02-28`. An unknown option of `$f` was an error before, so this is an addition, and no document needs rewriting. A document of an older version that uses it is rejected.
   - Decisions 2, 5 and 7 apply to every format version. They concern which files can be found, not what a document may contain. A path that worked before reads the same file, with the rare exceptions given under Consequences.

9. **Importers get the wider lookup through a new method on `DagDefinition`.** `DagDefinition.sibling()` keeps its signature and its limit to the document's directory, since a custom definition type may override it.
   - A definition type that does not implement the new method supports only what its `sibling()` does, and reports an error for `bundle` and `archive`.
   - The same applies to a subclass of a built-in type, such as `FilesystemDagDefinition`, that overrides `sibling()` but not the new method. Using the inherited method would skip the subclass's own lookup or limit without an error.

10. **A later feature that names another file uses the same rules**, such as sharing task templates between documents: relative to the document by default, with the same names for the other starting points, and the same limits.

## More examples

```yaml
# In dags/sales/report.yaml. Both read include/sql/report.sql.
sql: {$t: {$f: ../../include/sql/report.sql}}
sql: {$t: {$f: include/sql/report.sql, relative_to: bundle}}
```

```yaml
# The Dag's documentation, kept in one directory of the bundle.
doc_md: {$f: docs/sales_report.md, relative_to: bundle}
```

```yaml
# A path that varies by environment.
sql: {$t: {$f: {$envsub: "include/${ENV}/report.sql"}, relative_to: bundle}}
```

A document in an archive, `team_a/etl.zip`, that holds `dags/report.yaml` and `sql/report.sql`:

```yaml
# From the archive. The first also works if the archive is unpacked in the bundle.
sql: {$t: {$f: ../sql/report.sql}}
sql: {$t: {$f: sql/report.sql, relative_to: archive}}

# From the bundle, next to the archive: team_a/shared.sql.
sql: {$t: {$f: team_a/shared.sql, relative_to: bundle}}
```

## Consequences

- **Existing documents keep their meaning, with rare exceptions.** Some `$f` paths that were errors now read a file. A `$f` path that is valid today reads the same file, unless it uses `..` from a symlinked directory, such as `link/../report.sql`. There, `..` started from the target of the link, and now starts from the directory that holds the link.
- **A template that was not found can now be found in the bundle root.** This changes the result only of a template reference written to tolerate a missing file:
  - `{% include 'x.sql' ignore missing %}` rendered nothing, and can now render a file.
  - `{% include ['include/header.sql', 'header.sql'] %}` uses the first name that is found. It rendered `header.sql` from the document's directory if that was the only match, and now renders `include/header.sql` if the bundle root has it.
- **Files outside the bundle stay out of reach, unless the bundle links to them.** The default `dags-folder` bundle has the Dags folder as its root, and a Git bundle with `subdir: dags` has `dags/`. An `include/` directory beside `dags/` is outside both. There are three ways to reach it: move the files into the bundle, configure the bundle with a root that holds both directories, or add a symlink, such as `dags/include` pointing to `../include`. A symlink committed to a Git repository works, as long as a sparse checkout includes its target. Dag discovery follows the symlink too, so the directory may need an entry in `.airflowignore`. The documentation and the DagFactory migration guide say so.
- **A direct file reference in DagFactory migrates mechanically, if the file is in the bundle.** DagFactory finds a file name in a templated field, such as `sql: report.sql`, in the directory of the Python file that loads the YAML, then in each `template_searchpath` entry. A converter does the same lookup, and writes the file it finds as `{$t: {$f: <path from the bundle root>, relative_to: bundle}}`. `doc_md_file_path` becomes a `$f` the same way.
- **An include that depends on `template_searchpath` may need to be rewritten.** It needs no change if it finds the same file under Decision 7. Otherwise, it is rewritten with the path from the bundle root. The include can be in a template file that other Dags share, so a converter needs to see the whole bundle to rewrite it safely, and reports it to the author where it cannot tell that every Dag using the file still works. An include whose name is computed when the task runs, such as `{% include params.header %}`, is always reported.
- **A document in an archive can depend on files outside the archive.** It asks for them with `relative_to: bundle`, and then the archive cannot be moved to another bundle on its own.
- **Includes do not read from an archive.** Jinja's file loader reads from directories only, so an include in an archived document finds only files in the bundle root on disk. `$f` reads files in the archive.
- **The limit guards against mistakes; it is not a security boundary.** A Dag author can already read any file the parsing process can, with a function named in `$import`, so following a symlink gives no new access, including in a Git bundle.
- **A symlink that leads out of the bundle gives up versioning for its target.** The target is not part of the bundle's version, so it can change without a new one, and it must exist on every machine that parses the Dag. A target in the same Git repository, outside the bundle's `subdir`, is an exception, since it is checked out at the same commit. The documentation says so. Airflow does not report such a symlink.

## Rejected Alternatives

- **An environment variable for the bundle root**, used as `{$f: {$envsub: "${AIRFLOW_BUNDLE_ROOT}/include/report.sql"}}`. Airflow has no such variable today. Once documented, it would be used outside `$f` too, where [ADR-0007](0007-environment-variables.md) stores the substituted value in the serialized Dag. The root of a versioned bundle can change with every version, so each would create a Dag version, and it can differ between the Dag processor and workers, which ADR-0007 tells authors to avoid. An absolute path also cannot name a file in an archive.
- **Resolving symlinks before the check**, as `$f` does today. It rejects a file that Dag discovery and Jinja read, and makes `..` in a symlinked directory start from a place the author does not see in the bundle. It does not protect anything, since whoever can add a symlink to a bundle can add code that reads the same file.
- **Following symlinks only in some bundle types**, such as local but not Git bundles. The same document would then work in one bundle and fail in another, without a security benefit.
- **A leading `/` for the bundle root.** An absolute path into the document's directory works today, and would change its meaning. It also reads as a path from the root of the file system.
- **A separate marker, such as `$bundle_file`.** It would need the same rules as `$f` everywhere `$f` is accepted, for a difference one option expresses.
- **Only widening the limit, without `relative_to`.** The number of `..` depends on where the document is, so moving a document breaks its paths, and a path cannot be shared by documents in different directories. It also gives an archived document no way to reach the bundle.
- **`bundle` meaning the top level of the archive for an archived document.** The same word would name two places, and the document could not reach the bundle it is in. It would also differ from `uses:` and `$import`, which search both the bundle root and the archive.
- **Treating `archive` as `document`, or as `bundle`, when there is no archive.** Neither gives the same file once an archive is unpacked, except where the document was at the top level of the archive, or the archive was unpacked at the bundle root. In other cases it gives a missing file, or silently a different one. An error can be turned into a fallback later without breaking a working document; the reverse is not possible.
- **A value for the directory that holds the archive.** `relative_to: bundle` reaches it, with the path of that directory.
- **Accepting `template_searchpath` again, with entries limited to the bundle.** It would let DagFactory includes migrate unchanged. However, `$f` reads any file, not only templates, so either `$f` ignores the key, and two lookup rules exist side by side, or a key named for templates decides which file a plain `$f` reads. With a search path, the file a name refers to also depends on what other directories hold. The includes that need it are handled once, by the migration, instead of by a permanent key in the format.
