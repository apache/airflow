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

# Developing the Go SDK

This guide is for contributors to the Go SDK. To use the SDK, see the [README](./README.md).

## Building and testing

The [`Justfile`](./Justfile) has the common tasks:

```bash
just test              # run the unit tests
just build             # pack the example bundles
just docs              # serve the package docs locally
just generate-models   # regenerate the coordinator-protocol models
just generate-specs    # regenerate the Dag, task and task group specs
```

## Newsfragments

Do not add a newsfragment by default. Only a change users must read before
upgrading the SDK, such as a behaviour change, a removal, a new default or a
change that needs migration steps, adds a `significant` one to
`go-sdk/newsfragments/`, named `<PR number>.significant.rst`. The release notes
are built from them. The full rules are in
[Newsfragments](../contributing-docs/18_contribution_workflow.rst#newsfragments)
in the Airflow contribution workflow, and apply to the SDK as they do to Airflow
core.

## How it works

The bundle binary speaks the coordinator protocol when Airflow launches it with `--comm` and `--logs`.

```
Python supervisor / task runner
        │  finds + validates the bundle, then forks it:
        ▼
  <bundle binary> --comm=127.0.0.1:P1 --logs=127.0.0.1:P2
        │  binary dials BACK over TCP loopback (msgpack-over-IPC)
        ▼
  GetConnection / GetVariable / GetXCom / SetXCom ... → SucceedTask / TaskState
```

- The Python `ExecutableCoordinator` forks the bundle binary with `--comm`/`--logs` addresses it is already
  listening on. The binary dials back (it never listens) and speaks a length-prefixed msgpack-over-IPC wire
  protocol on the comm socket, with structured JSON-line logs on the logs socket.
- The Python runtime is the worker. It proxies every `GetConnection` / `GetVariable` / `GetXCom` /
  `SetXCom` call through to the Execution API. The Go binary just runs the task function.
- When the first frame on the comm socket is a `DagFileParseRequest` from the Dag processor, the
  binary runs no task. It answers with one `DagFileParsingResult` that holds the Dags from
  `airflow.Dag` that the binary registered. The Dags are serialized as
  [Serializing a native Dag](#serializing-a-native-dag) describes. The binary then exits.

The Go side of the protocol is implemented in `pkg/execution/`. On the Python side it is the
`ExecutableCoordinator` in `task-sdk/src/airflow/sdk/coordinators/executable/coordinator.py`.

## The vendored schemas

`schema/dag-schema.json` and `schema/supervisor-schema.json` are byte-for-byte copies of schemas
airflow-core and task-sdk own. The generators read the copies, not the originals, so a generated file
is explainable from a file inside this module and a standalone checkout — a published Go module, an
ASF source release — can regenerate and test without the monorepo around it. `ts-sdk` and `java-sdk`
vendor theirs the same way.

Two prek hooks split the work that keeps the copies honest, and both run on every commit.
`sync-go-sdk-schemas` copies an original over its copy when the two differ and fails, since copying
is mechanical. `check-go-sdk-generated-drift` runs after it and regenerates from the copies, failing
when the committed Go differs, since what to do about a new schema construct — a generator rule, an
authoring exclusion — is a decision.

Both are triggered by the Python originals as well as the copies, so a schema change made on the
Python side fails on the commit that made it rather than on whoever next touches this module. That
check is the only warning there is: a model generated from a stale copy fails at run time by not
failing — msgpack drops a message field the Go struct does not declare, so the Go side quietly sees
one field fewer. A release branch is a partial set of cherry-picks, so each commit can pass this
check on main and still land here in a combination that does not hold; run both hooks over the whole
tree before tagging a release.

## Regenerating the coordinator-protocol models

The types in `pkg/execution/genmodels/` are generated from `schema/supervisor-schema.json`, this
module's vendored copy of the supervisor schema snapshot the Python Task SDK owns
(`task-sdk/src/airflow/sdk/execution_time/schema/schema.json`); do not edit either by hand. To move
the SDK to a newer schema version:

1. Refresh the copy: `prek run sync-go-sdk-schemas`, which overwrites
   `schema/supervisor-schema.json` from task-sdk's and fails so the change lands in review. A commit
   that touches the task-sdk snapshot runs this for you.
2. Set `SupervisorSchemaVersion` in [`pkg/execution/messages.go`](./pkg/execution/messages.go) to the
   copy's `api_version` date.
3. Run `just generate-models`, and commit the copy with what it generated.

`TestSupervisorSchemaVersionMatchesSnapshot` fails when the constant and the copy's `api_version`
drift, so a missed bump is caught by `go test`. A snapshot can also grow a field without the
`api_version` moving, which leaves the models behind with nothing failing — msgpack drops a field the
struct does not declare — so the `check-go-sdk-generated-drift` prek hook regenerates them and fails
when the committed files differ.

[`airflow/enums.go`](./airflow/enums.go) declares the `genmodels.DagRunState` and
`genmodels.DagRunType` constants again, so that a Dag author does not import `genmodels`.
`TestDagRunStateMatchesGenmodels` and `TestDagRunTypeMatchesGenmodels` fail when regenerating
the models adds, renames or removes a constant from either enum. The tests keep failing until
`airflow/enums.go` declares the same constants as `genmodels`.

## Regenerating the Dag, task and task group specs

`airflow.DagSpec`, `airflow.TaskSpec` and `airflow.TaskGroupSpec` in
[`airflow/spec.gen.go`](./airflow/spec.gen.go) are generated from `schema/dag-schema.json`, this
module's vendored copy of airflow-core's Dag serialization schema
(`airflow-core/src/airflow/serialization/schema.json`), which Python owns; do not edit any of them
by hand. Refresh the copy with `prek run sync-go-sdk-schemas`, then run `just generate-specs` after
changing the schema or the generator.

The schema is the serialized shape rather than the authoring one, so
[`internal/genspec/authoring.go`](./internal/genspec/authoring.go) holds the three tables that turn
it into the authoring shape, each entry carrying the reason it exists:

- **exclusions** — properties an author never sets, such as the paths the bundle fills in and the
  template fields of a Python operator class. A property *not* excluded generates, so one added on
  the Python side surfaces in review instead of vanishing.
- **type overrides** — the schema types a moment in time and a duration as a number of seconds, and
  an integral count as a JSON number.
- **injections** — `Schedule`, which stands in for the serialized `timetable`, and the `Queue` of
  `DagSpec`, for which the schema has no Dag-level property. Injecting into the schema rather than
  hand-writing the field keeps every field in one struct declaration, which is what lets
  `TaskSpec` implement the sealed `TaskOption`.

The schema types `trigger_rule` and `weight_rule` as plain strings and does not list their values.
`TriggerRule`, `WeightRule` and their constants are therefore hand-written in
[`airflow/enums.go`](./airflow/enums.go). `TestRuleConstantsMatchPython` checks those constants
against the Python enums in airflow-core.

`just generate-specs` also writes [`airflow/spec_fields.gen.go`](./airflow/spec_fields.gen.go), which
holds the schema key and the schema default of each field, keyed by the name of the Go field.

The `check-go-sdk-generated-drift` prek hook regenerates both files and fails when a committed one
differs, so a schema change that never reached Go cannot merge.

## Serializing a native Dag

[`airflow/serialize.go`](./airflow/serialize.go) writes a registered `airflow.Dag` as the Dag JSON
that Airflow stores. Python's `DagSerialization` writes the same shape for a Python Dag. Each field
of `DagSpec`, `TaskSpec` and `TaskGroupSpec` has an entry in a generated table, which names the
schema property that the field sets and its schema default. The serializer leaves out a value equal to
the default. `serialize.go` lists only the fields that the generated tables cannot describe: the ones
it writes in its own way, and the lists that Python keeps in a set.

`airflow.Inputs` takes the results of tasks and `airflow.Literal` values, one for each parameter after
the `Context`. A task becomes an `xcom` argument binding and a literal becomes a `literal` one:

```go
dag.Task(load, airflow.Inputs(transformed, airflow.Literal("s3://bucket/out")))
```

```json
[
  {"name": "arg0", "kind": "xcom", "task_id": "transform"},
  {"name": "arg1", "kind": "literal", "value": "s3://bucket/out"}
]
```

A literal must be JSON that decodes into its parameter type, and it adds no edge to the Dag.

The serialization conformance check builds the Dags of
[`scripts/ci/lang_sdk_serialization/test_dags.yaml`](../scripts/ci/lang_sdk_serialization/test_dags.yaml)
twice: with this SDK, and with Python and Airflow's own serializer. It loads the Go output with
Airflow's deserializer and compares the two serializations field by field. CI runs it in the
`Lang SDK serialization conformance` job. Run it from the repository root (it needs `go` and `uv`):

```bash
python3 scripts/ci/lang_sdk_serialization/check_go_sdk.py
```

The check runs every Dag of the file, including the ones that `requires` a feature that only some SDKs
have. [`go_native.json`](../airflow-core/tests/unit/dag_processing/lang_sdk_fixtures/go_native.json)
holds the Go output for the same Dags, so that the Airflow core tests check that Airflow loads it.
`TestSerializeConformanceDags` says how to rewrite it.

## Publishing

Release management common to every language SDK (which branch to release from, how the cycle
follows Airflow core, and what a release candidate has to satisfy) lives in
[`dev/README_RELEASE_LANG_SDKS.md`](../dev/README_RELEASE_LANG_SDKS.md). Read it first. This
section covers only what is specific to publishing the Go SDK.

There is no build or upload step. A Go module is published by pushing a tag: the module proxy
fetches the source straight from GitHub the first time someone asks for that version.

### Prerequisites

* An ASF committer account with push access to `apache/airflow`.
* A GPG key that has been
  [added to the project KEYS file](https://infra.apache.org/release-signing.html)
  and uploaded to a public key server.

### Version and tag

The module path is `github.com/apache/airflow/go-sdk`, a subdirectory of the repository, so Go
only recognises a tag that carries the directory as a prefix:

```bash
git tag -s go-sdk/v<VERSION> -m "Go SDK <VERSION>"
git push upstream go-sdk/v<VERSION>
```

Use a Go semantic version, including the leading `v` (`v1.0.0-beta1`, `v1.0.0`). Go treats
anything after a `-` as a prerelease and will not select it for `go get` without an explicit
version, which is what keeps a beta or a release candidate out of everyone's builds.

The SDK has no version constant to bump: the tag is the only place the version is recorded. The
module is still at major version 1, so the path needs no `/vN` suffix. Moving to `v2` would mean
renaming the module path to `github.com/apache/airflow/go-sdk/v2`.

**NOTE:** Go module versions are immutable. Once `proxy.golang.org` has served a version, its
contents are cached forever, so a bad release cannot be fixed by moving the tag. Retracting it
means publishing a new version, and adding a `retract` directive to `go.mod` so `go get` stops
offering the bad one. Verify the tag before pushing it.

### Release candidates

Tag a release candidate as a prerelease of the version being voted on, so the artifact the vote
points at is the one users will get:

```bash
git tag -s go-sdk/v<VERSION>-rc<N> -m "Go SDK <VERSION> RC <N>"
```

A failed vote bumps to the next RC. Because the proxy caches every version it has served, the RC
tags stay published; the final `go-sdk/v<VERSION>` tag is what `go get` resolves to.

### Verify before tagging

From the `go-sdk` directory, against the release branch:

```bash
just test                 # unit tests
just build                # the example bundles still build
go vet ./...
```

Check that the [compatibility matrix](./README.md#compatibility-matrix) is current (the
`update-go-sdk-readme-matrix` prek hook regenerates it from `capabilities.yaml`), that the
vendored schemas and the generated specs have not drifted from the release branch (see
[Schema and spec drift](../dev/README_RELEASE_LANG_SDKS.md#schema-and-spec-drift)), and that
`LICENSE` and `NOTICE` are present and correct.

### Verify after tagging

Ask the proxy for the version from a throwaway module, which both checks the publication and
warms the proxy cache:

```bash
cd "$(mktemp -d)" && go mod init tmp
GOPROXY=https://proxy.golang.org go get github.com/apache/airflow/go-sdk@v<VERSION>
go list -m -versions github.com/apache/airflow/go-sdk
```

Confirm the version appears on <https://pkg.go.dev/github.com/apache/airflow/go-sdk> and that its
documentation renders.

### Source release and vote

The Go module is a convenience binary. A general-availability release also needs a signed source
package in `dist/dev`, a `[VOTE]` on `dev@airflow.apache.org`, and promotion of that package to
`dist/release` before the final tag is pushed. The steps, the vote template and the reviewer
checklist are in
[`dev/README_RELEASE_LANG_SDKS.md`](../dev/README_RELEASE_LANG_SDKS.md) and, as a worked example,
in the Java SDK's [`DEVELOPMENT.md`](../java-sdk/DEVELOPMENT.md). The Go SDK has no source-packaging or
signing tooling yet, and needs it before its first GA.
## Calling a release vote

Every release needs a `[VOTE]` on `dev@airflow.apache.org`. The vote is on the
signed source package in `dist/dev`. Go has no binary artifacts: the module is
fetched straight from the git tag, so the release candidate is installable for
testing as soon as `go-sdk/v<VERSION>-rc<N>` is pushed.

Build the release notes before tagging the release candidate, so the tagged
commit carries them.

Put the signed source package in the dist dev area as
`go-sdk/<VERSION>-rc<N>/apache-airflow-go-sdk-<VERSION>-src.tar.gz`, with its
`.asc` signature and `.sha512` checksum.

### Building the release notes

Before tagging the first release candidate of a version, preview the notes
towncrier builds from the [newsfragments](#newsfragments) in
`go-sdk/newsfragments/`:

```bash
uv run --project devel-common towncrier build --draft --version <VERSION> \
  --date <YYYY-MM-DD> --dir go-sdk --config go-sdk/newsfragments/config.toml
```

Then run the same command without `--draft`. It adds the version's notes to
`go-sdk/RELEASE_NOTES.rst` and removes the newsfragments it used; commit both.
With no newsfragments, the notes for the version read "No significant changes."

### Vote email template

```text
Subject: [VOTE] Release Apache Airflow Go SDK <VERSION> based on <VERSION>-rc<N>

Hi,

I would like to call a vote to release Apache Airflow Go SDK <VERSION>, based
on release candidate <VERSION>-rc<N>.

Changes since <the last release>: <a one-line description>

Release notes:
https://github.com/apache/airflow/blob/go-sdk/v<VERSION>-rc<N>/go-sdk/RELEASE_NOTES.rst

The release candidate contains the Go module github.com/apache/airflow/go-sdk.

Git information:

- Tag: go-sdk/v<VERSION>-rc<N>
- Commit: <full-commit-sha>
- https://github.com/apache/airflow/releases/tag/go-sdk%2Fv<VERSION>-rc<N>

Source release, signatures and checksums:
https://dist.apache.org/repos/dist/dev/airflow/go-sdk/<VERSION>-rc<N>/

To try the release candidate in a Go project:

    go get github.com/apache/airflow/go-sdk@v<VERSION>-rc<N>

KEYS file (public keys used to sign the release):
https://downloads.apache.org/airflow/KEYS

Please review and vote. The vote will remain open for at least 72 hours, until <YYYY-MM-DD HH:MM UTC>, or until the necessary number of binding votes is reached.

[ ] +1 Release this package as Apache Airflow Go SDK <VERSION>
[ ] +0 No opinion
[ ] -1 Do not release, because ...

Only votes from Airflow PMC members are binding, but everyone is welcome and encouraged to test the release and vote.

The verification process for PMC members and contributors can be found in:
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_LANGUAGE_SDKS.md#verify-the-release-candidate-by-pmc-members
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_LANGUAGE_SDKS.md#verify-the-release-candidate-by-contributors

For more details on ASF release verification, see: https://www.apache.org/info/verification.html

Best,
<your name>
```

Pre-send checklist:

* `go list -m github.com/apache/airflow/go-sdk@v<VERSION>-rc<N>` resolves.
  Run it only after pushing the RC tag (see the warning in
  [After a successful vote](#after-a-successful-vote)).
* `Changes since <the last release>` and the vote deadline are filled in.
* `go-sdk/RELEASE_NOTES.rst` at the tag has a section for `<VERSION>`.
* The RC commit passes the
  [commit check](../dev/README_RELEASE_LANGUAGE_SDKS.md#check-the-release-candidate-commit).
* Run `grep '<' email.txt` on the rendered email and confirm **no output** —
  any match means a template placeholder was left unfilled.

### After a successful vote

Follow [After a successful vote](../dev/README_RELEASE_LANGUAGE_SDKS.md#after-a-successful-vote)
in the shared release doc. Go has no binaries to publish. Its "Publish the
binaries" step is below.

> [!WARNING]
> Run these steps only after `go-sdk/v<VERSION>` is pushed to `apache/airflow`.
> Both ask the Go module proxy for the version, and if it doesn't exist yet the
> proxy caches the "not found" answer. The release then stays unreachable, on
> the proxy and on pkg.go.dev, for up to an hour after the tag is pushed.

1. **Warm** the module proxy, so the release is fetchable right away and the
   proxy records the tag's commit:

   ```bash
   GOPROXY=https://proxy.golang.org go list -m github.com/apache/airflow/go-sdk@v<VERSION>
   ```

   It should print `github.com/apache/airflow/go-sdk v<VERSION>`.

2. **Request** the API docs on pkg.go.dev. Open
   `https://pkg.go.dev/github.com/apache/airflow/go-sdk@v<VERSION>` and, if the
   version isn't shown yet, click *Request*. Indexing can take a few minutes.

### If the vote fails

Follow [If the vote fails](../dev/README_RELEASE_LANGUAGE_SDKS.md#if-the-vote-fails)
in the shared release doc. There is nothing Go-specific to undo: the module
proxy keeps the RC tag, but `go get` only picks a prerelease when asked for it by version.

## Architectural decisions

The [`adr/`](./adr) directory records the design decisions behind the SDK:

- [ADR 0001](./adr/0001-bundle-packing-options.md): bundle-packing options.
- [ADR 0002](./adr/0002-use-go-tool-directive-for-bundle-packer.md): deliver the bundle packer via the
  Go 1.24 `tool` directive.
- [ADR 0003](./adr/0003-coordinator-protocol-msgpack-ipc.md): the msgpack-over-IPC coordinator protocol.
- [ADR 0004](./adr/0004-self-contained-executable-bundle.md): the self-contained executable bundle, where
  the executable *is* the bundle.
- [ADR 0005](./adr/0005-retire-go-edge-worker.md): retire the standalone Go Edge Worker and make the
  coordinator the only execution path.
- [ADR 0006](./adr/0006-cross-language-argument-binding.md): cross-language TaskFlow argument binding,
  from serialized literals and XCom references to typed Go parameters.
- [ADR 0007](./adr/0007-mixed-lang-task-handler-interface.md): bundle registration and the Mixed Lang
  task handler interface — `airflow.Bundle`/`Register`/`Serve`; Cross language TaskFlow: flat positional binding, `arg:` tagged structs, and the untagged folded-name fallback.
- [ADR 0008](./adr/0008-native-dag-interface.md): the proposed Native Dag interface (`airflow.Dag`/
  `dag.Task`/`airflow.Inputs`/`Before`-`After`)

Cross-cutting Lang-SDK decisions — the coordinator architecture and how non-Python tasks integrate with
Airflow core surfaces — are recorded in [`airflow-core/adr/lang-sdk/`](../airflow-core/adr/lang-sdk).
Two of them shape the interfaces above:
[ADR-0008](../airflow-core/adr/lang-sdk/0008-control-flow-constructs.md) for grouping, conditions,
branching, and triggering a Dag run, and
[ADR-0009](../airflow-core/adr/lang-sdk/0009-provider-operators-as-generated-dsl.md) for reaching
Python provider operators from a native Dag.

The normative, language-agnostic on-disk bundle format (the footer layout, manifest fields, and what the
`ExecutableCoordinator` reads) is specified in
[`executable-bundle-spec.rst`](https://github.com/apache/airflow/blob/main/task-sdk/docs/executable-bundle-spec.rst).
`airflow-go-pack` produces bundles conforming to that spec.

## Future Direction

This is more of an "it would be nice to have" than any plan or commitment, and a place to record ideas.

- The ability to run Airflow tasks "in" an existing code base, i.e. defining an Airflow task function that
  runs (in a goroutine) inside an existing app.
- Doing the task function reflection ahead of time, rather than for each Execute call.
