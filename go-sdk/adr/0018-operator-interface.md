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

# 18. Operator interface

Date: 2026-12-14

## Status

Proposed.

## Context

The operator interface and its lifecycle are in
[`airflow-core/adr/lang-sdk/0026`](../../airflow-core/adr/lang-sdk/0026-operator-interface-and-lifecycle-across-lang-sdks.md). This ADR records the Go spelling.

## Decision

1. **An operator is a type with `Execute(actx airflow.Context, args A) (R, error)`.** `provider.Define` takes
   such a value as well as a plain function.
2. **Optional methods are optional interfaces.** The runtime checks for `PreExecute(actx, args A) error`,
   `PostExecute(actx, args A, result R) error` and `OnKill(ctx context.Context)` with a type assertion.
3. **`actx` is cancelled first, then `OnKill` runs** with a fresh context that has a short deadline.
4. **A task function is wrapped as an operator with only `Execute`.** Its authoring shape stays as
   [ADR 8](0008-native-dag-interface.md) defines it.

```go
type RunJob struct{ jobID atomic.Value }

func (o *RunJob) Execute(actx airflow.Context, args RunJobArgs) (string, error) {
    return submitAndWait(actx, args.Name, &o.jobID)
}

func (o *RunJob) OnKill(ctx context.Context) { cancelJob(ctx, o.jobID.Load()) }
```

## Consequences

- Existing `provider.Define` functions keep working, since they have only `Execute`.
- A method whose signature does not match its optional interface is silently ignored, so operator authors should
  test each hook.
