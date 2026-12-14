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


# 17. Providers and hooks interface

Date: 2026-12-14

## Status

Proposed. The registration format waits for the spike in [ADR-0025](../../airflow-core/adr/lang-sdk/0025-providers-and-hooks-across-lang-sdks.md).

## Context

ADR-0025 defines hooks, provider metadata and where each provider is installed. This ADR records the Go spelling.
Go cannot load code at run time. A Dag definition's executable links the providers it imports, and a task of a
Python Dag runs a provider through the provider runner in `go_providers_path`.

## Decision

1. `sdk.Hook` is a struct to embed. `Connection(ctx)` reads the connection once per task through
   `airflow.Context.Client()`.
2. A provider is a Go module, such as `github.com/apache/airflow/go-sdk/providers/amazon`. Its packages register
   their operators and hooks in `init()`, so importing a package enables it, as `database/sql` drivers do.
3. The registry is the metadata. It is filled before `main` runs, and a provider's client is built only when a
   task asks for it.

## Example

```go
type S3Hook struct{ sdk.Hook }

func NewS3Hook(connID string) *S3Hook {
    if connID == "" {
        connID = "aws_default"
    }
    return &S3Hook{sdk.Hook{ConnID: connID, ConnTypes: []string{"aws"}}}
}

func (h *S3Hook) Conn(ctx airflow.Context) (*s3.Client, error) {
    conn, err := h.Connection(ctx)
    if err != nil {
        return nil, err
    }
    return newS3Client(conn), nil
}
```

## Spike

- Check that a registry filled in `init()` can be listed from a built executable, so the coordinator reads the
  metadata without running a task.
- Check that a provider registered in `init()` also works in the provider runner plugin.

## Consequences

- Importing a provider is the only setup step. An executable that never imports one links none of its code.
- A Python Dag's task can only use providers that are linked into the provider runner plugin.
