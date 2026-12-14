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

# ADR-0015: TypeScript Object Storage Interface

## Status

Proposed. The storage library waits for the spike in ADR-0030. Hooks and provider packages follow ADR-0011.

## Context

Core ADR-0030 defines the path value, its XCom shape and the filesystem interface. This ADR records the TypeScript
spelling.

## Decision

1. `ObjectStoragePath` is exported from `@apache-airflow/ts-sdk`. Its I/O methods return promises and stream with
   web streams (`ReadableStream`, `WritableStream`).
2. A storage backend exports `schemes` and `getFs(connId, storageOptions)`, as a Python fs module does. It ships in a
   provider package (ADR-0011) and reads the connection through that provider's hook.

## Example

```ts
import { ObjectStoragePath } from "@apache-airflow/ts-sdk";

const base = new ObjectStoragePath("s3://aws_default@airflow-tutorial-data/");

dag.task("get_air_quality_data", async () => {
  const path = base.join("air_quality.parquet");
  await base.mkdir({ existOk: true });
  await path.writeBytes(await toParquet(rows));
  return path; // pushed as the Python ObjectStoragePath envelope
});
```

With no backend installed for `s3`, `writeBytes` throws:
`No storage backend for scheme "s3". Install @apache-airflow/providers-amazon.`

## Signature

```ts
export class ObjectStoragePath {
  constructor(url: string, options?: { connId?: string; storageOptions?: Record<string, unknown> });
  readonly protocol: string;
  readonly connId: string | null;
  join(...parts: string[]): ObjectStoragePath;
  exists(): Promise<boolean>;
  stat(): Promise<FileInfo>;
  iterdir(): AsyncIterable<ObjectStoragePath>;
  readBytes(): Promise<Uint8Array>;
  writeBytes(data: Uint8Array): Promise<void>;
  openRead(): Promise<ReadableStream<Uint8Array>>;
  openWrite(): Promise<WritableStream<Uint8Array>>;
  mkdir(options?: { existOk?: boolean }): Promise<void>;
  unlink(): Promise<void>;
  copy(dst: ObjectStoragePath): Promise<void>;
  move(dst: ObjectStoragePath): Promise<void>;
}

export interface StorageBackend {
  readonly schemes: readonly string[];
  getFs(connId: string | null, storageOptions: Record<string, unknown>): Promise<FileSystem>;
}
```

## Spike

- Compare `opendal` with the cloud SDKs for `s3`, `gcs` and `abfs`. The `opendal` package for `linux-x64-gnu` is
  about 95 MB unpacked.
- Check that the task's `AbortSignal` stops a running transfer.

## Consequences

- A Dag definition that writes to S3 adds a provider package to its dependencies. One that doesn't pays nothing.
