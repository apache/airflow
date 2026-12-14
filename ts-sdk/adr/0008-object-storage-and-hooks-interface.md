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

# ADR-0008: TypeScript Object Storage and Hooks Interface

## Status

Proposed. The storage library, the metadata format and the package layout wait for the spike in
[ADR-0023](../../airflow-core/adr/lang-sdk/0023-object-storage-across-lang-sdks.md) and
[ADR-0024](../../airflow-core/adr/lang-sdk/0024-hooks-operators-and-provider-packages-across-lang-sdks.md).

## Context

ADR-0023 defines the path value, its XCom shape and the filesystem interface. ADR-0024 defines hooks, the operator
lifecycle and provider metadata. This ADR records the TypeScript spelling.

## Decision

1. `ObjectStoragePath` is exported from `@apache-airflow/ts-sdk`. Its I/O methods return promises and stream with
   web streams (`ReadableStream`, `WritableStream`).
2. `Hook<TClient>` is an abstract class. `getConn()` returns the client, using the Python hook name, because
   `getClient()` already returns the Airflow client. The hook reads its connection through `getClient()`.
3. A storage backend exports `schemes` and `getFs(connId, storageOptions)`, as a Python fs module does.
4. Provider packages are npm packages that list `@apache-airflow/ts-sdk` as a peer dependency, so the runtime and
   every provider share one copy of the SDK. The runtime loads them with `await import()` on first use.
5. Operator lifecycle methods are optional fields of `defineProviderOperator`: `preExecute`, `postExecute` and
   `onKill`. `execute` gets an `AbortSignal` that fires before `onKill` runs.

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
  readonly container: string;
  readonly key: string;
  join(...parts: string[]): ObjectStoragePath;
  exists(): Promise<boolean>;
  stat(): Promise<FileInfo>;
  iterdir(): AsyncIterable<ObjectStoragePath>;
  readBytes(): Promise<Uint8Array>;
  writeBytes(data: Uint8Array): Promise<void>;
  readText(): Promise<string>;
  writeText(text: string): Promise<void>;
  openRead(): Promise<ReadableStream<Uint8Array>>;
  openWrite(): Promise<WritableStream<Uint8Array>>;
  mkdir(options?: { existOk?: boolean }): Promise<void>;
  unlink(): Promise<void>;
  copy(dst: ObjectStoragePath): Promise<void>;
  move(dst: ObjectStoragePath): Promise<void>;
}

export abstract class Hook<TClient> {
  static readonly connTypes: readonly string[];
  constructor(connId?: string);
  protected getConnection(): Promise<ConnectionResult>;
  abstract getConn(): Promise<TClient>;
}

export interface StorageBackend {
  readonly schemes: readonly string[];
  getFs(connId: string | null, storageOptions: Record<string, unknown>): Promise<FileSystem>;
}
```

`FileSystem` holds the operations listed in ADR-0023, decision 3.

## Spike

- Compare `opendal` with the cloud SDKs for `s3`, `gcs` and `abfs`. Measure install size for one platform.
  The `opendal` package for `linux-x64-gnu` is about 95 MB unpacked.
- Metadata candidate: an `airflow` field in `package.json`, read from the bundle and from `node_modules_path`:

  ```json
  {"airflow": {"provider": "amazon",
               "hooks": {"aws": "./hooks/s3.js#S3Hook"},
               "storage": {"s3": "./fs/s3.js"}}}
  ```

- Check that a bundle built with `airflow-ts-pack` keeps a provider's dynamic imports.

## Consequences

- A Dag definition that writes to S3 adds a provider package to its own dependencies. A Dag definition that doesn't
  pays nothing.
- The cost of native binaries, if OpenDAL is chosen, falls only on users who install that provider.
