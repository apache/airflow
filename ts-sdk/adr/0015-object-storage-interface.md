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

Proposed. The library behind each backend waits for the spike in core ADR-0031.

## Context

Core ADR-0031 defines the path value, its XCom shape, the filesystem interface and how a provider plugs in a backend.
This ADR records the TypeScript spelling.

## Decision

1. `ObjectStoragePath`, `FileSystem` and `StorageBackend` are exported from `@apache-airflow/ts-sdk`. I/O methods return
   promises and stream with web streams. A path reads connections through `getClient()`, so its methods take no client
   argument.
2. A provider lists its backends by scheme in the `storage` map of `registerProvider()` (TS ADR-0011). The SDK loads a
   backend on the first I/O call for its scheme.
3. `toJSON()` writes the Python envelope, so a returned path is pushed as one. The runtime decodes envelopes in XCom
   pulls and argument bindings.
4. The stream of `openWrite()` publishes the object on `close()` and drops it on `abort()`. The SDK aborts it when
   `getContext().signal` aborts, and `close()` then rejects.

## Signature

```ts
export interface ObjectStoragePathOptions {
  connId?: string;
  storageOptions?: Record<string, unknown>;
}

export interface ObjectStoragePathEnvelope {
  __classname__: "airflow.sdk.io.path.ObjectStoragePath";
  __version__: 1;
  __data__: { path: string; conn_id: string | null; kwargs: Record<string, unknown> };
}

export class ObjectStoragePath {
  constructor(url: string, options?: ObjectStoragePathOptions);
  readonly protocol: string;
  readonly connId: string | null;
  readonly container: string;
  readonly key: string;
  readonly storageOptions: Readonly<Record<string, unknown>>;
  get name(): string;
  get parent(): ObjectStoragePath;
  join(...parts: string[]): ObjectStoragePath;
  toString(): string;
  toJSON(): ObjectStoragePathEnvelope;
  static fromJSON(envelope: ObjectStoragePathEnvelope): ObjectStoragePath;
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
  unlink(options?: { recursive?: boolean }): Promise<void>;
  copy(dst: ObjectStoragePath, options?: { recursive?: boolean }): Promise<void>;
  move(dst: ObjectStoragePath, options?: { recursive?: boolean }): Promise<void>;
}

export interface FileInfo {
  readonly path: string;
  readonly size: number | null;
  readonly isDir: boolean;
  readonly lastModified: Date | null;
}

/** Paths are `container/key`, as in fsspec. */
export interface FileSystem {
  stat(path: string): Promise<FileInfo>;
  exists(path: string): Promise<boolean>;
  list(path: string): AsyncIterable<FileInfo>;
  openRead(path: string): Promise<ReadableStream<Uint8Array>>;
  openWrite(path: string): Promise<WritableStream<Uint8Array>>;
  delete(path: string, options?: { recursive?: boolean }): Promise<void>;
  mkdir(path: string, options?: { existOk?: boolean }): Promise<void>;
  copy(src: string, dst: string, options?: { recursive?: boolean }): Promise<void>;
  move(src: string, dst: string, options?: { recursive?: boolean }): Promise<void>;
}

/** Serves one storage service. A provider registers it under each scheme, such as s3, s3a and s3n. */
export interface StorageBackend {
  getFs(connId: string | null, storageOptions: Readonly<Record<string, unknown>>): Promise<FileSystem>;
}

export class NoStorageBackendError extends Error {
  readonly scheme: string;
}
```

## Example

```ts
import { Dag, ObjectStoragePath } from "@apache-airflow/ts-sdk";
import "@apache-airflow/providers-amazon"; // registers the s3 backend

const base = new ObjectStoragePath("s3://aws_default@airflow-tutorial-data/");

export const dag = new Dag("air_quality", { schedule: "@daily", queue: "typescript" });

dag.task("get_air_quality_data", async (): Promise<ObjectStoragePath> => {
  const path = base.join("air_quality.json");
  await base.mkdir({ existOk: true });
  await path.writeText(JSON.stringify(await fetchRows()));
  return path; // pushed as the Python ObjectStoragePath envelope
});
```

The Dag definition imports `@apache-airflow/providers-amazon` once, which registers the backend. Without it, `writeText`
throws `NoStorageBackendError`, which names the package to install.

## Storage backend

`@apache-airflow/providers-amazon` builds its backend on the provider's hook (TS ADR-0011) and `@aws-sdk/client-s3`:

```ts
// storage/s3.ts
import type { StorageBackend } from "@apache-airflow/ts-sdk";
import { S3Hook } from "../hooks/s3.js";
import { S3FileSystem } from "./s3-file-system.js";

export const s3Backend: StorageBackend = {
  async getFs(connId, storageOptions) {
    const client = await new S3Hook(connId ?? undefined).getConn();
    return new S3FileSystem(client, storageOptions);
  },
};
```

```ts
// index.ts
import { registerProvider } from "@apache-airflow/ts-sdk";

const s3 = () => import("./storage/s3.js").then((m) => m.s3Backend);

registerProvider({ provider: "ts.amazon", storage: { s3, s3a: s3, s3n: s3 } });
```

A backend on OpenDAL returns the filesystem of the optional adapter package, `@apache-airflow/ts-sdk-opendal`. It asks
its hook for the region, endpoint and credentials, and passes them as OpenDAL config:

```ts
import type { FileSystem } from "@apache-airflow/ts-sdk";

/** `service` is the OpenDAL scheme, such as "s3" or "azdls". `config` returns the service's config for a container. */
export function openDalFileSystem(service: string, config: (container: string) => Record<string, string>): FileSystem;
```

## Spike

- Build the `s3`, `gcs` and `abfs` backends on both libraries. The `opendal` package for `linux-x64-gnu` is about 95 MB
  unpacked.
- Check that the task's `AbortSignal` stops a running transfer.
- Check that `airflow-ts-pack` keeps the provider's lazy `import()` of its backend.

## Consequences

- A Dag definition that writes to S3 adds one package to its dependencies. One that doesn't pays nothing.
