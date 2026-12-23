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

Proposed. The library and the packaging option wait for the spike in core ADR-0031.

## Context

Core ADR-0031 defines the path value, its XCom shape, the filesystem interface and the two packaging options. This
ADR records the TypeScript spelling.

## Decision

1. `ObjectStoragePath`, `FileSystem`, `StorageBackend` and `registerStorageBackend` are exported from
   `@apache-airflow/ts-sdk`. I/O methods return promises and stream with web streams. A path reads connections
   through `getClient()`, so its methods take no client argument.
2. On the first I/O call for a scheme, the SDK uses a backend registered with `registerStorageBackend`. If there is
   none, it loads the package of the chosen option with `await import()`: `@apache-airflow/ts-sdk-storage` for
   option A, or the provider named in ADR-0026 metadata for option B.
3. `toJSON()` writes the Python envelope, so a returned path is pushed as one. The runtime decodes envelopes in XCom
   pulls and argument bindings.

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
  copy(dst: ObjectStoragePath): Promise<void>;
  move(dst: ObjectStoragePath): Promise<void>;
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
  copy(src: string, dst: string): Promise<void>;
  move(src: string, dst: string): Promise<void>;
}

/** Serves one storage service; `schemes` lists its aliases, such as s3, s3a and s3n. */
export interface StorageBackend {
  readonly schemes: readonly string[];
  getFs(connId: string | null, storageOptions: Readonly<Record<string, unknown>>): Promise<FileSystem>;
}

export function registerStorageBackend(backend: StorageBackend): void;

export class NoStorageBackendError extends Error {
  readonly scheme: string;
}
```

## Example

```ts
import { Dag, ObjectStoragePath } from "@apache-airflow/ts-sdk";

const base = new ObjectStoragePath("s3://aws_default@airflow-tutorial-data/");

export const dag = new Dag("air_quality", { schedule: "@daily", queue: "typescript" });

dag.task("get_air_quality_data", async (): Promise<ObjectStoragePath> => {
  const path = base.join("air_quality.json");
  await base.mkdir({ existOk: true });
  await path.writeText(JSON.stringify(await fetchRows()));
  return path; // pushed as the Python ObjectStoragePath envelope
});
```

With no backend for `s3`, `writeText` throws `NoStorageBackendError`, which names the package to install.

## Options

Option A, `@apache-airflow/ts-sdk-storage`: one generic backend per OpenDAL service. A service lists the connection
`extra` keys it maps in `extraFields`. `openDalBackend` throws an error that names any other key or any storage option,
as core ADR-0031 requires.

```ts
import type { ConnectionResult, StorageBackend } from "@apache-airflow/ts-sdk";

/** Maps Airflow connections to one OpenDAL service. */
export interface OpenDalService {
  readonly schemes: readonly string[];
  /** OpenDAL scheme, such as "s3", "gcs" or "azdls". */
  readonly service: string;
  readonly connTypes: readonly string[];
  /** The connection `extra` keys that `config` maps. */
  readonly extraFields: readonly string[];
  config(conn: ConnectionResult | null, container: string): Record<string, string>;
}

export function openDalBackend(service: OpenDalService): StorageBackend;
```

```ts
import type { OpenDalService } from "@apache-airflow/ts-sdk-storage";

export const s3: OpenDalService = {
  schemes: ["s3", "s3a", "s3n"],
  service: "s3",
  connTypes: ["aws"],
  extraFields: ["region_name"],
  config: (conn, container) => {
    const extra = JSON.parse(conn?.extra ?? "{}");
    return {
      bucket: container,
      region: extra.region_name ?? "",
      access_key_id: conn?.login ?? "",
      secret_access_key: conn?.password ?? "",
    };
  },
};
```

Option B, `@apache-airflow/providers-amazon`: a backend built on the provider's hook (ADR-0011) and
`@aws-sdk/client-s3`.

```ts
import type { StorageBackend } from "@apache-airflow/ts-sdk";
import { S3Hook } from "@apache-airflow/providers-amazon/hooks/s3";

export const s3Backend: StorageBackend = {
  schemes: ["s3", "s3a", "s3n"],
  async getFs(connId, storageOptions) {
    const client = await new S3Hook(connId ?? undefined).getConn();
    return new S3FileSystem(client, storageOptions);
  },
};
```

## Spike

- Build both options for `s3`, `gcs` and `abfs`. The `opendal` package for `linux-x64-gnu` is about 95 MB unpacked.
- Check that the task's `AbortSignal` stops a running transfer.
- Check that `airflow-ts-pack` keeps the dynamic import of the storage or provider package.

## Consequences

- A Dag definition that writes to S3 adds one package to its dependencies. One that doesn't pays nothing.
