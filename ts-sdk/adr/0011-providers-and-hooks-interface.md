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


# ADR-0011: TypeScript Providers and Hooks Interface

## Status

Proposed. It records the TypeScript spelling of core ADR-0025.

## Decision

1. `Hook<TClient>` and `registerProvider()` are exported from `@apache-airflow/ts-sdk`. `getConn()` keeps the Python
   hook name, because `getClient()` already returns the Airflow client.
2. A provider is the npm package `@apache-airflow/providers-ts-<name>`, with `@apache-airflow/ts-sdk` as a peer
   dependency. Its entry module (`.`) calls `registerProvider()` and imports nothing else eagerly. Its
   `package.json` has an `airflow` field, so the provider runner knows to import that entry.
3. The registry is internal to the runtime.

## Signature

```ts
/** Turns an Airflow connection into a client. Build one inside a task. */
export abstract class Hook<TClient> {
  /** The Python `conn_type` values this hook accepts. */
  static readonly connTypes: readonly string[];
  readonly connId: string;
  protected constructor(connId: string);
  /** Reads the connection through `getClient()`, once per hook. */
  protected getConnection(): Promise<ConnectionResult>;
  /** Returns the library client, as Python's `get_conn()` does. */
  abstract getConn(): Promise<TClient>;
}

export type HookClass = (new (connId?: string) => Hook<unknown>) & { readonly connTypes: readonly string[] };

/** What a provider registers when its entry module is imported. Each value loads its module on first use. */
export interface ProviderInfo {
  /** The provider ID, such as "ts.amazon". */
  readonly provider: string;
  /** The Python wrapper distribution, when the provider has one. */
  readonly pythonPackage?: string;
  /** Keyed by the Python class path of the operator (ADR-0026). */
  readonly operators?: Readonly<Record<string, () => Promise<unknown>>>;
  /** Keyed by `conn_type`. */
  readonly hooks?: Readonly<Record<string, () => Promise<HookClass>>>;
  /** Keyed by URL scheme (ADR-0030). */
  readonly storage?: Readonly<Record<string, () => Promise<unknown>>>;
}

export function registerProvider(info: ProviderInfo): void;
```

Internal to the runtime:

```ts
/** Internal to the runtime; the role of Python's ProvidersManager. */
export interface ProviderRegistry {
  /** Every registered provider. Loads no provider module. */
  list(): readonly ProviderInfo[];
  /** Each lookup loads the module on first use, and throws an error naming the package when nothing matches. */
  operator(classpath: string): Promise<unknown>;
  hook(connType: string): Promise<HookClass>;
  storageBackend(scheme: string): Promise<unknown>;
}

/** Imports the entry of every package in `nodeModules` whose package.json has an `airflow` field. */
export function loadProviderRegistry(nodeModules: readonly string[]): Promise<ProviderRegistry>;
```

## Example

The provider's hook and entry module:

```ts
// @apache-airflow/providers-ts-amazon, hooks/s3.ts
import { Hook } from "@apache-airflow/ts-sdk";
import { S3Client } from "@aws-sdk/client-s3";

export class S3Hook extends Hook<S3Client> {
  static override readonly connTypes = ["aws"];

  constructor(connId = "aws_default") {
    super(connId);
  }

  async getConn(): Promise<S3Client> {
    const conn = await this.getConnection();
    const extra = JSON.parse(conn.extra ?? "{}") as { region_name?: string };
    return new S3Client({
      region: extra.region_name,
      credentials: { accessKeyId: conn.login ?? "", secretAccessKey: conn.password ?? "" },
    });
  }
}
```

```ts
// @apache-airflow/providers-ts-amazon, index.ts
import { registerProvider } from "@apache-airflow/ts-sdk";

registerProvider({
  provider: "ts.amazon",
  pythonPackage: "apache-airflow-providers-ts-amazon",
  hooks: { aws: async () => (await import("./hooks/s3.js")).S3Hook },
});
```

A Dag definition installs it with `npm install @apache-airflow/providers-ts-amazon` and imports what it uses. It
imports the entry module too only when the runtime has to find something by name, such as a storage backend.
`airflow-ts-pack` builds it into the bundle, so workers need nothing more:

```ts
import { Dag } from "@apache-airflow/ts-sdk";
import { S3Hook } from "@apache-airflow/providers-ts-amazon/hooks/s3";
import { ListObjectsV2Command } from "@aws-sdk/client-s3";

export const dag = new Dag("s3_report", { schedule: "@daily" });

dag.task("count_reports", async () => {
  const s3 = await new S3Hook().getConn();
  const out = await s3.send(new ListObjectsV2Command({ Bucket: "reports", Prefix: "daily/" }));
  return out.KeyCount ?? 0;
});
```

For Python Dags and other SDKs, the worker image installs the SDK and the provider into one directory, and the
coordinator's `node_modules_path` names it:

```bash
npm install --prefix /opt/airflow/ts @apache-airflow/ts-sdk @apache-airflow/providers-ts-amazon
```

```json
{"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
        "kwargs": {"node_modules_path": "/opt/airflow/ts/node_modules"}}}
```

## Consequences

- A provider's entry module must stay small, because the provider runner imports every entry when it starts.
- A provider must not set `"sideEffects": false` in `package.json`, or a bundler can drop its `registerProvider()`
  call.
