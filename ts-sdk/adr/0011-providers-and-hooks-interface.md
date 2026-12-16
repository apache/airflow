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

Proposed. It records the TypeScript spelling of core ADR-0026.

## Decision

1. `Hook<TClient>`, `registerProvider()` and `defineProviderOperator()` are exported from `@apache-airflow/ts-sdk`.
   `getConn()` keeps the Python hook name, because `getClient()` already returns the Airflow client.
2. A provider is the npm package `@apache-airflow/providers-<name>`, with `@apache-airflow/ts-sdk` as a peer
   dependency. Its entry module (`.`) calls `registerProvider()` and imports nothing else eagerly. Its
   `package.json` has an `airflow` field, so the provider runner knows to import that entry.
3. `defineProviderOperator(meta, OperatorClass)` declares an operator under its Python class path, and returns the
   function a Dag calls to add it as a task. The class extends `BaseOperator` (TS ADR-0012). Without a class, the
   result binds an operator that Python or another SDK implements (core ADR-0025).
4. The provider runner is a second `bin` of `@apache-airflow/ts-sdk`, `airflow-ts-provider-runner`, next to
   `airflow-ts-pack`. The Node coordinator starts it, in place of a bundle, for a task that no bundle declares, such as
   a Python Dag's task.
5. `airflow-ts-provider-spec`, a third `bin` of the SDK, writes a provider's operator spec (core ADR-0026). It reads
   each `defineProviderOperator` call's `TArgs` with the TypeScript compiler, because the types are gone at run time.
6. The registry is internal to the runtime.
7. `useOperator(classpath, kwargs)` is the untyped escape hatch of core ADR-0025, exported from the package root,
   because the class path can name an operator implemented in any language. `kwargs` takes the Python argument names.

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

export interface ProviderOperatorMeta<TArgs extends object> {
  /** The Python module and class name of the operator's class path. */
  readonly module: string;
  readonly className: string;
  /** The Python argument name of each TypeScript argument. */
  readonly params: { readonly [K in keyof TArgs]-?: { readonly name: string; readonly required?: boolean } };
  /** Python names of the arguments that Airflow renders. */
  readonly templateFields?: readonly string[];
  readonly isSensor?: boolean;
}

/** Called in a Dag with the task's inputs. `dag.task(taskId, operatorTask)` adds it. */
export type ProviderOperator<TArgs extends object, TResult> = (args: TaskInputs<TArgs>) => OperatorTask<TResult>;

export function defineProviderOperator<TArgs extends object, TResult = unknown>(
  meta: ProviderOperatorMeta<TArgs>,
  operator?: new () => BaseOperator<TArgs, TResult>,
): ProviderOperator<TArgs, TResult>;

export type HookClass = (new (connId?: string) => Hook<unknown>) & { readonly connTypes: readonly string[] };

/** What a provider registers when its entry module is imported. Each value loads its module on first use. */
export interface ProviderInfo {
  /** The provider ID, such as "ts.amazon". */
  readonly provider: string;
  /** The Python wrapper distribution, when the provider has one. */
  readonly pythonPackage?: string;
  /** Keyed by the Python class path of the operator. */
  readonly operators?: Readonly<Record<string, () => Promise<ProviderOperator<never, unknown>>>>;
  /** Keyed by `conn_type`. */
  readonly hooks?: Readonly<Record<string, () => Promise<HookClass>>>;
  /** Keyed by URL scheme (core ADR-0031). */
  readonly storage?: Readonly<Record<string, () => Promise<unknown>>>;
}

export function registerProvider(info: ProviderInfo): void;
```

```ts
/** Adds any operator by its Python class path. The arguments take their Python names and are not checked. */
export function useOperator<TResult = unknown>(
  classpath: string,
  kwargs?: TaskInputs<Record<string, unknown>>,
): OperatorTask<TResult>;
```

```ts
import { useOperator } from "@apache-airflow/ts-sdk";

dag.task(
  "write_report",
  useOperator("airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator", {
    s3_bucket: "reports",
    s3_key: "runs/{{ run_id }}.json",
    data: report,
  }),
);
```

Internal to the runtime:

```ts
/** Internal to the runtime; the role of Python's ProvidersManager. */
export interface ProviderRegistry {
  /** Every registered provider. Loads no provider module. */
  list(): readonly ProviderInfo[];
  /** Each lookup loads the module on first use, and throws an error naming the package when nothing matches. */
  operator(classpath: string): Promise<ProviderOperator<never, unknown>>;
  hook(connType: string): Promise<HookClass>;
  storageBackend(scheme: string): Promise<unknown>;
}

/** Imports the entry of every package in `nodeModules` whose package.json has an `airflow` field. */
export function loadProviderRegistry(nodeModules: readonly string[]): Promise<ProviderRegistry>;
```

## Example

The provider's hook, operator and entry module:

```ts
// @apache-airflow/providers-amazon, hooks/s3.ts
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
// @apache-airflow/providers-amazon, operators/s3.ts
import { BaseOperator, defineProviderOperator } from "@apache-airflow/ts-sdk";
import { ListObjectsV2Command } from "@aws-sdk/client-s3";
import { S3Hook } from "../hooks/s3.js";

export interface S3ListOperatorArgs {
  readonly bucket: string;
  readonly prefix?: string;
  readonly awsConnId?: string;
}

class S3List extends BaseOperator<S3ListOperatorArgs, string[]> {
  async execute({ bucket, prefix, awsConnId }: S3ListOperatorArgs): Promise<string[]> {
    const s3 = await new S3Hook(awsConnId).getConn();
    const out = await s3.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: prefix }));
    return (out.Contents ?? []).map((object) => object.Key ?? "");
  }
}

export const S3ListOperator = defineProviderOperator<S3ListOperatorArgs, string[]>(
  {
    module: "airflow.providers.ts.amazon.operators.s3",
    className: "S3ListOperator",
    params: {
      bucket: { name: "bucket", required: true },
      prefix: { name: "prefix" },
      awsConnId: { name: "aws_conn_id" },
    },
    templateFields: ["bucket", "prefix"],
  },
  S3List,
);
```

```ts
// @apache-airflow/providers-amazon, index.ts
import { registerProvider } from "@apache-airflow/ts-sdk";

registerProvider({
  provider: "ts.amazon",
  pythonPackage: "apache-airflow-providers-ts-amazon",
  operators: {
    "airflow.providers.ts.amazon.operators.s3.S3ListOperator": async () =>
      (await import("./operators/s3.js")).S3ListOperator,
  },
  hooks: { aws: async () => (await import("./hooks/s3.js")).S3Hook },
});
```

A Dag definition installs it with `npm install @apache-airflow/providers-amazon` and imports what it uses. It
imports the entry module too only when the runtime has to find something by name, such as a storage backend.
`airflow-ts-pack` builds it into the bundle, so workers need nothing more:

```ts
import { Dag } from "@apache-airflow/ts-sdk";
import { S3Hook } from "@apache-airflow/providers-amazon/hooks/s3";
import { S3ListOperator } from "@apache-airflow/providers-amazon/operators/s3";
import { ListObjectsV2Command } from "@aws-sdk/client-s3";

export const dag = new Dag("s3_report", { schedule: "@daily" });

dag.task("list_reports", S3ListOperator({ bucket: "reports", prefix: "daily/{{ ds }}/" }))();

dag.task("count_reports", async () => {
  const s3 = await new S3Hook().getConn();
  const out = await s3.send(new ListObjectsV2Command({ Bucket: "reports", Prefix: "daily/" }));
  return out.KeyCount ?? 0;
});
```

## Provider runner

For Python Dags and other SDKs, the worker image installs the SDK and the provider into one directory, and the
coordinator's `node_modules_path` names it:

```bash
npm install --prefix /opt/airflow/ts @apache-airflow/ts-sdk @apache-airflow/providers-amazon
```

```json
{"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
        "kwargs": {"node_modules_path": "/opt/airflow/ts/node_modules"}}}
```

```
Node coordinator     no bundle declares the task
  node_modules/.bin/airflow-ts-provider-runner
    import the entry of each package with an "airflow" field   registerProvider() fills the registry
    look up TIRunContext.provider_operator's class path         import() loads only that operator's module
    new OperatorClass(), then run it as TS ADR-0012 describes
```

The provider imports `@apache-airflow/ts-sdk` from the same `node_modules`, so it shares the runner's copy of the SDK.

## Consequences

- A provider's entry module must stay small, because the provider runner imports every entry when it starts.
- A provider must not set `"sideEffects": false` in `package.json`, or a bundler can drop its `registerProvider()`
  call.
