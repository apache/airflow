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
3. `defineProviderOperator(meta, OperatorClass)` declares an operator under its Python class path, and returns a
   `ProviderOperator`. It is an `Operator<TArgs, TResult>` value, as `triggerDagRun(spec)` returns one, and a Dag adds
   it with `dag.task(taskId, operator, inputs, options)`. The class extends `BaseOperator` (TS ADR-0012). Without a
   class, the result binds an operator that Python or another SDK implements (core ADR-0025).
4. The provider runner is a second `bin` of `@apache-airflow/ts-sdk`, `airflow-ts-provider-runner`, next to
   `airflow-ts-pack`. The Node coordinator starts it, in place of looking for a bundle, when the run context has
   `provider_operator`, such as for a Python Dag's task.
5. `airflow-ts-provider-spec`, a third `bin` of the SDK, writes a provider's operator spec (core ADR-0026). It reads
   each `defineProviderOperator` call's `TArgs` with the TypeScript compiler, because the types are gone at run time.
6. The registry is internal to the runtime.
7. `useOperator(classpath)` is the untyped escape hatch of core ADR-0025, exported from the package root, because the
   class path can name an operator implemented in any language. Its inputs take the Python argument names.
8. A provider operator takes `OperatorInputs<TArgs>` as its inputs, not `TaskInputs<TArgs>`, which rejects a `Date`, a
   `Record<string, unknown>` and a `Duration`. `Dag.task` and `TaskGroupRef.task` get one overload for it. A
   `Duration` is for a `timedelta` argument, because a plain number reaches a `timedelta | int` argument as an integer.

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
  readonly params: { readonly [K in keyof TArgs & string]: { readonly name: string; readonly required?: boolean } };
  /** Python names of the arguments that Airflow renders. */
  readonly templateFields?: readonly string[];
  readonly isSensor?: boolean;
}

/** A time span, sent as a `timedelta`. A plain `number` reaches the operator as an integer. */
export class Duration {
  static seconds(value: number): Duration;
  readonly totalSeconds: number;
}

/** What a Dag gives a provider operator for each argument: a value of its type, or another task's result. */
export type OperatorInputs<TArgs extends object> = { readonly [K in keyof TArgs]: TaskRef | TArgs[K] };

/** An operator that `dag.task(taskId, operator, inputs, options?)` adds as a task. */
export interface ProviderOperator<TArgs extends object, TResult> extends Operator<TArgs, TResult> {
  readonly meta: ProviderOperatorMeta<TArgs>;
}

export function defineProviderOperator<TArgs extends object, TResult = unknown>(
  meta: ProviderOperatorMeta<TArgs>,
  operator?: new () => BaseOperator<TArgs, TResult>,
): ProviderOperator<TArgs, TResult>;

export type HookClass = (new (connId?: string) => Hook<unknown>) & { readonly connTypes: readonly string[] };

/** What a provider registers when its entry module is imported. Each value loads its module on first use. */
export interface ProviderInfo {
  /** The provider ID, such as "ts.playwright". */
  readonly provider: string;
  /** The Python binding distribution, when the provider has one. */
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
/** `Dag.task` and `TaskGroupRef.task` get one more overload. */
interface Dag {
  task<TArgs extends object, TResult>(
    taskId: string,
    operator: ProviderOperator<TArgs, TResult>,
    inputs: OperatorInputs<TArgs>,
    options?: TaskOptions,
  ): TaskRef<TResult>;
}
```

```ts
/** A `useOperator` input: a JSON value, a datetime, a duration, or another task's result as the whole argument. */
export type OperatorArg = JsonValue | Date | Duration | TaskRef;

/** Adds any operator by its Python class path. Its inputs take the Python argument names and are not checked. */
export function useOperator<TResult = unknown>(
  classpath: string,
): ProviderOperator<Record<string, OperatorArg>, TResult>;
```

```ts
import { useOperator } from "@apache-airflow/ts-sdk";

dag.task("write_report", useOperator("airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator"), {
  s3_bucket: "reports",
  s3_key: "runs/{{ run_id }}.json",
  data: report,
});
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

The provider's hook, operator and entry module. The hook reads a `playwright` connection, which the provider's Python
binding declares (core ADR-0026):

```ts
// @apache-airflow/providers-playwright, hooks/playwright.ts
import { Hook } from "@apache-airflow/ts-sdk";
import { chromium, type BrowserContext } from "playwright";

export class PlaywrightHook extends Hook<BrowserContext> {
  static override readonly connTypes = ["playwright"];

  constructor(connId = "playwright_default") {
    super(connId);
  }

  /** A new browser context on the connection's site. Close its browser when done. */
  async getConn(): Promise<BrowserContext> {
    const conn = await this.getConnection();
    const browser = await chromium.launch();
    return browser.newContext({
      baseURL: `${conn.schema ?? "https"}://${conn.host ?? ""}`,
      httpCredentials: conn.login ? { username: conn.login, password: conn.password ?? "" } : undefined,
    });
  }
}
```

```ts
// @apache-airflow/providers-playwright, operators/test.ts
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { BaseOperator, defineProviderOperator } from "@apache-airflow/ts-sdk";

export interface PlaywrightTestOperatorArgs {
  readonly testDir: string;
  readonly grep?: string;
  /** Passed to the suite as `PLAYWRIGHT_BASE_URL`. */
  readonly baseUrl?: string;
}

export interface PlaywrightTestSummary {
  readonly passed: number;
  readonly flaky: number;
}

class PlaywrightTest extends BaseOperator<PlaywrightTestOperatorArgs, PlaywrightTestSummary> {
  async execute({ testDir, grep, baseUrl }: PlaywrightTestOperatorArgs): Promise<PlaywrightTestSummary> {
    const args = ["playwright", "test", testDir, "--reporter=json", ...(grep ? ["--grep", grep] : [])];
    const env = { ...process.env, ...(baseUrl ? { PLAYWRIGHT_BASE_URL: baseUrl } : {}) };
    // A failed test exits non-zero, which rejects and fails the task.
    const { stdout } = await promisify(execFile)("npx", args, { env });
    const { stats } = JSON.parse(stdout) as { stats: { expected: number; flaky: number } };
    return { passed: stats.expected, flaky: stats.flaky };
  }
}

export const PlaywrightTestOperator = defineProviderOperator<PlaywrightTestOperatorArgs, PlaywrightTestSummary>(
  {
    module: "airflow.providers.ts.playwright.operators.test",
    className: "PlaywrightTestOperator",
    params: {
      testDir: { name: "test_dir", required: true },
      grep: { name: "grep" },
      baseUrl: { name: "base_url" },
    },
    templateFields: ["test_dir", "grep", "base_url"],
  },
  PlaywrightTest,
);
```

```ts
// @apache-airflow/providers-playwright, index.ts
import { registerProvider } from "@apache-airflow/ts-sdk";

registerProvider({
  provider: "ts.playwright",
  pythonPackage: "apache-airflow-providers-ts-playwright",
  operators: {
    "airflow.providers.ts.playwright.operators.test.PlaywrightTestOperator": async () =>
      (await import("./operators/test.js")).PlaywrightTestOperator,
  },
  hooks: { playwright: async () => (await import("./hooks/playwright.js")).PlaywrightHook },
});
```

A Dag definition installs it with `npm install @apache-airflow/providers-playwright` and imports what it uses. It
imports the entry module too only when the runtime has to find something by name, such as a storage backend.
`airflow-ts-pack` builds it into the bundle, so workers need nothing more:

```ts
import { Dag } from "@apache-airflow/ts-sdk";
import { PlaywrightHook } from "@apache-airflow/providers-playwright/hooks/playwright";
import { PlaywrightTestOperator } from "@apache-airflow/providers-playwright/operators/test";

export const dag = new Dag("shop_checks", { schedule: "@hourly" });

dag.task("smoke_checkout", PlaywrightTestOperator, {
  testDir: "e2e",
  grep: "@checkout",
  baseUrl: "{{ var.value.shop_url }}",
});

dag.task("read_banner", async () => {
  const context = await new PlaywrightHook("shop").getConn();
  try {
    const page = await context.newPage();
    await page.goto("/");
    return await page.locator(".banner").innerText();
  } finally {
    await context.browser()?.close();
  }
});
```

## Provider runner

For Python Dags and other SDKs, the worker image installs the SDK and the provider into one directory, and the
coordinator's `node_modules_path` names it:

```bash
npm install --prefix /opt/airflow/ts @apache-airflow/ts-sdk @apache-airflow/providers-playwright
```

```json
{"ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator",
        "kwargs": {"node_modules_path": "/opt/airflow/ts/node_modules"}}}
```

```
Node coordinator     TIRunContext.provider_operator is set
  node_modules/.bin/airflow-ts-provider-runner
    import the entry of each package with an "airflow" field   registerProvider() fills the registry
    look up TIRunContext.provider_operator's class path         import() loads only that operator's module
    new OperatorClass(), then run it as TS ADR-0012 describes
```

The provider imports `@apache-airflow/ts-sdk` from the same `node_modules`, so it shares the runner's copy of the SDK.

## Consequences

- A provider's entry module must stay small, because the provider runner imports every entry when it starts.
- A provider must not set `"sideEffects": false` in `package.json`, or a bundler can drop its `registerProvider()`
  call. It can list only its entry module, as `"sideEffects": ["./index.js"]`.
- A Dag that imports a provider's entry module bundles every module its `import()` entries name. They still load
  lazily at run time, but the bundle holds them all.
