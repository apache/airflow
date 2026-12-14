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

Proposed. The metadata format waits for the spike in [ADR-0025](../../airflow-core/adr/lang-sdk/0025-providers-and-hooks-across-lang-sdks.md).

## Context

ADR-0025 defines hooks, provider metadata and where each provider is installed. This ADR records the TypeScript
spelling.

## Decision

1. `Hook<TClient>` is an abstract class exported from `@apache-airflow/ts-sdk`. `getConn()` returns the client,
   using the Python hook name, because `getClient()` already returns the Airflow client. `getConnection()` reads
   the connection through `getClient()`.
2. A provider is an npm package, such as `@apache-airflow/providers-amazon`, with `@apache-airflow/ts-sdk` as a peer
   dependency.
3. The runtime loads a provider module with `await import()` on first use, from the bundle or from
   `node_modules_path`.

## Example

```ts
import { Hook } from "@apache-airflow/ts-sdk";
import { S3Client } from "@aws-sdk/client-s3";

export class S3Hook extends Hook<S3Client> {
  static readonly connTypes = ["aws"];

  constructor(connId = "aws_default") {
    super(connId);
  }

  async getConn(): Promise<S3Client> {
    const conn = await this.getConnection();
    const extra = JSON.parse(conn.extra ?? "{}");
    return new S3Client({
      region: extra.region_name,
      credentials: { accessKeyId: conn.login ?? "", secretAccessKey: conn.password ?? "" },
    });
  }
}
```

A task builds the hook and calls `await new S3Hook().getConn()`.

## Spike

- Metadata candidate: an `airflow` field in `package.json`:

  ```json
  {"airflow": {"provider": "amazon",
               "operators": {"airflow.providers.amazon.operators.s3.S3CreateObjectOperator": "./operators/s3.js#S3CreateObjectOperator"},
               "hooks": {"aws": "./hooks/s3.js#S3Hook"}}}
  ```

- Check that a bundle built with `airflow-ts-pack` keeps a provider's dynamic imports.
- Check that two providers that need different versions of one library resolve correctly in one `node_modules`.

## Consequences

- A Dag definition that uses a provider adds it to its own dependencies. One that doesn't installs nothing extra.
