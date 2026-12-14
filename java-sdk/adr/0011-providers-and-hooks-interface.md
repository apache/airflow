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


# ADR-0011: Java Providers and Hooks Interface

## Status

Proposed. The metadata format waits for the spike in [ADR-0025](../../airflow-core/adr/lang-sdk/0025-providers-and-hooks-across-lang-sdks.md).

## Context

ADR-0025 defines hooks, provider metadata and where each provider is installed. This ADR records the Java
spelling.

## Decision

1. `Hook<C>` is an abstract class. `getConnection()` reads the connection once per task through the `Client` that
   the SDK injects into the task. `getConn()` returns the library client.
2. A provider is a Maven artifact, such as `org.apache.airflow:airflow-provider-amazon`, with the SDK as a
   `provided` dependency.
3. The runtime finds operators and hooks with `ServiceLoader`, from the bundle jar or from a provider directory
   under `java_providers_path`, and instantiates them on first use.

## Example

```java
public final class S3Hook extends Hook<S3Client> {
  public S3Hook(Client client) {
    super(client, "aws_default", Set.of("aws"));
  }

  @Override
  public S3Client getConn() {
    var conn = getConnection();
    return S3Client.builder()
        .credentialsProvider(StaticCredentialsProvider.create(
            AwsBasicCredentials.create(conn.login, conn.password)))
        .build();
  }
}
```

A task that takes a `Client` parameter calls `new S3Hook(client).getConn()`.

## Spike

- Metadata candidate: a `ServiceLoader` service plus a resource file listing class paths, so the runtime reads it
  without loading provider classes.
- Check isolation: run two providers that need different AWS SDK versions in one runtime, each with its own
  classloader.

## Consequences

- A Dag definition adds a provider artifact to its build. Otherwise nothing changes.
