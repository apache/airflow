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


# ADR-0009: Setup and Teardown, Java Authoring Interface

## Status

Proposed.

## Context

What setup and teardown tasks are, and what every SDK writes for them, is in
[`airflow-core/adr/lang-sdk/0023`](../../airflow-core/adr/lang-sdk/0023-setup-and-teardown-across-lang-sdks.md).
This ADR records the Java spelling, on both surfaces [ADR-0002](0002-native-dag-interface.md)
defines.

## Decision

1. **`@Airflow.Setup` and `@Airflow.Teardown` stand where `@Airflow.Task` does** and take the same
   attributes, except that `@Airflow.Teardown` has `onFailureFailDagrun` in place of `triggerRule`.
2. **On the interface surface, `dag.setup(id, definition)` and `dag.teardown(id, definition)`** stand
   where `dag.task(id, definition)` does, on `DagDef` and `TaskGroupRef`. An overload of `teardown`
   takes `onFailureFailDagrun`.
3. **Pairing uses the edges that already exist.** A teardown bound to a setup's result in
   `depends()`, or ordered `after` it, is paired with it.

## Example

```java
@Airflow.Dag(id = "java_cluster_job", schedule = "@daily")
public class ClusterJob {

  @Airflow.Setup(id = "create_cluster")
  public String createCluster() { return Clusters.start(); }

  @Airflow.Task(id = "run_query")
  public void runQuery(String clusterId) { Clusters.query(clusterId); }

  @Airflow.Teardown(id = "delete_cluster", onFailureFailDagrun = true)
  public void deleteCluster(String clusterId) { Clusters.stop(clusterId); }

  @Airflow.Deps
  static class Wiring implements ClusterJobDeps {
    void depends() {
      var clusterId = createCluster();
      var queried = runQuery(clusterId);
      deleteCluster(clusterId).after(queried);
    }
  }
}
```

This is Python's `create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)`.
`deleteCluster` is bound to `createCluster`'s result, which pairs them, and `after(queried)` puts
the query between them.

## Consequences

- `is_setup`, `is_teardown` and `on_failure_fail_dagrun` stay in `excludedTaskKeys` in
  `build.gradle.kts`, and the serializer writes them from the annotation or the builder method.
- The processor generates `@Airflow.Setup` and `@Airflow.Teardown` next to `@Airflow.Task`, and the
  group leaf lookup skips teardowns.
