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

[`airflow-core/adr/lang-sdk/0023`](../../airflow-core/adr/lang-sdk/0023-setup-and-teardown-across-lang-sdks.md)
defines setup and teardown for every SDK. This ADR records the Java spelling, on both surfaces
[ADR-0002](0002-native-dag-interface.md) defines.

## Decision

1. **Annotation surface:** `@Airflow.Setup` and `@Airflow.Teardown` stand where `@Airflow.Task` does, inside a
   `@Airflow.TaskGroup` class too. They have the same attributes, as `@Airflow.If` and `@Airflow.Switch` do.
2. **Interface surface:** `setup(id, definition)` and `teardown(id, definition)` stand beside
   `task(id, definition)` on `DagDef` and `TaskGroupRef`.
3. **`on_failure_fail_dagrun` is an ordinary task option.** Every task annotation gets `onFailureFailDagrun`, and
   `TaskRef.config("on_failure_fail_dagrun", true)` is accepted. The processor rejects it on a task that is not a
   teardown at compile time, and `config` throws `IllegalArgumentException`. A trigger rule on a teardown is
   rejected the same way.
4. **Pairing uses the edges that already exist.** A teardown bound to a setup's result in `depends()`, or ordered
   `after` it, is paired with it.

## Example

Annotation surface:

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

Interface surface, where `CreateCluster`, `RunQuery`, `DeleteCluster` and `Report` implement `Task`:

```java
public static DagDef build() {
  var dag = new DagDef("java_cluster_job").config("schedule", "@daily");
  var createCluster = dag.setup("create_cluster", CreateCluster.class);
  var runQuery = dag.task("run_query", RunQuery.class).after(createCluster);
  dag.teardown("delete_cluster", DeleteCluster.class)
      .config("on_failure_fail_dagrun", true)
      .after(createCluster, runQuery);

  var job = dag.taskGroup("job");
  var groupCreate = job.setup("create_cluster", CreateCluster.class);
  var groupQuery = job.task("run_query", RunQuery.class).after(groupCreate);
  job.teardown("delete_cluster", DeleteCluster.class).after(groupCreate, groupQuery);
  job.before(dag.task("report", Report.class));
  return dag;
}
```

Both are Python's `create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)`. In the group,
`job.before` starts from `run_query`, so the group's `delete_cluster` runs beside `report`.

## Signature

```java
// org.apache.airflow.sdk.Airflow, generated with the attributes of @Airflow.Task, which gains onFailureFailDagrun:
public @interface Setup { String id() default ""; String triggerRule() default "all_success";
    boolean onFailureFailDagrun() default false; /* other @Airflow.Task attributes */ }
public @interface Teardown { String id() default ""; String triggerRule() default "all_success";
    boolean onFailureFailDagrun() default false; /* other @Airflow.Task attributes */ }

// DagDef and TaskGroupRef, beside task(id, definition):
public <T> TaskRef<T> setup(String id, Class<? extends Task> definition);
public <T> TaskRef<T> teardown(String id, Class<? extends Task> definition);
```

## Consequences

- `on_failure_fail_dagrun` leaves `excludedTaskKeys` in `build.gradle.kts`. `is_setup` and `is_teardown` stay, and
  the serializer writes them from the annotation or the builder method.
- The processor generates `@Airflow.Setup` and `@Airflow.Teardown` next to `@Airflow.Task`, and the group leaf
  lookup skips teardowns.
