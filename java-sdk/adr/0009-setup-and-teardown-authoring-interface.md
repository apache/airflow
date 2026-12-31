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
   `@Airflow.TaskGroup` class too. `@Airflow.Setup` has the attributes of `@Airflow.Task`. `@Airflow.Teardown`
   has them without `triggerRule`, plus `onFailureFailDagrun`. A method under either one that returns a
   `TriggerDagRun` declares a setup or teardown that triggers a Dag run, as one under `@Airflow.Task` declares a
   task that does.
2. **Interface surface:** `setup(id, definition)` and `teardown(id, definition)` stand beside
   `task(id, definition)` on `DagDef` and `TaskGroupRef`, and so do `setup(id, trigger)` and
   `teardown(id, trigger)` beside `task(id, trigger)`. Python's `as_setup` and `as_teardown` give either role to
   a `TriggerDagRunOperator` too.
3. **Only a teardown sets `on_failure_fail_dagrun`, and a teardown sets no trigger rule.** On the annotation
   surface either mistake fails to compile, because only `@Airflow.Teardown` has `onFailureFailDagrun` and it has
   no `triggerRule`. On the interface surface `TaskRef.config` throws `IllegalArgumentException` for
   `on_failure_fail_dagrun` set to `true` on a task that is not a teardown, as Python does, and for `trigger_rule`
   on a teardown. `on_failure_fail_dagrun` set to `false` on a task that is not a teardown is accepted and ignored.
4. **Pairing uses the edges that already exist.** A teardown bound to a setup's result in `depends()`, or ordered
   `after` it, is paired with it.
5. **A setup is followed by `all_success` tasks.** As in Python's `DAG.validate_setup_teardown`, `Bundle.register`
   throws `IllegalArgumentException` when a task right after a setup, other than a teardown, has a trigger rule other
   than `all_success`, naming the rule `'all_success'` as a Java author sets it. Serialization repeats the check
   and reports it as an import error. Registration also throws for an edge out of a group whose last tasks are all
   teardowns that follow only setups, with no task upstream of the group, or of a group that holds it, whatever
   the edge leads to: Python leaves from the last tasks of the whole Dag there, which fails with a cycle error or
   draws edges from unrelated tasks. It throws, too, for a setup or a teardown in a loop body. The Dag processor
   does not make the checks
   [ADR-0023](../../airflow-core/adr/lang-sdk/0023-setup-and-teardown-across-lang-sdks.md) gives it, and this
   change leaves core as it is.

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
// org.apache.airflow.sdk.Airflow, generated from the attributes of @Airflow.Task:
public @interface Setup { String id() default ""; String triggerRule() default "all_success";
    /* other @Airflow.Task attributes */ }
// No triggerRule: a teardown always gets all_done_setup_success.
public @interface Teardown { String id() default ""; boolean onFailureFailDagrun() default false;
    /* other @Airflow.Task attributes */ }

// DagDef and TaskGroupRef, beside task(id, definition):
public <T> TaskRef<T> setup(String id, Class<? extends Task> definition);
public <T> TaskRef<T> teardown(String id, Class<? extends Task> definition);
```

## Consequences

- `on_failure_fail_dagrun`, `is_setup` and `is_teardown` stay in `excludedTaskKeys` in `build.gradle.kts`. The
  generator adds `onFailureFailDagrun` to `@Airflow.Teardown` only and leaves `triggerRule` off it, and writes the
  same field as `SchemaFields.ON_FAILURE_FAIL_DAGRUN`, which `TaskDef.config` checks against. The serializer
  writes the three fields from the annotation or the builder method.
- The processor generates `@Airflow.Setup` and `@Airflow.Teardown` next to `@Airflow.Task`, and the group leaf
  lookup skips teardowns.
