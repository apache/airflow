/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// "native" is a Java keyword, so the native Dags live in "nativedag".
package org.apache.airflow.e2e.nativedag;

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.util.List;
import org.apache.airflow.sdk.*;

/**
 * A native Java Dag with setups and teardowns, declared with the interface API.
 *
 * <p>It holds two setup and teardown pairs. {@code cluster} runs through, and its teardown takes
 * the setup's result. {@code scratch} has a work task that always fails, so it shows that the
 * teardown still runs after it.
 *
 * <p>{@link #buildTeardownFailure} builds two more Dags, whose teardown itself fails after the work
 * succeeds. With {@code on_failure_fail_dagrun} the run fails, and without it the run succeeds.
 */
public class SetupTeardownDag {
  public static final String CLUSTER_ID = "cluster-1";
  public static final String STRICT_DAG_ID = "java_native_teardown_strict_e2e";
  public static final String LENIENT_DAG_ID = "java_native_teardown_lenient_e2e";

  public static class CreateCluster implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom(CLUSTER_ID);
    }
  }

  /** Fails the run unless the setup's result reached it. */
  public static class RunQuery implements Task {
    @Override
    public void execute(Context context, Client client) {
      var clusterId = client.getXCom("create_cluster");
      if (!CLUSTER_ID.equals(clusterId)) {
        throw new IllegalStateException("run_query expected " + CLUSTER_ID + ", got " + clusterId);
      }
    }
  }

  public static class DeleteCluster implements Task {
    @Override
    public void execute(Context context, Client client) {
      var clusterId = client.getXCom("create_cluster");
      if (!CLUSTER_ID.equals(clusterId)) {
        throw new IllegalStateException("delete_cluster expected " + CLUSTER_ID + ", got " + clusterId);
      }
    }
  }

  public static class CreateScratch implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  public static class BrokenQuery implements Task {
    @Override
    public void execute(Context context, Client client) {
      throw new IllegalStateException("broken_query always fails");
    }
  }

  public static class DeleteScratch implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  /** A teardown that fails after the work succeeded. */
  public static class FailingTeardown implements Task {
    @Override
    public void execute(Context context, Client client) {
      throw new IllegalStateException("the teardown always fails");
    }
  }

  public static DagDef build() {
    var dag =
        new DagDef("java_native_setup_teardown_e2e")
            .config("description", "Native Java Dag of the Airflow E2E tests, with setup and teardown tasks")
            .config("catchup", false)
            .config("tags", List.of("java-sdk", "native", "e2e"))
            .config("queue", QUEUE);

    var createCluster = dag.setup("create_cluster", CreateCluster.class);
    var runQuery = dag.task("run_query", RunQuery.class).after(createCluster);
    dag.teardown("delete_cluster", DeleteCluster.class)
        .config("on_failure_fail_dagrun", true)
        .after(createCluster, runQuery);

    var createScratch = dag.setup("create_scratch", CreateScratch.class);
    var brokenQuery = dag.task("broken_query", BrokenQuery.class).after(createScratch);
    dag.teardown("delete_scratch", DeleteScratch.class).after(createScratch, brokenQuery);

    return dag;
  }

  /**
   * Builds a Dag whose work succeeds and whose teardown fails, to show what {@code
   * on_failure_fail_dagrun} changes: the run fails with it, and succeeds without it.
   */
  public static DagDef buildTeardownFailure(String dagId, boolean onFailureFailDagrun) {
    var dag =
        new DagDef(dagId)
            .config("description", "Native Java Dag of the Airflow E2E tests, with a teardown that fails")
            .config("catchup", false)
            .config("tags", List.of("java-sdk", "native", "e2e"))
            .config("queue", QUEUE);

    var createCluster = dag.setup("create_cluster", CreateCluster.class);
    var runQuery = dag.task("run_query", RunQuery.class).after(createCluster);
    dag.teardown("delete_cluster", FailingTeardown.class)
        .config("on_failure_fail_dagrun", onFailureFailDagrun)
        .after(createCluster, runQuery);
    return dag;
  }
}
