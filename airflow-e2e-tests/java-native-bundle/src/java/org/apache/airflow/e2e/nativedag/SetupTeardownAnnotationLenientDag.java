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

import org.apache.airflow.sdk.*;

/**
 * A Dag whose teardown fails after the work succeeded, and sets {@code onFailureFailDagrun} to false, so the
 * run succeeds.
 */
@Airflow.Dag(
    id = "java_native_annotation_teardown_lenient_e2e",
    description = "Native Java Dag of the Airflow E2E tests, with a teardown that fails, declared with annotations",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e"})
public class SetupTeardownAnnotationLenientDag {
  @Airflow.Setup(id = "create_cluster")
  public String createCluster() {
    return SetupTeardownDag.CLUSTER_ID;
  }

  @Airflow.Task(id = "run_query")
  public void runQuery(String clusterId) {}

  @Airflow.Teardown(id = "delete_cluster", onFailureFailDagrun = false)
  public void deleteCluster(String clusterId) {
    throw new IllegalStateException("the teardown always fails");
  }

  @Airflow.Deps
  static class Wiring implements SetupTeardownAnnotationLenientDagDeps {
    void depends() {
      var clusterId = createCluster();
      var queried = runQuery(clusterId);
      deleteCluster(clusterId).after(queried);
    }
  }
}
