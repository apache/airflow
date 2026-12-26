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
import java.util.Map;
import org.apache.airflow.sdk.*;

/**
 * A native Java Dag whose result is {@code total} and {@code labels}, declared with the interface API.
 *
 * <p>{@code extract} and {@code audit} are not results, and {@code total} also pushes an XCom of its
 * own, so the run's result shows that only the return values of result tasks are part of it.
 */
public class DagResultDag {
  public static final String DAG_ID = "java_native_dag_result_e2e";

  public static class Extract implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom(List.of(3L, 5L, 8L));
    }
  }

  public static class Total implements Task {
    @Override
    public void execute(Context context, Client client) {
      var rows = (List<?>) client.getXCom("extract");
      client.setXCom("debug_sum", rows.get(0));
      client.setXCom(rows.stream().mapToLong(row -> ((Number) row).longValue()).sum());
    }
  }

  public static class Labels implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom(Map.of("count", ((List<?>) client.getXCom("extract")).size()));
    }
  }

  public static class Audit implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom(((List<?>) client.getXCom("extract")).size());
    }
  }

  public static DagDef build() {
    var dag =
        new DagDef(DAG_ID)
            .config("description", "Native Java Dag of the Airflow E2E tests, with Dag result tasks")
            .config("catchup", false)
            .config("queue", QUEUE)
            .config("tags", List.of("java-sdk", "native", "e2e"));
    var extract = dag.task("extract", Extract.class);
    dag.task("total", Total.class).result().after(extract);
    dag.task("labels", Labels.class).result().after(extract);
    dag.task("audit", Audit.class).after(extract);
    return dag;
  }
}
