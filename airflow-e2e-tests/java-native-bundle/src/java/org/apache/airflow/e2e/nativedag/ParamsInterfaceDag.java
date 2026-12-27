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

/** A native Java Dag that declares params with the interface API; it has the same params as the annotation Dag. */
public class ParamsInterfaceDag {
  public static class Report implements Task {
    @Override
    public void execute(Context context, Client client) {}
  }

  public static DagDef build() {
    var dag =
        new DagDef("java_native_params_interface_e2e")
            .config("description", "Native Java Dag of the Airflow E2E tests, with params declared with the interface")
            .config("catchup", false)
            .config("tags", List.of("java-sdk", "native", "e2e", "params"))
            .config("queue", QUEUE)
            .param("region", Param.of("us").schema(Map.of("enum", List.of("us", "eu"))))
            .param(
                "days",
                Param.of(7)
                    .description("Days to report")
                    .schema(Map.of("type", "integer", "minimum", 1)))
            .param("owner", Param.required().schema(Map.of("type", "string")));
    dag.task("report", Report.class).param("dry_run", Param.of(false));
    return dag;
  }
}
