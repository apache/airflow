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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.airflow.sdk.*;

/** A native Java Dag that declares params with annotations; the server validates the conf of its runs. */
@Airflow.Dag(
    id = "java_native_params_annotation_e2e",
    description = "Native Java Dag of the Airflow E2E tests, with params declared with annotations",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e", "params"})
public class ParamsAnnotationDag {
  @Airflow.Params
  static Map<String, Param> params() {
    var params = new LinkedHashMap<String, Param>();
    params.put("region", Param.of("us").schema(Map.of("enum", List.of("us", "eu"))));
    params.put(
        "days",
        Param.of(7).description("Days to report").schema(Map.of("type", "integer", "minimum", 1)));
    params.put("owner", Param.required().schema(Map.of("type", "string")));
    return params;
  }

  @Airflow.Params(task = "report")
  static Map<String, Param> reportParams() {
    return Map.of("dry_run", Param.of(false));
  }

  @Airflow.Task(id = "report")
  public void report() {}

  @Airflow.Deps
  static class Wiring implements ParamsAnnotationDagDeps {
    void depends() {
      report();
    }
  }
}
