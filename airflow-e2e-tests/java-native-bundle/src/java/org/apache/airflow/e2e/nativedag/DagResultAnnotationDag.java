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

/** A native Java Dag whose result is {@code total}, declared with annotations. */
@Airflow.Dag(
    id = "java_native_annotation_dag_result_e2e",
    description = "Native Java Dag of the Airflow E2E tests, with a Dag result task, declared with annotations",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e"})
public class DagResultAnnotationDag {
  @Airflow.Task(id = "extract")
  public long extract() {
    return 8L;
  }

  @Airflow.Result
  @Airflow.Task(id = "total")
  public long total(long rows) {
    return rows * 2;
  }

  @Airflow.Deps
  static class Wiring implements DagResultAnnotationDagDeps {
    void depends() {
      total(extract());
    }
  }
}
