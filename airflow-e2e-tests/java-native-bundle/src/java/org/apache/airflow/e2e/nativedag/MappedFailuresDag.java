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

package org.apache.airflow.e2e.nativedag;

import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import java.util.List;
import org.apache.airflow.sdk.*;

/**
 * A mapped task whose {@code map} callable throws for one element. That instance fails and is
 * retried once, after a short delay, and fails again; the others succeed.
 */
@Airflow.Dag(
    id = "java_native_mapped_failures_e2e",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e"})
public class MappedFailuresDag {
  @Airflow.Task(id = "numbers")
  public List<Integer> numbers() {
    return List.of(1, 2, 3);
  }

  @Airflow.Mapped
  @Airflow.Task(id = "fails", retries = 1, retryDelay = "PT5S")
  public int fails(Integer value) {
    return value;
  }

  @Airflow.Deps
  static class Wiring implements MappedFailuresDagDeps {
    void depends() {
      fails(
          expand(numbers())
              .map(
                  n -> {
                    if (n == 2) {
                      throw new IllegalStateException("two is refused");
                    }
                    return n;
                  }));
    }
  }
}
