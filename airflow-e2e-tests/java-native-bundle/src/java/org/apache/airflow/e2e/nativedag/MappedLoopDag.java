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
 * A loop whose terminal task is mapped. Each iteration doubles every number it has, starting from
 * the numbers of the iteration before, and {@code report} reads every instance of every iteration.
 */
@Airflow.Dag(
    id = "java_native_mapped_loop_e2e",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e"})
public class MappedLoopDag {
  @Airflow.Loop(id = "grow", maxIterations = 3)
  static class Grow {
    @Airflow.Task(id = "numbers")
    public List<Long> numbers(Loop<XComSequence<Long>> loop) {
      if (loop.previous == null) {
        return List.of(1L, 2L);
      }
      return loop.previous.toList();
    }

    @Airflow.Mapped
    @Airflow.Task(id = "double_it")
    public long doubleIt(Long value) {
      return value * 2;
    }
  }

  @Airflow.Task(id = "report")
  public long report(XComSequence<Long> history) {
    return history.length();
  }

  @Airflow.Deps
  static class Wiring implements MappedLoopDagDeps {
    void depends() {
      var doubled = grow().doubleIt(expand(grow().numbers()));
      report(doubled);
    }
  }
}
