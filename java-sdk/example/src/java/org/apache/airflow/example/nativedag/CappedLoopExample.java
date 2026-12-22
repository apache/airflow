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

package org.apache.airflow.example.nativedag;

import org.apache.airflow.sdk.*;

// A loop whose gate never says stop, so the gate fails at the loop's bound, without
// the retry it is given, and the task after the loop never runs. It fails on purpose.
@Airflow.Dag(
    id = "java_native_loop_capped_example",
    description = "A task loop that reaches its bound and fails on purpose",
    queue = "java",
    tags = {"example", "java-sdk"})
public class CappedLoopExample {
  @Airflow.Loop(id = "poll", maxIterations = 2)
  static class Poll {
    @Airflow.Task(id = "check")
    public int check(Loop<Integer> loop) {
      return loop.index;
    }

    @Airflow.Until(id = "reached_ten", retries = 1)
    public boolean reachedTen(int checked) {
      return checked >= 10;
    }
  }

  @Airflow.Task(id = "after")
  public void after() {}

  @Airflow.Deps
  static class Wiring implements CappedLoopExampleDeps {
    void depends() {
      poll().reachedTen(poll().check());
      poll().before(after());
    }
  }
}
