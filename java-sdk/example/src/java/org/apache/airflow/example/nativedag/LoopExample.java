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

import static java.lang.System.Logger.Level.INFO;

import org.apache.airflow.sdk.*;

// Task loops, annotation-style. "refine" runs Newton's method for the square root of
// two until its gate says the error is small enough, or ten iterations have run.
// "poll" only counts, three times, after "refine" has stopped.
@Airflow.Dag(
    id = "java_native_loop_example",
    description = "Task loops authored with annotations",
    queue = "java",
    tags = {"example", "java-sdk"})
public class LoopExample {
  private static final System.Logger log = System.getLogger(LoopExample.class.getName());

  public static class Metrics {
    public double estimate;
    public double error;
  }

  @Airflow.Loop(id = "refine", maxIterations = 10)
  static class Refine {
    @Airflow.Task(id = "improve")
    public double improve(Loop<Metrics> loop) {
      log.log(INFO, "Refining, iteration {0} of {1}", loop.index, loop.maxIterations);
      double estimate = loop.previous == null ? 1.0 : loop.previous.estimate;
      return (estimate + 2.0 / estimate) / 2.0;
    }

    @Airflow.Task(id = "evaluate")
    public Metrics evaluate(double estimate) {
      Metrics metrics = new Metrics();
      metrics.estimate = estimate;
      metrics.error = Math.abs(estimate * estimate - 2);
      return metrics;
    }

    // The gate. Its parameter is the loop's terminal task, bound in depends().
    @Airflow.Until(id = "accurate_enough")
    public LoopDecision accurateEnough(Metrics result) {
      return new LoopDecision(result.error < 1e-6, String.format("error %.2g", result.error));
    }
  }

  @Airflow.Loop(id = "poll", maxIterations = 3)
  static class Poll {
    @Airflow.Task(id = "check_once")
    public int checkOnce(Loop<Object> loop) {
      return loop.index;
    }
  }

  // Every iteration's metrics, read through the gate once the loop has stopped.
  @Airflow.Task(id = "report")
  public double report(XComSequence<Metrics> history) {
    Metrics last = history.get(history.length() - 1);
    log.log(INFO, "Settled after {0} iterations, error {1}", history.length(), last.error);
    return last.estimate;
  }

  @Airflow.Deps
  static class Wiring implements LoopExampleDeps {
    void depends() {
      var estimate = refine().improve();
      var metrics = refine().evaluate(estimate);
      refine().accurateEnough(metrics);
      report(metrics);
      refine().before(poll());
      poll().checkOnce();
    }
  }
}
