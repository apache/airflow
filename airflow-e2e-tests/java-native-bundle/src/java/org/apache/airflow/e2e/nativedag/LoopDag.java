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

import org.apache.airflow.sdk.*;

/**
 * Task loops declared with annotations. {@code refine} runs Newton's method for the square root of
 * two until its gate says the error is small enough, {@code poll} counts three iterations after it,
 * and {@code report} reads every iteration of {@code refine.evaluate}.
 */
@Airflow.Dag(
    id = "java_native_loop_e2e",
    catchup = false,
    queue = QUEUE,
    tags = {"java-sdk", "native", "e2e"})
public class LoopDag {
  public static class Metrics {
    public double estimate;
    public double error;
  }

  @Airflow.Loop(id = "refine", maxIterations = 10)
  static class Refine {
    @Airflow.Task(id = "improve")
    public double improve(Loop<Metrics> loop) {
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

  /** The last estimate, and how many iterations it took, from every iteration's metrics. */
  @Airflow.Task(id = "report")
  public java.util.Map<String, Object> report(XComSequence<Metrics> history) {
    return java.util.Map.of(
        "iterations",
        history.length(),
        "estimate",
        history.get(history.length() - 1).estimate);
  }

  @Airflow.Deps
  static class Wiring implements LoopDagDeps {
    void depends() {
      var metrics = refine().evaluate(refine().improve());
      refine().accurateEnough(metrics);
      report(metrics);
      refine().before(poll());
      poll().checkOnce();
    }
  }
}
