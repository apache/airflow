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

package org.apache.airflow.sdk

import com.google.testing.compile.CompilationSubject.assertThat
import com.google.testing.compile.Compiler
import com.google.testing.compile.JavaFileObjects
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private fun compileLoop(body: String) =
  Compiler.javac().withProcessors(AirflowProcessor()).compile(
    JavaFileObjects.forSourceString(
      "org.apache.airflow.example.RefineEstimate",
      """
      package org.apache.airflow.example;
      import org.apache.airflow.sdk.Airflow;
      import org.apache.airflow.sdk.Loop;
      import org.apache.airflow.sdk.LoopDecision;
      import org.apache.airflow.sdk.XComSequence;
      $body
      """,
    ),
  )

class LoopProcessorTest {
  @Test
  @DisplayName("generate a loop whose gate takes the terminal result, and a task after it that takes every iteration")
  fun generateLoop() {
    val compilation =
      compileLoop(
        """
        @Airflow.Dag(id = "java_refine")
        public class RefineEstimate {
          public static class Metrics { public double estimate; public double error; }

          @Airflow.Loop(id = "refine", maxIterations = 10)
          static class Refine {
            @Airflow.Task(id = "improve")
            public double improve(Loop<Metrics> loop) {
              return loop.previous == null ? 1.0 : loop.previous.estimate;
            }

            @Airflow.Task(id = "evaluate")
            public Metrics evaluate(double estimate) { return new Metrics(); }

            @Airflow.Until(id = "accurate_enough", retries = 2)
            public LoopDecision accurateEnough(Metrics result) { return new LoopDecision(true, "done"); }
          }

          @Airflow.Loop(id = "poll", maxIterations = 3)
          static class Poll {
            @Airflow.Task(id = "check_once")
            public boolean checkOnce(Loop<Object> loop) { return loop.index > 1; }
          }

          @Airflow.Task(id = "report")
          public void report(XComSequence<Metrics> history) {}

          @Airflow.Deps
          static class Wiring implements RefineEstimateDeps {
            void depends() {
              var estimate = refine().improve();
              var metrics = refine().evaluate(estimate);
              refine().accurateEnough(metrics);
              report(metrics);
              poll().checkOnce();
              refine().before(poll());
            }
          }
        }
        """,
      )
    assertThat(compilation).succeeded()
    val deps = assertThat(compilation).generatedSourceFile("org.apache.airflow.example.RefineEstimateDeps")
    deps.contentsAsUtf8String().contains("default LoopTaskRef<RefineEstimate.Metrics> evaluate(Arg<? extends Double> estimate)")
    deps.contentsAsUtf8String().contains("default TaskRef<Void> accurateEnough(Arg<? extends RefineEstimate.Metrics> result)")
    deps.contentsAsUtf8String().contains("default TaskRef<Void> report(LoopTaskRef<? extends RefineEstimate.Metrics> history)")
    deps.contentsAsUtf8String().contains("default TaskRef<Void> report(Arg<? extends XComSequence<RefineEstimate.Metrics>> history)")
    val builder = assertThat(compilation).generatedSourceFile("org.apache.airflow.example.RefineEstimateBuilder")
    builder.contentsAsUtf8String().contains("Map.ofEntries(Map.entry(\"refine\", 10), Map.entry(\"poll\", 3))")
    builder.contentsAsUtf8String().contains("implements UntilTask")
    builder.contentsAsUtf8String().contains("Loop<RefineEstimate.Metrics> airflowLoop = Loops.of(context, RefineEstimate.Metrics.class)")
  }

  @Test
  @DisplayName("take a loop task's result as a sequence of any supertype, and offer that only where a loop task fits")
  fun generateSequenceOverloads() {
    val compilation =
      compileLoop(
        """
        import java.util.List;
        import org.apache.airflow.sdk.Arg;

        @Airflow.Dag
        public class RefineEstimate {
          @Airflow.Loop(maxIterations = 3)
          static class Collect {
            @Airflow.Task
            public List<String> names(Loop<List<String>> loop) { return List.of(); }
          }

          @Airflow.Task
          public void everything(XComSequence<Object> all) {}

          @Airflow.Task
          public void counts(XComSequence<Integer> counts) {}

          @Airflow.Deps
          static class Wiring implements RefineEstimateDeps {
            void depends() {
              everything(collect().names());
              counts(Arg.lit(null));
            }
          }
        }
        """,
      )
    assertThat(compilation).succeeded()
    val deps =
      assertThat(compilation).generatedSourceFile("org.apache.airflow.example.RefineEstimateDeps").contentsAsUtf8String()
    deps.contains("default TaskRef<Void> everything(LoopTaskRef<?> all)")
    deps.contains("default TaskRef<Void> counts(Arg<? extends XComSequence<Integer>> counts)")
    deps.doesNotContain("counts(LoopTaskRef")
    assertThat(compilation)
      .generatedSourceFile("org.apache.airflow.example.RefineEstimateBuilder")
      .contentsAsUtf8String()
      .contains("Loop<List<String>> airflowLoop = Loops.of(context, new TypeRef<List<String>>() {})")
  }

  @Test
  @DisplayName("a gate that returns a boolean decides with no reason")
  fun generateBooleanGate() {
    val compilation =
      compileLoop(
        """
        @Airflow.Dag
        public class RefineEstimate {
          @Airflow.Loop(maxIterations = 2)
          static class Poll {
            @Airflow.Task
            public int check() { return 1; }

            @Airflow.Until
            public boolean done(int checked) { return checked > 0; }
          }

          @Airflow.Deps
          static class Wiring implements RefineEstimateDeps {
            void depends() { poll().done(poll().check()); }
          }
        }
        """,
      )
    assertThat(compilation).succeeded()
    assertThat(compilation)
      .generatedSourceFile("org.apache.airflow.example.RefineEstimateBuilder")
      .contentsAsUtf8String()
      .contains("return new org.apache.airflow.sdk.LoopDecision(new RefineEstimate.Poll().done(checked));")
  }

  @Test
  @DisplayName("reject a loop that a Java compiler can tell is wrong")
  fun rejectInvalidLoops() {
    val cases =
      mapOf(
        """
        @Airflow.Dag public class RefineEstimate {
          @Airflow.Until public boolean done() { return true; }
          @Airflow.Deps static class Wiring implements RefineEstimateDeps { void depends() {} }
        }
        """ to "@Airflow.Until method 'done' must be declared directly in an @Airflow.Loop class",
        """
        @Airflow.Dag public class RefineEstimate {
          @Airflow.Loop(maxIterations = 2) static class Poll {
            @Airflow.Task public void check() {}
            @Airflow.Until public String done() { return ""; }
          }
          @Airflow.Deps static class Wiring implements RefineEstimateDeps { void depends() {} }
        }
        """ to "@Airflow.Until method 'done' returns java.lang.String, but a loop's gate returns a LoopDecision",
        """
        @Airflow.Dag public class RefineEstimate {
          @Airflow.Loop(maxIterations = 2) static class Poll {
            @Airflow.Task public void check() {}
            @Airflow.Until public boolean a() { return true; }
            @Airflow.Until public boolean b() { return true; }
          }
          @Airflow.Deps static class Wiring implements RefineEstimateDeps { void depends() {} }
        }
        """ to "Loop class Poll declares more than one @Airflow.Until method",
        """
        @Airflow.Dag public class RefineEstimate {
          @Airflow.Loop(maxIterations = 2) static class Outer {
            @Airflow.Loop(maxIterations = 2) static class Inner { @Airflow.Task public void check() {} }
          }
          @Airflow.Deps static class Wiring implements RefineEstimateDeps { void depends() {} }
        }
        """ to "@Airflow.Loop class Inner is inside another loop, and loops do not nest",
        """
        @Airflow.Dag public class RefineEstimate {
          @Airflow.Loop(maxIterations = 0) static class Poll { @Airflow.Task public void check() {} }
          @Airflow.Deps static class Wiring implements RefineEstimateDeps { void depends() {} }
        }
        """ to "@Airflow.Loop class Poll has maxIterations 0; a loop runs at least once",
        """
        @Airflow.Dag public class RefineEstimate {
          @Airflow.Task public void check(Loop<Object> loop) {}
          @Airflow.Deps static class Wiring implements RefineEstimateDeps { void depends() {} }
        }
        """ to "Task method 'check' declares a Loop parameter, but it is not in an @Airflow.Loop class",
      )
    cases.forEach { (source, message) ->
      val compilation = compileLoop(source)
      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(message)
    }
  }
}
