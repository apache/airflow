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

import com.google.testing.compile.Compilation
import com.google.testing.compile.CompilationSubject.assertThat
import com.google.testing.compile.Compiler
import com.google.testing.compile.JavaFileObjects
import org.junit.jupiter.api.Assertions
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test

private fun compileMapped(body: String): Compilation =
  Compiler.javac().withProcessors(AirflowProcessor()).compile(
    JavaFileObjects.forSourceString(
      "org.apache.airflow.example.Etl",
      """
      package org.apache.airflow.example;
      import java.util.List;
      import java.util.Map;
      import java.util.Set;
      import org.apache.airflow.sdk.Airflow;
      import org.apache.airflow.sdk.XComSequence;
      $body
      """,
    ),
  )

/** The generated source with its line breaks folded, which JavaPoet puts where a line gets long. */
private fun Compilation.deps(): String =
  generatedFile(javax.tools.StandardLocation.SOURCE_OUTPUT, "org/apache/airflow/example/EtlDeps.java")
    .get()
    .getCharContent(true)
    .toString()
    .replace(Regex("\\s+"), " ")

private fun String.has(text: String) = assertTrue(contains(text), "missing: $text")

/** An Etl Dag with the producers and consumers every case needs, and [wiring] in its `depends()`. */
private fun etl(
  wiring: String,
  extra: String = "",
): String =
  """
  @Airflow.Dag(id = "etl")
  public class Etl {
    @Airflow.Task public List<String> listFiles() { return List.of(); }
    @Airflow.Task public List<Long> listSizes() { return List.of(); }
    @Airflow.Task public Set<String> listSet() { return Set.of(); }
    @Airflow.Task public String name() { return ""; }
    @Airflow.Task public Map<String, Integer> owners() { return Map.of(); }
    @Airflow.Task public void plain(String path) {}

    @Airflow.Mapped @Airflow.Task public long measure(String bucket, String path) { return 1L; }
    @Airflow.Mapped @Airflow.Task public Long boxed(String path) { return 1L; }
    @Airflow.Mapped @Airflow.Task public void audit(long size) {}
    @Airflow.Mapped @Airflow.Task public void own(Map.Entry<String, Integer> owner) {}
    @Airflow.Task public void report(XComSequence<Long> sizes) {}
    @Airflow.Task public void sloppy(Iterable<Long> sizes) {}
    $extra

    @Airflow.Deps
    static class Wiring implements EtlDeps {
      void depends() {
        $wiring
      }
    }
  }
  """

private val ALL_CALLED =
  """
  var files = listFiles(); var sizes = listSizes(); var set = listSet(); var name = name(); var owners = owners();
  """

internal class MappedProcessorTest {
  private fun wired(wiring: String) = compileMapped(etl(ALL_CALLED + wiring))

  @Test
  @DisplayName("generate a mapped task's wiring method over MapInput, and wire a source, a reduce and an entry source")
  fun generateMappedWiring() {
    val compilation =
      wired(
        """
        var measured = measure(lit("raw"), expand(files));
        boxed(expand(files));
        audit(expand(boxed(expand(files))));
        own(expandEntries(owners));
        measure(lit("raw"), expand(List.of("a", "b")));
        own(expandEntries(Map.of("a", 1)));
        report(measured);
        plain(name);
        sloppy(lit(null));
        """,
      )

    assertThat(compilation).succeeded()
    val deps = compilation.deps()
    deps.has("default MappedTaskRef<Long> measure(MapInput<? extends String> bucket, MapInput<? extends String> path)")
    deps.has("default MappedTaskRef<Long> boxed(MapInput<? extends String> path)")
    deps.has("default MappedTaskRef<Void> audit(MapInput<? extends Long> size)")
    deps.has("return Refs.callMapped(\"\", Refs.mappedTypes(new TaskDef(\"measure\"")
    deps.has("default TaskRef<Void> plain(Arg<? extends String> path)")
    // A plain task's method is as it was.
    deps.has("default TaskRef<Void> report(Arg<? extends XComSequence<Long>> sizes)")
  }

  @Test
  @DisplayName("record the types the Dag read checks, a primitive return, primitive parameters and a sequence lookalike")
  fun generateTypeFacts() {
    val compilation = wired("measure(lit(\"raw\"), expand(files));")

    val deps = compilation.deps()
    deps.has("Refs.mappedTypes(new TaskDef(\"measure\", EtlBuilder.Measure.class), \"Long\", true, Map.of())")
    deps.has("Refs.mappedTypes(new TaskDef(\"boxed\", EtlBuilder.Boxed.class), \"Long\", false, Map.of())")
    deps.has("Map.ofEntries(Map.entry(\"size\", \"long\"))")
    deps.has(
      "Refs.sequenceLookalikes(new TaskDef(\"sloppy\", EtlBuilder.Sloppy.class), \"sizes\", \"java.lang.Iterable<java.lang.Long>\", \"Long\")",
    )
  }

  @Test
  @DisplayName("refuse wiring javac can check: elements that do not fit, a non-list, a source given to a plain task or value")
  fun refuseWhatJavacChecks() {
    val bad =
      mapOf(
        "a String is not a list" to "measure(lit(\"raw\"), expand(name));",
        "a Set is not a list" to "measure(lit(\"raw\"), expand(set));",
        "an element that does not fit the parameter" to "measure(lit(\"raw\"), expand(sizes));",
        "a source to an unmapped task" to "plain(expand(files));",
        "a mapped task passed plainly to a String parameter" to "plain(measure(lit(\"raw\"), expand(files)));",
        "a map through expand" to "own(expand(owners));",
        "a list through expandEntries" to "own(expandEntries(files));",
        "an inline map through expand" to "measure(lit(\"raw\"), expand(Map.of(\"a\", 1)));",
        "an entry given to a parameter that takes a String" to "measure(lit(\"raw\"), expandEntries(owners));",
        "an inline map's entries given to a parameter that takes a String" to "measure(lit(\"raw\"), expandEntries(Map.of(\"a\", 1)));",
      )
    for ((label, wiring) in bad) {
      val compilation = wired(wiring)

      assertThat(compilation).failed()
      // javac says why: a type that does not fit, or no overload of expand that takes the argument.
      assertThat(compilation).hadErrorContainingMatch("incompatible types|no suitable method|cannot be applied")
    }
  }

  @Test
  @DisplayName("refuse a mapped decider, setup, teardown, gate and handler, and a mapped method with no parameter or a trigger")
  fun refuseMappedDeclarations() {
    val cases =
      listOf(
        "@Airflow.Mapped @Airflow.Setup public void s(String x) {}" to
          "@Airflow.Mapped on method 's' must sit beside @Airflow.Task; a setup, a teardown, a condition, a switch, a loop gate and a task handler cannot be mapped",
        "@Airflow.Mapped @Airflow.Teardown public void t(String x) {}" to
          "@Airflow.Mapped on method 't' must sit beside @Airflow.Task; a setup, a teardown, a condition, a switch, a loop gate and a task handler cannot be mapped",
        "@Airflow.Mapped @Airflow.If public boolean c(String x) { return true; }" to
          "@Airflow.Mapped on method 'c' must sit beside @Airflow.Task; a setup, a teardown, a condition, a switch, a loop gate and a task handler cannot be mapped",
        "@Airflow.Mapped public void bare(String x) {}" to
          "@Airflow.Mapped on method 'bare' must sit beside @Airflow.Task; a setup, a teardown, a condition, a switch, a loop gate and a task handler cannot be mapped",
        "@Airflow.Mapped @Airflow.Task public void none() {}" to
          "@Airflow.Mapped method 'none' declares no data parameter, so it has nothing to expand",
        "@Airflow.Mapped @Airflow.Task public org.apache.airflow.sdk.TriggerDagRun trig() { return null; }" to
          "@Airflow.Mapped method 'trig' returns a TriggerDagRun, which takes no arguments to expand",
        "@Airflow.Task public void expand(String x) {}" to "Task method 'expand' clashes with a member of the wiring view",
        "@Airflow.Task public void expandEntries(String x) {}" to "Task method 'expandEntries' clashes with a member of the wiring view",
      )
    for ((method, message) in cases) {
      val compilation = compileMapped(etl(ALL_CALLED, extra = method))

      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(message)
    }
  }

  @Test
  @DisplayName("accept a mapped task in a task group and in a loop, and take no attributes of its own")
  fun acceptMappedInGroupAndLoop() {
    val compilation =
      compileMapped(
        """
        @Airflow.Dag(id = "etl")
        public class Etl {
          @Airflow.Task public List<String> listFiles() { return List.of(); }

          @Airflow.TaskGroup(id = "stage")
          static class Stage {
            @Airflow.Mapped @Airflow.Task(retries = 1) public long measure(String path) { return 1L; }
          }

          @Airflow.Deps
          static class Wiring implements EtlDeps {
            void depends() { stage().measure(expand(listFiles())); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    assertThat(compilation)
      .generatedSourceFile("org.apache.airflow.example.EtlDeps")
      .contentsAsUtf8String()
      .contains("default MappedTaskRef<Long> measure(MapInput<? extends String> path)")
  }

  @Test
  @DisplayName("compile a mapped method with more primitive parameters than Map.of takes pairs, and one loop task per overload")
  fun compileManyPrimitiveParameters() {
    val names = (1..12).map { "p$it" }
    val compilation =
      compileMapped(
        etl(
          ALL_CALLED + "many(" + (listOf("expand(files)") + (2..12).map { "lit(1L)" }).joinToString() + ");",
          extra = "@Airflow.Mapped @Airflow.Task public void many(String a, " + (2..12).joinToString { "long ${names[it - 1]}" } + ") {}",
        ),
      )

    assertThat(compilation).succeeded()
    val deps = compilation.deps()
    deps.has("Map.ofEntries(Map.entry(\"p2\", \"long\"), ")
    deps.has("Map.entry(\"p12\", \"long\")")
  }

  @Test
  @DisplayName("give an unmapped task no loop overload for a sequence that only a mapped loop task could feed")
  fun noLoopOverloadForMappedLoopTask() {
    val compilation =
      compileMapped(
        """
        @Airflow.Dag(id = "etl")
        public class Etl {
          @Airflow.Task public List<String> listFiles() { return List.of(); }

          @Airflow.Loop(id = "refine", maxIterations = 3)
          static class Refine {
            @Airflow.Mapped @Airflow.Task public Long score(String path) { return 1L; }
          }

          @Airflow.Task public void report(XComSequence<Long> history) {}

          @Airflow.Deps
          static class Wiring implements EtlDeps {
            void depends() { report(refine().score(expand(listFiles()))); }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    Assertions.assertFalse(compilation.deps().contains("LoopTaskRef"), compilation.deps())
  }

  @Test
  @DisplayName("give a mapped task a loop overload, so it reads every iteration of a loop body task through a sequence")
  fun loopOverloadForMappedTask() {
    val compilation =
      compileMapped(
        """
        import org.apache.airflow.sdk.LoopDecision;
        @Airflow.Dag(id = "etl")
        public class Etl {
          @Airflow.Task public List<String> names() { return List.of(); }

          @Airflow.Loop(id = "lp", maxIterations = 3)
          static class Lp {
            @Airflow.Task public Long step() { return 1L; }
            @Airflow.Until(id = "done") public LoopDecision done(Long step) { return new LoopDecision(true); }
          }

          @Airflow.Mapped @Airflow.Task public String fmt(String name, XComSequence<Long> history) { return name; }

          @Airflow.Deps
          static class Wiring implements EtlDeps {
            void depends() {
              var step = lp().step();
              lp().done(step);
              fmt(expand(names()), step);
            }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val deps = compilation.deps()
    deps.has("MappedTaskRef<String> fmt(MapInput<? extends String> name, MapInput<? extends XComSequence<Long>> history)")
    deps.has("MappedTaskRef<String> fmt(MapInput<? extends String> name, LoopTaskRef<? extends Long> history)")
  }

  @Test
  @DisplayName("let one task read a loop task through one sequence parameter and a mapped task through another")
  fun mixLoopAndMappedSequences() {
    val compilation =
      compileMapped(
        """
        import org.apache.airflow.sdk.LoopDecision;
        @Airflow.Dag(id = "etl")
        public class Etl {
          @Airflow.Task public List<String> names() { return List.of(); }

          @Airflow.Loop(id = "lp", maxIterations = 3)
          static class Lp {
            @Airflow.Task public Long step() { return 1L; }
            @Airflow.Until(id = "done") public LoopDecision done(Long step) { return new LoopDecision(true); }
          }

          @Airflow.Mapped @Airflow.Task public Long size(String name) { return 1L; }
          @Airflow.Task public void reduce(XComSequence<Long> a, XComSequence<Long> b) {}
          @Airflow.Mapped @Airflow.Task public void each(String name, XComSequence<Long> a, XComSequence<Long> b) {}

          @Airflow.Deps
          static class Wiring implements EtlDeps {
            void depends() {
              var step = lp().step();
              lp().done(step);
              var sizes = size(expand(names()));
              reduce(step, sizes);
              each(expand(names()), sizes, step);
            }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val deps = compilation.deps()
    deps.has("TaskRef<Void> reduce(LoopTaskRef<? extends Long> a, Arg<? extends XComSequence<Long>> b)")
    deps.has("TaskRef<Void> reduce(Arg<? extends XComSequence<Long>> a, LoopTaskRef<? extends Long> b)")
    deps.has(
      "MappedTaskRef<Void> each(MapInput<? extends String> name, MapInput<? extends XComSequence<Long>> a, " +
        "LoopTaskRef<? extends Long> b)",
    )
  }

  @Test
  @DisplayName("compile a task whose parameters are named after a type the generated code uses, such as Map or List")
  fun compileParametersNamedAfterTypes() {
    val compilation =
      compileMapped(
        etl(
          ALL_CALLED + "named(expand(files), lit(1), lit(2L));",
          extra = "@Airflow.Mapped @Airflow.Task public void named(String List, int Map, long Refs) {}",
        ),
      )

    assertThat(compilation).succeeded()
  }

  @Test
  @DisplayName("compile a loop overload for a sequence of a wildcard, XComSequence<?> or XComSequence<? extends E>")
  fun compileWildcardSequences() {
    val compilation =
      compileMapped(
        """
        import org.apache.airflow.sdk.LoopDecision;
        @Airflow.Dag(id = "etl")
        public class Etl {
          @Airflow.Loop(id = "lp", maxIterations = 3)
          static class Lp {
            @Airflow.Task public Long step() { return 1L; }
            @Airflow.Until(id = "done") public LoopDecision done(Long step) { return new LoopDecision(true); }
          }

          @Airflow.Task public void any(XComSequence<?> history) {}
          @Airflow.Task public void numbers(XComSequence<? extends Number> history) {}

          @Airflow.Deps
          static class Wiring implements EtlDeps {
            void depends() {
              var step = lp().step();
              lp().done(step);
              any(step);
              numbers(step);
            }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    val deps = compilation.deps()
    deps.has("TaskRef<Void> any(LoopTaskRef<?> history)")
    deps.has("TaskRef<Void> numbers(LoopTaskRef<? extends Number> history)")
  }

  @Test
  @DisplayName("compile map, zip, concat and fillValue where Python allows them")
  fun acceptSourceShapes() {
    val compilation =
      compileMapped(
        etl(
          ALL_CALLED +
            """
            measure(lit("raw"), expand(files).map(s -> s.trim()));
            measure(lit("raw"), expand(files).map(s -> s.trim()).map(s -> s + "!"));
            own2(expand(files).zip());
            own2(expand(files).zip(expand(files)));
            own2(expand(files).zip(expand(files), expand(files)));
            own2(expand(files).zip(expand(files)).fillValue(null));
            own2(expand(files).zip(expand(files).concat(expand(files))));
            plainMap(expand(files).zip(expand(files)).fillValue(0).map(parts -> parts.size()));
            measure(lit("raw"), expand(files).concat(expand(files)).concat(expand(files)));
            measure(lit("raw"), expand(files).concat(expand(files)).map(s -> s.trim()));
            own(expandEntries(owners).map(entry -> entry));
            """,
          extra =
            """
            @Airflow.Mapped @Airflow.Task public void own2(List<Object> both) {}
            @Airflow.Mapped @Airflow.Task public void plainMap(Integer size) {}
            """,
        ),
      )

    assertThat(compilation).succeeded()
  }

  @Test
  @DisplayName("refuse the shapes the method sets leave out: map before zip, zip in zip, a map inside a source, a map over a literal")
  fun refuseSourceShapes() {
    val missing = "cannot find symbol"
    val bad =
      listOf(
        "measure(lit(\"raw\"), expand(files).map(s -> s.trim()).zip(expand(files)));" to missing,
        "own2(expand(files).zip(expand(files)).zip(expand(files)));" to missing,
        "own2(expand(files).zip(expand(files).zip(expand(files))));" to "ListSource",
        "own2(expand(files).zip(expand(files).map(s -> s.trim())));" to "ListSource",
        "measure(lit(\"raw\"), expand(files).concat(expand(files).map(s -> s.trim())));" to "ListSource",
        "measure(lit(\"raw\"), expand(List.of(\"a\")).map(s -> s.trim()));" to missing,
        "own2(expand(files).zip(expand(files)).concat(expand(files)));" to missing,
        "own2(expand(files).concat(expand(files)).zip().concat(expand(files)));" to missing,
        "own(expandEntries(owners).zip());" to missing,
        "measure(lit(\"raw\"), expand(files).map((Integer i) -> i));" to "incompatible types",
        "measure(lit(\"raw\"), expand(files).map(s -> s.trim()).fillValue(1));" to missing,
      )
    for ((wiring, reason) in bad) {
      val compilation =
        compileMapped(etl(ALL_CALLED + wiring, extra = "@Airflow.Mapped @Airflow.Task public void own2(List<Object> both) {}"))

      assertThat(compilation).failed()
      assertThat(compilation).hadErrorContaining(reason)
    }
  }

  @Test
  @DisplayName("compile a mapped task in a loop body, with the sequence it reduces and a Loop of the sequence it ends in")
  fun acceptMappedInLoop() {
    val compilation =
      compileMapped(
        """
        import org.apache.airflow.sdk.Loop;
        import org.apache.airflow.sdk.LoopDecision;
        @Airflow.Dag(id = "etl")
        public class Etl {
          @Airflow.Task public List<String> listFiles() { return List.of(); }

          @Airflow.Loop(id = "refine", maxIterations = 3)
          static class Refine {
            @Airflow.Mapped @Airflow.Task public long score(Loop<XComSequence<Long>> loop, String path) { return 1L; }
            @Airflow.Until(id = "done") public LoopDecision done(XComSequence<Long> scores) { return new LoopDecision(true); }
          }

          @Airflow.Task public void report(XComSequence<Long> history) {}

          @Airflow.Deps
          static class Wiring implements EtlDeps {
            void depends() {
              var scores = refine().score(expand(listFiles()));
              refine().done(scores);
              report(scores);
            }
          }
        }
        """,
      )

    assertThat(compilation).succeeded()
    assertThat(compilation)
      .generatedSourceFile("org.apache.airflow.example.EtlDeps")
      .contentsAsUtf8String()
      .contains("MappedTaskRef<Long> score(MapInput<? extends String> path)")
  }

  @Test
  @DisplayName("mark a mapped task carrying @Airflow.Result as a Dag result, as Python's @result does on expand()")
  fun markMappedResult() {
    val compilation =
      compileMapped(
        etl(
          ALL_CALLED + "scored(expand(files));",
          extra = "@Airflow.Result @Airflow.Mapped @Airflow.Task public long scored(String path) { return 1L; }",
        ),
      )

    assertThat(compilation).succeeded()
    compilation.deps().has("Refs.mappedTypes(Refs.returnsDagResult(new TaskDef(\"scored\"")
  }

  @Test
  @DisplayName("refuse @Airflow.Result on a mapped task inside a loop, as on any task in a loop")
  fun refuseMappedResultInLoop() {
    val compilation =
      compileMapped(
        """
        @Airflow.Dag(id = "etl")
        public class Etl {
          @Airflow.Task public List<String> listFiles() { return List.of(); }

          @Airflow.Loop(id = "refine", maxIterations = 3)
          static class Refine {
            @Airflow.Result @Airflow.Mapped @Airflow.Task public Long score(String path) { return 1L; }
          }

          @Airflow.Deps
          static class Wiring implements EtlDeps {
            void depends() { refine().score(expand(listFiles())); }
          }
        }
        """,
      )

    assertThat(compilation).failed()
    assertThat(compilation).hadErrorContaining("which is inside @Airflow.Loop class Refine")
  }
}
