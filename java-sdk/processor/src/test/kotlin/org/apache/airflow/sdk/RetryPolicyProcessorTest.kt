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
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import javax.tools.JavaFileObject

private fun compileExample(source: String) =
  Compiler.javac().withProcessors(AirflowProcessor()).compile(
    JavaFileObjects.forSourceString("org.apache.airflow.example.TestExample", source),
  )

private const val IMPORTS = """
  package org.apache.airflow.example;

  import java.io.IOException;
  import org.apache.airflow.sdk.Airflow;
  import org.apache.airflow.sdk.RetryContext;
  import org.apache.airflow.sdk.RetryDecision;
  import org.apache.airflow.sdk.RetryPolicies;
  import org.apache.airflow.sdk.RetryPolicy;
"""

class RetryPolicyProcessorTest {
  @Test
  @DisplayName("Should give the Dag and each named task the policy its @Airflow.RetryPolicy method gives")
  fun generateRetryPolicies() {
    val compilation =
      compileExample(
        IMPORTS +
          """
          @Airflow.Dag
          public class TestExample {
            @Airflow.Task
            public long extract(String error) { return 1; }

            @Airflow.Task
            public void load(long rows) {}

            @Airflow.RetryPolicy
            public RetryPolicy dagPolicy() { return RetryPolicies.rules(); }

            @Airflow.RetryPolicy(task = "extract")
            public RetryDecision extractPolicy(Throwable error, RetryContext context) throws IOException {
              return RetryDecision.useDefault();
            }

            @Airflow.TaskGroup
            public static class Staging {
              @Airflow.Task
              public void stage() {}

              @Airflow.RetryPolicy(task = "stage")
              public RetryPolicy stagePolicy() { return RetryPolicies.none(); }
            }

            @Airflow.Deps
            static class Wiring implements TestExampleDeps {
              void depends() {
                load(extract(null));
                staging().stage();
              }
            }
          }
          """,
      )

    assertThat(compilation).succeeded()
    val deps =
      compilation
        .generatedSourceFile("org.apache.airflow.example.TestExampleDeps")
        .get()
        .getCharContent(true)
        .toString()
    val builder =
      compilation
        .generatedSourceFile("org.apache.airflow.example.TestExampleBuilder")
        .get()
        .getCharContent(true)
        .toString()
    assertTrue("dag.retryPolicy(new TestExample().dagPolicy());" in builder, builder)
    assertTrue(
      ".retryPolicy((error$, context$) -> new TestExample().extractPolicy(error$, context$))" in deps,
      "a policy method runs on each failure, and its lambda cannot clash with the parameter 'error': $deps",
    )
    assertTrue("), () -> new TestExample.Staging().stagePolicy())" in deps, deps)
  }

  @Test
  @DisplayName("Should give a condition, a switch, a setup, a teardown and a loop's gate the policy their methods give")
  fun generateRetryPoliciesOfEveryTaskKind() {
    val compilation =
      compileExample(
        IMPORTS +
          """
          import org.apache.airflow.sdk.Task;

          @Airflow.Dag
          public class TestExample {
            @Airflow.Task public void yes() {}
            @Airflow.Task public void other() {}

            @Airflow.If(id = "has_rows")
            public boolean hasRows() { return true; }

            @Airflow.Switch(id = "pick")
            public Class<? extends Task> pick() { return TestExampleBuilder.Other.class; }

            @Airflow.Setup(id = "create_cluster")
            public void createCluster() {}

            @Airflow.Teardown(id = "delete_cluster")
            public void deleteCluster() {}

            @Airflow.RetryPolicy(task = "has_rows")
            public RetryPolicy ifPolicy() { return RetryPolicies.none(); }

            @Airflow.RetryPolicy(task = "pick")
            public RetryPolicy switchPolicy() { return RetryPolicies.none(); }

            @Airflow.RetryPolicy(task = "create_cluster")
            public RetryPolicy setupPolicy() { return RetryPolicies.none(); }

            @Airflow.RetryPolicy(task = "delete_cluster")
            public RetryPolicy teardownPolicy() { return RetryPolicies.none(); }

            @Airflow.Loop(maxIterations = 2)
            static class Poll {
              @Airflow.Task
              public int check() { return 1; }

              @Airflow.Until
              public boolean done(int checked) { return checked > 0; }

              @Airflow.RetryPolicy(task = "done")
              public RetryPolicy gatePolicy() { return RetryPolicies.none(); }
            }

            @Airflow.Deps
            static class Wiring implements TestExampleDeps {
              void depends() {
                hasRows().Then(yes());
                pick().Case(other());
                createCluster().before(deleteCluster());
                poll().done(poll().check());
              }
            }
          }
          """,
      )

    assertThat(compilation).succeeded()
    val deps =
      compilation
        .generatedSourceFile("org.apache.airflow.example.TestExampleDeps")
        .get()
        .getCharContent(true)
        .toString()
    listOf("ifPolicy", "switchPolicy", "setupPolicy", "teardownPolicy").forEach {
      assertTrue("), () -> new TestExample().$it())" in deps, "$it should reach its task: $deps")
    }
    assertTrue("), () -> new TestExample.Poll().gatePolicy())" in deps, "the gate should get its policy: $deps")
  }

  @Test
  @DisplayName("Should accept a factory that returns a class of the author's that implements RetryPolicy")
  fun acceptAFactoryReturningARetryPolicySubtype() {
    val compilation =
      compileExample(
        IMPORTS +
          """
          @Airflow.Dag
          public class TestExample {
            public static class Patient implements RetryPolicy {
              @Override
              public RetryDecision evaluate(Throwable error, RetryContext context) { return RetryDecision.useDefault(); }
            }

            @Airflow.Task public void extract() {}

            @Airflow.RetryPolicy(task = "extract")
            public Patient patient() { return new Patient(); }

            @Airflow.Deps
            static class Wiring implements TestExampleDeps {
              void depends() {
                extract();
              }
            }
          }
          """,
      )

    assertThat(compilation).succeeded()
    assertThat(compilation)
      .generatedSourceFile("org.apache.airflow.example.TestExampleDeps")
      .contentsAsUtf8String()
      .contains("Refs.retryPolicyFactory(new TaskDef(\"extract\", TestExampleBuilder.Extract.class), () -> new TestExample().patient())")
  }

  @Test
  @DisplayName("Should call a task's policy factory once, however often the wiring calls its task method")
  fun callFactoryOnce() {
    val compilation =
      compileExample(
        IMPORTS +
          """
          @Airflow.Dag
          public class TestExample {
            public static int made;

            @Airflow.Task public void a() {}
            @Airflow.Task public void b() {}
            @Airflow.Task public void c() {}

            @Airflow.RetryPolicy(task = "a")
            public RetryPolicy patient() {
              made++;
              return RetryPolicies.rules();
            }

            @Airflow.Deps
            static class Wiring implements TestExampleDeps {
              void depends() {
                a().before(b());
                a().before(c());
              }
            }
          }
          """,
      )
    assertThat(compilation).succeeded()
    val classes =
      compilation
        .generatedFiles()
        .filter { it.kind == JavaFileObject.Kind.CLASS }
        .associate {
          it.name
            .removePrefix("/CLASS_OUTPUT/")
            .removeSuffix(".class")
            .replace('/', '.') to it.openInputStream().readBytes()
        }
    val loader =
      object : ClassLoader(javaClass.classLoader) {
        override fun findClass(name: String): Class<*> {
          val bytes = classes[name] ?: throw ClassNotFoundException(name)
          return defineClass(name, bytes, 0, bytes.size)
        }
      }

    loader.loadClass("org.apache.airflow.example.TestExampleBuilder").getMethod("build").invoke(null)

    assertEquals(1, loader.loadClass("org.apache.airflow.example.TestExample").getField("made").getInt(null))
  }

  private fun assertRejected(
    body: String,
    message: String,
    dagAnnotation: String = "@Airflow.Dag",
  ) {
    val compilation =
      compileExample(
        IMPORTS +
          """
          $dagAnnotation
          public class TestExample {
            $body
          }
          """,
      )
    assertThat(compilation).failed()
    assertThat(compilation).hadErrorContaining(message)
  }

  @Test
  @DisplayName("Should reject a policy method of another form, or one that is private, static or abstract")
  fun rejectAPolicyMethodOfTheWrongShape() {
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "extract") public RetryDecision p(Throwable error) { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' must take (Throwable, RetryContext) and return RetryDecision, " +
        "or take nothing and return RetryPolicy",
    )
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "extract") private RetryPolicy p() { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' must not be private, static or abstract",
    )
  }

  @Test
  @DisplayName("Should reject a factory that throws a checked exception, since it runs when the Dag is built")
  fun rejectAFactoryThatThrows() {
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "extract") public RetryPolicy p() throws IOException { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' returns a RetryPolicy, so it runs when the Dag is built, where a checked " +
        "exception cannot be thrown; it must not throw: java.io.IOException",
    )
  }

  @Test
  @DisplayName("Should accept a policy method that throws a type variable the generated call infers")
  fun acceptAThrownTypeVariable() {
    val compilation =
      compileExample(
        IMPORTS +
          """
          @Airflow.Dag
          public class TestExample {
            @Airflow.Task public void extract() {}
            @Airflow.Task public void load() {}

            @Airflow.RetryPolicy(task = "extract")
            public <E extends Exception> RetryDecision a(Throwable error, RetryContext context) throws E { return null; }

            @Airflow.RetryPolicy(task = "load")
            public <E extends Throwable> RetryPolicy b() throws E { return null; }

            @Airflow.Deps
            static class Wiring implements TestExampleDeps {
              void depends() {
                extract();
                load();
              }
            }
          }
          """,
      )

    assertThat(compilation).succeeded()
  }

  @Test
  @DisplayName("Should name the form a policy method's parameters point to when its signature is wrong")
  fun rejectAWrongSignatureClearly() {
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "extract") public RetryDecision p() { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' takes nothing, so it is a factory and must return RetryPolicy, not " +
        "org.apache.airflow.sdk.RetryDecision",
    )
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "extract") public RetryDecision p(Throwable error, String context) { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' takes two parameters, so it is the policy and must take (Throwable, " +
        "RetryContext) and return RetryDecision, not take (java.lang.Throwable, java.lang.String) and return " +
        "org.apache.airflow.sdk.RetryDecision",
    )
  }

  @Test
  @DisplayName("Should reject a method that declares a task and a policy at once")
  fun rejectATaskThatIsAlsoAPolicy() {
    assertRejected(
      """
      @Airflow.Task
      @Airflow.RetryPolicy(task = "extract")
      public RetryPolicy extract() { return null; }
      """,
      "@Airflow.RetryPolicy method 'extract' also declares a task; put the policy on a method of its own and name " +
        "the task with @Airflow.RetryPolicy(task = ...)",
    )
  }

  @Test
  @DisplayName("Should reject a policy in a class that is not a Dag's, even when no other annotation runs the processor")
  fun rejectAStrayPolicy() {
    val compilation =
      compileExample(
        IMPORTS +
          """
          public class TestExample {
            @Airflow.RetryPolicy(task = "extract") public RetryPolicy p() { return null; }
          }
          """,
      )

    assertThat(compilation).failed()
    assertThat(compilation).hadErrorContaining(
      "@Airflow.RetryPolicy method 'p' must be in an @Airflow.Dag class, or in the @Airflow.TaskGroup or " +
        "@Airflow.Loop class that declares its task, and class TestExample is neither, so nothing would use it",
    )
  }

  @Test
  @DisplayName("Should reject a policy method that throws a Throwable that is not an Exception")
  fun rejectAPolicyThatThrowsThrowable() {
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "extract")
      public RetryDecision p(Throwable error, RetryContext context) throws Throwable { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' is called from RetryPolicy.evaluate, which throws Exception; it must not " +
        "throw: java.lang.Throwable",
    )
  }

  @Test
  @DisplayName("Should reject two policies for one task or for the Dag, and a task the class does not declare")
  fun rejectATaskWithoutOneDeclaration() {
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "extract") public RetryPolicy a() { return null; }
      @Airflow.RetryPolicy(task = "extract") public RetryPolicy b() { return null; }
      """,
      "Class TestExample declares more than one @Airflow.RetryPolicy method for task 'extract'; 'a' already " +
        "gives its policy",
    )
    val twice =
      compileExample(
        IMPORTS +
          """
          @Airflow.Dag
          public class TestExample {
            @Airflow.Task public void extract() {}
            @Airflow.RetryPolicy public RetryPolicy a() { return null; }
            @Airflow.RetryPolicy public RetryPolicy b() { return null; }

            @Airflow.Deps
            static class Wiring implements TestExampleDeps {
              void depends() {
                extract();
              }
            }
          }
          """,
      )
    assertEquals(
      1,
      twice.errors().count { "more than one @Airflow.RetryPolicy" in it.getMessage(null) },
      "the second policy is reported once, not once for each of the two",
    )
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy public RetryPolicy a() { return null; }
      @Airflow.RetryPolicy public RetryPolicy b() { return null; }
      """,
      "Class TestExample declares more than one @Airflow.RetryPolicy method for the Dag; 'a' already gives its policy",
    )
    assertRejected(
      """
      @Airflow.Task public void extract() {}
      @Airflow.RetryPolicy(task = "load") public RetryPolicy p() { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' names task 'load', but class TestExample declares no such task; the " +
        "method must be in the class that declares the task, and name it without its group's prefix",
    )
  }

  @Test
  @DisplayName("Should reject a policy outside a Dag's classes, and a Dag's policy in a task group class")
  fun rejectAPolicyOutsideTheDag() {
    assertRejected(
      """
      @Airflow.TaskHandler(dag = "py_etl") public void load() {}
      @Airflow.RetryPolicy(task = "load") public RetryPolicy p() { return null; }
      """,
      "@Airflow.RetryPolicy method 'p' must be in an @Airflow.Dag class, or in the @Airflow.TaskGroup or " +
        "@Airflow.Loop class that declares its task, and class TestExample is neither, so nothing would use it; " +
        "a task handler takes no retry policy",
      dagAnnotation = "",
    )
    assertRejected(
      """
      @Airflow.TaskGroup
      public static class Staging {
        @Airflow.Task public void stage() {}
        @Airflow.RetryPolicy public RetryPolicy p() { return null; }
      }
      """,
      "@Airflow.RetryPolicy method 'p' sets no task, so it is the Dag's policy and must be in the @Airflow.Dag class",
    )
  }
}
