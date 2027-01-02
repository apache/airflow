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

package org.apache.airflow.e2e;

import static java.lang.System.Logger.Level.INFO;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.airflow.sdk.*;
import org.jetbrains.annotations.NotNull;

/**
 * Bundle for the runner-behaviour E2E tests: deliberately broken task classes that exercise
 * instantiation failures, tasks that round-trip Airflow Variables and task state through the
 * supervisor, tasks that run until Airflow asks them to stop, and the task of a Python Dag whose
 * stub is a Dag result.
 */
public class TestBundleBuilder implements BundleBuilder {
  public static class MissingNoArgConstructor implements Task {
    public MissingNoArgConstructor(String unused) {}

    public void execute(@NotNull Context context, Client client) {
      throw new IllegalStateException("should not be reachable");
    }
  }

  /**
   * A non-static nested class declares no constructor of its own, but the implicit one
   * takes the enclosing instance, so the runner's lookup for a no-argument constructor
   * fails.
   */
  public class NonStaticInner implements Task {
    public void execute(@NotNull Context context, Client client) {
      throw new IllegalStateException("should not be reachable");
    }
  }

  /**
   * Stores this run's id where the E2E test can read it back through the REST API, then writes
   * and deletes a scratch variable to exercise the delete path, and reads it back to check that a
   * missing variable reads as null.
   */
  public static class WriteAndDeleteVariable implements Task {
    public void execute(@NotNull Context context, Client client) {
      client.setVariable(
          "java_e2e_variable", context.dagRun.runId, "written by the Java SDK e2e test");
      client.setVariable("java_e2e_scratch", "scratch");
      client.deleteVariable("java_e2e_scratch");
      if (client.getVariable("java_e2e_scratch") != null) {
        throw new IllegalStateException("java_e2e_scratch survived its delete");
      }
    }
  }

  /**
   * Writes task state keys the E2E test reads back through the REST API, and reads them back
   * here to exercise the get path. No clear: the E2E test reads the keys after the task ends.
   */
  public static class RoundtripTaskState implements Task {
    public void execute(@NotNull Context context, Client client) {
      var store = client.getTaskStateStore();
      var runId = context.dagRun.runId;
      store.set("java_e2e_run_id", runId, TaskStateStore.NEVER_EXPIRE);
      store.set("java_e2e_counter", Map.of("processed", 3, "cursor", "abc-123"));
      store.set("java_e2e_retained", "retained");
      store.set("java_e2e_scratch", "scratch");
      store.delete("java_e2e_scratch");

      var readBack = store.get("java_e2e_run_id");
      if (!runId.equals(readBack)) {
        throw new IllegalStateException("java_e2e_run_id: got " + readBack + ", want " + runId);
      }
      var counter = store.get("java_e2e_counter");
      if (!Map.of("processed", 3L, "cursor", "abc-123").equals(counter)) {
        throw new IllegalStateException("java_e2e_counter: got " + counter);
      }
      if (store.get("java_e2e_scratch") != null) {
        throw new IllegalStateException("java_e2e_scratch survived its delete");
      }
    }
  }

  /**
   * Runs until Airflow asks it to stop. The task sees the request through its context. The E2E test
   * makes the request by marking the task instance failed.
   */
  public static class WaitForStopRequest implements StoppableTask {
    private static final System.Logger log = System.getLogger(WaitForStopRequest.class.getName());

    public void execute(@NotNull Context context, Client client) throws InterruptedException {
      log.log(INFO, "Waiting for a stop request");
      if (!context.awaitCancellation(Duration.ofMinutes(5))) {
        throw new IllegalStateException("No stop request arrived within five minutes");
      }
      log.log(INFO, "Stopping at Airflow's request");
    }

    public void onKill(@NotNull Context context) {}
  }

  /**
   * Blocks in a call that never looks at the context, so only the {@code @Airflow.OnKill} method can
   * release the task. The E2E test asks this task to stop the same way as it asks {@link
   * WaitForStopRequest}.
   */
  public static class OnKillHandlers {
    private static final System.Logger log = System.getLogger(OnKillHandlers.class.getName());

    private final CountDownLatch killed = new CountDownLatch(1);

    @Airflow.TaskHandler(dag = "java_stop_request_on_kill", task = "block_until_killed")
    public void blockUntilKilled() throws InterruptedException {
      log.log(INFO, "Waiting for a stop request");
      if (!killed.await(5, TimeUnit.MINUTES)) {
        throw new IllegalStateException("onKill did not run within five minutes");
      }
      log.log(INFO, "Stopping at Airflow's request");
    }

    @Airflow.OnKill(task = "block_until_killed")
    public void stop() {
      log.log(INFO, "onKill ran");
      killed.countDown();
    }
  }

  /**
   * Handlers for the stubs of {@code java_mapped_stub}, which Python maps: Airflow resolves each
   * instance's arguments before it starts the handler.
   */
  public static class MappedHandlers {
    @Airflow.TaskHandler(dag = "java_mapped_stub", task = "measure")
    public long measure(long value) {
      return value;
    }

    @Airflow.TaskHandler(dag = "java_mapped_stub", task = "describe")
    public String describe(Map.Entry<String, Long> owner) {
      return owner.getKey() + "=" + owner.getValue();
    }

    @Airflow.TaskHandler(dag = "java_mapped_stub", task = "total")
    public long total(XComSequence<Long> sizes) {
      long total = 0;
      for (Long size : sizes) {
        total += size;
      }
      return total;
    }

    /** A stub in the body of a Python loop reads its iteration through {@code Loop}. */
    @Airflow.TaskHandler(dag = "java_mapped_stub", task = "refine.in_loop")
    public long inLoop(Loop<Long> loop) {
      return loop.index;
    }
  }

  /**
   * The task of {@code java_dag_result_stub}. The Python Dag marks its stub with {@code @result}, so
   * its value is the Dag run's result with no change here.
   */
  public static class Summarize implements Task {
    public void execute(@NotNull Context context, Client client) {
      client.setXCom(Map.of("ok", true));
    }
  }

  @NotNull
  @Override
  public Iterable<DagDef> getDags() {
    var uninstantiable = new DagDef("java_uninstantiable");
    uninstantiable.addTask("missing_no_arg_constructor", MissingNoArgConstructor.class);
    uninstantiable.addTask("non_static_inner", NonStaticInner.class);
    var variableWrite = new DagDef("java_variable_write");
    variableWrite.addTask("write_and_delete", WriteAndDeleteVariable.class);
    var taskState = new DagDef("java_task_state");
    taskState.addTask("roundtrip_task_state", RoundtripTaskState.class);
    var stopRequest = new DagDef("java_stop_request");
    stopRequest.addTask("wait_for_stop_request", WaitForStopRequest.class);
    var dagResultStub = new DagDef("java_dag_result_stub");
    dagResultStub.addTask("summarize", Summarize.class);
    return List.of(uninstantiable, variableWrite, taskState, stopRequest, dagResultStub);
  }

  public static void main(String[] args) {
    var bundle =
        new TestBundleBuilder()
            .build()
            .register(OnKillHandlers.class)
            .register(MappedHandlers.class);
    Server.create(args).serve(bundle);
  }
}
