<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# ADR-0014: Java Resumable Job Interface

## Status

Proposed.

## Context

A resumable job stores its external ID in the task state store, so a retry reconnects to the job instead of submitting
a new one. The contract and the per-try decision are in
[`airflow-core/adr/lang-sdk/0030`](../../airflow-core/adr/lang-sdk/0030-resumable-jobs-across-lang-sdks.md). This
ADR records the Java spelling.

## Decision

1. A job implements `ResumableJob<I, R>`. The methods that call the external system take the task's `Context` and
   `Client`, as `Task.execute` does. Resuming a failed job is the optional `FailedJobResumer<I>` interface, so the
   helper can tell a job that cannot resume from one that returns `null` to submit a new job.
2. `ResumableJobs.execute(context, client, job)` runs it and returns the job result. An overload takes
   `ResumableOptions` last. It is immutable, as `Param` is: it starts from `ResumableOptions.defaults()`, and
   each setter returns a copy.
3. `I` must serialize to JSON. The job's `idType()` returns its `Class<I>`, because `I` is erased at run time. The
   helper decodes the stored ID into that type, as the typed `Client.getXCom` does ([code](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/java-sdk/sdk/src/main/kotlin/org/apache/airflow/sdk/Client.kt#L188-L215)). A `ResumableJob<Integer, R>` then gets an
   `Integer` on a retry, not the `Long` the store returns.
4. How `pollUntilComplete` stops depends on the task, because the SDK catches SIGTERM only for a `StoppableTask` or a
   `StoppableOperator` (Java ADR-0012). In one of those, the poll waits with `context.awaitCancellation(interval)` and
   throws when it returns true. In any other task the JVM exits on SIGTERM, which ends the poll. `awaitCancellation`
   throws `IllegalStateException` there, and the task fails without a retry.
5. A resumable job runs in a `StoppableTask`, a `StoppableOperator`, or a `@Airflow.Task` method with an
   `@Airflow.OnKill` method. In any other task a kill during `submitJob` ends the JVM before the helper stores the ID
   (core decision 8), so the next try submits a second job.

## Example

A job, used by both authoring styles:

```java
import java.time.Duration;
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.ResumableJob;

class SparkJob implements ResumableJob<String, Void> {
  @Override
  public Class<String> idType() { return String.class; }

  @Override
  public String submitJob(Context context, Client client) { return spark.submit(appSpec); }

  @Override
  public String getJobStatus(Context context, Client client, String id) { return spark.status(id); }

  @Override
  public boolean isJobActive(String status) { return status.equals("SUBMITTED") || status.equals("RUNNING"); }

  @Override
  public boolean isJobSucceeded(String status) { return status.equals("FINISHED"); }

  @Override
  public void pollUntilComplete(Context context, Client client, String id) throws Exception {
    var status = getJobStatus(context, client, id);
    while (isJobActive(status)) {
      if (context.awaitCancellation(Duration.ofSeconds(10))) {
        throw new IllegalStateException("Airflow asked the task to stop");
      }
      status = getJobStatus(context, client, id);
    }
    if (!isJobSucceeded(status)) throw new IllegalStateException("Spark job ended as " + status);
  }

  @Override
  public Void getJobResult(Context context, Client client, String id) { return null; }
}
```

Annotation style:

```java
import org.apache.airflow.sdk.*;

@Airflow.Dag(id = "spark_annotation")
public class SparkAnnotationDag {
  @Airflow.Task(id = "run_spark")
  public void runSpark(Context context, Client client) throws Exception {
    var options = ResumableOptions.defaults().externalIdKey("spark_app_id");
    ResumableJobs.execute(context, client, new SparkJob(), options);
  }

  // Makes run_spark a StoppableTask, so a kill lets the helper store the job ID.
  @Airflow.OnKill(task = "run_spark")
  public void stopSpark() {}
}
```

Interface style:

```java
import org.apache.airflow.sdk.*;

public class SparkInterfaceDag {
  public static class RunSpark implements StoppableTask {
    @Override
    public void execute(Context context, Client client) throws Exception {
      var options = ResumableOptions.defaults().externalIdKey("spark_app_id");
      ResumableJobs.execute(context, client, new SparkJob(), options);
    }

    @Override
    public void onKill(Context context) {}
  }

  public static DagDef build() {
    var dag = new DagDef("spark_interface");
    dag.task("run_spark", RunSpark.class);
    return dag;
  }
}
```

An operator calls it from `execute` (Java ADR-0012):

```java
import org.apache.airflow.sdk.Client;
import org.apache.airflow.sdk.Context;
import org.apache.airflow.sdk.ResumableJobs;
import org.apache.airflow.sdk.ResumableOptions;
import org.apache.airflow.sdk.provider.ProviderOperator;
import org.apache.airflow.sdk.provider.StoppableOperator;

@ProviderOperator(module = "airflow.providers.java.apache.spark.operators.spark", name = "SparkSubmitOperator")
public class SparkSubmitOperatorImpl implements StoppableOperator<Void> {
  @Override
  public Void execute(Context context, Client client) throws Exception {
    var options = ResumableOptions.defaults().externalIdKey("spark_app_id");
    return ResumableJobs.execute(context, client, new SparkJob(), options);
  }

  @Override
  public void onKill(Context context, Client client) {}
}
```

## Signature

```java
public interface ResumableJob<I, R> {
  /** The class the stored ID is decoded into. */
  Class<I> idType();

  I submitJob(Context context, Client client) throws Exception;

  String getJobStatus(Context context, Client client, I id) throws Exception;

  boolean isJobActive(String status);

  boolean isJobSucceeded(String status);

  /** Throws if the job fails, or if the task is asked to stop. */
  void pollUntilComplete(Context context, Client client, I id) throws Exception;

  R getJobResult(Context context, Client client, I id) throws Exception;
}

/** Optional. A ResumableJob that can resume a failed job also implements it. */
public interface FailedJobResumer<I> {
  /** Returns the ID to poll, or {@code null} to submit a new job. */
  I resumeFailedJob(Context context, Client client, I id, String status) throws Exception;
}

/** Every setter returns a copy. */
public final class ResumableOptions {
  public static ResumableOptions defaults();

  public ResumableOptions externalIdKey(String key); // default "remote_job_id"

  public ResumableOptions durable(boolean durable); // default true

  public ResumableOptions resumeOnRetry(boolean resumeOnRetry); // default true

  public ResumableOptions resumeStatusChecks(int checks); // default 3

  public ResumableOptions resumeStatusCheckInterval(Duration interval); // default 10 seconds
}

public final class ResumableJobs {
  public static <I, R> R execute(
      Context context, Client client, ResumableJob<I, R> job) throws Exception;

  public static <I, R> R execute(
      Context context, Client client, ResumableJob<I, R> job, ResumableOptions options) throws Exception;
}
```

## Consequences

The helper reads the try number from `context.ti` for the `__airflow_durable__` record and uses
`Client.taskStateStore` for the ID.
