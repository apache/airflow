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

1. A job implements `ResumableJob<I, R>`. `resumeFailedJob` is a default method that returns `null`, which submits a
   new job.
2. `ResumableJobs.execute(context, client, job)` runs it and returns the job result. An overload takes
   `ResumableOptions`, built with `ResumableOptions.builder()`.
3. The job ID type `I` must serialize to JSON, as any task state store value does.

## Example

A job, used by both authoring styles:

```java
import org.apache.airflow.sdk.ResumableJob;

class SparkJob implements ResumableJob<String, Void> {
  public String submitJob() { return spark.submit(appSpec); }
  public String getJobStatus(String id) { return spark.status(id); }
  public boolean isJobActive(String status) { return status.equals("SUBMITTED") || status.equals("RUNNING"); }
  public boolean isJobSucceeded(String status) { return status.equals("FINISHED"); }
  public void pollUntilComplete(String id) { spark.waitFor(id); }
  public Void getJobResult(String id) { return null; }
}
```

Annotation style:

```java
import org.apache.airflow.sdk.*;

@Airflow.Dag(id = "spark_annotation")
public class SparkAnnotationDag {
  @Airflow.Task(id = "run_spark")
  public void runSpark(Context context, Client client) throws Exception {
    var options = ResumableOptions.builder().externalIdKey("spark_app_id").build();
    ResumableJobs.execute(context, client, new SparkJob(), options);
  }
}
```

Interface style:

```java
import org.apache.airflow.sdk.*;

public class SparkInterfaceDag {
  public static class RunSpark implements Task {
    @Override
    public void execute(Context context, Client client) throws Exception {
      var options = ResumableOptions.builder().externalIdKey("spark_app_id").build();
      ResumableJobs.execute(context, client, new SparkJob(), options);
    }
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
import org.apache.airflow.sdk.provider.Operator;
import org.apache.airflow.sdk.provider.ProviderOperator;

@ProviderOperator(module = "airflow.providers.java.apache.spark.operators.spark")
public class SparkSubmitOperator implements Operator<Void> {
  @Override
  public Void execute(Context context, Client client) throws Exception {
    var options = ResumableOptions.builder().externalIdKey("spark_app_id").build();
    return ResumableJobs.execute(context, client, new SparkJob(), options);
  }
}
```

## Signature

```java
public interface ResumableJob<I, R> {
  I submitJob() throws Exception;

  String getJobStatus(I id) throws Exception;

  boolean isJobActive(String status);

  boolean isJobSucceeded(String status);

  void pollUntilComplete(I id) throws Exception;

  R getJobResult(I id) throws Exception;

  /** Returns the ID to poll, or {@code null} to submit a new job. */
  default I resumeFailedJob(I id, String status) throws Exception {
    return null;
  }
}

public final class ResumableOptions {
  public static Builder builder();

  public String externalIdKey(); // default "remote_job_id"

  public boolean durable(); // default true

  public boolean resumeOnRetry(); // default true

  public static final class Builder {
    public Builder externalIdKey(String key);

    public Builder durable(boolean durable);

    public Builder resumeOnRetry(boolean resumeOnRetry);

    public ResumableOptions build();
  }
}

public final class ResumableJobs {
  public static <I, R> R execute(Context context, Client client, ResumableJob<I, R> job) throws Exception;

  public static <I, R> R execute(
      Context context, Client client, ResumableJob<I, R> job, ResumableOptions options) throws Exception;
}
```

## Consequences

The helper reads the try number from `context.ti` for the `__airflow_durable__` record and uses
`Client.taskStateStore` for the ID.
