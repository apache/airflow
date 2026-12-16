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

# ADR-0011: Java Providers and Hooks Interface

## Status

Proposed. It records the Java spelling of core ADR-0026.

## Decision

1. `org.apache.airflow.sdk.Hook<C>` is an abstract class. A task passes its injected `Client` to the hook.
2. A provider is the Maven artifact `org.apache.airflow:airflow-provider-<name>`, with the SDK as a `provided`
   dependency. Its classes live in `org.apache.airflow.providers.<name>`.
3. An operator is a class annotated with `@ProviderOperator` that implements `Operator<R>` (Java ADR-0012), with
   `@Param` fields for its arguments. The annotation processor generates its Dag-side binding in the operator's
   package, named after the Python class, with a builder per `@Param`. It also writes each operator's argument schema
   into `provider.json`, which is the provider's operator spec (core ADR-0026). A binding for an operator that Python
   implements has the same shape (core ADR-0025).
4. A provider jar carries `META-INF/airflow/provider.json`. The registry reads it from the bundle's jars and from each
   directory under `java_providers_path`, which gets its own `URLClassLoader`. It loads a class by name on first use.
   A hook class has a public `(Client, String connId)` constructor, so the registry can build it.
5. The provider runner is a second main class of the SDK jar, `org.apache.airflow.sdk.execution.ProviderRunner`. The
   Java coordinator starts it, in place of a bundle, for a task that no bundle declares, such as a Python Dag's task.
6. `OperatorTask.useOperator(classpath, kwargs)` is the untyped escape hatch of core ADR-0025, a static method of
   `org.apache.airflow.sdk.OperatorTask`, because the class path can name an operator implemented in any language.
   `kwargs` takes the Python argument names. A value is a JSON value, an
   `Instant`, a `Duration`, or another task's `TaskRef`.

## Signature

```java
package org.apache.airflow.sdk;

/** Turns an Airflow connection into a client. Build one inside a task. */
public abstract class Hook<C> {
  protected Hook(Client client, String connId, Set<String> connTypes);

  public final String getConnId();

  /** The Python conn_type values this hook accepts. */
  public final Set<String> getConnTypes();

  /** Reads the connection through the task's client, once per hook. */
  protected final Connection getConnection();

  /** Returns the library client, as Python's get_conn() does. */
  public abstract C getConn() throws Exception;
}
```

```java
package org.apache.airflow.sdk.provider;

/** Declares an operator under the Python class path module + "." + name. */
@Retention(RetentionPolicy.RUNTIME) @Target(ElementType.TYPE)
public @interface ProviderOperator {
  /** The Python module. */
  String module();
  /** The Python class name. Empty takes the annotated class's simple name. */
  String name() default "";
  String description() default "";
  boolean canSkipDownstream() default false;
}

/** An operator argument. */
@Retention(RetentionPolicy.RUNTIME) @Target(ElementType.FIELD)
public @interface Param {
  /** The Python argument name. Empty converts the field name to snake_case. */
  String name() default "";
  boolean required() default false;
  boolean templated() default false;
  String description() default "";
  String[] choices() default {};
}

/** What a binding's build() returns. dag.task(id, operatorTask) adds it. */
public interface OperatorTask<R> {
  /** Adds any operator by its Python class path. The arguments take their Python names and are not checked. */
  static OperatorTask<Object> useOperator(String classpath, Map<String, Object> kwargs);
}
```

```java
dag.task("write_report", OperatorTask.useOperator(
    "airflow.providers.amazon.aws.operators.s3.S3CreateObjectOperator",
    Map.of("s3_bucket", "reports", "s3_key", "runs/{{ run_id }}.json", "data", report)));
```

Internal to the runtime:

```java
package org.apache.airflow.sdk.execution;

/** Internal to the runtime; the role of Python's ProvidersManager. */
interface ProviderRegistry {
  /** One entry per META-INF/airflow/provider.json found. Loads no provider class. */
  List<Map<String, Object>> list();

  /** Each lookup loads the class on first use, and throws an error naming the artifact when nothing matches. */
  Class<?> operator(String classpath);

  Hook<?> hook(String connType, Client client, String connId);

  Object storageBackend(String scheme);
}
```

`META-INF/airflow/provider.json`:

```json
{"provider": "java.amazon",
 "pythonPackage": "apache-airflow-providers-java-amazon",
 "operators": {"airflow.providers.java.amazon.operators.s3.S3ListOperator":
               "org.apache.airflow.providers.amazon.operators.S3List"},
 "hooks": {"aws": "org.apache.airflow.providers.amazon.hooks.S3Hook"}}
```

## Example

The provider's hook and operator:

```java
package org.apache.airflow.providers.amazon.hooks;

public final class S3Hook extends Hook<S3Client> {
  public S3Hook(Client client) {
    this(client, "aws_default");
  }

  public S3Hook(Client client, String connId) {
    super(client, connId, Set.of("aws"));
  }

  @Override
  public S3Client getConn() {
    var conn = getConnection();
    return S3Client.builder()
        .credentialsProvider(StaticCredentialsProvider.create(
            AwsBasicCredentials.create(conn.login, conn.password)))
        .build();
  }
}
```

```java
package org.apache.airflow.providers.amazon.operators;

@ProviderOperator(module = "airflow.providers.java.amazon.operators.s3", name = "S3ListOperator")
public class S3List implements Operator<List<String>> {
  @Param(required = true, templated = true)
  public String bucket;

  @Param(templated = true)
  public String prefix = "";

  @Param public String awsConnId = "aws_default";

  @Override
  public List<String> execute(Context context, Client client) {
    try (var s3 = new S3Hook(client, awsConnId).getConn()) {
      var request = ListObjectsV2Request.builder().bucket(bucket).prefix(prefix).build();
      return s3.listObjectsV2(request).contents().stream().map(S3Object::key).collect(Collectors.toList());
    }
  }
}
```

The processor generates `org.apache.airflow.providers.amazon.operators.S3ListOperator`. A Dag definition
adds `implementation("org.apache.airflow:airflow-provider-amazon:<version>")` to its build. The bundle carries
the jar, so workers need nothing more. Annotation style:

```java
@Airflow.Dag(id = "s3_report", schedule = "@daily")
public class S3ReportAnnotation {
  @Airflow.Task(id = "list_reports")
  public OperatorTask<List<String>> listReports() {
    return S3ListOperator.builder().bucket("reports").prefix("daily/{{ ds }}/").build();
  }

  @Airflow.Task(id = "count_reports")
  public int countReports(Client client) {
    try (var s3 = new S3Hook(client).getConn()) {
      var request = ListObjectsV2Request.builder().bucket("reports").prefix("daily/").build();
      return s3.listObjectsV2(request).keyCount();
    }
  }
}
```

Interface style:

```java
public class S3ReportInterface {
  public static class CountReports implements Task {
    @Override
    public void execute(Context context, Client client) {
      try (var s3 = new S3Hook(client).getConn()) {
        var request = ListObjectsV2Request.builder().bucket("reports").prefix("daily/").build();
        client.setXCom(s3.listObjectsV2(request).keyCount());
      }
    }
  }

  public static DagDef build() {
    var dag = new DagDef("s3_report").config("schedule", "@daily");
    dag.task("list_reports", S3ListOperator.builder().bucket("reports").prefix("daily/{{ ds }}/").build());
    dag.task("count_reports", CountReports.class);
    return dag;
  }
}
```

## Provider runner

For Python Dags and other SDKs, the worker image puts the SDK jars in `sdk/` and each provider's jars in their own
directory under `java_providers_path`:

```
/opt/airflow/java-providers/sdk/...
/opt/airflow/java-providers/amazon/airflow-provider-amazon-<version>.jar
```

```
Java coordinator    no bundle declares the task
  java -cp '<java_providers_path>/sdk/*' org.apache.airflow.sdk.execution.ProviderRunner
    read META-INF/airflow/provider.json of each directory      one URLClassLoader each, no class initialized
    load TIRunContext.provider_operator's class path            from its provider's class loader
    build it, set its @Param fields, then run it as Java ADR-0012 describes
```

## Consequences

- Two providers in `java_providers_path` can use different versions of one library. Inside one bundle they share a
  classpath, as any Java application does.
