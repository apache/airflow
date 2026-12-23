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
   `@Param` fields for its arguments. `name`, the Python class name, is required. The annotation processor generates
   the Dag-side binding under that name in the operator's package, with a builder per `@Param`. A processor cannot
   generate a type that exists, so the annotated class has another simple name, such as `S3KeySensorImpl` for
   `S3KeySensor`. The processor also writes each operator's argument schema into `provider.json`, which is the
   provider's operator spec (core ADR-0026). A binding for an operator that Python implements has the same shape
   (core ADR-0025).
4. A provider jar carries `META-INF/airflow/provider.json`. The registry reads it from the bundle's jars and from each
   directory under `java_providers_path`, which gets its own `URLClassLoader`. It loads a class by name on first use.
   A hook class has a public `(Client, String connId)` constructor, so the registry can build it.
5. The provider runner is a second main class of the SDK jar, `org.apache.airflow.sdk.execution.ProviderRunner`. The
   Java coordinator starts it, in place of looking for a bundle, when the run context has `provider_operator`, such
   as for a Python Dag's task. The runner sets the provider's class loader as the thread context class loader while
   the operator runs, because `DriverManager` finds JDBC drivers through it.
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
  /** The Python class name. It names the generated binding, so it differs from the annotated class's simple name. */
  String name();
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
```

```java
package org.apache.airflow.sdk;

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
{"provider": "java.jdbc",
 "pythonPackage": "apache-airflow-providers-java-jdbc",
 "operators": {"airflow.providers.java.jdbc.operators.jdbc.JdbcQueryOperator":
               "org.apache.airflow.providers.jdbc.operators.JdbcQuery"},
 "hooks": {"jdbc": "org.apache.airflow.providers.jdbc.hooks.JdbcHook"}}
```

## Example

The provider's hook and operator. The hook reads the `jdbc` connection that the Python `jdbc` provider defines, whose
host is the JDBC URL:

```java
package org.apache.airflow.providers.jdbc.hooks;

public final class JdbcHook extends Hook<java.sql.Connection> {
  public JdbcHook(Client client) {
    this(client, "jdbc_default");
  }

  public JdbcHook(Client client, String connId) {
    super(client, connId, Set.of("jdbc"));
  }

  @Override
  public java.sql.Connection getConn() throws SQLException {
    var conn = getConnection();
    return DriverManager.getConnection(conn.host, conn.login, conn.password);
  }
}
```

```java
package org.apache.airflow.providers.jdbc.operators;

@ProviderOperator(module = "airflow.providers.java.jdbc.operators.jdbc", name = "JdbcQueryOperator")
public class JdbcQuery implements Operator<List<List<Object>>> {
  @Param(required = true, templated = true)
  public String sql;

  @Param public String jdbcConnId = "jdbc_default";

  @Override
  public List<List<Object>> execute(Context context, Client client) throws SQLException {
    try (var conn = new JdbcHook(client, jdbcConnId).getConn();
        var rows = conn.createStatement().executeQuery(sql)) {
      var result = new ArrayList<List<Object>>();
      int columns = rows.getMetaData().getColumnCount();
      while (rows.next()) {
        var row = new ArrayList<Object>(columns);
        for (int i = 1; i <= columns; i++) {
          row.add(rows.getObject(i));
        }
        result.add(row);
      }
      return result;
    }
  }
}
```

The processor generates `org.apache.airflow.providers.jdbc.operators.JdbcQueryOperator`. A Dag definition adds
`implementation("org.apache.airflow:airflow-provider-jdbc:<version>")` and the vendor driver to its build. The bundle
carries the jars, so workers need nothing more. Annotation style:

```java
@Airflow.Dag(id = "ledger_report", schedule = "@daily")
public class LedgerReportAnnotation {
  @Airflow.Task(id = "daily_totals")
  public OperatorTask<List<List<Object>>> dailyTotals() {
    return JdbcQueryOperator.builder()
        .sql("SELECT account, SUM(amount) FROM ledger WHERE day = DATE '{{ ds }}' GROUP BY account")
        .jdbcConnId("ledger_db2")
        .build();
  }

  @Airflow.Task(id = "count_entries")
  public long countEntries(Client client) throws SQLException {
    try (var conn = new JdbcHook(client, "ledger_db2").getConn();
        var rows = conn.createStatement().executeQuery("SELECT COUNT(*) FROM ledger")) {
      rows.next();
      return rows.getLong(1);
    }
  }
}
```

Interface style:

```java
public class LedgerReportInterface {
  public static class CountEntries implements Task {
    @Override
    public void execute(Context context, Client client) throws Exception {
      try (var conn = new JdbcHook(client, "ledger_db2").getConn();
          var rows = conn.createStatement().executeQuery("SELECT COUNT(*) FROM ledger")) {
        rows.next();
        client.setXCom(rows.getLong(1));
      }
    }
  }

  public static DagDef build() {
    var dag = new DagDef("ledger_report").config("schedule", "@daily");
    dag.task("daily_totals", JdbcQueryOperator.builder()
        .sql("SELECT account, SUM(amount) FROM ledger WHERE day = DATE '{{ ds }}' GROUP BY account")
        .jdbcConnId("ledger_db2")
        .build());
    dag.task("count_entries", CountEntries.class);
    return dag;
  }
}
```

## Provider runner

For Python Dags and other SDKs, the worker image puts the SDK jars in `sdk/` and each provider's jars in their own
directory under `java_providers_path`:

```
/opt/airflow/java-providers/sdk/...
/opt/airflow/java-providers/jdbc/airflow-provider-jdbc-<version>.jar
/opt/airflow/java-providers/jdbc/db2jcc-<version>.jar
```

```
Java coordinator    TIRunContext.provider_operator is set
  java -cp '<java_providers_path>/sdk/*' org.apache.airflow.sdk.execution.ProviderRunner
    read META-INF/airflow/provider.json of each directory      one URLClassLoader each, no class initialized
    load provider_operator's class path                         from its provider's class loader
    build it, set its @Param fields, then run it as Java ADR-0012 describes
      thread context class loader = the provider's loader      while it runs, so DriverManager finds the driver jar
```

## Consequences

- Two providers in `java_providers_path` can use different versions of one library. Inside one bundle they share a
  classpath, as any Java application does: the first jar wins, and the Dag project's build relocates one copy when
  the versions are incompatible.
