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

# ADR-0015: Java Object Storage Interface

## Status

Proposed. The library and the packaging option wait for the spike in core ADR-0031.

## Context

Core ADR-0031 defines the path value, its XCom shape, the filesystem interface and the two packaging options. This
ADR records the Java spelling.

## Decision

1. `ObjectStoragePath`, `FileSystem` and `StorageBackend` live in `org.apache.airflow.sdk`. I/O methods take the
   task's `Client`, because Java has no ambient client to read connections from. Methods that move bytes also take its
   `Context`, for the stop check in decision 3.
2. Backends are found with `ServiceLoader` through `org.apache.airflow.sdk.StorageBackend`, from the
   `org.apache.airflow:airflow-sdk-storage` artifact for option A or a provider artifact such as
   `org.apache.airflow:airflow-provider-amazon` for option B.
3. Streams are `InputStream` and `OutputStream`, and failures are `IOException`. The runtime does not interrupt a
   killed task, so in a `StoppableTask` the SDK checks `Context.isCancelled()` between the chunks of a path's streams
   and throws `IOException`. Once the task is cancelled, the write stream's `close()` aborts the upload instead of
   publishing it and throws `IOException`. A killed task then leaves no truncated object, and a task cancelled just
   before `close()` cannot return a path to an object that does not exist. A plain task's JVM exits on SIGTERM, which
   ends the transfer.
4. The runtime writes a returned or pushed path as the Python envelope, and decodes envelopes in XCom pulls and
   argument bindings.

## Signature

Method bodies are omitted.

```java
public final class ObjectStoragePath {
  private ObjectStoragePath() {}
  public static ObjectStoragePath of(String url);
  public static ObjectStoragePath of(String url, String connId, Map<String, Object> storageOptions);
  public String protocol();
  public Optional<String> connId();
  public String container();
  public String key();
  public Map<String, Object> storageOptions();
  public String name();
  public ObjectStoragePath parent();
  public ObjectStoragePath resolve(String... parts);
  @Override public String toString();
  public boolean exists(Client client) throws IOException;
  public FileInfo stat(Client client) throws IOException;
  public Stream<ObjectStoragePath> list(Client client) throws IOException;
  public InputStream openInputStream(Context context, Client client) throws IOException;
  public OutputStream openOutputStream(Context context, Client client) throws IOException;
  public byte[] readBytes(Context context, Client client) throws IOException;
  public void writeBytes(Context context, Client client, byte[] data) throws IOException;
  public void mkdir(Client client, boolean existOk) throws IOException;
  public void delete(Client client, boolean recursive) throws IOException;
  public void copyTo(Context context, Client client, ObjectStoragePath dst) throws IOException;
  public void moveTo(Context context, Client client, ObjectStoragePath dst) throws IOException;
}

public final class FileInfo {
  public FileInfo(String path, OptionalLong size, boolean isDir, Optional<Instant> lastModified);
  public String path();
  public OptionalLong size();
  public boolean isDir();
  public Optional<Instant> lastModified();
}

/**
 * The write stream of a FileSystem. close() publishes the object, abort() drops the upload. Once the task is
 * cancelled, the stream the SDK returns calls abort() from close() and throws IOException.
 */
public abstract class AbortableOutputStream extends OutputStream {
  public abstract void abort() throws IOException;
}

/** Paths are container/key, as in fsspec. */
public interface FileSystem {
  FileInfo stat(String path) throws IOException;
  boolean exists(String path) throws IOException;
  Stream<FileInfo> list(String path) throws IOException;
  InputStream openInputStream(String path) throws IOException;
  AbortableOutputStream openOutputStream(String path) throws IOException;
  void delete(String path, boolean recursive) throws IOException;
  void mkdir(String path, boolean existOk) throws IOException;
  void copy(String src, String dst) throws IOException;
  void move(String src, String dst) throws IOException;
}

/** Serves one storage service; found with ServiceLoader. schemes() lists its aliases, such as s3, s3a and s3n. */
public interface StorageBackend {
  Set<String> schemes();
  FileSystem fileSystem(Client client, String connId, Map<String, Object> storageOptions) throws IOException;
}

public final class NoStorageBackendException extends IOException {
  public NoStorageBackendException(String scheme);
  public String scheme();
}
```

## Example

Annotation style:

```java
import java.io.IOException;
import org.apache.airflow.sdk.*;

@Airflow.Dag(id = "air_quality", schedule = "@daily", queue = "java")
public class AirQuality {
  static final ObjectStoragePath BASE = ObjectStoragePath.of("s3://aws_default@airflow-tutorial-data/");

  @Airflow.Task(id = "get_air_quality_data")
  public ObjectStoragePath getAirQualityData(Context context, Client client) throws IOException {
    var path = BASE.resolve("air_quality.json");
    BASE.mkdir(client, true);
    path.writeBytes(context, client, Rows.fetch());
    return path; // pushed as the Python ObjectStoragePath envelope
  }
}
```

Interface style:

```java
import org.apache.airflow.sdk.*;

public class AirQualityInterface {
  static final ObjectStoragePath BASE = ObjectStoragePath.of("s3://aws_default@airflow-tutorial-data/");

  public static class GetAirQualityData implements Task {
    @Override
    public void execute(Context context, Client client) throws Exception {
      var path = BASE.resolve("air_quality.json");
      BASE.mkdir(client, true);
      path.writeBytes(context, client, Rows.fetch());
      client.setXCom(path);
    }
  }

  public static DagDef build() {
    var dag = new DagDef("air_quality").config("schedule", "@daily").config("queue", "java");
    dag.task("get_air_quality_data", GetAirQualityData.class);
    return dag;
  }
}
```

Without a backend for `s3` on the classpath, `writeBytes` throws `NoStorageBackendException`, which names the
artifact to add.

## Options

Option A, `org.apache.airflow:airflow-sdk-storage`: one generic backend per OpenDAL service, each listed in
`META-INF/services/org.apache.airflow.sdk.StorageBackend`. A service lists the connection `extra` keys it maps in
`extraFields()`. `fileSystem` parses `extra` for `config` and throws an error that names any other key or any storage
option, as core ADR-0031 requires.

```java
/** Maps Airflow connections to one OpenDAL service. */
public abstract class OpenDalBackend implements StorageBackend {
  /** OpenDAL scheme, such as "s3", "gcs" or "azblob". */
  protected abstract String service();
  protected abstract Set<String> connTypes();
  /** The connection extra keys that config maps. */
  protected abstract Set<String> extraFields();
  protected abstract Map<String, String> config(
      Connection conn, Map<String, Object> extra, String container);
  @Override
  public final FileSystem fileSystem(Client client, String connId, Map<String, Object> storageOptions) throws IOException;
}
```

```java
public final class S3Backend extends OpenDalBackend {
  @Override
  public Set<String> schemes() {
    return Set.of("s3", "s3a", "s3n");
  }

  @Override
  protected String service() {
    return "s3";
  }

  @Override
  protected Set<String> connTypes() {
    return Set.of("aws");
  }

  @Override
  protected Set<String> extraFields() {
    return Set.of("region_name");
  }

  @Override
  protected Map<String, String> config(Connection conn, Map<String, Object> extra, String container) {
    return Map.of(
        "bucket", container,
        "region", Objects.toString(extra.get("region_name"), ""),
        "access_key_id", Objects.toString(conn.login, ""),
        "secret_access_key", Objects.toString(conn.password, ""));
  }
}
```

Option B, `org.apache.airflow:airflow-provider-amazon`: a backend built on the provider's hook (ADR-0011).

```java
public final class S3StorageBackend implements StorageBackend {
  @Override
  public Set<String> schemes() {
    return Set.of("s3", "s3a", "s3n");
  }

  @Override
  public FileSystem fileSystem(Client client, String connId, Map<String, Object> storageOptions) {
    return S3FileSystem.create(new S3Hook(client, connId).getConn(), storageOptions);
  }
}
```

## Spike

- Compare OpenDAL (`org.apache.opendal:opendal` with a jar per platform, about 26 MB for `linux-x86_64`) with the NIO
  providers (`aws-java-nio-spi-for-s3`, `google-cloud-nio`, `azure-storage-blob-nio`).
- Check that the bundle jar and the provider directory both serve `ServiceLoader` lookups.
- Check that a transfer in a `StoppableTask` stops when `Context.isCancelled()` turns true, and that `close()` then
  throws `IOException` and leaves no object in the store.

## Consequences

- A Dag definition adds one artifact to its build. Otherwise nothing changes.
