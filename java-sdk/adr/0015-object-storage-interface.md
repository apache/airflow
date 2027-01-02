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

Proposed. The library behind each backend waits for the spike in core ADR-0031.

## Context

Core ADR-0031 defines the path value, its XCom shape, the filesystem interface and how a provider plugs in a backend.
This ADR records the Java spelling.

## Decision

1. `ObjectStoragePath`, `FileSystem` and `StorageBackend` live in `org.apache.airflow.sdk`. I/O methods take the
   task's `Client`, because Java has no ambient client to read connections from. Methods that move bytes also take its
   `Context`, for the stop check in decision 3.
2. A provider lists its backends by scheme in the `storage` map of `META-INF/airflow/provider.json` (Java ADR-0011). The
   registry loads the class on the first I/O call for its scheme. The class has a public constructor without arguments.
3. Streams are `InputStream` and `OutputStream`, and failures are `IOException`. The runtime does not interrupt a killed
   task, so in a `StoppableTask` or a `StoppableOperator` the SDK checks `Context.isCancelled()` between the chunks of a
   path's streams and throws `IOException`. The write stream is an `AbortableOutputStream`, whose `close()` aborts and
   throws once the task is cancelled, as core ADR-0031 requires. A plain task's JVM exits on SIGTERM, which ends the
   transfer before anything is published. try-with-resources closes the stream when its body throws, so a task that
   writes to one itself calls `abort()` in a `catch` inside the `try`. After `abort()`, `close()` does nothing.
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
  public AbortableOutputStream openOutputStream(Context context, Client client) throws IOException;
  public byte[] readBytes(Context context, Client client) throws IOException;
  public void writeBytes(Context context, Client client, byte[] data) throws IOException;
  public void mkdir(Client client, boolean existOk) throws IOException;
  public void delete(Client client, boolean recursive) throws IOException;
  public void copyTo(Context context, Client client, ObjectStoragePath dst, boolean recursive) throws IOException;
  public void moveTo(Context context, Client client, ObjectStoragePath dst, boolean recursive) throws IOException;
}

public final class FileInfo {
  public FileInfo(String path, OptionalLong size, boolean isDir, Optional<Instant> lastModified);
  public String path();
  public OptionalLong size();
  public boolean isDir();
  public Optional<Instant> lastModified();
}

/**
 * The write stream of a path or a FileSystem. close() publishes the object, abort() drops the upload. Once the task is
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
  void copy(String src, String dst, boolean recursive) throws IOException;
  void move(String src, String dst, boolean recursive) throws IOException;
}

/** Serves one storage service. A provider registers it under each scheme, such as s3, s3a and s3n. */
public interface StorageBackend {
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

## Storage backend

`org.apache.airflow:airflow-provider-amazon` builds its backend on the provider's hook (Java ADR-0011):

```java
package org.apache.airflow.providers.amazon.storage;

public final class S3StorageBackend implements StorageBackend {
  @Override
  public FileSystem fileSystem(Client client, String connId, Map<String, Object> storageOptions) throws IOException {
    return S3FileSystem.create(new S3Hook(client, connId).getConn(), storageOptions);
  }
}
```

`META-INF/airflow/provider.json`:

```json
{"provider": "java.amazon",
 "storage": {"s3": "org.apache.airflow.providers.amazon.storage.S3StorageBackend",
             "s3a": "org.apache.airflow.providers.amazon.storage.S3StorageBackend",
             "s3n": "org.apache.airflow.providers.amazon.storage.S3StorageBackend"}}
```

A backend on OpenDAL returns the filesystem of the optional adapter artifact, `org.apache.airflow:airflow-sdk-opendal`.
It asks its hook for the region, endpoint and credentials, and passes them as OpenDAL config:

```java
public final class OpenDalFileSystem implements FileSystem {
  /** service is the OpenDAL scheme, such as "s3" or "azdls". config returns the service's config for a container. */
  public static OpenDalFileSystem of(String service, Function<String, Map<String, String>> config);
}
```

## Spike

- Build the backends on both libraries. Compare OpenDAL (`org.apache.opendal:opendal` with a jar per platform, about 26
  MB for `linux-x86_64`) with the NIO providers (`aws-java-nio-spi-for-s3`, `google-cloud-nio`,
  `azure-storage-blob-nio`).
- Check that the registry finds a backend in the bundle jar and in the provider directory.
- Check that a transfer in a `StoppableTask` stops when `Context.isCancelled()` turns true, and that `close()` then
  throws `IOException` and leaves no object in the store.

## Consequences

- A Dag definition adds one artifact to its build. Otherwise nothing changes.
