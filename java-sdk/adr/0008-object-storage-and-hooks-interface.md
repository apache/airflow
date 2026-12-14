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

# ADR-0008: Java Object Storage and Hooks Interface

## Status

Proposed. The storage library, the metadata format and the artifact layout wait for the spike in
[ADR-0023](../../airflow-core/adr/lang-sdk/0023-object-storage-across-lang-sdks.md) and
[ADR-0024](../../airflow-core/adr/lang-sdk/0024-hooks-operators-and-provider-packages-across-lang-sdks.md).

## Context

ADR-0023 defines the path value, its XCom shape and the filesystem interface. ADR-0024 defines hooks, the operator
lifecycle and provider metadata. This ADR records the Java spelling.

## Decision

1. `org.apache.airflow.sdk.ObjectStoragePath` lives in the SDK artifact and has no storage dependency.
2. Backends are found with `ServiceLoader` through `org.apache.airflow.sdk.storage.StorageBackend`. Provider jars are
   optional artifacts, for example `org.apache.airflow:airflow-provider-amazon`.
3. `Hook<C>` is an abstract class. `getConnection()` reads the connection once per task through the `Client` that
   the SDK injects into the task. `getConn()` returns the library client.
4. Streams are `InputStream` and `OutputStream`. Checked failures are `IOException`. A task that is killed gets
   interrupted, and backends stop the transfer.
5. Operator lifecycle methods are interface default methods: `preExecute`, `postExecute` and `onKill`.

## Example

```java
static final ObjectStoragePath BASE = ObjectStoragePath.of("s3://aws_default@airflow-tutorial-data/");

@Airflow.Task
public ObjectStoragePath getAirQualityData(Client client) throws IOException {
  var path = BASE.resolve("air_quality.parquet");
  BASE.mkdir(MkdirOption.EXIST_OK);
  try (var out = path.openOutputStream()) {
    writeParquet(rows, out);
  }
  return path; // pushed as the Python ObjectStoragePath envelope
}
```

Without a backend for `s3` on the classpath, `openOutputStream` throws `NoStorageBackendException`, which names the
artifact to add.

## Signature

```java
public final class ObjectStoragePath {
  public static ObjectStoragePath of(String url);
  public static ObjectStoragePath of(String url, String connId, Map<String, Object> storageOptions);
  public String protocol();
  public Optional<String> connId();
  public String container();
  public String key();
  public ObjectStoragePath resolve(String... parts);
  public boolean exists() throws IOException;
  public FileInfo stat() throws IOException;
  public Stream<ObjectStoragePath> list() throws IOException;
  public InputStream openInputStream() throws IOException;
  public OutputStream openOutputStream() throws IOException;
  public byte[] readBytes() throws IOException;
  public void writeBytes(byte[] data) throws IOException;
  public void mkdir(MkdirOption... options) throws IOException;
  public void delete() throws IOException;
  public void copyTo(ObjectStoragePath dst) throws IOException;
  public void moveTo(ObjectStoragePath dst) throws IOException;
}

public interface StorageBackend {
  Set<String> schemes();
  FileSystem fileSystem(String connId, Map<String, Object> storageOptions) throws IOException;
}

public abstract class Hook<C> {
  protected Hook(Client client, String connId);
  protected Connection getConnection();
  public abstract C getConn() throws IOException;
}
```

## Spike

- Compare OpenDAL (`org.apache.opendal:opendal` with a jar per platform, about 26 MB for `linux-x86_64`) with the NIO
  providers (`aws-java-nio-spi-for-s3`, `google-cloud-nio`, `azure-storage-blob-nio`). Backing `FileSystem` with
  `java.nio.file` would let users pass a `Path` to libraries that accept one.
- Check isolation: run two providers that need different AWS SDK versions in one runtime, each with its own
  classloader.
- Check that the bundle jar and the provider directory both serve `ServiceLoader` lookups.

## Consequences

- A Dag definition adds a provider artifact to its build. Otherwise nothing changes.
- If NIO providers are chosen, Java gets the most idiomatic interface of the three SDKs, but with a different
  library per scheme.
