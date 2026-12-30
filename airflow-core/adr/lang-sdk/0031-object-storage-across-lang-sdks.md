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

# ADR-0031: Object Storage Across Lang SDKs

## Status

Proposed. It builds on ADR-0026 (providers and hooks). The library behind each storage backend stays open until the
spike below reports.

## Context

Python's [Object Storage](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/objectstorage.html)
has three layers:

```
airflow.sdk.ObjectStoragePath   protocol, conn_id and path; the Task SDK only depends on fsspec
        |  attach(protocol, conn_id).fs, resolved on first use
        v
provider fs module              listed under `filesystems:` in provider.yaml; exports `schemes` and
        |                       get_fs(conn_id, storage_options), which authenticates through a hook
        v
s3fs, gcsfs, adlfs, ...         the storage library, a provider dependency or extra (`providers-amazon[s3fs]`)
```

An fs module serves one storage service, and `schemes` lists that service's aliases: `["s3", "s3a", "s3n"]` for
amazon, `["gs", "gcs"]` for google. The registry maps every alias to the module's `get_fs`. A provider can ship
more than one fs module: microsoft.azure has `adls` and `msgraph`.

The TypeScript, Go and Java SDKs report `object-store` as unsupported. fsspec only exists in Python. Running the I/O
in the Python sidecar would send every byte over two msgpack hops, and tie long transfers to the sidecar's lifecycle.

## Decision

1. **`ObjectStoragePath` lives in each SDK's main package:** `@apache-airflow/ts-sdk`, the Go `airflow` package and
   `org.apache.airflow.sdk`. It parses `protocol://conn_id@container/key`, and a `connId` option overrides the one in
   the URL. It has no storage dependency, so a Dag definition can build paths while it is parsed.
2. **A path crosses XCom as the Python serde envelope.** A task that returns a path pushes:

   ```json
   {"__classname__": "airflow.sdk.io.path.ObjectStoragePath", "__version__": 1,
    "__data__": {"path": "s3://aws_default@bucket/key", "conn_id": "aws_default", "kwargs": {}}}
   ```

   A runtime decodes the same envelope from an XCom pull or an argument binding, so paths pass between Python and
   Lang SDK tasks in both directions. `kwargs` holds storage options. Decoding a path never fails because of them, and
   the path is pushed again with the same `kwargs`.
3. **The SDK owns a small filesystem interface, as fsspec does for Python:** `stat`, `exists`, `list`, `openRead`
   and `openWrite` (streams), `delete`, `mkdir`, `copy` and `move`. The path's I/O methods call it. The filesystem's
   `copy` and `move` take two paths of its own store, so a path's `copy` and `move` call them only when both paths
   have the same backend and connection ID. Otherwise the SDK streams between the two stores (decision 4).
4. **Between stores, `copy` and `move` follow Python's `ObjectStoragePath`:**

   ```
   expand the source           a directory needs `recursive`, which Python ignores here; skip empty directories
   check every target key      fail before the first write if one resolves outside the destination directory
   stream each object          openRead -> openWrite; into a directory, the target keeps the object's full source key
   move only: delete           the source objects that were copied, after all of them are copied
   ```

   `move` is not atomic. If a delete fails, the task fails and the source stays behind, complete or in part. The copies
   stay too, and a retry overwrites them. Python deletes the source path itself, which can fail for a directory after
   everything was copied. The Lang SDKs delete the copied objects one by one.
5. **An object appears only when its write stream is closed.** A write that fails is aborted and publishes nothing, and
   so is one whose task is cancelled. Closing a stream after the cancel aborts it and fails, so a cancelled task cannot
   return a path to an object that does not exist. A task that opens a stream itself aborts it on its own errors. The
   built-in `file` backend writes to a temporary file and renames it on close. Python is weaker here: fsspec closes the
   file when a `with` block raises, which publishes what was written so far.
6. **The provider's storage backend is the only plug point, as in Python.** A backend serves one storage service, and
   builds a filesystem from a connection ID and storage options. Its provider registers it in the ADR-0026 registry
   under each scheme of the service, so `s3a://` and `s3://` reach the same backend. `file` is built in.

   ```
   ObjectStoragePath -> registry[scheme] -> provider's storage backend -> provider's hook   (connection mapping)
                                                    |
                                                    +-> a cloud SDK, or OpenDAL             (the I/O)
   ```

   The hook maps the connection, so a provider has one mapping for its operators and its storage. The library that does
   the I/O is the backend's own choice. OpenDAL is one of them, through an optional adapter package per SDK that turns
   an OpenDAL service into a filesystem. The adapter registers no scheme and reads no connection.

   ADR-0026 adds a Lang SDK provider only where its library gives users something the Python provider cannot. Storage
   is an exception: `amazon`, `google` and `microsoft.azure` get a native provider with a hook and a storage backend.
7. **A missing backend fails on the first I/O call.** The error names the scheme and the provider package to install.
   Building a path never fails for this reason.
8. **Connection fields and storage options are handled as in Python, on the first I/O call:**

   | Input | Python | Lang SDK |
   |---|---|---|
   | An `extra` key that the Python provider does not read | Ignored | Ignored |
   | A setting with a value that cannot work, such as an unknown `assume_role_method` or S3 `signer`, or invalid key JSON | The hook or `get_fs` raises | Fails with an error naming the key |
   | An `extra` key that the Python provider reads and the Lang SDK hook does not support yet | Does not occur | Fails with an error naming the key, because the task would otherwise use another identity or endpoint |
   | A path's storage options | `open`, `stat`, `copy` and `move` do not pass them to `get_fs` | The backend applies the ones it knows and ignores the rest |

9. **No Python process is in the data path.** Credentials reach the task process through `getConnection`.

## Candidate libraries

| | TypeScript | Go | Java |
|---|---|---|---|
| [OpenDAL](https://opendal.apache.org/), without `adl`, `msgraph` and `sharepoint` | `opendal` on npm (0.50.0); a prebuilt package per platform, about 95 MB unpacked for `linux-x64-gnu`; no `sftp` | the [Go binding](https://pkg.go.dev/github.com/apache/opendal/bindings/go@v0.2.0) (v0.2.0), which embeds a native library on supported platforms and needs Go 1.26 | `org.apache.opendal:opendal` (0.48.3) plus a jar per platform, about 26 MB for `linux-x86_64` |
| Cloud SDK | the cloud SDKs (`@aws-sdk/client-s3`, `@google-cloud/storage`, `@azure/storage-blob`) | Go CDK [`gocloud.dev/blob`](https://pkg.go.dev/gocloud.dev/blob): `s3blob`, `gcsblob`, `azureblob`; pure Go | NIO `FileSystemProvider` implementations: `aws-java-nio-spi-for-s3`, `google-cloud-nio`, `azure-storage-blob-nio` (beta) |

## Spike

Each SDK builds the `s3`, `gcs` and `abfs` backends on OpenDAL and on the cloud SDK, and runs them against emulators:

1. **Connection mapping.** Map the `aws`, `google_cloud_platform` and `wasb`/`adls` connection fields that
   `getConnection` returns, in the hook. List the fields that do not map to each library, such as SAML assume-role, a
   GCP key in Secret Manager (`key_secret_name`), `impersonation_chain` and the custom S3 signer.
2. **Packaging.** Install the package, check the error when it is missing, and measure the size it adds. For Go,
   check that the backend fits the self-contained executable bundle, and that OpenDAL's embedded library has the
   `azdls` and `sftp` services.
3. **Streaming.** Read and write a 1 GB object with bounded memory, and stop a transfer when the task is killed.
4. **XCom.** Pass a path from a Python task to a Lang SDK task and back.

The per-SDK ADRs record the results and the chosen library per backend.

## Consequences

- Every SDK writes the same path value and the same XCom shape.
- The connection mapping is still written once per language, in each provider's hook. Reading credentials in the sidecar
  (see Alternatives) is the only option that removes it.
- Reading or writing `s3://` needs the SDK's `amazon` provider, as it needs `apache-airflow-providers-amazon` in Python.
- Behavior can differ from fsspec, for example in listing or in default storage class. Backend tests compare
  against Python on the same bucket.
- `path.fs`, `sign()`, `checksum()`, `read_block()` and `ukey()` are not part of the interface yet.
- An SDK reports `object-store` as supported once its `amazon` provider ships an `s3` backend.

## Alternatives

- **An SDK-owned storage package on OpenDAL, next to the providers.** It needs no provider, but it repeats the
  connection mapping of each provider's hook, and adds a second way to register a scheme. Rejected.
- **Run the I/O in the Python sidecar.** This would cover every fsspec scheme, but every byte crosses two msgpack
  hops and transfers depend on the sidecar's lifecycle. Rejected.
- **Resolve credentials in the sidecar.** A Python provider would turn the connection into library configuration,
  so there would be one mapping instead of one per SDK, and SAML and Secret Manager would work. This is kept as the
  fallback if the spike shows the mapping gaps matter.
- **No support.** Users would call OpenDAL with `getConnection` themselves. There would be no XCom interop, and every
  user would write their own mapping.
