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

# ADR-0023: Object Storage Across Lang SDKs

## Status

Proposed. It builds on [ADR-0024](0024-hooks-operators-and-provider-packages-across-lang-sdks.md). The storage library
and the package layout stay open until the spike below reports.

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

Python covers `file`/`local` itself, and providers add `s3`/`s3a`/`s3n` (amazon), `gs`/`gcs` (google),
`abfs`/`abfss`/`adl` and `msgraph`/`sharepoint`/`onedrive`/`msgd` (microsoft.azure), and `sftp`/`ssh` (sftp).

The TypeScript, Go and Java SDKs report `object-store` as unsupported. fsspec only exists in Python. Running the I/O
in the Python sidecar would send every byte from the runtime to the supervisor to the sidecar over msgpack, and tie
long transfers to the sidecar's lifecycle.

## Decision

1. **Each SDK's core package has an `ObjectStoragePath` value type.** It parses `protocol://conn_id@container/key`,
   and a `connId` option overrides the one in the URL. It joins, names and prints paths. It has no storage
   dependency, so a Dag definition can build paths while it is parsed, as Python does.
2. **A path crosses XCom as the Python serde envelope.** A task that returns a path pushes:

   ```json
   {"__classname__": "airflow.sdk.io.path.ObjectStoragePath", "__version__": 1,
    "__data__": {"path": "s3://aws_default@bucket/key", "conn_id": "aws_default", "kwargs": {}}}
   ```

   A runtime decodes the same envelope from an XCom pull or an argument binding. A Python task gets a real
   `ObjectStoragePath` from a Lang SDK task, and the reverse. `kwargs` holds storage options.
3. **The SDK owns a small filesystem interface, as fsspec does for Python.** It has `stat`, `exists`, `list`,
   `openRead` and `openWrite` (streams), `delete`, `mkdir`, `copy` and `move`. The path's I/O methods, such as
   `readBytes`, `writeText` and `iterdir`, call it. A copy between two stores streams through the task.
4. **A storage backend builds a filesystem from a connection.** It plays the role of Python's
   `get_fs(conn_id, storage_options)`: it reads the connection through a hook
   ([ADR-0024](0024-hooks-operators-and-provider-packages-across-lang-sdks.md)), maps it to its library's configuration, and
   returns a filesystem for its schemes. `file` is built in. Other backends are found as ADR-0024 finds provider
   code, and load on the first I/O call.
5. **A missing backend fails on the first I/O call.** The error names the scheme and the package to install.
   Building a path never fails for this reason.
6. **No Python process is in the data path.** Credentials reach the task process, as `getConnection` already
   allows.
7. **Each SDK picks its storage library after the spike.** Decision 3 keeps the library behind a backend, so one
   SDK may use OpenDAL for one scheme and a native library for another.

## Candidate libraries

| | TypeScript | Go | Java |
|---|---|---|---|
| [OpenDAL](https://opendal.apache.org/) | `opendal` on npm (0.50.0); a prebuilt package per platform, about 95 MB unpacked for `linux-x64-gnu` | the Go binding plus one `opendal-go-services` module per service; loads a native library at run time | `org.apache.opendal:opendal` (0.48.3) plus a jar per platform, about 26 MB for `linux-x86_64` |
| Native | no common abstraction: the cloud SDKs (`@aws-sdk/client-s3`, `@google-cloud/storage`, `@azure/storage-blob`), or FlyDrive (local, S3, GCS) | Go CDK [`gocloud.dev/blob`](https://pkg.go.dev/gocloud.dev/blob): `s3blob`, `gcsblob`, `azureblob`, `fileblob`; pure Go, drivers register by import | NIO `FileSystemProvider` implementations: `aws-java-nio-spi-for-s3`, `google-cloud-nio`, `azure-storage-blob-nio` (beta) |

OpenDAL has services for `file`, `s3`, `gcs` and `abfs` (`azdls`) in Node and Java. The Go services have no `azdls`,
`sftp` or `onedrive`. No binding covers `adl` (Azure Data Lake Gen1), `sharepoint` or `msgraph`. Apache jclouds, the
older Java blob store library, was retired in 2025, and its Attic page points users to OpenDAL.

## Spike

Each SDK runs the same checks against `s3`, `gcs` and `abfs` emulators, once with OpenDAL and once with the native
candidate:

1. **Connection mapping.** Map the `aws`, `google_cloud_platform` and `wasb`/`adls` connection fields that
   `getConnection` returns to the library's configuration. List the fields that do not map, such as SAML
   assume-role, a GCP key in Secret Manager (`key_secret_name`), `impersonation_chain` and the custom S3 signer.
2. **Packaging.** Install the backend as an optional package, check the error when it is missing, and measure the
   size it adds. For Go, check that the backend fits the self-contained executable bundle.
3. **Streaming.** Read and write a 1 GB object with bounded memory, and stop a transfer when the task is killed.
4. **XCom.** Pass a path from a Python task to a Lang SDK task and back.

The per-SDK ADRs record the results, and an amendment to this ADR records the chosen libraries.

## Consequences

- Every SDK writes the same path value and the same XCom shape.
- Each SDK maps connections to its library for each scheme. A connection field that a backend cannot map fails
  with an error naming the field, so it is never silently ignored.
- Behavior can differ from fsspec, for example in listing or in default storage class. Backend tests compare
  against Python on the same bucket.
- `path.fs`, `sign()`, `checksum()`, `read_block()` and `ukey()` are not part of the interface yet.
- An SDK reports `object-store` as supported once it ships an `s3` backend.

## Alternatives

- **Run the I/O in the Python sidecar.** This would cover every fsspec scheme, but every byte crosses two msgpack
  hops and transfers depend on the sidecar's lifecycle. Rejected.
- **Resolve credentials in the sidecar.** A Python provider would turn the connection into library configuration,
  so there would be one mapping instead of one per SDK, and SAML and Secret Manager would work. This is kept as the
  fallback if the spike shows the mapping gaps matter.
- **No support.** Users would call OpenDAL with `getConnection` themselves. There would be no XCom interop, and every
  user would write their own mapping.
