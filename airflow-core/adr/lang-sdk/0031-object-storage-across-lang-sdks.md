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

Proposed. It builds on ADR-0026 (providers and hooks). The storage library and the packaging option stay open until
the spike below reports.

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
   Lang SDK tasks in both directions. `kwargs` holds storage options.
3. **The SDK owns a small filesystem interface, as fsspec does for Python:** `stat`, `exists`, `list`, `openRead`
   and `openWrite` (streams), `delete`, `mkdir`, `copy` and `move`. The path's I/O methods call it. The filesystem's
   `copy` and `move` take two paths of its own store, so a path's `copy` and `move` call them only when both paths
   have the same backend and connection ID. Otherwise they stream `openRead` to `openWrite`, and `move` then deletes
   the source, as Python does.
4. **A storage backend serves one storage service.** Its `schemes` lists that service's aliases, as in Python, so
   `s3a://` and `s3://` reach the same backend. It builds a filesystem from a connection ID and storage options.
   `file` is built in.
5. **A missing backend fails on the first I/O call.** The error names the scheme and the package to install.
   Building a path never fails for this reason.
6. **No Python process is in the data path.** Credentials reach the task process through `getConnection`.
7. **Backends come from one of two packaging options. The spike picks one per SDK:**

   | | A: OpenDAL | B: native libraries |
   |---|---|---|
   | Packages | one optional storage package per SDK, with one backend per OpenDAL service (in Go, one subpackage per service) | one backend per service, in its provider package (ADR-0026) |
   | Connection mapping | the storage package maps each connection type to OpenDAL config | the backend uses its provider's hook |
   | Install | one package, plus OpenDAL's native library for the platform | each provider package with its cloud library |
   | Gaps | no `adl`, `msgraph` or `sharepoint`; no `sftp` in the Node and Go builds; Go has no `azdls`, so `abfs` goes through `azblob` | none beyond each library |

   Both options implement the same backend interface, so an SDK can use A for most schemes and add a B backend for
   a scheme A lacks. With A, storage needs no provider package, and a new scheme needs a new storage package
   release.

## Candidate libraries

| | TypeScript | Go | Java |
|---|---|---|---|
| [OpenDAL](https://opendal.apache.org/) | `opendal` on npm (0.50.0); a prebuilt package per platform, about 95 MB unpacked for `linux-x64-gnu` | the Go binding plus one `opendal-go-services` module per service; loads a native library at run time | `org.apache.opendal:opendal` (0.48.3) plus a jar per platform, about 26 MB for `linux-x86_64` |
| Native | the cloud SDKs (`@aws-sdk/client-s3`, `@google-cloud/storage`, `@azure/storage-blob`) | Go CDK [`gocloud.dev/blob`](https://pkg.go.dev/gocloud.dev/blob): `s3blob`, `gcsblob`, `azureblob`; pure Go | NIO `FileSystemProvider` implementations: `aws-java-nio-spi-for-s3`, `google-cloud-nio`, `azure-storage-blob-nio` (beta) |

## Spike

Each SDK builds option A and option B for `s3`, `gcs` and `abfs`, and runs them against emulators:

1. **Connection mapping.** Map the `aws`, `google_cloud_platform` and `wasb`/`adls` connection fields that
   `getConnection` returns. List the fields that do not map, such as SAML assume-role, a GCP key in Secret Manager
   (`key_secret_name`), `impersonation_chain` and the custom S3 signer.
2. **Packaging.** Install the package, check the error when it is missing, and measure the size it adds. For Go,
   check that the backend fits the self-contained executable bundle.
3. **Streaming.** Read and write a 1 GB object with bounded memory, and stop a transfer when the task is killed.
4. **XCom.** Pass a path from a Python task to a Lang SDK task and back.

The per-SDK ADRs record the results, and an amendment to this ADR records the chosen option per SDK.

## Consequences

- Every SDK writes the same path value and the same XCom shape.
- A connection field that a backend cannot map fails with an error naming the field. It is never silently ignored.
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
