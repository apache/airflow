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

# 14. Object storage and hooks interface

## Status

Proposed. The storage library, the registration format and the module layout wait for the spike in
[ADR-0023](../../airflow-core/adr/lang-sdk/0023-object-storage-across-lang-sdks.md) and
[ADR-0024](../../airflow-core/adr/lang-sdk/0024-hooks-operators-and-provider-packages-across-lang-sdks.md).

## Context

ADR-0023 defines the path value, its XCom shape and the filesystem interface. ADR-0024 defines hooks, the operator
lifecycle and provider metadata. This ADR records the Go spelling.

Go cannot load code at run time. A Dag definition's executable links the providers it imports, and a task of a
Python Dag runs a provider through a plugin executable, as in the draft provider-operator ADR.

## Decision

1. Package `objectstorage` in the `github.com/apache/airflow/go-sdk` module holds `Path`, the `FileSystem`
   interface and the backend registry. It has no storage dependency.
2. Each backend is its own Go module, such as `github.com/apache/airflow/go-sdk/providers/amazon`. Its package
   registers its schemes in `init()`, so a blank import enables it, as Go CDK drivers and `database/sql` drivers
   do. An executable that doesn't import it doesn't link its library.
3. `sdk.Hook` is a struct to embed. `Connection(ctx)` reads the connection once per task through
   `airflow.Context.Client()`.
4. Streams are `io.ReadCloser` and `io.WriteCloser`. Every call takes a context, so killing the task cancels the
   transfer.
5. Operator lifecycle methods are optional interfaces checked by the runtime: `PreExecuter`, `PostExecuter` and
   `Killer`.

## Example

```go
import (
    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/objectstorage"
    _ "github.com/apache/airflow/go-sdk/providers/amazon/s3fs" // registers s3, s3a, s3n
)

var base = objectstorage.MustParse("s3://aws_default@airflow-tutorial-data/")

func getAirQualityData(actx airflow.Context) (objectstorage.Path, error) {
    path := base.Join("air_quality.parquet")
    if err := base.Mkdir(actx, objectstorage.ExistOK); err != nil {
        return objectstorage.Path{}, err
    }
    return path, path.WriteBytes(actx, parquetBytes) // returned as the Python envelope
}
```

Without the blank import, `WriteBytes` returns an error that wraps `objectstorage.ErrNoBackend` and names the
module to import.

## Signature

```go
type Path struct{ /* protocol, connID, container, key, storage options */ }

func Parse(url string, opts ...Option) (Path, error)
func (p Path) Join(parts ...string) Path
func (p Path) ConnID() string
func (p Path) Stat(ctx context.Context) (FileInfo, error)
func (p Path) Exists(ctx context.Context) (bool, error)
func (p Path) List(ctx context.Context) iter.Seq2[Path, error]
func (p Path) OpenRead(ctx context.Context) (io.ReadCloser, error)
func (p Path) OpenWrite(ctx context.Context) (io.WriteCloser, error)
func (p Path) ReadBytes(ctx context.Context) ([]byte, error)
func (p Path) WriteBytes(ctx context.Context, b []byte) error
func (p Path) Mkdir(ctx context.Context, opts ...MkdirOption) error
func (p Path) Remove(ctx context.Context) error
func (p Path) CopyTo(ctx context.Context, dst Path) error
func (p Path) MoveTo(ctx context.Context, dst Path) error

type Backend interface {
    Schemes() []string
    FileSystem(ctx context.Context, connID string, storageOptions map[string]any) (FileSystem, error)
}

func Register(b Backend)
```

## Spike

- Compare `gocloud.dev/blob` (pure Go) with OpenDAL's Go binding, which loads a native library at run time. Check
  OpenDAL against the self-contained executable bundle ([ADR-0004](0004-self-contained-executable-bundle.md)) and
  cross-compilation.
- OpenDAL's Go services have no `azdls`, so `abfs` needs `azblob` or a native backend.
- Check that a backend registered in `init()` also works in the plugin executable that runs a Python Dag's task.

## Consequences

- Importing a provider is the only setup step. An executable that never imports one links no storage library.
- A Python Dag's task can only use backends that are linked into the plugin executable.
