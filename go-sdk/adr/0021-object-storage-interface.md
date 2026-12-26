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

# 21. Object storage interface

Date: 2026-12-14

## Status

Proposed. The library and the packaging option wait for the spike in core ADR-0031.

## Context

Core ADR-0031 defines the path value, its XCom shape, the filesystem interface and the two packaging options. This
ADR records the Go spelling.

## Decision

1. `ObjectStoragePath`, `FileSystem`, `StorageBackend` and `RegisterStorageBackend` live in the `airflow` package.
   I/O methods take the task's `airflow.Context`, which carries the client that reads connections and cancels the
   transfer when the task is killed.
2. `airflow.ObjectStoragePath(url)` returns a `*ObjectStoragePathRef`, like `airflow.Dag` returns a `*DagRef`. It
   panics on a URL it cannot parse, as `airflow.Dag` panics on a bad `DagSpec`. The runtime turns a panic inside a
   task into a failed try.
3. Go cannot load code at run time, so a backend registers its schemes in `init()` and a blank import enables it, as
   `database/sql` drivers do. For option A, `github.com/apache/airflow/go-sdk/storage` is a module of its own, so the
   SDK never links OpenDAL, with one subpackage per OpenDAL service, such as `.../storage/s3`. An executable links
   only the services it imports. For option B, the import is a provider package such as
   `github.com/apache/airflow/go-sdk/providers/amazon/s3fs`.
4. `MarshalJSON` and `UnmarshalJSON` read and write the Python envelope.

## Signature

```go
// ObjectStoragePathRef is a path in an object store, such as s3://aws_default@bucket/key.
type ObjectStoragePathRef struct{ /* unexported fields */ }

// ObjectStoragePathOption configures ObjectStoragePath.
type ObjectStoragePathOption func(*ObjectStoragePathRef)

func WithConnID(connID string) ObjectStoragePathOption
func WithStorageOptions(storageOptions map[string]any) ObjectStoragePathOption

// ObjectStoragePath returns the path for url. It panics if url does not parse.
func ObjectStoragePath(url string, opts ...ObjectStoragePathOption) *ObjectStoragePathRef

func (p *ObjectStoragePathRef) Protocol() string
func (p *ObjectStoragePathRef) ConnID() string
func (p *ObjectStoragePathRef) Container() string
func (p *ObjectStoragePathRef) Key() string
func (p *ObjectStoragePathRef) StorageOptions() map[string]any
func (p *ObjectStoragePathRef) Name() string
func (p *ObjectStoragePathRef) Parent() *ObjectStoragePathRef
func (p *ObjectStoragePathRef) Join(parts ...string) *ObjectStoragePathRef
func (p *ObjectStoragePathRef) String() string
func (p *ObjectStoragePathRef) MarshalJSON() ([]byte, error)
func (p *ObjectStoragePathRef) UnmarshalJSON(b []byte) error

func (p *ObjectStoragePathRef) Exists(actx Context) (bool, error)
func (p *ObjectStoragePathRef) Stat(actx Context) (FileInfo, error)
func (p *ObjectStoragePathRef) List(actx Context) iter.Seq2[*ObjectStoragePathRef, error]
func (p *ObjectStoragePathRef) OpenRead(actx Context) (io.ReadCloser, error)
func (p *ObjectStoragePathRef) OpenWrite(actx Context) (io.WriteCloser, error)
func (p *ObjectStoragePathRef) ReadBytes(actx Context) ([]byte, error)
func (p *ObjectStoragePathRef) WriteBytes(actx Context, b []byte) error
func (p *ObjectStoragePathRef) Mkdir(actx Context, existOK bool) error
func (p *ObjectStoragePathRef) Remove(actx Context, recursive bool) error
func (p *ObjectStoragePathRef) CopyTo(actx Context, dst *ObjectStoragePathRef) error
func (p *ObjectStoragePathRef) MoveTo(actx Context, dst *ObjectStoragePathRef) error

// FileInfo describes one object or directory.
type FileInfo struct {
    Path string
    Size int64
    IsDir bool
    ModTime time.Time
}

// FileSystem is what a StorageBackend returns. Paths are container/key, as in fsspec.
type FileSystem interface {
    Stat(ctx context.Context, path string) (FileInfo, error)
    Exists(ctx context.Context, path string) (bool, error)
    List(ctx context.Context, path string) iter.Seq2[FileInfo, error]
    OpenRead(ctx context.Context, path string) (io.ReadCloser, error)
    OpenWrite(ctx context.Context, path string) (io.WriteCloser, error)
    Delete(ctx context.Context, path string, recursive bool) error
    Mkdir(ctx context.Context, path string, existOK bool) error
    Copy(ctx context.Context, src, dst string) error
    Move(ctx context.Context, src, dst string) error
}

// StorageBackend serves one storage service. Schemes lists its aliases, such as s3, s3a and s3n.
type StorageBackend interface {
    Schemes() []string
    FileSystem(actx Context, connID string, storageOptions map[string]any) (FileSystem, error)
}

// RegisterStorageBackend is called from a backend package's init.
func RegisterStorageBackend(b StorageBackend)

// ErrNoStorageBackend is wrapped by the error an I/O call returns when no backend serves its scheme.
var ErrNoStorageBackend = errors.New("airflow: no storage backend for scheme")
```

## Example

```go
package main

import (
    "log"

    "github.com/apache/airflow/go-sdk/airflow"
    _ "github.com/apache/airflow/go-sdk/storage/s3" // option A; option B imports .../providers/amazon/s3fs
)

var base = airflow.ObjectStoragePath("s3://aws_default@airflow-tutorial-data/")

func getAirQualityData(actx airflow.Context) (*airflow.ObjectStoragePathRef, error) {
    path := base.Join("air_quality.json")
    if err := base.Mkdir(actx, true); err != nil {
        return nil, err
    }
    return path, path.WriteBytes(actx, fetchRows()) // returned as the Python envelope
}

func main() {
    dag := airflow.Dag("air_quality", airflow.DagSpec{Queue: "golang"})
    dag.Task(getAirQualityData)

    bundle := airflow.Bundle()
    bundle.Register(dag)
    if err := bundle.Serve(); err != nil {
        log.Fatal(err)
    }
}
```

Without the blank import, `WriteBytes` returns an error that wraps `airflow.ErrNoStorageBackend` and names the
module to import.

## Options

Option A, `github.com/apache/airflow/go-sdk/storage`: the mapping type, plus one subpackage per OpenDAL service. A
service lists the connection `extra` keys it maps in `ExtraFields`. `Backend` returns an error that names any other key
or any storage option, as core ADR-0031 requires.

```go
// Package storage maps Airflow connections to OpenDAL services. Each service is
// a subpackage that registers its backend when imported, so an executable links
// only the OpenDAL services it imports.
package storage

import (
    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/sdk"
)

// Service maps Airflow connections to one OpenDAL service.
type Service struct {
    Schemes     []string
    Service     string // OpenDAL scheme, such as "s3", "gcs" or "azblob"
    ConnTypes   []string
    ExtraFields []string // the connection extra keys that Config maps
    Config      func(conn *sdk.Connection, container string) (map[string]string, error)
}

// Backend returns a StorageBackend that builds an OpenDAL operator per container.
func Backend(s Service) airflow.StorageBackend
```

```go
// Package s3 registers the OpenDAL s3 service for s3, s3a and s3n.
package s3

import (
    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/sdk"
    "github.com/apache/airflow/go-sdk/storage"
)

var Service = storage.Service{
    Schemes:     []string{"s3", "s3a", "s3n"},
    Service:     "s3",
    ConnTypes:   []string{"aws"},
    ExtraFields: []string{"region_name"},
    Config: func(conn *sdk.Connection, container string) (map[string]string, error) {
        region, _ := conn.Extra["region_name"].(string)
        return map[string]string{
            "bucket":            container,
            "region":            region,
            "access_key_id":     deref(conn.Login),
            "secret_access_key": deref(conn.Password),
        }, nil
    },
}

func init() {
    airflow.RegisterStorageBackend(storage.Backend(Service))
}

func deref(s *string) string {
    if s == nil {
        return ""
    }
    return *s
}
```

Option B, `github.com/apache/airflow/go-sdk/providers/amazon/s3fs`: a backend built on the provider's hook
(ADR-0017).

```go
package s3fs

import (
    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/providers/amazon/hooks"
)

type backend struct{}

func (backend) Schemes() []string { return []string{"s3", "s3a", "s3n"} }

func (backend) FileSystem(actx airflow.Context, connID string, storageOptions map[string]any) (airflow.FileSystem, error) {
    client, err := hooks.NewS3Hook(connID).Conn(actx)
    if err != nil {
        return nil, err
    }
    return newS3FileSystem(client, storageOptions), nil
}

func init() {
    airflow.RegisterStorageBackend(backend{})
}
```

## Spike

- Build both options. Check OpenDAL's native library against the self-contained executable bundle
  ([ADR-0004](0004-self-contained-executable-bundle.md)) and cross-compilation.
- Check that a backend registered in `init()` also works in a provider executable under `go_providers_path`.

## Consequences

- One import is the only setup step. An executable that imports no backend links no storage library.
