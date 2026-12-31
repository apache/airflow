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

Proposed. The library behind each backend waits for the spike in core ADR-0031.

## Context

Core ADR-0031 defines the path value, its XCom shape, the filesystem interface and how a provider plugs in a backend.
This ADR records the Go spelling.

## Decision

1. `ObjectStoragePath`, `FileSystem` and `StorageBackend` live in the `airflow` package. I/O methods take the task's
   `airflow.Context`, which carries the client that reads connections and cancels the transfer when the task is killed.
2. `airflow.ObjectStoragePath(url)` returns a `*ObjectStoragePathRef`, like `airflow.Dag` returns a `*DagRef`. It
   panics on a URL it cannot parse, as `airflow.Dag` panics on a bad `DagSpec`. The runtime turns a panic inside a
   task into a failed try.
3. Go cannot load code at run time, so a Dag definition enables a backend with a blank import of its provider, as
   `database/sql` drivers do. The provider lists its backends by scheme in the `Storage` map of `provider.Register`
   (Go ADR 17).
4. `MarshalJSON` and `UnmarshalJSON` read and write the Python envelope.
5. `OpenWrite` returns an `ObjectWriter`. `Close` publishes the object, and `Abort` drops it. `Abort` does nothing
   after a successful `Close`, so a task calls `defer w.Abort()` and ends with `return w.Close()`. Every early return
   then drops the object, and a failed publish fails the task. Once the task's context is cancelled, `Close` aborts and
   returns an error.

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
func (p *ObjectStoragePathRef) OpenWrite(actx Context) (ObjectWriter, error)
func (p *ObjectStoragePathRef) ReadBytes(actx Context) ([]byte, error)
func (p *ObjectStoragePathRef) WriteBytes(actx Context, b []byte) error
func (p *ObjectStoragePathRef) Mkdir(actx Context, existOK bool) error
func (p *ObjectStoragePathRef) Remove(actx Context, recursive bool) error
func (p *ObjectStoragePathRef) CopyTo(actx Context, dst *ObjectStoragePathRef, recursive bool) error
func (p *ObjectStoragePathRef) MoveTo(actx Context, dst *ObjectStoragePathRef, recursive bool) error

// FileInfo describes one object or directory.
type FileInfo struct {
    Path string
    Size int64
    IsDir bool
    ModTime time.Time
}

// ObjectWriter writes one object. Close publishes it. Abort drops it.
type ObjectWriter interface {
    io.WriteCloser
    Abort() error
}

// FileSystem is what a StorageBackend returns. Paths are container/key, as in fsspec.
type FileSystem interface {
    Stat(ctx context.Context, path string) (FileInfo, error)
    Exists(ctx context.Context, path string) (bool, error)
    List(ctx context.Context, path string) iter.Seq2[FileInfo, error]
    OpenRead(ctx context.Context, path string) (io.ReadCloser, error)
    OpenWrite(ctx context.Context, path string) (ObjectWriter, error)
    Delete(ctx context.Context, path string, recursive bool) error
    Mkdir(ctx context.Context, path string, existOK bool) error
    Copy(ctx context.Context, src, dst string, recursive bool) error
    Move(ctx context.Context, src, dst string, recursive bool) error
}

// StorageBackend serves one storage service. A provider registers it under each scheme, such as s3, s3a and s3n.
type StorageBackend interface {
    FileSystem(actx Context, connID string, storageOptions map[string]any) (FileSystem, error)
}

// ErrNoStorageBackend is wrapped by the error an I/O call returns when no backend serves its scheme.
var ErrNoStorageBackend = errors.New("airflow: no storage backend for scheme")
```

## Example

```go
package main

import (
    "compress/gzip"
    "log"

    "github.com/apache/airflow/go-sdk/airflow"
    _ "github.com/apache/airflow/go-sdk/providers/amazon" // registers the s3 backend
)

var base = airflow.ObjectStoragePath("s3://aws_default@airflow-tutorial-data/")

func getAirQualityData(actx airflow.Context) (*airflow.ObjectStoragePathRef, error) {
    path := base.Join("air_quality.json")
    if err := base.Mkdir(actx, true); err != nil {
        return nil, err
    }
    return path, path.WriteBytes(actx, fetchRows()) // returned as the Python envelope
}

func archiveAirQualityData(actx airflow.Context) (*airflow.ObjectStoragePathRef, error) {
    path := base.Join("archive/air_quality.json.gz")
    w, err := path.OpenWrite(actx)
    if err != nil {
        return nil, err
    }
    defer w.Abort() // does nothing after a successful Close
    zw := gzip.NewWriter(w)
    if _, err := zw.Write(fetchRows()); err != nil {
        return nil, err
    }
    if err := zw.Close(); err != nil {
        return nil, err
    }
    return path, w.Close()
}

func main() {
    dag := airflow.Dag("air_quality", airflow.DagSpec{Queue: "golang"})
    dag.Task(getAirQualityData)
    dag.Task(archiveAirQualityData)

    bundle := airflow.Bundle()
    bundle.Register(dag)
    if err := bundle.Serve(); err != nil {
        log.Fatal(err)
    }
}
```

Without the blank import, `WriteBytes` returns an error that wraps `airflow.ErrNoStorageBackend` and names the
module to import.

## Storage backend

`github.com/apache/airflow/go-sdk/providers/amazon` builds its backend on the provider's hook (Go ADR 17):

```go
// Package storage has the amazon provider's storage backends.
package storage

import (
    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/providers/amazon/hooks"
)

type S3Backend struct{}

func (S3Backend) FileSystem(
    actx airflow.Context, connID string, storageOptions map[string]any,
) (airflow.FileSystem, error) {
    client, err := hooks.NewS3Hook(connID).Conn(actx)
    if err != nil {
        return nil, err
    }
    return newS3FileSystem(client, storageOptions), nil
}
```

```go
// Package amazon registers the provider.
package amazon

import (
    "github.com/apache/airflow/go-sdk/provider"
    "github.com/apache/airflow/go-sdk/providers/amazon/storage"
)

func init() {
    s3 := func() any { return storage.S3Backend{} }
    provider.Register(provider.Registration{
        ID:      "go.amazon",
        Storage: map[string]func() any{"s3": s3, "s3a": s3, "s3n": s3},
    })
}
```

A backend on OpenDAL returns the filesystem of the optional adapter module,
`github.com/apache/airflow/go-sdk/opendalfs`. The module is separate, so the SDK never links OpenDAL. The backend asks
its hook for the region, endpoint and credentials, and passes them as OpenDAL config:

```go
package opendalfs

import (
    "github.com/apache/airflow/go-sdk/airflow"
    opendal "github.com/apache/opendal/bindings/go"
)

// New returns a filesystem on an OpenDAL service, such as "s3" or "azblob".
// config returns the service's config for a container.
func New(service string, config func(container string) opendal.OperatorOptions) airflow.FileSystem
```

## Spike

- Build the backends on both libraries. Check OpenDAL's native library against the self-contained executable bundle
  ([ADR-0004](0004-self-contained-executable-bundle.md)) and cross-compilation.
- Check that a backend registered by an imported provider also works in a provider executable under `go_providers_path`.

## Consequences

- One import is the only setup step. An executable that imports no storage provider links no storage library.
