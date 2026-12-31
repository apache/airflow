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

# 10. Assets and timetables authoring interface

Date: 2026-11-24

## Status

Proposed.

## Context

The shared contract for assets, timetables and Python references is in
[`airflow-core/adr/lang-sdk/0019`](../../airflow-core/adr/lang-sdk/0019-assets-and-timetables-across-lang-sdks.md).
This ADR records the Go spelling of it.

## Decision

1. **Assets are structs**: `airflow.Asset`, `airflow.AssetAlias`, `airflow.AssetWatcher`, and
   `airflow.AssetRef` with either `Name` or `URI` set. Conditions use `airflow.AllOf` and
   `airflow.AnyOf`, since Go has no operator overloading.
2. **Builders live in packages used as namespaces**: `schedule`, `mapper` and `python` under
   `github.com/apache/airflow/go-sdk`. They return the `airflow.Timetable`,
   `airflow.PartitionMapper` and `airflow.Trigger` interfaces, so `airflow` imports none of them.
   Each interface has one exported method that returns the value's parse-time JSON, since a type
   in another package cannot implement an unexported method.
3. **Required builder arguments are positional; optional ones are a trailing options struct**, as
   `airflow.Dag(id, spec ...DagSpec)` takes its spec. A field is a pointer only when its zero value
   is a valid setting that differs from unset, such as `RunOffset *int`, as in the generated
   `DagSpec`. Otherwise the zero value means unset.
4. **`DagSpec.Schedule` changes from `string` to `airflow.Timetable`.** `schedule.Literal("@daily")`
   wraps a cron expression or preset and sends the string, which the Dag processor turns into a
   timetable as core ADR-0019 decision 8 says. A nil `Schedule` keeps today's meaning of an empty
   string: it is sent as null and the Dag runs only when something triggers it. `schedule.None()` is
   the explicit spelling of nil and sends the same, and `schedule.Literal` with an empty or blank
   string returns a `Timetable` that carries the error, as do `AssetOrTime` and `AssetAndTime` given
   `Literal` or `None` as their timetable. `airflow.Dag` panics with it, as it does for other spec
   errors. Every check treats nil and `None()` as no schedule, including the `Catchup` check. The
   schedule checks run on `Literal`, and `MaxActiveRuns` must be 1 for both
   `schedule.Literal("@continuous")` and `schedule.Continuous()`. This breaks `Schedule: "@daily"`
   and lets the compiler reject any other type. The [Lang SDK
   docs](../../airflow-core/docs/authoring-and-scheduling/language-sdks/index.rst) still mark the
   SDKs experimental, so the break ships in a minor release, with a significant newsfragment that
   shows the migration.
5. **`TaskSpec` gets `Inlets` and `Outlets`.**
6. **`airflow.AssetExtra` aliases `map[string]any`** for asset and event `extra`, so a plain map
   literal still fits. It is defined in `sdk` and re-exported by `airflow`.
7. **Outlet and triggering events are on `airflow.Context`; inlet events and the asset state store
   are on `sdk.Client`**, through a new `sdk.AssetClient` beside `TaskStateStoreClient`.
   `TriggeringAssetEvents` returns an error, since a ref or an undeclared URI takes a round trip
   (core ADR-0019 decisions 9 and 11). The asset crosses into `sdk` as `sdk.AssetKey`, which every
   `airflow.AssetLike` returns. An alias passed to the asset state store returns an error, since
   its messages address an asset by name or URI. `sdk.AssetStateStore` mirrors `TaskStateStore`
   without `SetOption`, since the asset messages carry no retention.
8. **Inlet events take `sdk.InletEventQueryParams`**, which `airflow` re-exports with
   `airflow.Ascending` and `airflow.Descending`. `Order` replaces Python's `ascending` because its
   zero value, `Ascending`, is Python's default. `Limit: 0` means no limit. Durations are
   `time.Duration` and datetimes are `time.Time`.
9. **`sdk.DagRun` (core ADR-0019 decision 12) gets `PartitionKey *string` and `PartitionDate
   *time.Time`**, nil when the run has no partition.
10. **Python refs take `python.Kwargs`, an alias of `map[string]any`**, whose doc comment lists the
    values core ADR-0019 decision 6 accepts: `string`, numbers, `bool`, `nil`, slices,
    `map[string]any`, `time.Time`, `time.Duration` and any `airflow.AssetExpression`. A ref with any
    other value carries the error, and `airflow.Dag` panics with it, as for a blank `Literal`.
11. **The SDK declares a new `supervisor_schema_version`** (core ADR-0019 decision 14), so an older
    core rejects its bundles instead of failing on the new Dag JSON.

## Signatures

```go
// package airflow
type AssetLike interface {                                 // Asset, AssetRef, AssetAlias
    AssetExpression
    AssetKey() sdk.AssetKey
}
type AssetExpression interface{ AssetExpressionJSON() map[string]any }  // AssetLike, or AllOf / AnyOf
type Timetable interface{ TimetableJSON() any }                         // a Literal string, or {"__type", "__kwargs"}
type PartitionMapper interface{ PartitionMapperJSON() map[string]any }  // {"__type", "__kwargs"}
type Trigger interface{ TriggerJSON() map[string]any }                  // {"classpath", "kwargs", "queue"}

type Asset struct {
    Name, URI string                                        // one is required; the other defaults to it
    Group         string                                    // "" means "asset"
    Extra         AssetExtra
    Description   string                                    // "" means unset
    Watchers      []AssetWatcher
    AccessControl *AssetAccessControl                       // nil takes Python's defaults
}
type AssetAccessControl struct {
    ProducerTeams []string                                  // default empty
    ConsumerTeams []string                                  // nil means unset
    AllowGlobal   *bool                                     // nil means true
}
type AssetRef struct{ Name, URI string }                   // exactly one is set
type AssetAlias struct{ Name, Group string }               // Group "" means "asset"
type AssetWatcher struct {
    Name    string
    Trigger Trigger                                         // must name a BaseEventTrigger
}
func AllOf(items ...AssetExpression) AssetExpression
func AnyOf(items ...AssetExpression) AssetExpression

type AssetExtra = sdk.AssetExtra
type DagSpec struct { Schedule Timetable ; /* ... */ }
type TaskSpec struct { Inlets, Outlets []AssetLike ; /* ... */ }

func (c Context) OutletEvents(asset AssetLike) *OutletEventAccessor
func (c Context) TriggeringAssetEvents(asset AssetLike) ([]sdk.TriggeringAssetEvent, error)  // error on a missing ref
type OutletEventAccessor struct{ /* unexported */ }
// Every method returns an error when the asset is not an outlet, or only shares its name or URI with one.
func (a *OutletEventAccessor) SetExtra(extra AssetExtra) error
func (a *OutletEventAccessor) AddPartitions(keys ...string) error            // error on an alias
func (a *OutletEventAccessor) Add(asset AssetLike, extra AssetExtra) error  // error on a non-alias accessor or an alias argument

type InletEventQueryParams = sdk.InletEventQueryParams
const (
    Ascending  = sdk.Ascending
    Descending = sdk.Descending
)

// package sdk
type AssetExtra = map[string]any
type AssetKey struct{ Name, URI, AliasName string }
type AssetKeyer interface{ AssetKey() AssetKey }
type AssetClient interface {                              // embedded in Client
    InletEvents(asset AssetKeyer) InletEventAccessor     // its methods return an error if asset is not an inlet
    AssetStateStore(asset AssetKeyer) AssetStateStore
}
type SortOrder int
const (
    Ascending SortOrder = iota
    Descending
)
type InletEventQueryParams struct {
    After, Before       time.Time                          // zero means unset
    Order               SortOrder
    Limit               int                                // 0 means no limit
    PartitionKey        string
    PartitionKeyPattern string
    Extra               map[string]string
}
type InletEventAccessor interface {
    Query(ctx context.Context, params ...InletEventQueryParams) ([]AssetEvent, error)
    // First returns the oldest event and Last the newest, or nil when there is none. Both
    // return an error when params sets Limit or sets Order to Descending.
    First(ctx context.Context, params ...InletEventQueryParams) (*AssetEvent, error)
    Last(ctx context.Context, params ...InletEventQueryParams) (*AssetEvent, error)
}
type AssetStateStore interface {
    Get(ctx context.Context, key string) (any, error)      // wraps AssetStateNotFound
    UnmarshalJSONValue(ctx context.Context, key string, pointer any) error
    Set(ctx context.Context, key string, value any) error
    Delete(ctx context.Context, key string) error
    Clear(ctx context.Context) error
}
var AssetStateNotFound error
type AssetEvent struct {                                  // created_dagruns is not exposed
    ID             int
    Timestamp      time.Time
    Extra          AssetExtra
    Asset          AssetInfo                               // AssetInfo{Name, URI, Group string; Extra AssetExtra}
    SourceDagID    string
    SourceTaskID   string
    SourceRunID    string
    SourceMapIndex *int
    PartitionKey   string
}
type TriggeringAssetEvent struct {                        // from consumed_asset_events; no ID or asset Group
    Timestamp      time.Time
    Extra          AssetExtra
    Asset          AssetInfo                               // Group is ""
    SourceDagID    string
    SourceTaskID   string
    SourceRunID    string
    SourceMapIndex *int
    SourceAliases  []string
    PartitionKey   string
}

// package schedule
func Literal(expression string) airflow.Timetable           // cron expression or preset, sent as the string
type RunImmediately struct {                              // zero value is Python's False; setting both
    Always bool                                             // fields is rejected. Python's None (10% of
    Within time.Duration                                    // the interval) is not exposed.
}
type CronOptions struct {
    Interval       time.Duration
    RunImmediately RunImmediately
}
func Cron(expression, timezone string, opts ...CronOptions) airflow.Timetable
func CronDataInterval(expression, timezone string) airflow.Timetable
func MultipleCron(expressions []string, timezone string, opts ...CronOptions) airflow.Timetable
type CronPartitionOptions struct {
    RunOffset      *int                                    // nil is Python's None
    RunImmediately RunImmediately
    KeyFormat      string                                  // "" is Python's default
}
func CronPartition(expression, timezone string, opts ...CronPartitionOptions) airflow.Timetable
type DeltaOptions struct{ Interval time.Duration }
func Delta(delta time.Duration, opts ...DeltaOptions) airflow.Timetable
func DeltaDataInterval(delta time.Duration) airflow.Timetable
type EventsOptions struct {
    RestrictToEvents bool
    Description      string
}
func Events(dates []time.Time, opts ...EventsOptions) airflow.Timetable
func Once() airflow.Timetable
func Continuous() airflow.Timetable
func None() airflow.Timetable
func PartitionedAtRuntime() airflow.Timetable
// BatchAssetEvents: nil takes Python's default; false is rejected for AND conditions and rollups.
type AssetOptions struct{ BatchAssetEvents *bool }
func Asset(condition airflow.AssetExpression, opts ...AssetOptions) airflow.Timetable
func AssetOrTime(condition airflow.AssetExpression, timetable airflow.Timetable, opts ...AssetOptions) airflow.Timetable
func AssetAndTime(condition airflow.AssetExpression, timetable airflow.Timetable) airflow.Timetable
type AssetMapper struct {
    Asset  airflow.AssetLike
    Mapper airflow.PartitionMapper
}
type PartitionedAssetOptions struct {
    DefaultMapper    airflow.PartitionMapper               // nil means mapper.Identity()
    Mappers          []AssetMapper
    BatchAssetEvents *bool
}
func PartitionedAsset(condition airflow.AssetExpression, opts ...PartitionedAssetOptions) airflow.Timetable

// package mapper
type Window interface{ window() }
type WaitPolicy interface{ waitPolicy() }
type Options struct{ MaxDownstreamKeys int }                // 0 means unset; every mapper takes it
type TemporalOptions struct {
    Options
    Timezone, InputFormat, OutputFormat string             // "" takes Python's default
}
type ProductOptions struct {
    Options
    Delimiter string                                       // "" means "|"
}
type RollupSpec struct {
    Options
    Upstream   airflow.PartitionMapper
    Window     Window
    WaitPolicy WaitPolicy                                  // nil means WaitForAll()
}
type FanOutSpec struct {
    Options
    Upstream   airflow.PartitionMapper
    Window     Window
    Downstream airflow.PartitionMapper                     // required for HourWindow and SegmentWindow
    // A window matches the upstream mapper's granularity, such as StartOfDay with DayWindow.
}
type Direction int
const (
    Forward Direction = iota
    Backward
)
type WindowOptions struct{ Direction Direction }
func Identity(opts ...Options) airflow.PartitionMapper
func FixedKey(downstreamKey string, opts ...Options) airflow.PartitionMapper
func AllowedKey(allowedKeys []string, opts ...Options) airflow.PartitionMapper
func StartOfHour(opts ...TemporalOptions) airflow.PartitionMapper
func StartOfDay(opts ...TemporalOptions) airflow.PartitionMapper
func StartOfWeek(opts ...TemporalOptions) airflow.PartitionMapper
func StartOfMonth(opts ...TemporalOptions) airflow.PartitionMapper
func StartOfQuarter(opts ...TemporalOptions) airflow.PartitionMapper
func StartOfYear(opts ...TemporalOptions) airflow.PartitionMapper
func Chain(mappers []airflow.PartitionMapper, opts ...Options) airflow.PartitionMapper  // two or more
func Product(mappers []airflow.PartitionMapper, opts ...ProductOptions) airflow.PartitionMapper  // two or more
func Rollup(spec RollupSpec) airflow.PartitionMapper
func FanOut(spec FanOutSpec) airflow.PartitionMapper
func HourWindow(opts ...WindowOptions) Window
func DayWindow(opts ...WindowOptions) Window
func WeekWindow(opts ...WindowOptions) Window
func MonthWindow(opts ...WindowOptions) Window
func QuarterWindow(opts ...WindowOptions) Window
func YearWindow(opts ...WindowOptions) Window
func SegmentWindow(segments []string) Window
func WaitForAll() WaitPolicy
func MinimumCount(n int) WaitPolicy                         // n != 0; negative counts from the expected total

// package python
type Kwargs = map[string]any                                // constructor arguments
type TriggerOptions struct{ Queue string }                  // the triggerer queue
func TimetableRef(path string, kwargs Kwargs) airflow.Timetable
func PartitionMapperRef(path string, kwargs Kwargs) airflow.PartitionMapper
func TriggerRef(path string, kwargs Kwargs, opts ...TriggerOptions) airflow.Trigger
```

## Example

The builder values are listed to show every option; a real Dag passes one timetable to `Schedule`.

```go
import (
    "errors"
    "time"

    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/mapper"
    "github.com/apache/airflow/go-sdk/python"
    "github.com/apache/airflow/go-sdk/schedule"
    "github.com/apache/airflow/go-sdk/sdk"
)

var (
    no, yes = false, true
    offset  = -1

    orders = airflow.Asset{
        Name:        "orders",
        URI:         "s3://lake/orders",
        Group:       "sales",
        Extra:       airflow.AssetExtra{"owner": "sales"},
        Description: "Orders from the storefront",
        AccessControl: &airflow.AssetAccessControl{
            ProducerTeams: []string{"sales"},
            ConsumerTeams: []string{"finance"},
            AllowGlobal:   &no,
        },
        Watchers: []airflow.AssetWatcher{{
            Name: "orders_queue",
            Trigger: python.TriggerRef("my_plugin.triggers.OrdersQueueTrigger",
                map[string]any{"queue_name": "orders"}, python.TriggerOptions{Queue: "default"}),
        }},
    }
    customers    = airflow.AssetRef{Name: "customers"}
    rawFiles     = airflow.AssetRef{URI: "s3://lake/raw"}
    exportsAlias = airflow.AssetAlias{Name: "daily_exports", Group: "sales"}

    both   = airflow.AllOf(orders, customers)
    either = airflow.AnyOf(orders, airflow.AllOf(customers, rawFiles), exportsAlias)

    timetables = []airflow.Timetable{
        schedule.Cron("0 3 * * *", "Europe/Amsterdam", schedule.CronOptions{
            Interval: time.Hour, RunImmediately: schedule.RunImmediately{Within: 2 * time.Hour}}),
        schedule.CronDataInterval("@daily", "UTC"),
        schedule.MultipleCron([]string{"0 3 * * 1-5", "0 9 * * 6"}, "UTC", schedule.CronOptions{
            RunImmediately: schedule.RunImmediately{Always: true}}),
        schedule.CronPartition("0 0 * * *", "UTC", schedule.CronPartitionOptions{
            RunOffset: &offset, RunImmediately: schedule.RunImmediately{Always: true}, KeyFormat: "%Y-%m-%d"}),
        schedule.Delta(6*time.Hour, schedule.DeltaOptions{Interval: time.Hour}),
        schedule.DeltaDataInterval(24 * time.Hour),
        schedule.Events([]time.Time{time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)},
            schedule.EventsOptions{RestrictToEvents: true, Description: "Holidays"}),
        schedule.Once(),
        schedule.Continuous(),
        schedule.None(),
        schedule.PartitionedAtRuntime(),
        schedule.Asset(either, schedule.AssetOptions{BatchAssetEvents: &yes}),
        schedule.AssetOrTime(orders, schedule.Cron("0 3 * * *", "UTC"), schedule.AssetOptions{BatchAssetEvents: &no}),
        schedule.AssetAndTime(both, schedule.Cron("0 3 * * *", "UTC")),
        schedule.PartitionedAsset(both, schedule.PartitionedAssetOptions{
            DefaultMapper: mapper.StartOfDay(mapper.TemporalOptions{
                Timezone: "Europe/Amsterdam", InputFormat: "%Y-%m-%d", OutputFormat: "%Y-%m-%d"}),
            Mappers: []schedule.AssetMapper{
                {Asset: customers, Mapper: mapper.Chain(
                    []airflow.PartitionMapper{mapper.StartOfHour(), mapper.FixedKey("all")},
                    mapper.Options{MaxDownstreamKeys: 10})},
                {Asset: orders, Mapper: mapper.Product(
                    []airflow.PartitionMapper{mapper.Identity(), mapper.AllowedKey([]string{"eu", "us"})},
                    mapper.ProductOptions{Delimiter: "|", Options: mapper.Options{MaxDownstreamKeys: 4}})},
            },
            BatchAssetEvents: &yes,
        }),
        python.TimetableRef("my_plugin.timetables.Workday", map[string]any{"holidays": "us"}),
    }

    partitionMappers = []airflow.PartitionMapper{
        mapper.Chain([]airflow.PartitionMapper{mapper.StartOfWeek(), mapper.StartOfMonth()}),
        mapper.Rollup(mapper.RollupSpec{Upstream: mapper.StartOfHour(), Window: mapper.HourWindow()}),
        mapper.Rollup(mapper.RollupSpec{Upstream: mapper.StartOfDay(), Window: mapper.DayWindow(mapper.WindowOptions{Direction: mapper.Forward})}),
        mapper.Rollup(mapper.RollupSpec{Upstream: mapper.StartOfMonth(mapper.TemporalOptions{InputFormat: "%Y-%m-%d"}),
            Window: mapper.MonthWindow(), WaitPolicy: mapper.MinimumCount(-2)}),
        mapper.Rollup(mapper.RollupSpec{Upstream: mapper.FixedKey("all_regions"), Window: mapper.SegmentWindow([]string{"eu", "us"}), WaitPolicy: mapper.WaitForAll()}),
        mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.StartOfWeek(),
            Window: mapper.WeekWindow(mapper.WindowOptions{Direction: mapper.Backward}), Options: mapper.Options{MaxDownstreamKeys: 7}}),
        mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.StartOfQuarter(), Window: mapper.QuarterWindow()}),
        mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.StartOfYear(), Window: mapper.YearWindow()}),
        mapper.FanOut(mapper.FanOutSpec{Upstream: mapper.Identity(), Window: mapper.SegmentWindow([]string{"eu", "us"}), Downstream: mapper.Identity()}),
        python.PartitionMapperRef("my_plugin.mappers.FiscalQuarter", map[string]any{"start_month": 4}),
    }
)

func newDags() []*airflow.DagRef {
    loadSpec := airflow.TaskSpec{
        Inlets:  []airflow.AssetLike{orders, customers, rawFiles, exportsAlias},
        Outlets: []airflow.AssetLike{orders, exportsAlias},
    }
    cronDag := airflow.Dag("cron_report", airflow.DagSpec{Schedule: schedule.Literal("0 3 * * *"), Queue: "golang"})
    cronDag.Task(load, loadSpec)
    dag := airflow.Dag("daily_report", airflow.DagSpec{Schedule: schedule.Asset(both), Queue: "golang"})
    dag.Task(load, loadSpec)
    return []*airflow.DagRef{cronDag, dag}
}

func load(actx airflow.Context) error {
    client := actx.Client()
    why, err := actx.TriggeringAssetEvents(orders)
    if err != nil {
        return err
    }

    recent, err := client.InletEvents(orders).Query(actx, airflow.InletEventQueryParams{
        After:               time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC),
        Before:              time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC),
        Order:               airflow.Descending,
        Limit:               10,
        PartitionKey:        "2026-11-22",
        PartitionKeyPattern: "^2026-11-",
        Extra:               map[string]string{"region": "eu"},
    })
    if err != nil {
        return err
    }
    all, err := client.InletEvents(rawFiles).Query(actx, airflow.InletEventQueryParams{Order: airflow.Ascending})
    if err != nil {
        return err
    }
    oldest, err := client.InletEvents(customers).First(actx)
    if err != nil {
        return err
    }
    latest, err := client.InletEvents(exportsAlias).Last(actx, airflow.InletEventQueryParams{PartitionKey: "2026-11-22"})
    if err != nil {
        return err
    }

    sources := []string{}
    for _, e := range why {
        sources = append(sources, e.SourceAliases...)
    }
    if err := actx.OutletEvents(orders).SetExtra(airflow.AssetExtra{"rows": len(recent), "raw": len(all), "sources": sources}); err != nil {
        return err
    }
    if err := actx.OutletEvents(orders).AddPartitions("2026-11-22"); err != nil {
        return err
    }
    export := airflow.Asset{Name: "export_2026_11_22", URI: "s3://lake/exports/2026-11-22"}
    if err := actx.OutletEvents(exportsAlias).Add(export, map[string]any{"rows": 10}); err != nil {
        return err
    }

    store := client.AssetStateStore(orders)
    mark := latest
    if mark == nil {
        mark = oldest
    }
    if mark != nil {
        if err := store.Set(actx, "watermark", mark.Timestamp.Format(time.RFC3339)); err != nil {
            return err
        }
    }
    var watermark string
    if err := store.UnmarshalJSONValue(actx, "watermark", &watermark); err != nil && !errors.Is(err, sdk.AssetStateNotFound) {
        return err
    }
    if err := store.Delete(actx, "watermark"); err != nil {
        return err
    }
    return store.Clear(actx)
}
```

## Consequences

- Every existing `Schedule: "..."` must become `Schedule: schedule.Literal("...")`, and
  `Schedule: ""` becomes no `Schedule`. The schema that `internal/genspec` injects for `schedule`,
  its test and the field's doc comment change with it.
- Every fake `sdk.Client`, such as in tests, gains the `AssetClient` methods.
- `internal/genspec` stops excluding `inlets` and `outlets`, and the serializer encodes them.
  `serializeTimetable`, `checkSchedule` and `checkDagSpec`, which take a string today, take a
  `Timetable`. `serializeTimetable` sends a `Literal` as its string and nil as null instead of the
  null, cron, once and continuous envelopes it writes today. Their constants, `cronPresets` and the
  `create_cron_data_intervals` note that cites #67938 go away, and the panic list in the `Dag` doc
  comment adds a blank `Literal`. The spec copy gains an interface case, since it returns interface
  values as they are, so the `Extra` maps and `Watchers` inside an asset and a `Timetable` would
  stay shared.
- `AssetStateStore` returns an error for an asset outside the task's inlets and outlets, as Python
  raises `KeyError`.
- The accessor returns an error for an asset outside the task's outlets, or one that only shares its
  name or URI with an outlet, and for `Add` on a non-alias accessor. It always does, whatever
  `[core] outlet_events_check_level` is set to, unlike Python's default `log`. The user-facing docs
  state this difference. These land after [#77759](https://github.com/apache/airflow/pull/77759).
- `Add`, `SetExtra`, `AddPartitions` and `TriggeringAssetEvents` can make a round trip: to fetch a
  ref, or to normalize the URI of an asset that is not declared. They return an error for a missing
  ref.
- The builders send constructor arguments, so a change to a built-in's `serialize()` needs no SDK
  change. A new constructor parameter of a timetable in the snapshot fails the argument coverage
  test from core ADR-0019 until the builder has it. `Events` sorts its dates.
- The SDK release that ships this needs a significant newsfragment about the
  `create_cron_data_intervals` shift in core ADR-0019. The newsfragment shows `schedule.Cron(...)`,
  which keeps `CronTriggerTimetable`.
