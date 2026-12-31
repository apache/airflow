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

# ADR-0004: Java Authoring Interface for Assets and Timetables

## Status

Proposed.

## Context

The shared contract for assets, timetables and Python references is in
[`airflow-core/adr/lang-sdk/0019`](../../airflow-core/adr/lang-sdk/0019-assets-and-timetables-across-lang-sdks.md).
This ADR records the Java spelling of it on the interface surface (`DagDef`) and on the
`@Airflow` annotation surface.

## Decision

1. **`Asset` and `AssetAlias` use constructor overloads, and an `Asset` is immutable.** A URI-only
   asset uses `Asset.fromUri(uri)`, and refs use `AssetRef.byName(name)` and `AssetRef.byUri(uri)`,
   because a name and a URI are both a `String` and an overload cannot tell them apart. `group`,
   `extra`, `description`, `accessControl` and `watchers` each return a new `Asset`. Java has no
   type alias, so asset and event `extra` stay `Map<String, Object>`.
2. **Conditions use `Asset.all(...)`, `Asset.any(...)`, `.and(...)` and `.or(...)`.**
3. **Builders live in classes used as namespaces**: `org.apache.airflow.sdk.schedule.Schedules`,
   `org.apache.airflow.sdk.schedule.Mappers` and `org.apache.airflow.sdk.python.Python`.
   `Timetable`, `PartitionMapper`, `Window`, `WaitPolicy` and `Trigger` are opaque interfaces. A
   builder that has options returns a final class that implements one of them, such as
   `CronTimetable`.
4. **Options use immutable values, as `Param` and `RetryDecision` (ADR-0007) do.** A Python argument
   with no default, such as a cron timezone, is a required positional argument. One optional
   argument is an overload, such as `delta(delta, interval)`, unless it is a boolean. A builder with
   a boolean option or with two or more optional arguments returns its own type, and each option is
   a method that returns a copy: `cron(expression, timezone).interval(...).runImmediately(...)` or
   `asset(condition).batchAssetEvents(true)`. An unset option takes Python's default.
   `AssetAccessControl` and `InletEventQueryParams` start from `defaults()`, as `SensorSettings`
   does in ADR-0013. No call changes a value, so a constant can be shared across Dags. The SDK
   checks a value's options when it serializes the Dag, so an invalid combination, such as `fanOut`
   over an hour window without `downstream`, fails the Dag build.
5. **`DagDef` gets `schedule(String)` and `schedule(Timetable)` overloads.** `config("schedule", ...)`
   accepts the same two types, and the generated schema field, the config value check and the
   serializer are widened to match. A string is sent as the string, which the Dag processor turns
   into a timetable (core ADR-0019 decision 8). An empty or blank string is still rejected at
   build time, and so is `Schedules.none()` as the timetable of `assetOrTime` or `assetAndTime`.
6. **On the annotation surface, `@Airflow.Schedule` marks a static, no-argument method that returns
   a `Timetable`**, since annotation attributes take only constants. The `schedule` attribute of
   `@Airflow.Dag` keeps taking a cron expression or preset. The processor rejects a class that sets
   both, or a method that is not static, takes arguments or returns another type.
7. **`TaskRef` gets `inlets(AssetLike...)` and `outlets(AssetLike...)`.** On the annotation surface
   the wiring view of an `@Airflow.Task` method returns the same `TaskRef`, so they apply inside
   `depends()`. `ConditionRef` and `SwitchRef`, which wrap their `TaskRef`, get the same two
   methods.
8. **Outlet and triggering events are on `Context`; inlet events and the asset state store are on
   `Client`**, the two arguments `Task.execute` already receives. The asset state store mirrors
   `TaskStateStore` without retention, which the asset messages do not carry. Lookups that may find
   nothing return `null`, as the existing `Client` methods do. A call that needs a round trip, such
   as resolving a ref, blocks.
9. **Inlet events take an `InletEventQueryParams` value**, which starts from
   `InletEventQueryParams.defaults()`. `extra(key, value)` is repeatable, as in Python: each call
   adds one pair.
10. **Durations are `java.time.Duration`; datetimes are `OffsetDateTime` or `Instant`.**
    `LocalDateTime` is not accepted, since it has no offset.
11. **`DagRun` (core ADR-0019 decision 12) gets `partitionKey: String?` and `partitionDate:
    OffsetDateTime?`**, null when the run has no partition.
12. **Python refs take `Map<String, ?>`**, so `Map.of(...)` with mixed value types compiles. They
    accept the values core ADR-0019 decision 6 lists: `String`, `Number`, `Boolean`, `null`, `List`,
    `Map`, `Instant`, `OffsetDateTime`, `Duration` and any `AssetExpression`. Any other value throws
    `IllegalArgumentException` when the ref is built.
13. **The SDK declares a new `supervisor_schema_version`** (core ADR-0019 decision 14), so an older
    core rejects its bundles instead of failing on the new Dag JSON.

## Signatures

```java
// org.apache.airflow.sdk
interface AssetExpression {
  AssetExpression and(AssetExpression... others);
  AssetExpression or(AssetExpression... others);
}
interface AssetLike extends AssetExpression {}              // Asset, AssetRef, AssetAlias

final class Asset implements AssetLike {                    // each method that returns Asset returns a copy
  Asset(String name);                                       // the URI defaults to the name
  Asset(String name, String uri);
  static Asset fromUri(String uri);
  Asset group(String group);                                // default "asset"
  Asset extra(Map<String, Object> extra);
  Asset description(String description);
  Asset accessControl(AssetAccessControl accessControl);
  Asset watchers(AssetWatcher... watchers);
  static AssetExpression all(AssetExpression... items);
  static AssetExpression any(AssetExpression... items);
}
final class AssetAccessControl {                            // each setter returns a copy;
  static AssetAccessControl defaults();                     //   unset fields take Python's defaults
  AssetAccessControl producerTeams(List<String> teams);     // default empty
  AssetAccessControl consumerTeams(List<String> teams);     // default unset
  AssetAccessControl allowGlobal(boolean allowGlobal);      // default true
}
final class AssetRef implements AssetLike {
  static AssetRef byName(String name);
  static AssetRef byUri(String uri);
}
final class AssetAlias implements AssetLike {
  AssetAlias(String name);
  AssetAlias(String name, String group);                    // group defaults to "asset"
}
final class AssetWatcher {
  AssetWatcher(String name, Trigger trigger);               // trigger must name a BaseEventTrigger
}
interface Timetable {}                                      // these opaque types are in this package;
interface PartitionMapper {}                                // Window, WaitPolicy and Direction are
interface Trigger {}                                        // in org.apache.airflow.sdk.schedule

// DagDef and TaskRef
DagDef schedule(String expression);                         // cron expression or preset
DagDef schedule(Timetable timetable);
DagDef config(String key, Object value);                    // "schedule": String or Timetable
TaskRef<T> inlets(AssetLike... assets);
TaskRef<T> outlets(AssetLike... assets);

// Context
OutletEventAccessor outletEvents(AssetLike asset);          // IllegalStateException if asset is not an outlet,
                                                            //   or only shares its name or URI with one
List<TriggeringAssetEvent> triggeringAssetEvents(AssetLike asset);
interface OutletEventAccessor {
  void setExtra(Map<String, Object> extra);
  void addPartitions(String... keys);                       // IllegalStateException on an alias
  void add(Asset asset);                                    // IllegalStateException on a non-alias
  void add(Asset asset, Map<String, Object> extra);
  void add(AssetRef asset);
  void add(AssetRef asset, Map<String, Object> extra);
}

// Client
InletEventAccessor inletEvents(AssetLike asset);           // IllegalStateException if asset is not an inlet
AssetStateStore assetStateStore(Asset asset);
AssetStateStore assetStateStore(AssetRef asset);
final class InletEventQueryParams {                         // each setter returns a copy
  static InletEventQueryParams defaults();
  InletEventQueryParams after(OffsetDateTime after);
  InletEventQueryParams after(Instant after);
  InletEventQueryParams before(OffsetDateTime before);
  InletEventQueryParams before(Instant before);
  InletEventQueryParams ascending(boolean ascending);       // default true
  InletEventQueryParams limit(int limit);
  InletEventQueryParams partitionKey(String key);
  InletEventQueryParams partitionKeyPattern(String pattern);
  InletEventQueryParams extra(String key, String value);    // adds one pair
}
interface InletEventAccessor {
  List<AssetEvent> query();
  List<AssetEvent> query(InletEventQueryParams params);
  AssetEvent first();                                       // oldest, or null when none; first and last
  AssetEvent first(InletEventQueryParams params);           //   ignore ascending and limit in params
  AssetEvent last();                                        // newest, or null when none
  AssetEvent last(InletEventQueryParams params);
}
interface AssetStateStore {
  Object get(String key);                                   // null when absent
  void set(String key, Object value);
  void delete(String key);
  void clear();
}
// AssetEvent getters: getId, getTimestamp (OffsetDateTime), getExtra, getAsset (name, uri, group,
// extra), getSourceDagId, getSourceTaskId, getSourceRunId, getSourceMapIndex (Integer),
// getPartitionKey. created_dagruns is not exposed. TriggeringAssetEvent, from consumed_asset_events,
// has the same getters except getId, has no group in getAsset, and adds getSourceAliases (List<String>).

// org.apache.airflow.sdk.schedule: a builder with options returns one of these final classes.
// Each option method returns a copy, and an unset option takes Python's default.
interface Window {}
interface WaitPolicy {}
enum Direction { FORWARD, BACKWARD }
final class CronTimetable implements Timetable {            // cron and multipleCron
  CronTimetable interval(Duration interval);
  CronTimetable runImmediately(boolean runImmediately);     // the last runImmediately call wins;
  CronTimetable runImmediately(Duration window);            //   run_immediately=None is not exposed
}
final class CronPartitionTimetable implements Timetable {
  CronPartitionTimetable runOffset(int runOffset);
  CronPartitionTimetable runImmediately(boolean runImmediately);
  CronPartitionTimetable runImmediately(Duration window);
  CronPartitionTimetable keyFormat(String keyFormat);
}
final class EventsTimetable implements Timetable {
  EventsTimetable restrictToEvents(boolean restrictToEvents);
  EventsTimetable description(String description);
}
final class AssetTimetable implements Timetable {
  AssetTimetable batchAssetEvents(boolean batchAssetEvents);
}
final class AssetOrTimeTimetable implements Timetable {
  AssetOrTimeTimetable batchAssetEvents(boolean batchAssetEvents);
}
final class PartitionedAssetTimetable implements Timetable {
  PartitionedAssetTimetable defaultMapper(PartitionMapper mapper);   // default identity()
  PartitionedAssetTimetable mapper(AssetLike asset, PartitionMapper mapper);   // one call per asset
  PartitionedAssetTimetable batchAssetEvents(boolean batchAssetEvents);
}
final class TemporalMapper implements PartitionMapper {     // startOfHour through startOfYear
  TemporalMapper timezone(String timezone);
  TemporalMapper inputFormat(String inputFormat);
  TemporalMapper outputFormat(String outputFormat);
  TemporalMapper maxDownstreamKeys(int maxDownstreamKeys);
}
final class ProductMapper implements PartitionMapper {
  ProductMapper delimiter(String delimiter);
  ProductMapper maxDownstreamKeys(int maxDownstreamKeys);
}
final class RollupMapper implements PartitionMapper {
  RollupMapper waitPolicy(WaitPolicy waitPolicy);
  RollupMapper maxDownstreamKeys(int maxDownstreamKeys);
}
final class FanOutMapper implements PartitionMapper {
  FanOutMapper downstream(PartitionMapper downstream);
  FanOutMapper maxDownstreamKeys(int maxDownstreamKeys);
}

// org.apache.airflow.sdk.schedule.Schedules
static CronTimetable cron(String expression, String timezone);
static Timetable cronDataInterval(String expression, String timezone);
static CronTimetable multipleCron(List<String> expressions, String timezone);
static CronPartitionTimetable cronPartition(String expression, String timezone);
static Timetable delta(Duration delta);
static Timetable delta(Duration delta, Duration interval);
static Timetable deltaDataInterval(Duration delta);
static EventsTimetable events(List<OffsetDateTime> dates);
static Timetable once();
static Timetable continuous();
static Timetable none();
static Timetable partitionedAtRuntime();
// batchAssetEvents unset takes Python's default; false is rejected for AND conditions and rollups.
static AssetTimetable asset(AssetExpression condition);
static AssetOrTimeTimetable assetOrTime(AssetExpression condition, Timetable timetable);
static Timetable assetAndTime(AssetExpression condition, Timetable timetable);
static PartitionedAssetTimetable partitionedAsset(AssetExpression condition);

// org.apache.airflow.sdk.schedule.Mappers: every mapper takes maxDownstreamKeys
static PartitionMapper identity();
static PartitionMapper identity(int maxDownstreamKeys);
static PartitionMapper fixedKey(String downstreamKey);
static PartitionMapper fixedKey(String downstreamKey, int maxDownstreamKeys);
static PartitionMapper allowedKey(List<String> allowedKeys);
static PartitionMapper allowedKey(List<String> allowedKeys, int maxDownstreamKeys);
static TemporalMapper startOfHour();        // also startOfDay, startOfWeek, startOfMonth, startOfQuarter
                                            // and startOfYear
static PartitionMapper chain(List<PartitionMapper> mappers);    // two or more
static PartitionMapper chain(List<PartitionMapper> mappers, int maxDownstreamKeys);
static ProductMapper product(List<PartitionMapper> mappers);    // two or more
// A window matches the upstream mapper's granularity, such as startOfDay() with dayWindow().
static RollupMapper rollup(PartitionMapper upstream, Window window);
static FanOutMapper fanOut(PartitionMapper upstream, Window window);  // hour and segment windows need
                                                                      // downstream(...)
static Window hourWindow();                 // dayWindow, weekWindow, monthWindow, quarterWindow and
static Window hourWindow(Direction direction);  // yearWindow have the same two overloads
static Window segmentWindow(List<String> segments);
static WaitPolicy waitForAll();
static WaitPolicy minimumCount(int n);      // n != 0; negative counts from the expected total

// org.apache.airflow.sdk.Airflow (annotation surface)
@interface Schedule {}                                      // on a static Timetable method with no arguments

// org.apache.airflow.sdk.python.Python
static Timetable timetableRef(String path, Map<String, ?> kwargs);               // constructor arguments
static PartitionMapper partitionMapperRef(String path, Map<String, ?> kwargs);
static Trigger triggerRef(String path, Map<String, ?> kwargs);
static Trigger triggerRef(String path, Map<String, ?> kwargs, String queue);      // queue: triggerer queue
```

## Example

The builder lists show every overload and option; a real Dag passes one timetable to `schedule`.

```java
import static org.apache.airflow.sdk.schedule.Mappers.*;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.python.Python;
import org.apache.airflow.sdk.schedule.*;

public class Reports {
  static final Asset ORDERS = new Asset("orders", "s3://lake/orders")
      .group("sales")
      .extra(Map.of("owner", "sales"))
      .description("Orders from the storefront")
      .accessControl(AssetAccessControl.defaults()
          .producerTeams(List.of("sales")).consumerTeams(List.of("finance")).allowGlobal(false))
      .watchers(new AssetWatcher("orders_queue",
          Python.triggerRef("my_plugin.triggers.OrdersQueueTrigger", Map.of("queue_name", "orders"), "default")));
  static final Asset INVOICES = new Asset("invoices");
  static final Asset EVENTS = new Asset("events", "s3://lake/events");
  static final Asset ARCHIVE = Asset.fromUri("s3://lake/archive");
  static final AssetRef CUSTOMERS = AssetRef.byName("customers");
  static final AssetRef RAW_FILES = AssetRef.byUri("s3://lake/raw");
  static final AssetAlias EXPORTS = new AssetAlias("daily_exports", "sales");
  static final AssetAlias ADHOC = new AssetAlias("adhoc_exports");
  static final Trigger PLAIN = Python.triggerRef("my_plugin.triggers.FileTrigger", Map.of("path", "/data"));

  static final AssetExpression BOTH = ORDERS.and(CUSTOMERS);
  static final AssetExpression EITHER = Asset.any(ORDERS, Asset.all(CUSTOMERS, RAW_FILES)).or(INVOICES);

  static final List<Timetable> TIMETABLES = List.of(
      Schedules.cron("0 3 * * *", "UTC"),
      Schedules.cron("0 3 * * *", "Europe/Amsterdam").interval(Duration.ofHours(1))
          .runImmediately(Duration.ofHours(2)),
      Schedules.cronDataInterval("@daily", "UTC"),
      Schedules.multipleCron(List.of("0 3 * * 1-5", "0 9 * * 6"), "UTC"),
      Schedules.multipleCron(List.of("0 3 * * 1-5"), "UTC").runImmediately(true),
      Schedules.cronPartition("0 0 * * *", "UTC"),
      Schedules.cronPartition("0 0 * * *", "UTC").runImmediately(Duration.ofHours(1)),
      Schedules.cronPartition("0 0 * * *", "UTC").runOffset(-1).runImmediately(false).keyFormat("%Y-%m-%d"),
      Schedules.delta(Duration.ofHours(6)),
      Schedules.delta(Duration.ofHours(6), Duration.ofHours(1)),
      Schedules.deltaDataInterval(Duration.ofDays(1)),
      Schedules.events(List.of(OffsetDateTime.parse("2026-12-24T00:00:00Z"))),
      Schedules.events(List.of(OffsetDateTime.parse("2026-12-31T00:00:00+01:00")))
          .restrictToEvents(true).description("Holidays"),
      Schedules.once(),
      Schedules.continuous(),
      Schedules.none(),
      Schedules.partitionedAtRuntime(),
      Schedules.asset(EITHER),
      Schedules.asset(EITHER).batchAssetEvents(true),
      Schedules.assetOrTime(ORDERS, Schedules.cron("0 3 * * *", "UTC")),
      Schedules.assetOrTime(ORDERS, Schedules.cron("0 3 * * *", "UTC")).batchAssetEvents(false),
      Schedules.assetAndTime(BOTH, Schedules.cron("0 3 * * *", "UTC")),
      Schedules.partitionedAsset(ORDERS),
      Schedules.partitionedAsset(BOTH)
          .defaultMapper(startOfDay().timezone("Europe/Amsterdam").inputFormat("%Y-%m-%d")
              .outputFormat("%Y-%m-%d").maxDownstreamKeys(1))
          .mapper(CUSTOMERS, chain(List.of(startOfHour(), fixedKey("all")), 10))
          .mapper(ORDERS, product(List.of(identity(), allowedKey(List.of("eu", "us"))))
              .delimiter("|").maxDownstreamKeys(4))
          .batchAssetEvents(true),
      Python.timetableRef("my_plugin.timetables.Workday", Map.of("holidays", "us")));

  static final List<PartitionMapper> MAPPERS = List.of(
      identity(2),
      fixedKey("all", 1),
      allowedKey(List.of("eu"), 1),
      chain(List.of(startOfWeek(), startOfMonth())),
      product(List.of(startOfQuarter(), startOfYear())),
      rollup(startOfHour().timezone("UTC"), hourWindow()),
      rollup(startOfDay(), dayWindow(Direction.FORWARD)),
      rollup(startOfMonth().inputFormat("%Y-%m-%d"), monthWindow())
          .waitPolicy(minimumCount(-2)).maxDownstreamKeys(1),
      rollup(fixedKey("all_regions"), segmentWindow(List.of("eu", "us"))).waitPolicy(waitForAll()),
      rollup(startOfMonth(), monthWindow(Direction.BACKWARD)),
      fanOut(startOfWeek().outputFormat("%Y-%m-%d"), weekWindow()),
      fanOut(startOfWeek(), weekWindow(Direction.BACKWARD)).maxDownstreamKeys(7),
      fanOut(startOfHour(), hourWindow(Direction.FORWARD)).downstream(startOfHour()),
      fanOut(identity(), segmentWindow(List.of("eu", "us"))).downstream(identity()),
      fanOut(startOfQuarter().timezone("UTC"), quarterWindow()),
      fanOut(startOfQuarter(), quarterWindow(Direction.FORWARD)),
      fanOut(startOfYear().timezone("UTC"), yearWindow()),
      fanOut(startOfYear(), yearWindow(Direction.BACKWARD)),
      rollup(startOfDay().timezone("UTC"), dayWindow()),
      Python.partitionMapperRef("my_plugin.mappers.FiscalQuarter", Map.of("start_month", 4)));

  public static List<DagDef> dags() {
    var cron = new DagDef("cron_report").schedule("0 3 * * *").config("queue", "java");
    var legacy = new DagDef("legacy_report").config("schedule", "@daily");
    var daily = new DagDef("daily_report").schedule(Schedules.asset(BOTH)).config("queue", "java");
    List<DagDef> dags = List.of(cron, legacy, daily);
    for (DagDef dag : dags) {
      dag.task("load", Load.class)
          .inlets(ORDERS, CUSTOMERS, RAW_FILES, EXPORTS, ARCHIVE)
          .outlets(ORDERS, EXPORTS, ADHOC, EVENTS);
    }
    return dags;
  }

  public static class Load implements Task {
    @Override
    public void execute(Context context, Client client) {
      List<TriggeringAssetEvent> why = context.triggeringAssetEvents(ORDERS);

      List<AssetEvent> recent = client.inletEvents(ORDERS).query(InletEventQueryParams.defaults()
          .after(OffsetDateTime.parse("2026-11-01T00:00:00Z"))
          .before(Instant.parse("2026-11-23T00:00:00Z"))
          .ascending(false)
          .limit(10)
          .partitionKey("2026-11-22")
          .partitionKeyPattern("^2026-11-")
          .extra("region", "eu")
          .extra("tier", "gold"));
      List<AssetEvent> all = client.inletEvents(ARCHIVE).query(InletEventQueryParams.defaults()
          .after(Instant.parse("2026-01-01T00:00:00Z"))
          .before(OffsetDateTime.parse("2026-12-31T00:00:00Z")));
      List<AssetEvent> raw = client.inletEvents(RAW_FILES).query();
      AssetEvent oldest = client.inletEvents(CUSTOMERS).first();
      AssetEvent oldestToday = client.inletEvents(CUSTOMERS)
          .first(InletEventQueryParams.defaults().partitionKey("2026-11-22"));
      AssetEvent latest = client.inletEvents(EXPORTS).last();
      AssetEvent latestEu = client.inletEvents(EXPORTS).last(InletEventQueryParams.defaults().extra("region", "eu"));

      context.outletEvents(ORDERS).setExtra(Map.of("rows", recent.size(), "archived", all.size(), "raw", raw.size(),
          "triggers", why.size()));
      context.outletEvents(ORDERS).addPartitions("2026-11-22", "2026-11-23");
      context.outletEvents(EXPORTS).add(new Asset("export_2026_11_22", "s3://lake/exports/2026-11-22"), Map.of("rows", 10));
      context.outletEvents(ADHOC).add(CUSTOMERS);
      context.outletEvents(ADHOC).add(INVOICES);
      context.outletEvents(EXPORTS).add(RAW_FILES, Map.of("rows", 1));

      AssetStateStore store = client.assetStateStore(ORDERS);
      for (AssetEvent mark : new AssetEvent[] {latest, latestEu, oldestToday, oldest}) {
        if (mark != null) {
          store.set("watermark", mark.getTimestamp().toString());
          break;
        }
      }
      Object watermark = store.get("watermark");
      client.assetStateStore(CUSTOMERS).set("seen", watermark != null);
      store.delete("watermark");
      store.clear();
    }
  }
}
```

The annotation surface spells a timetable schedule with `@Airflow.Schedule`:

```java
@Airflow.Dag(id = "daily_report_annotated", queue = "java")
public class DailyReport {
  static final Asset ORDERS = new Asset("orders", "s3://lake/orders");

  @Airflow.Schedule
  static Timetable schedule() {
    return Schedules.asset(ORDERS);
  }

  @Airflow.Task
  public void load(Context context) {
    context.outletEvents(ORDERS).setExtra(Map.of("rows", 1));
  }

  @Airflow.Deps
  static class Wiring implements DailyReportDeps {
    void depends() {
      load().inlets(ORDERS).outlets(ORDERS);
    }
  }
}

@Airflow.Dag(id = "cron_report_annotated", schedule = "0 3 * * *")   // unchanged
public class CronReport { /* ... */ }
```

## Consequences

- Existing `config("schedule", "...")` calls and `@Airflow.Dag(schedule = "...")` attributes keep
  working. The serializer sends a string or unset schedule as the string or null instead of the
  timetable envelopes it writes today. The `create_cron_data_intervals` part of its TODO for #67938
  goes away; the `[core] default_timezone` part stays.
- `@Airflow.Schedule` is generated with the other annotations in `sdk/build.gradle.kts`, and the
  annotation processor adds it to its supported annotation types.
- `outletEvents` for an asset outside the task's outlets, or one that only shares its name or URI
  with an outlet, and `add` on a non-alias accessor, throw. They always throw, whatever
  `[core] outlet_events_check_level` is set to, unlike Python's default `log`. The user-facing docs
  state this difference. These land after [#77759](https://github.com/apache/airflow/pull/77759).
- `assetStateStore` throws for an asset outside the task's inlets and outlets, as Python raises
  `KeyError`.
- `add` with a ref makes a round trip to fetch it, and with an asset whose URI is not declared, a
  round trip to normalize it. `outletEvents` and `triggeringAssetEvents` make one when they need a
  ref or an undeclared URI. All of them block.
- Ten option classes join the public API: `CronTimetable`, `CronPartitionTimetable`,
  `EventsTimetable`, `AssetTimetable`, `AssetOrTimeTimetable`, `PartitionedAssetTimetable`,
  `TemporalMapper`, `ProductMapper`, `RollupMapper` and `FanOutMapper`. A new Python option becomes a
  new method on one of them.
- The builders send constructor arguments, so a change to a built-in's `serialize()` needs no SDK
  change. A new constructor parameter of a timetable in the snapshot fails the argument coverage
  test from core ADR-0019 until the builder has it. `events` sorts its dates.
- The SDK release that ships this needs a significant newsfragment about the
  `create_cron_data_intervals` shift in core ADR-0019. The newsfragment shows `Schedules.cron(...)`,
  which keeps `CronTriggerTimetable`.
