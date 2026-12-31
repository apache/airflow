/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Turns a Dag declared in TypeScript into Airflow's DagSerialization v3 JSON —
// what the Dag processor stores and the scheduler reads. The format is
// Airflow-internal rather than an SDK schema, so it is reimplemented per
// language against `airflow-core/src/airflow/serialization/schema.json`; see
// `airflow-core/adr/lang-sdk/0004-dag-parsing.md` for the field table this
// follows, and the Java SDK's `Serde.kt` for the same job in another language.
//
// Byte-parity with Python's serializer is not the goal — Python omits fields
// against a `client_defaults` table this SDK does not receive. What has to hold
// is that `DagSerialization.from_dict` rebuilds the same Dag, which
// scripts/ci/lang_sdk_serialization/compare.py checks against Python's own serialization.
//
// This module only produces the payload. Answering a Dag-parsing request with
// it is the bundle's job, once the coordinator has a parse request to answer.

import { relative as relativePath } from "node:path";

import {
  DAG_SCHEMA_FIELDS,
  SERIALIZATION_VERSION,
  TASK_SCHEMA_FIELDS,
  type SchemaField,
} from "../generated/dag-schema-fields.js";
import type { JsonValue } from "../sdk/client-types.js";
import {
  DOWNSTREAM_JOIN_SUFFIX,
  getAllIterationsRead,
  getDagEdgeLabellings,
  getDagLoops,
  getDagTaskGroups,
  getDagTaskInputs,
  getDagTaskMappings,
  getDagTaskRecords,
  isTaskRef,
  UPSTREAM_JOIN_SUFFIX,
  type Dag,
  type LoopRecord,
  type MappingRecord,
  type RecordedInputs,
  type TaskGroupRecord,
  type TaskRecord,
} from "../sdk/dag.js";
import { buildDagGraph, type DagGraph } from "../sdk/dag-graph.js";
import { getSourceNode, isMappedTaskRef, type SourceNode } from "../sdk/mapping.js";
import type { Param, Params } from "../sdk/param.js";
import { describeType, toPlainJson } from "../sdk/plain-json.js";

/** A serialized Dag: JSON, by the time it reaches the supervisor as msgpack. */
type SerializedValue = JsonValue;

/** Airflow's type/var encoding, as `BaseSerialization.serialize()` emits it. */
interface TypeEncoded {
  readonly __type: string;
  readonly __var: SerializedValue;
}

/**
 * Identity every TypeScript task carries, in place of the Python operator class
 * a Python Dag would name.
 *
 * Fixed rather than derived: nothing on the Airflow side imports `_task_module`
 * — `SerializedBaseOperator.populate_operator` only compares the pair as
 * strings when matching plugin extra links — so the pair is free to name the
 * coordinator that actually runs the task, which makes every TypeScript task
 * greppable in the UI and the metadata DB.
 */
const TASK_TYPE = "TypeScriptOperator";
const TASK_MODULE = "airflow.sdk.coordinators.node";

/**
 * Marks the tasks this SDK serialized, as the Java SDK marks its own.
 *
 * Nothing in airflow-core reads it today; the `operator` schema definition
 * allows additional properties, so it rides along as a marker for tooling that
 * wants to tell language-native tasks apart without parsing `_task_module`.
 */
const TASK_LANGUAGE = "typescript";

/**
 * Python's `DAG.edge_info`, keying a group end by its join node as Python does.
 *
 * This replays all labels in the order they were set, because Python writes a label each time it
 * draws an edge. When two labels land on one entry, the label set last is the one kept.
 */
function serializeEdgeInfo(dag: Dag, graph: DagGraph): SerializedValue {
  const groups = getDagTaskGroups(dag);
  const grouped = new Set([...groups.values()].flatMap((group) => group.taskIds));
  const info: Record<string, Record<string, SerializedValue>> = {};
  const put = (from: string, to: string, label: string): void => {
    (info[from] ??= {})[to] = { label };
  };
  for (const { upstream, downstream, label, receiver } of getDagEdgeLabellings(dag)) {
    const from = groups.has(upstream) ? upstream + DOWNSTREAM_JOIN_SUFFIX : upstream;
    const to = groups.has(downstream) ? downstream + UPSTREAM_JOIN_SUFFIX : downstream;
    put(from, to, label);
    // Python's `extract >> Label("x") >> group` also labels the edge from extract to each root of
    // the group. Python's `report << Label("x") << group` labels the edge from each leaf of the
    // group to report. Python labels these task edges only when a task is the receiver, as in
    // `extracted.before(...)` or `reported.after(...)`, and only when no group holds that task.
    // When a group holds the task, Python replaces the task with that group, and the label goes
    // on the edge between the two groups. This code keeps the task as the end of the edge,
    // because a label never changes the ends of its edge. Neither Python nor this code labels a
    // task edge in that case.
    const task = receiver === "upstream" ? upstream : downstream;
    if (groups.has(task) || grouped.has(task)) continue;
    for (const end of graph.groupEndsReached.get(upstream)?.get(downstream) ?? []) {
      if (receiver === "upstream") put(upstream, end, label);
      else put(end, downstream, label);
    }
  }
  return info;
}

/** The Dags this task depends on, for the UI dependency graph. */
function serializeDagDependencies(
  dagId: string,
  taskId: string,
  record: TaskRecord,
): SerializedValue[] {
  return (record.operator?.getDagDependencies?.() ?? []).map((dependency) => ({
    source: dagId,
    target: dependency.target,
    label: record.spec.taskDisplayName || taskId,
    dependency_type: dependency.dependencyType,
    dependency_id: taskId,
  }));
}

/** How one set of authoring fields is written into a serialized object. */
interface FieldRules {
  readonly fields: Readonly<Record<string, SchemaField>>;
  /**
   * Fields whose {__type, __var} wrapper survives; every other field is
   * unwrapped to the bare __var, as Python's `serialize_to_json` does.
   *
   * Neither set overlaps the generated authoring fields today, so in practice
   * everything is unwrapped. They are named so that a decorated field added to
   * the schema later takes the right path rather than silently losing its
   * wrapper. Source: `DagSerialization._decorated_fields` and
   * `OperatorSerialization._decorated_fields`.
   */
  readonly decorated: ReadonlySet<string>;
  /** Fields never written, whatever the author set. */
  readonly omitted: ReadonlySet<string>;
}

const DAG_FIELD_RULES: FieldRules = {
  fields: DAG_SCHEMA_FIELDS,
  decorated: new Set(["default_args", "access_control"]),
  omitted: new Set(),
};

const TASK_FIELD_RULES: FieldRules = {
  fields: TASK_SCHEMA_FIELDS,
  decorated: new Set(["executor_config"]),
  // Python drops both unless the operator names an email recipient
  // (`OperatorSerialization._serialize_node`). A TypeScript task has no `email`
  // field to name one, so writing them would describe a notification that can
  // never be sent.
  omitted: new Set(["email_on_failure", "email_on_retry"]),
};

const NULL_TIMETABLE = "airflow.timetables.simple.NullTimetable";
const ONCE_TIMETABLE = "airflow.timetables.simple.OnceTimetable";
const CONTINUOUS_TIMETABLE = "airflow.timetables.simple.ContinuousTimetable";
const CRON_TIMETABLE = "airflow.timetables.trigger.CronTriggerTimetable";

/** Serialize one Dag to the `dag` object of a DagSerialization v3 payload. */
export function serializeDag(
  dag: Dag,
  fileloc: string,
  relativeFileloc: string,
): Record<string, SerializedValue> {
  const graph = buildDagGraph(dag);
  validateSetupTeardown(dag, graph);
  const inputs = getDagTaskInputs(dag);
  const mappings = getDagTaskMappings(dag);
  const dagDependencies: SerializedValue[] = [];
  const data: Record<string, SerializedValue> = {
    dag_id: dag.dagId,
    fileloc,
    relative_fileloc: relativeFileloc,
    // Python derives this from `start_date.tzinfo`, so a cron schedule there
    // runs in the zone the start date was written in. `startDate` is a Date,
    // which is an instant and carries no zone, so there is nothing to derive:
    // a native TypeScript Dag's cron is read in UTC.
    timezone: "UTC",
    timetable: serializeTimetable(dag.spec.schedule, dag.dagId),
    tasks: [...getDagTaskRecords(dag)].map(([taskId, record]) => {
      dagDependencies.push(...serializeDagDependencies(dag.dagId, taskId, record));
      return serializeTask(
        dag.dagId,
        taskId,
        record,
        graph.downstreamTaskIds.get(taskId),
        inputs.get(taskId),
        dag.spec.queue,
        dag.spec.params,
        mappings.get(taskId),
      );
    }),
    dag_dependencies: dagDependencies,
    task_group: serializeTaskGroups(dag, graph),
    edge_info: serializeEdgeInfo(dag, graph),
    params: serializeParams(dag.spec.params, null),
    // Always written by Python's serializer, so a Dag without either still
    // round-trips to the same object.
    deadline: null,
    allowed_run_types: null,
  };
  // A field the Dag leaves unset stays out, including the ones Python reads from
  // config, such as max_active_tasks and catchup: Airflow fills those in from its
  // own config when it receives the Dag.
  applySchemaFields(data, dag.spec, DAG_FIELD_RULES, `Dag "${dag.dagId}"`);
  return data;
}

/**
 * The Dag as the supervisor's Python sidecar reads it to resolve a mapped task's arguments: the
 * document the Dag processor receives, `{ __version, dag }`. The sidecar reads only the tasks and
 * task groups, so the file location is the bundle-relative path the task was started with.
 */
export function serializeDagForSupervisor(
  dag: Dag,
  relativeFileloc: string,
): Record<string, SerializedValue> {
  return {
    __version: SERIALIZATION_VERSION,
    dag: serializeDag(dag, relativeFileloc, relativeFileloc),
  };
}

/**
 * The task's spec with the Dag's queue filled in when the task names none.
 *
 * Merged before the fields are written so a task-level queue takes precedence.
 * A Dag-level queue is preserved even when it equals the schema default, just
 * like any other task field the author explicitly set.
 */
function withDagQueue(spec: object, dagQueue: string | undefined): object {
  if (dagQueue === undefined || ("queue" in spec && spec.queue !== undefined)) return spec;
  return { ...spec, queue: dagQueue };
}

/** Serialize one task, with its downstream edges sorted for a stable payload. */
function serializeTask(
  dagId: string,
  taskId: string,
  record: TaskRecord,
  downstream: ReadonlySet<string> | undefined,
  inputs: RecordedInputs | undefined,
  dagQueue: string | undefined,
  dagParams: Params | undefined,
  mapping: MappingRecord | undefined,
): SerializedValue {
  const data: Record<string, SerializedValue> = {
    task_id: taskId,
    task_type: record.operator?.taskType ?? TASK_TYPE,
    _task_module: TASK_MODULE,
    language: TASK_LANGUAGE,
    // Python's operator serializer always emits this — its list value never
    // matches the tuple default it is compared against. A TypeScript task has
    // no Jinja templating, so the list is empty rather than absent.
    template_fields: [],
    // The TypeScript runtime runs every task of a TypeScript Dag, a trigger task
    // included, so every one of them is a stub. `is_stub` marks a task whose
    // arguments the API server resolves per instance and sends to a foreign
    // runtime, as `@task.stub` does on the Python side. `get_arg_bindings` reads
    // nothing without it.
    is_stub: true,
    // Python's serializer always writes it, and core reads it unguarded: a loop's
    // `terminal_is_mapped` is this flag of its terminal task.
    _needs_expansion: mapping !== undefined,
  };
  const label = `task "${taskId}" of Dag "${dagId}"`;
  if (record.operator) {
    // Names the provider operator it mirrors, so the UI labels it as one. Python leaves it out
    // when it is the task type.
    if (record.operator.operatorName !== data["task_type"]) {
      data["_operator_name"] = record.operator.operatorName;
    }
    Object.assign(data, record.operator.serialize?.(label));
  }
  const bindings =
    mapping === undefined ? serializeArgBindings(inputs, label) : serializeMappedBindings(mapping);
  if (bindings) data["_arg_bindings"] = bindings;
  // setup() and teardown() set these on the record, so they are no task option.
  if (record.isSetup) data["is_setup"] = true;
  if (record.isTeardown) {
    data["is_teardown"] = true;
    if (record.onFailureFailDagrun) data["on_failure_fail_dagrun"] = true;
  }
  // Lets `NotPreviouslySkippedDep` re-skip a cleared downstream, as Python's SkipMixin does.
  if (record.canSkipDownstream) data["_can_skip_downstream"] = true;
  // A mapped task keeps its settings in `partial_kwargs`, where Python writes them.
  const partialKwargs = mapping === undefined ? undefined : serializeMapping(data, mapping, label);
  applySchemaFields(
    data,
    withDagQueue(record.spec, dagQueue),
    TASK_FIELD_RULES,
    label,
    partialKwargs,
  );
  // Python writes a task's params only when it has some, and at the top level for a mapped task
  // too: `_serialize_node` writes them for every operator.
  const params = serializeTaskParams(dagParams, record.spec.params);
  if (params.length > 0) data["params"] = params;
  if (downstream?.size) {
    data["downstream_task_ids"] = [...downstream].sort();
  }
  return { __type: "operator", __var: data };
}

const RETURN_VALUE_KEY = "return_value";

/**
 * Mark the task as mapped and write its expand input, as Python's decorated mapped operator does:
 * `expandKwargs` is `list-of-dicts` and `expand` is `dict-of-lists`, each read from the
 * `op_kwargs_expand_input` its `_expand_input_attr` names. Returns the task's `partial_kwargs`,
 * holding the `partial` values, for the task's own settings to join.
 *
 * The keys keep the order the author wrote them in, since it decides the order of a cross product.
 */
function serializeMapping(
  data: Record<string, SerializedValue>,
  mapping: MappingRecord,
  label: string,
): Record<string, SerializedValue> {
  data["_is_mapped"] = true;
  data["_expand_input_attr"] = "op_kwargs_expand_input";
  // Only `expandKwargs` reads it: Python's `strict`, which rejects a key that `partial` also sets.
  data["_disallow_kwargs_override"] = mapping.expandKwargs !== undefined;
  data["op_kwargs_expand_input"] = serializeExpandInput(mapping, label);
  const fixed: Record<string, SerializedValue> = {};
  for (const [name, value] of Object.entries(mapping.partial)) {
    fixed[name] = encodeMappedInput(value, `Input "${name}" of ${label}`);
  }
  const partialKwargs: Record<string, SerializedValue> = {
    op_kwargs: { __type: "dict", __var: fixed },
    op_args: [],
  };
  data["partial_kwargs"] = partialKwargs;
  return partialKwargs;
}

function serializeExpandInput(mapping: MappingRecord, label: string): SerializedValue {
  const { expand, expandKwargs } = mapping;
  if (expandKwargs !== undefined) {
    const what = `expandKwargs() of ${label}`;
    return {
      type: "list-of-dicts",
      value:
        getSourceNode(expandKwargs) === undefined
          ? (expandKwargs as readonly unknown[]).map((item) =>
              serializeValue(toPlainJson(item, `An item of ${what}`)),
            )
          : encodeMappedInput(expandKwargs, what),
    };
  }
  const expanded: Record<string, SerializedValue> = {};
  for (const [name, source] of Object.entries(expand ?? {})) {
    expanded[name] = encodeMappedInput(source, `Input "${name}" of ${label}`);
  }
  return { type: "dict-of-lists", value: { __type: "dict", __var: expanded } };
}

/**
 * One `partial` value or expand source: a literal as plain JSON, or what reads another task's
 * output. A reference or a `map`, `zip` or `concat` result is the outermost `xcomref`, whose nested
 * sources are bare dicts, as `serialize_xcom_arg` writes them.
 */
function encodeMappedInput(value: unknown, label: string): SerializedValue {
  const node = getSourceNode(value);
  if (node !== undefined) return { __type: "xcomref", __var: encodeSource(node, label) };
  // Every reference has a source node but the one that reads every iteration of a loop. It is
  // written as a reference to the loop's task, which the sidecar resolves to every iteration, as
  // Python's partial() does with a loop task read from outside its loop.
  const every = isTaskRef(value) ? getAllIterationsRead(value) : undefined;
  if (every !== undefined) {
    return { __type: "xcomref", __var: { task_id: every.taskId, key: RETURN_VALUE_KEY } };
  }
  return serializeValue(toPlainJson(value, label));
}

/**
 * A source tree as Python writes an `XComArg`. `callables` holds each `map` function's source text
 * for the UI to show: core never reads it, since the runtime applies the real functions.
 */
function encodeSource(node: SourceNode, label: string): Record<string, SerializedValue> {
  switch (node.kind) {
    case "ref":
      return { task_id: node.taskId, key: RETURN_VALUE_KEY };
    case "map":
      return {
        type: "map",
        arg: encodeSource(node.arg, label),
        callables: node.fns.map((fn) => fn.toString()),
      };
    case "zip":
      return {
        type: "zip",
        args: node.args.map((arg) => encodeSource(arg, label)),
        ...(node.padding !== undefined && {
          fillvalue: serializeValue(toPlainJson(node.padding.value, `zip() padding of ${label}`)),
        }),
      };
    case "concat":
      return { type: "concat", args: node.args.map((arg) => encodeSource(arg, label)) };
  }
}

/**
 * A Param as `BaseSerialization._serialize_param` writes it. A param with no default is
 * `{"__type": "arg_not_set", "__var": null}`, which Python writes for its `NOTSET`; the server reads
 * that back as a param the run's `conf` has to supply.
 */
function serializeParam(param: Param, source: "dag" | "task" | null): SerializedValue {
  return {
    __class: "airflow.sdk.definitions.param.Param",
    default: "required" in param && param.required ? ARG_NOT_SET : serializeValue(param.value),
    description: param.description ?? null,
    schema: serializeValue(param.schema ?? {}),
    source,
  };
}

const ARG_NOT_SET: SerializedValue = { __type: "arg_not_set", __var: null };

/** The Dag's params as `[name, param]` pairs, the ordered form Python writes. */
function serializeParams(
  params: Params | undefined,
  source: "dag" | "task" | null,
): SerializedValue[] {
  return Object.entries(params ?? {}).map(([name, param]) => [name, serializeParam(param, source)]);
}

/**
 * A task's params: the Dag's, marked as the Dag's, with the task's own on top, as the Task SDK's
 * `get_merged_defaults` merges them. A name both declare keeps its place and takes the task's param.
 */
function serializeTaskParams(
  dagParams: Params | undefined,
  taskParams: Params | undefined,
): SerializedValue[] {
  const merged = new Map<string, SerializedValue>();
  for (const [name, param] of Object.entries(dagParams ?? {})) {
    merged.set(name, serializeParam(param, "dag"));
  }
  for (const [name, param] of Object.entries(taskParams ?? {})) {
    merged.set(name, serializeParam(param, "task"));
  }
  return [...merged];
}

/**
 * The task's arguments as the binding spec the API server hands back at run
 * time, one entry per argument in the order the call named them.
 *
 * A reference becomes an `xcom` binding naming the upstream task, and anything
 * else a `literal` carrying the value, matching the `TaskArgBinding` union the
 * execution API declares. `value_schema` is left out: it constrains the decode
 * side, and nothing records a TypeScript argument's type at pack time, so
 * omitting it says "unconstrained" rather than asserting a wrong type.
 *
 * `undefined` for a task called with no arguments, which needs no spec.
 */
function serializeArgBindings(
  inputs: RecordedInputs | undefined,
  label: string,
): SerializedValue | undefined {
  if (inputs === undefined) return undefined;
  const entries = Object.entries(inputs);
  if (entries.length === 0) return undefined;
  return entries.map(([name, value]): SerializedValue => {
    // Core turns the xcom read of any other loop task into a sequence. A mapped task's instances
    // are one already, so it is written as one.
    if (isTaskRef(value)) {
      const kind = isMappedTaskRef(getAllIterationsRead(value)) ? "sequence" : "xcom";
      return { name, kind, task_id: value.taskId };
    }
    // A mapped task read whole is a reduce: every instance's result, as a lazy sequence.
    if (isMappedTaskRef(value)) return { name, kind: "sequence", task_id: value.taskId };
    return { name, kind: "literal", value: toPlainJson(value, `Input "${name}" of ${label}`) };
  });
}

/**
 * The bindings of a mapped task: one `param` per argument `partial` and `expand` name, in that
 * order, which the supervisor's sidecar resolves per map index. `expandKwargs` names no argument,
 * so it adds one `kwargs` entry for the rest, which the runtime spreads into the handler's
 * arguments.
 */
function serializeMappedBindings(mapping: MappingRecord): SerializedValue[] {
  const names = [...Object.keys(mapping.partial), ...Object.keys(mapping.expand ?? {})];
  const bindings: SerializedValue[] = names.map((name) => ({ name, kind: "param" }));
  if (mapping.expandKwargs !== undefined) bindings.push({ kind: "kwargs" });
  return bindings;
}

/**
 * The Dag's task-group tree, rooted at the group Python builds for every Dag.
 *
 * `children[label] = [kind, value]`, as `serialize_for_task_group()` writes it:
 * a task is `["operator", task_id]` and a nested group is `["taskgroup", ...]`
 * holding that group's own object, so the tree nests by embedding rather than
 * by reference. `_group_id` is the group's *local* segment, not its qualified
 * id, matching what Python records.
 */
function serializeTaskGroups(dag: Dag, graph: DagGraph): SerializedValue {
  const groups = getDagTaskGroups(dag);
  const grouped = new Set<string>();
  for (const group of groups.values()) {
    for (const taskId of group.taskIds) grouped.add(taskId);
  }
  const rootTaskIds = [...getDagTaskRecords(dag).keys()].filter((id) => !grouped.has(id));
  const rootGroupIds = [...groups.values()]
    .filter((group) => group.parentGroupId === undefined)
    .map((group) => group.groupId);

  return taskGroupObject(null, rootTaskIds, rootGroupIds, groups, graph, getDagLoops(dag));
}

/** One group object: the root when `groupId` is null, otherwise a nested one. */
function taskGroupObject(
  groupId: string | null,
  taskIds: readonly string[],
  childGroupIds: readonly string[],
  groups: ReadonlyMap<string, TaskGroupRecord>,
  graph: DagGraph,
  loops: ReadonlyMap<string, LoopRecord>,
): SerializedValue {
  const children: Record<string, SerializedValue> = {};
  for (const taskId of taskIds) {
    children[taskId] = ["operator", taskId];
  }
  for (const childId of childGroupIds) {
    const child = groups.get(childId)!;
    children[childId] = [
      "taskgroup",
      taskGroupObject(childId, child.taskIds, child.childGroupIds, groups, graph, loops),
    ];
  }
  const group = groupId === null ? undefined : groups.get(groupId)!;
  const own = groupId === null ? undefined : graph.groupEdges.get(groupId);
  const loop = groupId === null ? undefined : loops.get(groupId);
  return {
    // The local segment: Python's TaskGroup stores the id it was given, and
    // rebuilds the qualified one from where the group sits in the tree.
    _group_id: groupId === null ? null : localGroupId(groupId),
    group_display_name: group?.groupDisplayName ?? "",
    prefix_group_id: group?.prefixGroupId ?? true,
    tooltip: group?.tooltip ?? "",
    ui_color: group?.uiColor ?? "CornflowerBlue",
    ui_fgcolor: group?.uiFgColor ?? "#000",
    // Python writes doc_md only for a group that has one.
    ...(group?.docMd !== undefined && { doc_md: group.docMd }),
    children,
    upstream_group_ids: sorted(own?.upstreamGroups),
    downstream_group_ids: sorted(own?.downstreamGroups),
    upstream_task_ids: sorted(own?.upstreamTasks),
    downstream_task_ids: sorted(own?.downstreamTasks),
    ...(loop && { loop: serializeLoop(loop, graph) }),
  };
}

/**
 * Port of Python's `DAG.validate_setup_teardown`: a task that follows a setup has to keep the
 * `all_success` trigger rule, unless it is a teardown. The edges are read off the resolved graph, so
 * a group at either end of an edge counts as the tasks it stands for.
 *
 * The Dag processor does not make the checks ADR-0023 section 7 gives it, so this is the only check.
 * `finalizeDag` rejects a setup or teardown in a loop body.
 */
function validateSetupTeardown(dag: Dag, graph: DagGraph): void {
  const records = getDagTaskRecords(dag);
  for (const [taskId, record] of records) {
    if (!record.isSetup) continue;
    for (const downstreamId of graph.downstreamTaskIds.get(taskId) ?? []) {
      const downstream = records.get(downstreamId);
      if (downstream === undefined || downstream.isTeardown) continue;
      const rule = downstream.spec.triggerRule ?? "all_success";
      if (rule !== "all_success") {
        throw new Error(
          `Setup task "${taskId}" of Dag "${dag.dagId}" is followed by task "${downstreamId}" with ` +
            `trigger rule ${rule}. Setup tasks must be followed with trigger rule "all_success".`,
        );
      }
    }
  }
}

/**
 * The four fields that make a group a loop, as Python's `serialize_task_group` writes them.
 */
function serializeLoop(loop: LoopRecord, graph: DagGraph): SerializedValue {
  const terminals = graph.loopTerminals.get(loop.groupId) ?? [];
  if (terminals.length !== 1) {
    throw new Error(`The body of loop "${loop.groupId}" has to end in exactly one task`);
  }
  return {
    max_iterations: loop.maxIterations,
    has_until: loop.hasUntil,
    terminal_task_id: terminals[0]!,
    gate_task_id: loop.gateTaskId,
  };
}

function localGroupId(groupId: string): string {
  const cut = groupId.lastIndexOf(GROUP_SEPARATOR);
  return cut === -1 ? groupId : groupId.slice(cut + 1);
}

function sorted(values: ReadonlySet<string> | undefined): string[] {
  return [...(values ?? [])].sort();
}

const GROUP_SEPARATOR = ".";

/**
 * Lower a `schedule` onto the timetable the scheduler reconstructs.
 *
 * Only the four schedules that map to a stock timetable are accepted. Anything
 * else — an asset expression, a custom timetable — is a Python object the
 * scheduler has to import, which a TypeScript bundle cannot name, so it is
 * rejected here rather than serialized into a Dag that fails to deserialize.
 */
function serializeTimetable(schedule: unknown, dagId: string): SerializedValue {
  if (schedule === undefined || schedule === null) {
    return simpleTimetable(NULL_TIMETABLE);
  }
  if (typeof schedule !== "string") {
    throw new Error(
      `schedule for Dag "${dagId}" must be "@once", "@continuous", or a cron expression; ` +
        `${describeType(schedule)} schedule names a Python object this SDK cannot serialize`,
    );
  }
  if (schedule.trim() === "") {
    throw new Error(
      `schedule for Dag "${dagId}" is empty; leave it unset for a Dag with no schedule`,
    );
  }
  if (schedule === "@once") return simpleTimetable(ONCE_TIMETABLE);
  if (schedule === "@continuous") return simpleTimetable(CONTINUOUS_TIMETABLE);
  const expression = CRON_PRESETS[schedule] ?? schedule;
  if (!isCronExpression(expression)) {
    throw new Error(
      `schedule ${JSON.stringify(schedule)} for Dag "${dagId}" is not a cron expression or a ` +
        `preset (${[...new Set([...Object.keys(CRON_PRESETS), ...CRON_ALIASES])].join(", ")}, @once, ` +
        "@continuous); a schedule the scheduler cannot parse would leave the Dag unschedulable",
    );
  }
  // TODO: honour [scheduler] create_cron_data_intervals, which switches Python
  // to CronDataIntervalTimetable. A bundle cannot read airflow.cfg, so the
  // supervisor has to send the flag first; tracked at
  // https://github.com/apache/airflow/issues/67938
  return {
    __type: CRON_TIMETABLE,
    // UTC for the reason given where the Dag's own `timezone` is written.
    __var: { expression, timezone: "UTC", interval: 0, run_immediately: false },
  };
}

/**
 * Presets expanded the way `CronMixin.__init__` expands them, so the serialized
 * expression is the one Python records — which the Dag's summary and its hash
 * are both taken from. Mirrors `airflow.utils.dates.cron_presets`.
 */
const CRON_PRESETS: Readonly<Record<string, string>> = {
  "@hourly": "0 * * * *",
  "@daily": "0 0 * * *",
  "@weekly": "0 0 * * 0",
  "@monthly": "0 0 1 * *",
  "@quarterly": "0 0 1 */3 *",
  "@yearly": "0 0 1 1 *",
};

/**
 * Aliases croniter accepts in any case, such as `@Daily`. Python passes a
 * schedule `cron_presets` does not expand to croniter unchanged, so it stores
 * them unexpanded and so does this.
 */
const CRON_ALIASES: ReadonlySet<string> = new Set([
  "@midnight",
  "@hourly",
  "@daily",
  "@weekly",
  "@monthly",
  "@yearly",
  "@annually",
]);

/**
 * One value in a cron field: a number, `*`, `?`, croniter's `L` and `W`
 * qualifiers, its random `R` with or without a range such as `R(0-29)`, or a
 * three-letter month or weekday name.
 */
const CRON_VALUE = String.raw`(?:\d+[LW]?|[LW]\d+|[*?LWR]|R\(\d+-\d+\)|[A-Z]{3})`;

/** One comma-separated item of a cron field: values joined by `-`, `/` or `#`. */
const CRON_ITEM = new RegExp(`^${CRON_VALUE}(?:[-/#]${CRON_VALUE})*$`, "i");

/**
 * Whether `expression` has the shape croniter accepts: five or six
 * space-separated fields of cron characters, or an `@` alias.
 *
 * A shape check, not a parse: croniter validates the ranges, and repeating that
 * here would be a second implementation to keep in step. What it does catch is
 * prose — `"every tuesday"` — which would otherwise be written into a Dag that
 * the scheduler then fails to build a timetable for.
 */
function isCronExpression(expression: string): boolean {
  if (CRON_ALIASES.has(expression.toLowerCase())) return true;
  const fields = expression.trim().split(/\s+/);
  if (fields.length !== 5 && fields.length !== 6) return false;
  return fields.every((field) => field.split(",").every((item) => CRON_ITEM.test(item)));
}

function simpleTimetable(type: string): SerializedValue {
  return { __type: type, __var: {} };
}

/**
 * The fields a mapped task keeps on the task itself, as Python's mapped operator does. Every other
 * setting of a mapped task belongs to its `partial_kwargs`, under the name of the operator argument.
 */
const MAPPED_TASK_OWN_FIELDS: ReadonlySet<string> = new Set([
  "start_date",
  "end_date",
  "returns_dag_result",
]);
const PARTIAL_KWARG_NAMES: Readonly<Record<string, string>> = {
  _task_display_name: "task_display_name",
};

/**
 * Write every field a spec set onto `data`. A field left unset stays out so
 * Airflow can fill the config-backed ones from its own config; a value the
 * author set is written even when it equals the schema default.
 *
 * Given a mapped task's `partialKwargs`, the settings go there, encoded as Python encodes them.
 */
function applySchemaFields(
  data: Record<string, SerializedValue>,
  spec: object,
  rules: FieldRules,
  label: string,
  partialKwargs?: Record<string, SerializedValue>,
): void {
  const values = spec as Record<string, unknown>;
  for (const [name, field] of Object.entries(rules.fields)) {
    // A virtual field names a key the serializer derives rather than writes;
    // `schedule` becomes `timetable`.
    if (field.virtual || rules.omitted.has(field.key)) continue;
    const value = values[name];
    if (value === undefined) continue;
    const encoded = encodeField(field, value, `${name} for ${label}`);
    if (partialKwargs !== undefined && !MAPPED_TASK_OWN_FIELDS.has(field.key)) {
      partialKwargs[PARTIAL_KWARG_NAMES[field.key] ?? field.key] = encoded;
      continue;
    }
    data[field.key] = rules.decorated.has(field.key) ? encoded : unwrapTypeEncoding(encoded);
  }
}

/** Encode one authoring value as the schema's type for that field. Rejects a
 *  value of the wrong type: this is the last point before the scheduler, and a
 *  mistyped field would otherwise surface as an unreadable Dag. */
function encodeField(field: SchemaField, value: unknown, label: string): SerializedValue {
  switch (field.type) {
    case "string":
      if (typeof value !== "string") throw typeError(label, "a string", value);
      return value;
    case "boolean":
      if (typeof value !== "boolean") throw typeError(label, "a boolean", value);
      return value;
    case "number":
      if (typeof value !== "number" || !Number.isFinite(value)) {
        throw typeError(label, "a finite number", value);
      }
      return value;
    case "timedelta":
      if (typeof value !== "number" || !Number.isFinite(value)) {
        throw typeError(label, "a duration in seconds", value);
      }
      return { __type: "timedelta", __var: value };
    case "datetime":
      if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
        throw typeError(label, "a valid Date", value);
      }
      return serializeValue(value);
    case "string[]": {
      if (!Array.isArray(value) || value.some((item) => typeof item !== "string")) {
        throw typeError(label, "an array of strings", value);
      }
      // Python holds these in a set, so duplicates collapse and the order is
      // the sorted one that keeps a Dag's hash stable across runs.
      return serializeValue(new Set(value as string[]));
    }
  }
}

function typeError(label: string, expected: string, value: unknown): Error {
  return new Error(`${label} must be ${expected}, not ${describeType(value)}`);
}

/**
 * Encode a value the way `BaseSerialization.serialize()` does.
 *
 * A duration has no distinct runtime type in TypeScript — it is a number of
 * seconds — so `timedelta` is applied by {@link encodeField} from the schema
 * rather than inferred here.
 */
export function serializeValue(value: unknown): SerializedValue {
  if (value === null || value === undefined) return null;
  if (typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new Error(`Cannot serialize the non-finite number ${String(value)}`);
    }
    return value;
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) throw new Error("Cannot serialize an invalid Date");
    return { __type: "datetime", __var: value.getTime() / 1000 };
  }
  if (value instanceof Set) {
    return {
      __type: "set",
      __var: [...value].map(serializeValue).sort(compareSerialized),
    };
  }
  if (Array.isArray(value)) return value.map(serializeValue);
  if (value instanceof Map) {
    return { __type: "dict", __var: serializeEntries(value.entries()) };
  }
  if (typeof value === "object") {
    return { __type: "dict", __var: serializeEntries(Object.entries(value)) };
  }
  throw new Error(`Cannot serialize a ${typeof value}`);
}

function serializeEntries(entries: Iterable<[unknown, unknown]>): Record<string, SerializedValue> {
  const encoded: Record<string, SerializedValue> = {};
  for (const [key, item] of entries) {
    // defineProperty, not assignment: `encoded["__proto__"] = x` sets the prototype and drops the key.
    Object.defineProperty(encoded, String(key), {
      value: serializeValue(item),
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return encoded;
}

// Python sorts a set's members before writing them; JSON's default sort is
// lexicographic on the string form, which matches for the string sets this
// SDK produces and stays total for anything else.
function compareSerialized(left: SerializedValue, right: SerializedValue): number {
  const a = typeof left === "string" ? left : JSON.stringify(left);
  const b = typeof right === "string" ? right : JSON.stringify(right);
  return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * Strip the type encoding from a non-decorated field, as Python's
 * `serialize_to_json` does: it serializes every field, then keeps only the
 * `__var` of the ones outside its decorated set.
 */
export function unwrapTypeEncoding(value: SerializedValue): SerializedValue {
  if (!isTypeEncoded(value)) return value;
  return value.__var;
}

function isTypeEncoded(value: SerializedValue): value is TypeEncoded & SerializedValue {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    "__type" in value &&
    "__var" in value
  );
}

/** Where the Dag file sits inside its bundle, as Airflow records it. */
export function computeRelativeFileloc(fileloc: string, bundlePath: string): string {
  if (!fileloc) return "";
  if (!bundlePath) return ".";
  const result = relativePath(bundlePath, fileloc);
  return result === "" ? "." : result;
}
