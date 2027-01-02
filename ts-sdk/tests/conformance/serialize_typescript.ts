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

// Serializes the Dags of scripts/ci/lang_sdk_serialization/test_dags.yaml with this SDK, as
// serialize_python.py there does with Airflow's serializer, and writes them keyed by Dag id. The
// check_ts_sdk.py in that directory has compare.py run it as:
//
//   pnpm --dir ts-sdk exec tsx tests/conformance/serialize_typescript.ts <test_dags.yaml> <output.json>

import { readFileSync, writeFileSync } from "node:fs";
import { argv } from "node:process";

import { parse, type ScalarTag } from "yaml";

import { serializeDag } from "../../src/coordinator/serde.js";
import { finalizeDag } from "../../src/sdk/dag.js";
import {
  DAG_SCHEMA_FIELDS,
  SERIALIZATION_VERSION,
  TASK_SCHEMA_FIELDS,
  type SchemaField,
} from "../../src/generated/dag-schema-fields.js";
import {
  Dag,
  Label,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  type DagSpec,
  type LoopRef,
  type Param,
  type TaskGroupOptions,
  type TaskGroupRef,
  type TaskRef,
  type TaskSpec,
  type TeardownOptions,
} from "../../src/index.js";

interface TaskCase {
  readonly task_id: string;
  readonly group?: string;
  readonly upstream?: readonly string[];
  /** Set for a task that `setup` declares, as Python serializes it. */
  readonly is_setup?: boolean;
  /** Set for a task that `teardown` declares, as Python serializes it. */
  readonly is_teardown?: boolean;
  /** Not built by this serializer, which does not support them; named to reject them. */
  readonly branch?: unknown;
  readonly trigger_dag_run?: unknown;
  /** `true` for a task that has a retry policy, and `null` for one that opts out of its Dag's. */
  readonly retry_policy?: true | null;
  readonly spec?: Readonly<Record<string, unknown>>;
}

// A group is its qualified id, or that id with the options of the group by their serialized names.
interface GroupCase {
  readonly id: string;
  readonly spec?: Readonly<Record<string, unknown>>;
}

interface DagCase {
  readonly dag_id: string;
  /** `true` for a Dag-level retry policy, which every task that sets none of its own has. */
  readonly retry_policy?: true;
  readonly spec?: Readonly<Record<string, unknown>>;
  readonly groups?: readonly (string | GroupCase)[];
  readonly tasks: readonly TaskCase[];
  readonly order_edges?: readonly (readonly [string, string, string?])[];
  readonly loops?: readonly LoopCase[];
}

interface LoopCase {
  readonly group: string;
  readonly max_iterations: number;
  readonly until?: string;
}

// A duration is already a number of seconds in this SDK's authoring API.
const TAGS: ScalarTag[] = [
  { tag: "!datetime", resolve: (value) => new Date(value) },
  { tag: "!timedelta", resolve: (value) => Number(value) },
];

/**
 * Map each schema key of a generated table to the authoring name it is set by.
 *
 * A virtual field is keyed by its authoring name instead, since its schema key names what the
 * serializer derives: `schedule` is spelled that way in both Python's `DAG()` and this SDK, but
 * its schema key is `timetable`.
 */
function authoringNames(table: Readonly<Record<string, SchemaField>>): Map<string, string> {
  return new Map(
    Object.entries(table).map(([name, field]) => [field.virtual ? name : field.key, name]),
  );
}

const DAG_NAMES = authoringNames(DAG_SCHEMA_FIELDS);
const TASK_NAMES = authoringNames(TASK_SCHEMA_FIELDS);
// A group has no generated table: its options are the keys Python's TaskGroup takes.
const GROUP_NAMES = new Map([
  ["prefix_group_id", "prefixGroupId"],
  ["group_display_name", "groupDisplayName"],
  ["tooltip", "tooltip"],
  ["doc_md", "docMd"],
  ["ui_color", "uiColor"],
  ["ui_fgcolor", "uiFgColor"],
]);

/**
 * The `params` of a spec: a list of `{name, default, required, description, schema}` in the order
 * the trigger form shows them. `required: true` leaves out the default, and a param with neither a
 * default nor `required` has a null one, as serialize_python.py builds them.
 */
function toParams(entries: readonly Record<string, unknown>[]): Readonly<Record<string, Param>> {
  const params: Record<string, unknown> = {};
  for (const entry of entries) {
    params[entry["name"] as string] = {
      ...(entry["required"] ? { required: true } : { value: entry["default"] ?? null }),
      ...(entry["description"] !== undefined && { description: entry["description"] }),
      ...(entry["schema"] !== undefined && { schema: entry["schema"] }),
    };
  }
  return params as Readonly<Record<string, Param>>;
}

function toAuthoringSpec(
  spec: Readonly<Record<string, unknown>>,
  names: Map<string, string>,
  label: string,
): Record<string, unknown> {
  const authoring: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(spec)) {
    if (key === "params" && names !== GROUP_NAMES) {
      authoring[key] = toParams(value as Record<string, unknown>[]);
      continue;
    }
    const name = names.get(key);
    if (name === undefined) throw new Error(`${label}: "${key}" is not an authoring field`);
    authoring[name] = value;
  }
  return authoring;
}

function qualifiedTaskId(task: TaskCase): string {
  return task.group === undefined ? task.task_id : `${task.group}.${task.task_id}`;
}

/** The loop a task or group sits in, given its fully qualified id: the longest loop group id above it. */
function enclosingLoopOf(id: string, loopGroupIds: ReadonlySet<string>): string | undefined {
  let found: string | undefined;
  for (let cut = id.indexOf("."); cut !== -1; cut = id.indexOf(".", cut + 1)) {
    if (loopGroupIds.has(id.slice(0, cut))) found = id.slice(0, cut);
  }
  return found;
}

/** Whether `consumer` reads `producer` from outside the loop `producer` is in. */
function isOutsideRead(
  producer: string,
  consumer: string,
  loopGroupIds: ReadonlySet<string>,
): boolean {
  const loopId = enclosingLoopOf(producer, loopGroupIds);
  return loopId !== undefined && loopId !== enclosingLoopOf(consumer, loopGroupIds);
}

// compare.py compares only the has_retry_policy flag, so any policy will do.
const ANY_RETRY_POLICY = RetryPolicy.rules(RetryRule.otherwise(RetryDecision.default()));

function buildDag(dagCase: DagCase): Dag {
  const dag = new Dag(dagCase.dag_id, {
    ...(toAuthoringSpec(dagCase.spec ?? {}, DAG_NAMES, dagCase.dag_id) as DagSpec),
    ...(dagCase.retry_policy === true && { retryPolicy: ANY_RETRY_POLICY }),
  });
  const loopGroupIds = new Set((dagCase.loops ?? []).map((loop) => loop.group));
  // A group id is fully qualified, so its parent is whatever comes before the last dot.
  const groups = new Map<string, TaskGroupRef>();
  for (const entry of dagCase.groups ?? []) {
    const { id: groupId, spec } = typeof entry === "string" ? { id: entry } : entry;
    const cut = groupId.lastIndexOf(".");
    const scope = cut === -1 ? dag : groups.get(groupId.slice(0, cut))!;
    const options = toAuthoringSpec(spec ?? {}, GROUP_NAMES, `${dagCase.dag_id}.${groupId}`);
    groups.set(groupId, scope.taskGroup(groupId.slice(cut + 1), options as TaskGroupOptions));
  }

  const declare = (task: TaskCase, inputs: Record<string, TaskRef>): TaskRef => {
    const label = `${dagCase.dag_id}.${qualifiedTaskId(task)}`;
    if (task.is_setup === true && task.is_teardown === true)
      throw new Error(`${label}: is_setup and is_teardown cannot both be set`);
    if ((task.is_setup === true || task.is_teardown === true) && task.branch !== undefined)
      throw new Error(`${label}: a setup or a teardown cannot be combined with branch`);
    if (task.trigger_dag_run !== undefined)
      throw new Error(`${label}: this serializer does not build a trigger_dag_run task`);
    // on_failure_fail_dagrun is no task field of the schema table: a teardown takes it as its option.
    const { on_failure_fail_dagrun: failDagrun, ...taskSpec } = task.spec ?? {};
    if (failDagrun !== undefined && task.is_teardown !== true)
      throw new Error(`${label}: only a teardown sets on_failure_fail_dagrun`);
    const spec = {
      ...(toAuthoringSpec(taskSpec, TASK_NAMES, label) as TaskSpec),
      ...(task.retry_policy !== undefined && {
        retryPolicy: task.retry_policy === null ? RetryPolicy.none() : ANY_RETRY_POLICY,
      }),
    } as TaskSpec;
    const scope = task.group === undefined ? dag : groups.get(task.group)!;
    const handler = async (_inputs: Record<string, TaskRef>) => undefined;
    if (task.is_setup === true) return scope.setup(task.task_id, handler, inputs, spec);
    if (task.is_teardown === true) {
      const options: TeardownOptions = {
        ...(spec as Omit<TaskSpec, "triggerRule">),
        ...(failDagrun !== undefined && { onFailureFailDagrun: failDagrun as boolean }),
      };
      return scope.teardown(task.task_id, handler, inputs, options);
    }
    if (failDagrun !== undefined)
      throw new Error(`${label}: only a teardown sets on_failure_fail_dagrun`);
    return scope.task(task.task_id, handler, inputs, spec);
  };
  const refs = new Map<string, TaskRef>();
  const loopRefs = new Map<string, LoopRef>();
  // A task outside a loop reads a body task through the loop's all(), so it is wired once the loop
  // exists, as is every task after it.
  const deferred: TaskCase[] = [];
  const wire = (task: TaskCase) => {
    const inputs: Record<string, TaskRef> = {};
    for (const upstream of task.upstream ?? []) {
      const ref = refs.get(upstream);
      if (!ref)
        throw new Error(`${dagCase.dag_id}: "${upstream}" has to come before its downstream`);
      inputs[`from_${upstream}`] = isOutsideRead(upstream, qualifiedTaskId(task), loopGroupIds)
        ? loopRefs.get(enclosingLoopOf(upstream, loopGroupIds)!)!.all(ref)
        : ref;
    }
    refs.set(qualifiedTaskId(task), declare(task, inputs));
  };
  for (const task of dagCase.tasks) {
    const readsLoop = (task.upstream ?? []).some((upstream) =>
      isOutsideRead(upstream, qualifiedTaskId(task), loopGroupIds),
    );
    // A task is declared where it is placed, so every task after a deferred one waits too, which
    // keeps the tasks in the order Python declares them.
    if (readsLoop || deferred.length > 0) deferred.push(task);
    else wire(task);
  }
  // After the upstream edges and before the order-only ones, as test_dags.yaml says.
  for (const loop of dagCase.loops ?? []) {
    const group = groups.get(loop.group)!;
    if (loop.until === undefined) {
      loopRefs.set(loop.group, group.loop({ maxIterations: loop.max_iterations }));
    } else {
      // The gate is named after its handler.
      const until = Object.defineProperty(async () => true, "name", { value: loop.until });
      loopRefs.set(loop.group, group.loop(until, {}, { maxIterations: loop.max_iterations }));
    }
  }
  deferred.forEach(wire);
  for (const [upstream, downstream, text] of dagCase.order_edges ?? []) {
    const from = groups.get(upstream) ?? refs.get(upstream);
    const to = groups.get(downstream) ?? refs.get(downstream);
    if (!from || !to)
      throw new Error(`${dagCase.dag_id}: no node "${from ? downstream : upstream}"`);
    from.before(text === undefined ? to : Label.of(text).on(to));
  }
  return dag;
}

const [testDags, output] = argv.slice(2);
if (testDags === undefined || output === undefined) {
  throw new Error("Usage: serialize_typescript.ts <test_dags.yaml> <output.json>");
}
const { dags } = parse(readFileSync(testDags, "utf-8"), { customTags: TAGS }) as {
  dags: DagCase[];
};
/** Read the Dag, as the runtime does before serializing it, which adds each loop's gate. */
function readDag(dagCase: DagCase): Dag {
  const dag = buildDag(dagCase);
  finalizeDag(dag);
  return dag;
}

// compare.py leaves fileloc out, as it names the file a Dag was declared in, so any bundle path
// does. Airflow still needs one to load the Dag.
const serialized = Object.fromEntries(
  dags.map((dagCase) => [
    dagCase.dag_id,
    {
      __version: SERIALIZATION_VERSION,
      dag: serializeDag(readDag(dagCase), "/bundles/app/bundle.mjs", "bundle.mjs"),
    },
  ]),
);
writeFileSync(output, `${JSON.stringify(serialized, null, 2)}\n`);
