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

// The Dag authoring surface: `new Dag(dagId)` and `dag.task(taskId, handler, inputs)`,
// which declares a task, places it in the Dag and supplies its arguments in one
// call, the way calling a TaskFlow function does in Python.

import type { CoordinatorClient } from "../coordinator/client.js";
import {
  DAG_SCHEMA_FIELDS,
  TASK_SCHEMA_FIELDS,
  type GeneratedDagFields,
  type GeneratedTaskFields,
} from "../generated/dag-schema-fields.js";
import { brand, DUPLICATE_COPY_HINT, hasBrand } from "./brand.js";
import type { JsonCompatible, JsonValue } from "./client-types.js";
import { buildDagGraph } from "./dag-graph.js";
import { errorMessage } from "./error-message.js";
import type { UntilCallable } from "./loop.js";
import { createLoopGate } from "./loop-gate.js";
import {
  addSourceMethods,
  getSourceNode,
  getSourceRefs,
  isMappedTaskRef,
  isSource,
  makeMappedTaskRef,
  type ConcatSource,
  type ElementOf,
  type ElementsOf,
  type ElementsOrFill,
  type Expandable,
  type FillValue,
  type HasElements,
  type HasItems,
  type MapCallable,
  type MappableTask,
  type MappedTaskRef,
  type MapSource,
  type ZipOptions,
  type ZipSource,
} from "./mapping.js";
import type { XComSequence } from "./xcom-sequence.js";
import { getCurrentModuleSource } from "./module-source.js";
import { isOperator, isOwnOperator, type Operator } from "./operator.js";
import { checkParams, type Param, type Params } from "./param.js";
import { toPlainJson } from "./plain-json.js";
import { isPlainRecord } from "./plain-record.js";
import { getClient, type TaskFunction } from "./task.js";

export { isPlainRecord };

/**
 * A copy of `spec` that nothing can change afterwards.
 *
 * Nothing reads a spec until the Dag is packed, long after the author's module
 * has run, so an edit of the object they passed would silently change what
 * ships. A shallow freeze is not enough: `tags` is an array the author still
 * holds a reference to.
 */
function freezeSpec<TSpec extends object>(spec: TSpec, describe: () => string): TSpec {
  return deepFreeze(spec, describe, new WeakSet()) as TSpec;
}

function deepFreeze(value: unknown, describe: () => string, seen: WeakSet<object>): unknown {
  if (typeof value !== "object" || value === null) return value;
  // `startDate` and `endDate` are Dates, and a Date's setters change it in
  // place, so the recorded spec takes a copy. Freezing would not help:
  // Object.freeze does not stop setFullYear.
  if (value instanceof Date) return new Date(value.getTime());
  if (seen.has(value)) {
    throw new Error(`${describe()} refers back to itself, so it cannot be recorded`);
  }
  // `seen` holds the containers above this one, so a value shared in two places is copied at each.
  seen.add(value);
  try {
    return freezeContainer(value, describe, seen);
  } finally {
    seen.delete(value);
  }
}

function freezeContainer(value: object, describe: () => string, seen: WeakSet<object>): unknown {
  if (Array.isArray(value)) {
    return Object.freeze(value.map((element) => deepFreeze(element, describe, seen)));
  }
  if (!isPlainRecord(value)) {
    // Passed through, this would be neither copied nor frozen, so the author
    // could still change what ships.
    throw new Error(
      `${describe()} holds a ${kindOf(value)}, which cannot be recorded; a spec field takes a ` +
        "string, number, boolean, Date, or an array of them",
    );
  }
  const copy: Record<string, unknown> = {};
  for (const [key, nested] of Object.entries(value)) {
    // defineProperty, not assignment: `copy["__proto__"] = x` sets the prototype and drops the key.
    Object.defineProperty(copy, key, {
      value: deepFreeze(nested, describe, seen),
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return Object.freeze(copy);
}

function kindOf(value: object): string {
  const prototype = Object.getPrototypeOf(value) as { constructor?: { name?: string } } | null;
  return prototype?.constructor?.name ?? "value";
}

const DAG_SPEC_KEYS: ReadonlySet<string> = new Set([
  ...Object.keys(DAG_SCHEMA_FIELDS),
  "queue",
  "params",
]);
// `taskId` is hand-written rather than generated: the schema's task_id is
// serializer-owned, and this is the authoring surface's own way to set it.
const TASK_SPEC_KEYS: ReadonlySet<string> = new Set([
  ...Object.keys(TASK_SCHEMA_FIELDS),
  "taskId",
  "params",
]);

/**
 * Dag-level options: the schedule, the tags, how many runs may be active, and
 * the rest of what `DAG(...)` takes in Python.
 *
 * Every field is optional, so `{}` stays valid and a field added later cannot
 * break a call site. An unknown key is rejected, so a misspelled field is an
 * error rather than a Dag that quietly ignores it.
 *
 * `queue` is the one hand-written field: Airflow's schema has no Dag-level
 * queue, but every task of a native Dag runs on the same coordinator, so the
 * queue that routes them there belongs on the Dag rather than on each task.
 */
export interface DagSpec extends GeneratedDagFields {
  /**
   * Queue the Dag's tasks run on, unless a task names its own.
   *
   * A native Dag's tasks are executed by the Node coordinator, which the
   * deployment's `queue_to_coordinator` maps a queue to, so this is what
   * routes them there. `queue` on a {@link TaskSpec} wins for that task.
   * A `queue` that is set cannot be blank.
   */
  readonly queue?: string;
  /**
   * The Dag's params, by name. A run's `conf` is validated against them, and the trigger form is
   * built from them. Each task of the Dag carries them too, with the task's own `params` on top.
   *
   * A Dag with a `schedule`, `"@once"` and `"@continuous"` included, cannot have a param with no
   * default (`required: true`), as in Python: the `Dag` throws. Only a Dag with no schedule can. The
   * defaults are not checked against their schemas here, as Python does for a scheduled Dag, because
   * the SDK has no JSON Schema validator. Airflow validates the Dag's params when it creates a run,
   * so for a default that does not match its schema the scheduler logs "Failed creating DagRun" and
   * creates no run, and a manual trigger that does not give a valid value is refused with a 400.
   *
   * A param name cannot be empty, which Python allows. Do not name a param `__proto__`, or use that
   * key inside a value or a schema: the worker sends a task its params, and the TypeScript runtime
   * cannot decode a message that holds that key, so a task that gets the param cannot start. The
   * params keep the order of the object's keys, in which JavaScript puts the names that look like an
   * array index, such as `"10"`, first.
   */
  readonly params?: Readonly<Record<string, Param>>;
}

/**
 * Task-level options: the retries, the pool, the trigger rule, and the rest of
 * what an operator takes in Python.
 *
 * The task id is here too, for a handler whose id is not given positionally.
 * Optional and record-only on the same terms as {@link DagSpec}.
 */
export interface TaskSpec extends Omit<
  GeneratedTaskFields,
  "triggerRule" | "weightRule" | "returnsDagResult"
> {
  /** Maps to the schema key `trigger_rule` (schema default `"all_success"`). */
  readonly triggerRule?: TriggerRule;
  /** Maps to the schema key `weight_rule` (schema default `"downstream"`). */
  readonly weightRule?: WeightRule;
  /**
   * Make the task's return value part of the Dag run's result, as Python's `@result` does. Maps to
   * the schema key `returns_dag_result` (schema default `false`). A task, a setup or a teardown can
   * set it; a condition from `if`, a switch from `switch` and the gate of a `loop` cannot. A task
   * in a loop's body, or one that sets `doXcomPush` to `false`, cannot be a result either: the Dag
   * then fails to load.
   */
  readonly returnsDagResult?: boolean;
  /**
   * Airflow task ID, when it should not be the handler's function name.
   *
   * `dag.task(handler)` takes the id from the handler's name. Set this for an
   * id that has to outlive that name, or for an anonymous handler, which has
   * no name to take one from.
   */
  readonly taskId?: string;
  /**
   * The task's own params, by name, added on top of the Dag's. A task's param of the same name
   * replaces the Dag's for that task. Names follow the same rules as in `DagSpec.params`.
   */
  readonly params?: Readonly<Record<string, Param>>;
}

// Carries a reference's return type without carrying a value. It is only declared, so there is no
// symbol at run time to read or write the property with; it exists so `TaskRef<boolean>` and
// `TaskRef<number>` are different types to the compiler. Exported for the mapping types, which
// read the return type off it.
export declare const RETURN_TYPE: unique symbol;

/**
 * A reference to the result of one task, returned by `dag.task(...)`.
 *
 * `TReturn` is the handler's return type, so a construct that needs a
 * particular one can ask for it. A reference of a narrower type is usable
 * wherever a wider one is: a `TaskRef<number>` is a `TaskRef<unknown>`.
 *
 * A reference carries a hidden brand, so a hand-written `{dagId, taskId}`
 * object is not one: an input also takes a plain JSON value, and without the
 * brand such an object could not be told apart from an upstream reference.
 */
/**
 * What an order-only edge can connect: a task, or a whole task group.
 *
 * The TypeScript counterpart of Python's `DAGNode` and the Go SDK's
 * `airflow.Node`. A group carries edges as a task does, so `before` and
 * `after` take either.
 */
export interface Node {
  /** Identifier of the Dag this node belongs to. */
  readonly dagId: string;
  /**
   * Run this node before each of `downstream`, carrying no value — the
   * TypeScript spelling of Python's `>>`.
   */
  before(...downstream: readonly Node[]): Node;
  /** Run this node after each of `upstream`, carrying no value — Python's `<<`. */
  after(...upstream: readonly Node[]): Node;
}

export interface TaskRef<TReturn = unknown> extends Node {
  /** Identifier of the Dag this task belongs to. */
  readonly dagId: string;
  /** Airflow task ID, including any TaskGroup prefix. */
  readonly taskId: string;
  /** @internal Never set; see {@link RETURN_TYPE}. */
  readonly [RETURN_TYPE]?: TReturn;
  /**
   * Run this task before each of `downstream`, carrying no value — the
   * TypeScript spelling of Python's `>>`.
   *
   * ```ts
   * loaded.before(cleaned, notified); // loaded >> [cleanup, notify]
   * ```
   *
   * Variadic, so one call fans out, and it returns its own receiver rather
   * than its arguments: a fan-out has no single "next" reference to hand back.
   * Declaring an edge that already exists changes nothing.
   */
  before(...downstream: readonly Node[]): TaskRef<TReturn>;
  /**
   * Run this task after each of `upstream`, carrying no value — Python's `<<`.
   *
   * ```ts
   * cleaned.after(loaded, transformed); // [load, transform] >> cleanup
   * ```
   *
   * Fan-*in* that carries data is the wiring object instead
   * (`dag.task("summarize", summarize, { north, south })`), so each
   * direction has an answer: named keys when values flow, `after` when only
   * order does.
   */
  after(...upstream: readonly Node[]): TaskRef<TReturn>;
  /**
   * Apply `fn` to each element of this task's list or record, as a source for `expand`.
   *
   * ```ts
   * dag.task("measure", measure).expand({ path: files.map((path) => path.trim()) });
   * ```
   */
  map<U>(this: TaskRef<HasElements>, fn: MapCallable<ElementOf<TReturn>, U>): MapSource<U>;
  /**
   * Pair this task's items with the others', by position, as a source for `expand`. It takes a task
   * that returns an array: Python's zip has no position to read a record's entries by, so map a
   * record first.
   */
  zip<const S extends readonly Expandable[]>(
    this: TaskRef<HasItems>,
    ...others: S
  ): ZipSource<[ElementOf<TReturn>, ...ElementsOf<S>]>;
  zip<const S extends readonly Expandable[], F extends FillValue>(
    this: TaskRef<HasItems>,
    ...others: [...S, ZipOptions<F>]
  ): ZipSource<[ElementOf<TReturn> | F, ...ElementsOrFill<S, F>]>;
  /**
   * Append the others' items to this task's, as a source for `expand`. It takes a task that returns
   * an array: Python's concat yields a record's keys rather than its entries, so map a record first.
   */
  concat(
    this: TaskRef<HasItems>,
    ...others: readonly Expandable<ElementOf<TReturn>>[]
  ): ConcatSource<ElementOf<TReturn>>;
}

/**
 * A scope that declares tasks under a shared id prefix, and carries edges as a
 * whole — Python's `TaskGroup`, spelled to TypeScript convention.
 *
 * Offers the same `task`, `taskGroup`, `if` and `switch` methods as the Dag,
 * so nesting is the same call at every depth. Each id it declares is prefixed
 * with the group id unless {@link TaskGroupOptions.prefixGroupId} turns that
 * off, and the group itself stands at either end of an edge, so a whole group
 * can be ordered against a task or against another group.
 */
export interface TaskGroupRef extends Node {
  /** Identifier of the Dag this group belongs to. */
  readonly dagId: string;
  /** Group ID, including any enclosing group's prefix. */
  readonly groupId: string;
  /** Declare a task an operator runs, such as `triggerDagRun(...)`, prefixed the same way. */
  task<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TResult>;
  task<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    inputs: TaskArgs<NoInfer<TArgs>>[0],
    options: TaskOptions,
  ): TaskRef<TResult>;
  /**
   * Declare a task in this group without its inputs, to map it: see {@link Dag.task}. Its id is
   * prefixed the same way.
   */
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    inputs?: undefined,
    options?: TaskOptions,
  ): UnwiredTask<TArgs, TReturn>;
  task<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    inputs?: undefined,
    options?: TaskOptions,
  ): UnwiredTask<TArgs, TReturn>;
  /** Declare and place a task in this group; its id carries the group prefix unless it is turned off. */
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Declare a task whose id is the handler's function name, prefixed the same way. */
  task<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Declare a setup task an operator runs, such as `triggerDagRun(...)`, prefixed the same way. */
  setup<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TResult>;
  setup<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    inputs: TaskArgs<NoInfer<TArgs>>[0],
    options: TaskOptions,
  ): TaskRef<TResult>;
  /** Declare a setup task in this group, with the arguments of `task`; its id is prefixed the same way. */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Declare a setup task whose id is the handler's function name, prefixed the same way. */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Declare a teardown task an operator runs, such as `triggerDagRun(...)`, prefixed the same way. */
  teardown<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    ...args: TeardownArgs<NoInfer<TArgs>>
  ): TaskRef<TResult>;
  teardown<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    inputs: TeardownArgs<NoInfer<TArgs>>[0],
    options: TeardownOptions,
  ): TaskRef<TResult>;
  /**
   * Declare a teardown task in this group, with the arguments of `task` and its {@link TeardownOptions};
   * its id is prefixed the same way. A group's last tasks that are not teardowns are what an edge out
   * of the group leaves from, so the teardown runs beside what follows the group.
   */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TeardownArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Declare a teardown task whose id is the handler's function name, prefixed the same way. */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TeardownArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Nest a group inside this one. */
  taskGroup(groupId: string, options?: TaskGroupOptions): TaskGroupRef;
  /** Declare a condition in this group; its id is prefixed as a task's is. */
  if<TArgs extends object | void = void>(
    taskId: string,
    handler: (args: TArgs) => boolean | Promise<boolean>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Condition;
  /** Declare a condition whose id is the handler's function name, prefixed the same way. */
  if<TArgs extends object | void = void>(
    handler: (args: TArgs) => boolean | Promise<boolean>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Condition;
  /** Declare a switch in this group; its id is prefixed as a task's is. */
  switch<TArgs extends object | void = void>(
    taskId: string,
    handler: (args: TArgs) => BranchTarget | Promise<BranchTarget>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Branch;
  /** Declare a switch whose id is the handler's function name, prefixed the same way. */
  switch<TArgs extends object | void = void>(
    handler: (args: TArgs) => BranchTarget | Promise<BranchTarget>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Branch;
  /**
   * Run this group again and again, `maxIterations` times at most, as a task loop.
   *
   * With no handler the loop runs exactly `maxIterations` times. With one, `until` runs after
   * every iteration as the loop's gate task and decides whether another follows; it reads what
   * the body produced through `inputs`, wired as a task's own inputs are.
   *
   * ```ts
   * const refine = dag.taskGroup("refine");
   * const improved = refine.task("improve", improve);
   * const evaluated = refine.task("evaluate", evaluate, { estimate: improved });
   * refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });
   *
   * poll.loop({ maxIterations: 3 }); // a fixed count, with no handler
   * ```
   *
   * The gate is an ordinary task of the group, named after `until`, or `__loop_gate` when there is
   * no handler. If a task already has that name, the gate gets a `__1` style suffix, as in Python.
   * A body task declared after `loop()` that takes the gate's name moves the gate on, as if the body
   * had come first. `options` also takes the gate's {@link TaskSpec}, such as `taskId` and
   * `retries`, but not `triggerRule`, `dependsOnPast`, `waitForDownstream`, `startDate` or `endDate`,
   * which would change when the gate runs. A handler that still says to continue at `maxIterations` fails the gate,
   * without a retry.
   *
   * The body has to end in one task, the terminal task, whose result is the iteration's answer and
   * what {@link LoopContext.getPrevious} reads. Inside the loop a body task's reference reads that
   * iteration's value. A task outside the loop reads every iteration's value through
   * {@link LoopRef.all}, and runs after the last iteration; the bare reference is rejected there
   * when the Dag is read. Order the whole loop against other tasks through the {@link LoopRef} this
   * returns: an order-only edge from a body task to a task outside the loop is rejected too, since it
   * would follow one iteration. A loop cannot be nested in another. Call it once per group, after or
   * before filling the group.
   *
   * A body task can be mapped and expands again in every iteration. Only a task of the same loop can
   * expand over a body task's output, and the Dag is rejected when it is read otherwise. The terminal
   * task can be mapped too: `getPrevious` and the gate then read its instances as an `XComSequence`.
   */
  loop(options: LoopOptions): LoopRef;
  /**
   * Run this group as a task loop whose gate is the handler `until`. It runs after every iteration
   * and returns a boolean or a {@link LoopDecision}; `inputs` wires its own data as a task's inputs
   * are wired, and `options` takes `maxIterations` and the gate's {@link TaskSpec}.
   *
   * ```ts
   * refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });
   * ```
   *
   * The gate's name, the body's terminal task, how a task outside the loop reads the body and how
   * to order the loop are the rules of `loop(options)`.
   */
  loop<TArgs extends object>(
    until: UntilCallable<TArgs>,
    // NoInfer keeps TArgs coming from the handler alone, so inputs is checked key by key against
    // it rather than widening it, as dag.if takes its inputs.
    inputs: TaskInputs<NoInfer<TArgs>>,
    options: LoopOptions,
  ): LoopRef;
  before(...downstream: readonly Node[]): TaskGroupRef;
  after(...upstream: readonly Node[]): TaskGroupRef;
}

/** Options of a loop, the trailing argument of `loop()`: the bound, and the gate task's own spec. */
export interface LoopOptions extends Omit<
  TaskSpec,
  | "triggerRule"
  | "dependsOnPast"
  | "waitForDownstream"
  | "startDate"
  | "endDate"
  | "returnsDagResult"
> {
  /**
   * The most iterations the loop runs, a positive integer. A loop with an `until` handler fails,
   * without a retry, when the handler still says to continue at this iteration.
   */
  readonly maxIterations: number;
}

/**
 * The {@link TaskSpec} fields a loop's gate rejects: each would change when the gate runs.
 * `waitForDownstream` sets `dependsOnPast`, as in Python.
 */
const LOOP_GATE_REJECTED_OPTIONS = [
  "triggerRule",
  "dependsOnPast",
  "waitForDownstream",
  "startDate",
  "endDate",
] as const satisfies readonly Exclude<keyof TaskSpec, keyof LoopOptions>[];

/**
 * A task group that runs as a loop, returned by {@link TaskGroupRef.loop}.
 *
 * Its edges order the whole loop: a task after it waits for the last iteration, and one before it
 * runs once before the first.
 */
export interface LoopRef extends Node {
  /** Group ID of the loop, including any enclosing group's prefix. */
  readonly groupId: string;
  /**
   * Every iteration's value of `task`, in iteration order: what a task outside the loop reads.
   *
   * ```ts
   * const loop = refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 10 });
   * dag.task("report", report, { history: loop.all(evaluated) }); // XComSequence<Metrics>
   * ```
   *
   * A mapped task of the loop gives every instance of every iteration, ordered by iteration and
   * then by map index:
   *
   * ```ts
   * const doubled = body.task(double).expand({ n: produce });
   * report({ values: loop.all(doubled) }); // XComSequence<number>
   * ```
   *
   * The reading task runs after the last iteration. The reference it returns cannot be ordered:
   * order the whole loop through the {@link LoopRef} instead.
   *
   * @throws when `task` is not a task of this loop, or when the returned reference is used with
   * `before()`, `after()`, `Label.of(...).on()`, `whenTrue()`, `whenFalse()` or `case()`.
   */
  all<TElement>(task: MappedTaskRef<TElement>): TaskRef<XComSequence<TElement>>;
  all<TReturn>(task: TaskRef<TReturn>): TaskRef<XComSequence<TReturn>>;
  before(...downstream: readonly Node[]): LoopRef;
  after(...upstream: readonly Node[]): LoopRef;
}

/** Options of a task group, the trailing argument of `taskGroup()`. */
export interface TaskGroupOptions {
  /**
   * Whether the ids declared in the group are prefixed with the group's, as
   * in `staging.load`. On by default, as in Python; turning it off keeps them
   * as written, as `prefix_group_id=False` does, so they have to be unique
   * across the Dag.
   */
  readonly prefixGroupId?: boolean;
  /** Name the UI shows for the group instead of its id, as `group_display_name`. */
  readonly groupDisplayName?: string;
  /** Tooltip of the group's node in the UI. */
  readonly tooltip?: string;
  /** Markdown documentation of the group, shown in the UI. */
  readonly docMd?: string;
  /**
   * Fill color of the group's node in the graph view: a raw color (a hex code
   * or a CSS name) or a Chakra token such as `blue.500`, as `ui_color`.
   */
  readonly uiColor?: string;
  /** Label color of the group's node in the graph view, in the same forms as `uiColor`. */
  readonly uiFgColor?: string;
}

/**
 * An order-only edge of a Dag, between two node IDs.
 *
 * An endpoint is a task ID or a group ID; the two share one namespace, so a
 * bare ID names exactly one node. {@link TaskGroupRecord} is what tells a
 * consumer which kind an endpoint is, and which tasks a group endpoint stands
 * for.
 *
 * Kept apart from the wiring `dag.task(...)` records, because an edge that
 * carries no value has no argument name to be recorded under.
 */
export interface OrderEdge {
  readonly upstream: string;
  readonly downstream: string;
  readonly label?: string;
}

/**
 * Internal: one label that a call of `before` or `after` set on an order-only edge. `receiver` is
 * the end of the edge whose method was called.
 */
export interface EdgeLabelling {
  readonly upstream: string;
  readonly downstream: string;
  readonly label: string;
  readonly receiver: "upstream" | "downstream";
}

// A task id cannot hold a NUL, so a joined pair cannot collide with one.
const EDGE_KEY_SEPARATOR = "\u0000";

/**
 * Internal: one group of a Dag, and the tree beneath it. The options the
 * group was declared with, other than `prefixGroupId`, are carried as given.
 */
export interface TaskGroupRecord extends Omit<TaskGroupOptions, "prefixGroupId"> {
  /** Group ID, including any enclosing group's prefix. */
  readonly groupId: string;
  /** Enclosing group's ID, absent for a group declared on the Dag itself. */
  readonly parentGroupId?: string;
  /** Whether the IDs declared in this group carry its ID as a prefix. */
  readonly prefixGroupId: boolean;
  /** Task IDs declared directly in this group, in declaration order. */
  readonly taskIds: readonly string[];
  /** Group IDs nested directly in this group, in declaration order. */
  readonly childGroupIds: readonly string[];
}

/** Separates a group ID from what it contains, as Python's `prefix_group_id` does. */
const GROUP_SEPARATOR = ".";

/**
 * Internal: suffixes of the join nodes the Airflow UI draws at each end of a
 * task group, as Python's `TaskGroup.upstream_join_id` and
 * `downstream_join_id` name them.
 */
export const UPSTREAM_JOIN_SUFFIX = ".upstream_join_id";
export const DOWNSTREAM_JOIN_SUFFIX = ".downstream_join_id";
const JOIN_SUFFIXES = [UPSTREAM_JOIN_SUFFIX, DOWNSTREAM_JOIN_SUFFIX];

/** The Dag's own view of a group, which it appends to as an author declares. */
interface MutableTaskGroupRecord extends TaskGroupRecord {
  readonly taskIds: string[];
  readonly childGroupIds: string[];
}

/** Whether `value` is a task group returned by any copy of this package. */
function isTaskGroupRef(value: unknown): value is TaskGroupRef {
  return hasBrand(value, "TaskGroupRef");
}

/** The ID an edge endpoint is recorded under: a task ID or a group ID. */
function nodeId(node: Node): string | undefined {
  if (isTaskRef(node) || isMappedTaskRef(node)) return node.taskId;
  if (isTaskGroupRef(node)) return node.groupId;
  return undefined;
}

/** Internal: whether `value` is a TaskRef returned by any copy of this package. */
export function isTaskRef(value: unknown): value is TaskRef {
  return hasBrand(value, "TaskRef");
}

function isBranchTarget(value: unknown): value is BranchTarget {
  return isTaskRef(value) || isMappedTaskRef(value);
}

/** A reference or a map(), zip() or concat() result: an object that is not a record of inputs. */
function isReferenceLike(value: unknown): boolean {
  return isBranchTarget(value) || isSource(value);
}

// What a placed construct stands for at either end of an edge: a condition or branch its deciding
// task, a loop its group.
const placedNodes = new WeakMap<object, Node>();

// Each reference a loop's `all()` returned, to the body task whose every iteration it reads.
const allIterationReads = new WeakMap<object, TaskRef | MappedTaskRef>();

const labelledNodes = new WeakMap<
  object,
  { readonly nodes: readonly Node[]; readonly text: string }
>();

function resolveNode(node: Node): Node {
  if (typeof node !== "object" || node === null) return node;
  return placedNodes.get(node) ?? node;
}

/** `use` is the call that was given `node`, such as `before() or after()`. */
function rejectAllIterations(node: unknown, use: string): void {
  if (typeof node !== "object" || node === null || !allIterationReads.has(node)) return;
  const { dagId, taskId } = node as TaskRef;
  throw new Error(
    `The all() of "${taskId}" of Dag "${dagId}" cannot be used with ${use}. Order the whole ` +
      "loop through the reference loop() returned",
  );
}

/**
 * A text label for an edge. The Airflow UI shows the label on the edge in the graph, as it does
 * for Python's `Label`. The text comes before the task that the label is put on. That way the
 * text sits between the two tasks of the edge in the code, just as the label sits between them in
 * the graph:
 *
 * ```ts
 * // load >> Label("when empty") >> report_empty
 * loaded.before(Label.of("when empty").on(reportedEmpty));
 * // load >> Label("always") >> cleanup
 * cleaned.after(Label.of("always").on(loaded));
 * ```
 */
export class Label {
  readonly #text: string;

  // The constructor is private only in TypeScript. Plain JavaScript can still call
  // `new Label("")`, so the text check lives here and not in `of`. A check in `of` would not run
  // for that call.
  private constructor(text: string) {
    if (typeof text !== "string") {
      throw new Error(
        `Label.of() takes a string to name the edge with, not ${describeValue(text)}`,
      );
    }
    if (text.trim() === "") {
      throw new Error(
        "Label.of() takes the text to put on the edge, not " +
          (text === "" ? "an empty string" : "a blank string"),
      );
    }
    this.#text = text;
  }

  /**
   * Make a label with the given `text`. Use `on` to put the label on edges. `text` must not be
   * empty or only whitespace.
   */
  static of(text: string): Label {
    return new Label(text);
  }

  /**
   * Put the label on each edge that a `before` or `after` call draws between its receiver and
   * `node` or a node in `more`.
   *
   * So each edge of a fan-out can have its own label, and one label can go on several edges:
   *
   * ```ts
   * checked.before(Label.of("rows found").on(processed), Label.of("no rows").on(reportedEmpty));
   * // load >> Label("forks") >> [report_empty, notify]
   * loaded.before(Label.of("forks").on(reportedEmpty, notified));
   * ```
   *
   * Pass the value that `on` returns to `before` or `after`. Calling `before` or `after` on that
   * value throws an error.
   */
  on(node: Node, ...more: readonly Node[]): Node {
    const text = this.#text;
    const nodes = [node, ...more].flatMap((each) => {
      rejectAllIterations(each, "Label.of(...).on()");
      // Labelling a labelled node again replaces its label.
      const labelled = labelledNodes.get(each);
      if (labelled !== undefined) return labelled.nodes;
      const target = resolveNode(each);
      if (nodeId(target) === undefined) {
        throw new Error(
          `Label.of(${JSON.stringify(text)}).on() takes a task or task group reference, ` +
            `not ${describeValue(each)}`,
        );
      }
      return [target];
    });
    const { dagId } = nodes[0]!;
    const stranger = nodes.find((each) => each.dagId !== dagId);
    if (stranger !== undefined) {
      throw new Error(
        `Label.of(${JSON.stringify(text)}).on() takes nodes of one Dag, but ` +
          `"${nodeId(nodes[0]!)}" is in Dag "${dagId}" and "${nodeId(stranger)}" is in Dag ` +
          `"${stranger.dagId}"`,
      );
    }
    const ids = nodes.map((each) => `"${nodeId(each)}"`).join(", ");
    const misuse = (verb: "before" | "after"): never => {
      throw new Error(
        `Label.of(${JSON.stringify(text)}) on ${ids} of Dag "${dagId}" labels edges, so pass it ` +
          `to before() or after() rather than calling ${verb}() on it`,
      );
    };
    const labelled: Node = {
      dagId,
      before: () => misuse("before"),
      after: () => misuse("after"),
    };
    brand(labelled, "LabelledNode");
    labelledNodes.set(labelled, { nodes, text });
    return Object.freeze(labelled);
  }
}

function isLabelledNode(value: unknown): boolean {
  return hasBrand(value, "LabelledNode");
}

/**
 * `value` with each array and plain object in it copied, reading every own enumerable property once,
 * string or symbol keyed, so the checks and the JSON copy after it see the same values, and a getter
 * runs once. A non-enumerable property is left out and never read, as `Object.entries` leaves it.
 * Holes, symbol keys and a value that refers back to itself are kept, for those checks to report. A
 * reference, a `map()`, `zip()` or `concat()` result, a labelled node and any other object stay as
 * they are: each is known by identity.
 */
function snapshotLiteral(value: unknown, copies = new Map<object, object>()): unknown {
  if (typeof value !== "object" || value === null) return value;
  const known = copies.get(value);
  if (known !== undefined) return known;
  if (Array.isArray(value)) {
    const copy: unknown[] = new Array<unknown>(value.length);
    copies.set(value, copy);
    for (let index = 0; index < value.length; index++) {
      if (index in value) copy[index] = snapshotLiteral(value[index], copies);
    }
    return copy;
  }
  if (!isPlainRecord(value) || isReferenceLike(value) || isLabelledNode(value)) return value;
  const copy = Object.create(Object.getPrototypeOf(value) as object | null) as object;
  copies.set(value, copy);
  for (const key of Reflect.ownKeys(value)) {
    if (!Object.prototype.propertyIsEnumerable.call(value, key)) continue;
    Object.defineProperty(copy, key, {
      value: snapshotLiteral((value as Record<PropertyKey, unknown>)[key], copies),
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return copy;
}

/**
 * Throw for an `undefined`, or an array hole, inside literal data of a mapped task. JSON writes it
 * as `null`, which the handler then gets in place of its own default, so the Dag would not do what
 * the code says.
 */
function refuseUndefined(value: unknown, label: string, path = "", seen = new WeakSet()): void {
  if (value === undefined) {
    throw new Error(
      `${label} holds undefined${path === "" ? "" : ` at ${path}`}, which the Dag would record as ` +
        "null; leave the key out, or pass null if null is meant",
    );
  }
  if (typeof value !== "object" || value === null || seen.has(value)) return;
  seen.add(value);
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) {
      const at = `${path}[${index}]`;
      if (!(index in value)) {
        throw new Error(
          `${label} holds an empty slot at ${at}, which the Dag would record as null; give every ` +
            "element a value",
        );
      }
      refuseUndefined(value[index], label, at, seen);
    }
    return;
  }
  if (!isPlainRecord(value)) return;
  for (const [key, item] of Object.entries(value)) {
    refuseUndefined(item, label, appendKey(path, key), seen);
  }
}

/** `path` with `key` added, the key quoted when it is not a plain identifier. */
function appendKey(path: string, key: string): string {
  if (!/^[A-Za-z_$][\w$]*$/.test(key)) return `${path}[${JSON.stringify(key)}]`;
  return path === "" ? key : `${path}.${key}`;
}

/**
 * The first reference reachable inside `value`, or `undefined` when there is
 * none.
 *
 * A reference is an edge, and an edge has to be an input in its own right: one
 * buried in an array or an object is data the serializer would write into the
 * Dag verbatim, leaving the task running without the upstream it was given.
 * TypeScript rejects that for a well-typed argument, so this catches the `any`,
 * the cast and the plain-JavaScript caller.
 */
function findNestedTaskRef(
  value: unknown,
  seen: WeakSet<object>,
): { readonly taskId: string } | undefined {
  // Before the object check: a reference is a function, so that calling it can explain itself.
  if (isBranchTarget(value)) return value;
  if (typeof value !== "object" || value === null) return undefined;
  const source = getSourceNode(value);
  if (source !== undefined) return getSourceRefs(source)[0];
  const labelled = labelledNodes.get(value);
  if (labelled !== undefined) return labelled.nodes.find(isBranchTarget);
  // A literal that refers back to itself is not JSON either, but it reaches
  // here before anything else has rejected it.
  if (seen.has(value)) return undefined;
  seen.add(value);
  for (const nested of Array.isArray(value) ? value : Object.values(value)) {
    const found = findNestedTaskRef(nested, seen);
    if (found) return found;
  }
  return undefined;
}

/**
 * One input of a task: the upstream task that produces the value, or the value.
 *
 * A literal is restricted to the JSON-compatible part of the argument's type,
 * because it has to survive the trip through the serialized Dag. An argument
 * that cannot be expressed as JSON at all, such as a `Date`, can only be given
 * a reference.
 */
export type TaskInput<TValue> = TaskRef<TValue> | JsonCompatible<TValue>;

/**
 * The mapped task an argument of type `T` reads as a reduce, or `never` when `T` is no sequence. It
 * distributes over `T`, so an argument that is only `null` or `undefined`, or `never`, takes none.
 */
export type ReduceOf<T> = T extends XComSequence<infer E> ? MappedTaskRef<E> : never;

/** The inputs of a task, keyed by the name of the argument each one supplies. */
export type TaskInputs<TArgs> = {
  [K in keyof TArgs]:
    | TaskRef
    | JsonCompatible<TArgs[K]>
    // A mapped task is read whole, as a reduce, only where the argument is a sequence, optional,
    // nullable or not. An argument that is only null or undefined, or never, holds no sequence.
    | ReduceOf<Exclude<TArgs[K], undefined | null>>;
};

/**
 * The last argument of `dag.task()`: the task's own {@link TaskSpec}.
 *
 * Every field is optional, and an unknown key is rejected, so a misspelled
 * field is an error rather than a task that quietly ignores it.
 */
export type TaskOptions = TaskSpec;

/**
 * What `task` returns when a handler's inputs are left out: a {@link MappableTask} for a handler that
 * takes arguments, which `expand` or `expandKwargs` maps, and the reference of a task that takes
 * none. A `MappableTask` that is never expanded runs once with no inputs.
 *
 * The SDK counts a handler's parameter at run time, and JavaScript does not count one with a
 * default value, or a rest parameter: `async ({ a }: { a: number } = { a: 1 }) => a` is placed as a
 * task that takes no inputs, and its `expand`, `expandKwargs` and `partial` throw, though `tsc`
 * types it as a `MappableTask`. Give the defaults inside the destructuring pattern instead:
 * `async ({ a = 1 }: { a?: number }) => a`.
 */
export type UnwiredTask<TArgs extends object | void, TReturn> = [TArgs] extends [void]
  ? TaskRef<TReturn>
  : MappableTask<TArgs & object, TReturn>;

/** What a branch can run or skip: a task, or a mapped task as a whole, as in Python. */
export type BranchTarget = TaskRef | MappedTaskRef;

/**
 * The options of a teardown: a task's, without `triggerRule`, plus `onFailureFailDagrun`.
 *
 * A teardown always runs with the `all_done_setup_success` rule, so it has no `triggerRule` of its own.
 * `onFailureFailDagrun` is the teardown's alone: it is not a {@link TaskOptions} field.
 */
export type TeardownOptions = Omit<TaskOptions, "triggerRule"> & {
  /** Fail the Dag run when this teardown fails. */
  readonly onFailureFailDagrun?: boolean;
};

/**
 * A placed condition: name the task each outcome runs, in either order. `whenTrue` is required and
 * `whenFalse` is optional, as Go's `Then` and `Else` are.
 *
 * ```ts
 * dag.if("has_rows", hasRows, { rows: validated }).whenTrue(loadIfReady).whenFalse(loadFallback);
 * ```
 */
export interface Condition extends Node {
  /** Airflow task ID of the deciding task. */
  readonly taskId: string;
  /** Name the task that runs when the condition is true; it is skipped otherwise. */
  whenTrue(target: BranchTarget | Condition | Branch): Condition;
  /** Name the task that runs when the condition is false; it is skipped otherwise. */
  whenFalse(target: BranchTarget | Condition | Branch): Condition;
  before(...downstream: readonly Node[]): Condition;
  after(...upstream: readonly Node[]): Condition;
}

/**
 * The arguments after a task's handler or operator: its inputs, then its {@link TaskSpec}.
 *
 * A handler takes one object of named arguments, and the inputs name each one. An input is either
 * another task's reference, which makes this task wait for that task and receive its result, or a
 * literal value. Every argument has to be supplied, and a literal has to match its argument's
 * type. A handler with no arguments takes no inputs, so its options follow an `undefined`:
 *
 * ```ts
 * const extracted = dag.task("extract", async (): Promise<number> => 42);
 * dag.task("load", async ({ total }: { total: number }) => {}, { total: extracted });
 * dag.task("cleanup", async () => {}, undefined, { retries: 2 });
 * ```
 */
export type TaskArgs<TArgs extends object | void> = [TArgs] extends [void]
  ? [inputs?: undefined, options?: TaskOptions]
  : [inputs: TaskInputs<TArgs>, options?: TaskOptions];

/**
 * The arguments after a teardown's handler: its inputs, then its {@link TeardownOptions}, as
 * {@link TaskArgs} are for a task.
 */
export type TeardownArgs<TArgs extends object | void> = [TArgs] extends [void]
  ? [inputs?: undefined, options?: TeardownOptions]
  : [inputs: TaskInputs<TArgs>, options?: TeardownOptions];

/**
 * A placed multi-way branch: name each task the decider chooses between.
 *
 * ```ts
 * dag.switch("pick_path", pickPath, { rows: extracted }).case(handleLong).case(handleShort);
 * ```
 */
export interface Branch extends Node {
  /** Airflow task ID of the deciding task. */
  readonly taskId: string;
  case(target: BranchTarget): Branch;
  before(...downstream: readonly Node[]): Branch;
  after(...upstream: readonly Node[]): Branch;
}

/** What `setup()` or `teardown()` declares, which the task record keeps as `isSetup` or `isTeardown`. */
type SetupOrTeardown = "setup" | "teardown";

/** Per-task record a Dag retains: the reference, what runs it, and its spec. */
export type TaskRecord = {
  readonly task: TaskRef;
  readonly spec: TaskSpec;
  /** Set by `setup()`, as Python sets `is_setup`; absent for any other task. */
  readonly isSetup?: boolean;
  /** Set by `teardown()`, as Python sets `is_teardown`; absent for any other task. */
  readonly isTeardown?: boolean;
  /** Set on a teardown by its `onFailureFailDagrun`. */
  readonly onFailureFailDagrun?: boolean;
  /** Whether this task decides which of its downstream tasks to skip. */
  readonly canSkipDownstream?: boolean;
} & TaskBody;

/** Internal: one loop of a Dag, keyed by its group. */
export interface LoopRecord {
  /** Group ID of the loop, including any enclosing group's prefix. */
  readonly groupId: string;
  readonly maxIterations: number;
  /** Whether the gate runs an `until` handler; without one the loop runs a fixed count. */
  readonly hasUntil: boolean;
  /** The task that runs after each iteration and decides whether another follows. */
  readonly gateTaskId: string;
}

/** What `loop()` was called with. Its gate is added once the body exists, as Python adds it. */
interface LoopDeclaration {
  readonly maxIterations: number;
  readonly until: UntilCallable<never> | undefined;
  /** What `until` is called with, as it was when `loop()` checked it. */
  readonly inputs: RecordedInputs | undefined;
  readonly gateSpec: TaskOptions;
  /** The gate's id the author gave, used as it is, or the name it takes, numbered if taken. */
  readonly gateId: { readonly given: string } | { readonly name: string };
  /** The tasks declared before `loop()`, which Python's gate numbering sees besides the body. */
  readonly declaredBefore: ReadonlySet<string>;
}

/** What the gate of a loop with no handler is called, as Python names it. */
const DEFAULT_LOOP_GATE_ID = "__loop_gate";

/** The names Python's `create_loop` gives a gate: an ASCII identifier, or its fallback. */
const LOOP_GATE_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** What a task runs: the author's handler, or an operator the runtime runs. */
type TaskBody =
  | { readonly fn: TaskFunction; readonly operator?: never }
  | { readonly fn?: never; readonly operator: Operator<never, unknown> };

interface ConditionRecord {
  whenTrue?: BranchTarget;
  whenFalse?: BranchTarget;
}

// Mirrors `SkipMixin.skip` in `task-sdk/src/airflow/sdk/bases/skipmixin.py`.
const SKIPMIXIN_XCOM_KEY = "skipmixin_key";
const SKIPMIXIN_SKIPPED = "skipped";

/**
 * Internal: skip `taskIds` of the running task's Dag run, as `SkipMixin.skip` does. The skipped
 * IDs are written first, so a downstream task that is cleared later is skipped again.
 */
export async function skipTasks(
  client: CoordinatorClient,
  taskIds: readonly string[],
): Promise<void> {
  await client.setXCom({ key: SKIPMIXIN_XCOM_KEY, value: { [SKIPMIXIN_SKIPPED]: [...taskIds] } });
  await client.skipDownstreamTasks(taskIds);
}

/**
 * Internal: the inputs `dag.task(...)` recorded, by argument name.
 *
 * A {@link TaskRef} is an edge from the upstream task; anything else is a
 * constant argument.
 *
 * Recorded for the serializer that will turn a native Dag into serialized Dag
 * JSON; nothing reads them at execution time. What a running task is called
 * with comes from the supervisor's `arg_bindings`, which are derived from the
 * serialized Dag and resolved per task instance — see decision G of
 * `airflow-core/adr/lang-sdk/0007-taskflow-across-language-boundary.md`. Those
 * bindings therefore win over anything recorded here, and the two never have to
 * be reconciled: a native Dag's wiring is what produced its bindings.
 */
export type RecordedInputs = Readonly<Record<string, TaskRef | MappedTaskRef | JsonValue>>;

/**
 * Internal: how a mapped task was called. `partial` holds its fixed arguments, keyed by name, and
 * either `expand` the source of each expanded argument or `expandKwargs` the source of each
 * instance's arguments.
 */
export interface MappingRecord {
  readonly partial: RecordedInputs;
  readonly expand?: Readonly<Record<string, unknown>>;
  readonly expandKwargs?: unknown;
}

type MappingCall = Pick<MappingRecord, "expand" | "expandKwargs">;

// Assigned inside Dag's static block: gives package-internal code access to
// Dag's private state without public accessors on the class.
let taskRecordsOf: (dag: Dag) => ReadonlyMap<string, TaskRecord>;
let inputsOf: (dag: Dag) => ReadonlyMap<string, RecordedInputs>;
let mappingsOf: (dag: Dag) => ReadonlyMap<string, MappingRecord>;
let orderEdgesOf: (dag: Dag) => readonly OrderEdge[];
let labellingsOf: (dag: Dag) => readonly EdgeLabelling[];
let definedInOf: (dag: Dag) => string | undefined;
let groupsOf: (dag: Dag) => ReadonlyMap<string, TaskGroupRecord>;
let loopsOf: (dag: Dag) => ReadonlyMap<string, LoopRecord>;
let finalizeOf: (dag: Dag) => void;

/** Internal: whether `value` is a Dag built by any copy of this package. */
export function isDag(value: unknown): value is Dag {
  return hasBrand(value, "Dag");
}

/**
 * A Dag declared in TypeScript.
 *
 * Declare and place each task with `dag.task(taskId, handler, inputs)`; the
 * inputs name the upstream references each argument reads:
 *
 * ```ts
 * const extracted = dag.task("extract", async (): Promise<number> => 42);
 * dag.task("load", async ({ rows }: { rows: number }) => {}, { rows: extracted });
 * ```
 *
 * A TypeScript handler for a task that a *Python* Dag declares is
 * a `TaskHandler` instead, not a task on a `Dag`.
 *
 * Constructing a Dag has no effect beyond the instance itself. Collect the ones
 * a bundle should serve on a `Bundle` and await `bundle.serve()`.
 */
export class Dag {
  /** Identifier of this Dag. */
  readonly dagId: string;
  /** Dag-level options this instance was constructed with, copied and frozen. */
  readonly spec: DagSpec;
  readonly #tasks = new Map<string, TaskRecord>();
  readonly #inputs = new Map<string, RecordedInputs>();
  readonly #mappings = new Map<string, MappingRecord>();
  // The one reference each mapped task was handed out as, checked by identity like a task's.
  readonly #mappedRefs = new Map<string, MappedTaskRef>();
  // Tasks whose partial() was taken but not yet expanded, as Python refuses: the Dag fails when it
  // is read while one is left.
  readonly #unexpanded = new Map<string, { readonly partial: boolean }>();
  // Tasks placed with no inputs whose reference can still expand them.
  readonly #expandable = new Set<string>();
  // Keyed by the two task ids, so declaring an edge twice records it once, and
  // insertion-ordered so the serialized Dag reads as written.
  readonly #orderEdges = new Map<string, OrderEdge>();
  // Every label set on an order-only edge, in the order it was set. The serializer replays them
  // the way Python writes `edge_info`. The end that set a label decides which task edges the
  // label also covers, and the label set last on an entry is the one kept.
  readonly #labellings: EdgeLabelling[] = [];
  readonly #definedIn: string | undefined;
  readonly #conditions = new Map<string, ConditionRecord>();
  readonly #branches = new Map<string, readonly BranchTarget[]>();
  // Keyed by full group ID; a group's own record holds what it declares, so
  // the tree is reconstructed by walking from the roots.
  readonly #groups = new Map<string, MutableTaskGroupRecord>();
  // The one reference each group was handed out as, so an edge endpoint can be
  // checked by identity the way a task's is.
  readonly #groupRefs = new Map<string, TaskGroupRef>();
  // Both keyed by the loop's group ID, in the order loop() was called. A loop has its record once
  // the Dag is read and its gate added.
  readonly #loopDeclarations = new Map<string, LoopDeclaration>();
  readonly #loops = new Map<string, LoopRecord>();
  // Each body task's reference to the one a loop's all() returned for it.
  readonly #allIterationRefs = new WeakMap<TaskRef | MappedTaskRef, TaskRef>();
  #finalized = false;

  static {
    taskRecordsOf = (dag) => dag.#tasks;
    inputsOf = (dag) => dag.#inputs;
    mappingsOf = (dag) => dag.#mappings;
    orderEdgesOf = (dag) => [...dag.#orderEdges.values()];
    labellingsOf = (dag) => [...dag.#labellings];
    definedInOf = (dag) => dag.#definedIn;
    groupsOf = (dag) => dag.#groups;
    loopsOf = (dag) => dag.#loops;
    finalizeOf = (dag) => dag.#finalize();
  }

  constructor(dagId: string, spec: DagSpec = {}) {
    const params = validateDagSpec(dagId, spec);
    brand(this, "Dag");
    this.dagId = dagId;
    // The checked copy of the params is what gets recorded, as for a task's spec.
    this.spec = freezeSpec(
      spec.params === undefined ? spec : { ...spec, params },
      () => `The spec for Dag "${dagId}"`,
    );
    // `airflow-ts-pack` tags each author-owned source file with its own path
    // right before its non-import statements run, so this is the file the
    // author wrote `new Dag(...)` in — even though esbuild has since inlined
    // every module into one bundle.
    this.#definedIn = getCurrentModuleSource();
  }

  /**
   * Task IDs attached to this Dag, in attachment order. A loop's gate is attached when the Dag is
   * read, after its body is complete, so it is listed only from then on.
   */
  get taskIds(): readonly string[] {
    return [...this.#tasks.keys()];
  }

  // The handler overloads come last, here and on TaskGroupRef: when no overload matches, tsc
  // reports only the last one, so a misspelled option is reported against TaskOptions rather
  // than as a handler that is not an Operator.
  /**
   * Declare and place a task an operator runs, such as `triggerDagRun(spec)`. Its inputs and result
   * are the operator's own. It has no handler to take an id from, so the id is required.
   */
  task<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TResult>;
  task<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    inputs: TaskArgs<NoInfer<TArgs>>[0],
    options: TaskOptions,
  ): TaskRef<TResult>;
  /**
   * Declare a task without its inputs, to map it: one instance per element it expands over.
   *
   * For a handler that takes arguments, this returns a {@link MappableTask}, whose `expand`,
   * `expandKwargs` and `partial` read as Python's `.partial(...).expand(...)`. Expanding it maps the
   * task; one that is never expanded runs once with no inputs, and a `partial` that is never
   * expanded fails when the Dag is read. A handler that takes no arguments has nothing to expand, so
   * this places it and returns its reference.
   *
   * ```ts
   * const files = dag.task("list_files", async (): Promise<string[]> => ["a.csv", "b.csv"]);
   * const sizes = dag.task("measure", measure).partial({ bucket: "raw" }).expand({ path: files });
   * dag.task("retried", measure, undefined, { retries: 2 }).expand({ path: files, bucket: ["raw"] });
   * ```
   */
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    inputs?: undefined,
    options?: TaskOptions,
  ): UnwiredTask<TArgs, TReturn>;
  task<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    inputs?: undefined,
    options?: TaskOptions,
  ): UnwiredTask<TArgs, TReturn>;
  /**
   * Declare a task of this Dag and place it, returning its reference.
   *
   * A handler takes one object of named arguments, which the inputs after it supply (see
   * {@link TaskArgs}); `getContext()` and `getClient()` reach the runtime from inside the call, so
   * neither is an argument. The options after the inputs carry this task's own {@link TaskSpec}.
   *
   * ```ts
   * const extracted = dag.task("extract", async (): Promise<number> => 42);
   * dag.task(async function load({ rows }: { rows: number }) {}, { rows: extracted }); // id "load"
   * ```
   */
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /**
   * Declare and place a task whose id is the handler's function name.
   *
   * `airflow-ts-pack` keeps handler names intact, so minification cannot change
   * a task id. An anonymous handler has no name to take one from, and needs
   * {@link TaskSpec.taskId} to give it one.
   */
  task<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  task(
    taskIdOrBody: string | ((args: never) => unknown) | Operator<never, unknown>,
    ...args: readonly unknown[]
  ): TaskRef | MappableTask<object, unknown> {
    return this.#addTask(undefined, taskIdOrBody, args, "dag.task", undefined, true);
  }

  /**
   * Declare and place a setup task: a task that prepares what others use, and writes `is_setup`.
   *
   * It takes the arguments of {@link Dag.task}. Pair it with a teardown by drawing an edge from the
   * setup to the teardown, by data or with `after`; the teardown's setups are the setup tasks
   * upstream of it. As in Python, a task after a setup has to keep the `all_success` trigger rule
   * unless it is a teardown; serializing the Dag throws otherwise.
   *
   * ```ts
   * const createCluster = dag.setup("create_cluster", async (): Promise<string> => startCluster());
   * ```
   *
   * An operator such as `triggerDagRun(spec)` can be a setup too, as in Python's `as_setup`.
   */
  setup<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TResult>;
  setup<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    inputs: TaskArgs<NoInfer<TArgs>>[0],
    options: TaskOptions,
  ): TaskRef<TResult>;
  /** Declare and place a setup task that runs a handler. */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Declare and place a setup task whose id is the handler's function name. */
  setup<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  setup(
    taskIdOrBody: string | ((args: never) => unknown) | Operator<never, unknown>,
    ...args: readonly unknown[]
  ): TaskRef {
    return this.#addTask(undefined, taskIdOrBody, args, "dag.setup", "setup");
  }

  /**
   * Declare and place a teardown task: a task that cleans up after the tasks between it and its
   * setups. It writes `is_teardown` and the `all_done_setup_success` trigger rule.
   *
   * It takes the arguments of {@link Dag.task}, with {@link TeardownOptions} for its options:
   * `onFailureFailDagrun` fails the Dag run when the teardown fails, and `triggerRule` is not
   * accepted.
   *
   * ```ts
   * const deleteCluster = dag.teardown("delete_cluster", stopCluster, { clusterId }, {
   *   onFailureFailDagrun: true,
   * });
   * deleteCluster.after(queried);
   * ```
   *
   * An operator such as `triggerDagRun(spec)` can be a teardown too, as in Python's `as_teardown`.
   */
  teardown<TArgs extends object | void = void, TResult = unknown>(
    taskId: string,
    operator: Operator<TArgs, TResult>,
    ...args: TeardownArgs<NoInfer<TArgs>>
  ): TaskRef<TResult>;
  teardown<TArgs extends object | void = void, TResult = unknown>(
    operator: Operator<TArgs, TResult>,
    inputs: TeardownArgs<NoInfer<TArgs>>[0],
    options: TeardownOptions,
  ): TaskRef<TResult>;
  /** Declare and place a teardown task that runs a handler. */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TeardownArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  /** Declare and place a teardown task whose id is the handler's function name. */
  teardown<TArgs extends object | void = void, TReturn = unknown>(
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TeardownArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  teardown(
    taskIdOrBody: string | ((args: never) => unknown) | Operator<never, unknown>,
    ...args: readonly unknown[]
  ): TaskRef {
    return this.#addTask(undefined, taskIdOrBody, args, "dag.teardown", "teardown");
  }

  /**
   * Declare a task whose boolean picks a branch; the side not taken is skipped.
   *
   * ```ts
   * dag.if("has_rows", hasRows, { rows: validated }).whenTrue(loadIfReady).whenFalse(loadFallback);
   * dag.if(hasRows, { rows: validated }, { retries: 2 }).whenTrue(loadIfReady); // id "hasRows"
   * ```
   *
   * As with {@link Dag.task}, the id comes first, or from the handler's function name when it is
   * left out.
   */
  if<TArgs extends object | void = void>(
    taskId: string,
    handler: (args: TArgs) => boolean | Promise<boolean>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Condition;
  if<TArgs extends object | void = void>(
    handler: (args: TArgs) => boolean | Promise<boolean>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Condition;
  if(
    taskIdOrHandler: string | ((args: never) => boolean | Promise<boolean>),
    ...args: readonly unknown[]
  ): Condition {
    return this.#placeCondition("dag.if", undefined, taskIdOrHandler, args);
  }

  #placeCondition(
    method: string,
    groupId: string | undefined,
    taskIdOrHandler: unknown,
    args: readonly unknown[],
  ): Condition {
    const condition = this.#addTask(
      groupId,
      taskIdOrHandler,
      args,
      method,
      undefined,
      false,
      "Condition",
    ) as TaskRef<boolean>;
    const taskId = condition.taskId;
    const branches: ConditionRecord = {};
    this.#conditions.set(taskId, branches);
    this.#wrapDecider(method, taskId, async (held: unknown) => {
      if (typeof held !== "boolean") {
        throw new Error(
          `Condition "${taskId}" of Dag "${this.dagId}" returned ${describeValue(held)} ` +
            "rather than a boolean, so there is no branch to take",
        );
      }
      const skipped = held ? branches.whenFalse : branches.whenTrue;
      return { skip: skipped ? [skipped.taskId] : [], result: held };
    });

    const named = new Set<"whenTrue" | "whenFalse">();
    const name = (
      side: "whenTrue" | "whenFalse",
      target: BranchTarget | Condition | Branch,
    ): void => {
      if (named.has(side)) {
        throw new Error(
          `Condition "${taskId}" of Dag "${this.dagId}" already has a "${side}" branch; ` +
            "a condition names each side once",
        );
      }
      this.#rejectLabel(target, `The "${side}" branch of "${taskId}"`, taskId);
      rejectAllIterations(target, "whenTrue() or whenFalse()");
      const taskRef = resolveNode(target) as BranchTarget;
      this.#validateOwnNode(taskRef, `the "${side}" branch of "${taskId}"`);
      if (!isBranchTarget(taskRef)) {
        throw new Error(
          `The "${side}" branch of Dag "${this.dagId}" condition "${taskId}" has to be a task, ` +
            "not a task group",
        );
      }
      if (taskRef === branches[side === "whenTrue" ? "whenFalse" : "whenTrue"]) {
        throw new Error(
          `Both branches of Dag "${this.dagId}" condition "${taskId}" are ` +
            `"${taskRef.taskId}", so the condition decides nothing; name another task for one of them`,
        );
      }
      named.add(side);
      branches[side] = taskRef;
      condition.before(taskRef);
    };

    const placed: Condition = {
      dagId: this.dagId,
      taskId,
      whenTrue: (taskRef) => {
        name("whenTrue", taskRef);
        return placed;
      },
      whenFalse: (taskRef) => {
        name("whenFalse", taskRef);
        return placed;
      },
      ...this.#forwardEdges(condition, () => placed),
    };
    placedNodes.set(placed, condition);
    return Object.freeze(placed);
  }

  #wrapDecider(
    method: string,
    taskId: string,
    decide: (returned: unknown) => Promise<{ skip: string[]; result: unknown }>,
  ): void {
    const record = this.#tasks.get(taskId)!;
    // Only an operator task has no handler.
    if (record.fn === undefined) {
      const { label, operatorName } = record.operator;
      throw new Error(
        `A ${label ?? operatorName} task of Dag "${this.dagId}" was given to ${method}, ` +
          "which needs a handler to decide the branch with",
      );
    }
    const inner = record.fn;
    const wrapped: TaskFunction = async (args) => {
      const { skip, result } = await decide(await inner(args as never));
      if (skip.length > 0) await skipTasks(getClient() as CoordinatorClient, skip);
      return result;
    };
    // Keeps every other field of the record, so nothing #addTask set is lost.
    this.#tasks.set(taskId, { ...record, canSkipDownstream: true, fn: wrapped });
  }

  /**
   * Declare a task that returns one of its cases; every other case is skipped.
   *
   * ```ts
   * dag.switch("pick_path", pickPath, { rows: extracted }).case(handleLong).case(handleShort);
   * dag.switch(pickPath, { rows: extracted }).case(handleLong); // id "pickPath"
   * ```
   *
   * As with {@link Dag.task}, the id comes first, or from the handler's function name when it is
   * left out.
   */
  switch<TArgs extends object | void = void>(
    taskId: string,
    handler: (args: TArgs) => BranchTarget | Promise<BranchTarget>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Branch;
  switch<TArgs extends object | void = void>(
    handler: (args: TArgs) => BranchTarget | Promise<BranchTarget>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): Branch;
  switch(
    taskIdOrHandler: string | ((args: never) => BranchTarget | Promise<BranchTarget>),
    ...args: readonly unknown[]
  ): Branch {
    return this.#placeBranch("dag.switch", undefined, taskIdOrHandler, args);
  }

  #forwardEdges<T>(ref: TaskRef, self: () => T) {
    return {
      before: (...downstream: readonly Node[]) => {
        ref.before(...downstream);
        return self();
      },
      after: (...upstream: readonly Node[]) => {
        ref.after(...upstream);
        return self();
      },
    };
  }

  #placeBranch(
    method: string,
    groupId: string | undefined,
    taskIdOrHandler: unknown,
    args: readonly unknown[],
  ): Branch {
    const decider = this.#addTask(
      groupId,
      taskIdOrHandler,
      args,
      method,
      undefined,
      false,
      "Switch",
    ) as TaskRef<BranchTarget>;
    const taskId = decider.taskId;
    const candidates: BranchTarget[] = [];
    this.#branches.set(taskId, candidates);
    this.#wrapDecider(method, taskId, async (chosen: unknown) => {
      const known = candidates.map((ref) => ref.taskId);
      const picked =
        isBranchTarget(chosen) && chosen.dagId === this.dagId ? chosen.taskId : undefined;
      if (picked === undefined || !known.includes(picked)) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" chose ` +
            `${isBranchTarget(chosen) ? `"${chosen.taskId}"` : describeValue(chosen)}, ` +
            `which is not one of its cases: ${known.join(", ")}`,
        );
      }
      return { skip: known.filter((id) => id !== picked), result: picked };
    });

    const branch: Branch = {
      dagId: this.dagId,
      taskId,
      case: (taskRef) => {
        this.#rejectLabel(taskRef, `A case of "${taskId}"`, taskId);
        rejectAllIterations(taskRef, "case()");
        this.#validateOwnNode(taskRef, `a case of "${taskId}"`);
        if (!isBranchTarget(taskRef)) {
          throw new Error(
            `A case of Dag "${this.dagId}" branch "${taskId}" has to be a task, not a task group`,
          );
        }
        if (candidates.some((candidate) => candidate.taskId === taskRef.taskId)) {
          throw new Error(
            `Dag "${this.dagId}" branch "${taskId}" lists "${taskRef.taskId}" twice; ` +
              "each case names a different task",
          );
        }
        candidates.push(taskRef);
        decider.before(taskRef);
        return branch;
      },
      ...this.#forwardEdges(decider, () => branch),
    };
    placedNodes.set(branch, decider);
    return Object.freeze(branch);
  }

  /**
   * Declare a task group of this Dag.
   *
   * The group prefixes the id of everything declared in it, unless
   * {@link TaskGroupOptions.prefixGroupId} turns that off, and stands at
   * either end of an order-only edge in its own right.
   *
   * ```ts
   * const staging = dag.taskGroup("staging"); // tasks "staging.<id>"
   * const checks = dag.taskGroup("checks", { prefixGroupId: false }); // ids as written
   * ```
   */
  taskGroup(groupId: string, options?: TaskGroupOptions): TaskGroupRef {
    return this.#addGroup(undefined, groupId, options);
  }

  // `method` is the call the author made, so the hints below show the one they can copy. Only
  // `task` itself is `mappable`: a task declared there without its inputs is placed with none, and
  // its reference can still expand it.
  #addTask(
    groupId: string | undefined,
    taskIdOrBody: unknown,
    rest: readonly unknown[],
    method?: string,
    role?: SetupOrTeardown,
  ): TaskRef;
  #addTask(
    groupId: string | undefined,
    taskIdOrBody: unknown,
    rest: readonly unknown[],
    method: string,
    role: SetupOrTeardown | undefined,
    mappable: true,
  ): TaskRef | MappableTask<object, unknown>;
  #addTask(
    groupId: string | undefined,
    taskIdOrBody: unknown,
    rest: readonly unknown[],
    method: string,
    role: undefined,
    mappable: false,
    decider: "Condition" | "Switch",
  ): TaskRef;
  #addTask(
    groupId: string | undefined,
    taskIdOrBody: unknown,
    rest: readonly unknown[],
    method = "dag.task",
    role?: SetupOrTeardown,
    mappable = false,
    decider?: "Condition" | "Switch",
  ): TaskRef | MappableTask<object, unknown> {
    const idGiven = typeof taskIdOrBody === "string";
    const body = idGiven ? rest[0] : taskIdOrBody;
    const args = idGiven ? rest.slice(1) : rest;
    const operator = isOperator(body) ? body : undefined;
    if (operator !== undefined && !isOwnOperator(operator)) {
      throw new Error(
        `A ${operator.label ?? operator.operatorName} task of Dag "${this.dagId}" ${DUPLICATE_COPY_HINT}`,
      );
    }
    const handler = body as (...args: unknown[]) => unknown;
    const [inputs, given] = args;
    // Defaulted only when absent: an explicit `null` is a bad spec, not an
    // omitted one, and #taskSpecOf is what reports it.
    const options = (given === undefined ? {} : given) as TaskOptions;
    const specTaskId =
      isPlainRecord(options) && typeof options.taskId === "string" ? options.taskId : undefined;
    // Two ids for one task disagree silently otherwise: the positional one
    // wins and the spec's is dropped without a word.
    if (idGiven && specTaskId !== undefined) {
      throw new Error(
        `Task "${taskIdOrBody as string}" of Dag "${this.dagId}" also carries taskId ` +
          `"${specTaskId}" in its spec; give the id once, either positionally or in the spec`,
      );
    }
    const defaulted = idGiven ? undefined : (specTaskId ?? readFunctionName(handler));
    const declared = idGiven ? (taskIdOrBody as string) : defaulted;
    if (declared === undefined && operator?.requiresTaskId) {
      throw new Error(
        `A ${operator.label ?? operator.operatorName} task of Dag "${this.dagId}" has no taskId; ` +
          `name it with ${(operator.taskIdExample ?? 'dag.task("my_task", operator)').replace(/^dag\.task\(/, `${method}(`)}`,
      );
    }
    if (declared === undefined) {
      throw new Error(
        `A task of Dag "${this.dagId}" has no id: its handler has no name to take one from. ` +
          `Pass an id — ${method}("my_task", handler) — or give the handler a name. A bundler ` +
          "that drops function names also lands here; airflow-ts-pack keeps them.",
      );
    }
    // A name Airflow would reject is worth catching where it was taken, not in
    // the server's answer: `fn.bind(...)` names itself "bound extract", and a
    // method can be named anything at all.
    if (defaulted !== undefined && !TASK_ID_CHARACTERS.test(defaulted)) {
      throw new Error(
        `A task of Dag "${this.dagId}" would take the id "${defaulted}" from its handler's name, ` +
          "which Airflow does not accept; give it an id of letters, digits, dashes, dots and " +
          `underscores — ${method}("my_task", handler)`,
      );
    }
    // TypeScript already says so, but from plain JavaScript an extra argument would be dropped
    // without a word.
    if (args.length > 2) {
      throw new Error(
        `Task "${declared}" of Dag "${this.dagId}" was given ${args.length} arguments after its ` +
          "handler; it takes its inputs, then its options",
      );
    }
    if (declared.includes(GROUP_SEPARATOR)) {
      // The separator is what joins a group to what it holds, so a task id
      // carrying one would name a group that does not exist.
      throw new Error(
        `Task ID "${declared}" of Dag "${this.dagId}" cannot contain "${GROUP_SEPARATOR}"; ` +
          "declare a task group with taskGroup(...) and the prefix is added for you",
      );
    }
    const taskId = this.#childId(groupId, declared);
    if (operator === undefined && typeof handler !== "function") {
      throw new Error(`handler for Dag "${this.dagId}" task "${taskId}" must be a function`);
    }
    // Code written for the earlier dag.task(id, handler, options) form still builds when it is
    // packed without tsc, and its options would be taken for inputs and dropped without a word.
    if (operator === undefined && handler.length === 0 && isPlainRecord(inputs)) {
      const keys = Object.keys(inputs);
      if (
        keys.length > 0 &&
        keys.every((key) => TASK_SPEC_KEYS.has(key) || key === "onFailureFailDagrun")
      ) {
        throw new Error(
          `Task "${taskId}" of Dag "${this.dagId}" takes no inputs but was given its options ` +
            `(${keys.join(", ")}) in their place; a task's options follow its inputs: ` +
            `${method}("${declared}", handler, undefined, { ${keys[0]}: ... })`,
        );
      }
    }
    // TypeScript already says so, but a plain-JavaScript author lands here
    // with the argument list Python would take.
    if (operator === undefined && handler.length > 1) {
      throw new Error(
        `Handler for Dag "${this.dagId}" task "${taskId}" declares ${handler.length} parameters; ` +
          "a handler takes one object of named arguments — async ({ rows, region }) => ...",
      );
    }
    // A task added after the Dag was read could no longer be wired into it, and
    // would sit in the Dag unplaced and unreported.
    if (this.#finalized) {
      throw new Error(
        `Task "${taskId}" cannot be added to Dag "${this.dagId}" after the Dag was read; ` +
          "declare every task while the module is loading",
      );
    }
    if (operator?.takesNoInputs && inputs !== undefined) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" is a ` +
          `${operator.label ?? operator.operatorName} task, which takes no inputs`,
      );
    }
    const { rest: ownOptions, onFailureFailDagrun } = this.#splitRoleOptions(taskId, options, role);
    const spec = this.#taskSpecOf(taskId, ownOptions);
    if (
      decider !== undefined &&
      spec.returnsDagResult !== undefined &&
      spec.returnsDagResult !== false
    ) {
      throw new Error(
        `${decider} "${taskId}" of Dag "${this.dagId}" sets returnsDagResult, which ${method} ` +
          "does not take: only a task, a setup or a teardown can return the Dag result",
      );
    }
    if (
      operator?.executionTimeoutAlternative !== undefined &&
      spec.executionTimeout !== undefined
    ) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" is a ${operator.label ?? operator.operatorName} ` +
          "task, which does not enforce executionTimeout; use " +
          `${operator.executionTimeoutAlternative} instead`,
      );
    }
    // A handler declared without its inputs is placed with none, and its reference can still
    // expand it (ts-sdk ADR-0004, decision 1). `tsc` types a handler that takes arguments as a
    // MappableTask and one that takes none, such as `async (_args) => 1`, as a TaskRef, which the
    // runtime cannot tell apart, so it places both and lets either expand.
    const unwired =
      mappable && operator === undefined && role === undefined && inputs === undefined;
    // JavaScript does not count a parameter with a default value, or a rest parameter, so such a
    // handler's reference says why it cannot be expanded.
    const expandable = unwired && handler.length > 0;
    // Checked before the task is registered, so a bad input leaves no half-added task behind.
    const recorded = this.#checkInputs(taskId, this.#inputsByName(taskId, inputs));
    this.#reserveNodeId(taskId, "Task");
    const task = this.#createTaskRef(
      taskId,
      expandable
        ? (ref) => this.#mappingMethods(taskId, ref)
        : unwired
          ? () => this.#unexpandableMethods(taskId)
          : undefined,
    );
    if (groupId !== undefined) this.#groups.get(groupId)!.taskIds.push(taskId);
    // The runtime dispatches every handler through one instantiation, as it
    // does a registered TaskHandler.
    const runs: TaskBody & { readonly canSkipDownstream?: boolean } = operator
      ? { operator, canSkipDownstream: operator.canSkipDownstream }
      : { fn: handler as TaskFunction };
    this.#tasks.set(taskId, {
      task,
      ...runs,
      spec: freezeSpec(
        // Python's `as_teardown` sets the rule, and nothing else may.
        role === "teardown" ? { ...spec, triggerRule: "all_done_setup_success" } : spec,
        () => `The spec for Dag "${this.dagId}" task "${taskId}"`,
      ),
      ...(role === "setup" && { isSetup: true }),
      ...(role === "teardown" && { isTeardown: true }),
      ...(onFailureFailDagrun !== undefined && { onFailureFailDagrun }),
    });
    this.#inputs.set(taskId, recorded);
    if (expandable) this.#expandable.add(taskId);
    return task;
  }

  /** The `expand`, `expandKwargs` and `partial` of a task placed with no inputs. */
  #mappingMethods(taskId: string, task: () => TaskRef): MappableTask<object, unknown> {
    const expanders = (partial?: Record<string, unknown>) => ({
      expand: (inputs: unknown) =>
        this.#wireMapped(taskId, task(), partial, {
          expand: this.#checkExpandInputs(taskId, snapshotLiteral(inputs)),
        }),
      expandKwargs: (source: unknown) => {
        // Python raises TypeError for expand_kwargs(None).
        if (source === undefined || source === null) {
          throw new Error(
            `expandKwargs() of task "${taskId}" of Dag "${this.dagId}" takes a list of objects, a ` +
              `task's reference, or a map() or concat() result, not ${String(source)}`,
          );
        }
        return this.#wireMapped(taskId, task(), partial, {
          expandKwargs: snapshotLiteral(source),
        });
      },
    });
    return {
      ...expanders(),
      partial: (inputs: unknown) => {
        if (!isPlainRecord(inputs) || isReferenceLike(inputs)) {
          throw new Error(
            `partial() of task "${taskId}" of Dag "${this.dagId}" takes one object naming its inputs`,
          );
        }
        const given = snapshotLiteral(inputs) as Record<string, unknown>;
        this.#refuseProtoKey(taskId, "partial()", given);
        // Checked and copied now, so a change the author makes to the object afterwards changes
        // nothing.
        const fixed = this.#copyLiterals(taskId, this.#checkInputs(taskId, given));
        // Python raises for a partial() that is never expanded, so the Dag read reports it.
        if (this.#expandable.has(taskId)) this.#unexpanded.set(taskId, { partial: true });
        return Object.freeze(expanders(fixed));
      },
    } as MappableTask<object, unknown>;
  }

  /** The `expand`, `expandKwargs` and `partial` of a task whose handler declares no parameter. */
  #unexpandableMethods(taskId: string): Record<"expand" | "expandKwargs" | "partial", () => never> {
    const notExpandable = (): never => {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" cannot be expanded: its handler declares no ` +
          "parameter that JavaScript counts, so dag.task placed it as a task that takes no inputs. " +
          "A parameter with a default value, or a rest parameter, is not counted; take one object " +
          "and give the defaults inside its pattern: async ({ min = 5 }: { min?: number }) => ...",
      );
    };
    return { expand: notExpandable, expandKwargs: notExpandable, partial: notExpandable };
  }

  #checkExpandInputs(taskId: string, inputs: unknown): Record<string, unknown> {
    if (!isPlainRecord(inputs) || isReferenceLike(inputs)) {
      throw new Error(
        `expand() of task "${taskId}" of Dag "${this.dagId}" takes one object naming the ` +
          'arguments it expands over: dag.task("measure", measure).expand({ path: files })',
      );
    }
    if (Object.keys(inputs).length === 0) {
      throw new Error(
        `expand() of task "${taskId}" of Dag "${this.dagId}" names no argument to expand over`,
      );
    }
    this.#refuseProtoKey(taskId, "expand()", inputs);
    // Object.entries, which the call reads its sources with, would step over a symbol key.
    const [symbol] = Object.getOwnPropertySymbols(inputs);
    if (symbol !== undefined) {
      throw new Error(
        `Input "${String(symbol)}" of expand() of task "${taskId}" is keyed by a symbol; ` +
          "an argument name is a string",
      );
    }
    // #wireMapped builds the stored record from this one, so a key added afterwards reaches nothing.
    return inputs;
  }

  /**
   * Refuse an argument named `__proto__`. Assigning that key sets an object's prototype, so the
   * serialized expand input would drop it while the argument bindings kept it.
   */
  #refuseProtoKey(taskId: string, what: string, record: object): void {
    if (Object.hasOwn(record, "__proto__")) {
      throw new Error(
        `${what} of task "${taskId}" of Dag "${this.dagId}" names an argument "__proto__", which ` +
          "no handler can take; rename it",
      );
    }
  }

  /**
   * A copy of the `partial()` inputs of a mapped task in which each literal is a copy of its JSON
   * value, so a change the author makes to it afterwards changes nothing. A reference stays as it
   * is. A key set to `undefined` is left out, so the handler's own default applies to it as to a key
   * not given (ts-sdk ADR-0004, decision 3).
   */
  #copyLiterals(taskId: string, inputs: RecordedInputs): RecordedInputs {
    const copy: Record<string, TaskRef | MappedTaskRef | JsonValue> = {};
    for (const [key, value] of Object.entries(inputs)) {
      if (value === undefined) continue;
      const label = `Input "${key}" of task "${taskId}" of Dag "${this.dagId}"`;
      if (isTaskRef(value) || isMappedTaskRef(value)) {
        copy[key] = value;
        continue;
      }
      refuseUndefined(value, label);
      copy[key] = toPlainJson(value, label);
    }
    return Object.freeze(copy);
  }

  /**
   * A copy of an expand source checked by `#checkExpandSource`: a `map()`, `zip()` or `concat()`
   * result or a reference stays as it is, and a literal is copied as its JSON value. For
   * `expandKwargs`, the list and each of its objects are copied.
   */
  #copyExpandSource(taskId: string, what: string, value: unknown, method: string): unknown {
    if (getSourceNode(value) !== undefined) return value;
    const label = `${what} of task "${taskId}" of Dag "${this.dagId}"`;
    if (method === "expandKwargs") {
      return (value as readonly unknown[]).map((item, index) => {
        this.#refuseProtoKey(taskId, `Item ${index} of expandKwargs()`, item as object);
        for (const key of Reflect.ownKeys(item as object)) {
          if (typeof key === "symbol") {
            throw new Error(
              `Item ${index} of ${label} has a key that is a symbol; an argument name is a string`,
            );
          }
        }
        // A key set to `undefined` is left out, so the handler's default applies to it.
        const given = Object.fromEntries(
          Object.entries(item as object).filter(([, entry]) => entry !== undefined),
        );
        refuseUndefined(given, `Item ${index} of ${label}`);
        return toPlainJson(given, `Item ${index} of ${label}`);
      });
    }
    refuseUndefined(value, label);
    return toPlainJson(value, label);
  }

  #wireMapped(
    taskId: string,
    task: TaskRef,
    partial: Record<string, unknown> | undefined,
    how: MappingCall,
  ): MappedTaskRef {
    if (this.#finalized) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" was expanded after the Dag was read; ` +
          "declare and expand every task while the module is loading",
      );
    }
    if (!this.#expandable.has(taskId)) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" was already expanded; a task has one place in ` +
          "a Dag, so expand it once and reuse the reference",
      );
    }
    const fixed = this.#copyLiterals(taskId, this.#checkInputs(taskId, partial ?? {}));
    let readsUpstream = false;
    const stored: MappingCall = {};
    if (how.expand !== undefined) {
      const expand: Record<string, unknown> = {};
      for (const [key, value] of Object.entries(how.expand)) {
        if (Object.hasOwn(fixed, key)) {
          throw new Error(
            `Input "${key}" of task "${taskId}" is given by both partial() and expand(); give it once`,
          );
        }
        readsUpstream =
          this.#checkExpandSource(taskId, `Input "${key}"`, value, "expand", fixed) ||
          readsUpstream;
        expand[key] = this.#copyExpandSource(taskId, `Input "${key}"`, value, "expand");
      }
      Object.assign(stored, { expand: Object.freeze(expand) });
    }
    if (how.expandKwargs !== undefined) {
      // Not counted for the trigger rule below: Python refuses only an upstream output inside a
      // literal dict, which a TypeScript expandKwargs list cannot hold, not one in place of the list.
      this.#checkExpandSource(taskId, "expandKwargs()", how.expandKwargs, "expandKwargs", fixed);
      Object.assign(stored, {
        expandKwargs: this.#copyExpandSource(
          taskId,
          "expandKwargs()",
          how.expandKwargs,
          "expandKwargs",
        ),
      });
    }
    // As Python's check_expand_trigger_rule: the task would run even when the output an expand
    // argument reads is missing.
    if (readsUpstream && this.#tasks.get(taskId)?.spec.triggerRule === "always") {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" expands over another task's output, which is not ` +
          "allowed with trigger rule 'always': it would run even when that task failed and left " +
          "nothing to expand over",
      );
    }
    this.#unexpanded.delete(taskId);
    this.#expandable.delete(taskId);
    this.#inputs.set(taskId, fixed);
    this.#mappings.set(taskId, { partial: fixed, ...stored });
    const mappedRef: MappedTaskRef = makeMappedTaskRef({
      dagId: this.dagId,
      taskId,
      before: (...downstream: readonly Node[]) => {
        task.before(...downstream);
        return mappedRef;
      },
      after: (...upstream: readonly Node[]) => {
        task.after(...upstream);
        return mappedRef;
      },
    });
    this.#mappedRefs.set(taskId, mappedRef);
    return Object.freeze(mappedRef);
  }

  /** Check one expand source, and report whether it reads another task's output. */
  #checkExpandSource(
    taskId: string,
    what: string,
    value: unknown,
    method: "expand" | "expandKwargs",
    partial: RecordedInputs,
  ): boolean {
    const node = getSourceNode(value);
    if (node !== undefined) {
      for (const ref of getSourceRefs(node)) {
        if (ref.dagId !== this.dagId) {
          throw new Error(
            `${what} of task "${taskId}" comes from Dag "${ref.dagId}", not "${this.dagId}"`,
          );
        }
        if (this.#getHandedOut(ref.owner as Node, ref.taskId) !== ref.owner) {
          throw new Error(
            `${what} of task "${taskId}" was not returned by this Dag's "${ref.taskId}"; it comes ` +
              `from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
          );
        }
      }
      return true;
    }
    if (typeof value === "object" && value !== null && allIterationReads.has(value)) {
      throw new Error(
        `${what} of task "${taskId}" of Dag "${this.dagId}" is a loop's all(), whose sequence no ` +
          "expand can read; only a task of the same loop can expand over a body task's output",
      );
    }
    // Every reference or result this copy made is a source node, so one that is not was made by
    // another copy of the package.
    if (isReferenceLike(value)) {
      throw new Error(`${what} of task "${taskId}" of Dag "${this.dagId}" ${DUPLICATE_COPY_HINT}`);
    }
    const items: readonly unknown[] = Array.isArray(value) ? value : [];
    if (method === "expandKwargs") {
      for (let index = 0; index < items.length; index++) {
        if (!(index in items)) {
          throw new Error(
            `${what} of task "${taskId}" of Dag "${this.dagId}" holds an empty slot at [${index}], ` +
              "which the Dag would record as null; give every instance an object",
          );
        }
      }
    }
    const hasElements =
      method === "expand"
        ? Array.isArray(value) || isPlainRecord(value)
        : Array.isArray(value) &&
          items.every((item) => isPlainRecord(item) && !isReferenceLike(item));
    if (!hasElements) {
      throw new Error(
        `${what} of task "${taskId}" of Dag "${this.dagId}" has no elements to expand over; give ` +
          (method === "expand"
            ? "it a list, a record, a task's reference, or a map(), zip() or concat() result"
            : "it a list of objects, each one instance's arguments, a task's reference, or a map() or " +
              "concat() result"),
      );
    }
    const nested = findNestedTaskRef(value, new WeakSet());
    if (nested) {
      throw new Error(
        `${what} of task "${taskId}" holds a reference to "${nested.taskId}" inside a literal ` +
          "value, which no instance can read; expand over that task's reference instead",
      );
    }
    if (method === "expandKwargs") {
      const overlap = items
        .flatMap((item) =>
          Object.entries(item as object)
            .filter(([, entry]) => entry !== undefined)
            .map(([key]) => key),
        )
        .find((key) => Object.hasOwn(partial, key));
      if (overlap !== undefined) {
        throw new Error(
          `${what} of task "${taskId}" gives "${overlap}", which partial() already sets`,
        );
      }
    }
    return false;
  }

  /**
   * Take `onFailureFailDagrun` out of the options, and reject `true` on a task that is not a
   * teardown, as Python's `on_failure_fail_dagrun` setter does. `false` and `undefined` are accepted
   * and ignored there, as in Python. A teardown's `triggerRule` is rejected too, as Python's
   * `@teardown` decorator rejects it: the rule of a teardown is not configurable.
   *
   * TypeScript already says so for either, but plain JavaScript and a cast reach here.
   */
  #splitRoleOptions(
    taskId: string,
    options: TaskOptions,
    role: SetupOrTeardown | undefined,
  ): { rest: TaskOptions; onFailureFailDagrun?: boolean } {
    const value: unknown = options;
    if (!isPlainRecord(value)) return { rest: options };
    if (role === "teardown" && Object.hasOwn(value, "triggerRule")) {
      throw new Error(
        `Teardown "${taskId}" of Dag "${this.dagId}" sets triggerRule; the trigger rule of a ` +
          "teardown is not configurable",
      );
    }
    if (!Object.hasOwn(value, "onFailureFailDagrun")) return { rest: options };
    if (role !== "teardown") {
      const { onFailureFailDagrun: ignored, ...rest } = value;
      if (ignored === true) {
        throw new Error(
          `Cannot set onFailureFailDagrun for task "${taskId}" of Dag "${this.dagId}" because it ` +
            "is not a teardown task",
        );
      }
      return { rest: rest as TaskOptions };
    }
    const { onFailureFailDagrun, ...rest } = value;
    if (onFailureFailDagrun !== undefined && typeof onFailureFailDagrun !== "boolean") {
      throw new Error(
        `onFailureFailDagrun of teardown "${taskId}" of Dag "${this.dagId}" must be a boolean, ` +
          `got ${describeValue(onFailureFailDagrun)}`,
      );
    }
    return {
      rest: rest as TaskOptions,
      ...(onFailureFailDagrun !== undefined && { onFailureFailDagrun }),
    };
  }

  // TypeScript is bypassable — from plain JavaScript, or an `as TaskSpec` cast
  // — so an unknown key is rejected rather than silently ignored.
  #taskSpecOf(taskId: string, options: TaskOptions): TaskSpec {
    const value: unknown = options;
    if (!isPlainRecord(value)) {
      throw new Error(`spec for Dag "${this.dagId}" task "${taskId}" must be an object`);
    }
    const spec: Record<string, unknown> = {};
    for (const key of Reflect.ownKeys(value)) {
      if (key === "mapIndexTemplate") {
        throw new Error(
          `mapIndexTemplate in the spec for Dag "${this.dagId}" task "${taskId}" is no longer ` +
            "an option, since nothing renders its Jinja template; label an instance from its " +
            "handler with getClient().setRenderedMapIndex(label)",
        );
      }
      if (typeof key !== "string" || !TASK_SPEC_KEYS.has(key)) {
        throw new Error(
          `Unknown option "${String(key)}" in the spec for Dag "${this.dagId}" task "${taskId}"`,
        );
      }
      spec[key] = value[key];
    }
    rejectBlankQueue(spec["queue"], `Dag "${this.dagId}" task "${taskId}"`);
    if (spec["params"] !== undefined) {
      spec["params"] = checkParams(spec["params"], `Dag "${this.dagId}" task "${taskId}"`);
    }
    rejectUnknownRules(spec, `Dag "${this.dagId}" task "${taskId}"`);
    // Python's BaseOperator raises for it, mapped or not.
    if (typeof spec["poolSlots"] === "number" && spec["poolSlots"] < 1) {
      throw new Error(
        `poolSlots of Dag "${this.dagId}" task "${taskId}" cannot be less than 1, got ` +
          `${spec["poolSlots"]}`,
      );
    }
    // Python's BaseOperator sets depends_on_past for wait_for_downstream, which waits on the
    // previous run's instance of this task as well as on its downstream tasks.
    if (spec["waitForDownstream"] === true) spec["dependsOnPast"] = true;
    return spec as TaskSpec;
  }

  #addGroup(
    parentGroupId: string | undefined,
    groupId: string,
    options: TaskGroupOptions = {},
  ): TaskGroupRef {
    if (typeof groupId !== "string" || groupId.length === 0) {
      throw new Error(`A task group of Dag "${this.dagId}" must have a non-empty ID`);
    }
    if (groupId.includes(GROUP_SEPARATOR)) {
      // The separator is what joins a group to what it holds, so one inside an
      // ID would make the resulting task id ambiguous.
      throw new Error(
        `Task group ID "${groupId}" of Dag "${this.dagId}" cannot contain ` +
          `"${GROUP_SEPARATOR}"; nest groups with taskGroup(...) instead`,
      );
    }
    // Python's validate_group_key. The length is in code points, as Python's
    // len() counts, not in UTF-16 units.
    const length = [...groupId].length;
    if (length > GROUP_ID_MAX_LENGTH) {
      throw new Error(
        `Task group ID "${groupId}" of Dag "${this.dagId}" has ${length} characters; ` +
          `at most ${GROUP_ID_MAX_LENGTH} are allowed`,
      );
    }
    if (!GROUP_ID_CHARACTERS.test(groupId)) {
      throw new Error(
        `Task group ID "${groupId}" of Dag "${this.dagId}" has to be made of letters, digits, ` +
          "dashes and underscores",
      );
    }
    const { prefixGroupId, ...fields } = this.#groupOptionsOf(groupId, options);
    if (this.#finalized) {
      throw new Error(
        `Task group "${groupId}" cannot be added to Dag "${this.dagId}" after the Dag was read; ` +
          "declare every group while the module is loading",
      );
    }
    const fullId = this.#childId(parentGroupId, groupId);
    this.#reserveNodeId(fullId, "Task group");
    this.#groups.set(fullId, {
      groupId: fullId,
      ...(parentGroupId !== undefined && { parentGroupId }),
      prefixGroupId,
      ...fields,
      taskIds: [],
      childGroupIds: [],
    });
    if (parentGroupId !== undefined) this.#groups.get(parentGroupId)!.childGroupIds.push(fullId);
    const group = this.#createTaskGroupRef(fullId);
    this.#groupRefs.set(fullId, group);
    return group;
  }

  // TypeScript is bypassable, as for #taskSpecOf, so a misspelled or mistyped
  // option is rejected rather than read as the default. An option set to
  // undefined counts as unset, as it does in a task spec.
  #groupOptionsOf(
    groupId: string,
    options: TaskGroupOptions,
  ): Omit<TaskGroupOptions, "prefixGroupId"> & { readonly prefixGroupId: boolean } {
    const value: unknown = options;
    const owner = `for Dag "${this.dagId}" task group "${groupId}"`;
    if (!isPlainRecord(value)) {
      throw new Error(`options ${owner} must be an object`);
    }
    const checked: Record<string, unknown> = { prefixGroupId: true };
    for (const key of Reflect.ownKeys(value)) {
      if (typeof key !== "string" || (key !== "prefixGroupId" && !GROUP_TEXT_OPTIONS.has(key))) {
        throw new Error(`Unknown option "${String(key)}" ${owner}`);
      }
      const given = value[key];
      if (given === undefined) continue;
      if (key === "prefixGroupId" && typeof given !== "boolean") {
        throw new Error(`prefixGroupId ${owner} must be a boolean`);
      }
      if (key !== "prefixGroupId" && typeof given !== "string") {
        throw new Error(`${key} ${owner} must be a string`);
      }
      checked[key] = given;
    }
    return checked as Omit<TaskGroupOptions, "prefixGroupId"> & { readonly prefixGroupId: boolean };
  }

  // Python's TaskGroup.child_id: a group adds its ID in front of what it holds
  // only when prefixGroupId is on, and a nested group's ID is built the same way.
  #childId(groupId: string | undefined, id: string): string {
    if (groupId === undefined || !this.#groups.get(groupId)!.prefixGroupId) return id;
    return `${groupId}${GROUP_SEPARATOR}${id}`;
  }

  // Tasks and groups share one namespace, as they do in Python: a serialized
  // Dag addresses both by a bare ID, so `dag.task("x")` and `dag.taskGroup("x")`
  // cannot both exist. A group's join node IDs are in it too, since edge labels
  // at a group end are keyed by them.
  #reserveNodeId(id: string, kind: "Task" | "Task group"): void {
    if (this.#tasks.has(id) || this.#groups.has(id)) {
      throw new Error(`${kind} "${id}" is already registered for Dag "${this.dagId}"`);
    }
    for (const suffix of JOIN_SUFFIXES) {
      const groupId = id.endsWith(suffix) ? id.slice(0, -suffix.length) : undefined;
      if (groupId !== undefined && this.#groups.has(groupId)) {
        throw new Error(
          `${kind} "${id}" of Dag "${this.dagId}" takes the ID of a join node of task group ` +
            `"${groupId}"; pick another ID`,
        );
      }
    }
  }

  #createTaskGroupRef(groupId: string): TaskGroupRef {
    const group: TaskGroupRef = {
      dagId: this.dagId,
      groupId,
      task: ((taskIdOrBody: unknown, ...args: readonly unknown[]) =>
        this.#addTask(
          groupId,
          taskIdOrBody,
          args,
          `taskGroup("${groupId}").task`,
          undefined,
          true,
        )) as TaskGroupRef["task"],
      setup: (taskIdOrBody: unknown, ...args: readonly unknown[]) =>
        this.#addTask(groupId, taskIdOrBody, args, `taskGroup("${groupId}").setup`, "setup"),
      teardown: (taskIdOrBody: unknown, ...args: readonly unknown[]) =>
        this.#addTask(groupId, taskIdOrBody, args, `taskGroup("${groupId}").teardown`, "teardown"),
      taskGroup: (childId: string, options?: TaskGroupOptions) =>
        this.#addGroup(groupId, childId, options),
      if: (taskIdOrHandler: unknown, ...args: readonly unknown[]) =>
        this.#placeCondition(`taskGroup("${groupId}").if`, groupId, taskIdOrHandler, args),
      switch: (taskIdOrHandler: unknown, ...args: readonly unknown[]) =>
        this.#placeBranch(`taskGroup("${groupId}").switch`, groupId, taskIdOrHandler, args),
      loop: (...args: readonly unknown[]) => this.#placeLoop(group, args),
      before: (...downstream) => {
        for (const other of downstream) this.#addOrderEdge(group, other, "before");
        return group;
      },
      after: (...upstream) => {
        for (const other of upstream) this.#addOrderEdge(other, group, "after");
        return group;
      },
    } as TaskGroupRef;
    brand(group, "TaskGroupRef");
    return Object.freeze(group);
  }

  #placeLoop(group: TaskGroupRef, args: readonly unknown[]): LoopRef {
    const { groupId } = group;
    const label = `Loop "${groupId}" of Dag "${this.dagId}"`;
    if (this.#finalized) {
      throw new Error(
        `${label} was declared after the Dag was read; declare every loop while the module is ` +
          "loading",
      );
    }
    if (this.#loopDeclarations.has(groupId)) {
      throw new Error(`${label} was already declared; call loop() once per task group`);
    }
    const [first] = args;
    const until =
      typeof first === "function" && !isTaskRef(first)
        ? (first as UntilCallable<never>)
        : undefined;
    const expected = until === undefined ? 1 : 3;
    // TypeScript already says so, but from plain JavaScript a dropped argument would leave the
    // gate without the inputs or the bound it was meant to have.
    if (args.length !== expected) {
      throw new Error(
        until === undefined
          ? `${label} takes either loop({ maxIterations }) or loop(until, inputs, ` +
              `{ maxIterations }), not ${args.length} arguments of which the first is ` +
              describeValue(first)
          : `${label} takes loop(until, inputs, { maxIterations }), not ${args.length} arguments`,
      );
    }
    const options: unknown = args[expected - 1];
    if (!isPlainRecord(options)) {
      throw new Error(`The options of ${label} must be an object holding maxIterations`);
    }
    const { maxIterations, ...gateSpec } = options;
    if (
      typeof maxIterations !== "number" ||
      !Number.isSafeInteger(maxIterations) ||
      maxIterations <= 0
    ) {
      throw new Error(
        `maxIterations of ${label} must be a positive integer, not ${describeValue(maxIterations)}`,
      );
    }
    for (const key of LOOP_GATE_REJECTED_OPTIONS) {
      if (gateSpec[key] !== undefined) {
        throw new Error(
          `The options of ${label} cannot set ${key}: it would change when the gate runs, and the ` +
            "gate has to run after every iteration",
        );
      }
    }
    const gateResult = gateSpec["returnsDagResult"];
    if (gateResult !== undefined && gateResult !== false) {
      throw new Error(
        `The options of ${label} cannot set returnsDagResult: only a task, a setup or a teardown ` +
          "can return the Dag result",
      );
    }
    // The gate is named after its handler, as a task is, and Python's fallback stands in for a
    // handler that has no name Airflow accepts, or for no handler at all. A `taskId` the author
    // gave is used as it is, so a clash with it is theirs to fix.
    const named = readFunctionName(until);
    const givenId = gateSpec["taskId"];
    const gateId: LoopDeclaration["gateId"] =
      typeof givenId === "string"
        ? { given: givenId }
        : {
            name: named !== undefined && LOOP_GATE_NAME.test(named) ? named : DEFAULT_LOOP_GATE_ID,
          };
    // Checked now, so a mistake in them is reported at this call rather than when the Dag is read,
    // and the checked copy is kept, so a later change to the author's params cannot reach the gate.
    const shownId = this.#childId(groupId, "given" in gateId ? gateId.given : gateId.name);
    const checkedGateSpec = this.#taskSpecOf(shownId, gateSpec as TaskOptions);
    const inputs =
      until === undefined
        ? undefined
        : this.#checkInputs(shownId, this.#inputsByName(shownId, args[1]));
    this.#loopDeclarations.set(groupId, {
      maxIterations,
      until,
      inputs,
      gateSpec: checkedGateSpec as TaskOptions,
      gateId,
      declaredBefore: new Set(this.#tasks.keys()),
    });
    const placed: LoopRef = {
      dagId: this.dagId,
      groupId,
      all: ((task: unknown) => this.#readAllIterations(groupId, task)) as LoopRef["all"],
      before: (...downstream) => {
        group.before(...downstream);
        return placed;
      },
      after: (...upstream) => {
        group.after(...upstream);
        return placed;
      },
    };
    placedNodes.set(placed, group);
    return Object.freeze(placed);
  }

  /**
   * Add each loop's gate after its body, as Python's `create_loop` does once the body exists. A
   * gate numbered as `get_unique_task_id` numbers it counts what Python's would have seen: the tasks
   * declared before `loop()`, the body, and the gates of the loops declared earlier.
   */
  #addLoopGates(): void {
    for (const [groupId, loop] of this.#loopDeclarations) {
      // Added on an earlier read that failed a later check.
      if (this.#loops.has(groupId)) continue;
      const { until, gateSpec, gateId } = loop;
      const gate = createLoopGate(until);
      let gateTask: TaskRef;
      try {
        if ("given" in gateId) {
          gateTask = this.#addTask(groupId, gate, [loop.inputs, gateSpec]);
        } else {
          const gateTaskIds = new Set([...this.#loops.values()].map((other) => other.gateTaskId));
          const seen = (id: string) =>
            loop.declaredBefore.has(id) ||
            gateTaskIds.has(id) ||
            this.#findEnclosingLoop(id) === groupId;
          const taskId = this.#getUniqueGateId(groupId, gateId.name, seen);
          gateTask = this.#addTask(groupId, taskId, [gate, loop.inputs, gateSpec]);
        }
      } catch (err) {
        throw new Error(`The gate of Loop "${groupId}" cannot be added: ` + errorMessage(err), {
          cause: err,
        });
      }
      this.#loops.set(
        groupId,
        Object.freeze({
          groupId,
          maxIterations: loop.maxIterations,
          hasUntil: until !== undefined,
          gateTaskId: gateTask.taskId,
        }),
      );
    }
  }

  /**
   * `taskId`, or `taskId__N` with N one past the highest in use when a task `seen` of `groupId`
   * already has it, as Python's `get_unique_task_id` names the gate of a loop.
   */
  #getUniqueGateId(groupId: string, taskId: string, seen: (id: string) => boolean): string {
    const taken = [...this.#tasks.keys()].filter(seen);
    const fullId = this.#childId(groupId, taskId);
    if (!taken.includes(fullId)) return taskId;
    const numbered = /__\d+$/;
    const stem = fullId.replace(numbered, "");
    const numbers = taken.flatMap((id) => {
      const rest = id.startsWith(`${stem}__`) ? id.slice(stem.length + 2) : "";
      return /^\d+$/.test(rest) ? [Number(rest)] : [];
    });
    return `${taskId.replace(numbered, "")}__${Math.max(0, ...numbers) + 1}`;
  }

  /** The loop holding `nodeId`, a task or a group nested in the loop, if any. */
  #findEnclosingLoop(nodeId: string): string | undefined {
    if (this.#loopDeclarations.size === 0) return undefined;
    return this.#enclosingGroupIds(nodeId).find((groupId) => this.#loopDeclarations.has(groupId));
  }

  #enclosingGroupIds(nodeId: string): string[] {
    const groupIds: string[] = [];
    let groupId = this.#groups.has(nodeId)
      ? this.#groups.get(nodeId)!.parentGroupId
      : this.#findTaskGroupId(nodeId);
    while (groupId !== undefined) {
      groupIds.push(groupId);
      groupId = this.#groups.get(groupId)!.parentGroupId;
    }
    return groupIds;
  }

  #findTaskGroupId(taskId: string): string | undefined {
    for (const group of this.#groups.values()) {
      if (group.taskIds.includes(taskId)) return group.groupId;
    }
    return undefined;
  }

  #checkDependencies(): void {
    this.#checkLoopReads();
    for (const { groupId } of this.#loops.values()) {
      const outer = this.#findEnclosingLoop(groupId);
      if (outer !== undefined) {
        throw new Error(
          `Loop "${groupId}" of Dag "${this.dagId}" is inside loop "${outer}"; ` +
            "a loop cannot be nested in another",
        );
      }
    }
    for (const { upstream, downstream } of this.#orderEdges.values()) {
      const loop = this.#findEnclosingLoop(upstream);
      if (loop === undefined || this.#findEnclosingLoop(downstream) === loop) continue;
      throw new Error(
        `"${upstream}" of Dag "${this.dagId}" is in loop "${loop}", so an edge from it to ` +
          `"${downstream}" would run "${downstream}" after one iteration rather than after the ` +
          `loop; order the loop itself through the reference loop() returned for "${loop}"`,
      );
    }
    // ADR-0023 rejects a setup or teardown in a loop body; Python has no rule for it. This runs
    // first, since such a body also fails the check on how it ends, which hides the reason.
    for (const { groupId: loopId } of this.#loops.values()) {
      const pending = [loopId];
      for (let groupId = pending.pop(); groupId !== undefined; groupId = pending.pop()) {
        const group = this.#groups.get(groupId);
        if (group === undefined) continue;
        for (const taskId of group.taskIds) {
          const record = this.#tasks.get(taskId);
          const role = record?.isSetup ? "setup" : record?.isTeardown ? "teardown" : undefined;
          if (role !== undefined) {
            throw new Error(
              `The body of loop "${loopId}" of Dag "${this.dagId}" holds ${role} task "${taskId}"; ` +
                "a loop body cannot hold a setup or teardown task",
            );
          }
        }
        pending.push(...group.childGroupIds);
      }
    }
    const { loopTerminals, downstreamTaskIds } = buildDagGraph(this);
    for (const { groupId, gateTaskId } of this.#loops.values()) {
      const found = loopTerminals.get(groupId) ?? [];
      if (found.length !== 1) {
        throw new Error(
          `The body of loop "${groupId}" of Dag "${this.dagId}" has to end in exactly one task, ` +
            "whose result is the iteration's answer, but " +
            (found.length === 0
              ? this.#describeEmptyEnd(groupId, gateTaskId, downstreamTaskIds)
              : `${found.map((id) => `"${id}"`).join(", ")} all end it`),
        );
      }
    }
    for (const { groupId, gateTaskId } of this.#loops.values()) {
      const cycle = findCycleThrough(downstreamTaskIds, gateTaskId);
      if (cycle !== undefined) {
        throw new Error(
          `Loop "${groupId}" of Dag "${this.dagId}" would wait for itself: ${formatPath(cycle)}. ` +
            "A task downstream of the loop runs after its last iteration, so no body task can " +
            "depend on it",
        );
      }
    }
    const cycle = findDependencyCycle(downstreamTaskIds);
    if (cycle) {
      throw new Error(`Dag "${this.dagId}" contains a dependency cycle: ${formatPath(cycle)}`);
    }
  }

  /** Why a loop body has no task that ends it: it holds none, or its tasks wait for each other. */
  #describeEmptyEnd(
    groupId: string,
    gateTaskId: string,
    downstreamTaskIds: ReadonlyMap<string, ReadonlySet<string>>,
  ): string {
    const cycle = [...this.#tasks.keys()]
      .filter((id) => id !== gateTaskId && this.#findEnclosingLoop(id) === groupId)
      .map((id) => findCycleThrough(downstreamTaskIds, id))
      .find((path) => path !== undefined);
    return cycle === undefined
      ? "it holds no task"
      : `its tasks wait for each other: ${formatPath(cycle)}`;
  }

  /**
   * Reject a read of a loop task that core cannot serve: one iteration's value from outside the loop,
   * where only every iteration's is served, and every iteration's value from inside the loop.
   */
  #checkLoopReads(): void {
    for (const [taskId, inputs] of this.#inputs) {
      const ownLoop = this.#findEnclosingLoop(taskId);
      for (const [name, value] of Object.entries(inputs)) {
        if (!isTaskRef(value) && !isMappedTaskRef(value)) continue;
        const producer = value.taskId;
        const loop = this.#findEnclosingLoop(producer);
        const label = `Input "${name}" of task "${taskId}" of Dag "${this.dagId}"`;
        if (allIterationReads.has(value)) {
          if (loop === ownLoop) {
            throw new Error(
              `${label} reads every iteration of "${producer}" with all() from inside loop ` +
                `"${loop}", where a task reads one iteration's value; pass the reference itself`,
            );
          }
        } else if (loop !== undefined && loop !== ownLoop) {
          throw new Error(
            `${label} takes "${producer}", a task of loop "${loop}", from outside that loop, ` +
              "where only every iteration's value can be read; read it with all() on the " +
              `reference loop() returned for "${loop}"`,
          );
        }
      }
    }
    for (const [taskId, mapping] of this.#mappings) {
      const ownLoop = this.#findEnclosingLoop(taskId);
      for (const source of [...Object.values(mapping.expand ?? {}), mapping.expandKwargs]) {
        const node = getSourceNode(source);
        if (node === undefined) continue;
        for (const { taskId: producer } of getSourceRefs(node)) {
          const loop = this.#findEnclosingLoop(producer);
          if (loop === undefined || loop === ownLoop) continue;
          throw new Error(
            `Task "${taskId}" of Dag "${this.dagId}" cannot expand over "${producer}", a task of ` +
              `loop "${loop}", from outside that loop; only a task of the same loop can expand ` +
              "over its output",
          );
        }
      }
    }
  }

  #createTaskRef(taskId: string, methods?: (task: () => TaskRef) => object): TaskRef {
    const dagId = this.dagId;
    // Callable only to say it is not called. dag.task used to return a factory that placed the
    // task, and calling the reference instead, in code packed without tsc, would otherwise fail
    // with "<minified name> is not a function", which names neither the task nor the fix.
    const placed = (): never => {
      throw new Error(
        `Task "${taskId}" of Dag "${dagId}" was called, but dag.task(...) already placed it and ` +
          "returned its reference; pass its inputs to dag.task after the handler instead: " +
          `dag.task("${taskId}", handler, { ...inputs })`,
      );
    };
    const task = addSourceMethods(
      Object.assign(placed, {
        dagId,
        taskId,
        before: (...downstream: readonly Node[]) => {
          for (const other of downstream) this.#addOrderEdge(task, other, "before");
          return task;
        },
        after: (...upstream: readonly Node[]) => {
          for (const other of upstream) this.#addOrderEdge(other, task, "after");
          return task;
        },
        // Called only once the reference exists, by an expand on it.
        ...(methods && methods(() => task)),
      }),
      { kind: "ref", dagId, taskId, owner: placed },
    ) as TaskRef;
    brand(task, "TaskRef");
    return Object.freeze(task);
  }

  /** The reference that reads every iteration of `task`, a task of loop `loopId`: one per task. */
  #readAllIterations(loopId: string, task: unknown): TaskRef {
    const label = `all() of loop "${loopId}" of Dag "${this.dagId}"`;
    if (!(isTaskRef(task) || isMappedTaskRef(task)) || allIterationReads.has(task)) {
      throw new Error(`${label} takes a task reference, not ${describeValue(task)}`);
    }
    if (task.dagId !== this.dagId || this.#findEnclosingLoop(task.taskId) !== loopId) {
      throw new Error(`${label} takes a task of the loop, and "${task.taskId}" is not one`);
    }
    const cached = this.#allIterationRefs.get(task);
    if (cached !== undefined) return cached;
    // Not a source: its value is a sequence, which the types keep from map, zip and concat.
    const every = {
      dagId: this.dagId,
      taskId: task.taskId,
      before: (...downstream: readonly Node[]) => {
        for (const other of downstream) this.#addOrderEdge(every, other, "before");
        return every;
      },
      after: (...upstream: readonly Node[]) => {
        for (const other of upstream) this.#addOrderEdge(other, every, "after");
        return every;
      },
    } as TaskRef;
    brand(every, "TaskRef");
    allIterationReads.set(every, task);
    this.#allIterationRefs.set(task, Object.freeze(every));
    return every;
  }

  #addOrderEdge(upstreamNode: Node, downstreamNode: Node, verb: "before" | "after"): void {
    // Calling before() or after() on a labelled node throws, so only the argument can be a
    // labelled node.
    const argument = verb === "before" ? downstreamNode : upstreamNode;
    const labelled = labelledNodes.get(argument);
    // Every edge is checked before the first one is recorded, so a label on several nodes draws
    // all of its edges or none of them.
    const edges = (labelled?.nodes ?? [argument]).map((node) =>
      verb === "before"
        ? this.#checkOrderEdge(upstreamNode, node, verb)
        : this.#checkOrderEdge(node, downstreamNode, verb),
    );
    for (const [upstreamId, downstreamId] of edges) {
      this.#recordOrderEdge(upstreamId, downstreamId, labelled?.text, verb);
    }
  }

  #checkOrderEdge(
    upstreamNode: Node,
    downstreamNode: Node,
    verb: "before" | "after",
  ): readonly [string, string] {
    // An edge on it would order the body task, which runs once per iteration, not the whole loop.
    rejectAllIterations(upstreamNode, "before() or after()");
    rejectAllIterations(downstreamNode, "before() or after()");
    const upstream = resolveNode(upstreamNode);
    const downstream = resolveNode(downstreamNode);
    if (this.#finalized) {
      throw new Error(
        `An edge was drawn on Dag "${this.dagId}" after the Dag was read; ` +
          "declare every edge while the module is loading",
      );
    }
    // The argument is the one that can be foreign: the receiver is a node this
    // Dag handed out, since it is what carries the method.
    const other = verb === "before" ? downstream : upstream;
    this.#validateOwnNode(other, `${verb}()`);
    const upstreamId = nodeId(upstream)!;
    const downstreamId = nodeId(downstream)!;
    if (upstreamId === downstreamId) {
      throw new Error(
        `${verb}() cannot draw an edge from node "${upstreamId}" of Dag "${this.dagId}" to ` +
          "itself; an edge orders two different nodes",
      );
    }
    for (const [groupId, innerId] of [
      [upstreamId, downstreamId],
      [downstreamId, upstreamId],
    ] as const) {
      if (this.#enclosingGroupIds(innerId).includes(groupId)) {
        throw new Error(
          `${verb}() cannot draw an edge between task group "${groupId}" of Dag "${this.dagId}" ` +
            `and "${innerId}" inside it; an edge connects a group to a task or a group outside it`,
        );
      }
    }
    return [upstreamId, downstreamId];
  }

  #recordOrderEdge(
    upstreamId: string,
    downstreamId: string,
    text: string | undefined,
    verb: "before" | "after",
  ): void {
    const key = `${upstreamId}${EDGE_KEY_SEPARATOR}${downstreamId}`;
    // Idempotent, so an edge drawn from both ends is one edge.
    const edgeLabel = text ?? this.#orderEdges.get(key)?.label;
    this.#orderEdges.set(
      key,
      Object.freeze({
        upstream: upstreamId,
        downstream: downstreamId,
        ...(edgeLabel === undefined ? {} : { label: edgeLabel }),
      }),
    );
    if (text !== undefined) {
      this.#labellings.push(
        Object.freeze({
          upstream: upstreamId,
          downstream: downstreamId,
          label: text,
          receiver: verb === "before" ? "upstream" : "downstream",
        }),
      );
    }
  }

  #rejectLabel(node: unknown, context: string, deciderId: string): void {
    if (isLabelledNode(node)) {
      throw new Error(
        `${context} of Dag "${this.dagId}" was given Label.of(...).on(...); label a branch edge ` +
          `by redrawing it from "${deciderId}" with before(Label.of("text").on(task))`,
      );
    }
  }

  #validateOwnNode(node: Node, context: string): void {
    const id = nodeId(node);
    if (id === undefined && isLabelledNode(node)) {
      throw new Error(
        `${context} on Dag "${this.dagId}" was given Label.of(...).on(...), which ` +
          DUPLICATE_COPY_HINT,
      );
    }
    if (id === undefined) {
      throw new Error(
        `${context} on Dag "${this.dagId}" takes tasks and task groups this Dag handed out, ` +
          "not arbitrary values",
      );
    }
    if (node.dagId !== this.dagId) {
      throw new Error(
        `${context} cannot reach Dag "${node.dagId}" node "${id}" from Dag ` +
          `"${this.dagId}"; an edge joins two nodes of one Dag`,
      );
    }
    // Identity, not the ID: two Dag objects can carry the same dagId, and a
    // second resolved copy of this package brands its own nodes. A group is
    // checked the same way — matching on the ID alone would silently retarget
    // the edge at this Dag's own group of that name.
    if (this.#getHandedOut(node, id) !== node) {
      throw new Error(
        `${context} was given a reference to "${id}" that this Dag did not hand out; ` +
          `it comes from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
      );
    }
  }

  #getHandedOut(node: Node, id: string): Node | undefined {
    if (isTaskRef(node)) return this.#tasks.get(id)?.task;
    if (isMappedTaskRef(node)) return this.#mappedRefs.get(id);
    return this.#groupRefs.get(id);
  }

  #inputsByName(taskId: string, inputs: unknown): Record<string, unknown> {
    if (inputs === undefined) return {};
    // A reference is a plain object too, so `dag.task("load", load, extracted)` would otherwise
    // read as a map of argument names.
    if (!isPlainRecord(inputs) || isReferenceLike(inputs)) {
      throw new Error(
        `Task "${taskId}" of Dag "${this.dagId}" takes one object naming its inputs: ` +
          'dag.task("load", load, { rows, region })',
      );
    }
    return inputs;
  }

  #checkInputs(taskId: string, inputs: Record<string, unknown>): RecordedInputs {
    // Every own key, not just the enumerable string ones: a symbol key would be
    // copied by the spread below and so has to be checked, not stepped over.
    for (const key of Reflect.ownKeys(inputs)) {
      if (typeof key === "symbol") {
        throw new Error(
          `Input "${String(key)}" of task "${taskId}" is keyed by a symbol; ` +
            "an argument name is a string",
        );
      }
      const value = inputs[key];
      if (isLabelledNode(value)) {
        throw new Error(
          `Input "${key}" of task "${taskId}" was given Label.of(...).on(...), which only goes ` +
            "into before() or after(); pass the reference itself",
        );
      }
      if (isSource(value)) {
        throw new Error(
          `Input "${key}" of task "${taskId}" receives a whole map(), zip() or concat() result; ` +
            "only an expand argument can use one",
        );
      }
      if (isMappedTaskRef(value)) {
        if (value.dagId !== this.dagId) {
          throw new Error(
            `Input "${key}" of task "${taskId}" comes from Dag "${value.dagId}", not "${this.dagId}"`,
          );
        }
        if (this.#mappedRefs.get(value.taskId) !== value) {
          throw new Error(
            `Input "${key}" of task "${taskId}" was not returned by this Dag's "${value.taskId}"; ` +
              `it comes from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
          );
        }
        continue;
      }
      // Anything unbranded is a literal argument, including a look-alike
      // `{dagId, taskId}` object: only a real reference makes an edge.
      if (!isTaskRef(value)) {
        const nested = findNestedTaskRef(value, new WeakSet());
        if (nested) {
          throw new Error(
            `Input "${key}" of task "${taskId}" holds a reference to "${nested.taskId}" inside a ` +
              "literal value, which draws no edge; pass the reference as the input itself, or " +
              "give each upstream its own argument",
          );
        }
        continue;
      }
      if (value.dagId !== this.dagId) {
        throw new Error(
          `Input "${key}" of task "${taskId}" comes from Dag "${value.dagId}", not "${this.dagId}"`,
        );
      }
      const upstream = this.#tasks.get(value.taskId);
      if (!upstream) {
        throw new Error(
          `Input "${key}" of task "${taskId}" refers to unregistered task "${value.taskId}"`,
        );
      }
      // Identity, not just the ID pair: two Dag objects can carry the same
      // dagId, and a second resolved copy of this package brands its own
      // references, so matching IDs do not make a reference this Dag handed out.
      const read = allIterationReads.get(value) ?? value;
      if ((isMappedTaskRef(read) ? this.#mappedRefs.get(read.taskId) : upstream.task) !== read) {
        throw new Error(
          `Input "${key}" of task "${taskId}" was not returned by this Dag's "${value.taskId}"; ` +
            `it comes from another Dag object with the same ID, or ${DUPLICATE_COPY_HINT}`,
        );
      }
    }
    return Object.freeze({ ...inputs }) as RecordedInputs;
  }

  /**
   * Throw for a read of an expanded task through the reference `dag.task` returned, taken before or
   * after `expand`: that reference reads the task as one value, which an expanded task is not.
   */
  #refusePlainReadsOfMappedTasks(): void {
    const isPlainReadOfMapped = (value: unknown): value is TaskRef =>
      isTaskRef(value) &&
      this.#mappings.has(value.taskId) &&
      this.#tasks.get(value.taskId)?.task === value;
    const refuse = (reader: string, taskId: string): never => {
      throw new Error(
        `Task "${reader}" of Dag "${this.dagId}" reads task "${taskId}" through the reference ` +
          `dag.task returned, but "${taskId}" is expanded; pass the reference expand() returned`,
      );
    };
    for (const [reader, inputs] of this.#inputs) {
      for (const value of Object.values(inputs)) {
        // A loop's all() of the reference, as well as the reference itself.
        const read = (isTaskRef(value) && allIterationReads.get(value)) || value;
        if (isPlainReadOfMapped(read)) refuse(reader, read.taskId);
      }
    }
    for (const [reader, mapping] of this.#mappings) {
      const sources = [...Object.values(mapping.expand ?? {}), mapping.expandKwargs];
      for (const source of sources) {
        const node = getSourceNode(source);
        if (node === undefined) continue;
        for (const ref of getSourceRefs(node)) {
          if (isPlainReadOfMapped(ref.owner)) refuse(reader, ref.taskId);
        }
      }
    }
  }

  #finalize(): void {
    if (this.#finalized) return;
    const [unexpanded] = this.#unexpanded;
    if (unexpanded !== undefined) {
      const [taskId, { partial }] = unexpanded;
      if (partial) {
        throw new Error(
          `partial() of task "${taskId}" of Dag "${this.dagId}" was never expanded, as Python ` +
            "refuses; follow it with expand(...) or expandKwargs(...)",
        );
      }
    }
    this.#refusePlainReadsOfMappedTasks();
    this.#addLoopGates();
    for (const [taskId, branches] of this.#conditions) {
      if (branches.whenTrue === undefined) {
        throw new Error(
          `Condition "${taskId}" of Dag "${this.dagId}" has no whenTrue branch; name the task to ` +
            "run when it is true with .whenTrue(task)",
        );
      }
    }
    for (const [taskId, cases] of this.#branches) {
      if (cases.length === 0) {
        throw new Error(
          `Branch "${taskId}" of Dag "${this.dagId}" has no cases, so it decides nothing; ` +
            "give it the tasks to choose between with .case(task)",
        );
      }
    }
    this.#checkDependencies();
    // Last, so a Dag that failed the check reports that same failure again
    // rather than reporting itself as already read.
    this.#finalized = true;
  }
}

// What Airflow accepts as a task id, and so what a name taken from a handler
// has to look like.
const TASK_ID_CHARACTERS = /^[\p{L}\p{N}_.-]+$/u;

// Python's GROUP_KEY_REGEX and validate_group_key limit: a group ID has no dot,
// since the dot is what joins it to what it holds.
const GROUP_ID_CHARACTERS = /^[\p{L}\p{N}_-]+$/u;
const GROUP_ID_MAX_LENGTH = 200;
// The options of a group other than prefixGroupId, each a string the serializer writes as given.
const GROUP_TEXT_OPTIONS: ReadonlySet<string> = new Set([
  "groupDisplayName",
  "tooltip",
  "docMd",
  "uiColor",
  "uiFgColor",
]);

function findDependencyCycle(
  edges: ReadonlyMap<string, ReadonlySet<string>>,
): string[] | undefined {
  const done = new Set<string>();
  const path = new Map<string, number>();
  for (const start of edges.keys()) {
    if (done.has(start)) continue;
    const stack = [start];
    while (stack.length) {
      const task = stack.pop()!;
      if (done.has(task)) continue;
      if (path.has(task)) {
        path.delete(task);
        done.add(task);
        continue;
      }
      path.set(task, path.size);
      stack.push(task);
      for (const next of edges.get(task) ?? []) {
        const index = path.get(next);
        if (index !== undefined) return [...path.keys()].slice(index).concat(next);
        if (!done.has(next)) stack.push(next);
      }
    }
  }
  return undefined;
}

function formatPath(path: readonly string[]): string {
  return path.map((id) => `"${id}"`).join(" -> ");
}

/** The shortest path along `edges` from `start` back to `start`, or `undefined` when there is none. */
function findCycleThrough(
  edges: ReadonlyMap<string, ReadonlySet<string>>,
  start: string,
): string[] | undefined {
  const parent = new Map<string, string>();
  const queue = [start];
  for (let i = 0; i < queue.length; i += 1) {
    const task = queue[i]!;
    for (const next of edges.get(task) ?? []) {
      if (next === start) {
        const path = [task];
        while (path[0] !== start) path.unshift(parent.get(path[0]!)!);
        return [...path, start];
      }
      if (!parent.has(next)) {
        parent.set(next, task);
        queue.push(next);
      }
    }
  }
  return undefined;
}

/** A value as an error message names it: its type, or the literal when short. */
function describeValue(value: unknown): string {
  if (value === null) return "null";
  if (value === undefined) return "undefined";
  if (isTaskRef(value)) return `the reference to task "${value.taskId}"`;
  if (typeof value === "object") return Array.isArray(value) ? "an array" : "an object";
  return `the ${typeof value} ${typeof value === "string" ? JSON.stringify(value) : String(value)}`;
}

/**
 * A handler's own function name, or undefined when it has none.
 *
 * Where a defaulted task id comes from. `airflow-ts-pack` bundles with esbuild's
 * `keepNames`, so the name survives minification; a bundler that drops names
 * leaves the empty string, which is why the empty string is not an id.
 */
function readFunctionName(handler: unknown): string | undefined {
  if (typeof handler !== "function") return undefined;
  const { name } = handler as { name?: unknown };
  return typeof name === "string" && name.length > 0 ? name : undefined;
}

/** Checks a Dag's spec, and returns its checked params. */
function validateDagSpec(dagId: string, spec: DagSpec): Params {
  const value: unknown = spec;
  if (!isPlainRecord(value)) {
    throw new Error(`spec for Dag "${dagId}" must be an object`);
  }
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== "string" || !DAG_SPEC_KEYS.has(key)) {
      throw new Error(`Unknown option "${String(key)}" in the spec for Dag "${dagId}"`);
    }
  }
  rejectBlankQueue(value["queue"], `Dag "${dagId}"`);
  const params = checkParams(value["params"], `Dag "${dagId}"`);
  rejectRequiredParamsOnSchedule(dagId, value["schedule"], params);
  return params;
}

/**
 * Rejects a param with no default on a scheduled Dag, as Python's DAG does. Defaults are not checked
 * against their schemas. A null schedule never runs, so only it is exempt.
 */
function rejectRequiredParamsOnSchedule(dagId: string, schedule: unknown, params: Params): void {
  if (schedule === undefined || schedule === null) return;
  const required = Object.entries(params)
    .filter(([, param]) => "required" in param)
    .map(([name]) => `"${name}"`);
  if (required.length > 0) {
    throw new Error(
      `Dag "${dagId}" is not allowed to set a schedule, as ${required.join(", ")} ` +
        `${required.length === 1 ? "is a required param" : "are required params"} without a ` +
        `default value; give ${required.length === 1 ? "it" : "each"} a "value", or leave out the schedule`,
    );
  }
}

function rejectBlankQueue(queue: unknown, owner: string): void {
  if (typeof queue === "string" && queue.trim() === "") {
    throw new Error(`queue in the spec for ${owner} must not be blank`);
  }
}

// The Dag schema types trigger_rule and weight_rule as plain strings, so these mirror
// airflow/task/trigger_rule.py and weight_rule.py; dag.test.ts checks they still match.
const TRIGGER_RULE_VALUES = [
  "all_success",
  "all_failed",
  "all_done",
  "all_done_min_one_success",
  "all_done_setup_success",
  "one_success",
  "one_failed",
  "one_done",
  "none_failed",
  "none_skipped",
  "always",
  "none_failed_min_one_success",
  "all_skipped",
] as const;
/** A rule the scheduler uses to decide when a task runs, as its upstream tasks finish. */
export type TriggerRule = (typeof TRIGGER_RULE_VALUES)[number];
export const TRIGGER_RULES: ReadonlySet<string> = new Set(TRIGGER_RULE_VALUES);
export const isTriggerRule = (value: unknown): value is TriggerRule =>
  typeof value === "string" && TRIGGER_RULES.has(value);
const WEIGHT_RULE_VALUES = ["downstream", "upstream", "absolute"] as const;
/** How the scheduler computes a task's effective priority weight. */
export type WeightRule = (typeof WEIGHT_RULE_VALUES)[number];
export const WEIGHT_RULES: ReadonlySet<string> = new Set(WEIGHT_RULE_VALUES);
export const isWeightRule = (value: unknown): value is WeightRule =>
  typeof value === "string" && WEIGHT_RULES.has(value);

// Airflow accepts an unknown rule when the Dag is saved: a trigger rule then leaves the task
// never running and a weight rule fails every run of the Dag. A value that is not a string is
// left to the serializer, which rejects it.
function rejectUnknownRules(spec: Record<string, unknown>, owner: string): void {
  const triggerRule = spec["triggerRule"];
  if (typeof triggerRule === "string" && !TRIGGER_RULES.has(triggerRule)) {
    throw new Error(
      `triggerRule in the spec for ${owner} is ${JSON.stringify(triggerRule)}; ` +
        `use one of ${[...TRIGGER_RULES].join(", ")}`,
    );
  }
  const weightRule = spec["weightRule"];
  // Python also accepts a plugin's PriorityWeightStrategy import path; like the Go SDK, this does not.
  if (typeof weightRule === "string" && !WEIGHT_RULES.has(weightRule)) {
    throw new Error(
      `weightRule in the spec for ${owner} is ${JSON.stringify(weightRule)}; ` +
        `use one of ${[...WEIGHT_RULES].join(", ")}`,
    );
  }
}

/**
 * Internal: the task records of a Dag, for bundle lookups.
 *
 * Not re-exported from the package root, and the package `"exports"` map
 * blocks deep imports, so this is unreachable from outside the SDK.
 */
export function getDagTaskRecords(dag: Dag): ReadonlyMap<string, TaskRecord> {
  return taskRecordsOf(dag);
}

/** Internal: every loop of a Dag, keyed by the full ID of its group. */
export function getDagLoops(dag: Dag): ReadonlyMap<string, LoopRecord> {
  return loopsOf(dag);
}

/** Internal: the arguments of task `taskId` that read every iteration of a loop task, by name. */
export function getAllIterationsArgNames(dag: Dag, taskId: string): ReadonlySet<string> {
  const inputs = inputsOf(dag).get(taskId) ?? {};
  return new Set(
    Object.keys(inputs).filter((name) => allIterationReads.has(inputs[name] as object)),
  );
}

/**
 * Internal: the body task whose every iteration a reference returned by a loop's `all()` reads, or
 * `undefined` for any other reference.
 */
export function getAllIterationsRead(ref: TaskRef): TaskRef | MappedTaskRef | undefined {
  return allIterationReads.get(ref);
}

/** Internal: every task group of a Dag, keyed by full group ID. */
export function getDagTaskGroups(dag: Dag): ReadonlyMap<string, TaskGroupRecord> {
  return groupsOf(dag);
}

/** Internal: the order-only edges of a Dag, in the order they were drawn. */
export function getDagOrderEdges(dag: Dag): readonly OrderEdge[] {
  return orderEdgesOf(dag);
}

/** Internal: every label set on an order-only edge of a Dag, in the order it was set. */
export function getDagEdgeLabellings(dag: Dag): readonly EdgeLabelling[] {
  return labellingsOf(dag);
}

/** Internal: what each task of a Dag was called with, keyed by task ID.
 *  A task that has not been called is absent. */
export function getDagTaskInputs(dag: Dag): ReadonlyMap<string, RecordedInputs> {
  return inputsOf(dag);
}

/** Internal: how each mapped task of a Dag was called, keyed by task ID. */
export function getDagTaskMappings(dag: Dag): ReadonlyMap<string, MappingRecord> {
  return mappingsOf(dag);
}

/** Internal: the source file the Dag was constructed from, captured from
 *  `airflow-ts-pack`'s module-source tag. `undefined` when the constructor
 *  ran outside a packed bundle (e.g. a unit test that instantiates `Dag`
 *  directly), which the manifest omits rather than records as an empty path. */
export function getDagDefinedIn(dag: Dag): string | undefined {
  return definedInOf(dag);
}

/**
 * Internal: check that `dag` is fully laid out, then finalize it against further wiring.
 *
 * Idempotent, and never part of the public surface: a Dag is finished when its
 * module has finished loading, so there is nothing for an author to call.
 */
export function finalizeDag(dag: Dag): void {
  finalizeOf(dag);
}
