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

// The task-handler call surface: what a task handler sees while it runs.
//
// Everything the SDK supplies comes from a getter rather than a parameter, so
// nothing it injects shares a namespace with an author's arguments.

import { AsyncLocalStorage } from "node:async_hooks";

import type { JsonValue } from "./client-types.js";
import type { TaskClient } from "./client.js";
import type { LoopContext } from "./loop.js";

/** How a Dag run was created, as `DagRun.runType` names it. */
export type DagRunType =
  | "backfill"
  | "scheduled"
  | "manual"
  | "operator_triggered"
  | "asset_triggered"
  | "asset_materialization";

/** The Dag run that the current task instance belongs to. */
export interface DagRun<TConf = Readonly<Record<string, JsonValue>>> {
  /** Identifier of the Dag being run. */
  readonly dagId: string;
  /** Identifier of the Dag run. */
  readonly runId: string;
  /** Logical date of the Dag run, or `null` when the run has none. */
  readonly logicalDate: Date | null;
  /** Start of the Dag run data interval, or `null` when the run has none. */
  readonly dataIntervalStart: Date | null;
  /** End of the Dag run data interval, or `null` when the run has none. */
  readonly dataIntervalEnd: Date | null;
  /** Earliest time the Dag run can start, set even when the run has no logical date. */
  readonly runAfter: Date;
  /** How the Dag run was created, such as `"scheduled"` or `"manual"`. */
  readonly runType: DagRunType;
  /** `conf` of the Dag run, or `{}` when the run has none. */
  readonly conf: TConf;
}

/** Runtime metadata for the current task invocation. */
export interface TaskContext<TConf = Readonly<Record<string, JsonValue>>> {
  /** Identifier of the Dag containing this task. */
  readonly dagId: string;
  /** Task ID for this handler invocation, including any TaskGroup prefix. */
  readonly taskId: string;
  /** Dag run identifier for the current task attempt. */
  readonly runId: string;
  /** Airflow try number for the current task attempt. */
  readonly tryNumber: number;
  /** -1 for non-mapped tasks, 0..N-1 for mapped instances. */
  readonly mapIndex: number;
  /** The Dag run that this task instance belongs to. */
  readonly dagRun: DagRun<TConf>;
  /**
   * AbortSignal that fires when Airflow terminates the task subprocess
   * with SIGTERM or SIGINT, or when the task's `executionTimeout` passes.
   *
   * Pass this signal to `fetch()`, timers, or any other API that accepts an
   * abort signal for cooperative cancellation and cleanup. On a timeout its
   * `reason` is a {@link TaskTimeoutError}.
   */
  readonly signal: AbortSignal;
}

/**
 * The task ran past its `executionTimeout`.
 *
 * It is the `reason` of `getContext().signal` at the timeout, so work given
 * the signal rejects with it. The task then has until Airflow sends SIGTERM,
 * `killed_task_cleanup_time` after the timeout, to clean up before it fails,
 * and retries if it has retries.
 */
export class TaskTimeoutError extends Error {
  constructor(public readonly timeoutSeconds: number) {
    super(
      timeoutSeconds < 0
        ? `Task not run: its execution timeout is negative (${timeoutSeconds} seconds)`
        : `Task timed out after ${timeoutSeconds} seconds`,
    );
    this.name = "TaskTimeoutError";
  }
}

/** Internal: the task's `executionTimeout`, as the runtime enforces it. */
export interface TaskTiming {
  /** Whether the timeout passed while the task was running. */
  readonly timedOut: boolean;
  /**
   * Stop timing the task: what its work ends with from now on stands, even past the timeout. Throws
   * the reason of the task's signal when the timeout has already passed or Airflow stopped the task.
   */
  stopTiming(): void;
  /** Time the task again, against the deadline it had; at once a timeout when that has passed. */
  resumeTiming(): void;
}

/** What the runtime puts in scope for the duration of one handler call. */
export interface TaskScope {
  readonly ctx: TaskContext;
  readonly client: TaskClient;
  /** Reads the loop the task is in; absent for a task outside any loop. */
  readonly loop?: () => Promise<LoopContext>;
  /** The task's timeout; absent outside the runtime. */
  readonly timing?: TaskTiming;
}

// Keyed on a global symbol, as the serve latch is: two resolved copies of the
// package would otherwise hold one storage each, and a handler reaching for
// `getClient()` through the copy that is not running the task would find
// nothing in scope.
const SCOPE_STORAGE = Symbol.for("airflow.ts-sdk.task-scope");

function scopeStorage(): AsyncLocalStorage<TaskScope> {
  const holder = globalThis as Record<symbol, AsyncLocalStorage<TaskScope> | undefined>;
  return (holder[SCOPE_STORAGE] ??= new AsyncLocalStorage<TaskScope>());
}

/**
 * Internal: call `fn` with `scope` in place, as the runtime does per task.
 *
 * `AsyncLocalStorage` carries the store across every `await` and into every
 * promise created inside `fn`, so a handler's helpers see it without being
 * passed anything. Not re-exported from the package root: a handler reads the
 * scope, it does not install one.
 */
export function runInTaskScope<T>(scope: TaskScope, fn: () => T): T {
  return scopeStorage().run(scope, fn);
}

/** Internal: the timeout of the running task, or none outside a task or the runtime. */
export function getTaskTiming(): TaskTiming | undefined {
  return scopeStorage().getStore()?.timing;
}

type ScopeAccessor = "getContext" | "getClient" | "getLoop";

/** Internal: the scope of the running task, or a throw naming `accessor` outside one. */
export function getTaskScope(accessor: ScopeAccessor): TaskScope {
  const scope = scopeStorage().getStore();
  if (!scope) {
    throw new Error(
      `${accessor}() is only available inside a task handler. ` +
        "The scope is in place only for the duration of the handler call, so " +
        "this ran either at module top level or in work that outlived it.",
    );
  }
  return scope;
}

/**
 * Runtime metadata for the task currently running.
 *
 * ```ts
 * async function transform() {
 *   throw new Error(`task ${getContext().taskId} has nothing to transform`);
 * }
 * ```
 *
 * The generic `TConf` lets callers narrow `dagRun.conf` when the shape is known:
 *
 * ```ts
 * const { conf } = getContext<{ date: string }>().dagRun;
 * // conf is { date: string }
 * ```
 *
 * @throws when called outside a task handler.
 */
export function getContext<TConf = DagRun["conf"]>(): TaskContext<TConf> {
  return getTaskScope("getContext").ctx as TaskContext<TConf>;
}

/**
 * Client for reading and writing Airflow task-time data for the task currently
 * running.
 *
 * ```ts
 * async function transform() {
 *   const client = getClient();
 *   return await client.getXCom<number>({ taskId: "extract" });
 * }
 * ```
 *
 * Work that outlives the handler is the one gap. Async context propagates into
 * a promise created inside the handler, so one it never awaits still resolves,
 * but it runs after the task's terminal state has been reported and writes to
 * a finished task. Await everything a handler starts.
 *
 * @throws when called outside a task handler.
 */
export function getClient(): TaskClient {
  return getTaskScope("getClient").client;
}

/**
 * Function signature for a TypeScript task handler.
 *
 * `TArgs` describes what the Dag's call site passes. {@link getContext} and
 * {@link getClient} reach the runtime from inside the call, so neither is a
 * parameter.
 *
 * ```ts
 * interface TransformArgs {
 *   regionCode: string;
 *   threshold: number;
 * }
 *
 * async function transform({ regionCode, threshold }: TransformArgs) {
 *   // ...
 * }
 * ```
 *
 * A handler that takes no arguments declares no parameter.
 *
 * Non-`undefined` return values are automatically pushed to XCom under the
 * `"return_value"` key, matching Python `@task` behavior.
 */
export type TaskFunction<TArgs = void, TReturn = unknown> = (
  args: TArgs,
) => TReturn | Promise<TReturn>;
