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

import type { CommChannel } from "./comm-channel.js";
import type { LogChannel } from "./log-channel.js";
import type { TaskContext } from "../sdk/task.js";
import type { TaskClient, TaskStateStore } from "../sdk/client.js";
import type {
  ConnectionResult,
  GetXComOpts,
  JsonCompatible,
  JsonValue,
  SetXComOpts,
  TaskStateStoreSetOpts,
} from "../sdk/client-types.js";
import { NEVER_EXPIRE } from "../sdk/client-types.js";
import { ConnectionNotFoundError, VariableNotFoundError } from "../sdk/client.js";
import { holdsXComSequence, materializeXComSequences } from "./xcom-sequence.js";
import type {
  GetVariable,
  PutVariable,
  DeleteVariable,
  GetXCom,
  GetXComCount,
  GetXComSequenceItem,
  GetXComSequenceSlice,
  SetXCom,
  ResolveArgBindings,
  ArgBindingsResult,
  ArgBindingsFailed,
  GetConnection,
  SkipDownstreamTasks,
  TriggerDagRun,
  GetDagRunState,
  GetDag,
  SetRenderedMapIndex,
  ClearTaskStateStore,
  DeleteTaskStateStore,
  GetTaskStateStore,
  SetTaskStateStore,
  ConnectionResult as WireConnectionResult,
  CreateHITLDetailPayload,
} from "./protocol.js";

/**
 * What a supervisor "row is absent" error means for an operation.
 *
 * `"throw"` always throws (a swallowed error on a `void` call would read as
 * success); otherwise, the `ErrorType` codes that mean "absent" plus whether
 * a wrapped API server 404 also counts (see `isAbsent`).
 */
type AbsentRowPolicy = "throw" | { codes: readonly string[]; apiServer404: boolean };

/** The key a task's return value is stored under, as Python `@task` does. */
export const XCOM_RETURN_KEY = "return_value";

type XComTargetOpts = Pick<SetXComOpts, "key" | "dagId" | "runId" | "taskId" | "mapIndex">;

function resolveXComTarget(opts: XComTargetOpts, ctx: TaskContext) {
  // The supervisor never replies to a frame with a wrongly typed field, so the
  // task would hang instead of failing fast.
  const key = opts.key ?? XCOM_RETURN_KEY;
  assertKey(key, "XCom key");
  for (const [label, id] of [
    ["dagId", opts.dagId],
    ["taskId", opts.taskId],
    ["runId", opts.runId],
  ] as const) {
    if (id != null) assertKey(id, `XCom ${label}`);
  }
  assertMapIndex(opts.mapIndex);
  return {
    key,
    dag_id: opts.dagId ?? ctx.dagId,
    task_id: opts.taskId ?? ctx.taskId,
    run_id: opts.runId ?? ctx.runId,
  };
}

function isArgBindingsReply(
  body: Record<string, unknown> | null,
): body is Record<string, unknown> & (ArgBindingsResult | ArgBindingsFailed) {
  return body?.type === "ArgBindingsResult" || body?.type === "ArgBindingsFailed";
}

function isWireConnection(
  body: Record<string, unknown> | null,
): body is Record<string, unknown> & WireConnectionResult {
  return body !== null && typeof body.conn_id === "string" && typeof body.conn_type === "string";
}

function fromWireConnection(body: Record<string, unknown> | null): ConnectionResult {
  if (!isWireConnection(body)) {
    throw new Error("GetConnection: the supervisor answered without a conn_id and conn_type");
  }
  return {
    id: body.conn_id,
    type: body.conn_type,
    host: body.host ?? null,
    schema: body.schema ?? null,
    login: body.login ?? null,
    password: body.password ?? null,
    port: body.port ?? null,
    extra: body.extra ?? null,
  };
}

/** The outcome of an XCom pull, keeping an absent row distinct from a stored null. */
export interface XComEntry {
  readonly found: boolean;
  /** `null` both for a stored null and for an absent row. */
  readonly value: JsonValue;
}

const XCOM_ABSENT: XComEntry = { found: false, value: null };

/** Internal: which XCom an internal read is of, beyond what {@link GetXComOpts} names. */
export interface RuntimeXComOpts extends GetXComOpts {
  /**
   * Read the iteration before the running task's own, of a task in the same loop. Only the
   * runtime reads it, for a loop's previous result, so it is not a public {@link GetXComOpts} field.
   */
  readonly previousIteration?: boolean;
}

/** Internal: which task's values a sequence read is of, in the running task's Dag run. */
export interface XComSequenceOpts {
  readonly key: string;
  readonly taskId: string;
  readonly previousIteration?: boolean;
}

/**
 * A task's {@link TaskClient} plus the reads only the runtime itself makes.
 * Handlers are typed against `TaskClient`, so nothing added here is public API.
 */
export interface CoordinatorClient extends TaskClient {
  /**
   * Pull an XCom, reporting whether the row exists.
   *
   * {@link TaskClient.getXCom} answers `null` for an absent row and a stored
   * null alike. Argument binding needs them apart: an upstream that pushed no
   * output fails the task, while one that pushed null binds null.
   */
  getXComEntry(opts: RuntimeXComOpts): Promise<XComEntry>;

  /** How many values a sequence read of `opts` covers. */
  getXComCount(opts: XComSequenceOpts): Promise<number>;
  /** The value at `offset` of a sequence read, negative counting from the end. */
  getXComSequenceItem(opts: XComSequenceOpts & { readonly offset: number }): Promise<XComEntry>;
  /** The values from `start` to `stop` of a sequence read, as Python slices them. */
  getXComSequenceSlice(
    opts: XComSequenceOpts & { readonly start?: number; readonly stop?: number },
  ): Promise<JsonValue[]>;

  /**
   * Have the supervisor's Python sidecar resolve this mapped instance's arguments from `dag`, the
   * serialized Dag the Dag processor reads. Answers what the sidecar sent: the bindings, or how to
   * end the task when it could not resolve them.
   */
  resolveArgBindings(
    dag: ResolveArgBindings["dag"],
  ): Promise<ArgBindingsResult | ArgBindingsFailed>;

  /** Mark direct downstream tasks of the running task as skipped; none is a no-op. */
  skipDownstreamTasks(taskIds: readonly string[]): Promise<void>;

  /**
   * Trigger a Dag run. `"already_exists"` is the one refusal a trigger task
   * handles itself; any other error throws.
   */
  triggerDagRun(msg: Omit<TriggerDagRun, "type">): Promise<"triggered" | "already_exists">;
  /** The state of a Dag run, as `GetDagRunState` reports it. */
  getDagRunState(dagId: string, runId: string): Promise<string>;
  /** Whether a Dag is paused. */
  isDagPaused(dagId: string): Promise<boolean>;

  /**
   * Write the Human-in-the-loop request of a task instance. Writing it again replaces the
   * request and drops any response already given, so a resumed task must never call this.
   */
  createHITLDetail(msg: Omit<CreateHITLDetailPayload, "type">): Promise<void>;
}

const VARIABLE_ABSENT_POLICY: AbsentRowPolicy = {
  codes: ["VARIABLE_NOT_FOUND"],
  apiServer404: true,
};
const XCOM_ABSENT_POLICY: AbsentRowPolicy = { codes: ["XCOM_NOT_FOUND"], apiServer404: true };
const CONNECTION_ABSENT_POLICY: AbsentRowPolicy = {
  codes: ["CONNECTION_NOT_FOUND"],
  apiServer404: true,
};
const TASK_STATE_STORE_ABSENT_POLICY: AbsentRowPolicy = {
  codes: ["TASK_STORE_NOT_FOUND"],
  apiServer404: false,
};

// No limit of its own, as in the Go and Java runtimes: the supervisor bounds its sidecar's work and
// answers `ArgBindingsFailed` when that passes, and execution_timeout bounds the task.
const RESOLVE_ARG_BINDINGS_TIMEOUT_MS = Number.POSITIVE_INFINITY;

// A language SDK runtime cannot read Airflow config, so the coordinator passes
// `[state_store] default_retention_days` at launch
// (task-sdk/src/airflow/sdk/coordinators/_subprocess.py).
const RETENTION_DAYS_ENV_VAR = "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS";
const MS_PER_SECOND = 1000;
const SECONDS_PER_DAY = 24 * 60 * 60;

function assertKey(key: string, label: string): void {
  if (typeof key !== "string") {
    throw new TypeError(`${label} must be a string, got ${typeof key}`);
  }
  if (key === "") {
    throw new RangeError(`${label} must not be empty`);
  }
}

function assertMapIndex(mapIndex: number | null | undefined): void {
  if (mapIndex === undefined || mapIndex === null) return;
  if (typeof mapIndex !== "number") {
    throw new TypeError(`XCom mapIndex must be an integer or null, got ${typeof mapIndex}`);
  }
  if (!Number.isInteger(mapIndex)) {
    throw new RangeError(`XCom mapIndex must be an integer, got ${mapIndex}`);
  }
}

// Python's `datetime` (and the wire format it parses) cannot represent a year
// past 9999, and the supervisor silently drops a frame it cannot decode
// rather than replying with an error, so the task would hang instead of
// failing fast. Route both retention paths through this check.
function toExpiresAt(seconds: number): string {
  const at = new Date(Date.now() + seconds * MS_PER_SECOND);
  if (Number.isNaN(at.getTime()) || at.getUTCFullYear() > 9999) {
    throw new RangeError(
      `a retention that ends ${seconds}s from now overflows the wire timestamp; ` +
        "use NEVER_EXPIRE instead",
    );
  }
  return at.toISOString();
}

/** Resolve `retention` (or the deployment default) to a wire `expires_at`. */
function resolveExpiresAt(seconds: number | typeof NEVER_EXPIRE | undefined): string | null {
  if (seconds === undefined) {
    return resolveDefaultExpiresAt();
  }
  if (seconds === NEVER_EXPIRE) {
    return null;
  }
  if (!Number.isFinite(seconds) || seconds < 0) {
    throw new RangeError(`retention must be >= 0 or NEVER_EXPIRE, got ${String(seconds)}`);
  }
  return toExpiresAt(seconds);
}

// The coordinator always passes the setting, so an absent or malformed value is
// a misconfiguration and fails the write rather than silently retaining the key
// for a period nobody configured.
function resolveDefaultExpiresAt(): string | null {
  const raw = process.env[RETENTION_DAYS_ENV_VAR];
  if (raw === undefined) {
    throw new Error(
      `${RETENTION_DAYS_ENV_VAR} is not set, so the default retention is unknown. It carries ` +
        "[state_store] default_retention_days to the runtime; pass retention or " +
        "NEVER_EXPIRE to set the expiry explicitly.",
    );
  }
  const days = Number(raw);
  if (raw.trim() === "" || !Number.isInteger(days)) {
    throw new RangeError(`[state_store] default_retention_days must be a whole number, got ${raw}`);
  }
  if (days < 0) {
    throw new RangeError(
      `[state_store] default_retention_days must be >= 0, got ${raw}. Set to 0 to disable expiry.`,
    );
  }
  return days === 0 ? null : toExpiresAt(days * SECONDS_PER_DAY);
}

/** What Airflow told the runtime about the task a client acts for. */
export interface CoordinatorClientOptions {
  /**
   * Marks the XComs the task writes for itself as the Dag run's result. It comes from what Airflow
   * sent when it started the task, so it holds for a stub TaskHandler, which has no Dag of its own.
   */
  readonly returnsDagResult?: boolean;
}

export function createCoordinatorClient(
  comm: CommChannel,
  ctx: TaskContext,
  tiId: string,
  logs: LogChannel | null = null,
  { returnsDagResult = false }: CoordinatorClientOptions = {},
): CoordinatorClient {
  async function rpc<T>(
    op: string,
    expectedType: string | null,
    request: unknown,
    extract: (body: Record<string, unknown> | null) => T,
    absent: AbsentRowPolicy,
    allowedError?: string,
    timeoutMs?: number,
  ): Promise<T | null> {
    logs?.debug(`${op} request`);
    const frame = await comm.request(request, timeoutMs === undefined ? {} : { timeoutMs });
    const err = parseFrameError(frame);
    if (err) {
      if (err.code === allowedError) {
        logs?.debug(`${op} answered ${err.code}`);
        return null;
      }
      if (absent !== "throw" && isAbsent(err, absent)) {
        logs?.debug(`${op} not found`, { error: err.code });
        return null;
      }
      logs?.warning(`${op} failed`, { error: err.code });
      const detail = err.detail == null ? "" : ` ${JSON.stringify(err.detail)}`;
      throw new Error(`${op} failed: ${err.code}${detail}`);
    }
    const body = frame.body as Record<string, unknown> | null;
    if (expectedType !== null && body?.type !== expectedType) {
      logs?.error(`${op} unexpected response type`, {
        expected: expectedType,
        got: body?.type ?? null,
      });
      throw new Error(`${op}: unexpected response type ${JSON.stringify(body?.type)}`);
    }
    logs?.debug(`${op} ok`);
    return extract(body);
  }

  const taskStateStore: TaskStateStore = {
    async get<T = unknown>(key: string): Promise<T | null> {
      assertKey(key, "task state store key");
      const msg: GetTaskStateStore = { type: "GetTaskStateStore", ti_id: tiId, key };
      return rpc(
        "GetTaskStateStore",
        "TaskStateStoreResult",
        msg,
        (body) => body!.value as T,
        TASK_STATE_STORE_ABSENT_POLICY,
      );
    },

    async set<T>(
      key: string,
      value: NonNullable<JsonValue | JsonCompatible<T>>,
      opts: TaskStateStoreSetOpts = {},
    ): Promise<void> {
      assertKey(key, "task state store key");
      if (
        value === null ||
        value === undefined ||
        (typeof value === "number" && !Number.isFinite(value))
      ) {
        throw new TypeError("task state store value must not be null, NaN, or Infinity");
      }
      const msg: SetTaskStateStore = {
        type: "SetTaskStateStore",
        ti_id: tiId,
        key,
        value: value as JsonValue,
        expires_at: resolveExpiresAt(opts.retention),
      };
      await rpc("SetTaskStateStore", "OKResponse", msg, () => undefined, "throw");
    },

    async delete(key: string): Promise<void> {
      assertKey(key, "task state store key");
      const msg: DeleteTaskStateStore = { type: "DeleteTaskStateStore", ti_id: tiId, key };
      await rpc("DeleteTaskStateStore", "OKResponse", msg, () => undefined, "throw");
    },

    async clear(): Promise<void> {
      const msg: ClearTaskStateStore = { type: "ClearTaskStateStore", ti_id: tiId };
      await rpc("ClearTaskStateStore", "OKResponse", msg, () => undefined, "throw");
    },
  };

  const client: CoordinatorClient = {
    // ---- Variables ----

    async getVariable(key: string): Promise<string | null> {
      const msg: GetVariable = { type: "GetVariable", key };
      return rpc(
        "GetVariable",
        "VariableResult",
        msg,
        (body) => body!.value as string,
        VARIABLE_ABSENT_POLICY,
      );
    },

    async getVariableOrThrow(key: string): Promise<string> {
      const value = await client.getVariable(key);
      if (value == null) throw new VariableNotFoundError(key);
      return value;
    },

    async setVariable(key: string, value: string, description?: string | null): Promise<void> {
      // The supervisor can't decode a non-string value and never replies.
      if (typeof value !== "string") {
        throw new TypeError(
          `variable value must be a string, got ${value === null ? "null" : typeof value}`,
        );
      }
      // `description` is a required wire field the supervisor validates, so it
      // is always sent; null is what Python's `Variable.set` stores by default.
      const msg: PutVariable = {
        type: "PutVariable",
        key,
        value,
        description: description ?? null,
      };
      await rpc("PutVariable", null, msg, () => undefined, "throw");
    },

    async deleteVariable(key: string): Promise<void> {
      const msg: DeleteVariable = { type: "DeleteVariable", key };
      await rpc("DeleteVariable", "OKResponse", msg, () => undefined, "throw");
    },

    // ---- XCom ----

    async getXComEntry(opts: RuntimeXComOpts): Promise<XComEntry> {
      assertKey(opts.taskId, "XCom taskId"); // Required: getXCom has no default task.
      const msg: GetXCom = {
        type: "GetXCom",
        ...resolveXComTarget(opts, ctx),
        // A null map index is resolved by the server by how the task is defined.
        map_index: opts.mapIndex ?? null,
        include_prior_dates: opts.includePriorDates ?? false,
        // Only set when asked for, so every other read stays what it was on the wire.
        ...(opts.previousIteration && { previous_iteration: true }),
      };
      const entry = await rpc<XComEntry>(
        "GetXCom",
        "XComResult",
        msg,
        (body) => ({
          found: true,
          // A row storing null arrives as an XComResult carrying null, so the
          // result frame decides `found` rather than the value.
          value: (body!.value ?? null) as JsonValue,
        }),
        XCOM_ABSENT_POLICY,
      );
      // `rpc` answers null for the supervisor's XCOM_NOT_FOUND.
      return entry ?? XCOM_ABSENT;
    },

    async getXComCount(opts: XComSequenceOpts): Promise<number> {
      const msg: GetXComCount = {
        type: "GetXComCount",
        key: opts.key,
        dag_id: ctx.dagId,
        run_id: ctx.runId,
        task_id: opts.taskId,
        previous_iteration: opts.previousIteration ?? false,
      };
      const count = await rpc(
        "GetXComCount",
        "XComCountResponse",
        msg,
        (body) => body!.len as number,
        "throw",
      );
      return count!;
    },

    async getXComSequenceItem(opts: XComSequenceOpts & { readonly offset: number }) {
      const msg: GetXComSequenceItem = {
        type: "GetXComSequenceItem",
        key: opts.key,
        dag_id: ctx.dagId,
        run_id: ctx.runId,
        task_id: opts.taskId,
        offset: opts.offset,
        previous_iteration: opts.previousIteration ?? false,
      };
      const entry = await rpc<XComEntry>(
        "GetXComSequenceItem",
        "XComSequenceIndexResult",
        msg,
        (body) => ({ found: true, value: (body!.root ?? null) as JsonValue }),
        XCOM_ABSENT_POLICY,
      );
      return entry ?? XCOM_ABSENT;
    },

    async getXComSequenceSlice(
      opts: XComSequenceOpts & { readonly start?: number; readonly stop?: number },
    ): Promise<JsonValue[]> {
      const msg: GetXComSequenceSlice = {
        type: "GetXComSequenceSlice",
        key: opts.key,
        dag_id: ctx.dagId,
        run_id: ctx.runId,
        task_id: opts.taskId,
        start: opts.start ?? null,
        stop: opts.stop ?? null,
        step: null,
        previous_iteration: opts.previousIteration ?? false,
      };
      const values = await rpc(
        "GetXComSequenceSlice",
        "XComSequenceSliceResult",
        msg,
        (body) => (body!.root ?? []) as JsonValue[],
        "throw",
      );
      return values!;
    },

    async resolveArgBindings(
      dag: ResolveArgBindings["dag"],
    ): Promise<ArgBindingsResult | ArgBindingsFailed> {
      const msg: ResolveArgBindings = { type: "ResolveArgBindings", dag };
      const reply = await rpc(
        "ResolveArgBindings",
        null,
        msg,
        (body) => {
          if (!isArgBindingsReply(body)) {
            throw new Error(
              `ResolveArgBindings: unexpected response type ${JSON.stringify(body?.type)}`,
            );
          }
          return body;
        },
        "throw",
        undefined,
        RESOLVE_ARG_BINDINGS_TIMEOUT_MS,
      );
      return reply!;
    },

    async getXCom<T = unknown>(opts: GetXComOpts): Promise<T | null> {
      const { value } = await client.getXComEntry(opts);
      return (value as T) ?? null;
    },

    async setRenderedMapIndex(label: string): Promise<void> {
      // The API server refuses an empty label, and a non-string never gets a reply.
      assertKey(label, "rendered map index label");
      const msg: SetRenderedMapIndex = { type: "SetRenderedMapIndex", rendered_map_index: label };
      await rpc("SetRenderedMapIndex", null, msg, () => undefined, "throw");
    },

    async setXCom<T>(opts: SetXComOpts<T>): Promise<void> {
      const target = resolveXComTarget(opts, ctx);
      // A map index only names a row of the task that owns it, so another task or
      // run does not inherit it. `mapIndex` is nullable: an explicit null stays null.
      const targetsSelf =
        target.dag_id === ctx.dagId && target.task_id === ctx.taskId && target.run_id === ctx.runId;
      const mapIndex =
        opts.mapIndex === undefined ? (targetsSelf ? ctx.mapIndex : null) : opts.mapIndex;
      const msg: SetXCom = {
        type: "SetXCom",
        ...target,
        value: holdsXComSequence(opts.value)
          ? ((await materializeXComSequences(opts.value)) as JsonValue)
          : (opts.value as JsonValue),
        map_index: mapIndex === null || mapIndex < 0 ? null : mapIndex,
        ...(returnsDagResult && targetsSelf && { dag_result: true }),
      };
      await rpc("SetXCom", null, msg, () => undefined, "throw");
    },

    // ---- Control flow ----

    async skipDownstreamTasks(taskIds: readonly string[]): Promise<void> {
      if (taskIds.length === 0) return;
      const msg: SkipDownstreamTasks = { type: "SkipDownstreamTasks", tasks: [...taskIds] };
      await rpc("SkipDownstreamTasks", null, msg, () => undefined, "throw");
    },

    // ---- Dag runs ----

    async triggerDagRun(msg: Omit<TriggerDagRun, "type">) {
      const request: TriggerDagRun = { type: "TriggerDagRun", ...msg };
      const triggered = await rpc(
        "TriggerDagRun",
        null,
        request,
        () => "triggered" as const,
        "throw",
        "DAGRUN_ALREADY_EXISTS",
      );
      return triggered ?? "already_exists";
    },

    async getDagRunState(dagId: string, runId: string): Promise<string> {
      const msg: GetDagRunState = { type: "GetDagRunState", dag_id: dagId, run_id: runId };
      const state = await rpc(
        "GetDagRunState",
        "DagRunStateResult",
        msg,
        (body) => body!.state as string,
        "throw",
      );
      return state!;
    },

    async isDagPaused(dagId: string): Promise<boolean> {
      const msg: GetDag = { type: "GetDag", dag_id: dagId };
      const paused = await rpc(
        "GetDag",
        "DagResult",
        msg,
        (body) => body!.is_paused === true,
        "throw",
      );
      return paused!;
    },

    // ---- Task state store ----

    taskStateStore,
    // ---- Human-in-the-loop ----

    async createHITLDetail(msg: Omit<CreateHITLDetailPayload, "type">): Promise<void> {
      const request: CreateHITLDetailPayload = { type: "CreateHITLDetailPayload", ...msg };
      await rpc(
        "CreateHITLDetailPayload",
        "HITLDetailRequestResult",
        request,
        () => undefined,
        "throw",
      );
    },

    // ---- Connections ----

    async getConnection(connId: string): Promise<ConnectionResult | null> {
      const msg: GetConnection = { type: "GetConnection", conn_id: connId };
      return rpc(
        "GetConnection",
        "ConnectionResult",
        msg,
        (body) => fromWireConnection(body),
        CONNECTION_ABSENT_POLICY,
      );
    },

    async getConnectionOrThrow(connId: string): Promise<ConnectionResult> {
      const connection = await client.getConnection(connId);
      if (connection == null) throw new ConnectionNotFoundError(connId);
      return connection;
    },
  };
  return client;
}

// -------- Error handling (two functions) --------
//
// parseFrameError: extract a structured error from the frame (once).
// isAbsent: decide, per operation policy, if the error means "absent" (a
//           lookup returns null) or "failed" (throw).

interface FrameError {
  code: string;
  statusCode?: number;
  detail?: unknown;
}

/** Extract the error code, optional HTTP status, and detail from a response frame.
 *  Returns `null` for non-error frames. */
export function parseFrameError(frame: { body: unknown; error?: unknown }): FrameError | null {
  // Case 1: error field on the frame itself
  if (frame.error != null) {
    if (typeof frame.error === "string") return { code: frame.error };
    if (typeof frame.error === "object") {
      const e = frame.error as Record<string, unknown>;
      if (typeof e.error === "string") {
        const detail = e.detail as { status_code?: number } | undefined;
        return { code: e.error, statusCode: detail?.status_code, detail };
      }
    }
  }
  // Case 2: ErrorResponse in body
  const body = frame.body as Record<string, unknown> | null;
  if (body?.type === "ErrorResponse" && typeof body.error === "string") {
    const detail = body.detail as { status_code?: number } | undefined;
    return { code: body.error, statusCode: detail?.status_code, detail };
  }
  return null;
}

/** Is this error "absent" for `policy` (caller should get null, not a throw)?
 *  The supervisor wraps API server 404s as API_SERVER_ERROR with
 *  detail.status_code=404 (supervisor.py: WatchedSubprocess.handle_requests). */
function isAbsent(
  err: FrameError,
  policy: { codes: readonly string[]; apiServer404: boolean },
): boolean {
  if (policy.codes.includes(err.code)) return true;
  return policy.apiServer404 && err.code === "API_SERVER_ERROR" && err.statusCode === 404;
}
