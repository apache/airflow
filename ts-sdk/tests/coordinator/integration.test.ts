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

// Pure-Node integration test for the coordinator runtime.
//
// Stands up a minimal in-process "supervisor" (TCP server +
// length-prefixed msgpack frame codec) that mirrors what Airflow's
// real `BaseCoordinator._runtime_subprocess_entrypoint` does, then
// drives the runtime through task success, task failure, retry, abort signaling,
// task-time RPCs, missing handlers, and parse-mode responses.
//
// No Python, no Airflow install, but exercises the same wire format
// the real coordinator speaks.

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createServer, Socket as NetSocket, type Server, type Socket } from "node:net";
import { encode, decode } from "@msgpack/msgpack";
import {
  COORDINATOR_RESPONSE_TIMEOUT_MS,
  startCoordinator,
} from "../../src/coordinator/runtime.js";
import { CommChannel } from "../../src/coordinator/comm-channel.js";
import { Dag } from "../../src/sdk/dag.js";
import { triggerDagRun } from "../../src/sdk/trigger-dag-run.js";
import { approval, hitl } from "../../src/hitl/index.js";
import { Bundle } from "../../src/sdk/bundle.js";
import { withArgNames } from "../../src/sdk/arg-names.js";
import { TaskHandler } from "../../src/sdk/task-handler.js";
import { getClient, getContext, TaskTimeoutError } from "../../src/sdk/task.js";
import { FailTaskError, RetryDecision, RetryPolicy, RetryRule } from "../../src/sdk/retry.js";
import { getLoop, type LoopContext, type LoopDecision } from "../../src/sdk/loop.js";
import { untyped } from "../helpers/casts.js";
import type { XComSequence } from "../../src/sdk/xcom-sequence.js";
import { LazyXComSequence } from "../../src/coordinator/xcom-sequence.js";

/** The arguments `py_dag.bound`'s Python call site passes, as its handler
 *  spells them. Folding absorbs the snake_case on the wire. */
interface BoundTransformArgs {
  regionCode: string;
  threshold: number;
  dryRun: boolean;
}

// The bundle the runtime dispatches through. startCoordinator() is driven
// directly rather than through bundle.serve(), so these tests can supply mock
// socket addresses. Both authoring kinds are registered in one call, since the
// runtime dispatches through one lookup regardless of which put a task there.
//
// Rebuilt per test: dispatching reads the bundle, which finalizes every native
// Dag in it against further tasks, so one Dag cannot collect a task per test.
let testDag: Dag;
let otherDag: Dag;
let bundle: Bundle;

beforeEach(() => {
  testDag = new Dag("test_dag");
  otherDag = new Dag("other_dag");
  bundle = new Bundle(testDag, otherDag);
  // The retry defaults come from the environment: keep the host's out of the tests.
  vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRIES", undefined);
  vi.stubEnv("AIRFLOW__CORE__DEFAULT_TASK_RETRY_DELAY", undefined);
});

afterEach(() => {
  vi.unstubAllEnvs();
});

interface MockResult {
  firstResponse: { id: number; body: unknown; isResponse: boolean } | null;
  logRecords: Record<string, unknown>[];
  runtimeRequests: { type: string; body: Record<string, unknown> }[];
  /** Codes the runtime ended the process with, in place of `process.exit`. */
  exitCodes: number[];
}

/**
 * A failure the task's retry policy did not decide: the error goes to the task log only, and
 * `retry_reason` stays unset (core ADR-0021 decision 6).
 */
function expectFailureLogged(
  result: MockResult,
  type: "RetryTask" | "TaskState",
  error: string,
): void {
  const body = result.firstResponse!.body;
  expect(body).toMatchObject({ type });
  expect(body).not.toHaveProperty("retry_reason");
  expect(result.logRecords.some((r) => r["error"] === error)).toBe(true);
}

/** Callback used by `driveSupervisor` to answer runtime-initiated
 *  requests. Return `{ body, error? }` to reply with that arity-3
 *  frame, or `null` to ignore the request (the runtime will hang
 *  waiting for a response, which is only useful for negative tests). */
type Responder = (
  msgType: string,
  body: Record<string, unknown>,
) => { body: unknown; error?: unknown; delayMs?: number } | null;

function frameBytes(id: number, body: unknown, isResponse: boolean): Buffer {
  const arr = isResponse ? [id, body, null] : [id, body];
  const payload = Buffer.from(encode(arr));
  const header = Buffer.alloc(4);
  header.writeUInt32BE(payload.length, 0);
  return Buffer.concat([header, payload]);
}

function readFrames(buf: Buffer): {
  frames: { id: number; body: unknown; arity: number }[];
  rest: Buffer;
} {
  const out: { id: number; body: unknown; arity: number }[] = [];
  let rest: Buffer = buf;
  while (rest.length >= 4) {
    const len = rest.readUInt32BE(0);
    if (rest.length < 4 + len) break;
    const payload = rest.subarray(4, 4 + len);
    const arr = decode(Buffer.from(payload)) as unknown[];
    out.push({ id: arr[0] as number, body: arr[1], arity: arr.length });
    rest = Buffer.from(rest.subarray(4 + len));
  }
  return { frames: out, rest };
}

function makeStartupDetails(
  taskId: string,
  dagId = "test_dag",
  runId = "r1",
  tiContext: Record<string, unknown> = {},
): unknown {
  return {
    type: "StartupDetails",
    ti: {
      id: "ti-1",
      dag_version_id: "dag-version-1",
      task_id: taskId,
      dag_id: dagId,
      run_id: runId,
      try_number: 1,
      map_index: -1,
      hostname: "test-host",
      queue: "default",
    },
    dag_rel_path: "test.py",
    bundle_info: { name: "test", version: null },
    start_date: "2026-04-23T00:00:00Z",
    ti_context: {
      ...tiContext,
      dag_run: {
        dag_id: dagId,
        run_id: runId,
        run_after: "2026-04-23T00:00:00Z",
        run_type: "manual",
        ...(tiContext["dag_run"] as Record<string, unknown> | undefined),
      },
    },
    sentry_integration: "",
  };
}

async function listen(): Promise<{ server: Server; port: number }> {
  return new Promise((resolve) => {
    const server = createServer();
    server.listen(0, "127.0.0.1", () => {
      const port = (server.address() as { port: number }).port;
      resolve({ server, port });
    });
  });
}

async function acceptOne(server: Server): Promise<Socket> {
  return new Promise((resolve) => server.once("connection", resolve));
}

function xcomKey(body: Record<string, unknown>): string {
  return [body["dag_id"], body["run_id"], body["task_id"], body["key"]].join("|");
}

function isFrameWithBodyType(chunk: unknown, type: string): boolean {
  if (!Buffer.isBuffer(chunk)) return false;
  try {
    return readFrames(chunk).frames.some((f) => {
      const body = f.body as Record<string, unknown> | null;
      return body?.["type"] === type;
    });
  } catch {
    return false;
  }
}

/** The bodies of the runtime's requests of one type, in the order it sent them. */
function requestsOf(result: MockResult, type: string): Record<string, unknown>[] {
  return result.runtimeRequests.filter((r) => r.type === type).map((r) => r.body);
}

async function driveSupervisor(initialFrame: unknown, responder?: Responder): Promise<MockResult> {
  const comm = await listen();
  const logs = await listen();

  const commAccept = acceptOne(comm.server);
  const logsAccept = acceptOne(logs.server);

  const exitCodes: number[] = [];
  const runtimeDone = startCoordinator(bundle, {
    commAddr: `127.0.0.1:${comm.port}`,
    logsAddr: `127.0.0.1:${logs.port}`,
    argv: [],
    exitProcess: (code): never => {
      exitCodes.push(code);
      throw new Error(`exit ${code}`);
    },
  }).catch((err: unknown) => {
    // The stubbed exit, which ends the run as the real one ends the process.
    if (exitCodes.length === 0) throw err;
  });

  const [commSock, logsSock] = await Promise.all([commAccept, logsAccept]);

  // Send the kickoff frame as a _ResponseFrame (arity 3), matching what
  // Airflow's `_send_startup_details` actually emits on the wire.
  commSock.write(frameBytes(0, initialFrame, true));

  let firstResponse: MockResult["firstResponse"] = null;
  const runtimeRequests: MockResult["runtimeRequests"] = [];
  const logChunks: Buffer[] = [];
  let commBuf: Buffer = Buffer.from(new Uint8Array(0));

  commSock.on("data", (chunk: Buffer) => {
    commBuf = Buffer.from(Buffer.concat([commBuf, chunk]));
    const taken = readFrames(commBuf);
    commBuf = taken.rest;
    for (const f of taken.frames) {
      if (f.arity === 2) {
        // Runtime-initiated request (mid-task RPC). Forward to the
        // responder; reply on the same id with an arity-3 frame.
        const body = (f.body ?? {}) as Record<string, unknown>;
        const msgType = String(body["type"] ?? "");
        runtimeRequests.push({ type: msgType, body });
        const reply = responder?.(msgType, body) ??
          // Default: ack any request with an empty body so the
          // runtime never hangs on auto-generated RPCs (e.g. the
          // return_value XCom push).
          { body: null };
        const send = () => commSock.write(frameBytes(f.id, reply.body, true));
        if (reply.delayMs === undefined) send();
        else setTimeout(send, reply.delayMs);
        continue;
      }
      // Arity-3: a response from the runtime. The terminal frame
      // (SucceedTask / TaskState) lands here.
      if (firstResponse === null) {
        firstResponse = { id: f.id, body: f.body, isResponse: true };
      }
    }
  });
  logsSock.on("data", (chunk: Buffer) => logChunks.push(chunk));

  // Wait for the runtime to finish AND for both sockets to deliver their
  // final bytes (FIN signals that all preceding frames and log lines are
  // flushed), so assertions on either never race the last write.
  const commSocketEnded = new Promise<void>((resolve) => commSock.on("end", () => resolve()));
  const logsSocketEnded = new Promise<void>((resolve) => logsSock.on("end", () => resolve()));
  await Promise.all([runtimeDone, commSocketEnded, logsSocketEnded]);

  comm.server.close();
  logs.server.close();

  const lines = Buffer.concat(logChunks).toString("utf8").split("\n").filter(Boolean);
  const logRecords = lines.map((l) => JSON.parse(l) as Record<string, unknown>);

  return { firstResponse, logRecords, runtimeRequests, exitCodes };
}

describe("coordinator runtime integration", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("closes the log socket when the comm connection fails during startup", async () => {
    const logs = await listen();
    const comm = await listen();

    const logsSockPromise = acceptOne(logs.server);
    const commSockPromise = acceptOne(comm.server);
    const runtimeDone = startCoordinator(bundle, {
      commAddr: `127.0.0.1:${comm.port}`,
      logsAddr: `127.0.0.1:${logs.port}`,
      argv: [],
    });
    const [logsSock, commSock] = await Promise.all([logsSockPromise, commSockPromise]);
    const logsSockEnded = new Promise<void>((resolve) => logsSock.on("end", () => resolve()));
    logsSock.resume();

    commSock.write(Buffer.from([0, 0, 0, 1, 0x2a]));
    await expect(runtimeDone).rejects.toThrow(/array frame/);
    await logsSockEnded;
    commSock.destroy();
    logs.server.close();
    comm.server.close();
  });

  it("dispatches StartupDetails to a registered handler and emits SucceedTask", async () => {
    let observedCtx: unknown = null;
    testDag.task("say_hello", async () => {
      observedCtx = getContext();
      return "ok";
    });

    const result = await driveSupervisor(makeStartupDetails("say_hello"));

    expect(result.firstResponse).not.toBeNull();
    expect(result.firstResponse!.body).toMatchObject({
      type: "SucceedTask",
      task_outlets: [],
      outlet_events: [],
    });
    expect(observedCtx).toMatchObject({
      taskId: "say_hello",
      dagId: "test_dag",
      runId: "r1",
      tryNumber: 1,
      mapIndex: -1,
      dagRun: {
        dagId: "test_dag",
        runId: "r1",
        logicalDate: null,
        dataIntervalStart: null,
        dataIntervalEnd: null,
        runAfter: new Date("2026-04-23T00:00:00Z"),
        runType: "manual",
        conf: {},
      },
    });
    expect(result.logRecords.some((r) => r["event"] === "[ts-sdk.runtime] Task succeeded")).toBe(
      true,
    );

    // Logger names should be hierarchical (`ts-sdk.<subsystem>`) so the
    // Python supervisor's ConsoleRenderer prints them as a distinct
    // `[name]` column, not hardcoded to "task" (which collides with
    // user task logs).
    const loggers = new Set(result.logRecords.map((r) => r["logger"]));
    expect(loggers.has("ts-sdk.runtime")).toBe(true);
    for (const l of loggers) {
      expect(l).toMatch(/^ts-sdk(\.|$)/);
    }
  });

  it("hands a handler the Dag run conf", async () => {
    let observedConf: unknown = null;
    testDag.task("read_conf", async () => {
      observedConf = getContext<{ date: string; regions: string[] }>().dagRun.conf;
    });

    const conf = { date: "2026-01-01", regions: ["eu", "us"] };
    const result = await driveSupervisor(
      makeStartupDetails("read_conf", "test_dag", "r1", { dag_run: { conf } }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedConf).toEqual(conf);
  });

  it("hands a handler the Dag run's runAfter and runType", async () => {
    let observedCtx: unknown = null;
    testDag.task("read_run_after", async () => {
      observedCtx = getContext();
    });

    const result = await driveSupervisor(
      makeStartupDetails("read_run_after", "test_dag", "r1", {
        dag_run: { run_after: "2026-01-02T03:04:05Z", run_type: "scheduled" },
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({
      dagRun: { runAfter: new Date("2026-01-02T03:04:05Z"), runType: "scheduled" },
    });
  });

  it("hands a handler an empty conf when the Dag run has none", async () => {
    let observedConf: unknown = undefined;
    testDag.task("read_null_conf", async () => {
      observedConf = getContext().dagRun.conf;
    });

    const result = await driveSupervisor(
      makeStartupDetails("read_null_conf", "test_dag", "r1", { dag_run: { conf: null } }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedConf).toEqual({});
  });

  it("hands a handler the Dag run dates", async () => {
    let observedCtx: unknown = null;
    testDag.task("read_dates", async () => {
      observedCtx = getContext();
    });

    const result = await driveSupervisor(
      makeStartupDetails("read_dates", "test_dag", "r1", {
        dag_run: {
          logical_date: "2026-01-02T00:00:00Z",
          data_interval_start: "2026-01-01T00:00:00Z",
          data_interval_end: "2026-01-02T00:00:00Z",
        },
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({
      dagRun: {
        logicalDate: new Date("2026-01-02T00:00:00Z"),
        dataIntervalStart: new Date("2026-01-01T00:00:00Z"),
        dataIntervalEnd: new Date("2026-01-02T00:00:00Z"),
      },
    });
  });

  it("logs and drops a Dag run date it cannot parse", async () => {
    let observedCtx: unknown = null;
    testDag.task("read_bad_date", async () => {
      observedCtx = getContext();
    });

    const result = await driveSupervisor(
      makeStartupDetails("read_bad_date", "test_dag", "r1", {
        dag_run: { logical_date: "not-a-date" },
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({ dagRun: { logicalDate: null } });
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Ignoring unparsable date-time in run context" &&
          r["value"] === "not-a-date",
      ),
    ).toBe(true);
  });

  it("times out when the terminal task response cannot be written", async () => {
    vi.useFakeTimers();
    const originalWrite = NetSocket.prototype.write;
    let stalledTerminalWrite: (() => void) | null = null;

    vi.spyOn(NetSocket.prototype, "write").mockImplementation(function (
      this: NetSocket,
      ...args: Parameters<NetSocket["write"]>
    ): boolean {
      if (isFrameWithBodyType(args[0], "SucceedTask")) {
        stalledTerminalWrite?.();
        return true;
      }
      return Reflect.apply(originalWrite, this, args) as boolean;
    });

    const comm = await listen();
    const logs = await listen();
    const commAccept = acceptOne(comm.server);
    const logsAccept = acceptOne(logs.server);

    testDag.task("terminal_timeout", async () => undefined);
    const runtimeDone = startCoordinator(bundle, {
      commAddr: `127.0.0.1:${comm.port}`,
      logsAddr: `127.0.0.1:${logs.port}`,
      argv: [],
    });
    const assertion = expect(runtimeDone).rejects.toThrow(
      `Timed out sending response after ${COORDINATOR_RESPONSE_TIMEOUT_MS} ms`,
    );

    const [commSock, logsSock] = await Promise.all([commAccept, logsAccept]);
    logsSock.resume();
    try {
      const stalled = new Promise<void>((resolve) => {
        stalledTerminalWrite = resolve;
      });
      commSock.write(frameBytes(0, makeStartupDetails("terminal_timeout"), true));
      await stalled;
      await vi.advanceTimersByTimeAsync(COORDINATOR_RESPONSE_TIMEOUT_MS);

      await assertion;
    } finally {
      commSock.destroy();
      logsSock.destroy();
      comm.server.close();
      logs.server.close();
    }
  });

  it("returns TaskState=failed when the handler throws", async () => {
    testDag.task("boom", async () => {
      throw new Error("boom");
    });

    const result = await driveSupervisor(makeStartupDetails("boom"));

    expect(result.firstResponse!.body).toMatchObject({
      type: "TaskState",
      state: "failed",
    });
  });

  it("returns RetryTask when the handler throws and Airflow says the failure is retryable", async () => {
    testDag.task("boom_retry", async () => {
      throw new Error("boom");
    });

    const result = await driveSupervisor(
      makeStartupDetails("boom_retry", "test_dag", "r1", {
        should_retry: true,
        max_tries: 3,
      }),
    );

    expectFailureLogged(result, "RetryTask", "boom");
  });

  it.each([
    [undefined, "undefined"],
    [null, "null"],
    ["disk full", "disk full"],
    [{ message: "quota exceeded", code: 429 }, "quota exceeded"],
    [{ message: 429 }, "[object Object]"],
  ])("returns RetryTask when the handler throws %s", async (thrown, reason) => {
    testDag.task("throws_non_error", async () => {
      throw thrown;
    });

    const result = await driveSupervisor(
      makeStartupDetails("throws_non_error", "test_dag", "r1", { should_retry: true }),
    );

    expectFailureLogged(result, "RetryTask", reason);
  });

  it("dispatches to a task handler registered for a Python-owned Dag", async () => {
    // The mixed-language path: no Dag object exists for `py_dag` on this side,
    // only a handler bound to its dag_id and task_id.
    let observedCtx: unknown = null;
    bundle.register(
      new TaskHandler("py_dag", "transform", async () => {
        observedCtx = getContext();
        return "transformed";
      }),
    );

    const result = await driveSupervisor(makeStartupDetails("transform", "py_dag"));

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedCtx).toMatchObject({ dagId: "py_dag", taskId: "transform" });
    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs[0]!.body).toMatchObject({
      key: "return_value",
      value: "transformed",
      dag_id: "py_dag",
      task_id: "transform",
    });
  });

  it("keeps two Dags' same-named tasks apart when dispatching", async () => {
    // Registration keys on the pair, and so must dispatch: the runtime is
    // handed dag_id and task_id together and must not answer from the wrong one.
    bundle.register(
      new TaskHandler("pair_dag_a", "shared", async () => "from a"),
      new TaskHandler("pair_dag_b", "shared", async () => "from b"),
    );

    for (const [dagId, expected] of [
      ["pair_dag_a", "from a"],
      ["pair_dag_b", "from b"],
    ]) {
      const result = await driveSupervisor(makeStartupDetails("shared", dagId));
      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests.find((r) => r.type === "SetXCom")!.body).toMatchObject({
        value: expected,
        dag_id: dagId,
      });
    }
  });

  it("hands a handler the arguments its Dag's call bound", async () => {
    // End of the folding path through the real wire format: the Python call
    // site's names arrive snake_case and the handler destructures camelCase.
    let observed: unknown = null;
    bundle.register(
      new TaskHandler(
        "py_dag",
        "bound",
        async ({ regionCode, threshold, dryRun }: BoundTransformArgs) => {
          observed = { regionCode, threshold, dryRun };
          return observed;
        },
      ),
    );

    const result = await driveSupervisor(
      makeStartupDetails("bound", "py_dag", "r1", {
        arg_bindings: [
          { name: "region_code", kind: "literal", value: "uk" },
          { name: "threshold", kind: "literal", value: 0.75 },
          { name: "dry_run", kind: "literal", value: false, from_default: true },
        ],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toEqual({ regionCode: "uk", threshold: 0.75, dryRun: false });
  });

  it("resolves an upstream output its Dag's call passed, before the handler runs", async () => {
    // `summarize(make_totals(), "uk")` on the Python side: the runtime pulls
    // the upstream's return_value itself rather than the handler doing it.
    let observed: unknown = null;
    bundle.register(
      new TaskHandler(
        "py_dag",
        "upstream_bound",
        async ({ totals, regionCode }: { totals: { orders: number }; regionCode: string }) => {
          observed = { totals, regionCode };
          return observed;
        },
      ),
    );

    const responder: Responder = (msgType, body) => {
      if (msgType === "GetXCom") {
        return {
          body: { type: "XComResult", key: body["key"], value: { orders: 12 } },
        };
      }
      if (msgType === "SetXCom") return { body: null };
      return null;
    };

    const result = await driveSupervisor(
      makeStartupDetails("upstream_bound", "py_dag", "r1", {
        arg_bindings: [
          { name: "totals", kind: "xcom", task_id: "make_totals" },
          { name: "region_code", kind: "literal", value: "uk" },
        ],
      }),
      responder,
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toEqual({ totals: { orders: 12 }, regionCode: "uk" });
    // Pulled under the same key Python `@task` pushes a return value to, and
    // for the upstream the binding named rather than the running task.
    expect(result.runtimeRequests.find((r) => r.type === "GetXCom")!.body).toMatchObject({
      key: "return_value",
      task_id: "make_totals",
      dag_id: "py_dag",
    });
  });

  it("fails the task when an upstream it was called with pushed no output", async () => {
    // An unbound argument reaches the handler as `undefined` and corrupts its
    // output, so this stops the task instead, before it ran.
    let ran = false;
    bundle.register(
      new TaskHandler("py_dag", "missing_upstream", async () => {
        ran = true;
        return "should not run";
      }),
    );

    const responder: Responder = (msgType) =>
      msgType === "GetXCom" ? { body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } } : null;

    const result = await driveSupervisor(
      makeStartupDetails("missing_upstream", "py_dag", "r1", {
        arg_bindings: [{ name: "totals", kind: "xcom", task_id: "make_totals" }],
      }),
      responder,
    );

    expect(ran).toBe(false);
    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Cannot bind this task's call arguments" &&
          String(r["error"]).includes("pushed no return_value XCom"),
      ),
    ).toBe(true);
  });

  it("honours a handler's explicit renames over folding", async () => {
    // `withArgNames` travels with the handler, so the dispatch site reads it
    // back off the function the bundle holds.
    let observed: unknown = null;
    bundle.register(
      new TaskHandler(
        "py_dag",
        "renamed",
        withArgNames(
          { label: "run_label" },
          async ({ label, regionCode }: { label: string; regionCode: string }) => {
            observed = { label, regionCode };
            return observed;
          },
        ),
      ),
    );

    const result = await driveSupervisor(
      makeStartupDetails("renamed", "py_dag", "r1", {
        arg_bindings: [
          { name: "run_label", kind: "literal", value: "nightly" },
          { name: "region_code", kind: "literal", value: "uk" },
        ],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    // `label` came from the map, `regionCode` folded as usual.
    expect(observed).toEqual({ label: "nightly", regionCode: "uk" });
  });

  it("fails the task when two of its bound names fold alike", async () => {
    // Reported before the handler runs, so nothing it might have written to
    // XCom is at stake.
    bundle.register(new TaskHandler("py_dag", "ambiguous", async () => "never runs"));

    const result = await driveSupervisor(
      makeStartupDetails("ambiguous", "py_dag", "r1", {
        arg_bindings: [
          { name: "region_code", kind: "literal", value: "uk" },
          { name: "regionCode", kind: "literal", value: "de" },
        ],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Cannot bind this task's call arguments" &&
          String(r["error"]).includes('both fold to "regioncode"'),
      ),
    ).toBe(true);
  });

  it("names what a failing task's call bound", async () => {
    // A handler that destructured an argument under a name nothing folds to
    // gets no error of its own, so the failure report carries the names.
    bundle.register(
      new TaskHandler("py_dag", "misnamed", async () => {
        throw new Error("cannot proceed");
      }),
    );

    const result = await driveSupervisor(
      makeStartupDetails("misnamed", "py_dag", "r1", {
        arg_bindings: [{ name: "region_code", kind: "literal", value: "uk" }],
      }),
    );

    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Task failed" &&
          JSON.stringify(r["bound_args"]) === JSON.stringify(["region_code"]),
      ),
    ).toBe(true);
  });

  it("aborts the context signal on SIGTERM and reports a thrown task error", async () => {
    let sawAbort = false;
    testDag.task("aborted_then_failed", async () => {
      process.emit("SIGTERM");
      sawAbort = getContext().signal.aborted;
      throw new Error("interrupted");
    });

    const result = await driveSupervisor(makeStartupDetails("aborted_then_failed"));

    expect(sawAbort).toBe(true);
    expect(result.firstResponse!.body).toMatchObject({
      type: "TaskState",
      state: "failed",
    });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
  });

  it("returns RetryTask with the thrown error when a task fails after SIGTERM", async () => {
    let sawAbort = false;
    testDag.task("aborted_then_failed_retry", async () => {
      process.emit("SIGTERM");
      sawAbort = getContext().signal.aborted;
      throw new Error("interrupted");
    });

    const result = await driveSupervisor(
      makeStartupDetails("aborted_then_failed_retry", "test_dag", "r1", {
        should_retry: true,
        max_tries: 3,
      }),
    );

    expect(sawAbort).toBe(true);
    expectFailureLogged(result, "RetryTask", "interrupted");
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
  });

  it("does not discard a completed task result after SIGTERM", async () => {
    let sawAbort = false;
    testDag.task("completed_after_sigterm", async () => {
      process.emit("SIGTERM");
      sawAbort = getContext().signal.aborted;
      return "completed";
    });

    const result = await driveSupervisor(makeStartupDetails("completed_after_sigterm"));

    expect(sawAbort).toBe(true);
    expect(result.firstResponse!.body).toMatchObject({
      type: "SucceedTask",
      task_outlets: [],
      outlet_events: [],
    });

    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs).toHaveLength(1);
    expect(setXComReqs[0]!.body).toMatchObject({
      key: "return_value",
      value: "completed",
    });
  });

  it("returns TaskState=removed when no handler is registered", async () => {
    const result = await driveSupervisor(makeStartupDetails("missing_task"));

    expect(result.firstResponse!.body).toMatchObject({
      type: "TaskState",
      state: "removed",
    });
  });

  it("exposes a client that round-trips GetVariable / SetXCom / GetXCom", async () => {
    const xcomStore = new Map<string, unknown>();
    let observedGreeting: string | null = "<unset>";

    testDag.task("say_hello_client", async () => {
      // The coordinator-mode handler MUST be able to reach a client.
      const ctx = getContext();
      const client = getClient();

      observedGreeting = await client.getVariable("e6_greeting");
      await client.setXCom({
        key: "echo",
        value: `node says: ${observedGreeting}`,
        dagId: ctx.dagId,
        taskId: ctx.taskId,
        runId: ctx.runId,
      });
      const back = await client.getXCom({
        key: "echo",
        dagId: ctx.dagId,
        taskId: ctx.taskId,
        runId: ctx.runId,
      });
      if (back !== `node says: ${observedGreeting}`) {
        throw new Error(`xcom round-trip mismatch: ${back}`);
      }
    });

    const responder: Responder = (msgType, body) => {
      if (msgType === "GetVariable") {
        return {
          body: {
            type: "VariableResult",
            key: body["key"],
            value: "hello from airflow",
          },
        };
      }
      if (msgType === "SetXCom") {
        const k = xcomKey(body);
        xcomStore.set(k, body["value"]);
        // Supervisor sends an empty arity-3 frame on success.
        return { body: null };
      }
      if (msgType === "GetXCom") {
        const k = xcomKey(body);
        const value = xcomStore.get(k) ?? null;
        return {
          body: { type: "XComResult", key: body["key"], value },
        };
      }
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("say_hello_client"), responder);

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observedGreeting).toBe("hello from airflow");

    const requestTypes = result.runtimeRequests.map((r) => r.type);
    expect(requestTypes).toEqual(["GetVariable", "SetXCom", "GetXCom"]);

    const setReq = result.runtimeRequests.find((r) => r.type === "SetXCom")!.body;
    expect(setReq).toMatchObject({
      key: "echo",
      value: "node says: hello from airflow",
      dag_id: "test_dag",
      task_id: "say_hello_client",
      run_id: "r1",
    });
  });

  it("binds GetTaskStateStore's ti_id to the startup TaskInstance id, not the dag version id", async () => {
    let observed: unknown = "<unset>";
    testDag.task("state_store_client", async () => {
      observed = await getClient().taskStateStore.get("k");
    });

    const responder: Responder = (msgType) => {
      if (msgType === "GetTaskStateStore") {
        return { body: { type: "TaskStateStoreResult", value: 1 } };
      }
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("state_store_client"), responder);

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toBe(1);

    const getReq = result.runtimeRequests.find((r) => r.type === "GetTaskStateStore")!.body;
    expect(getReq).toMatchObject({ ti_id: "ti-1", key: "k" });
    expect(getReq["ti_id"]).not.toBe("dag-version-1");
  });

  it("returns null from getVariable when the supervisor signals NOT_FOUND", async () => {
    let observed: string | null = "<unset>";
    testDag.task("missing_variable", async () => {
      observed = await getClient().getVariable("missing_key");
    });

    const responder: Responder = (msgType) => {
      if (msgType === "GetVariable") {
        return {
          body: {
            type: "ErrorResponse",
            error: "VARIABLE_NOT_FOUND",
            detail: { key: "missing_key" },
          },
        };
      }
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("missing_variable"), responder);
    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(observed).toBeNull();
  });

  it("looks up handlers by exact Dag and task id", async () => {
    let calledFirstDag = false;
    let calledSecondDag = false;
    testDag.task("shared_task", async () => {
      calledFirstDag = true;
    });
    otherDag.task("shared_task", async () => {
      calledSecondDag = true;
    });

    await driveSupervisor(makeStartupDetails("shared_task"));

    expect(calledFirstDag).toBe(true);
    expect(calledSecondDag).toBe(false);
  });

  describe("DagFileParseRequest", () => {
    const parseRequest = {
      type: "DagFileParseRequest",
      file: "/dags/test.mjs",
      bundle_path: "/dags",
    };

    async function parse(): Promise<Record<string, unknown>> {
      const result = await driveSupervisor(parseRequest);
      return result.firstResponse!.body as Record<string, unknown>;
    }

    it("answers with the Dags the bundle declared in TypeScript", async () => {
      testDag.task("extract", async () => undefined);
      otherDag.task("stage", async () => undefined);

      const body = await parse();

      expect(body.type).toBe("DagFileParsingResult");
      expect(body.fileloc).toBe("/dags/test.mjs");
      const dags = body.serialized_dags as { data: Record<string, unknown> }[];
      expect(dags.map((entry) => (entry.data.dag as Record<string, unknown>).dag_id)).toEqual([
        "test_dag",
        "other_dag",
      ]);
      expect(dags[0]!.data.__version).toBe(3);
      expect((dags[0]!.data.dag as Record<string, unknown>).relative_fileloc).toBe("test.mjs");
      expect(body.import_errors).toBeUndefined();
    });

    it("runs no handler body while parsing", async () => {
      let ran = false;
      testDag.task("extract", async () => {
        ran = true;
      });
      otherDag.task("stage", async () => undefined);

      await parse();

      expect(ran).toBe(false);
    });

    it("answers with nothing when the bundle only binds handlers to Python Dags", async () => {
      // A Python Dag's graph belongs to the Python file that declares it, so a
      // bundle of task handlers has no Dag of its own to serialize.
      bundle = new Bundle(new TaskHandler("py_dag", "transform", async () => undefined));

      const body = await parse();

      expect(body.serialized_dags).toEqual([]);
      expect(body.import_errors).toBeUndefined();
    });

    it("reports a Dag that fails when read as an import error rather than failing the parse", async () => {
      const extracted = testDag.task("extract", async () => undefined);
      testDag.switch(async () => extracted, undefined, { taskId: "pick" });
      otherDag.task("stage", async () => undefined);

      const body = await parse();

      const dags = body.serialized_dags as { data: Record<string, unknown> }[];
      expect(dags.map((entry) => (entry.data.dag as Record<string, unknown>).dag_id)).toEqual([
        "other_dag",
      ]);
      // Keyed by the bundle-relative path, which is how Airflow ties the row
      // to the file it came from.
      expect(body.import_errors).toEqual({
        "test.mjs": expect.stringContaining('Branch "pick" of Dag "test_dag" has no cases'),
      });
    });

    it("merges several failing Dags into the one row Airflow keeps per file", async () => {
      testDag.task("extract", async () => undefined);
      for (const dagId of ["broken_a", "broken_b"]) {
        const broken = new Dag(dagId, { schedule: "" });
        broken.task("t", async () => undefined);
        bundle.register(broken);
      }

      const body = await parse();

      const errors = body.import_errors as Record<string, string>;
      expect(Object.keys(errors)).toEqual(["test.mjs"]);
      expect(errors["test.mjs"]).toContain('Dag "broken_a"');
      expect(errors["test.mjs"]).toContain('Dag "broken_b"');
    });

    it("keeps the Dags it can serialize when one of them cannot be", async () => {
      testDag.task("extract", async () => undefined);
      // An empty schedule is rejected by the serializer, and only that Dag is
      // lost: the rest of the bundle still parses.
      const broken = new Dag("broken_dag", { schedule: "" });
      broken.task("t", async () => undefined);
      bundle.register(broken);

      const body = await parse();

      const dags = body.serialized_dags as { data: Record<string, unknown> }[];
      expect(dags.map((entry) => (entry.data.dag as Record<string, unknown>).dag_id)).toEqual([
        "test_dag",
        "other_dag",
      ]);
      // One row per file, so the failing Dag is named in the message rather
      // than appended to the key.
      expect(body.import_errors).toEqual({
        "test.mjs": expect.stringContaining(
          'Dag "broken_dag": schedule for Dag "broken_dag" is empty',
        ),
      });
    });
  });

  it("auto-pushes return_value XCom when handler returns a value", async () => {
    testDag.task("pusher", async () => "my-result");

    const responder: Responder = (msgType, _body) => {
      if (msgType === "SetXCom") return { body: null };
      return null;
    };

    const result = await driveSupervisor(makeStartupDetails("pusher"), responder);

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });

    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs).toHaveLength(1);
    expect(setXComReqs[0]!.body).toMatchObject({
      key: "return_value",
      value: "my-result",
    });
  });

  it("does NOT push return_value XCom when handler returns undefined", async () => {
    testDag.task("void_task", async () => {
      // no return value
    });

    const result = await driveSupervisor(makeStartupDetails("void_task"));

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });

    const setXComReqs = result.runtimeRequests.filter((r) => r.type === "SetXCom");
    expect(setXComReqs).toHaveLength(0);
  });

  it("fails the task without pushing when the handler returns a value JSON cannot carry", async () => {
    testDag.task("dated", async () => ({ fetchedAt: new Date(0) }));

    const result = await driveSupervisor(makeStartupDetails("dated"));

    expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    expect(result.runtimeRequests.filter((r) => r.type === "SetXCom")).toHaveLength(0);
    expect(
      result.logRecords.some(
        (r) =>
          r["event"] === "[ts-sdk.runtime] Task failed" &&
          String(r["error"]).includes(
            "SetXCom request holds a Date at value.fetchedAt, which JSON cannot carry",
          ),
      ),
    ).toBe(true);
  });

  it("does NOT push return_value XCom when the task sets doXcomPush to false", async () => {
    testDag.task("quiet", async () => "my-result", undefined, { doXcomPush: false });

    const result = await driveSupervisor(makeStartupDetails("quiet"));

    expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    expect(requestsOf(result, "SetXCom")).toEqual([]);
  });

  describe("triggerDagRun", () => {
    const DAG_STATE_TRIGGER = "airflow.providers.standard.triggers.external_task.DagStateTrigger";
    const OK = { body: { type: "OKResponse", ok: true } };

    function replies(queued: Record<string, { body: unknown }[]>): Responder {
      return (msgType) => queued[msgType]?.shift() ?? { body: null };
    }

    afterEach(() => {
      vi.unstubAllEnvs();
    });

    it("triggers the run, pushes the link and run id, and succeeds", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", conf: { source: "ts" }, note: "from ts" }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests.map((r) => r.type)).toEqual([
        "SetXCom",
        "TriggerDagRun",
        "SetXCom",
      ]);
      const [sent] = requestsOf(result, "TriggerDagRun");
      const runId = sent!["run_id"] as string;
      expect(runId).toMatch(/^manual__\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?\+00:00$/);
      expect(new Date(sent!["logical_date"] as string).getTime()).toBe(
        new Date(runId.slice("manual__".length)).getTime(),
      );
      expect(sent).toMatchObject({
        dag_id: "downstream",
        conf: { source: "ts" },
        reset_dag_run: false,
        note: "from ts",
        run_after: null,
      });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({
          key: "_link_TriggerDagRunLink",
          value: `/dags/downstream/runs/${runId}`,
          task_id: "trigger",
        }),
        expect.objectContaining({ key: "trigger_run_id", value: runId, task_id: "trigger" }),
      ]);
    });

    it("gives two runs triggered in the same millisecond their own run id and logical date", async () => {
      testDag.task(triggerDagRun({ dagId: "downstream" }), undefined, { taskId: "trigger" });
      vi.useFakeTimers({ toFake: ["Date"], now: new Date("2026-01-01T00:00:00.500Z") });
      const now = vi.spyOn(performance, "now");
      const sent: Record<string, unknown>[] = [];
      try {
        for (const elapsed of [1000.125, 1000.375]) {
          now.mockReturnValue(elapsed);
          const result = await driveSupervisor(
            makeStartupDetails("trigger"),
            replies({ TriggerDagRun: [OK] }),
          );
          sent.push(...requestsOf(result, "TriggerDagRun"));
        }
      } finally {
        now.mockRestore();
        vi.useRealTimers();
      }

      expect(sent).toHaveLength(2);
      expect(sent[0]!["run_id"]).not.toBe(sent[1]!["run_id"]);
      expect(sent[0]!["logical_date"]).not.toBe(sent[1]!["logical_date"]);
      expect(sent.map((msg) => `manual__${msg["logical_date"]}`)).toEqual(
        sent.map((msg) => msg["run_id"]),
      );
    });

    it("builds the link on AIRFLOW__API__BASE_URL when the environment sets it", async () => {
      vi.stubEnv("AIRFLOW__API__BASE_URL", "https://airflow.example.com/sub/");
      testDag.task(triggerDagRun({ dagId: "downstream", runId: "given" }), undefined, {
        taskId: "trigger",
      });

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      expect(requestsOf(result, "TriggerDagRun")[0]).toMatchObject({ run_id: "given" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        value: "https://airflow.example.com/sub/dags/downstream/runs/given",
      });
    });

    it.each([
      [true, "skipped"],
      [false, "failed"],
    ])(
      "with skipWhenAlreadyExists=%s, ends %s when the run exists, retries or not",
      async (skip, state) => {
        testDag.task(
          triggerDagRun({ dagId: "downstream", skipWhenAlreadyExists: skip }),
          undefined,
          {
            taskId: "trigger",
          },
        );

        const result = await driveSupervisor(
          makeStartupDetails("trigger", "test_dag", "r1", { should_retry: true }),
          replies({
            TriggerDagRun: [{ body: { type: "ErrorResponse", error: "DAGRUN_ALREADY_EXISTS" } }],
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state });
        expect(requestsOf(result, "SetXCom").map((b) => b["key"])).toEqual([
          "_link_TriggerDagRunLink",
        ]);
      },
    );

    it("fails like any task error when the trigger request itself fails", async () => {
      testDag.task(triggerDagRun({ dagId: "missing" }), undefined, { taskId: "trigger" });
      const detail = {
        status_code: 404,
        message: "Server returned error",
        detail: {
          detail: {
            reason: "not_found",
            message: "Dag with dag_id: 'missing' not found",
          },
        },
      };

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", { should_retry: true }),
        replies({
          TriggerDagRun: [{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR", detail } }],
        }),
      );

      expectFailureLogged(
        result,
        "RetryTask",
        `TriggerDagRun failed: API_SERVER_ERROR ${JSON.stringify(detail)}`,
      );
    });

    it("refuses to trigger a paused Dag when failWhenDagIsPaused is set", async () => {
      testDag.task(triggerDagRun({ dagId: "downstream", failWhenDagIsPaused: true }), undefined, {
        taskId: "trigger",
      });

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({
          GetDag: [{ body: { type: "DagResult", dag_id: "downstream", is_paused: true } }],
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(requestsOf(result, "GetDag")).toEqual([{ type: "GetDag", dag_id: "downstream" }]);
      expect(requestsOf(result, "TriggerDagRun")).toEqual([]);
    });

    it("polls the run's state until it reaches an allowed state", async () => {
      testDag.task(
        triggerDagRun({
          dagId: "downstream",
          waitForCompletion: true,
          deferrable: false,
          pokeInterval: 0,
        }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({
          TriggerDagRun: [OK],
          GetDagRunState: [
            { body: { type: "DagRunStateResult", state: "queued" } },
            { body: { type: "DagRunStateResult", state: "running" } },
            { body: { type: "DagRunStateResult", state: "success" } },
          ],
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      const runId = requestsOf(result, "TriggerDagRun")[0]!["run_id"];
      expect(requestsOf(result, "GetDagRunState")).toEqual(
        Array(3).fill({ type: "GetDagRunState", dag_id: "downstream", run_id: runId }),
      );
    });

    it("fails, with retries honoured, when the polled run reaches a failed state", async () => {
      testDag.task(
        triggerDagRun({
          dagId: "downstream",
          waitForCompletion: true,
          deferrable: false,
          pokeInterval: 0,
        }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", { should_retry: true }),
        replies({
          TriggerDagRun: [OK],
          GetDagRunState: [{ body: { type: "DagRunStateResult", state: "failed" } }],
        }),
      );

      expectFailureLogged(result, "RetryTask", "downstream failed with failed state failed");
    });

    it("defers to DagStateTrigger with the kwargs Python's serializer writes", async () => {
      testDag.task(
        triggerDagRun({
          dagId: "downstream",
          waitForCompletion: true,
          deferrable: true,
          pokeInterval: 5,
          allowedStates: ["success"],
          failedStates: ["failed", "queued"],
        }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      const runId = requestsOf(result, "TriggerDagRun")[0]!["run_id"];
      expect(result.firstResponse!.body).toEqual({
        type: "DeferTask",
        state: "deferred",
        classpath: DAG_STATE_TRIGGER,
        trigger_kwargs: {
          dag_id: "downstream",
          states: ["success", "failed", "queued"],
          poll_interval: 5,
          run_ids: [runId],
          execution_dates: null,
        },
        trigger_timeout: null,
        queue: null,
        next_method: "execute_complete",
        next_kwargs: {},
      });
      expect(requestsOf(result, "GetDagRunState")).toEqual([]);
    });

    it.each([
      ["False", null],
      ["True", "default"],
    ])(
      "with AIRFLOW__TRIGGERER__QUEUES_ENABLED=%s, hands the trigger the queue %s",
      async (enabled, queue) => {
        vi.stubEnv("AIRFLOW__TRIGGERER__QUEUES_ENABLED", enabled);
        testDag.task(
          triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
          undefined,
          { taskId: "trigger" },
        );

        const result = await driveSupervisor(
          makeStartupDetails("trigger"),
          replies({ TriggerDagRun: [OK] }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "DeferTask", queue });
      },
    );

    it("ignores deferrable without waitForCompletion, as Python does", async () => {
      testDag.task(triggerDagRun({ dagId: "downstream", deferrable: true }), undefined, {
        taskId: "trigger",
      });

      const result = await driveSupervisor(
        makeStartupDetails("trigger"),
        replies({ TriggerDagRun: [OK] }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
    });

    function resumedWith(state: string, runId = "manual__2026-09-29T12:00:00+00:00") {
      return {
        next_method: "execute_complete",
        next_kwargs: {
          event: {
            __classname__: "builtins.tuple",
            __version__: 1,
            __data__: [
              DAG_STATE_TRIGGER,
              {
                dag_id: "downstream",
                states: ["success", "failed"],
                poll_interval: 60,
                run_ids: [runId],
                execution_dates: null,
                [runId]: state,
              },
            ],
          },
        },
      };
    }

    it("succeeds on resume when the triggered run finished in an allowed state", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", resumedWith("success")),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("fails on resume when the triggered run finished in a failed state", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", resumedWith("failed")),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("fails on resume when the event cannot be read", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: { event: "garbage" },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("fails on resume through __fail__, when the trigger failed or timed out", async () => {
      testDag.task(
        triggerDagRun({ dagId: "downstream", waitForCompletion: true, deferrable: true }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          should_retry: true,
          next_method: "__fail__",
          next_kwargs: { error: "Trigger timeout", traceback: ["Traceback", "TimeoutError"] },
        }),
      );

      expectFailureLogged(result, "RetryTask", "Trigger timeout");
      expect(
        result.logRecords.some((r) =>
          String(r["event"]).includes("Task could not be resumed:\nTraceback"),
        ),
      ).toBe(true);
    });
  });
  describe("human-in-the-loop", () => {
    const CREATED = { body: { type: "HITLDetailRequestResult", ti_id: "ti-1" } };
    // What `handle_event_submit` stores: what the task parked with, plus the response as `event`,
    // with `responded_at` in serde's datetime encoding.
    const RESPONDED_AT = {
      __classname__: "pendulum.datetime.DateTime",
      __version__: 2,
      __data__: {
        timestamp: 1791462615.123456,
        tz: {
          __classname__: "builtins.tuple",
          __version__: 1,
          __data__: ["UTC", "pendulum.tz.timezone.Timezone", 1, true],
        },
      },
    };

    function parkedWith(taskId: string, tiContext: Record<string, unknown> = {}) {
      return driveSupervisor(
        makeStartupDetails(taskId, "test_dag", "r1", tiContext),
        (msgType, body) => {
          if (msgType === "CreateHITLDetailPayload") return CREATED;
          if (msgType === "GetXCom") {
            return { body: { type: "XComResult", key: body["key"], value: { version: "1.4" } } };
          }
          return null;
        },
      );
    }

    /** The task parks with empty `next_kwargs`, so a resume carries only the response. */
    function resumedWith(taskId: string, event: unknown, tiContext: Record<string, unknown> = {}) {
      return driveSupervisor(
        makeStartupDetails(taskId, "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: { event },
          ...tiContext,
        }),
      );
    }

    function answer(
      chosen: string[],
      user: unknown = { id: "1", name: "Ada" },
      paramsInput: Record<string, unknown> = {},
    ) {
      return {
        chosen_options: chosen,
        params_input: paramsInput,
        responded_at: RESPONDED_AT,
        responded_by_user: user,
        timedout: user === null,
      };
    }

    function requestTypes(result: MockResult) {
      return result.runtimeRequests.map((r) => r.type);
    }

    it("writes the request with rendered text and parks in awaiting_input", async () => {
      const build = async () => ({ version: "1.4" });
      testDag.task(
        "sign_off",
        approval({
          subject: ({ report }: { report: { version: string } }) => `Ship ${report.version}?`,
          body: async ({ report }: { report: { version: string } }) => `**${report.version}**`,
          assignedUsers: [{ id: "ada", name: "Ada" }],
          responseTimeout: 3600,
        }),
        { report: testDag.task("build", build) },
      );

      const result = await parkedWith("sign_off", {
        arg_bindings: [{ name: "report", kind: "xcom", task_id: "build" }],
      });

      const [created] = requestsOf(result, "CreateHITLDetailPayload");
      expect(created).toEqual({
        type: "CreateHITLDetailPayload",
        ti_id: "ti-1",
        options: ["Approve", "Reject"],
        subject: "Ship 1.4?",
        body: "**1.4**",
        defaults: null,
        multiple: false,
        params: {},
        assigned_users: [{ id: "ada", name: "Ada" }],
      });
      expect(result.firstResponse!.body).toEqual({
        type: "AwaitInputTask",
        state: "awaiting_input",
        timeout: "PT3600S",
        next_method: "execute_complete",
        next_kwargs: {},
      });
      expect(result.logRecords.filter((r) => r.level === "warning")).toEqual([]);
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("sends its defaults and multiple, with no body and no timeout as null", async () => {
      testDag.task(
        "choose",
        hitl({
          subject: "Pick",
          options: ["us", "eu"],
          defaults: ["us", "eu"],
          multiple: true,
        }),
      );

      const result = await parkedWith("choose");

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        body: null,
        defaults: ["us", "eu"],
        multiple: true,
      });
      expect(result.firstResponse!.body).toMatchObject({ type: "AwaitInputTask", timeout: null });
    });

    it("writes its params as Param.serialize does, with the source always task", async () => {
      testDag.task(
        "choose",
        hitl({
          subject: "Pick",
          options: ["go"],
          params: {
            region: {
              value: "us",
              description: "Where to ship",
              schema: { type: "string", enum: ["us", "eu"] },
            },
            retries: { value: 3 },
          },
        }),
      );

      const result = await parkedWith("choose");

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        params: {
          region: {
            value: "us",
            description: "Where to ship",
            schema: { type: "string", enum: ["us", "eu"] },
            source: "task",
          },
          retries: { value: 3, description: null, schema: {}, source: "task" },
        },
      });
    });

    it("renders the subject and the body with the renames of both", async () => {
      testDag.task(
        "choose",
        hitl({
          subject: withArgNames(
            { version: "release_version" },
            ({ version }: { version: string }) => `Ship ${version}?`,
          ),
          body: withArgNames(
            { notes: "release_notes" },
            ({ notes }: { notes: string }) => `Notes: ${notes}`,
          ),
          options: ["go"],
        }),
        { version: "1.4", notes: "Faster" },
      );

      const result = await parkedWith("choose", {
        arg_bindings: [
          { name: "release_version", kind: "literal", value: "1.4" },
          { name: "release_notes", kind: "literal", value: "Faster" },
        ],
      });

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        subject: "Ship 1.4?",
        body: "Notes: Faster",
      });
    });

    it.each<[string, () => unknown, string]>([
      [
        "throws",
        () => {
          throw new Error("no report");
        },
        "no report",
      ],
      [
        "returns an empty string",
        () => "",
        'The subject of task "sign_off" has to be a non-empty string',
      ],
      ["returns a number", () => 7, 'The subject of task "sign_off" has to be a non-empty string'],
    ])(
      "fails without writing the request when its subject function %s",
      async (_label, subject, reason) => {
        testDag.task("sign_off", approval({ subject: subject as () => string }));

        const result = await parkedWith("sign_off", { should_retry: true });

        expect(requestsOf(result, "CreateHITLDetailPayload")).toEqual([]);
        expectFailureLogged(result, "RetryTask", reason);
      },
    );

    it("fails without writing the request when its body function returns a number", async () => {
      testDag.task(
        "sign_off",
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        approval({ subject: "Ship?", body: () => 7 }),
      );

      const result = await parkedWith("sign_off", { should_retry: true });

      expect(requestsOf(result, "CreateHITLDetailPayload")).toEqual([]);
      expectFailureLogged(
        result,
        "RetryTask",
        'The body of task "sign_off" has to be a string or null',
      );
    });

    it("resumes with the response without writing the request again", async () => {
      let rendered = 0;
      testDag.task(
        "choose",
        hitl({
          subject: () => `Pick ${++rendered}`,
          options: ["us", "eu", "apac"],
          multiple: true,
        }),
      );
      const parked = await parkedWith("choose");
      const { next_kwargs } = parked.firstResponse!.body as {
        next_kwargs: Record<string, unknown>;
      };

      const result = await driveSupervisor(
        makeStartupDetails("choose", "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: { ...next_kwargs, event: answer(["eu", "apac"]) },
        }),
      );

      expect(rendered).toBe(1);
      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom"]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        key: "return_value",
        task_id: "choose",
        value: {
          chosenOptions: ["eu", "apac"],
          paramsInput: {},
          respondedAt: "2026-10-08T12:30:15.123Z",
          respondedByUser: { id: "1", name: "Ada" },
          timedout: false,
        },
      });
    });

    it.each([
      ["an approval answered Approve", approval({ subject: "Go?" }), "Approve"],
      [
        "a generic choice answered Reject",
        hitl({ subject: "?", options: ["Approve", "Reject"] }),
        "Reject",
      ],
    ])("skips nothing for %s and pushes the response", async (_label, operator, chosen) => {
      testDag.task("decide", operator).before(testDag.task("publish", async () => {}));

      const result = await resumedWith("decide", answer([chosen]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom"]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ key: "return_value" });
    });

    it.each([
      ["Reject", "SkipDownstreamTasks"],
      ["Approve", "SetXCom"],
    ])(
      "keeps an answer of %s read in time, though its %s is answered past the timeout",
      async (chosen, slowRequest) => {
        const decide = testDag.task("decide", approval({ subject: "Go?" }));
        decide.before(testDag.task("publish", async () => {}));

        const result = await driveSupervisor(
          makeStartupDetails("decide", "test_dag", "r1", {
            next_method: "execute_complete",
            next_kwargs: { event: answer([chosen]) },
            // Reachable through [core] default_task_execution_timeout.
            execution_timeout: 0.1,
            should_retry: true,
          }),
          (msgType) => (msgType === slowRequest ? { body: null, delayMs: 250 } : null),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestTypes(result)).toContain(slowRequest);
      },
    );

    it("reads the arguments of its text before its timeout starts", async () => {
      const build = async () => ({ version: "1.4" });
      testDag.task(
        "sign_off",
        approval({
          subject: ({ build }: { build: { version: string } }) => `Ship ${build.version}?`,
        }),
        { build: testDag.task(build) },
      );

      const result = await driveSupervisor(
        makeStartupDetails("sign_off", "test_dag", "r1", {
          arg_bindings: [{ name: "build", kind: "xcom", task_id: "build" }],
          execution_timeout: 0.1,
          should_retry: true,
        }),
        (msgType, body) =>
          msgType === "GetXCom"
            ? {
                body: { type: "XComResult", key: body["key"], value: { version: "1.4" } },
                delayMs: 250,
              }
            : msgType === "CreateHITLDetailPayload"
              ? CREATED
              : null,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "AwaitInputTask" });
      expect(requestTypes(result).slice(0, 2)).toEqual(["GetXCom", "SetExecutionTimeout"]);
    });

    it("on Reject skips the tasks directly downstream and, as SkipMixin does, pushes no response", async () => {
      const decide = testDag.task("decide", approval({ subject: "Go?" }));
      const publish = testDag.task("publish", async () => {});
      decide.before(publish);
      publish.before(testDag.task("announce", async () => {}));

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom", "SkipDownstreamTasks"]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        key: "skipmixin_key",
        value: { skipped: ["publish"] },
      });
      expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({ tasks: ["publish"] });
    });

    it("on Reject skips a task group directly downstream by its first tasks", async () => {
      const decide = testDag.task("decide", approval({ subject: "Go?" }));
      const stage = testDag.taskGroup("stage");
      const publish = stage.task("publish", async () => {});
      publish.before(stage.task("announce", async () => {}));
      decide.before(stage);

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({
        tasks: ["stage.publish"],
      });
    });

    it("on Reject with ignoreDownstreamTriggerRules skips every task downstream", async () => {
      const decide = testDag.task(
        "decide",
        approval({ subject: "Go?", ignoreDownstreamTriggerRules: true }),
      );
      const publish = testDag.task("publish", async () => {});
      decide.before(publish);
      publish.before(testDag.task("announce", async () => {}));

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestTypes(result)).toEqual(["SetXCom", "SkipDownstreamTasks"]);
      expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({
        tasks: ["announce", "publish"],
      });
    });

    it.each([false, true])(
      "on Reject with ignoreDownstreamTriggerRules %s skips no teardown, as Python does",
      async (ignoreDownstreamTriggerRules) => {
        const created = testDag.setup("create", async () => {});
        const decide = testDag.task(
          "decide",
          approval({ subject: "Go?", ignoreDownstreamTriggerRules }),
        );
        const work = testDag.task("work", async () => {});
        created.before(decide);
        decide.before(work);
        const cleanup = testDag.teardown("cleanup", async () => {});
        cleanup.after(created, decide, work);
        cleanup.before(testDag.task("report", async () => {}));

        const result = await resumedWith("decide", answer(["Reject"]));

        const skipped = ignoreDownstreamTriggerRules ? ["report", "work"] : ["work"];
        expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
          key: "skipmixin_key",
          value: { skipped },
        });
        expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({ tasks: skipped });
      },
    );

    it("on Reject skips no teardown in a task group", async () => {
      const decide = testDag.task("decide", approval({ subject: "Go?" }));
      const tidy = testDag.taskGroup("tidy");
      const created = tidy.setup("create", async () => {});
      const work = tidy.task("work", async () => {});
      const cleanup = tidy.teardown("cleanup", async () => {});
      created.before(work);
      cleanup.after(created, work);
      decide.before(work, cleanup);

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(requestsOf(result, "SkipDownstreamTasks")[0]).toMatchObject({ tasks: ["tidy.work"] });
    });

    it("on Reject with nothing downstream pushes the response", async () => {
      testDag.task("decide", approval({ subject: "Go?" }));

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({
          key: "return_value",
          value: expect.objectContaining({ chosenOptions: ["Reject"] }),
        }),
      ]);
    });

    it("marks the response as the Dag result when Airflow says the task is one", async () => {
      testDag.task("decide", approval({ subject: "Go?" }), undefined, { returnsDagResult: true });

      const result = await resumedWith("decide", answer(["Approve"]), { returns_dag_result: true });

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({ key: "return_value", dag_result: true }),
      ]);
    });

    it("pushes no response when the task sets doXcomPush to false", async () => {
      testDag.task("decide", approval({ subject: "Go?" }), undefined, { doXcomPush: false });

      const result = await resumedWith("decide", answer(["Approve"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("on Reject fails with failOnReject, before pushing anything", async () => {
      testDag.task("decide", approval({ subject: "Go?", failOnReject: true }));

      const result = await resumedWith("decide", answer(["Reject"]));

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("succeeds with the defaults applied on timeout", async () => {
      testDag.task(
        "decide",
        approval({ subject: "Go?", defaults: "Approve", responseTimeout: 60 }),
      );

      const result = await resumedWith("decide", answer(["Approve"], null));

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        value: { respondedByUser: null, timedout: true },
      });
    });

    it.each([
      ["retries", true, "RetryTask"],
      ["fails", false, "TaskState"],
    ] as const)(
      "%s when the timeout passes without defaults",
      async (_label, shouldRetry, type) => {
        testDag.task("decide", approval({ subject: "Go?", responseTimeout: 60 }));

        const result = await resumedWith(
          "decide",
          { error: "no response", error_type: "timeout" },
          { should_retry: shouldRetry },
        );

        expectFailureLogged(result, type, "Response timed out: no response");
      },
    );

    it("fails with Airflow's own reason when the resume error is not a timeout", async () => {
      testDag.task("decide", approval({ subject: "Go?" }));

      const result = await resumedWith(
        "decide",
        { error: "boom", error_type: "unknown" },
        { should_retry: true },
      );

      expectFailureLogged(result, "RetryTask", "boom");
    });

    it.each<[string, Record<string, unknown>]>([
      ["an option it never offered", { event: answer(["Maybe"]) }],
      ["an unreadable response time", { event: { ...answer(["Approve"]), responded_at: "soon" } }],
      ["an unreadable responder", { event: answer(["Approve"], { id: 1 }) }],
      ["no event", {}],
    ])("fails on resume with %s", async (_label, nextKwargs) => {
      testDag.task("decide", approval({ subject: "Go?" }));

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          next_method: "execute_complete",
          next_kwargs: nextKwargs,
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
    });

    describe("params input", () => {
      const withParams = () =>
        hitl({
          subject: "Pick",
          options: ["go"],
          params: { region: { value: "us" }, retries: { value: 3 } },
        });

      it("is pushed with the response when it answers every param", async () => {
        testDag.task("choose", withParams());

        const result = await resumedWith(
          "choose",
          answer(["go"], undefined, { region: "eu", retries: 5 }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
          key: "return_value",
          value: { chosenOptions: ["go"], paramsInput: { region: "eu", retries: 5 } },
        });
      });

      it.each<[string, Record<string, unknown>]>([
        ["only the timeout defaults", { region: "us", retries: 3 }],
        ["no answers when the form was not filled in", {}],
      ])("is accepted with %s", async (_label, paramsInput) => {
        testDag.task("choose", withParams());

        const result = await resumedWith("choose", answer(["go"], undefined, paramsInput));

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      });

      it("is not checked for a task that declares no params", async () => {
        testDag.task("choose", hitl({ subject: "Pick", options: ["go"] }));

        const result = await resumedWith("choose", answer(["go"], undefined, { region: "eu" }));

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
          value: { paramsInput: { region: "eu" } },
        });
      });

      it.each<[string, Record<string, unknown>, string]>([
        ["a param the task never declared", { region: "eu", other: 1 }, "region,other"],
        ["only some of the params", { region: "eu" }, "region"],
        ["other names than the params", { zone: "eu", retries: 5 }, "zone,retries"],
      ])("fails the task with %s", async (_label, paramsInput, received) => {
        testDag.task("choose", withParams());

        const result = await resumedWith("choose", answer(["go"], undefined, paramsInput), {
          should_retry: true,
        });

        expectFailureLogged(
          result,
          "RetryTask",
          `params_input ${JSON.stringify(received.split(","))} does not match params ` +
            '["region","retries"]',
        );
        expect(result.runtimeRequests).toEqual([]);
      });
    });

    it("fails on resume with a next_method it does not know", async () => {
      testDag.task("decide", approval({ subject: "Go?" }));

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          next_method: "something_else",
          next_kwargs: { event: answer(["Approve"]) },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.runtimeRequests).toEqual([]);
    });

    it("fails on resume through __fail__", async () => {
      testDag.task("decide", approval({ subject: "Go?" }));

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          next_method: "__fail__",
          next_kwargs: { error: "Could not resume the task", traceback: ["Traceback", "Boom"] },
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some((r) =>
          String(r["event"]).includes("Task could not be resumed:\nTraceback\nBoom"),
        ),
      ).toBe(true);
      expect(result.logRecords.some((r) => String(r["event"]).includes("Trigger failed"))).toBe(
        false,
      );
    });

    it("resumes without pulling its inputs again, though the scheduler still binds them", async () => {
      let rendered = 0;
      const build = async () => ({ version: "1.4" });
      testDag.task(
        "review",
        approval({
          subject: ({ report }: { report: { version: string } }) => {
            rendered += 1;
            return `Ship ${report.version}?`;
          },
          params: { amount: { value: 120 } },
        }),
        { report: testDag.task("build", build) },
      );
      const bindings = [{ name: "report", kind: "xcom", task_id: "build" }];
      const parked = await parkedWith("review", { arg_bindings: bindings });
      const { next_kwargs } = parked.firstResponse!.body as {
        next_kwargs: Record<string, unknown>;
      };

      const resumed = await driveSupervisor(
        makeStartupDetails("review", "test_dag", "r1", {
          arg_bindings: bindings,
          next_method: "execute_complete",
          next_kwargs: { ...next_kwargs, event: answer(["Approve"], undefined, { amount: 80 }) },
        }),
      );

      expect(rendered).toBe(1);
      expect(requestTypes(resumed)).toEqual(["SetXCom"]);
      expect(requestsOf(resumed, "SetXCom")[0]).toMatchObject({
        value: { chosenOptions: ["Approve"], paramsInput: { amount: 80 } },
      });
    });
  });

  describe("a Dag result task", () => {
    const acceptXComs: Responder = (msgType) => (msgType === "SetXCom" ? { body: null } : null);
    const FLAGGED = { returns_dag_result: true };

    it("marks every XCom the handler writes for itself, the return value included", async () => {
      testDag.task(
        "total",
        async () => {
          await getClient().setXCom({ key: "extra", value: 1 });
          return 16;
        },
        undefined,
        { returnsDagResult: true },
      );

      const result = await driveSupervisor(
        makeStartupDetails("total", "test_dag", "r1", FLAGGED),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({ key: "extra", value: 1, dag_result: true }),
        expect.objectContaining({ key: "return_value", value: 16, dag_result: true }),
      ]);
    });

    it("marks the return value of a stub TaskHandler, which has no Dag to say so", async () => {
      bundle.register(new TaskHandler("py_dag", "summarize", async () => ({ ok: true })));

      const result = await driveSupervisor(
        makeStartupDetails("summarize", "py_dag", "r1", FLAGGED),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([
        expect.objectContaining({ key: "return_value", value: { ok: true }, dag_result: true }),
      ]);
    });

    it.each([
      ["sends no flag", {}],
      ["sends false", { returns_dag_result: false }],
    ])("pushes an unmarked return value when Airflow %s", async (_label, tiContext) => {
      testDag.task("total", async () => 16);

      const result = await driveSupervisor(
        makeStartupDetails("total", "test_dag", "r1", tiContext),
        acceptXComs,
      );

      const [push] = requestsOf(result, "SetXCom");
      expect(push).toMatchObject({ key: "return_value", value: 16 });
      expect(push).not.toHaveProperty("dag_result");
    });

    it("reads the flag from what Airflow sent, not from the task's own option", async () => {
      testDag.task("total", async () => 16, undefined, { returnsDagResult: true });

      const result = await driveSupervisor(makeStartupDetails("total"), acceptXComs);

      expect(requestsOf(result, "SetXCom")[0]).not.toHaveProperty("dag_result");
    });

    it("leaves an XCom written for another task unmarked", async () => {
      testDag.task(
        "total",
        async () => {
          await getClient().setXCom({ key: "note", value: "hi", taskId: "other" });
          return 16;
        },
        undefined,
        { returnsDagResult: true },
      );

      const result = await driveSupervisor(
        makeStartupDetails("total", "test_dag", "r1", FLAGGED),
        acceptXComs,
      );

      const [note, pushed] = requestsOf(result, "SetXCom");
      expect(note).toMatchObject({ key: "note", task_id: "other" });
      expect(note).not.toHaveProperty("dag_result");
      expect(pushed).toMatchObject({ key: "return_value", dag_result: true });
    });

    it("pushes nothing when the task sets doXcomPush to false", async () => {
      testDag.task("quiet", async () => 16, undefined, {
        returnsDagResult: true,
        doXcomPush: false,
      });

      const result = await driveSupervisor(
        makeStartupDetails("quiet", "test_dag", "r1", FLAGGED),
        acceptXComs,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });
  });

  describe("execution timeout", () => {
    /** A handler that waits for its signal, records why it fired, then rethrows that reason. */
    function waitForAbort(seen: { reason?: unknown }): () => Promise<never> {
      return () =>
        new Promise((_, reject) => {
          const { signal } = getContext();
          signal.addEventListener("abort", () => {
            seen.reason = signal.reason;
            reject(signal.reason as Error);
          });
        });
    }

    it("aborts the signal at the timeout and fails for retry with the timeout as the reason", async () => {
      const seen: { reason?: unknown } = {};
      testDag.task("slow", waitForAbort(seen));

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expect(seen.reason).toBeInstanceOf(TaskTimeoutError);
      expectFailureLogged(result, "RetryTask", "Task timed out after 0.05 seconds");
      expect(result.runtimeRequests).toEqual([
        {
          type: "SetExecutionTimeout",
          body: expect.objectContaining({ timeout_seconds: 0.05 }) as unknown,
        },
      ]);
      expect(result.logRecords.some((r) => r["event"] === "[ts-sdk.runtime] Task timed out")).toBe(
        true,
      );
      // Its outcome is reported, so nothing the task left running keeps the process alive.
      expect(result.exitCodes).toEqual([0]);
    });

    it("fails without retry when the task has none left", async () => {
      testDag.task("slow", waitForAbort({}));

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("does not let a handler that returns after the timeout succeed or push its result", async () => {
      testDag.task("returns_late", async () => {
        const { signal } = getContext();
        await new Promise((resolve) => signal.addEventListener("abort", resolve));
        return "too late";
      });

      const result = await driveSupervisor(
        makeStartupDetails("returns_late", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "RetryTask" });
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("fails a task that throws FailTaskError after the timeout, without asking its policy", async () => {
      const policy = vi.fn(() => RetryDecision.retry({ reason: "must not run" }));
      testDag.task(
        "slow",
        async () => {
          const { signal } = getContext();
          await new Promise((resolve) => signal.addEventListener("abort", resolve));
          throw new FailTaskError("gave up");
        },
        undefined,
        { retryPolicy: policy },
      );

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "TaskState", "gave up");
      expect(policy).not.toHaveBeenCalled();
    });

    it("logs what a handler throws after the timeout, and fails with the timeout", async () => {
      testDag.task("slow", async () => {
        const { signal } = getContext();
        await new Promise((resolve) => signal.addEventListener("abort", resolve));
        throw new Error("cleanup broke");
      });

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.05 seconds");
      expect(
        result.logRecords.find(
          (r) => r["event"] === "[ts-sdk.runtime] Task failed after its execution timeout",
        ),
      ).toMatchObject({ task_id: "slow", error: "cleanup broke" });
    });

    it("skips nothing for a condition that decides after the timeout", async () => {
      const whenTrue = testDag.task("when_true", async () => undefined);
      const whenFalse = testDag.task("when_false", async () => undefined);
      testDag
        .if(
          async () => {
            const { signal } = getContext();
            await new Promise((resolve) => signal.addEventListener("abort", resolve));
            return true;
          },
          undefined,
          { taskId: "decide" },
        )
        .whenTrue(whenTrue)
        .whenFalse(whenFalse);

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.05 seconds");
      expect(requestsOf(result, "SkipDownstreamTasks")).toEqual([]);
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("succeeds as before when the handler finishes in time", async () => {
      testDag.task("quick", async () => "fast");

      const result = await driveSupervisor(
        makeStartupDetails("quick", "test_dag", "r1", { execution_timeout: 5 }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(result.runtimeRequests.map((r) => r.type)).toEqual(["SetExecutionTimeout", "SetXCom"]);
      expect(result.exitCodes).toEqual([]);
    });

    it.each([
      ["no", {}],
      ["a zero", { execution_timeout: 0 }],
    ])(
      "neither times the handler nor sends the supervisor a timeout for %s timeout",
      async (_, ctx) => {
        let signal: AbortSignal | undefined;
        testDag.task("untimed", async () => {
          signal = getContext().signal;
        });

        const result = await driveSupervisor(makeStartupDetails("untimed", "test_dag", "r1", ctx));

        expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
        expect(result.runtimeRequests).toEqual([]);
        expect(signal!.aborted).toBe(false);
      },
    );

    it("fails a task whose timeout has already passed without running it", async () => {
      let ran = false;
      testDag.task("late_start", async () => {
        ran = true;
      });

      const result = await driveSupervisor(
        makeStartupDetails("late_start", "test_dag", "r1", {
          execution_timeout: -1,
          should_retry: true,
        }),
      );

      expect(ran).toBe(false);
      expectFailureLogged(
        result,
        "RetryTask",
        "Task not run: its execution timeout is negative (-1 seconds)",
      );
    });

    it("still enforces the timeout when the supervisor rejects SetExecutionTimeout", async () => {
      testDag.task("slow", waitForAbort({}));

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
        (msgType) =>
          msgType === "SetExecutionTimeout"
            ? { body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Supervisor did not take SetExecutionTimeout",
        ),
      ).toBe(true);
    });

    it("still enforces the timeout when SetExecutionTimeout cannot be sent", async () => {
      const request = CommChannel.prototype.request;
      vi.spyOn(CommChannel.prototype, "request").mockImplementation(function (
        this: CommChannel,
        body,
        opts,
      ) {
        return (body as { type?: string }).type === "SetExecutionTimeout"
          ? Promise.reject(new Error("Response timed out: no response"))
          : request.call(this, body, opts);
      });
      testDag.task("slow", waitForAbort({}));

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(
        result.logRecords.find(
          (r) => r["event"] === "[ts-sdk.runtime] Could not send SetExecutionTimeout",
        ),
      ).toMatchObject({ error: "Response timed out: no response" });
    });

    it("reports the timeout at once when the supervisor's SIGTERM comes during cleanup", async () => {
      testDag.task("ignores_signal", async () => {
        // Past the timeout, as the supervisor's SIGTERM is.
        setTimeout(() => process.emit("SIGTERM"), 100);
        await new Promise((resolve) => setTimeout(resolve, 60_000).unref());
      });
      const started = Date.now();

      const result = await driveSupervisor(
        makeStartupDetails("ignores_signal", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expect(Date.now() - started).toBeLessThan(5000);
      expectFailureLogged(result, "RetryTask", "Task timed out after 0.05 seconds");
      // The handler is still waiting, but the process does not wait for it.
      expect(result.exitCodes).toEqual([0]);
    });

    it("exits non-zero after a timeout whose outcome cannot be sent", async () => {
      vi.spyOn(CommChannel.prototype, "sendResponse").mockRejectedValue(
        new Error("Comm channel closed"),
      );
      testDag.task("slow", waitForAbort({}));

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { execution_timeout: 0.05 }),
      );

      expect(result.firstResponse).toBeNull();
      // The supervisor reads exit 0 without an outcome as success.
      expect(result.exitCodes).toEqual([1]);
    });

    it("keeps reporting SIGTERM, not a timeout, when Airflow stops the task first", async () => {
      testDag.task("stopped", async () => {
        const { signal } = getContext();
        process.emit("SIGTERM");
        throw signal.reason as Error;
      });

      const result = await driveSupervisor(
        makeStartupDetails("stopped", "test_dag", "r1", {
          execution_timeout: 5,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "RetryTask", "Task aborted by SIGTERM");
    });

    it("times an operator too, stopping triggerDagRun's wait for the run", async () => {
      testDag.task(
        triggerDagRun({
          dagId: "downstream",
          waitForCompletion: true,
          deferrable: false,
          pokeInterval: 60,
        }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
        (msgType) =>
          msgType === "TriggerDagRun"
            ? { body: { type: "OKResponse", ok: true } }
            : msgType === "GetDagRunState"
              ? { body: { type: "DagRunStateResult", state: "running" } }
              : null,
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.05 seconds");
      expect(result.runtimeRequests[0]!.type).toBe("SetExecutionTimeout");
      expect(
        result.logRecords.find((r) => r["event"] === "[ts-sdk.runtime] Task timed out"),
      ).toMatchObject({ task_id: "trigger", stack: expect.any(String) as unknown });
      // The wait's own abort is the timeout, so it is not logged as a second failure.
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Task failed after its execution timeout",
        ),
      ).toBe(false);
    });

    it.each([
      ["a task that does not wait", {}, "SucceedTask"],
      ["a deferrable task", { waitForCompletion: true, deferrable: true }, "DeferTask"],
    ])(
      "lets %s end as its trigger leaves it once the run exists, past the timeout",
      async (_label, options, type) => {
        testDag.task(triggerDagRun({ dagId: "downstream", ...options }), undefined, {
          taskId: "trigger",
        });

        const result = await driveSupervisor(
          makeStartupDetails("trigger", "test_dag", "r1", {
            execution_timeout: 0.05,
            should_retry: true,
          }),
          (msgType) =>
            msgType === "TriggerDagRun"
              ? { body: { type: "OKResponse", ok: true }, delayMs: 150 }
              : null,
        );

        expect(result.firstResponse!.body).toMatchObject({ type });
        expect(requestsOf(result, "TriggerDagRun")).toHaveLength(1);
      },
    );

    /** Keep the event loop busy for `ms`, as synchronous work does. */
    function blockFor(ms: number): void {
      const end = performance.now() + ms;
      while (performance.now() < end) {
        // Nothing yields, so no timer can fire meanwhile.
      }
    }

    it.each([
      ["returns", () => "late value"],
      [
        "throws",
        () => {
          throw new Error("late error");
        },
      ],
    ])(
      "times out a handler that blocks the event loop past its timeout and then %s",
      async (_label, end) => {
        const policy = vi.fn((error: unknown) =>
          RetryDecision.retry({ reason: (error as Error).name }),
        );
        testDag.task(
          "blocking",
          async () => {
            blockFor(400);
            return end();
          },
          undefined,
          { retryPolicy: policy },
        );

        const result = await driveSupervisor(
          makeStartupDetails("blocking", "test_dag", "r1", {
            execution_timeout: 0.1,
            should_retry: true,
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "RetryTask",
          retry_reason: "TaskTimeoutError",
        });
        expect(requestsOf(result, "SetXCom")).toEqual([]);
      },
    );

    it("skips nothing for a condition that blocks the event loop past its timeout", async () => {
      const whenTrue = testDag.task("when_true", async () => undefined);
      const whenFalse = testDag.task("when_false", async () => undefined);
      testDag
        .if(
          async () => {
            // After an await, so the decision runs on before the timer can fire.
            await new Promise((resolve) => setTimeout(resolve, 1));
            blockFor(400);
            return false;
          },
          undefined,
          { taskId: "decide" },
        )
        .whenTrue(whenTrue)
        .whenFalse(whenFalse);

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          execution_timeout: 0.1,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.1 seconds");
      expect(requestsOf(result, "SkipDownstreamTasks")).toEqual([]);
      expect(requestsOf(result, "SetXCom")).toEqual([]);
    });

    it("sends no trigger once the task is past its timeout", async () => {
      testDag.task(triggerDagRun({ dagId: "downstream", failWhenDagIsPaused: true }), undefined, {
        taskId: "trigger",
      });

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          execution_timeout: 0.05,
          should_retry: true,
        }),
        (msgType) =>
          msgType === "GetDag"
            ? {
                body: { type: "DagResult", dag_id: "downstream", is_paused: false },
                delayMs: 150,
              }
            : null,
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.05 seconds");
      expect(requestsOf(result, "TriggerDagRun")).toEqual([]);
    });

    it.each([
      [
        "skipped when the run already exists",
        { skipWhenAlreadyExists: true },
        { type: "ErrorResponse", error: "DAGRUN_ALREADY_EXISTS" },
        { type: "TaskState", state: "skipped" },
      ],
      [
        "failed when the run already exists",
        {},
        { type: "ErrorResponse", error: "DAGRUN_ALREADY_EXISTS" },
        { type: "TaskState", state: "failed" },
      ],
      [
        "with the error of the trigger request",
        {},
        { type: "ErrorResponse", error: "API_SERVER_ERROR", detail: { message: "no such Dag" } },
        { type: "RetryTask" },
      ],
    ])(
      "ends a task that waits %s, though the answer comes past the timeout",
      async (_label, options, body, response) => {
        testDag.task(
          triggerDagRun({
            dagId: "downstream",
            waitForCompletion: true,
            deferrable: false,
            ...options,
          }),
          undefined,
          { taskId: "trigger" },
        );

        const result = await driveSupervisor(
          makeStartupDetails("trigger", "test_dag", "r1", {
            execution_timeout: 0.1,
            should_retry: true,
          }),
          (msgType) => (msgType === "TriggerDagRun" ? { body, delayMs: 250 } : null),
        );

        expect(result.firstResponse!.body).toMatchObject(response);
        expect(
          result.logRecords.some((r) => r["event"] === "[ts-sdk.runtime] Task timed out"),
        ).toBe(false);
        expect(requestsOf(result, "GetDagRunState")).toEqual([]);
      },
    );

    it("times out a task that waits before its first poll, when its run was created past the timeout", async () => {
      testDag.task(
        triggerDagRun({
          dagId: "downstream",
          waitForCompletion: true,
          deferrable: false,
          pokeInterval: 0,
        }),
        undefined,
        { taskId: "trigger" },
      );

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", {
          execution_timeout: 0.1,
          should_retry: true,
        }),
        (msgType) =>
          msgType === "TriggerDagRun"
            ? { body: { type: "OKResponse", ok: true }, delayMs: 250 }
            : msgType === "GetDagRunState"
              ? { body: { type: "DagRunStateResult", state: "success" } }
              : null,
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.1 seconds");
      expect(requestsOf(result, "SetXCom").map((b) => b["key"])).toContain("trigger_run_id");
      expect(requestsOf(result, "GetDagRunState")).toEqual([]);
    });

    it("lets a condition that decided in time succeed, though its skip is sent past the timeout", async () => {
      const whenTrue = testDag.task("when_true", async () => undefined);
      const whenFalse = testDag.task("when_false", async () => undefined);
      testDag
        .if(async () => true, undefined, { taskId: "decide" })
        .whenTrue(whenTrue)
        .whenFalse(whenFalse);

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          execution_timeout: 0.1,
          should_retry: true,
        }),
        (msgType) => (msgType === "SkipDownstreamTasks" ? { body: null, delayMs: 250 } : null),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SkipDownstreamTasks")).toHaveLength(1);
    });

    /** Wait 40 ms, emit Airflow's SIGTERM, then wait past a 0.1 s timeout before `end`. */
    function stoppedThen<T>(end: () => T): () => Promise<T> {
      return async () => {
        await new Promise((resolve) => setTimeout(resolve, 40));
        process.emit("SIGTERM");
        await new Promise((resolve) => setTimeout(resolve, 200));
        return end();
      };
    }

    it("does not time out a task that ended in time while it pushes its result", async () => {
      let signal: AbortSignal | undefined;
      testDag.task("quick", async () => {
        signal = getContext().signal;
        return "fast";
      });

      const result = await driveSupervisor(
        makeStartupDetails("quick", "test_dag", "r1", { execution_timeout: 0.2 }),
        (msgType) => (msgType === "SetXCom" ? { body: null, delayMs: 400 } : null),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(signal!.aborted).toBe(false);
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Exiting after the task timed out",
        ),
      ).toBe(false);
      expect(result.exitCodes).toEqual([]);
    });

    it("does not time out a task that failed in time while its policy decides", async () => {
      testDag.task(
        "quick",
        async () => {
          throw new Error("failed fast");
        },
        undefined,
        {
          retryPolicy: async () => {
            await new Promise((resolve) => setTimeout(resolve, 400));
            return RetryDecision.retry({ reason: "slow policy" });
          },
        },
      );

      const result = await driveSupervisor(
        makeStartupDetails("quick", "test_dag", "r1", {
          execution_timeout: 0.2,
          should_retry: true,
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "RetryTask",
        retry_reason: "slow policy",
      });
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Exiting after the task timed out",
        ),
      ).toBe(false);
      expect(result.exitCodes).toEqual([]);
    });

    it("does not log a stopped task's rethrown signal reason as a failure after its timeout", async () => {
      testDag.task(
        "stopped",
        stoppedThen(() => {
          throw getContext().signal.reason as Error;
        }),
      );

      const result = await driveSupervisor(
        makeStartupDetails("stopped", "test_dag", "r1", {
          execution_timeout: 0.1,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.1 seconds");
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Task failed after its execution timeout",
        ),
      ).toBe(false);
    });

    it("fails a task stopped before its timeout that then throws FailTaskError, without asking its policy", async () => {
      const policy = vi.fn(() => RetryDecision.retry({ reason: "must not run" }));
      testDag.task(
        "stopped",
        stoppedThen(() => {
          throw new FailTaskError("gave up");
        }),
        undefined,
        { retryPolicy: policy },
      );

      const result = await driveSupervisor(
        makeStartupDetails("stopped", "test_dag", "r1", {
          execution_timeout: 0.1,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "TaskState", "gave up");
      expect(policy).not.toHaveBeenCalled();
    });

    it.each([
      [
        "throws",
        () => {
          throw new Error("interrupted");
        },
      ],
      ["returns", () => "done"],
    ])(
      "keeps the timeout of a task stopped before it that then %s after it",
      async (_label, end) => {
        const policy = vi.fn((error: unknown) =>
          RetryDecision.retry({ reason: (error as Error).name }),
        );
        testDag.task("stopped", stoppedThen(end), undefined, { retryPolicy: policy });

        const result = await driveSupervisor(
          makeStartupDetails("stopped", "test_dag", "r1", {
            execution_timeout: 0.1,
            should_retry: true,
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "RetryTask",
          retry_reason: "TaskTimeoutError",
        });
        expect(policy).toHaveBeenCalledOnce();
      },
    );

    it("skips nothing for a condition stopped before its timeout that decides after it", async () => {
      const whenTrue = testDag.task("when_true", async () => undefined);
      const whenFalse = testDag.task("when_false", async () => undefined);
      testDag
        .if(
          stoppedThen(() => true),
          undefined,
          { taskId: "decide" },
        )
        .whenTrue(whenTrue)
        .whenFalse(whenFalse);

      const result = await driveSupervisor(
        makeStartupDetails("decide", "test_dag", "r1", {
          execution_timeout: 0.1,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "RetryTask", "Task timed out after 0.1 seconds");
      expect(requestsOf(result, "SkipDownstreamTasks")).toEqual([]);
      // The guard rethrows the signal's reason, which is not a failure of its own.
      expect(
        result.logRecords.some(
          (r) => r["event"] === "[ts-sdk.runtime] Task failed after its execution timeout",
        ),
      ).toBe(false);
    });
  });

  describe("task loops", () => {
    type Metrics = { estimate: number; error: number };

    /** `TIRunContext.loop` as the API server sends it, for iteration `index` of `refine`. */
    function loopContext(index: number, overrides: Record<string, unknown> = {}) {
      return {
        node_id: "refine",
        index,
        max_iterations: 3,
        terminal_task_id: "refine.evaluate",
        terminal_is_mapped: false,
        region_id: "0192f0c0-0000-7000-8000-000000000001",
        trajectory: 0,
        ...overrides,
      };
    }

    /** ADR-0003's example, with the handlers observed through `seen`. */
    function declareRefine(seen: { loop?: LoopContext; history?: XComSequence<Metrics> }) {
      const refine = testDag.taskGroup("refine");
      const improve = async function improve(): Promise<number> {
        seen.loop = await getLoop();
        const estimate = seen.loop.getPrevious<Metrics>()?.estimate ?? 1.0;
        return (estimate + 2.0 / estimate) / 2.0;
      };
      const evaluate = async function evaluate({
        estimate,
      }: {
        estimate: number;
      }): Promise<Metrics> {
        return { estimate, error: Math.abs(estimate * estimate - 2) };
      };
      async function accurateEnough({ result }: { result: Metrics }) {
        seen.loop = await getLoop();
        return { stop: result.error < 1e-3, reason: `error ${result.error.toExponential(1)}` };
      }
      const report = async function report({ history }: { history: XComSequence<Metrics> }) {
        seen.history = history;
        const last = await history.at(-1);
        return { iterations: await history.length(), last, all: await history.slice() };
      };
      const evaluated = refine.task(evaluate, { estimate: refine.task(improve) });
      const loop = refine.loop(accurateEnough, { result: evaluated }, { maxIterations: 3 });
      testDag.task(report, { history: loop.all(evaluated) });
    }

    it("hands a body task its iteration and the previous terminal result", async () => {
      const seen: { loop?: LoopContext } = {};
      declareRefine(seen);
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? {
              body: { type: "XComResult", key: body["key"], value: { estimate: 1.5, error: 0.25 } },
            }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.improve", "test_dag", "r1", { loop: loopContext(2) }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen.loop).toMatchObject({ index: 2, maxIterations: 3 });
      expect(seen.loop!.getPrevious()).toEqual({ estimate: 1.5, error: 0.25 });
      // The previous iteration is the existing call with previous_iteration set, of the terminal.
      expect(requestsOf(result, "GetXCom")).toEqual([
        expect.objectContaining({
          task_id: "refine.evaluate",
          key: "return_value",
          map_index: null,
          previous_iteration: true,
        }),
      ]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: (1.5 + 2 / 1.5) / 2 });
    });

    it("reads nothing for the previous result of the first iteration", async () => {
      const seen: { loop?: LoopContext } = {};
      declareRefine(seen);

      const result = await driveSupervisor(
        makeStartupDetails("refine.improve", "test_dag", "r1", { loop: loopContext(1) }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(seen.loop!.getPrevious()).toBeNull();
      expect(requestsOf(result, "GetXCom")).toEqual([]);
    });

    it("hands getLoop() to the handler of a Python Dag's stub task in a loop body", async () => {
      let loop: LoopContext | undefined;
      bundle.register(
        new TaskHandler("py_dag", "refine.improve", async () => {
          loop = await getLoop();
          return loop.getPrevious<number>();
        }),
      );
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? { body: { type: "XComResult", key: body["key"], value: 1.5 } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.improve", "py_dag", "r1", { loop: loopContext(2) }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(loop).toMatchObject({ index: 2, maxIterations: 3 });
      expect(requestsOf(result, "GetXCom")).toEqual([
        expect.objectContaining({
          dag_id: "py_dag",
          task_id: "refine.evaluate",
          previous_iteration: true,
        }),
      ]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ dag_id: "py_dag", value: 1.5 });
    });

    it("reads a mapped terminal's previous result as a sequence", async () => {
      let previous: unknown;
      const group = testDag.taskGroup("refine");
      group.task(async function evaluate() {
        previous = (await getLoop()).getPrevious();
        return (await getLoop()).getPrevious<XComSequence<number>>()!.length();
      });
      group.loop({ maxIterations: 3 });
      const responder: Responder = (msgType) =>
        msgType === "GetXComCount"
          ? { body: { type: "XComCountResponse", len: 4 } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.evaluate", "test_dag", "r1", {
          loop: loopContext(2, { terminal_is_mapped: true }),
        }),
        responder,
      );

      expect(previous).toBeInstanceOf(LazyXComSequence);
      expect(requestsOf(result, "GetXCom")).toEqual([]);
      expect(requestsOf(result, "GetXComCount")).toEqual([
        expect.objectContaining({ task_id: "refine.evaluate", previous_iteration: true }),
      ]);
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: 4 });
    });

    it("sends the gate's decision on SucceedTask and pushes no return value", async () => {
      const seen: { loop?: LoopContext } = {};
      declareRefine(seen);
      const responder: Responder = (msgType, body) =>
        msgType === "GetXCom"
          ? {
              body: { type: "XComResult", key: body["key"], value: { estimate: 1.4, error: 0.04 } },
            }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("refine.accurateEnough", "test_dag", "r1", {
          loop: loopContext(1),
          arg_bindings: [{ name: "result", kind: "xcom", task_id: "refine.evaluate" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: false, reason: "error 4.0e-2" },
      });
      // Inside the loop the terminal reads as this iteration's one value.
      expect(requestsOf(result, "GetXCom")[0]).toMatchObject({ task_id: "refine.evaluate" });
      expect(requestsOf(result, "GetXCom")[0]).not.toHaveProperty("previous_iteration");
      expect(requestsOf(result, "SetXCom")).toEqual([]);
      expect(seen.loop).toMatchObject({ index: 1 });
      const logged = result.logRecords.find(
        (r) => r["event"] === "[ts-sdk.runtime] Loop iteration 1: continue",
      );
      expect(logged).toMatchObject({ index: 1, max_iterations: 3, reason: "error 4.0e-2" });
    });

    it.each([
      [1, false],
      [3, true],
    ])(
      "decides the gate of a fixed-count loop by counting, at iteration %i stop=%s",
      async (index, stop) => {
        const poll = testDag.taskGroup("poll");
        poll.task("check", async () => true);
        poll.loop({ maxIterations: 3 });

        const result = await driveSupervisor(
          makeStartupDetails("poll.__loop_gate", "test_dag", "r1", {
            loop: loopContext(index, { node_id: "poll", terminal_task_id: "poll.check" }),
          }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "SucceedTask",
          loop_decision: { stop },
        });
        const body = result.firstResponse!.body as { loop_decision: object };
        expect(body.loop_decision).not.toHaveProperty("reason");
        expect(result.runtimeRequests).toEqual([]);
      },
    );

    it.each([
      ["a boolean", async () => false, undefined],
      ["a decision with a reason", async () => ({ stop: false, reason: "still 0.4" }), "still 0.4"],
    ])(
      "fails the gate without a retry for %s to continue at the bound",
      async (_label, until, reason) => {
        const group = testDag.taskGroup("g");
        const leaf = group.task("leaf", async () => 1);
        group.loop(until, { value: leaf }, { maxIterations: 3 });

        const result = await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
            loop: loopContext(3, { node_id: "g", terminal_task_id: "g.leaf" }),
            arg_bindings: [{ name: "value", kind: "literal", value: 1 }],
            should_retry: true,
          }),
        );

        // The decision goes with the failure so core keeps the reason, as Python's does.
        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          state: "failed",
          loop_decision: { stop: false, ...(reason !== undefined && { reason }) },
        });
        const failure = result.logRecords.find(
          (r) => r["event"] === "[ts-sdk.runtime] Task failed",
        );
        expect(failure?.["error"]).toBe(
          `Loop condition remained false at max_iterations=3${reason === undefined ? "" : `: ${reason}`}`,
        );
      },
    );

    it("succeeds a gate that stops at the bound", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop(async () => ({ stop: true }), {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(3, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: true },
      });
    });

    it("passes a long reason on whole, for the supervisor to cut to core's limit", async () => {
      const reason = "é".repeat(300);
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop(async () => ({ stop: true, reason }), {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: true, reason },
      });
    });

    it.each([
      ["a number", 1, /must return a boolean or \{ stop, reason \}, not the number 1/],
      ["nothing", undefined, /must return a boolean or \{ stop, reason \}, not undefined$/],
      [
        "a non-boolean stop",
        { stop: "yes" },
        /stop of a loop decision must be a boolean, not the string/,
      ],
      [
        "a non-string reason",
        { stop: true, reason: 3 },
        /reason of a loop decision must be a string/,
      ],
      ["a NUL", { stop: true, reason: "a\u0000b" }, /cannot hold a NUL character or a lone/],
      ["a lone surrogate", { stop: true, reason: "\uD800" }, /or a lone surrogate/],
    ])("fails the gate without a retry for %s", async (_label, returned, message) => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      // @ts-expect-error exercising the runtime guard against an untyped caller.
      group.loop(async () => returned, {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          should_retry: true,
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      const failure = result.logRecords.find((r) => r["event"] === "[ts-sdk.runtime] Task failed");
      expect(String(failure?.["error"])).toMatch(message);
    });

    it("treats a bare boolean and an empty reason as a decision with no reason", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop(async () => ({ stop: true, reason: "" }), {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      expect((result.firstResponse!.body as Record<string, unknown>)["loop_decision"]).toEqual({
        stop: true,
      });
    });

    it("fails a gate whose until handler throws FailTaskError after the timeout", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop(
        async () => {
          const { signal } = getContext();
          await new Promise((resolve) => signal.addEventListener("abort", resolve));
          throw new FailTaskError("gave up");
        },
        {},
        { maxIterations: 3 },
      );

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          execution_timeout: 0.05,
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "TaskState", "gave up");
    });

    it("reads a gate's arguments before its timeout starts", async () => {
      const group = testDag.taskGroup("g");
      const leaf = group.task("leaf", async () => 1);
      group.loop(
        async ({ value }: { value: number }) => value > 0,
        { value: leaf },
        {
          maxIterations: 3,
        },
      );

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          arg_bindings: [{ name: "value", kind: "xcom", task_id: "g.leaf" }],
          execution_timeout: 0.1,
          should_retry: true,
        }),
        (msgType, body) =>
          msgType === "GetXCom"
            ? { body: { type: "XComResult", key: body["key"], value: 1 }, delayMs: 250 }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: true },
      });
      expect(result.runtimeRequests.map((r) => r.type)).toEqual(["GetXCom", "SetExecutionTimeout"]);
    });

    it("retries a gate whose until handler throws, as any task", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop(
        async () => {
          throw new Error("cannot decide");
        },
        {},
        { maxIterations: 3 },
      );

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          should_retry: true,
        }),
      );

      expectFailureLogged(result, "RetryTask", "cannot decide");
    });

    it("logs what a throwing until handler was called with, in the one failure record", async () => {
      const group = testDag.taskGroup("g");
      const leaf = group.task("leaf", async () => 1);
      group.loop(
        async ({ value }: { value: number }) => {
          throw new Error(`cannot decide on ${value}`);
        },
        { value: leaf },
        { maxIterations: 3 },
      );

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          arg_bindings: [{ name: "value", kind: "literal", value: 7 }],
        }),
      );

      const failures = result.logRecords.filter(
        (r) => r["event"] === "[ts-sdk.runtime] Task failed",
      );
      expect(failures).toHaveLength(1);
      expect(failures[0]).toMatchObject({
        task_id: "g.__loop_gate",
        error: "cannot decide on 7",
        stack: expect.any(String),
        bound_args: ["value"],
      });
    });

    it("logs a gate whose arguments cannot be bound as a handler's are", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop(async () => true, {}, { maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
          arg_bindings: [
            { name: "region_code", kind: "literal", value: "uk" },
            { name: "regionCode", kind: "literal", value: "de" },
          ],
        }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
      expect(result.logRecords).toContainEqual(
        expect.objectContaining({
          event: "[ts-sdk.runtime] Cannot bind this task's call arguments",
          error: expect.stringContaining('both fold to "regioncode"'),
        }),
      );
    });

    it("retries a task of a Dag that cannot be read, as a task that exits with an error", async () => {
      const group = testDag.taskGroup("g");
      group.loop({ maxIterations: 2, taskId: "leaf" });
      group.task("leaf", async () => 1);

      const result = await driveSupervisor(
        makeStartupDetails("g.leaf", "test_dag", "r1", { should_retry: true }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "RetryTask" });
      expect(result.logRecords).toContainEqual(
        expect.objectContaining({
          event: "[ts-sdk.runtime] Task failed",
          error: expect.stringContaining('The gate of Loop "g" cannot be added'),
          stack: expect.any(String),
        }),
      );
    });

    it("lists a loop's gate among the tasks it registered", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop({ maxIterations: 2 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "g", terminal_task_id: "g.leaf" }),
        }),
      );

      const started = result.logRecords.find(
        (r) => r["event"] === "[ts-sdk.runtime] Coordinator runtime started",
      );
      expect(started!["registered_tasks"]).toMatchObject({
        test_dag: ["g.leaf", "g.__loop_gate"],
      });
    });

    it("fails a gate Airflow ran with no loop context, without a retry", async () => {
      const group = testDag.taskGroup("g");
      group.task("leaf", async () => 1);
      group.loop({ maxIterations: 3 });

      const result = await driveSupervisor(
        makeStartupDetails("g.__loop_gate", "test_dag", "r1", { should_retry: true }),
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
    });

    it("hands a gate every iteration of a task in another loop", async () => {
      let seen: number | undefined;
      const first = testDag.taskGroup("first");
      const produced = first.task("produce", async (): Promise<number> => 1);
      const firstLoop = first.loop({ maxIterations: 2 });
      const second = testDag.taskGroup("second");
      second.task("work", async () => 1);
      second.loop(
        async ({ history }: { history: XComSequence<number> }) => {
          seen = await history.length();
          return true;
        },
        { history: firstLoop.all(produced) },
        { maxIterations: 2 },
      );
      const responder: Responder = (msgType) =>
        msgType === "GetXComCount"
          ? { body: { type: "XComCountResponse", len: 2 } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("second.__loop_gate", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "second", terminal_task_id: "second.work" }),
          arg_bindings: [{ name: "history", kind: "xcom", task_id: "first.produce" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "SucceedTask",
        loop_decision: { stop: true },
      });
      expect(seen).toBe(2);
      expect(requestsOf(result, "GetXCom")).toEqual([]);
    });

    it("pushes a returned sequence as the values it holds, as Python's serde does", async () => {
      const work = testDag.taskGroup("work");
      const produced = work.task("produce", async (): Promise<number> => 1);
      const loop = work.loop({ maxIterations: 2 });
      testDag.task(
        "keep",
        async ({ history }: { history: XComSequence<number> }) => ({
          history,
        }),
        { history: loop.all(produced) },
      );
      const responder: Responder = (msgType) =>
        msgType === "GetXComSequenceSlice"
          ? { body: { type: "XComSequenceSliceResult", root: [3, 4] } }
          : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("keep", "test_dag", "r1", {
          arg_bindings: [{ name: "history", kind: "xcom", task_id: "work.produce" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: { history: [3, 4] } });
    });

    const HITL_CREATED = { body: { type: "HITLDetailRequestResult", ti_id: "ti-1" } };

    it("hands an operator task outside the loop every iteration of a body task", async () => {
      const work = testDag.taskGroup("work");
      const produced = work.task("produce", async (): Promise<number> => 1);
      const loop = work.loop({ maxIterations: 2 });
      testDag.task(
        "sign_off",
        approval({
          subject: async ({ history }: { history: XComSequence<number> }) =>
            `Ship after ${await history.length()} runs?`,
        }),
        { history: loop.all(produced) },
      );
      const responder: Responder = (msgType) => {
        if (msgType === "GetXComCount") return { body: { type: "XComCountResponse", len: 2 } };
        if (msgType === "CreateHITLDetailPayload") return HITL_CREATED;
        return { body: null };
      };

      const result = await driveSupervisor(
        makeStartupDetails("sign_off", "test_dag", "r1", {
          arg_bindings: [{ name: "history", kind: "xcom", task_id: "work.produce" }],
        }),
        responder,
      );

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        subject: "Ship after 2 runs?",
      });
      expect(requestsOf(result, "GetXCom")).toEqual([]);
    });

    it("lets an operator task in a loop body read its loop", async () => {
      const review = testDag.taskGroup("review");
      review.task(
        "check",
        approval({ subject: async () => `Iteration ${(await getLoop()).index}?` }),
      );
      review.loop({ maxIterations: 3 });
      const responder: Responder = (msgType) =>
        msgType === "CreateHITLDetailPayload" ? HITL_CREATED : { body: null };

      const result = await driveSupervisor(
        makeStartupDetails("review.check", "test_dag", "r1", {
          loop: loopContext(1, { node_id: "review", terminal_task_id: "review.check" }),
        }),
        responder,
      );

      expect(requestsOf(result, "CreateHITLDetailPayload")[0]).toMatchObject({
        subject: "Iteration 1?",
      });
    });

    it("hands a task outside the loop every iteration of a body task, read on demand", async () => {
      const seen: { history?: XComSequence<Metrics> } = {};
      declareRefine(seen);
      const values = [
        { estimate: 1.5, error: 0.25 },
        { estimate: 1.4167, error: 0.007 },
      ];
      const responder: Responder = (msgType, body) => {
        if (msgType === "GetXComCount") return { body: { type: "XComCountResponse", len: 2 } };
        if (msgType === "GetXComSequenceItem") {
          const offset = body["offset"] as number;
          return {
            body: { type: "XComSequenceIndexResult", root: values.at(offset) },
          };
        }
        if (msgType === "GetXComSequenceSlice") {
          return { body: { type: "XComSequenceSliceResult", root: values } };
        }
        return { body: null };
      };

      const result = await driveSupervisor(
        makeStartupDetails("report", "test_dag", "r1", {
          arg_bindings: [{ name: "history", kind: "xcom", task_id: "refine.evaluate" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({
        value: { iterations: 2, last: values[1], all: values },
      });
      // A plain GetXCom of a loop task from outside the loop is refused by the server.
      expect(requestsOf(result, "GetXCom")).toEqual([]);
      expect(requestsOf(result, "GetXComCount")).toEqual([
        expect.objectContaining({
          task_id: "refine.evaluate",
          key: "return_value",
          previous_iteration: false,
        }),
      ]);
      expect(requestsOf(result, "GetXComSequenceItem")[0]).toMatchObject({ offset: -1 });
      expect(requestsOf(result, "GetXComSequenceSlice")[0]).toMatchObject({
        start: null,
        stop: null,
        step: null,
      });
    });

    it("iterates a sequence, and reports an index past its end", async () => {
      const seen: { history?: XComSequence<number> } = {};
      const group = testDag.taskGroup("g");
      const leaf = group.task("leaf", async () => 1);
      const loop = group.loop({ maxIterations: 2 });
      testDag.task(
        "collect",
        async ({ all }: { all: XComSequence<number> }) => {
          seen.history = all;
          const read: number[] = [];
          for await (const value of all) read.push(value);
          await all.length();
          await all.length();
          await expect(all.at(5)).rejects.toThrow(/has no value at index 5/);
          await expect(all.at(0.5)).rejects.toThrow(RangeError);
          await expect(all.slice(0.5)).rejects.toThrow(RangeError);
          return read;
        },
        { all: loop.all(leaf) },
      );
      const responder: Responder = (msgType, body) => {
        if (msgType === "GetXComCount") return { body: { type: "XComCountResponse", len: 2 } };
        if (msgType === "GetXComSequenceSlice") {
          return { body: { type: "XComSequenceSliceResult", root: [0, 10] } };
        }
        if (msgType === "GetXComSequenceItem") {
          const offset = body["offset"] as number;
          return offset < 2
            ? { body: { type: "XComSequenceIndexResult", root: offset * 10 } }
            : { body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND", detail: { offset } } };
        }
        return { body: null };
      };

      const result = await driveSupervisor(
        makeStartupDetails("collect", "test_dag", "r1", {
          arg_bindings: [{ name: "all", kind: "xcom", task_id: "g.leaf" }],
        }),
        responder,
      );

      expect(result.firstResponse!.body).toMatchObject({ type: "SucceedTask" });
      expect(requestsOf(result, "SetXCom")[0]).toMatchObject({ value: [0, 10] });
      // Iterating reads every value with one call, not one per value.
      expect(requestsOf(result, "GetXComSequenceSlice")).toHaveLength(1);
      // The length is asked for once however often the sequence is read.
      expect(requestsOf(result, "GetXComCount")).toHaveLength(1);
    });

    it("throws from getLoop() in a task outside any loop", async () => {
      let error: unknown;
      testDag.task("plain", async () => {
        error = await getLoop().catch((err: unknown) => err);
      });

      await driveSupervisor(makeStartupDetails("plain"));

      expect(String(error)).toMatch(/task "plain" of Dag "test_dag", which is not in a loop/);
    });
  });

  describe("retry policies", () => {
    class RateLimitError extends Error {}
    class AuthError extends Error {}
    class BusyError extends Error {}

    const dagPolicy = RetryPolicy.chain(
      RetryPolicy.rules(
        RetryRule.on(AuthError, RetryDecision.fail("bad credentials")),
        RetryRule.on(RateLimitError, RetryDecision.retry({ delay: 4, reason: "rate limited" })),
      ),
    );

    /** A Dag whose tasks use `retryPolicy` unless they set their own. */
    function declareDag(retryPolicy: RetryPolicy = dagPolicy): void {
      testDag = new Dag("test_dag", { retryPolicy });
      bundle = new Bundle(testDag, otherDag);
    }

    const retryable = { should_retry: true, max_tries: 3 };

    it("retries with the delay and the reason of the Dag's policy", async () => {
      declareDag();
      testDag.task("call", async () => {
        throw new RateLimitError("429 slow down");
      });

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expect(result.firstResponse!.body).toMatchObject({
        type: "RetryTask",
        retry_delay_seconds: 4,
        retry_reason: "RetryRules: rate limited",
      });
      expect(result.logRecords).toContainEqual(
        expect.objectContaining({
          event: "[ts-sdk.runtime] Retry policy decision",
          action: "retry",
          reason: "RetryRules: rate limited",
        }),
      );
    });

    it("fails at once, with the reason, though the task has retries left", async () => {
      declareDag();
      testDag.task("call", async () => {
        throw new AuthError("bad key");
      });

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expect(result.firstResponse!.body).toMatchObject({
        type: "TaskState",
        state: "failed",
        retry_reason: "RetryRules: bad credentials",
      });
    });

    it("uses what the task sets in place of the Dag's policy", async () => {
      declareDag();
      testDag.task(
        "call",
        async () => {
          throw new RateLimitError("429");
        },
        undefined,
        { retryPolicy: RetryPolicy.rules(RetryRule.otherwise(RetryDecision.fail("own rule"))) },
      );

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expect(result.firstResponse!.body).toMatchObject({
        type: "TaskState",
        state: "failed",
        retry_reason: "own rule",
      });
    });

    it("applies only the task's retries to a task that opted out with none", async () => {
      declareDag();
      testDag.task(
        "call",
        async () => {
          throw new AuthError("bad key");
        },
        undefined,
        { retryPolicy: RetryPolicy.none() },
      );

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expectFailureLogged(result, "RetryTask", "bad key");
      expect(
        result.logRecords.some((r) => String(r["event"]).includes("Retry policy decision")),
      ).toBe(false);
    });

    it("fails a FailTaskError without asking the policy", async () => {
      const policy = vi.fn(() => RetryDecision.retry({ reason: "must not run" }));
      declareDag(policy);
      testDag.task("call", async () => {
        throw new FailTaskError("REGION is not set");
      });

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expectFailureLogged(result, "TaskState", "REGION is not set");
      expect(policy).not.toHaveBeenCalled();
    });

    it("falls back to the task's retries when the policy throws", async () => {
      declareDag(() => {
        throw new Error("bug in the policy");
      });
      testDag.task("call", async () => {
        throw new Error("boom");
      });

      const result = await driveSupervisor(makeStartupDetails("call", "test_dag", "r1", retryable));

      expectFailureLogged(result, "RetryTask", "boom");
    });

    it("consults the policy for a task whose arguments cannot be bound", async () => {
      const seen: unknown[] = [];
      declareDag((error) => {
        seen.push(error);
        return RetryDecision.retry({ reason: "upstream was empty" });
      });
      testDag.task("call", async () => "should not run");

      const result = await driveSupervisor(
        makeStartupDetails("call", "test_dag", "r1", {
          ...retryable,
          arg_bindings: [{ name: "totals", kind: "xcom", task_id: "make_totals" }],
        }),
        (msgType) =>
          msgType === "GetXCom"
            ? { body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "RetryTask",
        retry_reason: "upstream was empty",
      });
      expect(seen[0]).toBeInstanceOf(Error);
    });

    it("consults the policy for a failure an operator reports as a message", async () => {
      const seen: unknown[] = [];
      declareDag((error) => {
        seen.push(error);
        return RetryDecision.fail("operator failed");
      });
      testDag.task(triggerDagRun({ dagId: "downstream", failWhenDagIsPaused: true }), undefined, {
        taskId: "trigger",
      });

      const result = await driveSupervisor(
        makeStartupDetails("trigger", "test_dag", "r1", retryable),
        (msgType) =>
          msgType === "GetDag"
            ? { body: { type: "DagResult", dag_id: "downstream", is_paused: true } }
            : null,
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "TaskState",
        state: "failed",
        retry_reason: "operator failed",
      });
      expect(seen[0]).toBeInstanceOf(Error);
      expect((seen[0] as Error).message).toBe("Dag downstream is paused");
    });

    describe("of a loop's gate", () => {
      const loop = {
        node_id: "g",
        index: 1,
        max_iterations: 3,
        terminal_task_id: "g.leaf",
        terminal_is_mapped: false,
        region_id: "0192f0c0-0000-7000-8000-000000000001",
        trajectory: 0,
      };

      it("is asked with what the until handler threw, as for any task", async () => {
        declareDag(RetryPolicy.rules(RetryRule.on(BusyError, RetryDecision.fail("gate policy"))));
        const group = testDag.taskGroup("g");
        group.task("leaf", async () => 1);
        group.loop(
          async () => {
            throw new BusyError("cannot decide");
          },
          {},
          { maxIterations: 3 },
        );

        const result = await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", { ...retryable, loop }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          retry_reason: "gate policy",
        });
      });

      it("gets a string the until handler threw as it was thrown", async () => {
        const seen: unknown[] = [];
        declareDag((error) => {
          seen.push(error);
          return RetryDecision.fail("gate policy");
        });
        const group = testDag.taskGroup("g");
        group.task("leaf", async () => 1);
        group.loop(() => Promise.reject("cannot decide"), {}, { maxIterations: 3 });

        await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", { ...retryable, loop }),
        );

        expect(seen).toEqual(["cannot decide"]);
      });

      it("asks the policy once when the execution timeout fires while the handler is failing", async () => {
        const policy = vi.fn(() => RetryDecision.retry({ delay: 1, reason: "timed out" }));
        declareDag(policy);
        const group = testDag.taskGroup("g");
        group.task("leaf", async () => 1);
        group.loop(
          () =>
            new Promise<never>((_, reject) => {
              const { signal } = getContext();
              signal.addEventListener("abort", () => reject(new BusyError("aborted")));
            }),
          {},
          { maxIterations: 3 },
        );

        const result = await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", {
            ...retryable,
            loop,
            execution_timeout: 0.05,
          }),
        );

        expect(policy).toHaveBeenCalledOnce();
        expect(policy.mock.calls[0]).toEqual([expect.any(TaskTimeoutError), expect.anything()]);
        expect(result.firstResponse!.body).toMatchObject({
          type: "RetryTask",
          retry_reason: "timed out",
        });
        expect(
          result.logRecords.filter((r) => r["event"] === "[ts-sdk.runtime] Retry policy decision"),
        ).toHaveLength(1);
      });

      it("is not asked for a failure that a retry cannot fix", async () => {
        const policy = vi.fn(() => RetryDecision.retry({ reason: "must not run" }));
        declareDag(policy);
        const group = testDag.taskGroup("g");
        group.task("leaf", async () => 1);
        group.loop(async () => untyped<LoopDecision>(1), {}, { maxIterations: 3 });

        const result = await driveSupervisor(
          makeStartupDetails("g.__loop_gate", "test_dag", "r1", { ...retryable, loop }),
        );

        expect(result.firstResponse!.body).toMatchObject({ type: "TaskState", state: "failed" });
        expect(result.firstResponse!.body).not.toHaveProperty("retry_reason");
        expect(policy).not.toHaveBeenCalled();
      });
    });

    describe("that reschedules", () => {
      const busy = RetryPolicy.rules(
        RetryRule.on(
          BusyError,
          RetryDecision.reschedule({ delay: 3, maxReschedules: 2, reason: "still busy" }),
        ),
      );

      function declareBusyTask(retryPolicy: RetryPolicy = busy, retries?: number): void {
        testDag.task(
          "busy",
          async () => {
            throw new BusyError("no capacity");
          },
          undefined,
          { retryPolicy, ...(retries !== undefined && { retries }) },
        );
      }

      it("asks Airflow to run the task again after the delay, without using a retry", async () => {
        declareBusyTask(busy, 1);
        const before = Date.now();

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", { ...retryable, task_reschedule_count: 1 }),
        );

        const body = result.firstResponse!.body as Record<string, string>;
        expect(body).toMatchObject({ type: "RescheduleTask", state: "up_for_reschedule" });
        expect(body).not.toHaveProperty("retry_reason");
        expect(Date.parse(body["reschedule_date"]!) - before).toBeGreaterThanOrEqual(3000);
        expect(Date.parse(body["reschedule_date"]!) - before).toBeLessThan(10_000);
        expect(requestsOf(result, "SetXCom")).toEqual([]);
      });

      it("falls back to the retry logic, with the bound as the reason, once it is reached", async () => {
        declareBusyTask(busy, 1);

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", { ...retryable, task_reschedule_count: 2 }),
        );

        expect(result.firstResponse!.body).toMatchObject({
          type: "RetryTask",
          retry_reason: "Reschedule limit reached (max_reschedules=2): still busy",
        });
      });

      it("asks the supervisor when the first reschedule started, for a timeout", async () => {
        declareBusyTask(
          RetryPolicy.rules(
            RetryRule.on(BusyError, RetryDecision.reschedule({ rescheduleTimeout: 3600 })),
          ),
          1,
        );

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", {
            should_retry: false,
            max_tries: 1,
            task_reschedule_count: 4,
          }),
          (msgType) =>
            msgType === "GetTaskRescheduleStartDate"
              ? {
                  body: {
                    type: "TaskRescheduleStartDate",
                    start_date: new Date(Date.now() - 2 * 3600_000).toISOString(),
                  },
                }
              : null,
        );

        expect(requestsOf(result, "GetTaskRescheduleStartDate")).toEqual([
          { type: "GetTaskRescheduleStartDate", ti_id: "ti-1", try_number: 1 },
        ]);
        expect(result.firstResponse!.body).toMatchObject({
          type: "TaskState",
          state: "failed",
          retry_reason:
            "Reschedule limit reached (reschedule_timeout=1:00:00): Matched rule for BusyError",
        });
      });

      it("keeps the retry logic, with no reason, when that request fails", async () => {
        declareBusyTask(
          RetryPolicy.rules(
            RetryRule.on(BusyError, RetryDecision.reschedule({ rescheduleTimeout: 3600 })),
          ),
        );

        const result = await driveSupervisor(
          makeStartupDetails("busy", "test_dag", "r1", { ...retryable, task_reschedule_count: 1 }),
          (msgType) =>
            msgType === "GetTaskRescheduleStartDate"
              ? { body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }
              : null,
        );

        expectFailureLogged(result, "RetryTask", "no capacity");
      });
    });

    it("still evaluates the policy after the task timed out", async () => {
      const seen: unknown[] = [];
      declareDag((error) => {
        seen.push(error);
        return RetryDecision.retry({ delay: 1, reason: "timed out" });
      });
      testDag.task("slow", () => {
        return new Promise<never>((_, reject) => {
          const { signal } = getContext();
          signal.addEventListener("abort", () => reject(signal.reason as Error));
        });
      });

      const result = await driveSupervisor(
        makeStartupDetails("slow", "test_dag", "r1", { ...retryable, execution_timeout: 0.05 }),
      );

      expect(seen[0]).toBeInstanceOf(TaskTimeoutError);
      expect(result.firstResponse!.body).toMatchObject({
        type: "RetryTask",
        retry_delay_seconds: 1,
        retry_reason: "timed out",
      });
    });

    it("is asked about the error of a task Airflow stopped, as Python's is", async () => {
      const policy = vi.fn((error: unknown) =>
        RetryDecision.fail(`stopped: ${(error as Error).message}`),
      );
      declareDag(policy);
      testDag.task("stopped", async () => {
        process.emit("SIGTERM");
        throw new Error("interrupted");
      });

      const result = await driveSupervisor(
        makeStartupDetails("stopped", "test_dag", "r1", retryable),
      );

      expect(result.firstResponse!.body).toMatchObject({
        type: "TaskState",
        state: "failed",
        retry_reason: "stopped: interrupted",
      });
      expect(policy).toHaveBeenCalledOnce();
    });

    it("leaves a stub TaskHandler to the task's retries, since it can have no policy", async () => {
      declareDag();
      bundle.register(
        new TaskHandler("py_dag", "work", async () => {
          throw new RateLimitError("429");
        }),
      );

      const result = await driveSupervisor(makeStartupDetails("work", "py_dag", "r1", retryable));

      expectFailureLogged(result, "RetryTask", "429");
    });
  });
});
