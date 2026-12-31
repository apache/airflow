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

import { afterEach, describe, it, expect, vi } from "vitest";
import { ConnectionNotFoundError } from "../../src/sdk/client.js";
import { NEVER_EXPIRE } from "../../src/sdk/client-types.js";
import {
  createCoordinatorClient,
  type CoordinatorClientOptions,
} from "../../src/coordinator/client.js";
import type { CommChannel } from "../../src/coordinator/comm-channel.js";
import type { TaskClient } from "../../src/sdk/client.js";
import type { GetXComOpts, SetXComOpts } from "../../src/sdk/client-types.js";
import type { TaskContext } from "../../src/sdk/task.js";
import { fakeOf, untyped } from "../helpers/casts.js";

const RETENTION_ENV_VAR = "AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS";

function fakeComm(frames: { body: unknown; error?: unknown }[]): CommChannel {
  const replies = frames.map((frame, id) => ({ id, isResponse: true, ...frame }));
  return fakeOf<CommChannel>({ request: async () => replies.shift()! });
}

const FAKE_CTX: TaskContext = {
  dagId: "d",
  taskId: "t",
  runId: "r",
  tryNumber: 1,
  mapIndex: -1,
  expandedTiCount: null,
  dagRun: {
    dagId: "d",
    runId: "r",
    logicalDate: null,
    dataIntervalStart: null,
    dataIntervalEnd: null,
    runAfter: new Date("2026-01-01T00:00:00Z"),
    runType: "manual",
    conf: {},
  },
  signal: new AbortController().signal,
};

const FAKE_TI_ID = "01890f3e-0000-7000-8000-000000000001";

function client(frames: { body: unknown; error?: unknown }[]) {
  return createCoordinatorClient(fakeComm(frames), FAKE_CTX, FAKE_TI_ID);
}

const MAPPED_CTX: TaskContext = { ...FAKE_CTX, mapIndex: 3 };

type XComOpts = Pick<SetXComOpts, "key" | "dagId" | "runId" | "taskId" | "mapIndex">;

/** Each XCom call that takes a target, with the reply the supervisor gives it. */
const XCOM_CALLS = [
  [
    "getXCom",
    { type: "XComResult", key: "k", value: null },
    // getXCom requires a taskId; a case may still override it.
    (c: TaskClient, o: XComOpts) => c.getXCom({ taskId: "up", ...o } as GetXComOpts),
  ],
  ["setXCom", null, (c: TaskClient, o: XComOpts) => c.setXCom({ ...o, value: 1 })],
] as const;

/** Captures the request bodies sent, answering each one with `reply`. */
function recordingClient(
  reply: unknown = null,
  ctx: TaskContext = FAKE_CTX,
  options: CoordinatorClientOptions = {},
) {
  const sent: Record<string, unknown>[] = [];
  const comm = fakeOf<CommChannel>({
    request: async (body: Record<string, unknown>) => {
      sent.push(body);
      return { id: 0, isResponse: true, body: reply };
    },
  });
  return { client: createCoordinatorClient(comm, ctx, FAKE_TI_ID, null, options), sent };
}

describe("getVariable not-found contract", () => {
  it("returns null for the exact VARIABLE_NOT_FOUND code", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "VARIABLE_NOT_FOUND" } }]);
    expect(await c.getVariable("x")).toBeNull();
  });

  it("throws for a non-not-found ErrorResponse", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }]);
    await expect(c.getVariable("x")).rejects.toThrow(/API_SERVER_ERROR/);
  });

  it("does NOT treat a value that merely contains 'NOT_FOUND' as absence", async () => {
    const c = client([{ body: { type: "VariableResult", key: "x", value: "NOT_FOUND_LOL" } }]);
    expect(await c.getVariable("x")).toBe("NOT_FOUND_LOL");
  });

  it("does NOT treat an error code merely containing the substring as not-found", async () => {
    // "SOMETHING_NOT_FOUND_ISH" is not in the exact set → must throw.
    const c = client([{ body: { type: "ErrorResponse", error: "SOMETHING_NOT_FOUND_ISH" } }]);
    await expect(c.getVariable("x")).rejects.toThrow();
  });
});

describe("getVariableOrThrow", () => {
  it("returns the value when present", async () => {
    const c = client([{ body: { type: "VariableResult", key: "x", value: "v" } }]);
    expect(await c.getVariableOrThrow("x")).toBe("v");
  });

  it("throws VariableNotFoundError on missing key", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "VARIABLE_NOT_FOUND" } }]);
    await expect(c.getVariableOrThrow("x")).rejects.toThrow(/Variable not found: x/);
  });
});

describe("setVariable", () => {
  it("sends the description the caller gave", async () => {
    const { client: c, sent } = recordingClient();

    await c.setVariable("threshold", "42", "rows above this take the slow path");

    expect(sent[0]).toEqual({
      type: "PutVariable",
      key: "threshold",
      value: "42",
      description: "rows above this take the slow path",
    });
  });

  it("sends description as null when the caller gives none", async () => {
    const { client: c, sent } = recordingClient();

    await c.setVariable("threshold", "42");

    expect(sent[0]).toEqual({
      type: "PutVariable",
      key: "threshold",
      value: "42",
      description: null,
    });
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["number", 42],
  ])("rejects a %s value without sending a request", async (_label, value) => {
    const { client: c, sent } = recordingClient();
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    await expect(c.setVariable("threshold", value)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });
});

describe("deleteVariable", () => {
  it("sends DeleteVariable and resolves on the supervisor's OKResponse", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.deleteVariable("threshold")).resolves.toBeUndefined();

    expect(sent[0]).toEqual({ type: "DeleteVariable", key: "threshold" });
  });
});

describe("skipDownstreamTasks", () => {
  it("sends SkipDownstreamTasks with the task ids", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.skipDownstreamTasks(["load_fallback"]);

    expect(sent).toEqual([{ type: "SkipDownstreamTasks", tasks: ["load_fallback"] }]);
  });

  it("sends nothing for an empty list", async () => {
    const { client: c, sent } = recordingClient();

    await c.skipDownstreamTasks([]);

    expect(sent).toEqual([]);
  });
});

describe("writes do not read a supervisor 404 as absence", () => {
  it.each([
    ["setVariable", "PutVariable", (c: TaskClient) => c.setVariable("k", "v")],
    ["deleteVariable", "DeleteVariable", (c: TaskClient) => c.deleteVariable("k")],
    ["setXCom", "SetXCom", (c: TaskClient) => c.setXCom({ key: "k", value: 1 })],
    [
      "taskStateStore.set",
      "SetTaskStateStore",
      (c: TaskClient) => c.taskStateStore.set("k", 1, { retention: 60 }),
    ],
    [
      "taskStateStore.delete",
      "DeleteTaskStateStore",
      (c: TaskClient) => c.taskStateStore.delete("k"),
    ],
    ["taskStateStore.clear", "ClearTaskStateStore", (c: TaskClient) => c.taskStateStore.clear()],
  ])("%s rejects", async (_name, op, call) => {
    const c = client([
      { body: null, error: { error: "API_SERVER_ERROR", detail: { status_code: 404 } } },
    ]);
    await expect(call(c)).rejects.toThrow(`${op} failed: API_SERVER_ERROR`);
  });
});

describe("supervisor error detail", () => {
  const detail = { status_code: 500, message: "Server returned error" };

  it.each([
    ["frame error", { body: null, error: { error: "API_SERVER_ERROR", detail } }],
    ["ErrorResponse body", { body: { type: "ErrorResponse", error: "API_SERVER_ERROR", detail } }],
  ])("is kept in the thrown message for a %s", async (_name, frame) => {
    const c = client([frame]);
    await expect(c.setVariable("k", "v")).rejects.toThrow(
      `PutVariable failed: API_SERVER_ERROR ${JSON.stringify(detail)}`,
    );
  });
});

describe("getXCom not-found contract", () => {
  it("returns null for the exact XCOM_NOT_FOUND code", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } }]);
    expect(await c.getXCom({ key: "k", taskId: "up" })).toBeNull();
  });
});

describe("XCom key", () => {
  it("defaults to return_value for getXCom and setXCom", async () => {
    const { client: c, sent } = recordingClient({
      type: "XComResult",
      key: "return_value",
      value: 1,
    });

    await c.getXCom({ taskId: "up" });
    await c.setXCom({ value: 1 });

    expect(sent.map((m) => [m.type, m.key])).toEqual([
      ["GetXCom", "return_value"],
      ["SetXCom", "return_value"],
    ]);
  });
});

describe("getXCom map index", () => {
  it("defaults to null, even for the running task's own XCom", async () => {
    const { client: c, sent } = recordingClient(
      { type: "XComResult", key: "k", value: null },
      MAPPED_CTX,
    );

    await c.getXCom({ key: "k", taskId: "t" });

    expect(sent[0]).toMatchObject({ task_id: "t", map_index: null });
  });

  it("rejects a missing taskId without sending a request", async () => {
    const { client: c, sent } = recordingClient({ type: "XComResult", key: "k", value: null });

    await expect(c.getXCom({ key: "k" } as GetXComOpts)).rejects.toThrow(TypeError);

    expect(sent).toHaveLength(0);
  });

  it("sends a map index as given", async () => {
    const { client: c, sent } = recordingClient({ type: "XComResult", key: "k", value: null });

    await c.getXCom({ key: "k", taskId: "up", mapIndex: -1 });
    await c.getXCom({ key: "k", taskId: "up", mapIndex: 2 });

    expect(sent.map((m) => m.map_index)).toEqual([-1, 2]);
  });

  it("returns a mapped task's result as an array", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: [1, 2] } }]);

    expect(await c.getXCom({ key: "k", taskId: "up" })).toEqual([1, 2]);
  });
});

describe("getXComEntry", () => {
  // `getXCom` answers null for an absent row and a stored null alike, which is
  // the friendlier shape for handler code but cannot drive a decision between
  // the two. Argument binding needs both: an upstream that pushed no output
  // fails the task, while one that pushed null binds null.
  it("reports an absent row as not found", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "XCOM_NOT_FOUND" } }]);
    expect(await c.getXComEntry({ key: "k", taskId: "up" })).toEqual({ found: false, value: null });
  });

  it("reports a stored null as found", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: null } }]);
    expect(await c.getXComEntry({ key: "k", taskId: "up" })).toEqual({ found: true, value: null });
  });

  it("reports a stored value as found", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: { orders: 12 } } }]);
    expect(await c.getXComEntry({ key: "k", taskId: "up" })).toEqual({
      found: true,
      value: { orders: 12 },
    });
  });

  it("is what getXCom reads, so both see one round-trip", async () => {
    const c = client([{ body: { type: "XComResult", key: "k", value: false } }]);
    // `false` also pins that getXCom's `?? null` does not flatten a falsy value.
    expect(await c.getXCom({ key: "k", taskId: "up" })).toBe(false);
  });
});

describe("client is bound to TaskContext", () => {
  it("defaults dag/task/run + map_index from ctx; allows override", async () => {
    const sent: Record<string, unknown>[] = [];
    const recordingComm = fakeOf<CommChannel>({
      request: async (b: Record<string, unknown>) => {
        sent.push(b);
        return { id: 0, isResponse: true, body: null };
      },
    });
    const c = createCoordinatorClient(recordingComm, FAKE_CTX, FAKE_TI_ID);

    await c.setXCom({ key: "echo", value: 1 });
    await c.setXCom({
      key: "echo",
      value: 2,
      dagId: "other",
      taskId: "up",
      runId: "rX",
    });

    expect(sent[0]).toMatchObject({
      type: "SetXCom",
      key: "echo",
      value: 1,
      dag_id: "d",
      task_id: "t",
      run_id: "r",
      map_index: null,
    });
    expect(sent[1]).toMatchObject({
      dag_id: "other",
      task_id: "up",
      run_id: "rX",
    });
  });

  it("defaults getXCom dag and run from ctx with snake_case wire names", async () => {
    const sent: Record<string, unknown>[] = [];
    const recordingComm = fakeOf<CommChannel>({
      request: async (b: Record<string, unknown>) => {
        sent.push(b);
        return { id: 0, isResponse: true, body: { type: "XComResult", key: b.key, value: null } };
      },
    });
    // A mapped ctx, to prove getXCom does not default to the running task's map index.
    const mappedCtx: TaskContext = { ...FAKE_CTX, mapIndex: 3 };
    const c = createCoordinatorClient(recordingComm, mappedCtx, FAKE_TI_ID);

    await c.getXCom({ key: "k", taskId: "up" });

    expect(sent[0]).toEqual({
      type: "GetXCom",
      key: "k",
      dag_id: "d",
      task_id: "up",
      run_id: "r",
      map_index: null,
      include_prior_dates: false,
    });
  });

  it("maps camelCase public XCom options to snake_case supervisor fields", async () => {
    const sent: Record<string, unknown>[] = [];
    const recordingComm = fakeOf<CommChannel>({
      request: async (b: Record<string, unknown>) => {
        sent.push(b);
        // setXCom expects body=null; getXCom expects an XComResult.
        return b.type === "GetXCom"
          ? { id: 0, isResponse: true, body: { type: "XComResult", key: b.key, value: null } }
          : { id: 0, isResponse: true, body: null };
      },
    });
    // ctx with a real map index, to prove -1 from opts wins over a
    // mapped ctx value (caller is explicitly asking "the non-mapped row").
    const mappedCtx: TaskContext = { ...FAKE_CTX, mapIndex: 3 };
    const c = createCoordinatorClient(recordingComm, mappedCtx, FAKE_TI_ID);

    await c.setXCom({ key: "k", value: 1, mapIndex: -1 });
    await c.setXCom({ key: "k", value: 2, mapIndex: null });
    await c.getXCom({
      key: "k",
      dagId: "other_dag",
      taskId: "upstream",
      runId: "manual__1",
      mapIndex: 2,
      includePriorDates: true,
    });
    await c.setXCom({ key: "k", value: 3, mapIndex: 5 });

    expect(sent[0]).toMatchObject({ type: "SetXCom", map_index: null });
    expect(sent[1]).toMatchObject({ type: "SetXCom", map_index: null });
    expect(sent[2]).toMatchObject({
      type: "GetXCom",
      dag_id: "other_dag",
      task_id: "upstream",
      run_id: "manual__1",
      map_index: 2,
      include_prior_dates: true,
    });
    expect(sent[3]).toMatchObject({ type: "SetXCom", map_index: 5 });
  });
});

describe("setXCom map index default", () => {
  it.each([
    ["the running task", {}, 3],
    ["the running task named explicitly", { dagId: "d", taskId: "t", runId: "r" }, 3],
    ["another task", { taskId: "extract" }, null],
    ["another Dag", { dagId: "other_dag" }, null],
    ["another run", { runId: "manual__1" }, null],
    ["another task with an explicit mapIndex", { taskId: "extract", mapIndex: 2 }, 2],
    ["another task with mapIndex 0", { taskId: "extract", mapIndex: 0 }, 0],
    ["the running task with mapIndex null", { mapIndex: null }, null],
    ["the running task with null target ids", { dagId: null, taskId: null, runId: null }, 3],
  ] as [string, Omit<XComOpts, "key">, number | null][])(
    "from a mapped task targeting %s sends map_index %s",
    async (_label, target, expected) => {
      const { client: c, sent } = recordingClient(null, MAPPED_CTX);

      await c.setXCom({ key: "k", value: 1, ...target });

      expect(sent[0]).toMatchObject({ map_index: expected });
    },
  );
});

describe("setXCom Dag result flag", () => {
  const RESULT = { returnsDagResult: true };

  it.each([
    ["the running task", {}],
    ["the running task named explicitly", { dagId: "d", taskId: "t", runId: "r" }],
    ["the running task with null target ids", { dagId: null, taskId: null, runId: null }],
  ] as [string, Omit<XComOpts, "key">][])(
    "marks an XCom written for %s",
    async (_label, target) => {
      const { client: c, sent } = recordingClient(null, FAKE_CTX, RESULT);

      await c.setXCom({ key: "return_value", value: 16, ...target });

      expect(sent[0]).toMatchObject({ type: "SetXCom", dag_result: true });
    },
  );

  it.each([
    ["another task", { taskId: "extract" }],
    ["another Dag", { dagId: "other_dag" }],
    ["another run", { runId: "manual__1" }],
  ] as [string, Omit<XComOpts, "key">][])(
    "leaves an XCom written for %s unmarked",
    async (_label, target) => {
      const { client: c, sent } = recordingClient(null, FAKE_CTX, RESULT);

      await c.setXCom({ key: "k", value: 1, ...target });

      expect(sent[0]).not.toHaveProperty("dag_result");
    },
  );

  it.each([
    ["without options", {}],
    ["with the flag false", { returnsDagResult: false }],
  ])("sends no flag %s", async (_label, options) => {
    const { client: c, sent } = recordingClient(null, FAKE_CTX, options);

    await c.setXCom({ key: "return_value", value: 16 });

    expect(sent[0]).not.toHaveProperty("dag_result");
  });

  it("marks an instance of a mapped task along with its map index", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX, RESULT);

    await c.setXCom({ key: "return_value", value: 16 });

    expect(sent[0]).toMatchObject({ dag_result: true, map_index: 3 });
  });
});

describe("XCom key and map index guards", () => {
  describe.each(XCOM_CALLS)("%s", (_name, reply, call) => {
    it.each([
      ["an empty key", { key: "" }, RangeError],
      ["a numeric key", { key: 1 }, TypeError],
      ["a fractional mapIndex", { key: "k", mapIndex: 1.5 }, RangeError],
      ["a NaN mapIndex", { key: "k", mapIndex: Number.NaN }, RangeError],
      ["an Infinity mapIndex", { key: "k", mapIndex: Number.POSITIVE_INFINITY }, RangeError],
      ["a string mapIndex", { key: "k", mapIndex: "1" }, TypeError],
      ["a numeric dagId", { key: "k", dagId: 1 }, TypeError],
      ["a numeric taskId", { key: "k", taskId: 1 }, TypeError],
      ["an empty runId", { key: "k", runId: "" }, RangeError],
    ] as [string, unknown, ErrorConstructor][])(
      "rejects %s without sending a request",
      async (_label, opts, errorType) => {
        const { client: c, sent } = recordingClient(reply);

        await expect(call(c, opts as XComOpts)).rejects.toThrow(errorType);

        expect(sent).toHaveLength(0);
      },
    );
  });
});

describe("getConnection", () => {
  it("maps wire snake_case connection fields to public camelCase fields", async () => {
    const c = client([
      {
        body: {
          type: "ConnectionResult",
          conn_id: "warehouse",
          conn_type: "postgres",
          host: "db.local",
          schema: "analytics",
          login: "airflow",
          password: "secret",
          port: 5432,
          extra: "{}",
        },
      },
    ]);

    await expect(c.getConnection("warehouse")).resolves.toEqual({
      id: "warehouse",
      type: "postgres",
      host: "db.local",
      schema: "analytics",
      login: "airflow",
      password: "secret",
      port: 5432,
      extra: "{}",
    });
  });

  it("coerces absent optional wire fields to null public fields", async () => {
    const c = client([
      { body: { type: "ConnectionResult", conn_id: "bare", conn_type: "generic" } },
    ]);

    await expect(c.getConnection("bare")).resolves.toEqual({
      id: "bare",
      type: "generic",
      host: null,
      schema: null,
      login: null,
      password: null,
      port: null,
      extra: null,
    });
  });

  it("returns null for missing connections", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "CONNECTION_NOT_FOUND" } }]);
    expect(await c.getConnection("missing")).toBeNull();
  });

  it("rejects a connection result without its id and type", async () => {
    const c = client([{ body: { type: "ConnectionResult", conn_id: "bare" } }]);

    await expect(c.getConnection("bare")).rejects.toThrow(
      /the supervisor answered without a conn_id and conn_type/,
    );
  });
});

describe("getConnectionOrThrow", () => {
  it("returns the connection when present", async () => {
    const c = client([
      { body: { type: "ConnectionResult", conn_id: "warehouse", conn_type: "postgres" } },
    ]);

    await expect(c.getConnectionOrThrow("warehouse")).resolves.toMatchObject({
      id: "warehouse",
      type: "postgres",
    });
  });

  it("throws ConnectionNotFoundError on a missing connection", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "CONNECTION_NOT_FOUND" } }]);
    const result = c.getConnectionOrThrow("missing");
    await expect(result).rejects.toThrow(ConnectionNotFoundError);
    await expect(result).rejects.toThrow(/Connection not found: missing/);
  });

  it("propagates non-not-found errors instead of ConnectionNotFoundError", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }]);
    await expect(c.getConnectionOrThrow("warehouse")).rejects.toThrow(/API_SERVER_ERROR/);
  });
});

describe("setRenderedMapIndex", () => {
  it("sends SetRenderedMapIndex with the label", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX);

    await expect(c.setRenderedMapIndex("a.csv")).resolves.toBeUndefined();

    expect(sent).toEqual([{ type: "SetRenderedMapIndex", rendered_map_index: "a.csv" }]);
  });

  it("sends the label unchanged, whitespace and all", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX);

    await c.setRenderedMapIndex(" eu / uk ");

    expect(sent[0]).toMatchObject({ rendered_map_index: " eu / uk " });
  });

  it("sends every call, so the last label wins at the supervisor", async () => {
    const { client: c, sent } = recordingClient(null, MAPPED_CTX);

    await c.setRenderedMapIndex("first");
    await c.setRenderedMapIndex("second");

    expect(sent.map((m) => (m as { rendered_map_index: string }).rendered_map_index)).toEqual([
      "first",
      "second",
    ]);
  });

  it("rejects an empty label without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.setRenderedMapIndex("")).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["number", 3],
  ])("rejects a %s label without sending a request", async (_label, label) => {
    const { client: c, sent } = recordingClient();
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    await expect(c.setRenderedMapIndex(label)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });

  it("throws on an error reply", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "API_SERVER_ERROR" } }]);
    await expect(c.setRenderedMapIndex("x")).rejects.toThrow(
      /SetRenderedMapIndex failed: API_SERVER_ERROR/,
    );
  });
});

describe("taskStateStore.get", () => {
  it("sends GetTaskStateStore with the bound ti_id and returns the stored value", async () => {
    const { client: c, sent } = recordingClient({ type: "TaskStateStoreResult", value: { n: 1 } });

    await expect(c.taskStateStore.get("k")).resolves.toEqual({ n: 1 });

    expect(sent[0]).toEqual({ type: "GetTaskStateStore", ti_id: FAKE_TI_ID, key: "k" });
  });

  it("returns null for the exact TASK_STORE_NOT_FOUND code", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "TASK_STORE_NOT_FOUND" } }]);
    expect(await c.taskStateStore.get("k")).toBeNull();
  });

  it("rejects for an API_SERVER_ERROR with status 404, which is not in its absence policy", async () => {
    const c = client([
      { body: null, error: { error: "API_SERVER_ERROR", detail: { status_code: 404 } } },
    ]);
    await expect(c.taskStateStore.get("k")).rejects.toThrow(/API_SERVER_ERROR/);
  });

  it("rejects for VARIABLE_NOT_FOUND, which is not in its absence policy", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "VARIABLE_NOT_FOUND" } }]);
    await expect(c.taskStateStore.get("k")).rejects.toThrow(/VARIABLE_NOT_FOUND/);
  });

  it("rejects on an empty key without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.get("")).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });
});

describe("getVariable does not read TASK_STORE_NOT_FOUND as absence", () => {
  it("rejects for TASK_STORE_NOT_FOUND, which is not in its absence policy", async () => {
    const c = client([{ body: { type: "ErrorResponse", error: "TASK_STORE_NOT_FOUND" } }]);
    await expect(c.getVariable("k")).rejects.toThrow(/TASK_STORE_NOT_FOUND/);
  });
});

describe("taskStateStore.set retention", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("sends expires_at null for NEVER_EXPIRE", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1, { retention: NEVER_EXPIRE });

    expect(sent[0]).toEqual({
      type: "SetTaskStateStore",
      ti_id: FAKE_TI_ID,
      key: "k",
      value: 1,
      expires_at: null,
    });
  });

  it("sends now + retention for a finite retention", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1, { retention: 60 });

    expect(sent[0]).toMatchObject({ expires_at: "2026-01-01T00:01:00.000Z" });
  });

  it("sends now (expire immediately) for retention 0", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1, { retention: 0 });

    expect(sent[0]).toMatchObject({ expires_at: "2026-01-01T00:00:00.000Z" });
  });

  it.each([
    ["0", "0", null],
    ["7", "7", "2026-01-08T00:00:00.000Z"],
    ["7.0", "7.0", "2026-01-08T00:00:00.000Z"],
  ])("resolves the default_retention_days env var: %s", async (_label, raw, expected) => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
    vi.stubEnv(RETENTION_ENV_VAR, raw);
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await c.taskStateStore.set("k", 1);

    expect(sent[0]).toMatchObject({ expires_at: expected });
  });

  it.each([
    ["-1", "-1"],
    ["abc", "abc"],
    ["fractional", "7.5"],
    ["empty", ""],
  ])("rejects an invalid default_retention_days env var: %s", async (_label, raw) => {
    vi.stubEnv(RETENTION_ENV_VAR, raw);
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.set("k", 1)).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });

  it("rejects when the coordinator did not pass default_retention_days", async () => {
    vi.stubEnv(RETENTION_ENV_VAR, undefined);
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.set("k", 1)).rejects.toThrow(RETENTION_ENV_VAR);
    expect(sent).toHaveLength(0);
  });
});

describe("taskStateStore.set guards", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it.each([
    ["null", null],
    ["undefined", undefined],
    ["NaN", Number.NaN],
    ["Infinity", Number.POSITIVE_INFINITY],
    ["-Infinity", Number.NEGATIVE_INFINITY],
  ])("rejects a %s value without sending a request", async (_label, value) => {
    const { client: c, sent } = recordingClient();
    // @ts-expect-error exercising the runtime guard against an untyped caller.
    await expect(c.taskStateStore.set("k", value)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });

  it.each([
    ["negative", -1],
    ["NaN", Number.NaN],
  ])("rejects retention=%s without sending a request", async (_label, retention) => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.set("k", 1, { retention })).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });

  it("reports an overflowing retention in seconds", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.set("k", 1, { retention: 1e12 })).rejects.toThrow(
      "a retention that ends 1000000000000s from now",
    );
    expect(sent).toHaveLength(0);
  });

  it("rejects an empty key without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.set("", 1, { retention: 60 })).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });
});

describe("taskStateStore.delete", () => {
  it("sends DeleteTaskStateStore and resolves on the supervisor's OKResponse", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.delete("k")).resolves.toBeUndefined();

    expect(sent[0]).toEqual({ type: "DeleteTaskStateStore", ti_id: FAKE_TI_ID, key: "k" });
  });

  it("rejects on an empty key without sending a request", async () => {
    const { client: c, sent } = recordingClient();
    await expect(c.taskStateStore.delete("")).rejects.toThrow(RangeError);
    expect(sent).toHaveLength(0);
  });
});

describe("task state store key type guard", () => {
  it.each([
    [
      "get",
      (c: TaskClient) => {
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        return c.taskStateStore.get(undefined);
      },
    ],
    [
      "set",
      (c: TaskClient) => {
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        return c.taskStateStore.set(undefined, 1, { retention: 60 });
      },
    ],
    [
      "delete",
      (c: TaskClient) => {
        // @ts-expect-error exercising the runtime guard against an untyped caller.
        return c.taskStateStore.delete(undefined);
      },
    ],
  ])("%s rejects a non-string key without sending a request", async (_label, call) => {
    const { client: c, sent } = recordingClient();
    await expect(call(c)).rejects.toThrow(TypeError);
    expect(sent).toHaveLength(0);
  });
});

describe("taskStateStore.clear", () => {
  it("sends ClearTaskStateStore with no key and resolves on the supervisor's OKResponse", async () => {
    const { client: c, sent } = recordingClient({ type: "OKResponse", ok: true });

    await expect(c.taskStateStore.clear()).resolves.toBeUndefined();

    expect(sent[0]).toEqual({ type: "ClearTaskStateStore", ti_id: FAKE_TI_ID });
  });
});

describe("resolveArgBindings", () => {
  const DAG = { dag_id: "d", tasks: [{ __type: "operator", __var: { task_id: "t" } }] };

  function askingClient(frame: { body: unknown; error?: unknown }) {
    const requests: { body: unknown; opts: unknown }[] = [];
    const comm = untyped<CommChannel>({
      request: async (body: unknown, opts?: unknown) => {
        requests.push({ body, opts });
        return frame;
      },
    });
    return { client: createCoordinatorClient(comm, MAPPED_CTX, FAKE_TI_ID), requests };
  }

  it("sends the serialized Dag and waits with no limit of its own, as Go and Java do", async () => {
    const { client, requests } = askingClient({
      body: { type: "ArgBindingsResult", bindings: [] },
    });

    await client.resolveArgBindings(DAG);

    expect(requests).toEqual([
      {
        body: { type: "ResolveArgBindings", dag: DAG },
        opts: { timeoutMs: Number.POSITIVE_INFINITY },
      },
    ]);
  });

  it("answers the bindings the sidecar resolved", async () => {
    const bindings = [{ name: "row", kind: "literal", value: "a", apply_map: true }];
    const { client } = askingClient({ body: { type: "ArgBindingsResult", bindings } });

    expect(await client.resolveArgBindings(DAG)).toEqual({ type: "ArgBindingsResult", bindings });
  });

  it("answers how the sidecar says to end the task when it could not resolve them", async () => {
    const failed = { type: "ArgBindingsFailed", outcome: "skip", error: "c.csv is not wanted" };
    const { client } = askingClient({ body: failed });

    expect(await client.resolveArgBindings(DAG)).toEqual(failed);
  });

  it("throws on any other reply", async () => {
    const { client } = askingClient({ body: { type: "XComResult", key: "k", value: 1 } });

    await expect(client.resolveArgBindings(DAG)).rejects.toThrowError(
      'ResolveArgBindings: unexpected response type "XComResult"',
    );
  });

  it("throws on an error frame", async () => {
    const { client } = askingClient({
      body: { type: "ErrorResponse", error: "API_SERVER_ERROR", detail: { status_code: 404 } },
    });

    await expect(client.resolveArgBindings(DAG)).rejects.toThrowError(
      "ResolveArgBindings failed: API_SERVER_ERROR",
    );
  });
});
