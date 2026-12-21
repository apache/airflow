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

import { describe, expect, it } from "vitest";

import { serializeDag } from "../../src/coordinator/serde.js";
import { Dag, finalizeDag, type DagSpec } from "../../src/sdk/dag.js";
import { triggerDagRun } from "../../src/sdk/trigger-dag-run.js";
import type { Params } from "../../src/sdk/param.js";
import { untyped } from "../helpers/casts.js";

type Json = Record<string, unknown>;

function serialize(dag: Dag): Json {
  finalizeDag(dag);
  return serializeDag(dag, "", ".") as Json;
}

function taskParams(serialized: Json, taskId: string): unknown {
  const tasks = serialized["tasks"] as { __var: Json }[];
  return tasks.find(({ __var }) => __var["task_id"] === taskId)?.__var["params"];
}

const EMPTY_SCHEMA = { __type: "dict", __var: {} };
const ARG_NOT_SET = { __type: "arg_not_set", __var: null };

describe("Dag params", () => {
  it("writes no params for a Dag that declares none", () => {
    const dag = new Dag("plain");
    dag.task("only", () => {});

    const serialized = serialize(dag);

    expect(serialized["params"]).toEqual([]);
    expect(taskParams(serialized, "only")).toBeUndefined();
  });

  it("writes each param as Python's Param serializes, in declaration order", () => {
    const dag = new Dag("report", {
      params: {
        region: { value: "us", schema: { enum: ["us", "eu"] } },
        days: {
          value: 7,
          description: "Days to report",
          schema: { type: "integer", minimum: 1 },
        },
      },
    });

    expect(serialize(dag)["params"]).toEqual([
      [
        "region",
        {
          __class: "airflow.sdk.definitions.param.Param",
          default: "us",
          description: null,
          schema: { __type: "dict", __var: { enum: ["us", "eu"] } },
          source: null,
        },
      ],
      [
        "days",
        {
          __class: "airflow.sdk.definitions.param.Param",
          default: 7,
          description: "Days to report",
          schema: { __type: "dict", __var: { type: "integer", minimum: 1 } },
          source: null,
        },
      ],
    ]);
  });

  it("writes a param with no default as arg_not_set", () => {
    const dag = new Dag("report", {
      params: { owner: { required: true, schema: { type: "string" } } },
    });

    expect(serialize(dag)["params"]).toEqual([
      [
        "owner",
        {
          __class: "airflow.sdk.definitions.param.Param",
          default: ARG_NOT_SET,
          description: null,
          schema: { __type: "dict", __var: { type: "string" } },
          source: null,
        },
      ],
    ]);
  });

  it("writes a null default as null, which is not arg_not_set", () => {
    const dag = new Dag("report", {
      params: { note: { value: null, schema: { type: ["string", "null"] } } },
    });

    const param = (serialize(dag)["params"] as [string, Json][])[0]![1];

    expect(param["default"]).toBeNull();
  });

  it("encodes an object or array default the way Python's serializer does", () => {
    const dag = new Dag("report", {
      params: { filter: { value: { regions: ["us", "eu"], limit: 3 } }, ids: { value: [1, 2] } },
    });

    const params = serialize(dag)["params"] as [string, Json][];

    expect(params[0]![1]["default"]).toEqual({
      __type: "dict",
      __var: { regions: ["us", "eu"], limit: 3 },
    });
    expect(params[0]![1]["schema"]).toEqual(EMPTY_SCHEMA);
    expect(params[1]![1]["default"]).toEqual([1, 2]);
  });

  it("gives each task the Dag's params, marked as the Dag's, with its own on top", () => {
    const dag = new Dag("report", {
      params: { region: { value: "us" }, days: { value: 7 } },
    });
    dag.task("report", () => {}, undefined, {
      params: { dryRun: { value: false }, days: { value: 1, description: "Just today" } },
    });
    dag.task("other", () => {});

    const serialized = serialize(dag);
    const param = (value: unknown, source: string, description: string | null = null) => ({
      __class: "airflow.sdk.definitions.param.Param",
      default: value,
      description,
      schema: EMPTY_SCHEMA,
      source,
    });

    // A name both declare keeps the Dag's place and takes the task's param.
    expect(taskParams(serialized, "report")).toEqual([
      ["region", param("us", "dag")],
      ["days", param(1, "task", "Just today")],
      ["dryRun", param(false, "task")],
    ]);
    expect(taskParams(serialized, "other")).toEqual([
      ["region", param("us", "dag")],
      ["days", param(7, "dag")],
    ]);
    // The Dag's own params carry no source, as Python's do.
    expect((serialized["params"] as [string, Json][]).map(([, p]) => p["source"])).toEqual([
      null,
      null,
    ]);
  });

  it("writes a task's params when the Dag has none", () => {
    const dag = new Dag("report");
    dag.task("report", () => {}, undefined, { params: { dryRun: { value: false } } });

    expect(serialize(dag)["params"]).toEqual([]);
    expect(taskParams(serialize(dag), "report")).toHaveLength(1);
  });

  it("does not let a later change to the author's object reach the Dag", () => {
    const params: Record<string, { value: string }> = { region: { value: "us" } };
    const dag = new Dag("report", { params });
    params["region"]!.value = "eu";

    const param = (serialize(dag)["params"] as [string, Json][])[0]![1];

    expect(param["default"]).toBe("us");
  });
});

describe("params on every kind of task", () => {
  const param = (value: unknown, source: string) => ({
    __class: "airflow.sdk.definitions.param.Param",
    default: value,
    description: null,
    schema: EMPTY_SCHEMA,
    source,
  });

  it("gives the Dag's params to a condition, a switch, a trigger and a grouped task", () => {
    const dag = new Dag("report", { params: { region: { value: "us" } } });
    const own = { params: { dryRun: { value: false } } };
    const done = dag.task("done", () => {});
    dag.if(async () => true, undefined, { taskId: "has_rows", ...own }).whenTrue(done);
    const left = dag.task("left", () => {});
    dag.switch(async () => left, undefined, { taskId: "pick", ...own }).case(left);
    dag.task(triggerDagRun({ dagId: "downstream" }), undefined, { taskId: "trigger", ...own });
    dag.taskGroup("stage").task("grouped", () => {}, undefined, own);
    dag.taskGroup("bare").task("plain", () => {});

    const serialized = serialize(dag);

    for (const taskId of ["has_rows", "pick", "trigger", "stage.grouped"]) {
      expect(taskParams(serialized, taskId), taskId).toEqual([
        ["region", param("us", "dag")],
        ["dryRun", param(false, "task")],
      ]);
    }
    expect(taskParams(serialized, "bare.plain")).toEqual([["region", param("us", "dag")]]);
  });
});

describe("a falsy default", () => {
  it.each([
    ["0", 0],
    ["the empty string", ""],
    ["false", false],
  ])("is a default and not a required param: %s", (_label, value) => {
    const dag = new Dag("report", { schedule: "@daily", params: { falsy: { value } } });
    dag.task("only", () => {});

    const serialized = serialize(dag);
    const [, written] = (serialized["params"] as [string, Json][])[0]!;

    expect(written["default"]).toBe(value);
    expect(taskParams(serialized, "only")).toEqual([
      ["falsy", expect.objectContaining({ default: value, source: "dag" })],
    ]);
  });
});

describe("a param named __proto__", () => {
  it("is kept, in declaration order, like any other", () => {
    const params = {
      first: { value: 1 },
      ["__proto__"]: { value: "p" },
      last: { value: 3 },
    } as Params;
    expect(Object.keys(params)).toEqual(["first", "__proto__", "last"]);
    const dag = new Dag("report", { params });
    dag.task("only", () => {}, undefined, { params: { ["__proto__"]: { value: "t" } } as Params });

    const serialized = serialize(dag);

    expect((serialized["params"] as [string, Json][]).map(([name]) => name)).toEqual([
      "first",
      "__proto__",
      "last",
    ]);
    expect((serialized["params"] as [string, Json][])[1]![1]["default"]).toBe("p");
    expect(taskParams(serialized, "only")).toEqual([
      ["first", expect.objectContaining({ source: "dag" })],
      ["__proto__", expect.objectContaining({ default: "t", source: "task" })],
      ["last", expect.objectContaining({ source: "dag" })],
    ]);
  });
});

describe("a required param on a Dag", () => {
  const required: Params = { owner: { required: true } };
  const build = (spec: Record<string, unknown>) => () =>
    new Dag("report", untyped<DagSpec>({ ...spec, params: required }));

  it.each([
    ["a cron schedule", "0 6 * * *"],
    ["@daily", "@daily"],
    ["@once", "@once"],
    ["@continuous", "@continuous"],
  ])("is rejected with %s, as Python does", (_label, schedule) => {
    expect(build({ schedule })).toThrow(
      'Dag "report" is not allowed to define a Schedule, as there are required params without default values',
    );
  });

  it("is accepted with no schedule", () => {
    expect(build({})).not.toThrow();
  });

  it("is accepted with a null schedule", () => {
    expect(build({ schedule: null })).not.toThrow();
  });

  it("is not a problem for a scheduled Dag whose params all have defaults", () => {
    expect(
      () => new Dag("report", { schedule: "@daily", params: { region: { value: "us" } } }),
    ).not.toThrow();
  });

  it("does not stop a task from declaring a required param", () => {
    const dag = new Dag("report", { schedule: "@daily" });
    expect(() =>
      dag.task("report", () => {}, undefined, { params: { owner: { required: true } } }),
    ).not.toThrow();
  });
});

describe("a param that is not valid", () => {
  const build = (params: unknown) => () => new Dag("report", { params: params as Params });

  it("must be in an object of params", () => {
    expect(build([])).toThrow('params in the spec for Dag "report" must be an object');
    expect(build("us")).toThrow("must be an object of params by name");
  });

  it("must be an object", () => {
    expect(build({ region: "us" })).toThrow(
      'param "region" in the spec for Dag "report" must be an object',
    );
    expect(build({ region: null })).toThrow("must be an object");
  });

  it("needs a value or required: true", () => {
    expect(build({ region: {} })).toThrow('needs a "value", or "required: true"');
    expect(build({ region: { description: "Where" } })).toThrow('needs a "value"');
    expect(build({ region: { value: undefined } })).toThrow('needs a "value"');
  });

  it("cannot have both a value and required: true", () => {
    expect(build({ region: { value: "us", required: true } })).toThrow(
      'cannot have both a "value" and "required: true"',
    );
  });

  it("takes required only as true", () => {
    expect(build({ region: { required: false } })).toThrow('key "required" must be true');
    expect(build({ region: { value: "us", required: false } })).toThrow(
      'key "required" must be true',
    );
  });

  it("takes null as a value", () => {
    expect(build({ region: { value: null } })).not.toThrow();
  });

  it("rejects an unknown key", () => {
    expect(build({ region: { value: "us", default: "eu" } })).toThrow(
      'has an unknown key "default"',
    );
  });

  it("needs a string description and an object schema", () => {
    expect(build({ region: { value: "us", description: 3 } })).toThrow(
      'key "description" must be a string',
    );
    expect(build({ region: { value: "us", schema: "string" } })).toThrow(
      'key "schema" must be a JSON Schema object',
    );
  });

  it("rejects a schema key the server reads as the param's own", () => {
    expect(build({ region: { value: "us", schema: { description: "Where" } } })).toThrow(
      'cannot have "description"',
    );
    expect(build({ region: { value: "us", schema: { default: "us" } } })).toThrow(
      'cannot have "default"',
    );
  });

  it("needs a value JSON can carry", () => {
    expect(build({ since: { value: new Date() } })).toThrow('key "value" holds a Date');
    expect(build({ n: { value: Number.NaN } })).toThrow("which JSON cannot carry");
    expect(build({ f: { value: 1, schema: { x: () => 1 } } })).toThrow('key "schema" holds');
  });

  it("needs a name", () => {
    expect(build({ "": { value: 1 } })).toThrow("must have a non-empty name");
  });

  it("names the task when a task's params are not valid", () => {
    const dag = new Dag("report");
    expect(() =>
      dag.task("report", () => {}, undefined, { params: untyped<Params>({ days: {} }) }),
    ).toThrow('param "days" in the spec for Dag "report" task "report" needs a "value"');
  });
});
