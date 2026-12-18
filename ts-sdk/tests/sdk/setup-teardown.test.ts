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
import {
  Dag,
  finalizeDag,
  getDagTaskRecords,
  type TaskGroupRef,
  type TaskOptions,
  type TeardownOptions,
} from "../../src/sdk/dag.js";
import {
  dag as exampleDag,
  strictDag as exampleStrictDag,
} from "../../example/src/setup-teardown.js";
import { untyped } from "../helpers/casts.js";

type Json = Record<string, unknown>;

function serialize(dag: Dag): Json {
  finalizeDag(dag);
  return serializeDag(dag, "", ".") as Json;
}

function taskOf(serialized: Json, taskId: string): Json {
  const tasks = serialized["tasks"] as { __var: Json }[];
  return tasks.find(({ __var }) => __var["task_id"] === taskId)!.__var;
}

function groupObject(serialized: Json, groupId: string): Json {
  const root = serialized["task_group"] as Json;
  const [, group] = (root["children"] as Record<string, [string, Json]>)[groupId]!;
  return group;
}

const startCluster = async (): Promise<string> => "cluster-1";
const query = async (_: { clusterId: string }) => 1;
const stopCluster = async (_: { clusterId: string }) => {};

/** ADR-0009's first example. */
function buildClusterJob(): Dag {
  const dag = new Dag("ts_cluster_job", { schedule: "@daily" });
  const clusterId = dag.setup("create_cluster", startCluster);
  const queried = dag.task("run_query", query, { clusterId });
  dag.teardown("delete_cluster", stopCluster, { clusterId }).after(queried);
  return dag;
}

describe("Dag.setup", () => {
  it("writes is_setup and nothing else of its own", () => {
    const dag = new Dag("setup_only");
    dag.setup("create_cluster", startCluster);
    const task = taskOf(serialize(dag), "create_cluster");

    expect(task["is_setup"]).toBe(true);
    expect(task).not.toHaveProperty("is_teardown");
    expect(task).not.toHaveProperty("on_failure_fail_dagrun");
    expect(task).not.toHaveProperty("trigger_rule");
  });

  it("takes the arguments of task, and an id from the handler's name", () => {
    const dag = new Dag("setup_args");
    const created = dag.setup("create_cluster", startCluster, undefined, { retries: 2 });
    const named = dag.setup(async function prepare() {});
    dag.task("run_query", query, { clusterId: created });

    const serialized = serialize(dag);
    expect(taskOf(serialized, "create_cluster")["retries"]).toBe(2);
    expect(taskOf(serialized, "prepare")["is_setup"]).toBe(true);
    expect(named.taskId).toBe("prepare");
    expect(taskOf(serialized, "run_query")["_arg_bindings"]).toEqual([
      { name: "clusterId", kind: "xcom", task_id: "create_cluster" },
    ]);
  });

  it("keeps any trigger rule the author sets", () => {
    const dag = new Dag("setup_rule");
    dag.setup("create_cluster", startCluster, undefined, { triggerRule: "all_done" });

    expect(taskOf(serialize(dag), "create_cluster")["trigger_rule"]).toBe("all_done");
  });

  it("throws on onFailureFailDagrun, which only a teardown takes", () => {
    const dag = new Dag("setup_bad");
    expect(() =>
      dag.setup(
        "create_cluster",
        startCluster,
        undefined,
        untyped<TaskOptions>({ onFailureFailDagrun: true }),
      ),
    ).toThrow(/sets onFailureFailDagrun, which only a teardown takes/);
    expect(dag.taskIds).toEqual([]);
  });
});

describe("Dag.teardown", () => {
  it("writes is_teardown and the all_done_setup_success rule", () => {
    const dag = new Dag("teardown_only");
    dag.teardown("delete_cluster", async () => {});
    const task = taskOf(serialize(dag), "delete_cluster");

    expect(task["is_teardown"]).toBe(true);
    expect(task["trigger_rule"]).toBe("all_done_setup_success");
    expect(task).not.toHaveProperty("is_setup");
    expect(task).not.toHaveProperty("on_failure_fail_dagrun");
  });

  it("writes on_failure_fail_dagrun only when it is true", () => {
    const dag = new Dag("teardown_fail");
    dag.teardown("fails_run", async () => {}, undefined, { onFailureFailDagrun: true });
    dag.teardown("keeps_run", async () => {}, undefined, { onFailureFailDagrun: false });
    dag.teardown("unset", async () => {});
    const serialized = serialize(dag);

    expect(taskOf(serialized, "fails_run")["on_failure_fail_dagrun"]).toBe(true);
    expect(taskOf(serialized, "keeps_run")).not.toHaveProperty("on_failure_fail_dagrun");
    expect(taskOf(serialized, "unset")).not.toHaveProperty("on_failure_fail_dagrun");
  });

  it("keeps the other options and leaves onFailureFailDagrun out of the spec", () => {
    const dag = new Dag("teardown_options");
    dag.teardown("delete_cluster", async () => {}, undefined, {
      onFailureFailDagrun: true,
      retries: 3,
      pool: "cleanup",
    });
    const record = getDagTaskRecords(dag).get("delete_cluster")!;

    expect(record.role).toBe("teardown");
    expect(record.onFailureFailDagrun).toBe(true);
    expect(record.spec).toEqual({
      retries: 3,
      pool: "cleanup",
      triggerRule: "all_done_setup_success",
    });
  });

  it("throws on a trigger rule, even from untyped code", () => {
    const dag = new Dag("teardown_rule");
    expect(() =>
      dag.teardown(
        "delete_cluster",
        async () => {},
        undefined,
        untyped<TeardownOptions>({ triggerRule: "all_done" }),
      ),
    ).toThrow(/trigger rule of a teardown is not configurable/);
    expect(() =>
      dag.teardown(
        "delete_cluster",
        async () => {},
        undefined,
        untyped<TeardownOptions>({ triggerRule: undefined }),
      ),
    ).toThrow(/not configurable/);
    expect(dag.taskIds).toEqual([]);
  });

  it("throws on an onFailureFailDagrun that is not a boolean", () => {
    const dag = new Dag("teardown_type");
    expect(() =>
      dag.teardown(
        "delete_cluster",
        async () => {},
        undefined,
        untyped<TeardownOptions>({ onFailureFailDagrun: "yes" }),
      ),
    ).toThrow(/onFailureFailDagrun .* must be a boolean, got the string "yes"/);
  });
});

describe("Dag.task", () => {
  it("throws on onFailureFailDagrun, which only a teardown takes", () => {
    const dag = new Dag("task_bad");
    expect(() =>
      dag.task(
        "run_query",
        async () => {},
        undefined,
        untyped<TaskOptions>({ onFailureFailDagrun: true }),
      ),
    ).toThrow(/Task "run_query" of Dag "task_bad" sets onFailureFailDagrun/);
  });

  it("writes neither role for an ordinary task", () => {
    const dag = new Dag("task_plain");
    dag.task("run_query", async () => {});
    const task = taskOf(serialize(dag), "run_query");

    expect(task).not.toHaveProperty("is_setup");
    expect(task).not.toHaveProperty("is_teardown");
  });
});

describe("pairing", () => {
  it("is the edge from the setup to the teardown, by data or by order", () => {
    const dag = new Dag("pairing");
    const created = dag.setup("create_cluster", startCluster);
    const queried = dag.task("run_query", query, { clusterId: created });
    dag.teardown("delete_cluster", stopCluster, { clusterId: created }).after(queried);
    const serialized = serialize(dag);

    expect(taskOf(serialized, "create_cluster")["downstream_task_ids"]).toEqual([
      "delete_cluster",
      "run_query",
    ]);
    expect(taskOf(serialized, "run_query")["downstream_task_ids"]).toEqual(["delete_cluster"]);
    expect(taskOf(serialized, "delete_cluster")["is_teardown"]).toBe(true);
  });

  it("serializes ADR-0009's first example", () => {
    const serialized = serialize(buildClusterJob());

    expect(taskOf(serialized, "create_cluster")["is_setup"]).toBe(true);
    expect(taskOf(serialized, "delete_cluster")["trigger_rule"]).toBe("all_done_setup_success");
    expect(taskOf(serialized, "run_query")["downstream_task_ids"]).toEqual(["delete_cluster"]);
  });
});

describe("TaskGroupRef.setup and teardown", () => {
  /** ADR-0009's second example. */
  function buildJobGroup(): { dag: Dag; job: TaskGroupRef } {
    const dag = new Dag("ts_group_job");
    const job = dag.taskGroup("job");
    const jobCluster = job.setup("create_cluster", startCluster);
    const jobQuery = job.task("run_query", query, { clusterId: jobCluster });
    job.teardown("delete_cluster", stopCluster, { clusterId: jobCluster }).after(jobQuery);
    job.before(dag.task("report", async () => {}));
    return { dag, job };
  }

  it("prefixes ids as task does and writes the role", () => {
    const serialized = serialize(buildJobGroup().dag);

    expect(taskOf(serialized, "job.create_cluster")["is_setup"]).toBe(true);
    expect(taskOf(serialized, "job.delete_cluster")["is_teardown"]).toBe(true);
    expect(taskOf(serialized, "job.delete_cluster")["trigger_rule"]).toBe("all_done_setup_success");
  });

  it("leaves the group from the last task that is not a teardown", () => {
    const serialized = serialize(buildJobGroup().dag);

    // report follows run_query, so the teardown runs beside it.
    expect(taskOf(serialized, "job.run_query")["downstream_task_ids"]).toEqual([
      "job.delete_cluster",
      "report",
    ]);
    expect(taskOf(serialized, "job.delete_cluster")).not.toHaveProperty("downstream_task_ids");
    expect(taskOf(serialized, "job.create_cluster")["downstream_task_ids"]).toEqual([
      "job.delete_cluster",
      "job.run_query",
    ]);
    expect(groupObject(serialized, "job")["downstream_task_ids"]).toEqual(["report"]);
  });

  it("throws on the same options as the Dag methods", () => {
    const { job } = buildJobGroup();
    expect(() =>
      job.task(
        "other",
        async () => {},
        undefined,
        untyped<TaskOptions>({ onFailureFailDagrun: true }),
      ),
    ).toThrow(/only a teardown takes/);
    expect(() =>
      job.teardown(
        "other",
        async () => {},
        undefined,
        untyped<TeardownOptions>({ triggerRule: "all_done" }),
      ),
    ).toThrow(/not configurable/);
  });

  it("skips a teardown that follows the group's last task, through nested teardowns", () => {
    const dag = new Dag("group_chain");
    const job = dag.taskGroup("job");
    const first = job.setup("first_setup", async () => {});
    const work = job.task("work", async () => {}).after(first);
    const inner = job.teardown("inner", async () => {}).after(work);
    job.teardown("outer", async () => {}).after(inner);
    job.before(dag.task("after_group", async () => {}));
    const serialized = serialize(dag);

    expect(taskOf(serialized, "job.work")["downstream_task_ids"]).toEqual([
      "after_group",
      "job.inner",
    ]);
    expect(taskOf(serialized, "job.inner")["downstream_task_ids"]).toEqual(["job.outer"]);
  });

  it("does not take a setup as the end of a group whose only other task is its teardown", () => {
    const dag = new Dag("group_setup_teardown");
    const job = dag.taskGroup("job");
    const created = job.setup("create", async () => {});
    job.teardown("delete", async () => {}).after(created);
    job.before(dag.task("after_group", async () => {}));
    const serialized = serialize(dag);

    // Python does not go through the teardown-to-setup path, so no edge leaves from the setup.
    expect(taskOf(serialized, "job.create")["downstream_task_ids"]).toEqual(["job.delete"]);
  });
});

describe("the setup and teardown example", () => {
  it("pairs each teardown with its setup, and leaves its group from the work, not the teardown", () => {
    const serialized = serialize(exampleDag);

    expect(taskOf(serialized, "create_cluster")["is_setup"]).toBe(true);
    expect(taskOf(serialized, "delete_cluster")["is_teardown"]).toBe(true);
    expect(taskOf(serialized, "scratch.use_scratch")["downstream_task_ids"]).toEqual([
      "report",
      "scratch.drop_scratch",
    ]);
    expect(taskOf(serialized, "scratch.drop_scratch")).not.toHaveProperty("on_failure_fail_dagrun");
  });

  it("has a strict Dag whose teardown fails the Dag run", () => {
    const serialized = serialize(exampleStrictDag);

    expect(taskOf(serialized, "delete_cluster")["on_failure_fail_dagrun"]).toBe(true);
    expect(taskOf(serialized, "delete_cluster")["trigger_rule"]).toBe("all_done_setup_success");
  });
});
