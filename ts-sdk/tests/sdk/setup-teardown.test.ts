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
  workFailsDag as exampleWorkFailsDag,
} from "../../example/src/setup-teardown.js";
import { triggerDagRun } from "../../src/sdk/trigger-dag-run.js";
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

  it("throws on onFailureFailDagrun: true, which only a teardown takes", () => {
    const dag = new Dag("setup_bad");
    expect(() =>
      dag.setup(
        "create_cluster",
        startCluster,
        undefined,
        untyped<TaskOptions>({ onFailureFailDagrun: true }),
      ),
    ).toThrow(
      /Cannot set onFailureFailDagrun for task "create_cluster" .* because it is not a teardown task/,
    );
    expect(dag.taskIds).toEqual([]);
  });

  it("accepts and ignores a false or undefined onFailureFailDagrun, as Python does", () => {
    const dag = new Dag("setup_ignored");
    dag.setup("a", startCluster, undefined, untyped<TaskOptions>({ onFailureFailDagrun: false }));
    dag.setup(
      "b",
      startCluster,
      undefined,
      untyped<TaskOptions>({ onFailureFailDagrun: undefined }),
    );
    const serialized = serialize(dag);

    expect(taskOf(serialized, "a")).not.toHaveProperty("on_failure_fail_dagrun");
    expect(getDagTaskRecords(dag).get("a")!.spec).toEqual({});
    expect(taskOf(serialized, "b")).not.toHaveProperty("on_failure_fail_dagrun");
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

    expect(record.isTeardown).toBe(true);
    expect(record.isSetup).toBeUndefined();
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

  it("throws when its options are given in place of its inputs, as task does", () => {
    const dag = new Dag("teardown_options_as_inputs");
    // The call shape of an earlier draft of ADR-0009. Without the check, onFailureFailDagrun would
    // become a literal input and the Dag run would never fail.
    expect(() =>
      dag.teardown(
        "delete_cluster",
        async () => {},
        untyped<undefined>({ onFailureFailDagrun: true }),
      ),
    ).toThrow(/takes no inputs but was given its options \(onFailureFailDagrun\) in their place/);
    expect(dag.taskIds).toEqual([]);
  });

  it("names the call that was made in the hint for options given in place of inputs", () => {
    const dag = new Dag("teardown_hint");
    const options = untyped<undefined>({ onFailureFailDagrun: true });

    expect(() => dag.teardown("delete_cluster", async () => {}, options)).toThrow(
      'dag.teardown("delete_cluster", handler, undefined, { onFailureFailDagrun: ... })',
    );
    expect(() => dag.taskGroup("job").teardown("delete_cluster", async () => {}, options)).toThrow(
      'taskGroup("job").teardown("delete_cluster", handler, undefined, { onFailureFailDagrun: ... })',
    );
    expect(() =>
      dag.setup("create_cluster", async () => {}, untyped<undefined>({ retries: 2 })),
    ).toThrow('dag.setup("create_cluster", handler, undefined, { retries: ... })');
  });
});

describe("an operator as a setup or a teardown", () => {
  it("takes a triggerDagRun task, as Python's as_setup and as_teardown do", () => {
    const dag = new Dag("trigger_roles");
    const start = dag.setup(triggerDagRun({ dagId: "start" }), undefined, { taskId: "start" });
    dag
      .teardown(triggerDagRun({ dagId: "stop" }), undefined, {
        taskId: "stop",
        onFailureFailDagrun: true,
      })
      .after(start);
    const serialized = serialize(dag);

    expect(taskOf(serialized, "start")["is_setup"]).toBe(true);
    expect(taskOf(serialized, "start")["_operator_name"]).toBe("TriggerDagRunOperator");
    expect(taskOf(serialized, "stop")).toMatchObject({
      is_teardown: true,
      on_failure_fail_dagrun: true,
      trigger_rule: "all_done_setup_success",
      _operator_name: "TriggerDagRunOperator",
    });
  });

  it("names the call the author made when untyped code gives the operator no taskId", () => {
    const dag = new Dag("trigger_no_id");
    expect(() => dag.setup(untyped<() => void>(triggerDagRun({ dagId: "start" })))).toThrow(
      /name it with dag\.setup\(triggerDagRun\(/,
    );
    expect(() =>
      dag.taskGroup("g").teardown(untyped<() => void>(triggerDagRun({ dagId: "stop" }))),
    ).toThrow(/name it with taskGroup\("g"\)\.teardown\(triggerDagRun\(/);
  });
});

describe("Dag.task", () => {
  it("throws on onFailureFailDagrun: true, which only a teardown takes", () => {
    const dag = new Dag("task_bad");
    expect(() =>
      dag.task(
        "run_query",
        async () => {},
        undefined,
        untyped<TaskOptions>({ onFailureFailDagrun: true }),
      ),
    ).toThrow(
      /Cannot set onFailureFailDagrun for task "run_query" of Dag "task_bad" because it is not a teardown task/,
    );
  });

  it("accepts and ignores a false or undefined onFailureFailDagrun, as Python does", () => {
    const dag = new Dag("task_ignored");
    for (const value of [false, undefined]) {
      dag.task(
        `run_${String(value)}`,
        async () => {},
        undefined,
        untyped<TaskOptions>({ onFailureFailDagrun: value }),
      );
    }

    expect(dag.taskIds).toEqual(["run_false", "run_undefined"]);
    expect(getDagTaskRecords(dag).get("run_false")!.spec).toEqual({});
  });

  it("writes neither role for an ordinary task", () => {
    const dag = new Dag("task_plain");
    dag.task("run_query", async () => {});
    const task = taskOf(serialize(dag), "run_query");

    expect(task).not.toHaveProperty("is_setup");
    expect(task).not.toHaveProperty("is_teardown");
  });
});

describe("a task after a setup", () => {
  it("throws when its trigger rule is not all_success, as Python does", () => {
    const dag = new Dag("after_setup_rule");
    const create = dag.setup("create_cluster", startCluster);
    dag.task("run_query", async () => {}, undefined, { triggerRule: "all_done" }).after(create);

    expect(() => serialize(dag)).toThrow(
      'Setup task "create_cluster" of Dag "after_setup_rule" is followed by task "run_query" with ' +
        'trigger rule all_done. Setup tasks must be followed with trigger rule "all_success".',
    );
  });

  it("throws for a rule set through a group edge, once the group is expanded", () => {
    const dag = new Dag("after_setup_group");
    const create = dag.setup("create_cluster", startCluster);
    const group = dag.taskGroup("later");
    group.task("run_query", async () => {}, undefined, { triggerRule: "one_failed" });
    create.before(group);

    expect(() => serialize(dag)).toThrow(/followed by task "later.run_query"/);
  });

  it("accepts all_success, an unset rule, and a teardown", () => {
    const dag = new Dag("after_setup_ok");
    const create = dag.setup("create_cluster", startCluster);
    dag.task("explicit", async () => {}, undefined, { triggerRule: "all_success" }).after(create);
    dag.task("unset", async () => {}).after(create);
    dag.teardown("delete_cluster", async () => {}).after(create);

    expect(() => serialize(dag)).not.toThrow();
  });

  it("is not checked for a task after a teardown", () => {
    const dag = new Dag("after_teardown");
    const create = dag.setup("create", async () => {});
    const drop = dag.teardown("drop", async () => {}).after(create);
    dag.task("report", async () => {}, undefined, { triggerRule: "all_done" }).after(drop);

    expect(taskOf(serialize(dag), "report")["trigger_rule"]).toBe("all_done");
  });

  it("is checked for a setup after a setup, and not for a task after a task", () => {
    const dag = new Dag("after_setup_setup");
    const first = dag.setup("first", startCluster);
    dag.setup("second", startCluster, undefined, { triggerRule: "none_failed" }).after(first);
    expect(() => serialize(dag)).toThrow(
      /Setup task "first" .* "second" with trigger rule none_failed/,
    );

    const plain = new Dag("after_task_rule");
    const work = plain.task("work", async () => {});
    plain.task("cleanup", async () => {}, undefined, { triggerRule: "all_done" }).after(work);
    expect(() => serialize(plain)).not.toThrow();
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
    ).toThrow(/because it is not a teardown task/);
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
    job.after(dag.task("extract", async () => {})).before(dag.task("after_group", async () => {}));
    const serialized = serialize(dag);

    // Python does not go through the teardown-to-setup path, so no edge leaves from the setup. With
    // nothing upstream of the group, no task is left to leave from, which a test below covers.
    expect(taskOf(serialized, "job.create")["downstream_task_ids"]).toEqual(["job.delete"]);
  });
});

/** Each task's downstream IDs of a serialized Dag, as Python's `downstream_task_ids`. */
function downstreamOf(serialized: Json): Map<string, string[]> {
  const downstream = new Map<string, string[]>();
  for (const { __var: task } of serialized["tasks"] as { __var: Json }[]) {
    downstream.set(task["task_id"] as string, (task["downstream_task_ids"] as string[]) ?? []);
  }
  return downstream;
}

// What an edge out of a group leaves from, against Python's `TaskGroup.get_leaves`: the last tasks
// that are not teardowns. Each case draws an edge from the group to `after_group` and reads which
// tasks it left from.
describe("the end of a group holding teardowns", () => {
  const none = async () => {};

  it("is the work, for several teardowns after it", () => {
    const dag = new Dag("leaves_many");
    const job = dag.taskGroup("job");
    const create = job.setup("create", none);
    const work = job.task("work", none).after(create);
    job.teardown("drop_a", none).after(work, create);
    job.teardown("drop_b", none).after(work, create);
    job.before(dag.task("after_group", none));
    const downstream = downstreamOf(serialize(dag));

    // `get_leaves` goes up from each teardown, past its setup, to `work`, which a teardown does not
    // count as a non-teardown downstream.
    expect(downstream.get("job.work")).toEqual(["after_group", "job.drop_a", "job.drop_b"]);
    expect(downstream.get("job.create")).toEqual(["job.drop_a", "job.drop_b", "job.work"]);
    expect(downstream.get("job.drop_a")).toEqual([]);
    expect(downstream.get("job.drop_b")).toEqual([]);
  });

  it("is the task before the group, for a group of only a setup and its teardown", () => {
    const dag = new Dag("leaves_only_setup_teardown");
    const extract = dag.task("extract", none);
    const job = dag.taskGroup("job");
    const create = job.setup("create", none);
    job.teardown("drop", none).after(create);
    job.after(extract).before(dag.task("report", none));
    const downstream = downstreamOf(serialize(dag));

    expect(downstream.get("extract")).toEqual(["job.create", "report"]);
  });

  it("throws for a group of only a setup and its teardown with nothing upstream", () => {
    const dag = new Dag("leaves_none");
    const job = dag.taskGroup("job");
    const create = job.setup("create", none);
    job.teardown("drop", none).after(create);
    job.before(dag.task("report", none));

    // Python finds no leaf for the group, makes report depend on itself and raises a cycle error.
    expect(() => serialize(dag)).toThrow(
      'The edge from task group "job" to task "report" of Dag "leaves_none" leaves from no task: ' +
        "each last task of the group is a teardown that follows only setups, and no task is found " +
        "upstream of the group or in a group that holds it. Add a task after the setups that is " +
        "not a teardown, or an upstream to the group",
    );
  });

  it("throws for a group whose task leads only to a setup, with nothing upstream", () => {
    const dag = new Dag("leaves_none_after_task");
    const job = dag.taskGroup("job");
    const inspect = job.task("inspect", none);
    const create = job.setup("create", none).after(inspect);
    job.teardown("drop", none).after(create);
    job.before(dag.task("report", none));

    // inspect is followed by the setup, so the group still has no last task, and Python raises a
    // cycle error here too.
    expect(() => serialize(dag)).toThrow(/"job" to task "report" .* leaves from no task/);
  });

  it.each([
    ["a teardown", (dag: Dag, job: TaskGroupRef) => job.before(dag.teardown("cleanup", none))],
    [
      "a group of a teardown",
      (dag: Dag, job: TaskGroupRef) => {
        const after = dag.taskGroup("after");
        after.teardown("cleanup", none);
        job.before(after);
      },
    ],
    [
      "a setup with its own teardown",
      (dag: Dag, job: TaskGroupRef) => {
        const create = dag.setup("create", none);
        dag.teardown("cleanup", none).after(create);
        job.before(create);
      },
    ],
    ["an empty group", (dag: Dag, job: TaskGroupRef) => job.before(dag.taskGroup("after"))],
  ])("throws for a group of only a setup and its teardown before %s", (_label, build) => {
    // Python accepts these Dags, but leaves from the last tasks of the whole Dag, so nothing after
    // the group waits for it.
    const dag = new Dag("leaves_none_anywhere");
    const job = dag.taskGroup("job");
    job.teardown("drop", none).after(job.setup("create", none));
    build(dag, job);
    expect(() => serialize(dag)).toThrow(
      /The edge from task group "job" to .* leaves from no task/,
    );
  });

  it("throws for a nested group that finds no task after stepping up to its parent", () => {
    const dag = new Dag("leaves_none_nested");
    const inner = dag.taskGroup("outer").taskGroup("inner");
    inner.teardown("drop", none).after(inner.setup("create", none));
    inner.before(dag.task("report", none));

    // Neither group has a last task, and nothing runs before either of them.
    expect(() => serialize(dag)).toThrow(
      /The edge from task group "outer.inner" to task "report" .* leaves from no task/,
    );
  });

  it("reports a cycle in a group of plain tasks as a cycle", () => {
    const dag = new Dag("leaves_plain_cycle");
    const group = dag.taskGroup("g");
    const a = group.task("a", none);
    a.after(group.task("b", none).after(a));
    group.before(dag.task("report", none));

    expect(() => serialize(dag)).toThrow(/contains a dependency cycle/);
  });

  it("is not a task that runs another task in the group besides the teardown", () => {
    const dag = new Dag("leaves_busy_upstream");
    const job = dag.taskGroup("job");
    const create = job.setup("create", none);
    const work = job.task("work", none).after(create);
    job.task("check", none).after(work);
    job.teardown("drop", none).after(work, create);
    job.before(dag.task("after_group", none));
    const downstream = downstreamOf(serialize(dag));

    // drop stands for work only if work runs nothing else in the group that is not a teardown, as
    // Python's has_non_teardown_downstream decides. check follows work, so check is the end.
    expect(downstream.get("job.check")).toEqual(["after_group"]);
    expect(downstream.get("job.work")).toEqual(["job.check", "job.drop"]);
  });

  it("reports a cycle among teardowns as a cycle", () => {
    const dag = new Dag("leaves_teardown_cycle");
    const job = dag.taskGroup("job");
    const work = job.task("work", none);
    const first = job.teardown("first", none).after(work);
    const second = job.teardown("second", none).after(first);
    first.after(second);
    // third is a last task of the group, so finding the group's end walks back into the cycle.
    job.teardown("third", none).after(first);
    job.before(dag.task("after_group", none));

    expect(() => serialize(dag)).toThrow(/contains a dependency cycle/);
  });

  it("is a nested loop's gate, and never a task of its body, for a teardown after the loop", () => {
    const dag = new Dag("leaves_nested_loop");
    const outer = dag.taskGroup("outer");
    const inner = outer.taskGroup("inner");
    const work = inner.task("work", async () => 1);
    const loop = inner.loop({ maxIterations: 2 });
    outer.teardown("cleanup", async (_: { all: unknown }) => {}, { all: loop.all(work) });
    const after = dag.taskGroup("after");
    after.task("report", none);
    outer.before(after);

    expect(groupObject(serialize(dag), "after")["upstream_task_ids"]).toEqual([
      "outer.inner.__loop_gate",
    ]);
  });

  it("is the work, for a chain of teardowns after it", () => {
    const dag = new Dag("leaves_chain");
    const job = dag.taskGroup("job");
    const create = job.setup("create", none);
    const work = job.task("work", none).after(create);
    const first = job.teardown("drop_first", none).after(work, create);
    job.teardown("drop_last", none).after(first, create);
    job.before(dag.task("after_group", none));
    const downstream = downstreamOf(serialize(dag));

    // From the last teardown `get_leaves` recurses through the first to `work`.
    expect(downstream.get("job.work")).toEqual(["after_group", "job.drop_first"]);
    expect(downstream.get("job.drop_first")).toEqual(["job.drop_last"]);
    expect(downstream.get("job.drop_last")).toEqual([]);
    expect(downstream.get("job.create")).not.toContain("after_group");
  });

  it("is both setups when nothing follows them", () => {
    const dag = new Dag("leaves_setups");
    const job = dag.taskGroup("job");
    job.setup("create_a", none);
    job.setup("create_b", none);
    job.before(dag.task("after_group", none));
    const downstream = downstreamOf(serialize(dag));

    expect(downstream.get("job.create_a")).toEqual(["after_group"]);
    expect(downstream.get("job.create_b")).toEqual(["after_group"]);
  });

  it("is the work, for two setups whose teardown is paired with both", () => {
    const dag = new Dag("leaves_two_setups");
    const job = dag.taskGroup("job");
    const first = job.setup("create_a", none);
    const second = job.setup("create_b", none);
    const work = job.task("work", none).after(first, second);
    job.teardown("drop", none).after(work, first, second);
    job.before(dag.task("after_group", none));
    const downstream = downstreamOf(serialize(dag));

    // Not through the teardown-to-setup path, so neither setup is an end of the group.
    expect(downstream.get("job.create_a")).toEqual(["job.drop", "job.work"]);
    expect(downstream.get("job.create_b")).toEqual(["job.drop", "job.work"]);
    expect(downstream.get("job.work")).toEqual(["after_group", "job.drop"]);
  });

  it("is a nested group's work, when the nested group ends in a teardown", () => {
    const dag = new Dag("leaves_nested");
    const outer = dag.taskGroup("outer");
    const prepare = outer.task("prepare", none);
    const inner = outer.taskGroup("inner");
    const create = inner.setup("create", none);
    const work = inner.task("work", none).after(create);
    inner.teardown("drop", none).after(work, create);
    inner.after(prepare);
    outer.before(dag.task("after_outer", none));
    const downstream = downstreamOf(serialize(dag));

    expect(downstream.get("outer.inner.work")).toEqual(["after_outer", "outer.inner.drop"]);
    expect(downstream.get("outer.inner.drop")).toEqual([]);
    expect(downstream.get("outer.inner.create")).toEqual(["outer.inner.drop", "outer.inner.work"]);
  });
});

describe("a loop body", () => {
  const none = async () => {};

  it("cannot hold a setup or a teardown, as ADR-0023 decides", () => {
    const dag = new Dag("loop_setup");
    const job = dag.taskGroup("job");
    const create = job.setup("create", none);
    job.task("work", none).after(create);
    job.loop({ maxIterations: 3 });

    expect(() => serialize(dag)).toThrow(
      'The body of loop "job" of Dag "loop_setup" holds setup task "job.create"; ' +
        "a loop body cannot hold a setup or teardown task",
    );
  });

  it("cannot hold one in a group nested in it either", () => {
    const dag = new Dag("loop_nested_teardown");
    const job = dag.taskGroup("job");
    const work = job.task("work", none);
    job.taskGroup("cleanup").teardown("drop", none).after(work);
    job.loop({ maxIterations: 3 });

    expect(() => serialize(dag)).toThrow(/holds teardown task "job\.cleanup\.drop"/);
  });

  it("names the setup, rather than how the body ends, when that is what is wrong", () => {
    const dag = new Dag("loop_setup_first");
    const job = dag.taskGroup("job");
    const create = job.setup("create", none);
    job.teardown("drop", none).after(create);
    job.loop({ maxIterations: 3 });

    expect(() => serialize(dag)).toThrow(/holds setup task "job\.create"/);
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

  it("has a Dag whose teardown runs after the work that fails", () => {
    const serialized = serialize(exampleWorkFailsDag);

    expect(taskOf(serialized, "create_cluster")["downstream_task_ids"]).toEqual([
      "delete_cluster",
      "run_query",
    ]);
    expect(taskOf(serialized, "run_query")["downstream_task_ids"]).toEqual(["delete_cluster"]);
    expect(taskOf(serialized, "delete_cluster")["trigger_rule"]).toBe("all_done_setup_success");
    expect(taskOf(serialized, "delete_cluster")).not.toHaveProperty("on_failure_fail_dagrun");
  });
});

describe("returnsDagResult on a setup or a teardown", () => {
  it("is written, as a setup or a teardown can return the Dag result", () => {
    const dag = new Dag("role_results");
    const clusterId = dag.setup("create_cluster", startCluster, undefined, {
      returnsDagResult: true,
    });
    dag.teardown("delete_cluster", stopCluster, { clusterId }, { returnsDagResult: true });
    const serialized = serialize(dag);

    expect(taskOf(serialized, "create_cluster")["returns_dag_result"]).toBe(true);
    expect(taskOf(serialized, "delete_cluster")["returns_dag_result"]).toBe(true);
  });
});
