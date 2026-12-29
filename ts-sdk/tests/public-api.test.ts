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

import { afterEach, describe, expect, expectTypeOf, it, vi } from "vitest";
import { AIRFLOW_METADATA_FLAG } from "../src/coordinator/manifest.js";
import type { DagRunType as SupervisorDagRunType } from "../src/generated/supervisor.js";
import type { JsonCompatible } from "../src/sdk/client-types.js";
import type {
  ArgNameMap,
  Branch,
  ChainPolicy,
  Condition,
  ConnectionResult,
  DagRun,
  DagRunType,
  DagSpec,
  ErrorClass,
  GetXComOpts,
  JsonValue,
  LoopContext,
  LoopDecision,
  LoopOptions,
  LoopRef,
  Node,
  NoRetryPolicy,
  Param,
  RetryContext,
  RetryPolicyFn,
  RulesPolicy,
  SetXComOpts,
  TaskClient,
  Registerable,
  TaskContext,
  TaskFunction,
  TaskArgs,
  TaskGroupOptions,
  TaskGroupRef,
  TaskInput,
  TaskInputs,
  TaskOptions,
  TeardownArgs,
  TeardownOptions,
  TaskRef,
  TaskSpec,
  TaskStateStore,
  TaskStateStoreSetOpts,
  TriggerRule,
  WeightRule,
  XComSequence,
} from "../src/index.js";
import * as sdk from "../src/index.js";
import {
  Bundle,
  ConnectionNotFoundError,
  Dag,
  FailTaskError,
  getClient,
  getContext,
  getLoop,
  isTriggerRule,
  isWeightRule,
  Label,
  NEVER_EXPIRE,
  RetryDecision,
  RetryPolicy,
  RetryRule,
  SUPERVISOR_API_VERSION,
  TaskHandler,
  TaskTimeoutError,
  VariableNotFoundError,
  withArgNames,
} from "../src/index.js";

interface RouteDelay {
  routeId: string;
  minutes: number;
}

describe("public API", () => {
  it("exports the Dag authoring surface", async () => {
    const dag = new Dag("public_api_dag");
    const upstreamTask = async () => undefined;
    const downstreamTask = async (_: { upstream: undefined }) => undefined;
    const upstream = dag.task("public_api_task", upstreamTask);
    const downstream = dag.task("public_api_downstream", downstreamTask, { upstream });
    expect(upstream).toEqual(
      expect.objectContaining({ dagId: "public_api_dag", taskId: "public_api_task" }),
    );
    expect(downstream).toEqual(
      expect.objectContaining({ dagId: "public_api_dag", taskId: "public_api_downstream" }),
    );
    expect(dag.taskIds).toEqual(["public_api_task", "public_api_downstream"]);
    expect(() => upstream.before(Label.of("rows").on(downstream))).not.toThrow();
    expectTypeOf<keyof Label>().toEqualTypeOf<"on">();
    const rejectsLabelWithoutNode = () => {
      // @ts-expect-error a label needs on() to name the node that its edge connects to.
      upstream.before(Label.of("rows"));
    };
    void rejectsLabelWithoutNode;
    // serve() hands the bundle to the runtime, which needs the supervisor's
    // socket addresses that Airflow puts on argv.
    await expect(new Bundle(dag).serve()).rejects.toThrow("Missing --comm");
  });

  it("exports guards that narrow a rule only known at run time", () => {
    const triggerRule: unknown = "one_failed";
    const weightRule: unknown = "upstream";
    if (!isTriggerRule(triggerRule) || !isWeightRule(weightRule)) throw new Error("not a rule");
    expectTypeOf(triggerRule).toEqualTypeOf<TriggerRule>();
    expectTypeOf(weightRule).toEqualTypeOf<WeightRule>();
    const dag = new Dag("public_api_rules");
    dag.task("t", async () => undefined, undefined, { triggerRule, weightRule });
    expect(dag.taskIds).toEqual(["t"]);
  });

  it.each([
    ["isTriggerRule", "one_succes", isTriggerRule],
    ["isTriggerRule", "upstream", isTriggerRule],
    ["isTriggerRule", 1, isTriggerRule],
    ["isWeightRule", "upward", isWeightRule],
    ["isWeightRule", "all_success", isWeightRule],
    ["isWeightRule", 1, isWeightRule],
  ])("%s rejects %j", (_name, value, guard) => {
    expect(guard(value)).toBe(false);
  });

  // A detached `const { serve } = bundle` must say so here rather than fail
  // deep in the runtime. The guard runs before the already-served latch, so
  // this holds however many bundles earlier tests in this file served.
  it.each([
    ["a bare Dag", new Dag("not_a_bundle_dag")],
    ["a plain object", { register: () => {} }],
    ["null", null],
    ["undefined, as a detached serve receives", undefined],
  ])("rejects %s as the receiver of serve()", async (_label, value) => {
    const detached = Bundle.prototype.serve;
    await expect(detached.call(value)).rejects.toThrow(
      /bundle\.serve\(\) must be called on a Bundle/,
    );
  });

  it("names the duplicate-copy cause for a bundle built by another copy", async () => {
    // Stands in for a bundle from a second resolved copy: same brand, other
    // class. It still cannot be served, so the point is only that it says why.
    const foreign = {};
    Object.defineProperty(foreign, Symbol.for("airflow.ts-sdk.Bundle"), { value: true });
    const detached = Bundle.prototype.serve;
    await expect(detached.call(foreign)).rejects.toThrow(
      /different copy of @apache-airflow\/ts-sdk/,
    );
  });

  describe("the one-shot serve latch", () => {
    // Global by design, so it outlives the test that trips it.
    afterEach(() => {
      delete (globalThis as Record<symbol, unknown>)[Symbol.for("airflow.ts-sdk.served")];
    });

    it("rejects a second call once a serve has completed", async () => {
      const argv = process.argv;
      // The one path that completes without sockets.
      process.argv = [...argv, AIRFLOW_METADATA_FLAG];
      vi.spyOn(process.stdout, "write").mockReturnValue(true);
      try {
        await new Bundle(new Dag("served_dag")).serve();
        await expect(new Bundle(new Dag("second_call_dag")).serve()).rejects.toThrow(
          /bundle\.serve\(\) was already called/,
        );
      } finally {
        process.argv = argv;
        vi.restoreAllMocks();
      }
    });

    it("releases the latch when a serve fails, so the call can be retried", async () => {
      await expect(new Bundle(new Dag("first_try")).serve()).rejects.toThrow("Missing --comm");
      // The retry reports why it actually failed, not "already called".
      await expect(new Bundle(new Dag("second_try")).serve()).rejects.toThrow("Missing --comm");
    });
  });

  it("exports Bundle as the thing that holds what a bundle provides and serves it", () => {
    const dag = new Dag("bundle_api_dag");
    const handler = async () => "hello";
    dag.task("extract", handler);
    // Registering starts nothing, so a test can dispatch through a bundle
    // exactly as the runtime does, with no sockets in scope.
    const bundle = new Bundle(dag);
    expect(bundle.getTaskHandler("bundle_api_dag", "extract")).toBe(handler);
    bundle.register(new Dag("late_dag"));
    expect(bundle.getTaskHandler("late_dag", "extract")).toBeUndefined();
  });

  it("keeps bundle enumeration out of the public surface", () => {
    const bundle = new Bundle();
    for (const name of ["listTasks", "listDags"]) {
      expect(name in bundle).toBe(false);
    }
    expectTypeOf<keyof Bundle>().toEqualTypeOf<"register" | "serve" | "getTaskHandler">();
  });

  it("leaves the human-in-the-loop factories to the hitl subpath", () => {
    for (const name of ["approval", "hitl", "humanInput"]) {
      expect(name in sdk).toBe(false);
    }
  });

  it("does not export the removed registerTask surface or the coordinator itself", () => {
    for (const name of [
      "registerTask",
      "listRegisteredTasks",
      "registerDags",
      "defaultRegistry",
      "startCoordinator",
    ]) {
      expect(name in sdk).toBe(false);
    }
    expectTypeOf<typeof sdk>().not.toHaveProperty("registerTask");
    expectTypeOf<typeof sdk>().not.toHaveProperty("listRegisteredTasks");
    expectTypeOf<typeof sdk>().not.toHaveProperty("registerDags");
    // The runtime reads the registry it is handed, so there is no process-wide
    // registry for a Dag constructor to write into.
    expectTypeOf<typeof sdk>().not.toHaveProperty("defaultRegistry");
    expectTypeOf<typeof sdk>().not.toHaveProperty("startCoordinator");
  });

  it("exports TaskHandler as the mixed-language authoring surface", () => {
    const transform = async () => "transformed";
    const bundle = new Bundle(new TaskHandler("py_etl", "transform", transform));

    expect(bundle.getTaskHandler("py_etl", "transform")).toBe(transform);
    // Identity and a body, and no more: no schedule, no task order, no dag_id
    // of its own to declare.
    expectTypeOf<keyof TaskHandler>().toEqualTypeOf<"dagId" | "taskId">();
    expectTypeOf<TaskHandler["dagId"]>().toEqualTypeOf<string>();
    expectTypeOf<TaskHandler["taskId"]>().toEqualTypeOf<string>();

    // The handler's own parameter type is inferred, so a typed handler needs
    // no type argument written out at the registration site.
    const typed = new TaskHandler(
      "py_etl",
      "report",
      async ({ regionCode }: { regionCode: string }) => regionCode.toUpperCase(),
    );
    expectTypeOf(typed).toEqualTypeOf<TaskHandler<{ regionCode: string }, string>>();
  });

  it("does not let a task handler be wired the way a native task is", () => {
    // The guarantee an earlier draft's separate MixedLangDag class existed to
    // provide: a handler is not a task to call, so calling one is a compile
    // error rather than a runtime throw.
    const rejectsFactoryMisuse = () => {
      const handler = new TaskHandler("py_etl", "transform", async () => undefined);
      // @ts-expect-error a task handler is a value, not a callable task.
      handler();
      // @ts-expect-error dagId and taskId are positional, not an options object.
      new TaskHandler({ dagId: "py_etl", taskId: "transform" }, async () => undefined);
      // @ts-expect-error the task_id is always written out, never derived.
      new TaskHandler("py_etl", async () => undefined);
      // @ts-expect-error a handler does not expose the function it carries.
      void handler.handler;
    };
    void rejectsFactoryMisuse;
  });

  it("exports withArgNames for a name the Python side never used", () => {
    interface ReportArgs {
      label: string;
      threshold: number;
    }
    const report = withArgNames({ label: "run_label" }, async ({ label }: ReportArgs) => label);

    // Wrapping keeps the handler's own type, so the result registers like any
    // other handler and nothing at the registration site has to change.
    expectTypeOf(report).toEqualTypeOf<TaskFunction<ReportArgs, string>>();
    expect(
      new Bundle(new TaskHandler("etl", "report", report)).getTaskHandler("etl", "report"),
    ).toBe(report);
    expectTypeOf<ArgNameMap<ReportArgs>>().toEqualTypeOf<{
      readonly label?: string;
      readonly threshold?: string;
    }>();

    const rejectsUnknownKeys = () => {
      // @ts-expect-error "labl" is not a parameter of ReportArgs; "label" is.
      withArgNames({ labl: "run_label" }, async ({ label }: ReportArgs) => label);
    };
    void rejectsUnknownKeys;
    // Reading the renames back is the runtime's business, not an author's.
    expectTypeOf<typeof sdk>().not.toHaveProperty("getArgNames");
    expect("getArgNames" in sdk).toBe(false);
  });

  describe("the task-handler getters", () => {
    it("throw outside a handler, naming the accessor", () => {
      // The full scope behaviour is covered in tests/sdk/task-scope.test.ts;
      // this pins that both reach the package root and say what went wrong.
      expect(() => getContext()).toThrow(/^getContext\(\) is only available inside a task handler/);
      expect(() => getClient()).toThrow(/^getClient\(\) is only available inside a task handler/);
    });

    it("are the only way a handler reaches the runtime", () => {
      // A handler is a plain function of its own data: the parameter carries
      // the Dag's arguments and nothing else, and the scope is not something
      // an author installs.
      expectTypeOf<TaskFunction>().toEqualTypeOf<(args: void) => unknown | Promise<unknown>>();
      expectTypeOf<TaskFunction<{ regionCode: string }, number>>().toEqualTypeOf<
        (args: { regionCode: string }) => number | Promise<number>
      >();
      expectTypeOf<typeof getContext>().toEqualTypeOf<
        <TConf = Readonly<Record<string, JsonValue>>>() => TaskContext<TConf>
      >();
      expectTypeOf<typeof getClient>().toEqualTypeOf<() => TaskClient>();
      for (const name of ["TaskHandlerArgs", "runInTaskScope", "TaskScope"]) {
        expect(name in sdk).toBe(false);
      }
      expectTypeOf<typeof sdk>().not.toHaveProperty("runInTaskScope");
    });
  });

  it("exports the task loop surface of ADR-0003", async () => {
    await expect(getLoop()).rejects.toThrow(/^getLoop\(\) is only available inside a task handler/);
    expectTypeOf<typeof getLoop>().toEqualTypeOf<() => Promise<LoopContext>>();
    expectTypeOf<LoopDecision>().toEqualTypeOf<{
      readonly stop: boolean;
      readonly reason?: string;
    }>();
    expectTypeOf<LoopOptions>().toMatchTypeOf<TaskSpec>();
    expectTypeOf<LoopOptions["maxIterations"]>().toEqualTypeOf<number>();
    expectTypeOf<LoopRef>().toMatchTypeOf<Node>();
    expectTypeOf<Extract<keyof LoopContext, string>>().toEqualTypeOf<
      "index" | "maxIterations" | "getPrevious"
    >();
    expectTypeOf<Extract<keyof XComSequence<number>, string>>().toEqualTypeOf<
      "length" | "at" | "slice"
    >();

    type Metrics = { error: number };
    const dag = new Dag("public_api_loop");
    const refine = dag.taskGroup("refine");
    const evaluated = refine.task("evaluate", async (): Promise<Metrics> => ({ error: 0 }));
    const loop = refine.loop(
      async ({ result }: { result: Metrics }) => ({ stop: result.error < 1 }),
      { result: evaluated },
      { maxIterations: 3 },
    );
    // Inside the loop the reference reads one iteration's value; outside, the loop's all() reads
    // every one.
    expectTypeOf(evaluated).toEqualTypeOf<TaskRef<Metrics>>();
    expectTypeOf(loop.all(evaluated)).toEqualTypeOf<TaskRef<XComSequence<Metrics>>>();
    dag.task("report", async (_: { history: XComSequence<Metrics> }) => undefined, {
      history: loop.all(evaluated),
    });
    expect(loop).toMatchObject({ dagId: "public_api_loop", groupId: "refine" });
    expectTypeOf<LoopRef["before"]>().toEqualTypeOf<(...downstream: readonly Node[]) => LoopRef>();
  });

  it("exports the retry policy builders of ADR-0007, and keeps the opaque classes out", () => {
    const rules = RetryPolicy.rules(
      RetryRule.on([TypeError, RangeError], RetryDecision.retry({ delay: 30 })),
      RetryRule.otherwise(RetryDecision.fail("unexpected")),
    );
    const chain = RetryPolicy.chain(rules, () => RetryDecision.default());
    const dag = new Dag("public_api_retry", { retryPolicy: chain });
    dag.task("opted_out", async () => undefined, undefined, { retryPolicy: RetryPolicy.none() });

    expect(new FailTaskError("no")).toMatchObject({ name: "FailTaskError", message: "no" });
    expect(Object.keys(RetryDecision).sort()).toEqual(["default", "fail", "reschedule", "retry"]);
    expect(Object.keys(RetryPolicy).sort()).toEqual(["chain", "none", "rules"]);
    expectTypeOf(rules).toEqualTypeOf<RulesPolicy>();
    expectTypeOf(chain).toEqualTypeOf<ChainPolicy>();
    expectTypeOf(RetryPolicy.none()).toEqualTypeOf<NoRetryPolicy>();
    expectTypeOf<ErrorClass>().toEqualTypeOf<abstract new (...args: never[]) => Error>();
    expectTypeOf<RetryPolicyFn>().parameter(1).toEqualTypeOf<RetryContext>();
    expectTypeOf<RetryContext["ti"]>().toEqualTypeOf<TaskContext>();
    for (const name of ["RulesPolicy", "ChainPolicy", "NoRetryPolicy", "on", "chain"]) {
      expect(name in sdk).toBe(false);
    }
    expect(dag.taskIds).toEqual(["opted_out"]);
  });

  it("exports public error classes", () => {
    const err = new VariableNotFoundError("missing");
    expect(err).toBeInstanceOf(Error);
    expect(err.name).toBe("VariableNotFoundError");
    expect(err.key).toBe("missing");

    const connErr = new ConnectionNotFoundError("missing_conn");
    expect(connErr).toBeInstanceOf(Error);
    expect(connErr.name).toBe("ConnectionNotFoundError");
    expect(connErr.connId).toBe("missing_conn");

    const timeoutErr = new TaskTimeoutError(30);
    expect(timeoutErr).toBeInstanceOf(Error);
    expect(timeoutErr.name).toBe("TaskTimeoutError");
    expect(timeoutErr.timeoutSeconds).toBe(30);
  });

  it("reaches the runtime only through bundle.serve(), which takes nothing", () => {
    // One verb in and one verb out: `serveDags` is gone, and the coordinator
    // stays unnamed because the object that holds the Dags serves them itself.
    expectTypeOf<Bundle["serve"]>().toEqualTypeOf<() => Promise<void>>();
    expectTypeOf<Bundle["register"]>().toEqualTypeOf<(...items: Registerable[]) => void>();
    expectTypeOf<ConstructorParameters<typeof Bundle>>().toEqualTypeOf<Registerable[]>();
    expectTypeOf<Registerable>().toEqualTypeOf<Dag | TaskHandler<never, unknown>>();
    for (const name of ["serveDags", "DagRegistry"]) {
      expect(name in sdk).toBe(false);
    }
    expectTypeOf<typeof sdk>().not.toHaveProperty("serveDags");
    expectTypeOf<typeof sdk>().not.toHaveProperty("DagRegistry");
    expectTypeOf(SUPERVISOR_API_VERSION).toMatchTypeOf<string>();
    expectTypeOf(NEVER_EXPIRE).toMatchTypeOf<symbol>();
  });

  it("keeps the Dag authoring signatures extensible via trailing specs", () => {
    // Identity, plus the two order-only edge verbs; the handler and the value
    // stay hidden.
    expectTypeOf<Extract<keyof TaskRef, string>>().toEqualTypeOf<
      "dagId" | "taskId" | "before" | "after"
    >();
    expectTypeOf<TaskRef["dagId"]>().toEqualTypeOf<string>();
    expectTypeOf<TaskRef["taskId"]>().toEqualTypeOf<string>();
    // A reference carries its handler's return type, so a construct that needs
    // a particular one can ask for it: a narrower reference is usable wherever
    // a wider one is, and not the other way round.
    expectTypeOf<TaskRef<boolean>>().toMatchTypeOf<TaskRef>();
    expectTypeOf<TaskRef>().not.toMatchTypeOf<TaskRef<boolean>>();
    // Variadic, and each returns its own receiver rather than its arguments,
    // return type included.
    expectTypeOf<TaskRef<boolean>["before"]>().toEqualTypeOf<
      (...downstream: readonly Node[]) => TaskRef<boolean>
    >();
    expectTypeOf<TaskRef<boolean>["after"]>().toEqualTypeOf<
      (...upstream: readonly Node[]) => TaskRef<boolean>
    >();
    // A group is a scope and an edge endpoint, and nests the same way at
    // every depth.
    expectTypeOf<Extract<keyof TaskGroupRef, string>>().toEqualTypeOf<
      | "dagId"
      | "groupId"
      | "task"
      | "setup"
      | "teardown"
      | "taskGroup"
      | "if"
      | "switch"
      | "loop"
      | "before"
      | "after"
    >();
    expectTypeOf<TaskGroupRef["groupId"]>().toEqualTypeOf<string>();
    expectTypeOf<TaskGroupRef["taskGroup"]>().toEqualTypeOf<
      (groupId: string, options?: TaskGroupOptions) => TaskGroupRef
    >();
    expectTypeOf<Dag["taskGroup"]>().toEqualTypeOf<
      (groupId: string, options?: TaskGroupOptions) => TaskGroupRef
    >();
    // The options of Python's TaskGroup, spelled in camelCase.
    expectTypeOf<TaskGroupOptions>().toEqualTypeOf<{
      readonly prefixGroupId?: boolean;
      readonly groupDisplayName?: string;
      readonly tooltip?: string;
      readonly docMd?: string;
      readonly uiColor?: string;
      readonly uiFgColor?: string;
    }>();
    expectTypeOf<TaskGroupRef["before"]>().toEqualTypeOf<
      (...downstream: readonly Node[]) => TaskGroupRef
    >();
    // Both satisfy Node, which is what lets an edge join either kind.
    expectTypeOf<TaskRef>().toExtend<Node>();
    expectTypeOf<TaskGroupRef>().toExtend<Node>();
    // A helper can declare a task in either scope: both task() methods return the same reference.
    const declareIn = (scope: Dag | TaskGroupRef) => scope.task("t", async () => 1);
    expectTypeOf(declareIn).returns.toEqualTypeOf<TaskRef<number>>();
    // Wiring is the inputs argument, and the spec is the last argument itself.
    expectTypeOf<TaskOptions>().toEqualTypeOf<TaskSpec>();
    // Each input takes any upstream reference or a literal of its own type.
    expectTypeOf<TaskInputs<{ rows: number }>>().toEqualTypeOf<{ rows: TaskRef | number }>();
    expectTypeOf<TaskInput<number>>().toEqualTypeOf<TaskRef<number> | number>();
    // A literal takes the part of each field JSON can carry, and a field it cannot carry at all
    // leaves the argument to an upstream reference.
    expectTypeOf<TaskInput<{ when: string | Date }>>().toEqualTypeOf<
      TaskRef<{ when: string | Date }> | { when: string }
    >();
    expectTypeOf<TaskInput<{ at: Date }>>().toEqualTypeOf<TaskRef<{ at: Date }>>();
    // A handler with no arguments takes no inputs; one that takes an object
    // takes its inputs named, and the options follow either.
    expectTypeOf<TaskArgs<void>>().toEqualTypeOf<[inputs?: undefined, options?: TaskOptions]>();
    expectTypeOf<TaskArgs<{ rows: number }>>().toEqualTypeOf<
      [inputs: { rows: TaskRef | number }, options?: TaskOptions]
    >();
    // A teardown takes a task's options without the trigger rule, plus onFailureFailDagrun.
    expectTypeOf<TeardownOptions>().toEqualTypeOf<
      Omit<TaskOptions, "triggerRule"> & { readonly onFailureFailDagrun?: boolean }
    >();
    expectTypeOf<TeardownArgs<void>>().toEqualTypeOf<
      [inputs?: undefined, options?: TeardownOptions]
    >();
    // Never called: it only has to type-check, and the line below is rejected.
    const rejectedGateResult = (group: TaskGroupRef) => {
      // @ts-expect-error only a task, a setup or a teardown returns the Dag result, not a loop's gate
      group.loop({ maxIterations: 2, returnsDagResult: true });
    };
    expect(rejectedGateResult).toBeTypeOf("function");
    // setup and teardown return what task does, on a Dag and on a group.
    const declareRoleIn = (scope: Dag | TaskGroupRef) => scope.setup("s", async () => 1);
    expectTypeOf(declareRoleIn).returns.toEqualTypeOf<TaskRef<number>>();
    const typedRoles = new Dag("typed_roles");
    expectTypeOf(typedRoles.teardown("t", async () => "x")).toEqualTypeOf<TaskRef<string>>();
    // An operator can be a setup or a teardown, as Python's as_setup and as_teardown allow.
    typedRoles.setup(sdk.triggerDagRun({ dagId: "start" }), undefined, { taskId: "start" });
    typedRoles.taskGroup("g").teardown(sdk.triggerDagRun({ dagId: "stop" }), undefined, {
      taskId: "stop",
      onFailureFailDagrun: true,
    });
    // Never called: it only has to type-check, and each line below is rejected.
    const rejected = () => {
      // @ts-expect-error onFailureFailDagrun is a teardown option, not a task option
      typedRoles.task("bad_task", async () => {}, undefined, { onFailureFailDagrun: true });
      // @ts-expect-error onFailureFailDagrun is a teardown option, not a setup option
      typedRoles.setup("bad_setup", async () => {}, undefined, { onFailureFailDagrun: true });
      // @ts-expect-error the trigger rule of a teardown is not configurable
      typedRoles.teardown("bad_teardown", async () => {}, undefined, { triggerRule: "all_done" });
      // @ts-expect-error nor is it for an operator teardown
      typedRoles.teardown(sdk.triggerDagRun({ dagId: "x" }), undefined, {
        triggerRule: "all_done",
      });
    };
    expect(rejected).toBeTypeOf("function");
    expectTypeOf<ConstructorParameters<typeof Dag>>().toEqualTypeOf<[string, DagSpec?]>();
    // Overloaded, so the two forms are checked by calling them rather than by
    // matching one signature.
    const typedDag = new Dag("typed_dag");
    expectTypeOf(typedDag.task("extract", async () => 1)).toEqualTypeOf<TaskRef<number>>();
    expectTypeOf(typedDag.task(async function load() {})).toEqualTypeOf<TaskRef<void>>();
    // dag.if and dag.switch take their id first too, or from the handler's name.
    expectTypeOf(typedDag.if("decide_if", async () => true)).toEqualTypeOf<Condition>();
    expectTypeOf(
      typedDag.switch("decide_switch", async () => typedDag.task("case", async () => 1)),
    ).toEqualTypeOf<Branch>();
    // An operator has no handler name to take an id from, so without a positional id its options,
    // which carry the id, are required. Checked without running: the call would throw.
    const declareUnnamedOperators = () => {
      // @ts-expect-error neither an id nor options
      typedDag.task(sdk.triggerDagRun({ dagId: "downstream" }));
      // @ts-expect-error neither an id nor options
      typedDag.taskGroup("group").task(sdk.triggerDagRun({ dagId: "downstream" }));
    };
    void declareUnnamedOperators;
    // A handler's return type reaches the reference dag.task hands back.
    expectTypeOf(typedDag.task("decide", async () => true)).toEqualTypeOf<TaskRef<boolean>>();
    expectTypeOf(typedDag.task("plain", async () => undefined)).toEqualTypeOf<TaskRef<undefined>>();
    expectTypeOf(
      typedDag.task("transform", async (_: { rows: number }) => undefined, { rows: 1 }),
    ).toEqualTypeOf<TaskRef<undefined>>();
    expectTypeOf<Dag["taskIds"]>().toEqualTypeOf<readonly string[]>();
    // Both specs are all-optional, so `{}` stays assignable and a field the
    // schema gains later cannot break a call site.
    // `queue` is the one Dag field Airflow's schema does not have: a native
    // Dag's tasks all run on the same coordinator, so the queue that routes
    // them there belongs on the Dag.
    expectTypeOf<DagSpec["queue"]>().toEqualTypeOf<string | undefined>();
    const emptyDagSpec: DagSpec = {};
    const emptyTaskSpec: TaskSpec = {};
    expect([emptyDagSpec, emptyTaskSpec]).toEqual([{}, {}]);
    expectTypeOf<DagSpec["schedule"]>().toEqualTypeOf<string | undefined>();
    expectTypeOf<DagSpec["tags"]>().toEqualTypeOf<readonly string[] | undefined>();
    expectTypeOf<DagSpec["startDate"]>().toEqualTypeOf<Date | undefined>();
    expectTypeOf<TaskSpec["retries"]>().toEqualTypeOf<number | undefined>();
    // A timedelta is seconds, not a Date, and a bool defaulting to true is
    // still a plain optional: `undefined` already means "unset".
    expectTypeOf<TaskSpec["retryDelay"]>().toEqualTypeOf<number | undefined>();
    expectTypeOf<TaskSpec["doXcomPush"]>().toEqualTypeOf<boolean | undefined>();
    expectTypeOf<TaskSpec["returnsDagResult"]>().toEqualTypeOf<boolean | undefined>();
    // Dag identity is positional, so the spec does not restate it. A task's is
    // not: it is also what an anonymous handler sets instead of being named.
    expectTypeOf<DagSpec>().not.toHaveProperty("dagId");
    expectTypeOf<TaskSpec["taskId"]>().toEqualTypeOf<string | undefined>();
  });

  it("takes params as a value or required: true, and never both or neither", () => {
    expectTypeOf<DagSpec["params"]>().toEqualTypeOf<Readonly<Record<string, Param>> | undefined>();
    expectTypeOf<TaskSpec["params"]>().toEqualTypeOf<Readonly<Record<string, Param>> | undefined>();
    // `null` is a default like any other.
    const params: Readonly<Record<string, Param>> = {
      region: { value: "us", schema: { enum: ["us", "eu"] } },
      note: { value: null, description: "Optional note" },
      owner: { required: true, schema: { type: "string" } },
    };
    expectTypeOf(params["owner"]).toEqualTypeOf<Param | undefined>();
    // @ts-expect-error a param needs a value or required: true
    const neither: Param = { description: "Where" };
    // @ts-expect-error a param with a default is not required
    const both: Param = { value: "us", required: true };
    // @ts-expect-error required is only ever true
    const notRequired: Param = { required: false };
    // The variables exist only for the @ts-expect-error lines above; nothing reads them.
    void [neither, both, notRequired];
  });

  it("uses idiomatic TypeScript names for public client types", () => {
    expectTypeOf<TaskContext>().toEqualTypeOf<{
      readonly dagId: string;
      readonly taskId: string;
      readonly runId: string;
      readonly tryNumber: number;
      readonly mapIndex: number;
      readonly dagRun: DagRun;
      readonly signal: AbortSignal;
    }>();
    expectTypeOf<DagRun>().toEqualTypeOf<{
      readonly dagId: string;
      readonly runId: string;
      readonly logicalDate: Date | null;
      readonly dataIntervalStart: Date | null;
      readonly dataIntervalEnd: Date | null;
      readonly runAfter: Date;
      readonly runType: DagRunType;
      readonly conf: Readonly<Record<string, JsonValue>>;
    }>();
    expectTypeOf<DagRunType>().toEqualTypeOf<
      | "backfill"
      | "scheduled"
      | "manual"
      | "operator_triggered"
      | "asset_triggered"
      | "asset_materialization"
    >();
    expectTypeOf<DagRunType>().toEqualTypeOf<SupervisorDagRunType>();
    expectTypeOf<GetXComOpts>().toEqualTypeOf<{
      key?: string;
      dagId?: string | null;
      runId?: string | null;
      taskId: string;
      mapIndex?: number | null;
      includePriorDates?: boolean;
    }>();
    expectTypeOf<SetXComOpts>().toEqualTypeOf<{
      key?: string;
      value: SetXComOpts["value"];
      dagId?: string | null;
      runId?: string | null;
      taskId?: string | null;
      mapIndex?: number | null;
    }>();
    expectTypeOf<ConnectionResult>().toEqualTypeOf<{
      id: string;
      type: string;
      host?: string | null;
      schema?: string | null;
      login?: string | null;
      password?: string | null;
      port?: number | null;
      extra?: string | null;
    }>();
    expectTypeOf<TaskClient["getConnection"]>().toEqualTypeOf<
      (connId: string) => Promise<ConnectionResult | null>
    >();
    expectTypeOf<TaskClient["getConnectionOrThrow"]>().toEqualTypeOf<
      (connId: string) => Promise<ConnectionResult>
    >();
    expectTypeOf<TaskClient["getXCom"]>().toEqualTypeOf<
      <T = unknown>(opts: GetXComOpts) => Promise<T | null>
    >();
    expectTypeOf<TaskClient["setVariable"]>().toEqualTypeOf<
      (key: string, value: string, description?: string | null) => Promise<void>
    >();
    expectTypeOf<TaskClient["deleteVariable"]>().toEqualTypeOf<(key: string) => Promise<void>>();
    expectTypeOf<TaskStateStoreSetOpts>().toEqualTypeOf<{
      retention?: number | typeof NEVER_EXPIRE;
    }>();
    expectTypeOf<TaskClient["taskStateStore"]>().toEqualTypeOf<TaskStateStore>();
    expectTypeOf<TaskStateStore["get"]>().toEqualTypeOf<
      <T = unknown>(key: string) => Promise<T | null>
    >();
    expectTypeOf<TaskStateStore["set"]>().toEqualTypeOf<
      <T>(
        key: string,
        value: NonNullable<JsonValue | JsonCompatible<T>>,
        opts?: TaskStateStoreSetOpts,
      ) => Promise<void>
    >();
    expectTypeOf<TaskStateStore["delete"]>().toEqualTypeOf<(key: string) => Promise<void>>();
    expectTypeOf<TaskStateStore["clear"]>().toEqualTypeOf<() => Promise<void>>();
  });

  it("rejects wire-format names and non-JSON XCom values", () => {
    function acceptsGetXComOpts(_opts: GetXComOpts): void {}
    function acceptsSetXComOpts(_opts: SetXComOpts): void {}

    acceptsGetXComOpts({
      key: "result",
      dagId: "example",
      runId: "manual__2026-01-01T00:00:00+00:00",
      taskId: "extract",
      mapIndex: 0,
      includePriorDates: true,
    });
    acceptsSetXComOpts({
      key: "result",
      value: { count: 1 },
      dagId: "example",
      runId: "manual__2026-01-01T00:00:00+00:00",
      taskId: "extract",
      mapIndex: null,
    });

    // @ts-expect-error public options use dagId, not dag_id.
    acceptsGetXComOpts({ key: "result", dag_id: "example" });
    // @ts-expect-error public options use includePriorDates, not include_prior_dates.
    acceptsGetXComOpts({ key: "result", include_prior_dates: true });
    // @ts-expect-error public ConnectionResult uses id/type, not wire-format names.
    expectTypeOf<ConnectionResult>().toEqualTypeOf<{ conn_id: string; conn_type: string }>();
    // @ts-expect-error public ConnectionResult uses id/type, not connId/connType.
    expectTypeOf<ConnectionResult>().toEqualTypeOf<{ connId: string; connType: string }>();
    // @ts-expect-error public TaskContext does not expose the raw task-instance id.
    expectTypeOf<TaskContext>().toHaveProperty("taskInstanceId");
    // Never invoked: these constructor/method misuses also throw at runtime.
    const rejectsPositionalMisuse = () => {
      // @ts-expect-error dagId is positional, not an options object.
      new Dag({ dagId: "example" });
      // @ts-expect-error a task handler is required alongside an explicit id.
      new Dag("example").task("extract");
      const dag = new Dag("example");
      const extract = dag.task("extract", async () => undefined);
      // @ts-expect-error wiring belongs to the inputs, not the spec.
      dag.task("transform", async () => undefined, undefined, { inputs: { count: 1 } });
      // @ts-expect-error the spec holds task options, not task references.
      dag.task("transform2", async () => undefined, undefined, { extract });
      // @ts-expect-error a Dag spec is an options object, not a primitive.
      new Dag("spec_dag", 42);
      new Dag("scheduled_dag", { schedule: "@daily", tags: ["team-a"] });
      dag.task("transform3", async () => undefined, undefined, { retries: 2 });
      // @ts-expect-error specs use the camelCased field name, not the schema key.
      new Dag("snake_case_dag", { dag_display_name: "Example" });
      // @ts-expect-error a field the schema does not define is a typo.
      new Dag("typo_dag", { scheduled: "@daily" });
      // @ts-expect-error a timedelta field is seconds, not a Date.
      dag.task("retry_dag", async () => undefined, undefined, { retryDelay: new Date() });
      // @ts-expect-error a handler with no arguments takes no inputs.
      dag.task("no_args", async () => undefined, { rows: 1 });
      const transform = async (_: { rows: number }) => undefined;
      // @ts-expect-error every argument the handler declares has to be supplied.
      dag.task("transform4", transform, {});
      // @ts-expect-error a literal has to match its argument's type.
      dag.task("transform4", transform, { rows: "many" });
      const totals = async (): Promise<{ rows: number }> => ({ rows: 1 });
      // Inputs are named.
      dag.task("transform4", transform, { rows: 1 });
      dag.task("transform4", transform, { rows: dag.task("totals", totals) });
      // @ts-expect-error a bare reference is not an object of named inputs.
      dag.task("transform4", transform, dag.task("totals", totals));
      const pair = async ({ rows, region }: { rows: number; region: string }) => `${region}${rows}`;
      dag.task("pair", pair, { rows: 1, region: "us" });
      // @ts-expect-error inputs are named, not given in order.
      dag.task("pair", pair, 1);
      // @ts-expect-error an argument cannot be skipped.
      dag.task("pair", pair, { rows: 1 });
      // @ts-expect-error each literal has to match its own argument.
      dag.task("pair", pair, { rows: "many", region: "us" });
      const stamp = async (_: { at: Date }) => undefined;
      // @ts-expect-error a Date cannot survive the serialized Dag, so only a reference will do.
      dag.task("stamp", stamp, { at: new Date() });
      // The reference an upstream call returns is always accepted.
      dag.task("stamp", stamp, { at: extract });
      // @ts-expect-error a bundle is built from Dags, not from task references.
      new Bundle(extract);
      // @ts-expect-error serve() takes nothing; the bundle already holds it all.
      new Bundle(dag).serve(dag);
    };
    void rejectsPositionalMisuse;
    // @ts-expect-error the TaskRef handle is opaque and does not expose the handler.
    expectTypeOf<TaskRef>().toHaveProperty("handler");
    // @ts-expect-error XCom values must be JSON-compatible.
    acceptsSetXComOpts({ key: "result", value: new Date() });
    // Never invoked: only the types are checked.
    const checksClientValues = (client: TaskClient) => {
      const delays: RouteDelay[] = [{ routeId: "r1", minutes: 3 }];
      // An interface has no index signature, and is JSON all the same.
      void client.setXCom({ key: "delays", value: delays });
      void client.taskStateStore.set("delays", delays);
      // @ts-expect-error XCom values must be JSON-compatible, at any depth.
      void client.setXCom({ key: "at", value: { at: new Date() } });
      // @ts-expect-error task-state-store values must be JSON-compatible.
      void client.taskStateStore.set("at", new Date());
      // @ts-expect-error task-state-store values must not be null.
      void client.taskStateStore.set("k", null);
    };
    void checksClientValues;
  });
});
