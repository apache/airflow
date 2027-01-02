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

// What a HITL task's inputs are, which is a compile-time property: nothing here checks it at run
// time.

import { describe, expect, expectTypeOf, it } from "vitest";
import { approval, hitl, type HITLResult } from "../../src/hitl/index.js";
import { Dag, type TaskArgs, type TaskRef } from "../../src/sdk/dag.js";
import type { Operator } from "../../src/sdk/operator.js";

/** The inputs `dag.task(id, operator, ...)` takes for `T`. */
type InputsOf<T> = T extends Operator<infer TArgs, unknown> ? TaskArgs<TArgs>[0] : never;

describe("the inputs of a HITL task", () => {
  it("are those of the subject and the body together when they read different ones", () => {
    const dag = new Dag("d");
    const decide = hitl({
      subject: ({ version }: { version: string }) => `Ship ${version}?`,
      body: ({ notes }: { notes: string }) => notes,
      options: ["yes", "no"],
    });

    expectTypeOf<InputsOf<typeof decide>>().toEqualTypeOf<{
      version: TaskRef | string;
      notes: TaskRef | string;
    }>();
    expectTypeOf(dag.task("decide", decide, { version: "1.4", notes: "Faster" })).toEqualTypeOf<
      TaskRef<HITLResult>
    >();

    const rejectsWrongInputs = () => {
      // @ts-expect-error -- `notes` is read by the body, so it is required.
      dag.task("decide", decide, { version: "1.4" });
      // @ts-expect-error -- `note` is not an input of the task.
      dag.task("decide", decide, { version: "1.4", note: "Faster" });
    };
    expect(rejectsWrongInputs).toBeTypeOf("function");
  });

  it("are the subject's, for the body too, when only the subject reads them", () => {
    const decide = approval({ subject: ({ version }: { version: string }) => `Ship ${version}?` });

    expectTypeOf<InputsOf<typeof decide>>().toEqualTypeOf<{ version: TaskRef | string }>();
    expectTypeOf(new Dag("d").task("decide", decide, { version: "1.4" })).toEqualTypeOf<
      TaskRef<HITLResult>
    >();
  });

  it("are the body's when only the body reads them", () => {
    const decide = approval({ subject: "Ship it?", body: ({ notes }: { notes: string }) => notes });

    expectTypeOf<InputsOf<typeof decide>>().toEqualTypeOf<{ notes: TaskRef | string }>();
    expectTypeOf(new Dag("d").task("decide", decide, { notes: "n" })).toEqualTypeOf<
      TaskRef<HITLResult>
    >();
  });

  it("are given by an explicit type argument for a fixed subject", () => {
    const dag = new Dag("d");
    const decide = approval<{ a: string }>({ subject: "s" });

    expectTypeOf<InputsOf<typeof decide>>().toEqualTypeOf<{ a: TaskRef | string }>();

    const rejectsWrongInputs = () => {
      // @ts-expect-error -- `b` is not an input of the task.
      dag.task("x", decide, { b: "value" });
      // @ts-expect-error -- the task takes inputs.
      dag.task("x", decide);
    };
    expect(rejectsWrongInputs).toBeTypeOf("function");
  });

  it("are given by an explicit type argument for each text of a hitl", () => {
    const decide = hitl<{ a: string }, { b: number }>({ subject: "s", options: ["o"] });

    expectTypeOf<InputsOf<typeof decide>>().toEqualTypeOf<{
      a: TaskRef | string;
      b: TaskRef | number;
    }>();
    expectTypeOf(new Dag("d").task("x", decide, { a: "a", b: 1 })).toEqualTypeOf<
      TaskRef<HITLResult>
    >();
  });

  it("are none for a fixed subject and body", () => {
    const dag = new Dag("d");
    const decide = approval({ subject: "s" });

    expectTypeOf<InputsOf<typeof decide>>().toEqualTypeOf<undefined>();
    expectTypeOf(dag.task("x", decide)).toEqualTypeOf<TaskRef<HITLResult>>();

    const rejectsInputs = () => {
      // @ts-expect-error -- the task takes no inputs.
      dag.task("y", decide, { a: "value" });
    };
    expect(rejectsInputs).toBeTypeOf("function");
  });
});
