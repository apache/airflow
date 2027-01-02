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

// The arguments of one mapped instance of a Dag definition's task.
//
// Airflow's supervisor stores the task's bindings as `param` and `kwargs` entries, one per argument,
// which only the Python sidecar can resolve: it reads the upstream XComs and picks this instance's
// element. The runtime sends it the Dag it serialized, and gets back finished values. What is left
// is what only the runtime can do, because the `map` functions are its own: apply them, take a key
// of an `expandKwargs` dict, and spread that dict into the handler's arguments. Every SDK follows
// the order in ADR-0016: the functions, then `kwarg`, then `fallback`.

import type { CoordinatorClient } from "./client.js";
import type {
  ArgBindingsResult,
  KwargsArgBinding,
  LiteralArgBinding,
  ParamArgBinding,
  ResolveArgBindings,
  ResolvedLiteralArgBinding,
  XComSequenceArgBinding,
} from "../generated/supervisor.js";
import type { JsonValue } from "../sdk/client-types.js";
import { isPlainRecord, type MappingRecord } from "../sdk/dag.js";
import { errorMessage } from "../sdk/error-message.js";
import { getMapFunctions, type MapFunction } from "../sdk/mapping.js";
import { describeType } from "../sdk/plain-json.js";
import { isSkipError } from "../sdk/skip.js";

/** How the supervisor ends a task whose arguments cannot be bound: skipped, or failed. */
export type ArgBindingOutcome = "skip" | "fail" | "fail_without_retry";

/**
 * A mapped instance that ends before its handler runs. `fail` follows the task's retries, as the
 * same error does in a Python task; `fail_without_retry` is for a mismatch a retry would meet again.
 */
export class ArgBindingFailure extends Error {
  constructor(
    message: string,
    readonly outcome: ArgBindingOutcome,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "ArgBindingFailure";
  }
}

/** What a Dag definition's mapped instance needs to have its arguments resolved. */
export interface MappedTask {
  /** The task's Dag as the Dag processor reads it. Called once, when the sidecar is asked. */
  readonly serializedDag: () => ResolveArgBindings["dag"];
  /** How the task was called, which holds its `map` functions. Absent when the Dag holds no record. */
  readonly record: MappingRecord | undefined;
}

/** A binding the handler can be given: a value, or every instance of an upstream mapped task. */
export type FinishedBinding = LiteralArgBinding | XComSequenceArgBinding;

type ResolvedBinding = ArgBindingsResult["bindings"][number];

/**
 * Every field a binding may carry when it reaches the runtime, `apply_map`, `kwarg`, `fallback` and
 * `spread` included. A field outside this list comes from a newer Airflow, and ignoring it could
 * bind a different value than the one Airflow meant.
 */
const KNOWN_BINDING_FIELDS: ReadonlySet<string> = new Set([
  "name",
  "kind",
  "value",
  "value_schema",
  "from_default",
  "task_id",
  "apply_map",
  "kwarg",
  "fallback",
  "spread",
]);

/** Refuse a binding that carries a field this SDK does not know, without a retry. */
export function rejectUnknownFields(binding: object): void {
  const unknown = Object.keys(binding).filter((field) => !KNOWN_BINDING_FIELDS.has(field));
  if (unknown.length === 0) return;
  const name = (binding as { name?: unknown }).name;
  const subject = typeof name === "string" ? `Task argument "${name}"` : "A task argument";
  throw new ArgBindingFailure(
    `${subject} has the field ${unknown.map((field) => JSON.stringify(field)).join(", ")}, ` +
      "which this version of @apache-airflow/ts-sdk cannot bind; upgrade it to match this " +
      "Airflow release",
    "fail_without_retry",
  );
}

/**
 * Refuse a binding of a kind this SDK cannot bind, such as one a newer Airflow added. Skipping it
 * would leave the argument unbound, and a retry would be given the same binding.
 */
export function rejectUnboundKind(binding: object): never {
  const { kind, name } = binding as { kind?: unknown; name?: unknown };
  // A `kwargs` binding carries no name.
  const subject = typeof name === "string" ? `Task argument "${name}"` : "A task argument";
  throw new ArgBindingFailure(
    `${subject} has binding kind ${JSON.stringify(kind)}, which this version ` +
      "of @apache-airflow/ts-sdk cannot bind; upgrade it to match this Airflow release",
    "fail_without_retry",
  );
}

/**
 * Refuse a `param` or `kwargs` binding that reached a runtime with nothing to resolve it. Airflow
 * resolves a mapped instance's arguments before it starts the task, so this is a protocol error,
 * and a retry would be given the same binding.
 */
export function rejectUnresolvedBinding(binding: ParamArgBinding | KwargsArgBinding): never {
  const subject =
    binding.kind === "param" ? `Task argument "${binding.name}"` : "The expandKwargs() item";
  throw new ArgBindingFailure(
    `${subject} arrived unresolved, but Airflow resolves a mapped instance's arguments before ` +
      "it starts the task, so this Airflow and this SDK disagree about who resolves them",
    "fail_without_retry",
  );
}

/**
 * Refuse a binding that asks for work only a Dag definition's runtime can do: applying `map`
 * functions, taking a key of an `expandKwargs` dict, or spreading one into the arguments.
 */
export function rejectUnfinishedBinding(binding: ResolvedLiteralArgBinding): void {
  const asks =
    binding.apply_map === true
      ? "apply map() functions"
      : binding.kwarg != null
        ? "take a key of an expandKwargs() dict"
        : binding.spread === true
          ? "spread an expandKwargs() dict"
          : null;
  if (asks === null) return;
  throw new ArgBindingFailure(
    `Task argument "${binding.name}" asks the runtime to ${asks}, but this task has no ` +
      "map() functions of its own to do it with",
    "fail_without_retry",
  );
}

/**
 * Ask the supervisor's Python sidecar for this instance's arguments, then do what is left of them.
 * Throws {@link ArgBindingFailure} when the sidecar says the task must end instead.
 */
export async function resolveMappedBindings(
  task: MappedTask,
  client: CoordinatorClient,
): Promise<FinishedBinding[]> {
  const reply = await client.resolveArgBindings(task.serializedDag());
  if ("bindings" in reply) return finishBindings(reply.bindings, task.record);
  throw new ArgBindingFailure(
    `Failed to resolve the task's arguments: ${reply.error}`,
    reply.outcome,
  );
}

/** A `spread` binding's dict, to be merged into the arguments in place of the `**` entry. */
interface Spread {
  readonly dict: Readonly<Record<string, unknown>>;
}

/**
 * Turn what the sidecar resolved into the bindings the handler is called with: `literal` values,
 * and the `sequence` of a reduce. A binding of any other kind fails the instance.
 *
 * The `map` functions of an `expandKwargs` source build one dict per instance, which every `kwarg`
 * and `spread` binding reads, so they run once and the result is shared.
 */
export function finishBindings(
  bindings: readonly ResolvedBinding[],
  record: MappingRecord | undefined,
): FinishedBinding[] {
  const parts: (FinishedBinding | Spread)[] = [];
  const kwargNames = new Set<string>();
  let kwargsDict: Readonly<Record<string, unknown>> | undefined;
  let kwargsItem: { readonly value: unknown } | undefined;

  for (const binding of bindings) {
    if (binding.kind !== "literal" && binding.kind !== "sequence") rejectUnboundKind(binding);
    rejectUnknownFields(binding);
    if (binding.kind === "sequence") {
      parts.push(binding);
      continue;
    }
    const name = binding.name;
    const fromKwargs = binding.spread === true || binding.kwarg != null;
    let value: unknown = binding.value ?? null;
    if (binding.apply_map === true) {
      if (fromKwargs) {
        kwargsItem ??= {
          value: applyFunctions(callablesOf(record?.expandKwargs, name), value),
        };
        value = kwargsItem.value;
      } else {
        value = applyFunctions(callablesOf(record?.expand?.[name], name), value);
        // Left out, so the handler's default applies, as for a key set to undefined in a literal
        // (ts-sdk ADR-0004, decision 3). Sent on, it would reach the handler as null.
        if (value === undefined) continue;
      }
    }

    if (binding.kwarg != null) {
      const dict = withoutUndefined(
        asDict(value, `The expandKwargs() item for argument "${name}"`),
      );
      kwargsDict = dict;
      kwargNames.add(binding.kwarg);
      if (Object.hasOwn(dict, binding.kwarg)) {
        value = dict[binding.kwarg];
      } else if ("fallback" in binding) {
        value = binding.fallback ?? null;
      } else {
        throw new ArgBindingFailure(`Argument "${name}" has no value at this map index`, "fail");
      }
    }

    if (binding.spread === true) {
      parts.push({ dict: withoutUndefined(asDict(value, "The expandKwargs() item")) });
      continue;
    }
    parts.push({
      name,
      kind: "literal",
      value: value as JsonValue,
      // The schema describes the value the sidecar resolved, which a `map` function replaces.
      ...(binding.value_schema != null &&
        binding.apply_map !== true && {
          value_schema: binding.value_schema,
        }),
    });
  }

  if (kwargsDict !== undefined) rejectUnnamedKeys(kwargsDict, kwargNames);
  return spreadInto(parts);
}

/** The `map` functions an argument asks the runtime to apply, which its Dag must hold. */
function callablesOf(source: unknown, name: string): readonly MapFunction[] {
  const functions = getMapFunctions(source);
  if (functions.length > 0) return functions;
  throw new ArgBindingFailure(
    `Task argument "${name}" asks the runtime to apply map() functions, but this Dag holds none ` +
      "for it",
    "fail_without_retry",
  );
}

/** Apply `map` functions to one element, in call order, as `map` was chained. */
function applyFunctions(functions: readonly MapFunction[], element: unknown): unknown {
  let value = element;
  for (const fn of functions) {
    let next: unknown;
    try {
      next = (fn as (element: unknown) => unknown)(value);
    } catch (err) {
      if (isSkipError(err)) {
        throw new ArgBindingFailure(err.message, "skip", { cause: err });
      }
      throw new ArgBindingFailure(`A map() function failed: ${errorMessage(err)}`, "fail", {
        cause: err,
      });
    }
    if (isPromiseLike(next)) {
      // Nothing will await it, so a rejection must not surface as an unhandled one.
      next.then(undefined, () => undefined);
      throw new ArgBindingFailure(
        "A map() function returned a promise; map() takes a synchronous function",
        "fail_without_retry",
      );
    }
    value = next;
  }
  return value;
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (
    (typeof value === "object" || typeof value === "function") &&
    value !== null &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

function asDict(value: unknown, subject: string): Readonly<Record<string, unknown>> {
  if (isPlainRecord(value)) return value;
  throw new ArgBindingFailure(
    `${subject} must be a plain object, not ${describeType(value)}`,
    "fail",
  );
}

/**
 * A dict that `map` built, without its keys set to `undefined`: such a key counts as left out, so
 * the handler's default applies to it, as for a literal `expandKwargs` object (ts-sdk ADR-0004,
 * decision 3). A symbol key fails the instance, as a literal's does when the Dag is read: no
 * argument is named by one, and `Object.entries` would drop it without a word.
 */
function withoutUndefined(dict: Readonly<Record<string, unknown>>): Record<string, unknown> {
  const symbol = Object.getOwnPropertySymbols(dict)[0];
  if (symbol !== undefined) {
    throw new ArgBindingFailure(
      `expandKwargs() has a key that is a symbol at this map index, ${String(symbol)}; an ` +
        "argument name is a string",
      "fail",
    );
  }
  return Object.fromEntries(Object.entries(dict).filter(([, value]) => value !== undefined));
}

/**
 * A dict that `map` built can hold keys no argument takes, which the sidecar could not see to
 * refuse, so the runtime fails the instance as `expandKwargs` does for a Python task.
 */
function rejectUnnamedKeys(
  dict: Readonly<Record<string, unknown>>,
  named: ReadonlySet<string>,
): void {
  const unknown = Object.keys(dict).filter((key) => !named.has(key));
  if (unknown.length === 0) return;
  throw new ArgBindingFailure(
    `expandKwargs() has unknown parameters at this map index: ${unknown.join(", ")}`,
    "fail",
  );
}

/** Replace each spread dict by one literal per key, refusing a key another argument already has. */
function spreadInto(parts: readonly (FinishedBinding | Spread)[]): FinishedBinding[] {
  const taken = new Set<string>();
  for (const part of parts) if ("name" in part) taken.add(part.name);
  const finished: FinishedBinding[] = [];
  for (const part of parts) {
    if ("name" in part) {
      finished.push(part);
      continue;
    }
    for (const [key, value] of Object.entries(part.dict)) {
      if (taken.has(key)) {
        throw new ArgBindingFailure(
          `expandKwargs() gave "${key}" at this map index, which partial() also sets`,
          "fail",
        );
      }
      taken.add(key);
      finished.push({ name: key, kind: "literal", value: value as JsonValue });
    }
  }
  return finished;
}
