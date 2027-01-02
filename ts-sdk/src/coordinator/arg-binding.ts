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

// The TaskFlow call arguments Airflow captured for a task, delivered by name.
//
// A Python Dag declares a task that runs in another language with `@task.stub`
// and calls it TaskFlow-style, as in `transform("uk", extract())`. Airflow
// materializes that call site into an ordered, named spec and delivers it as
// `StartupDetails.ti_context.arg_bindings`; this turns it back into the object
// the handler destructures, pulling any upstream output the call passed.
//
// Names bind by folding on both sides, so nothing has to be declared for a
// Python `region_code` to reach a handler's `regionCode`.

import { XCOM_RETURN_KEY, type CoordinatorClient } from "./client.js";
import type { LogChannel } from "./log-channel.js";
import {
  rejectUnboundKind,
  rejectUnfinishedBinding,
  rejectUnknownFields,
  rejectUnresolvedBinding,
  resolveMappedBindings,
  type MappedTask,
} from "./mapped-args.js";
import { LazyXComSequence } from "./xcom-sequence.js";
import type {
  ArgBindings,
  ArgValueSchema,
  LiteralArgBinding,
  TaskArgBinding,
  XComArgBinding,
  XComSequenceArgBinding,
} from "../generated/supervisor.js";
import type { JsonValue } from "../sdk/client-types.js";
import type { XComSequence } from "../sdk/xcom-sequence.js";

/** The kinds this SDK binds. The supervisor's sidecar resolves `param` and `kwargs` into these first. */
type BindableArg = XComArgBinding | LiteralArgBinding | XComSequenceArgBinding;

/** What Airflow stamps on an argument the Dag declared as a Python `int`. */
const INT64_FORMAT = "int64";

const PROTOCOL_PROBES = new Set(["then", "toJSON"]);

/**
 * Fold a name to the token both sides are matched on.
 *
 * Identical to the Go SDK's `strings.ToLower(strings.ReplaceAll(name, "_", ""))`,
 * so one Python signature binds the same way in either SDK. Only `_` is
 * removed, because it is the only separator a Python parameter name can
 * contain.
 */
export function foldArgName(name: string): string {
  return name.replaceAll("_", "").toLowerCase();
}

/** A task's TaskFlow call arguments, ready to hand to its handler. */
export interface BoundArgs {
  /**
   * The object the handler is called with, a Proxy over the wire names: reading
   * a name folds it on demand, so `regionCode` and `region_code` both reach
   * Python's `region_code`.
   */
  readonly args: object;
  /**
   * Python's names, in the calling signature's declaration order. What
   * `Object.keys(args)` yields, and what a failing task reports.
   */
  readonly names: readonly string[];
}

/**
 * One bound argument: an upstream's value as XCom stores it, which is JSON, or, for an upstream the
 * task reads every value of, a sequence that fetches those JSON values when read.
 */
type BoundValue = JsonValue | XComSequence<JsonValue>;

const EMPTY_ARGS: BoundArgs = { args: Object.freeze({}), names: Object.freeze([]) };

/** What {@link resolveArgs} needs beyond the spec itself. */
export interface ArgBindingDeps {
  readonly client: CoordinatorClient;
  /** The task's abort signal, so a terminated task stops mid-pull. */
  readonly signal: AbortSignal;
  readonly logs: LogChannel;
  /** Renames the handler declared with `withArgNames`, which beat folding. */
  readonly argNames: ReadonlyMap<string, string>;
  /**
   * The arguments, by name, that read every iteration of a loop task as an `XComSequence` rather
   * than one value, as `all()` recorded them in the Dag.
   */
  readonly allIterationsArgs?: ReadonlySet<string>;
  /**
   * Set for a mapped instance of a Dag definition's task, whose `param` and `kwargs` bindings only
   * the supervisor's Python sidecar can resolve. The bindings it sends replace the stored ones.
   */
  readonly mapped?: MappedTask;
}

/**
 * Resolve `ti_context.arg_bindings` into the object a task handler receives.
 *
 * A binding this SDK cannot honour fails the task before the handler can write anything, and a
 * mapped instance the sidecar says must end throws an `ArgBindingFailure`.
 */
export async function resolveArgs(
  bindings: ArgBindings | undefined,
  deps: ArgBindingDeps,
): Promise<BoundArgs> {
  // Absent for an Airflow too old to send a spec, and for a task called with no
  // arguments. Both mean the handler's parameter has nothing in it.
  if (bindings == null || bindings.length === 0) return EMPTY_ARGS;

  // A mapped instance's stored bindings are only a list of what to resolve; it binds what comes back.
  const resolved: readonly TaskArgBinding[] =
    deps.mapped === undefined
      ? bindings
      : await abortable(() => resolveMappedBindings(deps.mapped!, deps.client), deps.signal);

  // Checked in full before anything is pulled, leaving no half-resolved call behind.
  const bindable = resolved.map(checkBindable);

  const names: string[] = [];
  const byFold = new Map<string, string>();
  let pullsUpstream = false;
  for (const binding of bindable) {
    const name = binding.name;
    const fold = foldArgName(name);
    const clash = byFold.get(fold);
    if (clash !== undefined) {
      throw new Error(
        `Task arguments "${clash}" and "${name}" both fold to "${fold}", so a handler cannot ` +
          "name them apart; rename one in the @task.stub signature",
      );
    }
    byFold.set(fold, name);
    names.push(name);
    pullsUpstream ||= binding.kind === "xcom";
  }

  // Every upstream pull in flight at once, so a task called with four of them
  // waits for one round-trip rather than four.
  const resolveAll = (): Promise<[string, BoundValue][]> =>
    Promise.all(
      bindable.map(async (binding): Promise<[string, BoundValue]> => [
        binding.name,
        binding.kind === "literal"
          ? literalValue(binding.value)
          : // A reduce of a mapped task reads every instance's value through a sequence binding.
            binding.kind === "sequence" || deps.allIterationsArgs?.has(binding.name)
            ? // Nothing is fetched until the handler reads it, as Python's LazyXComSequence does.
              new LazyXComSequence(
                deps.client,
                { key: XCOM_RETURN_KEY, taskId: binding.task_id },
                elementCheck(binding),
              )
            : await pullXComArg(binding, deps.client),
      ]),
    );
  // Literals need no request, so only a call that pulls races the abort signal.
  const entries = pullsUpstream ? await abortable(resolveAll, deps.signal) : await resolveAll();

  return { args: makeArgsProxy(names, byFold, new Map(entries), deps), names };
}

/** Airflow omits `value` for a literal whose value is null. */
function literalValue(value: unknown): JsonValue {
  return (value ?? null) as JsonValue;
}

/**
 * Refuse a binding this SDK cannot honour, before any of them is resolved. A retry would be given
 * the same binding, so the task fails without one.
 */
function checkBindable(binding: TaskArgBinding): BindableArg {
  if (binding.kind === "xcom" || binding.kind === "sequence") {
    rejectUnknownFields(binding);
    return binding;
  }
  if (binding.kind === "literal") {
    rejectUnknownFields(binding);
    rejectUnfinishedBinding(binding);
    checkExactInteger(binding.name, literalValue(binding.value), binding.value_schema);
    return binding;
  }
  // The supervisor's sidecar resolves these before the task starts, so one here was never resolved.
  if (binding.kind === "param" || binding.kind === "kwargs") {
    return rejectUnresolvedBinding(binding);
  }
  // A kind this SDK does not bind, or one a newer Airflow added.
  return rejectUnboundKind(binding);
}

/**
 * The check a sequence applies to each element it reads: the integer check of the element schema
 * that a Python stub's `list[int]` parameter gives as its `items`.
 */
function elementCheck(binding: BindableArg): ((value: unknown, index: number) => void) | undefined {
  // `list[int] | None` puts the array schema in an anyOf with null, and `list[str] | list[int]` has
  // one array schema per member, each of whose integers is checked.
  const items = schemaBranches(binding.value_schema)
    .filter((branch) => branch["type"] === "array")
    .map((branch) => branch["items"])
    .filter(isSchema);
  if (items.length === 0) return undefined;
  return (value, index) => {
    for (const schema of items) {
      checkExactInteger(`${binding.name}[${index}]`, value as JsonValue, schema);
    }
  };
}

function isSchema(value: unknown): value is ArgValueSchema {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * `schema` and the branches of its `anyOf` or `oneOf`, where pydantic puts an optional type such as
 * `int | None` beside `null`.
 */
function schemaBranches(schema: ArgValueSchema | null | undefined): ArgValueSchema[] {
  if (!isSchema(schema)) return [];
  const branches = [schema];
  for (const key of ["anyOf", "oneOf"]) {
    const listed = schema[key];
    if (Array.isArray(listed)) branches.push(...listed.filter(isSchema));
  }
  return branches;
}

/** Pull the upstream task's output this argument was called with. */
async function pullXComArg(binding: XComArgBinding, client: CoordinatorClient): Promise<JsonValue> {
  const entry = await client.getXComEntry({ key: XCOM_RETURN_KEY, taskId: binding.task_id });
  if (!entry.found) {
    throw new Error(
      `Task argument "${binding.name}" takes the output of upstream task "${binding.task_id}", ` +
        `which pushed no ${XCOM_RETURN_KEY} XCom; a task that returns nothing or sets doXcomPush to false pushes none`,
    );
  }
  checkExactInteger(binding.name, entry.value, binding.value_schema);
  return entry.value;
}

/**
 * Refuse an integer JavaScript already failed to hold.
 *
 * A Python `int` outranges what a `number` represents exactly, so binding one
 * silently hands the handler a different value from the one the Dag produced.
 */
function checkExactInteger(
  name: string,
  value: JsonValue,
  schema: ArgValueSchema | null | undefined,
): void {
  if (!schemaBranches(schema).some((branch) => branch["format"] === INT64_FORMAT)) return;
  if (typeof value !== "number" || Math.abs(value) <= Number.MAX_SAFE_INTEGER) return;
  throw new Error(
    `Task argument "${name}" is a 64-bit integer of ${value}, beyond the ` +
      `±${Number.MAX_SAFE_INTEGER} a JavaScript number holds exactly, so its low digits ` +
      "are already lost; carry it across the language boundary as a string instead",
  );
}

/**
 * Run `work`, giving up as soon as `signal` aborts.
 *
 * The comm channel cannot cancel a request in flight, so this abandons the reply, not the pull.
 * Nothing else listens for termination while arguments resolve, so a mid-pull kill would stall.
 * `work` is a thunk so an already-aborted task issues no request at all.
 */
async function abortable<T>(work: () => Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) throw abortError(signal);
  let onAbort!: () => void;
  const aborted = new Promise<never>((_resolve, reject) => {
    onAbort = () => reject(abortError(signal));
  });
  signal.addEventListener("abort", onAbort, { once: true });
  try {
    return await Promise.race([work(), aborted]);
  } finally {
    signal.removeEventListener("abort", onAbort);
  }
}

function abortError(signal: AbortSignal): Error {
  const reason: unknown = signal.reason;
  return new Error(
    "Aborted while resolving this task's arguments from its upstream tasks: " +
      (reason instanceof Error ? reason.message : String(reason)),
  );
}

/**
 * The object a handler destructures.
 *
 * A Proxy rather than a pre-built object with both spellings, because the SDK
 * has no way to know which spelling a handler will use: it sees Python's names
 * and nothing else. Folding on read means binding needs nothing declared on
 * either side, and no guess about the TypeScript name is ever materialized.
 * It is also what lets a `withArgNames` entry take precedence, decided per read.
 */
function makeArgsProxy(
  names: readonly string[],
  byFold: ReadonlyMap<string, string>,
  values: ReadonlyMap<string, BoundValue>,
  deps: ArgBindingDeps,
): object {
  const { argNames, logs } = deps;
  const resolve = (property: string): string | undefined => {
    // An explicit rename wins and never falls back to folding, so a wrong entry misses.
    const renamed = argNames.get(property);
    if (renamed !== undefined) return values.has(renamed) ? renamed : undefined;
    return values.has(property) ? property : byFold.get(foldArgName(property));
  };

  // A null prototype so a read never reaches Object.prototype: a Python
  // argument named `constructor` or `toString` must bind like any other, and a
  // handler destructuring one that was not passed must miss rather than get a
  // function.
  return new Proxy(Object.create(null) as Record<string, unknown>, {
    get(_target, property) {
      // Only string keys are arguments. A symbol read is something else, such
      // as `Symbol.toPrimitive` during string coercion, and is not a miss.
      if (typeof property !== "string") return undefined;
      const name = resolve(property);
      if (name !== undefined) return values.get(name);
      if (PROTOCOL_PROBES.has(property)) return undefined;
      // Logged, never thrown: a destructuring default such as
      // `{ runId = "manual" }` is a legitimate miss, and nothing here can tell
      // one from a typo.
      logs.warning("Task argument not bound by this task's call", {
        requested: property,
        // Tells a wrong `withArgNames` entry apart from an argument the call never passed.
        renamed_to: argNames.get(property) ?? null,
        bound: [...names],
      });
      return undefined;
    },
    has(_target, property) {
      // `in` folds like a read, so `"regionCode" in args` answers for the
      // Python `region_code` the handler would actually receive.
      return typeof property === "string" && resolve(property) !== undefined;
    },
    ownKeys() {
      // Python's names: the SDK has no TypeScript-side names to enumerate, so
      // `Object.keys` and rest destructuring (`{ ...rest }`) report what the
      // wire actually delivered.
      return [...names];
    },
    getOwnPropertyDescriptor(_target, property) {
      if (typeof property !== "string" || !values.has(property)) return undefined;
      // Enumerable and configurable, or `ownKeys` would throw an invariant
      // error for a key the target itself does not have.
      return {
        value: values.get(property),
        writable: false,
        enumerable: true,
        configurable: true,
      };
    },
    set(_target, property) {
      throw new Error(
        `Cannot assign to task argument ${String(property)}: bound arguments are read-only`,
      );
    },
    deleteProperty(_target, property) {
      throw new Error(
        `Cannot delete task argument ${String(property)}: bound arguments are read-only`,
      );
    },
  });
}
