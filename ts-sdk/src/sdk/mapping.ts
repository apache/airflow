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

// Task mapping: what `expand`, `expandKwargs` and `partial` take, as ts-sdk ADR-0004 spells them.
//
// A source built with `map`, `zip` or `concat` is a tree of the references it reads. Airflow's
// scheduler decides how many instances it gives, and its Python sidecar picks each instance's
// element, so the SDK only records the tree.

import { brand, hasBrand } from "./brand.js";
import type { JsonCompatible } from "./client-types.js";
import { describeType } from "./plain-json.js";
import { isPlainRecord } from "./plain-record.js";
import type { Node, RETURN_TYPE, TaskInputs, TaskRef } from "./dag.js";

/** Marks a mapped task's element type, as `RETURN_TYPE` marks a `TaskRef`'s value. */
declare const ELEMENT_TYPE: unique symbol;

/** A function `map` applies to one element. It may not be async. */
export type MapCallable<T, U> = (element: T) => U extends PromiseLike<unknown> ? never : U;

/**
 * A mapped task, with one instance per element it expands over.
 *
 * It goes on edges and into `expand`. Where an argument is typed `XComSequence<T>`, it is read as
 * a reduce and gives every instance's result, in map-index order.
 */
export interface MappedTaskRef<T = unknown> extends Node {
  /** Airflow task ID, including any TaskGroup prefix. */
  readonly taskId: string;
  /**
   * @internal Never set at run time; the element type, one instance's return value. Required, so a
   * `TaskRef` whose value has no elements does not pass as a source through its `map`.
   */
  readonly [ELEMENT_TYPE]: T;
  /** @internal Never set; keeps a `TaskRef`, whose value is its whole result, from passing as one. */
  readonly [RETURN_TYPE]?: never;
  before(...downstream: readonly Node[]): MappedTaskRef<T>;
  after(...upstream: readonly Node[]): MappedTaskRef<T>;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
  zip<const S extends readonly Expandable[]>(...others: S): ZipSource<[T, ...ElementsOf<S>]>;
  zip<const S extends readonly Expandable[], F extends FillValue>(
    ...others: [...S, ZipOptions<F>]
  ): ZipSource<[T | F, ...ElementsOrFill<S, F>]>;
  concat(...others: readonly Expandable<T>[]): ConcatSource<T>;
}

/** What `map` returns: only `map` again, so a `map()` stays outermost. */
export interface MapSource<T> {
  /** @internal Never set at run time; required, as {@link MappedTaskRef}'s is. */
  readonly [ELEMENT_TYPE]: T;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
}

/** What `zip` returns: only `map`, so a `zip()` never goes inside another. */
export interface ZipSource<T> {
  /** @internal Never set at run time; required, as {@link MappedTaskRef}'s is. */
  readonly [ELEMENT_TYPE]: T;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
}

/** What `concat` returns. */
export interface ConcatSource<T> {
  /** @internal Never set at run time; required, as {@link MappedTaskRef}'s is. */
  readonly [ELEMENT_TYPE]: T;
  /** @internal Never set; keeps a `TaskRef`, whose value is its whole result, from passing as one. */
  readonly [RETURN_TYPE]?: never;
  map<U>(fn: MapCallable<T, U>): MapSource<U>;
  concat(...others: readonly Expandable<T>[]): ConcatSource<T>;
}

/**
 * A `zip` padding: a JSON value that is not and holds no object. Airflow passes the padding to the
 * handler as it was serialized, and an object is serialized with a type wrapper, which the handler
 * would get in its place.
 */
export type FillValue = string | number | boolean | null | readonly FillValue[];

/** `padding` makes a `zip` as long as its longest source, standing in for the missing items. */
export interface ZipOptions<F extends FillValue> {
  padding: F;
}

/** A value with elements: an array or a record. `map` takes either. */
export type HasElements = readonly unknown[] | Readonly<Record<string, unknown>>;

/**
 * What `zip` and `concat` read the elements of: an array. Python's zip indexes a dict by position,
 * which gives no element, and its concat yields a dict's keys, so neither takes a record.
 */
export type HasItems = readonly unknown[];

/** An array's element, or a record's `[key, value]` pair. */
export type ElementOf<R> = R extends readonly (infer E)[]
  ? E
  : R extends Readonly<Record<infer K extends string, infer V>>
    ? [K, V]
    : never;

/** What `zip` and `concat` take: something with elements of `T`. A `zip` or `map` result is not. */
export type Expandable<T = unknown> = TaskRef<readonly T[]> | MappedTaskRef<T> | ConcatSource<T>;

/**
 * Each `zip` source's element type, in order. Read off the brands rather than the reference types,
 * whose own `zip` would make this type refer to itself.
 */
export type ElementsOf<S extends readonly unknown[]> = {
  [I in keyof S]: S[I] extends { readonly [RETURN_TYPE]?: infer R }
    ? [Exclude<R, undefined>] extends [never]
      ? S[I] extends { readonly [ELEMENT_TYPE]?: infer E }
        ? E
        : never
      : ElementOf<R>
    : S[I] extends { readonly [ELEMENT_TYPE]?: infer E }
      ? E
      : S[I] extends ConcatSource<infer E>
        ? E
        : never;
};

/** Each `zip` source's element type, or the padding type where that source runs out. */
export type ElementsOrFill<S extends readonly unknown[], F> = {
  [I in keyof S]: ElementsOf<[S[I]]>[0] | F;
};

/** What one expanded argument of type `T` can be given. */
export type ExpandSource<T> =
  | readonly JsonCompatible<T>[]
  | (T extends readonly [infer K extends string, infer V]
      ? // The index signature holds every value to `V`, also for an object that is not a literal.
        | (Readonly<Record<K, JsonCompatible<V>>> & { readonly [key: string]: JsonCompatible<V> })
        | TaskRef<Readonly<Record<K, V>>>
      : never)
  | TaskRef<readonly T[]>
  | MappedTaskRef<T>
  | MapSource<T>
  | ZipSource<T>
  | ConcatSource<T>;

/** The inputs of an `expand` call: one source per expanded argument. */
export type ExpandInputs<TArgs> = { [K in keyof TArgs]: ExpandSource<TArgs[K]> };

/**
 * What `expandKwargs` takes: elements that are each one instance's remaining arguments, an object
 * even when `partial` has given every argument.
 */
export type KwargsSource<TArgs> =
  | readonly (JsonCompatible<TArgs> & object)[]
  | TaskRef<readonly (TArgs & object)[]>
  | MappedTaskRef<TArgs & object>
  | MapSource<TArgs & object>;

/** `never` for an argument type with no known keys, which turns every mapping method off. */
export type Keyed<TArgs> = string extends keyof TArgs ? never : TArgs;

/** The keys `partial` gives a value: one set to `undefined` is left out, for `expand` to give. */
export type GivenKeys<P> = {
  [K in keyof P]-?: [P[K]] extends [never] ? K : [P[K]] extends [undefined] ? never : K;
}[keyof P];

/** Every key of every member of a union, where `keyof` gives only the keys all members share. */
export type KeysOfUnion<T> = T extends unknown ? keyof T : never;

/** The arguments some member of a union requires, with a type that does not take `undefined`. */
export type RequiredArgKeys<T> = T extends unknown
  ? { [K in keyof T]-?: undefined extends T[K] ? never : K }[keyof T]
  : never;

/**
 * What `partial` leaves to `expand`: each member of a union handler's arguments that has every key
 * `P` names and whose types `P`'s values fit, without the keys `P` gives.
 */
export type PartialRest<TArgs, P> = TArgs extends unknown
  ? [Exclude<keyof P, keyof TArgs>] extends [never]
    ? P extends Partial<TaskInputs<TArgs>>
      ? Omit<TArgs, GivenKeys<P>>
      : never
    : never
  : never;

/** What `partial` returns: `expand` or `expandKwargs` maps the task with these arguments. */
export interface PartialTask<TRest, TReturn> {
  /**
   * `never` once `partial` has taken every argument, so `expand({})` does not compile. Every
   * member's keys count, as a union handler's members each leave their own.
   */
  expand(
    inputs: [KeysOfUnion<TRest>] extends [never] ? never : ExpandInputs<TRest>,
  ): MappedTaskRef<Exclude<TReturn, undefined>>;
  /** Once `partial` gives every argument, each element is an empty object, not an array. */
  expandKwargs(
    source: KwargsSource<[KeysOfUnion<TRest>] extends [never] ? Record<string, never> : TRest>,
  ): MappedTaskRef<Exclude<TReturn, undefined>>;
}

/**
 * What `dag.task(taskId, handler)` returns for a handler that takes arguments, when its inputs are
 * left out: `expand` or `expandKwargs` maps the task. It is not a `TaskRef`, so a task that is never
 * expanded cannot be used downstream; it runs once with no inputs.
 *
 * A key `partial` sets to `undefined` is left out, for `expand` to give; a required argument cannot
 * take a value that may be `undefined`. For a handler that takes a union, `partial` keeps the members
 * its keys and values fit, so `.partial({ kind: "mail" })` leaves the mail member's other arguments to
 * `expand`.
 */
export interface MappableTask<TArgs extends object, TReturn> {
  expand(inputs: ExpandInputs<Keyed<TArgs>>): MappedTaskRef<Exclude<TReturn, undefined>>;
  expandKwargs(source: KwargsSource<Keyed<TArgs>>): MappedTaskRef<Exclude<TReturn, undefined>>;
  partial<const P extends Partial<TaskInputs<Keyed<TArgs>>>>(
    inputs: P &
      Record<Exclude<keyof P, KeysOfUnion<TArgs>>, never> & {
        // A required argument can be left out with an undefined, for `expand` to give it, but
        // not given a value that may be undefined: in a union, if any member requires it.
        [K in keyof P & RequiredArgKeys<TArgs>]: [P[K]] extends [undefined]
          ? undefined
          : Exclude<P[K], undefined>;
      },
  ): PartialTask<PartialRest<TArgs, P>, TReturn>;
}

/** Internal: a task's reference, as a leaf of a source tree. `owner` is the reference itself. */
export interface RefNode {
  readonly kind: "ref";
  readonly dagId: string;
  readonly taskId: string;
  readonly owner: object;
}

/** Internal: the tree a source records, by what it reads. */
export type SourceNode =
  | RefNode
  | {
      readonly kind: "map";
      readonly arg: SourceNode;
      readonly fns: readonly ((value: never) => unknown)[];
    }
  | {
      readonly kind: "zip";
      readonly args: readonly SourceNode[];
      readonly padding?: { readonly value: FillValue };
    }
  | { readonly kind: "concat"; readonly args: readonly SourceNode[] };

const SOURCE_BRAND = "ExpandSource";
const MAPPED_TASK_REF_BRAND = "MappedTaskRef";
const sourceNodes = new WeakMap<object, SourceNode>();

/** Internal: whether `value` is a mapped task's reference. */
export function isMappedTaskRef(value: unknown): value is MappedTaskRef {
  return hasBrand(value, MAPPED_TASK_REF_BRAND);
}

/** Internal: whether `value` is a source `map`, `zip` or `concat` built. */
export function isSource(value: unknown): boolean {
  return hasBrand(value, SOURCE_BRAND);
}

/** Internal: the tree of a source or a reference, or `undefined` for anything else. */
export function getSourceNode(value: unknown): SourceNode | undefined {
  // A task's reference is a function, so that calling it can explain itself.
  if ((typeof value !== "object" && typeof value !== "function") || value === null)
    return undefined;
  return sourceNodes.get(value);
}

/** Internal: a function `map` was given, as the runtime applies it to one element. */
export type MapFunction = (element: never) => unknown;

/**
 * Internal: the functions of the outermost `map` of an expand source, in call order. None for a
 * source that has no `map`, and for anything that is not a source.
 */
export function getMapFunctions(source: unknown): readonly MapFunction[] {
  const node = getSourceNode(source);
  return node?.kind === "map" ? node.fns : [];
}

/** Internal: every task reference a source reads, in the order it reads them. */
export function getSourceRefs(node: SourceNode): RefNode[] {
  switch (node.kind) {
    case "ref":
      return [node];
    case "map":
      return getSourceRefs(node.arg);
    case "zip":
    case "concat":
      return node.args.flatMap(getSourceRefs);
  }
}

/** Internal: brand a mapped task's reference, and give it the methods a source has. */
export function makeMappedTaskRef<T>(
  ref: Omit<MappedTaskRef<T>, "map" | "zip" | "concat" | typeof ELEMENT_TYPE>,
): MappedTaskRef<T> {
  const mapped = { ...ref } as MappedTaskRef<T>;
  addSourceMethods(mapped, { kind: "ref", dagId: ref.dagId, taskId: ref.taskId, owner: mapped });
  brand(mapped, MAPPED_TASK_REF_BRAND);
  return mapped;
}

/** Internal: give a `TaskRef` the `map`, `zip` and `concat` of a reference whose value has elements. */
export function addSourceMethods<T extends object>(
  target: T,
  node: SourceNode,
): T & Record<"map" | "zip" | "concat", (...args: unknown[]) => unknown> {
  sourceNodes.set(target, node);
  return Object.assign(target, {
    map: (fn: unknown) => makeSource("map", mapNode(node, fn)),
    zip: (...others: unknown[]) => makeSource("zip", zipNode(node, others)),
    concat: (...others: unknown[]) => makeSource("concat", concatNode(node, others)),
  });
}

function makeSource(kind: "map" | "zip" | "concat", node: SourceNode): object {
  const source: Record<string, unknown> = {
    map: (fn: unknown) => makeSource("map", mapNode(node, fn)),
  };
  if (kind === "concat") {
    source["concat"] = (...others: unknown[]) => makeSource("concat", concatNode(node, others));
  }
  sourceNodes.set(source, node);
  brand(source, SOURCE_BRAND);
  return Object.freeze(source);
}

function mapNode(node: SourceNode, fn: unknown): SourceNode {
  if (typeof fn !== "function") {
    throw new TypeError(`map() takes a function of one element, not ${typeof fn}`);
  }
  if (fn.constructor?.name === "AsyncFunction") {
    throw new TypeError("map() takes a synchronous function; a map callable cannot be async");
  }
  const callable = fn as (value: never) => unknown;
  // Chained map() calls are one wrapper with several callables, applied in order.
  if (node.kind === "map") return { kind: "map", arg: node.arg, fns: [...node.fns, callable] };
  return { kind: "map", arg: node, fns: [callable] };
}

function zipNode(node: SourceNode, others: unknown[]): SourceNode {
  const last = others.at(-1);
  let padding: { value: FillValue } | undefined;
  if (typeof last === "object" && last !== null && !getSourceNode(last) && "padding" in last) {
    others = others.slice(0, -1);
    const value = (last as { padding: unknown }).padding;
    if (value === undefined) {
      throw new TypeError(
        "zip() padding cannot be undefined, which has no JSON form; pad with null",
      );
    }
    // A copy, so a change the author makes to the padding afterwards changes nothing.
    padding = { value: copyFillValue(value, "", new Set()) };
  }
  // Python's zip() takes no other source too, and pairs each element with nothing.
  const args = [node, ...others.map((other) => expandableNode(other, "zip()"))];
  return padding === undefined ? { kind: "zip", args } : { kind: "zip", args, padding };
}

/** Check a `zip` padding, and copy it: a JSON value that is not and holds no object. */
function copyFillValue(value: unknown, path: string, ancestors: Set<object>): FillValue {
  const where = path === "" ? "" : ` at ${path}`;
  if (value === null || typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (Array.isArray(value)) {
    if (ancestors.has(value)) throw new TypeError(`zip() padding refers back to itself${where}`);
    ancestors.add(value);
    try {
      // `map` keeps an empty slot, which the Dag would record as null.
      for (let index = 0; index < value.length; index++) {
        if (!(index in value)) {
          throw new TypeError(
            `zip() padding holds an empty slot at ${path}[${index}], which the Dag would record ` +
              "as null; give every element a value",
          );
        }
      }
      return value.map((item, index) => copyFillValue(item, `${path}[${index}]`, ancestors));
    } finally {
      ancestors.delete(value);
    }
  }
  if (isPlainRecord(value)) {
    throw new TypeError(
      `zip() padding cannot be or hold an object${where}: Airflow hands the padding to the ` +
        "handler as it was serialized, with a type wrapper around an object; pad with a string, a " +
        "number, a boolean, null or an array of them",
    );
  }
  throw new TypeError(
    `zip() padding holds ${describeType(value)}${where}, which JSON cannot carry; pad with a ` +
      "string, a number, a boolean, null or an array of them",
  );
}

function concatNode(node: SourceNode, others: unknown[]): SourceNode {
  // Python's concat() takes no other source too, and yields the elements of this one.
  const head = node.kind === "concat" ? node.args : [node];
  return {
    kind: "concat",
    args: [...head, ...others.map((other) => expandableNode(other, "concat()"))],
  };
}

function expandableNode(value: unknown, method: string): SourceNode {
  const node = getSourceNode(value);
  if (node === undefined || node.kind === "map" || node.kind === "zip") {
    throw new TypeError(
      `${method} takes a task's reference or a concat() result, not ` +
        (node === undefined ? `${typeof value}` : "a map() or zip() result; call map() last"),
    );
  }
  return node;
}
