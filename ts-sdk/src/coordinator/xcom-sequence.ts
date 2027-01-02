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

// The runtime side of `XComSequence`: every read is a supervisor call, and the
// server decides which producer rows are live and how they are ordered.

import type { CoordinatorClient, XComSequenceOpts } from "./client.js";
import type { XComSequence } from "../sdk/xcom-sequence.js";

/** Internal: a sequence over the values `opts` names, fetched only when read. */
export class LazyXComSequence<T> implements XComSequence<T> {
  readonly #client: CoordinatorClient;
  readonly #opts: XComSequenceOpts;
  // Throws for an element the reading argument cannot take, given its position in the sequence.
  readonly #checkElement: ((value: unknown, index: number) => void) | undefined;
  // The values cannot change while the reading task runs: every producer it reads has finished.
  #length: Promise<number> | undefined;

  constructor(
    client: CoordinatorClient,
    opts: XComSequenceOpts,
    checkElement?: (value: unknown, index: number) => void,
  ) {
    this.#client = client;
    this.#opts = opts;
    this.#checkElement = checkElement;
  }

  length(): Promise<number> {
    this.#length ??= this.#client.getXComCount(this.#opts).catch((err: unknown) => {
      // A failed count is not remembered, so a later call asks again.
      this.#length = undefined;
      throw err;
    });
    return this.#length;
  }

  async at(index: number): Promise<T> {
    if (!Number.isSafeInteger(index)) {
      throw new RangeError(`An XComSequence index must be an integer, not ${String(index)}`);
    }
    const entry = await this.#client.getXComSequenceItem({ ...this.#opts, offset: index });
    if (!entry.found) {
      throw new RangeError(
        `XComSequence of task "${this.#opts.taskId}" has no value at index ${index}`,
      );
    }
    this.#checkElement?.(entry.value, index);
    return entry.value as T;
  }

  async slice(start?: number, stop?: number): Promise<T[]> {
    for (const [name, bound] of [
      ["start", start],
      ["stop", stop],
    ] as const) {
      if (bound !== undefined && !Number.isSafeInteger(bound)) {
        throw new RangeError(
          `An XComSequence slice ${name} must be an integer, not ${String(bound)}`,
        );
      }
    }
    const values = await this.#client.getXComSequenceSlice({
      ...this.#opts,
      ...(start !== undefined && { start }),
      ...(stop !== undefined && { stop }),
    });
    const first = start !== undefined && start >= 0 ? start : 0;
    values.forEach((value, offset) => this.#checkElement?.(value, first + offset));
    return values as T[];
  }

  async *[Symbol.asyncIterator](): AsyncIterator<T> {
    yield* await this.slice();
  }
}

/**
 * `value` with every `XComSequence` in it read into an array, as Python's serde reads a
 * `LazyXComSequence` into a list when it is pushed. Pushed as it is, a sequence has no fields of its
 * own to send. Each sequence is read once, with one slice. A sequence held by a `Map`, a class
 * instance or any other object that is not an array or a plain object is rejected, since the read
 * values could not replace it there.
 */
export async function materializeXComSequences(value: unknown): Promise<unknown> {
  return materialize(value, new Map(), new Set());
}

async function materialize(
  value: unknown,
  read: Map<LazyXComSequence<unknown>, Promise<unknown[]>>,
  ancestors: Set<object>,
): Promise<unknown> {
  if (value instanceof LazyXComSequence) {
    let values = read.get(value);
    if (values === undefined) read.set(value, (values = value.slice()));
    return values;
  }
  if (typeof value !== "object" || value === null) return value;
  if (!Array.isArray(value) && !isPlainObject(value)) {
    if (findXComSequence(value, new Set())) {
      throw new TypeError(
        "An XComSequence has to be in an array or a plain object to be pushed as an XCom value, " +
          `but it is in a ${value.constructor?.name || "non-plain object"}`,
      );
    }
    return value;
  }
  if (ancestors.has(value)) throw new TypeError("An XCom value cannot contain itself");
  // A copy per container: siblings run concurrently, so a shared set would flag an object two siblings hold.
  const path = new Set(ancestors).add(value);
  if (Array.isArray(value)) {
    return Promise.all(value.map((item) => materialize(item, read, path)));
  }
  const entries = await Promise.all(
    Object.entries(value).map(async ([key, item]) => [key, await materialize(item, read, path)]),
  );
  return Object.fromEntries(entries);
}

/** Whether `value` holds a sequence, at any depth. */
export function holdsXComSequence(value: unknown): boolean {
  return findXComSequence(value, new Set());
}

function findXComSequence(value: unknown, seen: Set<object>): boolean {
  if (value instanceof LazyXComSequence) return true;
  if (typeof value !== "object" || value === null || seen.has(value)) return false;
  seen.add(value);
  return listHeldValues(value).some((item) => findXComSequence(item, seen));
}

function listHeldValues(value: object): unknown[] {
  if (Array.isArray(value)) return value;
  if (value instanceof Map) return [...value.keys(), ...value.values()];
  if (value instanceof Set) return [...value];
  if (value instanceof Date || value instanceof ArrayBuffer || ArrayBuffer.isView(value)) return [];
  return Object.values(value);
}

function isPlainObject(value: object): boolean {
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}
