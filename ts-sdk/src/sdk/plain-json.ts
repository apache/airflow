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

import type { JsonValue } from "./client-types.js";
import { isPlainRecord } from "./plain-record.js";

/**
 * Copy a value as plain JSON, without the `{__type, __var}` wrapper of Dag serialization.
 * It checks a literal argument, which Python writes as it is and the runtime hands to the
 * handler undecoded, and each request to the supervisor, such as an XCom push.
 *
 * A value JSON cannot carry, such as a `Date` or a `Map`, is rejected with a `TypeError`
 * rather than reaching the other side as something else.
 */
export function toPlainJson(
  value: unknown,
  label: string,
  path = "",
  ancestors: Set<object> = new Set(),
): JsonValue {
  if (value === null || value === undefined) return null;
  if (typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (Array.isArray(value) || isPlainRecord(value)) {
    // Only the containers above this one count, so a value shared in two places is fine.
    if (ancestors.has(value)) {
      throw new TypeError(
        `${label} refers back to itself${path ? ` at ${path}` : ""}, so it cannot be recorded`,
      );
    }
    ancestors.add(value);
    try {
      if (Array.isArray(value)) {
        return value.map((item, index) => toPlainJson(item, label, `${path}[${index}]`, ancestors));
      }
      const copy: Record<string, JsonValue> = {};
      for (const [key, item] of Object.entries(value)) {
        // defineProperty, not assignment: `copy["__proto__"] = x` sets the prototype and drops the key.
        Object.defineProperty(copy, key, {
          value: toPlainJson(item, label, path ? `${path}.${key}` : key, ancestors),
          enumerable: true,
          writable: true,
          configurable: true,
        });
      }
      return copy;
    } finally {
      ancestors.delete(value);
    }
  }
  const where = path ? ` at ${path}` : "";
  throw new TypeError(
    `${label} holds ${describeType(value)}${where}, which JSON cannot carry; pass a string, a ` +
      "finite number, a boolean, null, an array or a plain object",
  );
}

/** A value's type as a noun phrase for an error message, such as "a Date" or "an array". */
export function describeType(value: unknown): string {
  if (value === null) return "null";
  if (Array.isArray(value)) return "an array";
  if (typeof value === "number" && !Number.isInteger(value)) return String(value);
  const noun =
    typeof value === "object" && !isPlainRecord(value) ? getClassName(value) : typeof value;
  return `${/^[aeiou]/i.test(noun) ? "an" : "a"} ${noun}`;
}

function getClassName(value: object): string {
  const prototype = Object.getPrototypeOf(value) as { constructor?: { name?: string } } | null;
  return prototype?.constructor?.name || "object";
}
