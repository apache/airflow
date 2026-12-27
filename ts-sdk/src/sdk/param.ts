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

// Dag and task params as the author declares them.
// See ts-sdk/adr/0008-dag-params-authoring-interface.md.

import type { JsonValue } from "./client-types.js";
import { toPlainJson } from "./plain-json.js";
import { isPlainRecord } from "./plain-record.js";

/**
 * One Dag or task param, as Python's `Param` holds it.
 *
 * Give it a `value`, its default, or `required: true` when the run's `conf` has to supply it. A
 * `value` of `null` is a default like any other, so a run that leaves the param out passes when the
 * `schema` allows null. Airflow checks a run's `conf` against the Dag's params only, so a run that
 * leaves out a `required: true` param of a task is still created, and the worker then fails that task
 * before it starts with "Invalid params".
 *
 * The `value` is not checked against the `schema` when the Dag is defined, because the SDK has no
 * JSON Schema validator. Airflow validates the Dag's params when it creates a run, so for a default
 * that does not match its schema the scheduler logs "Failed creating DagRun" and creates no run, and
 * a manual trigger that does not give a valid value is refused with a 400. For a task's param, the
 * run is created, and unless its `conf` gives a valid value, the worker fails the task before it
 * starts. A Dag with a schedule cannot have a param with `required: true`; only a Dag with no
 * schedule can.
 */
export type Param = {
  readonly description?: string;
  /** JSON Schema keys, such as `type`, `enum` and `minimum`. */
  readonly schema?: Readonly<Record<string, JsonValue>>;
} & (
  | /** Default value; `null` is a default like any other. */
    { readonly value: JsonValue; readonly required?: never }
    /** No default: the run's `conf` must supply it. */
  | { readonly required: true; readonly value?: never }
);

/**
 * The params of a Dag or a task, by name. Not exported: the public API spells it
 * `Readonly<Record<string, Param>>`, as HITL spells its params.
 */
export type Params = Readonly<Record<string, Param>>;

const PARAM_KEYS: ReadonlySet<string> = new Set(["value", "description", "schema", "required"]);

// The server builds a param as `SerializedParam(default=..., description=..., source=..., **schema)`,
// so a schema key with one of these names makes the Dag fail to load. A `self` key collides with the
// receiver of `SerializedParam.__init__` and fails with "got multiple values for argument 'self'".
const RESERVED_SCHEMA_KEYS: ReadonlySet<string> = new Set([
  "default",
  "description",
  "source",
  "self",
]);

/**
 * Check a `params` option and return a frozen copy of it. Throws when it is not an object of
 * params, or when a param is not one the serializer can write: an unknown key, neither a `value`
 * nor `required: true` or both, a `description` that is not a string, or a `value` or `schema`
 * that is not plain JSON.
 *
 * TypeScript already says so, but a plain-JavaScript author or an
 * `as Readonly<Record<string, Param>>` cast lands here, and the last point before the scheduler is a
 * poor place to find out.
 */
export function checkParams(params: unknown, owner: string): Params {
  if (params === undefined) return Object.freeze({});
  if (!isPlainRecord(params)) {
    throw new Error(`params in the spec for ${owner} must be an object of params by name`);
  }
  // No prototype, so a param named `__proto__` is kept like any other.
  const checked: Record<string, Param> = Object.create(null) as Record<string, Param>;
  for (const [name, param] of Object.entries(params)) {
    checked[name] = checkParam(name, param, owner);
  }
  return Object.freeze(checked);
}

function checkParam(name: string, param: unknown, owner: string): Param {
  const label = `param "${name}" in the spec for ${owner}`;
  if (name === "") throw new Error(`a param in the spec for ${owner} must have a non-empty name`);
  if (!isPlainRecord(param)) {
    throw new Error(`${label} must be an object, such as { value: ... } or { required: true }`);
  }
  for (const key of Object.keys(param)) {
    if (!PARAM_KEYS.has(key)) throw new Error(`${label} has an unknown key "${key}"`);
  }
  const { description, schema, required } = param;
  const hasValue = param["value"] !== undefined;
  if (required !== undefined && required !== true) {
    throw new Error(
      `${label} key "required" must be true; give a "value" for a param with a default`,
    );
  }
  if (hasValue && required === true) {
    throw new Error(`${label} cannot have both a "value" and "required: true"`);
  }
  if (!hasValue && required !== true) {
    throw new Error(
      `${label} needs a "value", or "required: true" when the run's conf must supply it`,
    );
  }
  if (description !== undefined && typeof description !== "string") {
    throw new Error(`${label} key "description" must be a string`);
  }
  if (schema !== undefined && !isPlainRecord(schema)) {
    throw new Error(`${label} key "schema" must be a JSON Schema object`);
  }
  const reserved = Object.keys(schema ?? {}).find((key) => RESERVED_SCHEMA_KEYS.has(key));
  if (reserved !== undefined) {
    throw new Error(
      `${label} key "schema" cannot have "${reserved}": ` +
        (reserved === "self"
          ? "Airflow builds the param with an argument of that name, so the Dag would fail to load"
          : `Airflow reads it as the param's own ${
              reserved === "default" ? 'default (set "value")' : `"${reserved}"`
            }`),
    );
  }
  return Object.freeze({
    ...(hasValue
      ? { value: toParamJson(param["value"], `${label} key "value"`) }
      : { required: true as const }),
    ...(description !== undefined && { description }),
    ...(schema !== undefined && {
      schema: toParamJson(schema, `${label} key "schema"`) as Record<string, JsonValue>,
    }),
  }) as Param;
}

// `toPlainJson` writes `undefined` as `null`, which suits a task's arguments. In a param, an
// optional property left `undefined`, such as `minimum`, would reach Airflow as `minimum: null`,
// and Airflow would then refuse every run of the Dag, so it is rejected here instead.
function toParamJson(value: unknown, label: string): JsonValue {
  const copy = toPlainJson(value, label);
  // toPlainJson has thrown for a cycle, so this walk ends.
  const at = undefinedPath(value, "");
  if (at !== undefined) {
    const advice = at.endsWith("]") ? "pass null" : "leave the key out, or pass null";
    throw new TypeError(
      `${label} holds undefined at ${at}, which Airflow would read as null; ${advice}`,
    );
  }
  return copy;
}

function undefinedPath(value: unknown, path: string): string | undefined {
  if (value === undefined) return path;
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) {
      const found = undefinedPath(value[index], `${path}[${index}]`);
      if (found !== undefined) return found;
    }
  } else if (isPlainRecord(value)) {
    for (const [key, item] of Object.entries(value)) {
      const step = key === "" ? '[""]' : path ? `.${key}` : key;
      const found = undefinedPath(item, `${path}${step}`);
      if (found !== undefined) return found;
    }
  }
  return undefined;
}
