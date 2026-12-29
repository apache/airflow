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

/** Internal: a boolean Airflow option from the environment, read as `conf.getboolean` does. */
export function getBooleanEnv(name: string, fallback: boolean): boolean {
  const raw = process.env[name];
  if (raw === undefined) return fallback;
  const value = raw.trim().toLowerCase();
  if (value === "t" || value === "true" || value === "1") return true;
  if (value === "f" || value === "false" || value === "0") return false;
  throw new Error(`${name} is ${JSON.stringify(raw)}, which is not a boolean; use true or false`);
}

/**
 * Internal: a whole-number Airflow option from the environment, or undefined when it is unset or
 * empty. A value that is not a whole number in the 32-bit integer range throws an error that says
 * the option is not `kind`.
 */
export function getIntegerEnv(name: string, kind: string): number | undefined {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return undefined;
  const value = /^[+-]?\d+$/.test(raw.trim()) ? Number(raw.trim()) : Number.NaN;
  if (!(value >= -2147483648 && value <= 2147483647)) {
    throw new Error(`${name} is ${JSON.stringify(raw)}, which is not ${kind}`);
  }
  return value;
}
