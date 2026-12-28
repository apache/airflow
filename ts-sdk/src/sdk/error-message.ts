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

// User code can throw anything, including undefined, null or an Error from another realm.

/** Internal: the message of a thrown value, or the value as a string when it has none. */
export function errorMessage(err: unknown): string {
  const message = (err as { message?: unknown } | null | undefined)?.message;
  if (typeof message === "string") return message;
  try {
    return String(err);
  } catch {
    // `String()` throws for an object without a prototype.
    return Object.prototype.toString.call(err);
  }
}

/** Internal: the stack of a thrown value, or null when it has none. */
export function errorStack(err: unknown): string | null {
  const stack = (err as { stack?: unknown } | null | undefined)?.stack;
  return typeof stack === "string" ? stack : null;
}
