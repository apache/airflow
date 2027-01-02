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

import { brand, hasBrand } from "./brand.js";

/**
 * Throw this from a handler or a `map` callable to skip the task instance, as Python's
 * `AirflowSkipException` does.
 */
export class SkipError extends Error {
  constructor(message = "Skipped") {
    super(message);
    this.name = "SkipError";
    brand(this, SKIP_ERROR_BRAND);
  }
}

const SKIP_ERROR_BRAND = "SkipError";

/**
 * Internal: whether `err` is a `SkipError`, from this copy of the package or another. A bundle can
 * resolve a second copy, whose class is not this one, so `instanceof` alone would fail its task
 * where it should skip it.
 */
export function isSkipError(err: unknown): err is SkipError {
  return err instanceof SkipError || hasBrand(err, SKIP_ERROR_BRAND);
}
