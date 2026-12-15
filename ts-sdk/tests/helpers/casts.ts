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

/** A stand-in for a `T` that has only the members the test exercises. */
export function fakeOf<T>(partial: Partial<T>): T {
  return partial as T;
}

/**
 * A value passed as a `T` although it is not one: what a plain-JavaScript caller could pass, or a
 * fixture with only the nested fields a test reads.
 */
export function untyped<T>(value: unknown): T {
  return value as T;
}
