/*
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

package org.apache.airflow.sdk

/**
 * Thrown from a task method, or from a `map` callable of a mapped task, to skip
 * this task instance: Airflow records it as skipped, which is neither a failure
 * nor a retry, and the task pushes no XCom.
 *
 * Python's `AirflowSkipException` does the same, and so does a gate of a task loop
 * that throws it: the gate ends skipped. Only an exception of this type skips the
 * task, as Python's `except AirflowSkipException` does: one that merely wraps it, such
 * as the cause of another exception, fails the task like any other.
 *
 * @param message Why the instance is skipped, written to the task log; Python's takes none either.
 */
class AirflowSkipException
  @JvmOverloads
  constructor(
    message: String = "",
  ) : RuntimeException(message)
