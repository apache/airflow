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

package org.apache.airflow.sdk.internal

import org.apache.airflow.sdk.Client
import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.Task

/**
 * @suppress
 *
 * What generated code implements for a task method that returns a value. The SDK runs [call] and
 * pushes what it returns as the task's `return_value`, only once it knows the task returned within
 * its `execution_timeout`, as Python pushes what `execute` returns after its timer.
 */
interface ValueTask : Task {
  @Throws(Exception::class)
  fun call(
    context: Context,
    client: Client,
  ): Any?

  /** Runs [call] and pushes its value; the SDK runs [call] itself, so a timeout is checked before the push. */
  override fun execute(
    context: Context,
    client: Client,
  ) {
    client.setXCom(value = call(context, client))
  }
}
