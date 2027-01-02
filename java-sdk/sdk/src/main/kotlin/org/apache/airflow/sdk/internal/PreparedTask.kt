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

/**
 * @suppress
 *
 * What generated code implements for a task method that takes arguments. The SDK calls [prepare],
 * which reads and resolves them, before it starts the task's `execution_timeout`, so a slow XCom read
 * is not a timeout, as Python resolves a task's arguments before its timer.
 */
interface PreparedTask {
  @Throws(Exception::class)
  fun prepare(
    context: Context,
    client: Client,
  )
}
