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

import org.apache.airflow.sdk.Context
import org.apache.airflow.sdk.Loop

/**
 * @suppress
 *
 * What generated code injects for a task method's `Loop<T>` parameter: the task's
 * loop iteration, with its previous and its current result decoded into `T`.
 */
object Loops {
  @JvmStatic
  fun <T> of(
    context: Context,
    type: TypeRef<T>,
  ): Loop<T> = context.loop().typed(type.type)

  @JvmStatic
  fun <T> of(
    context: Context,
    type: Class<T>,
  ): Loop<T> = context.loop().typed(type)
}
