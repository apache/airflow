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
 * The handle of a mapped task, which the generated wiring view of an `@Airflow.Mapped` method hands back.
 *
 * Passed plainly to a parameter declared `XComSequence<E>`, it is the results of every instance, which is a
 * reduce. Passed to [Deps.expand], it makes the results the elements another mapped task runs over.
 *
 * It orders only: [before] and [after] draw edges that carry no value.
 *
 * @param E The type each instance returns.
 */
class MappedTaskRef<E> internal constructor(
  internal val def: TaskDef,
) : Arg<XComSequence<E>>(),
  Deps.Flow {
  override fun nodes(): List<TaskDef> = listOf(def)

  override fun before(vararg next: Deps.Flow): MappedTaskRef<E> {
    super<Deps.Flow>.before(*next)
    return this
  }

  override fun after(vararg previous: Deps.Flow): MappedTaskRef<E> {
    super<Deps.Flow>.after(*previous)
    return this
  }
}
