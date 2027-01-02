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

import java.io.Serializable

/**
 * One step of a `map` over what a mapped task expands over: it turns one element
 * into another before the mapped task receives it, as the callable of Python's
 * `XComArg.map()` does.
 *
 * It runs in the Java runtime, once per instance. A callable that throws
 * [AirflowSkipException] skips the instance, and any other exception fails it, as
 * Python's does.
 *
 * The runtime reads the element into the class the first function in a `map` chain takes: the one a lambda
 * or method reference was compiled for, or the `T` a named class gives `MapFn<T, U>`. Each later function
 * gets what the one before it returned. `map` refuses a first function that says nothing it could use when
 * the Dag is declared: in Kotlin, a lambda or a function reference passed to `map` directly, where
 * `MapFn<Row, String> { it.name }` works, and a named class whose element keeps a type variable that no
 * subclass fixes and whose bound is `Object` or leads back to it. A Java lambda the SDK cannot read, as in
 * a module not opened to it, gets the element untyped.
 *
 * It is [Serializable] only so that the SDK can read the name of the method behind a lambda
 * or a method reference, which is what the Airflow UI shows for it. The callable itself is
 * never sent anywhere: the Dag processor and the runtime each hold their own copy of the Dag.
 *
 * @param T The element it takes.
 * @param U What it returns.
 */
fun interface MapFn<T, U> : Serializable {
  /** Maps [value] to what the next step, or the mapped task's parameter, receives. */
  @Throws(Exception::class)
  fun apply(value: T): U
}
