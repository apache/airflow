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

package org.apache.airflow.example;

import org.apache.airflow.sdk.*;

// One bundle serves every surface: Dags built in Java, and the handler classes
// whose Dags the Python file owns.
public class ExampleBundleBuilder {
  public static Bundle build() {
    return new Bundle()
        .register(
            "java_task_handler_interface_example", "extract", InterfaceExampleBuilder.Extract.class)
        .register(
            "java_task_handler_interface_example",
            "transform",
            InterfaceExampleBuilder.Transform.class)
        .register(
            "java_task_handler_interface_example",
            "summarize",
            InterfaceExampleBuilder.Summarize.class)
        .register(AnnotationExample.class)
        .register(XComCastingExample.class)
        .register(org.apache.airflow.example.nativedag.AnnotationExample.class)
        .register(org.apache.airflow.example.nativedag.InterfaceExample.build())
        .register(org.apache.airflow.example.nativedag.TargetExample.build())
        .register(org.apache.airflow.example.nativedag.LoopExample.class)
        .register(org.apache.airflow.example.nativedag.CappedLoopExample.class)
        .register(org.apache.airflow.example.nativedag.MappedExample.class);
  }

  public static void main(String[] args) {
    Server.create(args).serve(build());
  }
}
