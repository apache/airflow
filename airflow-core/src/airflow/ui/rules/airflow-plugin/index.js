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

/**
 * Airflow UI lint rules, loaded by oxlint through `jsPlugins`.
 */
import { floBoundary } from "./flo-boundary.js";
import { namingConvention } from "./naming-convention.js";
import { noRawStyleValues } from "./no-raw-style-values.js";
import { noReactNamespaceTypes } from "./no-react-namespace-types.js";

export const airflowNamespace = "airflow";

export default {
  meta: { name: airflowNamespace },
  rules: {
    "flo-boundary": floBoundary,
    "naming-convention": namingConvention,
    "no-raw-style-values": noRawStyleValues,
    "no-react-namespace-types": noReactNamespaceTypes,
  },
};
