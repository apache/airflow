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
import { RuleTester } from "oxlint/plugins-dev";
import { describe, it } from "vitest";

import { namingConvention } from "./naming-convention.js";

RuleTester.describe = describe;
RuleTester.it = it;

const ruleTester = new RuleTester({ languageOptions: { parserOptions: { lang: "tsx" } } });
const badName = { messageId: "badName" };

ruleTester.run("naming-convention", namingConvention, {
  invalid: [
    { code: "const my_var = 1;", errors: [badName] },
    { code: "const { dag_id } = dag;", errors: [badName] },
    { code: "const [first_item] = items;", errors: [badName] },
    { code: "const value_ = 1;", errors: [badName] },
    { code: "function Get_Dag() {}", errors: [badName] },
    { code: "const getDag = (dag_id: string) => dag_id;", errors: [badName] },
    { code: "const getDag = ({ dag_id }: Dag) => dag_id;", errors: [badName] },
    { code: "type foo_bar = string;", errors: [badName] },
    { code: "interface dagProps {}", errors: [badName] },
    { code: "enum run_state { Queued }", errors: [badName] },
    { code: "enum RunState { up_for_retry }", errors: [badName] },
    { code: "type Box<t_value> = t_value;", errors: [badName] },
    { code: "class my_class {}", errors: [badName] },
    { code: "class Boundary { private has_error = false; }", errors: [badName] },
    { code: "class Boundary { render_slot() {} }", errors: [badName] },
  ],
  valid: [
    "const dagId = 1;",
    "const DagIcon = () => null;",
    "const MAX_RETRIES = 3;",
    "const _unused = 1;",
    "items.map((_, index) => index);",
    "const { dag_id: dagId } = dag;",
    "const getDag = ({ dag_id: dagId }: Dag) => dagId;",
    "const params = { dag_id: dagId };",
    'import { BulkBody_VariableBody_, $DagRunType } from "openapi/requests";',
    "type Props = { dag_id: string };",
    "type Box<TValue> = TValue;",
    "enum RunState { UP_FOR_RETRY, queued, Running }",
    "class PluginBoundary { public static getDerivedStateFromProps() {} private _key = 1; }",
    "const sorted = items.map(({ task_id: taskId }) => taskId);",
  ],
});
