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
import { describe, expect, it } from "vitest";

import { client } from "openapi/requests/client.gen";

import { getApiBaseUrl } from "src/basePath";

describe("basePath", () => {
  it("configures the generated client baseURL from the document base href", () => {
    expect(getApiBaseUrl()).toBe("");
    expect(client.getConfig().baseURL).toBe("");
  });

  it("percent-encodes slashes in path parameters", () => {
    const url = client.buildUrl({
      path: { variable_key: "demo/slash_key" },
      url: "/api/v2/variables/{variable_key}",
    });

    expect(url).toBe("/api/v2/variables/demo%2Fslash_key");
  });
});
