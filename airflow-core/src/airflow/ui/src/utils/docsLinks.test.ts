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
import { describe, expect, it, vi } from "vitest";

import { getAirflowDocsUrl } from "./docsLinks";

vi.mock("src/constants/latestPublishedAirflowVersion", () => ({
  LATEST_PUBLISHED_AIRFLOW_VERSION: "3.4.0",
}));

describe("getAirflowDocsUrl", () => {
  it.each([
    ["3.4.0", "index.html", "https://airflow.apache.org/docs/apache-airflow/3.4.0/index.html"],
    ["3.4.1", "index.html", "https://airflow.apache.org/docs/apache-airflow/3.4.1/index.html"],
    ["3.4.1.dev0", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["3.4.1rc1", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["3.2.0", "index.html", "https://airflow.apache.org/docs/apache-airflow/3.2.0/index.html"],
    ["3.5.0", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["4.0.0", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["99.0.0", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["99.0.0.dev0", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["99.0.0rc1", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["invalid", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["3.4", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["1.7.1.2", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    [" 3.4.0 ", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["v3.4.0", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    ["03.4.0", "index.html", "https://airflow.apache.org/docs/apache-airflow/stable/index.html"],
    [
      undefined,
      "howto/connection.html#visibility-in-ui-and-cli",
      "https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html#visibility-in-ui-and-cli",
    ],
  ])("builds a valid docs URL for version %s", (version, page, expected) => {
    expect(getAirflowDocsUrl(version, page)).toBe(expected);
  });

  it("defaults page to the docs root when omitted", () => {
    expect(getAirflowDocsUrl("3.4.1")).toBe("https://airflow.apache.org/docs/apache-airflow/3.4.1/");
  });
});
