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
import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import type { DeadlineResponse } from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { DeadlineRow } from "./DeadlineRow";

const deadline: DeadlineResponse = {
  callback_id: "callback-1",
  callback_type: "triggerer",
  created_at: "2025-01-01T00:00:00Z",
  dag_id: "dag",
  dag_run_id: "run",
  deadline_time: "2025-01-01T01:00:00Z",
  id: "deadline-1",
  missed: true,
};

describe("DeadlineRow", () => {
  it("links a task deadline to its task in the Dag run", () => {
    render(<DeadlineRow deadline={{ ...deadline, task_id: "load", task_is_mapped: true }} />, {
      wrapper: Wrapper,
    });

    expect(screen.getByRole("link", { name: "run" })).toHaveAttribute("href", "/dags/dag/runs/run");
    expect(screen.getByRole("link", { name: "load" })).toHaveAttribute(
      "href",
      "/dags/dag/runs/run/tasks/load/mapped",
    );
  });

  it("only links the Dag run of a Dag run deadline", () => {
    render(<DeadlineRow deadline={deadline} />, { wrapper: Wrapper });

    expect(screen.getAllByRole("link")).toHaveLength(1);
  });
});
