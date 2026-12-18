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

import { BaseWrapper } from "src/utils/Wrapper";

import { IterationProgressPie } from "./IterationProgressPie";

describe("IterationProgressPie", () => {
  it("draws the progress as its background", () => {
    render(<IterationProgressPie progress={{ failed: 0, skipped: 0, succeeded: 4, total: 8 }} />, {
      wrapper: BaseWrapper,
    });

    expect(screen.getByTestId("iteration-progress-pie").style.background).toContain(
      "var(--chakra-colors-success-solid) 0 50%",
    );
  });
});
