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
import { useQuery } from "@tanstack/react-query";
import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { BaseWrapper } from "./Wrapper";

const Probe = ({ queryFn }: { readonly queryFn: () => Promise<string> }) => {
  const { data, isError } = useQuery({ queryFn, queryKey: ["probe"] });

  return <output>{isError ? "error" : (data ?? "loading")}</output>;
};

describe("BaseWrapper", () => {
  it("shows a failed query's error without retrying it", async () => {
    const queryFn = vi.fn().mockRejectedValue(new Error("boom"));

    render(<Probe queryFn={queryFn} />, { wrapper: BaseWrapper });

    expect(await screen.findByText("error")).toBeInTheDocument();
    expect(queryFn).toHaveBeenCalledTimes(1);
  });
});
