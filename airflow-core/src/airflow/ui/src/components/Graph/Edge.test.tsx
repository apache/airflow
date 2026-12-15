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
import { render } from "@testing-library/react";
import { useNodesData } from "@xyflow/react";
import { describe, expect, it, vi } from "vitest";

import { Wrapper } from "src/utils/Wrapper";

import Edge from "./Edge";
import type { EdgeData } from "./reactflowUtils";

vi.mock("@xyflow/react", async () => ({
  ...(await vi.importActual("@xyflow/react")),
  useNodesData: vi.fn(),
}));

const renderStrokeWidth = (sourceType: string) => {
  vi.mocked(useNodesData).mockReturnValue([
    { data: { isSelected: false }, id: "source", type: sourceType },
    { data: { isSelected: true }, id: "dag:d", type: "dag" },
  ]);

  const data: EdgeData = {
    rest: {
      id: "source-dag:d",
      sections: [{ endPoint: { x: 10, y: 0 }, id: "s", startPoint: { x: 0, y: 0 } }],
      sources: ["source"],
      targets: ["dag:d"],
    },
  };
  const { container } = render(
    <svg>
      <Edge data={data} id="source-dag:d" source="source" target="dag:d" />
    </svg>,
    { wrapper: Wrapper },
  );

  return container.querySelector("path")?.getAttribute("stroke-width");
};

describe("Edge", () => {
  it("lights an edge touching a selected node", () => {
    expect(renderStrokeWidth("asset")).toBe("3");
  });

  it("leaves a gate's edge into the selected Dag to the gate-path selection", () => {
    expect(renderStrokeWidth("asset-condition")).toBe("1");
  });
});
