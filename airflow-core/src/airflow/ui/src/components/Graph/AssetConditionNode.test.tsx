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
import type { ComponentProps } from "react";

import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { ReactFlowProvider } from "@xyflow/react";
import { describe, expect, it } from "vitest";

import "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import { AssetConditionNode } from "./AssetConditionNode";

const renderNode = (data: Record<string, unknown>) =>
  render(
    <Wrapper>
      <ReactFlowProvider>
        <AssetConditionNode
          // The xyflow NodeProps surface is large; the component only reads `data`.
          {...({
            data: {
              assetCondition: "and-gate",
              height: 30,
              id: "dag:consumer-and-gate-0",
              label: "dag:consumer-and-gate-0",
              type: "asset-condition",
              width: 64,
              ...data,
            },
          } as unknown as ComponentProps<typeof AssetConditionNode>)}
        />
      </ReactFlowProvider>
    </Wrapper>,
  );

// Tests render i18n keys: the msw handlers serve empty translation bundles.
describe("AssetConditionNode", () => {
  it.each([
    {
      assetCondition: "and-gate",
      status: { met: 1, satisfied: false, total: 3 },
      text: "expression.all 1/3",
    },
    { assetCondition: "or-gate", status: { met: 3, satisfied: true, total: 3 }, text: "expression.any 3/3" },
  ])("labels the gate with its met/total count: $text", ({ assetCondition, status, text }) => {
    renderNode({ assetCondition, conditionStatus: status });

    expect(screen.getByText(text)).toBeInTheDocument();
  });

  it("labels the gate without a count when there is no status", () => {
    renderNode({ assetCondition: "or-gate" });

    expect(screen.getByText("expression.any").textContent).toBe("expression.any");
  });
});
