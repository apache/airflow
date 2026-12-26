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
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { ReactFlow } from "@xyflow/react";
import { describe, expect, it } from "vitest";

import "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import { GraphControls } from "./GraphControls";

const getViewportTransform = () =>
  document.querySelector<HTMLElement>(".react-flow__viewport")?.style.transform;

describe("GraphControls", () => {
  // The buttons move the viewport through d3-zoom, which needs the methods d3-transition adds to
  // the d3-selection copy that React Flow selects with. With two copies of d3-selection installed
  // those methods are missing and every button fails without an error.
  it("zooms the viewport when the zoom in button is clicked", async () => {
    render(
      <ReactFlow edges={[]} maxZoom={1.5} minZoom={0.01} nodes={[]}>
        <GraphControls dagId="test_dag" />
      </ReactFlow>,
      { wrapper: Wrapper },
    );

    await waitFor(() => expect(getViewportTransform()).toBe("translate(0px,0px) scale(1)"));

    fireEvent.click(screen.getByRole("button", { name: "Zoom In" }));

    await waitFor(() => expect(getViewportTransform()).toBe("translate(0px,0px) scale(1.2)"));
  });
});
