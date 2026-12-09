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
import type { ElkNode } from "elkjs";
import ElkConstructor, { type ELK } from "elkjs/lib/elk-api.js";
import { useTranslation } from "react-i18next";

import type { NodeResponse, StructureDataResponse } from "openapi/requests/types.gen";

import type { Direction } from "./DirectionDropdown";
import { generateElkGraph } from "./elkGraphUtils";
import { flattenGraph, formatFlowEdges } from "./reactflowUtils";

// The layout engine (~1.4 MB) loads the first time a graph is laid out, not with every page that can show one.
let elkPromise: Promise<ELK> | undefined;

const getElk = () => {
  elkPromise ??= import("elkjs/lib/elk-worker.min.js?raw")
    .then(({ default: elkWorkerSource }) => {
      // ?raw imports the file content as a plain string without any transformation.
      // We create a blob: URL from it so the Worker is always same-origin to the
      // page — avoiding the cross-origin SecurityError that occurs in Airflow's dev
      // setup where Vite (5173) and Flask (28080) run on different ports, and all
      // URL-based worker approaches (?worker, ?worker&inline, new URL()) resolve to
      // the Vite origin which browsers reject for Workers.
      // `type: "classic"` preserves the original CJS environment detection in elk-worker: as a classic script
      // `typeof module === "undefined"`, so the worker sets self.onmessage rather than exporting a FakeWorker.
      const elkWorkerBlobUrl = URL.createObjectURL(
        new Blob([elkWorkerSource], { type: "application/javascript" }),
      );

      return new ElkConstructor({ workerFactory: () => new Worker(elkWorkerBlobUrl, { type: "classic" }) });
    })
    .catch((error: unknown) => {
      // Retry on the next layout if the chunk failed to load, rather than keeping the rejection.
      elkPromise = undefined;
      throw error;
    });

  return elkPromise;
};

export type LayoutNode = ElkNode & NodeResponse;

type LayoutProps = {
  direction: Direction;
  mappedRowCounts?: Record<string, number>;
  openGroupIds: Array<string>;
  versionNumber?: number;
} & StructureDataResponse;

export const useGraphLayout = ({
  direction = "RIGHT",
  edges,
  mappedRowCounts,
  nodes,
  openGroupIds = [],
  versionNumber,
}: LayoutProps) => {
  // Gate widths are measured from their translated "All" / "Any" labels, which may load after the
  // first layout.
  const { t: translate } = useTranslation();

  return useQuery({
    queryFn: async () => {
      const font = `bold 18px ${globalThis.getComputedStyle(document.body).fontFamily}`;

      // 1. Format graph data to pass for elk to process
      const graph = generateElkGraph({
        direction,
        edges,
        font,
        mappedRowCounts,
        nodes,
        openGroupIds,
      });

      // 2. use elk to generate the size and position of nodes and edges
      const elk = await getElk();
      const data = (await elk.layout(graph)) as LayoutNode;

      // 3. Flatten the nodes and edges for xyflow to actually render the graph
      const flattenedData = flattenGraph({
        children: (data.children ?? []) as Array<LayoutNode>,
      });

      // merge & dedupe edges — O(n) via Map (first occurrence wins) rather than
      // O(n²) findIndex. Root-level edges from ELK come first; child edges from
      // flattenedData are skipped when the same id is already present.
      const seenEdgeIds = new Set<string>();
      const flatEdges = [...(data.edges ?? []), ...flattenedData.edges].filter((edge) => {
        if (seenEdgeIds.has(edge.id)) {
          return false;
        }
        seenEdgeIds.add(edge.id);

        return true;
      });

      const formattedEdges = formatFlowEdges({ edges: flatEdges });

      return { edges: formattedEdges, nodes: flattenedData.nodes };
    },
    queryKey: [
      "graphLayout",
      nodes,
      openGroupIds,
      versionNumber,
      edges,
      direction,
      mappedRowCounts,
      translate("expression.all"),
      translate("expression.any"),
    ],
  });
};
