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
import type { ElkExtendedEdge } from "elkjs";
import i18next from "i18next";
import { afterEach, describe, expect, it, vi } from "vitest";

import type { EdgeResponse, NodeResponse } from "openapi/requests/types.gen";

import { generateElkGraph, getNodeHeaderWidth, hasUniformExternalConnectivity } from "./elkGraphUtils";
import type { FormattedNode } from "./elkGraphUtils";

// Minimal NodeResponse builder — fills the fields the layout pipeline actually reads.
const buildNode = (overrides: Partial<NodeResponse> & Pick<NodeResponse, "id" | "label">): NodeResponse => ({
  asset_condition_type: null,
  children: null,
  is_mapped: null,
  operator: null,
  setup_teardown_type: null,
  tooltip: null,
  type: "task",
  ...overrides,
});

const buildEdge = (sourceId: string, targetId: string): EdgeResponse => ({
  is_setup_teardown: null,
  label: null,
  source_id: sourceId,
  target_id: targetId,
});

const getEndpoints = ({ sources, targets }: ElkExtendedEdge) => [sources[0], targets[0]];

describe("generateElkGraph — edge rewriting", () => {
  it.each([{ children: null }, { children: [] }])(
    "skips group edge filtering for children = $children",
    ({ children }) => {
      const edges = [buildEdge("a", "b")];
      const filter = vi.spyOn(edges, "filter");

      generateElkGraph({
        direction: "RIGHT",
        edges,
        font: "12px sans-serif",
        nodes: ["a", "b"].map((id) => buildNode({ children, id, label: id })),
      });

      expect(filter).not.toHaveBeenCalled();
    },
  );

  it("keeps distinct edges when hyphenated ids would collide after collapsing a group", () => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges: [buildEdge("a.task", "b-c"), buildEdge("a-b", "c")],
      font: "12px sans-serif",
      nodes: [
        buildNode({ children: [buildNode({ id: "a.task", label: "task" })], id: "a", label: "a" }),
        ...["a-b", "b-c", "c"].map((id) => buildNode({ id, label: id })),
      ],
    });

    expect(root.edges?.map(getEndpoints)).toEqual([
      ["a", "b-c"],
      ["a-b", "c"],
    ]);
    expect(new Set(root.edges?.map((edge) => edge.id)).size).toBe(2);
  });
});

describe("hasUniformExternalConnectivity", () => {
  it("returns false for the vanilla TaskGroup shape (only entry/exit cross the boundary)", () => {
    // ``a1`` has external source {start}; ``group_done`` has external target
    // {final_task}. Their profiles differ — not canonical fan-in/fan-out.
    const edges = [buildEdge("start", "a1"), buildEdge("group_done", "final_task")];
    const result = hasUniformExternalConnectivity(new Set(["a1", "branch", "a2", "a3", "group_done"]), edges);

    expect(result).toBe(false);
  });

  it("returns false when externally-connected children have mixed profiles (entry + exits)", () => {
    // The #67714 bug-trigger shape: a1 is the "entry" with external source
    // {start}, while a2/a3/group_done are "exits" with external target
    // {final_task}. Profiles differ → not canonical → return false so the
    // author's explicit escape edges remain visible.
    const edges = [
      buildEdge("start", "a1"),
      buildEdge("group_done", "final_task"),
      buildEdge("a2", "final_task"),
      buildEdge("a3", "final_task"),
    ];
    const result = hasUniformExternalConnectivity(new Set(["a1", "branch", "a2", "a3", "group_done"]), edges);

    expect(result).toBe(false);
  });

  it("returns true for the canonical fan-in/fan-out shape", () => {
    // Every child has the same external source AND the same external target —
    // the "cleanup group" pattern that the optimisation is designed for.
    const edges = [
      buildEdge("upstream", "T1"),
      buildEdge("upstream", "T2"),
      buildEdge("upstream", "T3"),
      buildEdge("T1", "downstream"),
      buildEdge("T2", "downstream"),
      buildEdge("T3", "downstream"),
    ];
    const result = hasUniformExternalConnectivity(new Set(["T1", "T2", "T3"]), edges);

    expect(result).toBe(true);
  });
});

describe("generateElkGraph — open TaskGroup with escape edges (#67714)", () => {
  // Mirrors the minimal reproducer from issue #67714:
  //
  //   start ─→ group_a { a1 ─→ branch ─→ [a2, a3] ─→ group_done } ─→ final_task
  //                                       ↘──── ↘────────┐
  //                                              ───────→ final_task
  //
  // ``a1`` is the entry (external source {start}), ``a2``/``a3``/``group_done``
  // are exits (external target {final_task}). Their profiles differ, so
  // ``hasUniformExternalConnectivity`` correctly returns false and the
  // open-group rewrite branch never runs — every internal and escape edge
  // is rendered individually.
  const internalChildren: Array<NodeResponse> = [
    buildNode({ id: "a1", label: "task_a1" }),
    buildNode({ id: "branch", label: "branch_a" }),
    buildNode({ id: "a2", label: "task_a2" }),
    buildNode({ id: "a3", label: "task_a3" }),
    buildNode({ id: "group_done", label: "group_done" }),
  ];

  const nodes: Array<NodeResponse> = [
    buildNode({ id: "start", label: "start" }),
    buildNode({
      children: internalChildren,
      id: "group_a",
      label: "group_a",
    }),
    buildNode({ id: "final_task", label: "final_task" }),
  ];

  const edges: Array<EdgeResponse> = [
    buildEdge("start", "a1"),
    buildEdge("a1", "branch"),
    buildEdge("branch", "a2"),
    buildEdge("branch", "a3"),
    buildEdge("a2", "group_done"),
    buildEdge("a3", "group_done"),
    buildEdge("group_done", "final_task"),
    // The two "escape" edges that trip the bug:
    buildEdge("a2", "final_task"),
    buildEdge("a3", "final_task"),
  ];

  it("keeps internal group edges so ELK can lay out the children", () => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges,
      font: "12px sans-serif",
      nodes,
      openGroupIds: ["group_a"],
    });

    const groupNode = (root.children as Array<FormattedNode>).find((child) => child.id === "group_a");

    expect(groupNode).toBeDefined();
    expect(groupNode?.isOpen).toBe(true);

    // All five internal edges must survive — that's what ELK needs to lay out
    // a1 → branch → [a2, a3] → group_done correctly inside the group.
    expect(new Set(groupNode?.edges?.map(getEndpoints))).toEqual(
      new Set([
        ["a1", "branch"],
        ["branch", "a2"],
        ["branch", "a3"],
        ["a2", "group_done"],
        ["a3", "group_done"],
      ]),
    );
  });

  it("renders each crossing escape edge individually instead of collapsing them", () => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges,
      font: "12px sans-serif",
      nodes,
      openGroupIds: ["group_a"],
    });

    // The deliberately-wired escape edges from a2 and a3 must remain visible
    // so the author's explicit dependency intent is preserved in the graph.
    expect(new Set(root.edges?.map(getEndpoints))).toEqual(
      new Set([
        ["start", "a1"],
        ["group_done", "final_task"],
        ["a2", "final_task"],
        ["a3", "final_task"],
      ]),
    );
  });
});

describe("generateElkGraph — open TaskGroup matching the canonical fan-in/fan-out shape", () => {
  // The "cleanup group" pattern the optimisation is designed for: every child
  // has the SAME external source AND the SAME external target. The collapse
  // optimisation should still fire here, and ``preserveInternal: true`` must
  // keep any internal edges intact.
  it("collapses crossing edges to a single group-level edge while keeping internal edges", () => {
    const nodes: Array<NodeResponse> = [
      buildNode({ id: "upstream", label: "upstream" }),
      buildNode({
        children: [
          buildNode({ id: "T1", label: "T1" }),
          buildNode({ id: "T2", label: "T2" }),
          buildNode({ id: "T3", label: "T3" }),
          buildNode({ id: "T_internal", label: "T_internal" }),
        ],
        id: "cleanup_group",
        label: "cleanup_group",
      }),
      buildNode({ id: "downstream", label: "downstream" }),
    ];

    const edges: Array<EdgeResponse> = [
      buildEdge("upstream", "T1"),
      buildEdge("upstream", "T2"),
      buildEdge("upstream", "T3"),
      buildEdge("T1", "downstream"),
      buildEdge("T2", "downstream"),
      buildEdge("T3", "downstream"),
      // An internal edge within the group; must survive the optimisation so
      // ELK can lay it out inside the open group.
      buildEdge("T1", "T_internal"),
    ];

    const root = generateElkGraph({
      direction: "RIGHT",
      edges,
      font: "12px sans-serif",
      nodes,
      openGroupIds: ["cleanup_group"],
    });

    const groupNode = (root.children as Array<FormattedNode>).find((child) => child.id === "cleanup_group");

    // The internal T1 → T_internal edge must still be present in the group's
    // edges array (this is what the ``preserveInternal: true`` flag protects).
    expect(new Set(groupNode?.edges?.map(getEndpoints))).toEqual(new Set([["T1", "T_internal"]]));

    // Six crossing edges (3 fan-in + 3 fan-out) collapse to one each.
    expect(new Set(root.edges?.map(getEndpoints))).toEqual(
      new Set([
        ["upstream", "cleanup_group"],
        ["cleanup_group", "downstream"],
      ]),
    );
  });
});

describe("generateElkGraph — open TaskGroup without escape edges", () => {
  // Regression guard for the simple TaskGroup shape (only entry/exit cross the
  // boundary). ``hasUniformExternalConnectivity`` returns false here, so the
  // open-group rewrite branch never runs — internal edges should already survive.
  it("keeps internal group edges intact", () => {
    const nodes: Array<NodeResponse> = [
      buildNode({ id: "start", label: "start" }),
      buildNode({
        children: [
          buildNode({ id: "a1", label: "task_a1" }),
          buildNode({ id: "a2", label: "task_a2" }),
          buildNode({ id: "group_done", label: "group_done" }),
        ],
        id: "group_a",
        label: "group_a",
      }),
      buildNode({ id: "final_task", label: "final_task" }),
    ];

    const edges: Array<EdgeResponse> = [
      buildEdge("start", "a1"),
      buildEdge("a1", "a2"),
      buildEdge("a2", "group_done"),
      buildEdge("group_done", "final_task"),
    ];

    const root = generateElkGraph({
      direction: "RIGHT",
      edges,
      font: "12px sans-serif",
      nodes,
      openGroupIds: ["group_a"],
    });

    const groupNode = (root.children as Array<FormattedNode>).find((child) => child.id === "group_a");

    expect(new Set(groupNode?.edges?.map(getEndpoints))).toEqual(
      new Set([
        ["a1", "a2"],
        ["a2", "group_done"],
      ]),
    );
  });
});

describe("generateElkGraph — closed TaskGroup", () => {
  // Closed-group behaviour must still drop internal edges (they're not laid out
  // when the group is collapsed) and rewrite crossings to point at the group.
  it("drops internal edges and rewrites crossings to the group", () => {
    const nodes: Array<NodeResponse> = [
      buildNode({ id: "start", label: "start" }),
      buildNode({
        children: [buildNode({ id: "a1", label: "task_a1" }), buildNode({ id: "a2", label: "task_a2" })],
        id: "group_a",
        label: "group_a",
      }),
      buildNode({ id: "final_task", label: "final_task" }),
    ];

    const edges: Array<EdgeResponse> = [
      buildEdge("start", "a1"),
      buildEdge("a1", "a2"),
      buildEdge("a2", "final_task"),
    ];

    const root = generateElkGraph({
      direction: "RIGHT",
      edges,
      font: "12px sans-serif",
      nodes,
      openGroupIds: [],
    });

    // Internal a1 → a2 must not appear at the root level; crossings collapse to
    // single group-level edges.
    expect(new Set(root.edges?.map(getEndpoints))).toEqual(
      new Set([
        ["start", "group_a"],
        ["group_a", "final_task"],
      ]),
    );
  });
});

describe("generateElkGraph — operator colors", () => {
  it("maps ui_color/ui_fgcolor onto the formatted leaf node", () => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges: [],
      font: "12px sans-serif",
      nodes: [buildNode({ id: "t1", label: "t1", ui_color: "blue.500", ui_fgcolor: "red.700" })],
      openGroupIds: [],
    });

    const node = root.children?.[0] as FormattedNode;

    expect(node.uiColor).toBe("blue.500");
    expect(node.uiFgcolor).toBe("red.700");
  });

  it("leaves the colors undefined when the node has none", () => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges: [],
      font: "12px sans-serif",
      nodes: [buildNode({ id: "t1", label: "t1" })],
      openGroupIds: [],
    });

    const node = root.children?.[0] as FormattedNode;

    expect(node.uiColor).toBeUndefined();
    expect(node.uiFgcolor).toBeUndefined();
  });

  it("maps ui_color/ui_fgcolor onto an expanded (open) group node", () => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges: [],
      font: "12px sans-serif",
      nodes: [
        buildNode({
          children: [buildNode({ id: "g.t1", label: "t1" })],
          id: "g",
          label: "g",
          ui_color: "purple.600",
          ui_fgcolor: "green.600",
        }),
      ],
      openGroupIds: ["g"],
    });

    const group = (root.children as Array<FormattedNode>).find((child) => child.id === "g");

    expect(group?.isOpen).toBe(true);
    expect(group?.uiColor).toBe("purple.600");
    expect(group?.uiFgcolor).toBe("green.600");
  });
});

describe("generateElkGraph — asset watchers", () => {
  it("carries the watcher's trigger and its status onto the node", () => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges: [],
      font: "12px sans-serif",
      nodes: [
        buildNode({
          id: "asset-watcher:1:7",
          label: "w",
          trigger_id: 7,
          trigger_status: "failing",
          type: "asset-watcher",
        }),
      ],
      openGroupIds: [],
    });

    const node = root.children?.[0] as FormattedNode;

    expect(node).toMatchObject({ triggerId: 7, triggerStatus: "failing" });
  });
});

describe("generateElkGraph — layout options", () => {
  it.each(["RIGHT", "LEFT", "DOWN", "UP"] as const)(
    "balances node placement for direction %s",
    (direction) => {
      const root = generateElkGraph({
        direction,
        edges: [buildEdge("t1", "t2")],
        font: "12px sans-serif",
        nodes: [buildNode({ id: "t1", label: "t1" }), buildNode({ id: "t2", label: "t2" })],
        openGroupIds: [],
      });

      expect(root.layoutOptions).toMatchObject({
        "elk.direction": direction,
        "elk.layered.nodePlacement.bk.fixedAlignment": "BALANCED",
        "elk.layered.nodePlacement.strategy": "BRANDES_KOEPF",
      });
    },
  );
});

describe("generateElkGraph — expanded mapped task", () => {
  const nodes = [
    buildNode({ id: "load", is_mapped: true, label: "load" }),
    buildNode({ id: "plain", label: "plain" }),
  ];
  const layout = (mappedRowCounts?: Record<string, number>) => {
    const children = generateElkGraph({
      direction: "RIGHT",
      edges: [],
      font: "12px sans-serif",
      mappedRowCounts,
      nodes,
    }).children as Array<FormattedNode>;

    return Object.fromEntries(children.map((child) => [child.id, child]));
  };

  it("sizes a mapped task's node for the map indexes it lists", () => {
    const collapsed = layout();
    const three = layout({ load: 3 });
    const ten = layout({ load: 10 });

    expect(ten.load?.height).toBeGreaterThan(three.load?.height ?? 0);
    expect(three.load?.height).toBeGreaterThan(collapsed.load?.height ?? 0);
    expect(ten.load?.width).toBeGreaterThanOrEqual(300);
    expect(ten.plain?.height).toBe(collapsed.plain?.height);
  });

  it("still leaves room for a row while the page loads", () => {
    expect(layout({ load: 0 }).load?.height).toBeGreaterThan(layout().load?.height ?? 0);
  });
});

const buildLoopGroup = (loopMaxIterations: number) =>
  buildNode({
    children: [buildNode({ id: "body", label: "body" })],
    id: "refine",
    is_loop: true,
    label: "refine_forecast",
    loop_max_iterations: loopMaxIterations,
  });

describe("open loop group header", () => {
  const font = "12px sans-serif";
  const getMinimumWidth = (node: NodeResponse) => {
    const root = generateElkGraph({
      direction: "RIGHT",
      edges: [],
      font,
      nodes: [node],
      openGroupIds: [node.id],
    });
    const group = (root.children as Array<FormattedNode>).find((child) => child.id === node.id);

    return group?.layoutOptions;
  };

  it("reserves the header width on an open loop group so its children cannot make it too narrow", () => {
    const options = getMinimumWidth(buildLoopGroup(10));

    expect(options?.["elk.nodeSize.constraints"]).toBe("MINIMUM_SIZE");
    expect(options?.["elk.nodeSize.minimum"]).toBe(`(${getNodeHeaderWidth(buildLoopGroup(10), font)}, 0)`);
  });

  it("does not constrain an open group that is not a loop", () => {
    const options = getMinimumWidth(
      buildNode({ children: [buildNode({ id: "body", label: "body" })], id: "plain", label: "plain" }),
    );

    expect(options).not.toHaveProperty("elk.nodeSize.minimum");
  });

  it("budgets the same header width for the group whether it is open or closed", () => {
    const node = buildLoopGroup(10);
    const root = generateElkGraph({ direction: "RIGHT", edges: [], font, nodes: [node] });
    const closed = (root.children as Array<FormattedNode>).find((child) => child.id === node.id);

    expect(closed?.width).toBe(getNodeHeaderWidth(node, font));
  });

  it("budgets the loop icon and the widest ran/max count", () => {
    const plain = buildNode({ ...buildLoopGroup(10), is_loop: false });

    expect(getNodeHeaderWidth(buildLoopGroup(10), font)).toBeGreaterThan(getNodeHeaderWidth(plain, font));
  });
});

const getGateWidth = (label: string, inputCount = 0) => {
  vi.spyOn(i18next, "t").mockReturnValue(label);
  const root = generateElkGraph({
    direction: "RIGHT",
    edges: Array.from({ length: inputCount }, (_, index) => buildEdge(`asset:${index}`, "dag:d-or-gate-0")),
    font: "bold 18px sans-serif",
    nodes: [
      buildNode({
        asset_condition_type: "or-gate",
        id: "dag:d-or-gate-0",
        label: "g",
        type: "asset-condition",
      }),
    ],
    openGroupIds: [],
  });

  return root.children?.[0]?.width ?? 0;
};

describe("generateElkGraph — asset-condition gates", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("sizes the gate to its translated All/Any label", () => {
    expect(getGateWidth("Οποιοδήποτε")).toBeGreaterThan(getGateWidth("Any"));
  });

  it("leaves room for a three-digit input count", () => {
    expect(getGateWidth("Any", 120)).toBeGreaterThan(getGateWidth("Any", 3));
  });
});
