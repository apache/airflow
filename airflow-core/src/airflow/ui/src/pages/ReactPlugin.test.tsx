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
import { useEffect } from "react";

import { render, screen } from "@testing-library/react";
import type * as ReactRouterDom from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import type {
  AssetResponse,
  DagDetailsResponse,
  DagRunResponse,
  ReactAppResponse,
  TaskInstanceResponse,
} from "openapi/requests/types.gen";

import { Wrapper } from "src/utils/Wrapper";

import { ReactPlugin } from "./ReactPlugin";
import { loadPlugin, type PluginProps } from "./loadPlugin";

const mockAsset = { id: 1, name: "my_asset", uri: "s3://bucket/key" } as AssetResponse;
const mockDag = { dag_display_name: "My Dag", dag_id: "my_dag" } as DagDetailsResponse;
const mockDagRun = { dag_id: "my_dag", dag_run_id: "run_1", state: "success" } as DagRunResponse;
const mockTaskInstance = { dag_id: "my_dag", task_id: "my_task" } as TaskInstanceResponse;

let mockParams: Record<string, string> = {};
let mockSearch = new URLSearchParams();
let taskQuery: unknown;

vi.mock("react-router-dom", async (importOriginal) => ({
  ...(await importOriginal<typeof ReactRouterDom>()),
  useParams: () => mockParams,
  useSearchParams: () => [mockSearch],
}));

type QueryOptions = { enabled?: boolean };

// Each mocked hook mirrors the real gating: it returns its record only when the caller enables
// the query (i.e. the route params it depends on are present), and undefined otherwise.
vi.mock("openapi/queries", () => ({
  useGetAsset: (_params: unknown, _key: unknown, options?: QueryOptions) => ({
    data: options?.enabled ? mockAsset : undefined,
  }),
  useGetDagDetails: (_params: unknown, _key: unknown, options?: QueryOptions) => ({
    data: options?.enabled ? mockDag : undefined,
  }),
  useGetDagRun: (_params: unknown, _key: unknown, options?: QueryOptions) => ({
    data: options?.enabled ? mockDagRun : undefined,
  }),
  useGetMappedTaskInstance: (params: unknown, _key: unknown, options?: QueryOptions) => {
    taskQuery = params;

    return { data: options?.enabled ? mockTaskInstance : undefined };
  },
}));

const reactApp = {
  bundle_url: "http://localhost/plugin.js",
  destination: "dag",
  name: "TestPlugin",
} as ReactAppResponse;

let capturedProps: PluginProps | undefined;

const renderPlugin = () => {
  capturedProps = undefined;
  // Pre-register the component so ReactPlugin renders it directly instead of lazy-loading a bundle.
  (globalThis as Record<string, unknown>)[reactApp.name] = (props: PluginProps) => {
    capturedProps = props;

    return null;
  };

  render(<ReactPlugin reactApp={reactApp} />, { wrapper: Wrapper });
};

describe("ReactPlugin context props", () => {
  beforeEach(() => {
    mockParams = {};
    mockSearch = new URLSearchParams();
  });

  afterEach(() => {
    (globalThis as Record<string, unknown>)[reactApp.name] = undefined;
  });

  it("passes no context objects when the route has no params (base/dashboard mounts)", () => {
    renderPlugin();

    expect(capturedProps?.dag).toBeUndefined();
    expect(capturedProps?.dagRun).toBeUndefined();
    expect(capturedProps?.taskInstance).toBeUndefined();
    expect(capturedProps?.asset).toBeUndefined();
  });

  it("retrieves plugin task context using the selected region instead of the public map index", () => {
    mockParams = { dagId: "my_dag", runId: "run_1", taskId: "my_task" };
    mockSearch = new URLSearchParams({ region_id: "region", region_index: "3" });
    renderPlugin();

    expect(taskQuery).toEqual({
      path: {
        dag_id: "my_dag",
        dag_run_id: "run_1",
        map_index: -1,
        task_id: "my_task",
      },
      query: {
        region_id: "region",
        region_index: 3,
      },
    });
    expect(capturedProps?.taskInstance).toStrictEqual(mockTaskInstance);
  });

  it("passes the cached Dag object when dagId is in the route", () => {
    mockParams = { dagId: "my_dag" };

    renderPlugin();

    expect(capturedProps?.dagId).toBe("my_dag");
    expect(capturedProps?.dag).toStrictEqual(mockDag);
    expect(capturedProps?.dagRun).toBeUndefined();
    expect(capturedProps?.taskInstance).toBeUndefined();
  });

  it("passes the cached DagRun object when dagId and runId are in the route", () => {
    mockParams = { dagId: "my_dag", runId: "run_1" };

    renderPlugin();

    expect(capturedProps?.dag).toStrictEqual(mockDag);
    expect(capturedProps?.dagRun).toStrictEqual(mockDagRun);
    expect(capturedProps?.taskInstance).toBeUndefined();
  });

  it("passes the cached TaskInstance object when dagId, runId and taskId are in the route", () => {
    mockParams = { dagId: "my_dag", runId: "run_1", taskId: "my_task" };

    renderPlugin();

    expect(capturedProps?.dag).toStrictEqual(mockDag);
    expect(capturedProps?.dagRun).toStrictEqual(mockDagRun);
    expect(capturedProps?.taskInstance).toStrictEqual(mockTaskInstance);
  });

  it("passes the cached Asset object and its uri when assetId is in the route", () => {
    mockParams = { assetId: "1" };

    renderPlugin();

    expect(capturedProps?.assetId).toBe("1");
    expect(capturedProps?.asset).toStrictEqual(mockAsset);
    expect(capturedProps?.assetUri).toBe(mockAsset.uri);
  });
});

const pluginA = { bundle_url: "http://localhost/a.js", name: "PluginA" } as ReactAppResponse;
const pluginB = { bundle_url: "http://localhost/b.js", name: "PluginB" } as ReactAppResponse;
const componentA = () => null;

describe("loadPlugin", () => {
  afterEach(() => {
    for (const key of ["AirflowPlugin", pluginA.name, pluginB.name]) {
      (globalThis as Record<string, unknown>)[key] = undefined;
    }
  });

  it("reloads once and renders nothing when the bundle cannot be fetched", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const reload = vi.spyOn(globalThis.location, "reload").mockImplementation(() => undefined);

    const { default: Component } = await loadPlugin(pluginA, () => Promise.reject(new Error("network down")));
    const { container } = render(<Component />, { wrapper: Wrapper });

    expect(reload).toHaveBeenCalledOnce();
    // An error page here would bury the page the plugin was only decorating.
    expect(container).toBeEmptyDOMElement();
  });

  it("does not let a malformed bundle inherit a previously-loaded plugin's component", async () => {
    // A well-formed bundle sets globalThis.AirflowPlugin on import; a malformed one sets nothing.
    await loadPlugin(pluginA, () => {
      (globalThis as Record<string, unknown>).AirflowPlugin = componentA;

      return Promise.resolve();
    });
    const { default: component } = await loadPlugin(pluginB, () => Promise.resolve());

    expect(component).not.toBe(componentA);
  });

  it("registers plugin dependencies before importing the plugin bundle", async () => {
    const calls: Array<string> = [];

    await loadPlugin(
      pluginA,
      () => {
        calls.push("bundle");
        (globalThis as Record<string, unknown>).AirflowPlugin = componentA;

        return Promise.resolve();
      },
      () => {
        calls.push("dependencies");

        return Promise.resolve();
      },
    );

    expect(calls).toEqual(["dependencies", "bundle"]);
  });
});

const loading = (destination: ReactAppResponse["destination"]) =>
  ({ bundle_url: "http://localhost/never-loaded.js", destination, name: "Unloaded" }) as ReactAppResponse;

describe("ReactPlugin loading fallback", () => {
  it("shows a spinner while a page plugin's bundle loads", () => {
    const { container } = render(<ReactPlugin reactApp={loading("dag")} />, { wrapper: Wrapper });

    expect(container.querySelector(".chakra-spinner")).toBeInTheDocument();
  });

  it("shows nothing while a base plugin's bundle loads", () => {
    const { container } = render(<ReactPlugin reactApp={loading("base")} />, { wrapper: Wrapper });

    expect(container.querySelector(".chakra-spinner")).not.toBeInTheDocument();
  });
});

const throwPluginError = () => {
  throw new Error("plugin bug");
};

const ThrowsWhileRendering = () => throwPluginError();

const ThrowsInEffect = () => {
  useEffect(throwPluginError, []);

  return <p>Plugin content</p>;
};

describe("ReactPlugin failures", () => {
  afterEach(() => {
    mockParams = {};
    (globalThis as Record<string, unknown>)[reactApp.name] = undefined;
  });

  it.each([
    ["while rendering", ThrowsWhileRendering],
    ["in an effect", ThrowsInEffect],
  ])("keeps the page and renders nothing when a plugin throws %s", (_when, component) => {
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => undefined);

    (globalThis as Record<string, unknown>)[reactApp.name] = component;

    const { container } = render(
      <>
        <p>Page content</p>
        <ReactPlugin reactApp={reactApp} />
      </>,
      { wrapper: Wrapper },
    );

    expect(screen.getByText("Page content")).toBeInTheDocument();
    expect(screen.queryByText("Plugin content")).not.toBeInTheDocument();
    expect(container).toHaveTextContent(/^Page content$/u);
    expect(consoleError).toHaveBeenCalledWith(
      `Plugin "${reactApp.name}" failed to render`,
      expect.any(Error),
      expect.any(String),
    );
  });

  it("renders the plugin again after navigating away from where it failed", () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    mockParams = { dagId: "broken_dag" };
    (globalThis as Record<string, unknown>)[reactApp.name] = ({ dagId }: PluginProps) => {
      if (dagId === "broken_dag") {
        throwPluginError();
      }

      return <p>Plugin content</p>;
    };

    const { rerender } = render(<ReactPlugin reactApp={reactApp} />, { wrapper: Wrapper });

    expect(screen.queryByText("Plugin content")).not.toBeInTheDocument();

    mockParams = { dagId: "working_dag" };
    rerender(<ReactPlugin reactApp={reactApp} />);

    expect(screen.getByText("Plugin content")).toBeInTheDocument();
  });
});
