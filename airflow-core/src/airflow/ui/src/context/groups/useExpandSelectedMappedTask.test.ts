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
import { renderHook } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { useExpandSelectedMappedTask } from "./useExpandSelectedMappedTask";

type Params = Parameters<typeof useExpandSelectedMappedTask>[0];

const setup = (initial: Partial<Params> = {}) => {
  const setMappedPage = vi.fn();
  const setOpenGroupIds = vi.fn();
  const base: Params = {
    ancestorGroupIds: [],
    mapIndex: "23",
    mappedTaskIds: ["load"],
    openGroupIds: ["group"],
    setMappedPage,
    setOpenGroupIds,
    taskId: "load",
    ...initial,
  };
  const view = renderHook((props: Params) => useExpandSelectedMappedTask(props), { initialProps: base });

  return { base, setMappedPage, setOpenGroupIds, view };
};

describe("useExpandSelectedMappedTask", () => {
  it("expands the mapped task and pages to the selected map index", () => {
    const { setMappedPage, setOpenGroupIds } = setup();

    expect(setOpenGroupIds).toHaveBeenCalledWith(["group", "load"]);
    expect(setMappedPage).toHaveBeenCalledWith("load", 2);
  });

  it("opens the groups around the task too, keeping those already open", () => {
    const { setOpenGroupIds } = setup({ ancestorGroupIds: ["group", "ingest"] });

    expect(setOpenGroupIds).toHaveBeenCalledWith(["group", "ingest", "load"]);
  });

  it("leaves an already expanded task open but still pages", () => {
    const { setMappedPage, setOpenGroupIds } = setup({ mapIndex: "3", openGroupIds: ["load"] });

    expect(setOpenGroupIds).not.toHaveBeenCalled();
    expect(setMappedPage).toHaveBeenCalledWith("load", 0);
  });

  it.each([
    { name: "no map index", params: { mapIndex: undefined } },
    { name: "the unmapped instance", params: { mapIndex: "-1" } },
    { name: "a map index that is not a number", params: { mapIndex: "abc" } },
    { name: "a task that is not mapped", params: { taskId: "plain" } },
    { name: "no task", params: { taskId: undefined } },
  ])("does nothing for $name", ({ params }) => {
    const { setMappedPage, setOpenGroupIds } = setup(params);

    expect(setOpenGroupIds).not.toHaveBeenCalled();
    expect(setMappedPage).not.toHaveBeenCalled();
  });

  it("waits for the structure to say the task is mapped", () => {
    const { base, setMappedPage, setOpenGroupIds, view } = setup({ mappedTaskIds: [] });

    expect(setOpenGroupIds).not.toHaveBeenCalled();
    view.rerender({ ...base, mappedTaskIds: ["load"] });
    expect(setOpenGroupIds).toHaveBeenCalledTimes(1);
    expect(setMappedPage).toHaveBeenCalledTimes(1);
  });

  it("acts once per selected instance, so a manual collapse or page change sticks", () => {
    const { base, setMappedPage, setOpenGroupIds, view } = setup();

    view.rerender({ ...base, openGroupIds: ["group"] });
    view.rerender({ ...base, openGroupIds: ["group", "load"] });
    expect(setOpenGroupIds).toHaveBeenCalledTimes(1);
    expect(setMappedPage).toHaveBeenCalledTimes(1);
  });

  it("follows the selection to another map index and back after leaving", () => {
    const { base, setMappedPage, view } = setup();

    view.rerender({ ...base, mapIndex: "5" });
    expect(setMappedPage).toHaveBeenLastCalledWith("load", 0);
    view.rerender({ ...base, mapIndex: undefined });
    view.rerender({ ...base, mapIndex: "5" });
    expect(setMappedPage).toHaveBeenCalledTimes(3);
  });
});
