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
import { act, renderHook } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";

import { directionKey, showAllDependenciesKey } from "src/constants/localStorage";

import { useGraphDirection, useShowAllDependencies } from "./useGraphOptions";
import { useDefaultGraphDirection, useDefaultShowAllDependencies } from "./useUserSettings";

afterEach(() => {
  localStorage.clear();
});

const renderWithDefault = () =>
  renderHook(() => ({ dag: useShowAllDependencies("my_dag"), setting: useDefaultShowAllDependencies() }));

describe("useShowAllDependencies", () => {
  it("follows the default until the Dag has a choice of its own", () => {
    const { result } = renderWithDefault();

    expect(result.current.dag[0]).toBe(false);
    act(() => result.current.setting[1](true));
    expect(result.current.dag[0]).toBe(true);

    act(() => result.current.dag[1](false));
    expect(result.current.dag[0]).toBe(false);
    expect(result.current.setting[0]).toBe(true);
    expect(localStorage.getItem(showAllDependenciesKey("my_dag"))).toBe("false");
  });

  it("forgets the Dag's choice when it matches the default again", () => {
    const { result } = renderWithDefault();

    act(() => result.current.dag[1](true));
    act(() => result.current.dag[1](false));
    expect(localStorage.getItem(showAllDependenciesKey("my_dag"))).toBeNull();

    act(() => result.current.setting[1](true));
    expect(result.current.dag[0]).toBe(true);
  });
});

describe("useGraphDirection", () => {
  it("forgets the graph's direction once the default catches up with it", () => {
    const { result } = renderHook(() => ({
      graph: useGraphDirection("my_dag"),
      setting: useDefaultGraphDirection(),
    }));

    act(() => result.current.graph[1]("DOWN"));
    act(() => result.current.setting[1]("DOWN"));
    expect(localStorage.getItem(directionKey("my_dag"))).toBeNull();

    act(() => result.current.setting[1]("UP"));
    expect(result.current.graph[0]).toBe("UP");
  });

  it("forgets the graph's direction when it matches the default again", () => {
    const { result } = renderHook(() => ({
      graph: useGraphDirection("my_dag"),
      setting: useDefaultGraphDirection(),
    }));

    act(() => result.current.graph[1]("DOWN"));
    expect(localStorage.getItem(directionKey("my_dag"))).toBe(JSON.stringify("DOWN"));

    act(() => result.current.graph[1]("RIGHT"));
    expect(localStorage.getItem(directionKey("my_dag"))).toBeNull();

    act(() => result.current.setting[1]("UP"));
    expect(result.current.graph[0]).toBe("UP");
  });
});
