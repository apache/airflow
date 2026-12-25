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
import { describe, expect, it } from "vitest";

import { searchParamsToState, stateToSearchParams } from "./searchParams";
import type { TableState } from "./types";

describe("searchParams", () => {
  describe("stateToSearchParams", () => {
    it("can serialize table state to search params", () => {
      const state: TableState = {
        pagination: {
          pageIndex: 1,
          pageSize: 20,
        },
        sorting: [{ desc: false, id: "name" }],
      };

      expect(stateToSearchParams(state).toString()).toEqual("limit=20&offset=1&sort=name");
    });

    it("serializes every sort in order", () => {
      const state: TableState = {
        pagination: {
          pageIndex: 0,
          pageSize: 20,
        },
        sorting: [
          { desc: true, id: "age" },
          { desc: false, id: "name" },
        ],
      };

      expect(stateToSearchParams(state).toString()).toEqual("limit=20&sort=-age&sort=name");
    });

    it("keeps sort in the URL when it matches the default sorting", () => {
      const defaultState: TableState = {
        pagination: {
          pageIndex: 0,
          pageSize: 20,
        },
        sorting: [
          { desc: true, id: "age" },
          { desc: false, id: "name" },
        ],
      };

      expect(stateToSearchParams(defaultState, defaultState).toString()).toEqual("sort=-age&sort=name");
    });
  });

  describe("searchParamsToState", () => {
    it("can parse search params back to table state", () => {
      expect(
        searchParamsToState(new URLSearchParams("limit=20&offset=0&sort=name&sort=-age"), {
          pagination: {
            pageIndex: 1,
            pageSize: 5,
          },
          sorting: [],
        }),
      ).toEqual({
        pagination: {
          pageIndex: 0,
          pageSize: 20,
        },
        sorting: [
          { desc: false, id: "name" },
          { desc: true, id: "age" },
        ],
      });
    });

    it("restores a custom page size when the first page omits the offset", () => {
      const defaults = { pagination: { pageIndex: 0, pageSize: 10 }, sorting: [] };
      const state = { pagination: { pageIndex: 0, pageSize: 25 }, sorting: [] };

      expect(searchParamsToState(stateToSearchParams(state, defaults), defaults)).toEqual(state);
    });

    it.each([
      ["limit=0&offset=2", 2, 10],
      ["limit=25&offset=-1", 0, 25],
      ["limit=2.5&offset=abc", 0, 10],
    ])("falls back independently for invalid pagination in %s", (query, pageIndex, pageSize) => {
      const defaults = { pagination: { pageIndex: 0, pageSize: 10 }, sorting: [] };

      expect(searchParamsToState(new URLSearchParams(query), defaults).pagination).toEqual({
        pageIndex,
        pageSize,
      });
    });

    it("uses default sort correctly", () => {
      expect(
        searchParamsToState(new URLSearchParams("limit=20&offset=0"), {
          pagination: {
            pageIndex: 1,
            pageSize: 5,
          },
          sorting: [{ desc: true, id: "when" }],
        }),
      ).toEqual({
        pagination: {
          pageIndex: 0,
          pageSize: 20,
        },
        sorting: [{ desc: true, id: "when" }],
      });
    });
  });
});
