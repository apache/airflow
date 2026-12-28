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

import {
  decodeAssetGroupFromPathname,
  decodeAssetGroupRouteParam,
  encodeAssetGroupRouteParam,
  getAssetGroupPath,
} from "./assetGroup";

describe("assetGroup route encoding", () => {
  it.each([
    { expectedEncoded: "g-gitlab", group: "gitlab" },
    { expectedEncoded: "g-", group: "" },
    { expectedEncoded: "g-.", group: "." },
    { expectedEncoded: "g-..", group: ".." },
    { expectedEncoded: "g-g-", group: "g-" },
    { expectedEncoded: "g-g-foo", group: "g-foo" },
    { expectedEncoded: "g-g-g-bar", group: "g-g-bar" },
    { expectedEncoded: "g-team%2Fdata", group: "team/data" },
    { expectedEncoded: "g-my%20group", group: "my group" },
    { expectedEncoded: "g-100%25real", group: "100%real" },
    { expectedEncoded: "g-a%252Fb", group: "a%2Fb" },
    { expectedEncoded: "g-asset.v1%2Btest", group: "asset.v1+test" },
    { expectedEncoded: "g-a%3Fb%23c", group: "a?b#c" },
  ])("round-trips '$group' without collisions or double decoding", ({ expectedEncoded, group }) => {
    const encoded = encodeAssetGroupRouteParam(group);
    const path = getAssetGroupPath(group);

    expect(encoded).toBe(expectedEncoded);
    expect(path).toBe(`/assets/groups/${expectedEncoded}`);

    // Browser URL normalization must preserve the single path segment (no "." or ".." collapse).
    const parsedUrl = new URL(path, "http://localhost");

    expect(parsedUrl.pathname).toBe(path);
    expect(decodeAssetGroupFromPathname(parsedUrl.pathname, undefined)).toBe(group);

    // Direct param decoding strips only a single "g-" prefix without double decoding.
    const routerParam = decodeURIComponent(encoded);

    expect(decodeAssetGroupRouteParam(routerParam)).toBe(group);
  });

  it("falls back cleanly for malformed percent-encoding or unmatched pathnames", () => {
    expect(decodeAssetGroupFromPathname("/assets/groups/g-%E0%A4%A", "g-fallback")).toBe("fallback");
    expect(decodeAssetGroupFromPathname("/other/path", "g-other")).toBe("other");
    expect(decodeAssetGroupFromPathname("/assets/groups/g-gitlab/", undefined)).toBe("gitlab");
  });

  it("distinguishes undefined from an empty group name", () => {
    expect(decodeAssetGroupRouteParam(undefined)).toBeUndefined();
    expect(decodeAssetGroupRouteParam("g-")).toBe("");
  });

  it("falls back to unprefixed direct route params", () => {
    expect(decodeAssetGroupRouteParam("gitlab")).toBe("gitlab");
    expect(decodeAssetGroupRouteParam("team/data")).toBe("team/data");
  });
});
