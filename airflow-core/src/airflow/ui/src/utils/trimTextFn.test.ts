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

import { trimText } from "./trimTextFn";

describe("trimText", () => {
  it("keeps a complete emoji at the end of the preview", () => {
    expect(trimText("a🚀b", 2)).toEqual({ isTrimmed: true, trimmedText: "a🚀..." });
  });

  it("does not truncate a value that fits when combining marks are counted with their base", () => {
    expect(trimText("cafe\u0301", 4)).toEqual({ isTrimmed: false, trimmedText: "cafe\u0301" });
  });
});
