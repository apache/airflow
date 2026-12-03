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

import { isSensitiveFieldName, normalizeFieldName } from "./isSensitiveFieldName";

const NAMES = {
  sensitiveFieldNames: ["access_key", "password", "private_key", "token"],
  sensitiveWholeFieldNames: ["certificate", "oauth"],
};

describe("normalizeFieldName", () => {
  it("splits camelCase and normalizes separators", () => {
    expect(normalizeFieldName("mySensitiveKey")).toEqual(["mysensitivekey", "my_sensitive_key"]);
  });

  it("keeps the dotted form as one normalized string", () => {
    expect(normalizeFieldName("spark.hadoop.fs.s3a.access.key")).toEqual([
      "spark_hadoop_fs_s3a_access_key",
      "spark_hadoop_fs_s3a_access_key",
    ]);
  });
});

describe("isSensitiveFieldName", () => {
  it.each([
    ["password", "exact name"],
    ["private_key", "exact name"],
    ["extra__ssh__private_key", "prefixed connection extra key"],
    ["spark.hadoop.fs.s3a.access.key", "dotted key matching a substring entry"],
    ["mySensitiveToken", "camelCase key"],
    ["accessKey", "camelCase key matching a substring entry"],
  ])("masks %s (%s)", (name) => {
    expect(isSensitiveFieldName(name, NAMES)).toBe(true);
  });

  it.each([["host"], ["schema"], ["login"], ["bucket_url"], ["port"]])("does not mask %s", (name) => {
    expect(isSensitiveFieldName(name, NAMES)).toBe(false);
  });

  it("matches whole-name entries only on the last __ segment", () => {
    expect(isSensitiveFieldName("extra__google_cloud_platform__certificate", NAMES)).toBe(true);
    expect(isSensitiveFieldName("certificate", NAMES)).toBe(true);
    // A prefix that merely contains the whole-name entry must not be masked.
    expect(isSensitiveFieldName("certificate_path", NAMES)).toBe(false);
    expect(isSensitiveFieldName("oauth_url", NAMES)).toBe(false);
  });

  it("masks nothing when the API returns empty name lists", () => {
    expect(isSensitiveFieldName("password", { sensitiveFieldNames: [], sensitiveWholeFieldNames: [] })).toBe(
      false,
    );
  });

  it("tolerates missing name lists", () => {
    expect(isSensitiveFieldName("password", {})).toBe(false);
  });

  it("ignores empty strings in the configured list", () => {
    expect(isSensitiveFieldName("host", { sensitiveFieldNames: [""] })).toBe(false);
  });
});
