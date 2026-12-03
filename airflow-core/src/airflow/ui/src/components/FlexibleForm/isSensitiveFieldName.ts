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
// Field keys the server-side secrets masker treats as sensitive. The API ships the name lists
// (never values) so a free-form field can be masked while its value is being typed: a Connection
// extra key, a Variable key or a Dag param with a sensitive name.
// Keep this in sync with `SecretsMasker.should_hide_value_for_key`.
const NON_WORD = /\W+/gu;
const CAMEL_LOWER_UPPER = /([a-z0-9])([A-Z])/gu;
const CAMEL_ACRONYM = /([A-Z]+)([A-Z][a-z])/gu;

/** Both forms the masker compares: the plain lowercase name and its camelCase-split variant. */
export const normalizeFieldName = (name: string): Array<string> => {
  const camelSplit = name.replaceAll(CAMEL_LOWER_UPPER, "$1_$2").replaceAll(CAMEL_ACRONYM, "$1_$2");

  return [name, camelSplit].map((form) => form.trim().toLowerCase().replaceAll(NON_WORD, "_"));
};

export type SensitiveFieldNames = {
  /** Substring-matched names, e.g. `password`, `access_key`, `token`. */
  sensitiveFieldNames?: Array<string>;
  /** Names sensitive only as a whole name, e.g. `certificate`, `oauth`. */
  sensitiveWholeFieldNames?: Array<string>;
};

/**
 * Whether the server would mask the value stored under `name`.
 *
 * Mirrors the masker: whole-name entries match the last `__`-separated segment (so
 * `extra__google_cloud_platform__keyfile_dict` matches), other entries are substring matches on
 * either normalized form (so `spark.hadoop.fs.s3a.access.key` matches `access_key`).
 */
export const isSensitiveFieldName = (name: string, names: SensitiveFieldNames): boolean => {
  const forms = normalizeFieldName(name);
  const wholeNames = names.sensitiveWholeFieldNames ?? [];
  const substrNames = names.sensitiveFieldNames ?? [];

  if (wholeNames.some((field) => forms.some((form) => form.split("__").pop() === field))) {
    return true;
  }

  return substrNames.some((field) => forms.some((form) => field !== "" && form.includes(field)));
};
