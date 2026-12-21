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
import { LATEST_PUBLISHED_AIRFLOW_VERSION } from "src/constants/latestPublishedAirflowVersion";

const AIRFLOW_DOCS_BASE_URL = "https://airflow.apache.org/docs/apache-airflow/";
const FINAL_RELEASE_VERSION_PATTERN = /^(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)$/u;

const parseMajorMinorVersion = (version: string): [number, number] | undefined => {
  if (!FINAL_RELEASE_VERSION_PATTERN.test(version)) {
    return undefined;
  }

  const [major, minor] = version.split(".").map(Number);

  if (major === undefined || minor === undefined) {
    return undefined;
  }

  return [major, minor];
};

const compareMajorMinorVersions = (left: [number, number], right: [number, number]): number => {
  if (left[0] !== right[0]) {
    return left[0] - right[0];
  }

  return left[1] - right[1];
};

const getDocsVersion = (version?: string): string => {
  if (version === undefined) {
    return "stable";
  }

  const releaseVersion = parseMajorMinorVersion(version);
  const latestPublishedVersion = parseMajorMinorVersion(LATEST_PUBLISHED_AIRFLOW_VERSION);

  if (releaseVersion === undefined || latestPublishedVersion === undefined) {
    return "stable";
  }

  return compareMajorMinorVersions(releaseVersion, latestPublishedVersion) > 0 ? "stable" : version;
};

export const getAirflowDocsUrl = (version?: string, page = ""): string =>
  new URL(`${getDocsVersion(version)}/${page}`, AIRFLOW_DOCS_BASE_URL).href;
