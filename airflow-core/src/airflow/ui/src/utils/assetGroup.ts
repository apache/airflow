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

const ASSET_GROUP_ROUTE_PREFIX = "g-";
const ASSET_GROUP_PATH_PATTERN = /^\/assets\/groups\/(?<segment>[^/]+)\/?$/iu;

export const encodeAssetGroupRouteParam = (group: string): string =>
  `${ASSET_GROUP_ROUTE_PREFIX}${encodeURIComponent(group)}`;

export const getAssetGroupPath = (group: string): string =>
  `/assets/groups/${encodeAssetGroupRouteParam(group)}`;

export const decodeAssetGroupRouteParam = (param: string | undefined): string | undefined => {
  if (param === undefined) {
    return undefined;
  }

  return param.startsWith(ASSET_GROUP_ROUTE_PREFIX) ? param.slice(ASSET_GROUP_ROUTE_PREFIX.length) : param;
};

export const decodeAssetGroupFromPathname = (
  pathname: string,
  fallbackParam: string | undefined,
): string | undefined => {
  const segment = ASSET_GROUP_PATH_PATTERN.exec(pathname)?.groups?.segment;

  if (segment !== undefined) {
    try {
      // Decode the raw pathname segment once directly: React Router's useParams() rewrites
      // literal "%2F" sequences to "/" via decodePath + matchPath, corrupting names like "a%2Fb".
      return decodeAssetGroupRouteParam(decodeURIComponent(segment));
    } catch {
      // Malformed percent-encoding falls back to React Router's param value.
    }
  }

  return decodeAssetGroupRouteParam(fallbackParam);
};
