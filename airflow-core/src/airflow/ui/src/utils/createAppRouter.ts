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
import { createMemoryRouter } from "react-router-dom";

import { routerConfig } from "src/router";
import { findUnloadedEntries } from "src/utils/preloadAppRoutes";

/** Builds the app's router for a test; every entry must have been preloaded with preloadAppRoutes. */
export const createAppRouter = (initialEntries: Array<string>, initialIndex?: number) => {
  const unloaded = findUnloadedEntries(initialEntries);

  if (unloaded.length > 0) {
    throw new Error(
      `Add \`await preloadAppRoutes(${JSON.stringify(unloaded)});\` at the top of the test file.`,
    );
  }

  return createMemoryRouter(
    // Strip the config loader from tests
    routerConfig.map((route) => ({ ...route, loader: undefined })),
    { basename: "/", initialEntries, initialIndex },
  );
};
