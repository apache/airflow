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
import { ChakraProvider } from "@chakra-ui/react";
import { render as rtlRender, type RenderOptions } from "@testing-library/react";
import type { ReactElement, ReactNode } from "react";

import { localSystem } from "../src/theme";

/** Testing Library's render, inside the Chakra provider that Airflow gives the plugin in the UI. */
const Wrapper = ({ children }: { children: ReactNode }) => (
  <ChakraProvider value={localSystem}>{children}</ChakraProvider>
);

export const render = (ui: ReactElement, options?: RenderOptions) =>
  rtlRender(ui, { wrapper: Wrapper, ...options });
