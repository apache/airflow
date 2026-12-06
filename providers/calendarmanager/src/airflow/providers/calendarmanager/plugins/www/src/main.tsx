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

import { App } from "./App";
import { ColorModeProvider } from "./context/colorMode";
import { localSystem } from "./theme";

/** Airflow props (dagId, ...) are not used: this page is a navigation entry, not tied to a Dag. */
export interface PluginComponentProps {
  [key: string]: unknown;
}

/**
 * The plugin component Airflow loads. It uses the Chakra system of the Airflow UI (globalThis.ChakraUISystem), so
 * the page has the same theme as the rest of Airflow, and falls back to Chakra's default theme outside Airflow.
 */
// eslint-disable-next-line @typescript-eslint/no-unused-vars -- the signature Airflow calls the component with
const PluginComponent = (_props: PluginComponentProps) => (
  <ChakraProvider value={globalThis.ChakraUISystem ?? localSystem}>
    <ColorModeProvider>
      <App />
    </ColorModeProvider>
  </ChakraProvider>
);

export default PluginComponent;
