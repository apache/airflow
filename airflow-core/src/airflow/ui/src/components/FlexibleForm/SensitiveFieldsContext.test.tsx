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
import { useEffect } from "react";

import { render, screen, waitFor } from "@testing-library/react";
import { describe, it, expect } from "vitest";

import { Wrapper } from "src/utils/Wrapper";

import { SensitiveFieldsProvider, useSensitiveFields } from "./SensitiveFieldsContext";

const Probe = ({ names }: { readonly names: Array<string> }) => {
  const sensitiveFields = useSensitiveFields();

  useEffect(() => {
    names.forEach((name) => sensitiveFields?.register(name));
  }, [names, sensitiveFields]);

  const verdicts = names.map((name) => `${name}=${String(sensitiveFields?.isSensitive(name) ?? false)}`);

  return <span data-testid="verdicts">{verdicts.join(" ")}</span>;
};

describe("SensitiveFieldsProvider", () => {
  it("masks the names the backend reports and leaves the rest alone", async () => {
    render(
      <SensitiveFieldsProvider>
        <Probe names={["password", "host"]} />
      </SensitiveFieldsProvider>,
      { wrapper: Wrapper },
    );

    // Nothing is masked until the answer arrives, so a plain input stays readable.
    expect(screen.getByTestId("verdicts")).toHaveTextContent("password=false host=false");

    await waitFor(() => expect(screen.getByTestId("verdicts")).toHaveTextContent("password=true host=false"));
  });

  it("masks nothing without a provider", () => {
    render(<Probe names={["password"]} />, { wrapper: Wrapper });

    expect(screen.getByTestId("verdicts")).toHaveTextContent("password=false");
  });
});
