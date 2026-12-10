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
import { fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { App } from "../src/App";
import PluginComponent from "../src/main";
import { THANKSGIVING, fakeServer, viewer, weekdays } from "./helpers";
import { render } from "./render";

afterEach(() => vi.unstubAllGlobals());

describe("App", () => {
  it("is the default export Airflow mounts, ignoring the props Airflow passes", async () => {
    fakeServer();
    render(<PluginComponent dagId="some_dag" />);
    expect(await screen.findByText("Timetable designer")).toBeInTheDocument();
  });

  it("loads schedules and holidays and lists the schedules with their descriptions", async () => {
    fakeServer({ schedules: [weekdays], holidays: [THANKSGIVING] });
    render(<App />);
    const list = await screen.findByRole("navigation", { name: "Saved schedules" });
    expect(within(list).getByText("weekdays")).toBeInTheDocument();
    expect(within(list).getByText(/every Monday/)).toBeInTheDocument();
    expect(screen.getByRole("tab", { name: "Schedules (1)" })).toBeInTheDocument();
    expect(screen.queryByRole("tab", { name: /Holidays/ })).not.toBeInTheDocument();
  });

  it("opens a saved schedule in the editor and a blank one for New schedule", async () => {
    fakeServer({ schedules: [weekdays] });
    render(<App />);
    fireEvent.click(await screen.findByText("weekdays"));
    expect(screen.getByPlaceholderText("e.g. month_end_close")).toHaveValue("weekdays");
    expect(screen.getByPlaceholderText("e.g. month_end_close")).toBeDisabled(); // a name is fixed once saved
    fireEvent.click(screen.getByRole("button", { name: "+ New schedule" }));
    expect(screen.getByPlaceholderText("e.g. month_end_close")).toHaveValue("");
  });

  it("explains where schedules are stored when no shared directory is configured", async () => {
    fakeServer({
      info: {
        user: "a",
        can_edit: true,
        storage: "files",
        stored_in: "/shared/timetables",
        shared_storage: false,
      },
    });
    render(<App />);
    expect(await screen.findByRole("note")).toHaveTextContent("[calendarmanager] data_dir");
    expect(screen.getByRole("note")).toHaveTextContent("/shared/timetables");
  });

  it("does not warn when schedules are stored in the Airflow database, which every component shares", async () => {
    fakeServer();
    render(<App />);
    expect(await screen.findByText(/Signed in as/)).toBeInTheDocument();
    expect(screen.queryByRole("note")).toBeNull();
  });

  it("tells a read-only user why they cannot edit", async () => {
    fakeServer({ info: viewer, schedules: [weekdays] });
    render(<App />);
    expect(await screen.findByText(/read-only/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "+ New schedule" })).toBeDisabled();
  });

  it("shows a load failure with a retry", async () => {
    const server = fakeServer({ fail: { "GET info": { status: 500, detail: "boom" } } });
    render(<App />);
    expect(await screen.findByRole("alert")).toHaveTextContent("boom");
    expect(server.fetchMock).toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "Try again" })).toBeInTheDocument();
  });

  it("a saved schedule appears in the list straight away", async () => {
    fakeServer({ schedules: [weekdays] });
    render(<App />);
    fireEvent.click(await screen.findByText("weekdays"));
    fireEvent.click(await screen.findByRole("button", { name: "Save changes" }));
    await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent('Saved "weekdays"'));
  });
});
