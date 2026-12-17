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
import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeAll, describe, it, expect, vi } from "vitest";

import {
  assetScheduledDag,
  brokenDag,
  dagsListHandler,
  defaultDags,
  drainingDag,
} from "src/mocks/handlers/dags";
import { server } from "src/mocks/server";
import { AppWrapper } from "src/utils/AppWrapper";
import { preloadAppRoutes } from "src/utils/preloadAppRoutes";

beforeAll(() => preloadAppRoutes(["/dags"]));

const mockConfig: Record<string, unknown> = {
  auto_refresh_interval: 3,
  default_match_anywhere: false,
  default_wrap: false,
  enable_swagger_ui: true,
  hide_paused_dags_by_default: true,
  instance_name: "Airflow",
  multi_team: false,
  page_size: 15,
  require_confirmation_dag_change: false,
  test_connection: "Disabled",
};

vi.mock("src/queries/useConfig", () => ({
  useConfig: (key: string) => mockConfig[key],
}));

// Only the draining assertions need a fourth Dag, and every extra row is re-rendered by each
// test that leans on the default fixture, so it is served per-test rather than globally.

const withDrainingDag = () => server.use(dagsListHandler([...defaultDags, drainingDag]));

const addFilter = async (key: string) => {
  fireEvent.click(screen.getByTestId("add-filter-button"));
  fireEvent.click(await screen.findByTestId(`add-filter-${key}`));
};

const selectPillOption = async (key: string, value: string) => {
  fireEvent.click(await screen.findByTestId(`${key}-pill`));
  fireEvent.click(await screen.findByTestId(`${key}-filter`));
  fireEvent.click(await screen.findByTestId(`${key}-filter-${value}`));
};

describe("Paused filter with hide_paused_dags_by_default enabled", () => {
  afterEach(() => {
    mockConfig.multi_team = false;
  });

  it("defaults to showing only active dags", async ({ task }) => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    // The file's first render of the whole app can take over waitFor's default second on CI.
    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument(), {
      timeout: task.timeout,
    });
    await screen.findByTestId("paused-pill");

    await waitFor(() => {
      expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();
      expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();
    });
  });

  it("sends the paused default on every dags request, including the first", async () => {
    const urls: Array<URL> = [];
    const onRequest = ({ request }: { request: Request }) => {
      urls.push(new URL(request.url));
    };

    server.events.on("request:start", onRequest);
    try {
      render(<AppWrapper initialEntries={["/dags"]} />);

      await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    } finally {
      server.events.removeListener("request:start", onRequest);
    }

    const dagsRequests = urls.filter((url) => url.pathname === "/ui/dags");

    expect(dagsRequests).toHaveLength(1);
    expect(dagsRequests.every((url) => url.searchParams.get("paused") === "false")).toBe(true);
  });

  it("keeps draining dags under the default, since they are not paused yet", async () => {
    withDrainingDag();
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("draining_dag")).toBeInTheDocument());
    await screen.findByTestId("paused-pill");

    await waitFor(() => {
      expect(screen.getByText("draining_dag")).toBeInTheDocument();
      expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();
    });
  });

  it("shows the default as a pill rather than filtering invisibly", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());

    const pill = await screen.findByTestId("paused-pill");

    expect(pill).toHaveTextContent("filters.paused.active");
  });

  it("restores the draining choice from a scheduling_state url", async () => {
    withDrainingDag();
    render(<AppWrapper initialEntries={["/dags?scheduling_state=draining"]} />);

    const pill = await screen.findByTestId("paused-pill");

    // Draining is narrower than not-paused, so the shared pill has to report the narrower one.
    expect(pill).toHaveTextContent("draining.label");
    await waitFor(() => expect(screen.getByText("draining_dag")).toBeInTheDocument());
    expect(screen.queryByText("tutorial_taskflow_api_success")).not.toBeInTheDocument();
  });

  it("offers one state pill rather than a separate scheduling state", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByTestId("paused-pill")).toBeInTheDocument());
    expect(screen.queryByTestId("scheduling_state-pill")).not.toBeInTheDocument();

    fireEvent.click(screen.getByTestId("add-filter-button"));

    expect(screen.queryByTestId("add-filter-scheduling_state")).not.toBeInTheDocument();
  });

  it("shows all dags after removing the paused filter", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    await screen.findByTestId("paused-pill");

    await waitFor(() => {
      expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();
      expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();
    });

    // There is no "All" option any more; removing the pill is how you ask for every Dag.
    fireEvent.click(await screen.findByTestId("paused-pill-remove"));

    await waitFor(() => expect(screen.getByText("paused_dag")).toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();
  });

  it("shows only paused dags after clicking Paused filter", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());

    await selectPillOption("paused", "paused");
    await waitFor(() => expect(screen.getByText("paused_dag")).toBeInTheDocument());
    await waitFor(() => expect(screen.queryByText("tutorial_taskflow_api_success")).not.toBeInTheDocument());
  });

  it("sends excluded tags from the url with the dags request and shows them as a pill", async () => {
    const urls: Array<URL> = [];
    const onRequest = ({ request }: { request: Request }) => {
      urls.push(new URL(request.url));
    };

    server.events.on("request:start", onRequest);
    try {
      render(<AppWrapper initialEntries={["/dags?exclude_tags=example&exclude_tags=nightly"]} />);

      await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    } finally {
      server.events.removeListener("request:start", onRequest);
    }

    const dagsRequests = urls.filter((url) => url.pathname === "/ui/dags");

    expect(dagsRequests.length).toBeGreaterThan(0);
    expect(
      dagsRequests.every((url) => url.searchParams.getAll("exclude_tags").join(",") === "example,nightly"),
    ).toBe(true);
    expect(await screen.findByTestId("exclude_tags-pill")).toBeInTheDocument();
  });

  it("offers excluding tags from the add filter menu", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    fireEvent.click(screen.getByTestId("add-filter-button"));

    expect(await screen.findByTestId("add-filter-exclude_tags")).toBeInTheDocument();
  });

  it("filters dags by a timetable type picked from the menu", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_failed")).toBeInTheDocument();

    await addFilter("timetable_type");

    const input = await screen.findByLabelText("filters.timetableType");

    // The editor takes focus a frame after opening; typing before that lands nowhere.
    await waitFor(() => expect(input).toHaveFocus());
    fireEvent.change(input, { target: { value: "Cron" } });

    expect(screen.queryByText("NullTimetable")).not.toBeInTheDocument();
    fireEvent.click(await screen.findByText("CronTriggerTimetable"));

    await waitFor(() => {
      expect(screen.queryByText("tutorial_taskflow_api_success")).not.toBeInTheDocument();
      expect(screen.getByText("tutorial_taskflow_api_failed")).toBeInTheDocument();
    });
  });

  it("shows every dag again once the timetable type filter is removed", async () => {
    render(<AppWrapper initialEntries={["/dags?timetable_type=CronTriggerTimetable"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_failed")).toBeInTheDocument());
    expect(screen.queryByText("tutorial_taskflow_api_success")).not.toBeInTheDocument();

    fireEvent.click(await screen.findByTestId("timetable_type-pill-remove"));

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_failed")).toBeInTheDocument();
  });

  it("restores timetable types from the URL", async () => {
    render(
      <AppWrapper
        initialEntries={["/dags?timetable_type=CronTriggerTimetable&timetable_type=NullTimetable"]}
      />,
    );

    await waitFor(() => {
      expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();
      expect(screen.getByText("tutorial_taskflow_api_failed")).toBeInTheDocument();
    });
    // The collapsed pill lists its values as a single joined string.
    const pill = screen.getByTestId("timetable_type-pill");

    expect(pill).toHaveTextContent("CronTriggerTimetable");
    expect(pill).toHaveTextContent("NullTimetable");
  });

  it("ignores an empty timetable type from the URL", async () => {
    render(<AppWrapper initialEntries={["/dags?timetable_type="]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_failed")).toBeInTheDocument();
  });

  it("renders the team filter when multi-team is enabled", async () => {
    mockConfig.multi_team = true;

    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    fireEvent.click(screen.getByTestId("add-filter-button"));

    expect(await screen.findByTestId("add-filter-teams")).toBeInTheDocument();
  });

  it("renders the preset filters menu", async () => {
    render(<AppWrapper initialEntries={["/dags"]} />);

    expect(await screen.findByTestId("preset-filters-button")).toBeInTheDocument();
  });
});

describe("Links written before draining moved into the pill", () => {
  it.each([
    {
      entries: "/dags?paused=false",
      expected: "filters.paused.active",
      shown: "tutorial_taskflow_api_success",
    },
    { entries: "/dags?paused=true", expected: "filters.paused.paused", shown: "paused_dag" },
    { entries: "/dags?scheduling_state=paused", expected: "filters.paused.paused", shown: "paused_dag" },
  ])("restores $entries onto the Paused state pill", async ({ entries, expected, shown }) => {
    render(<AppWrapper initialEntries={[entries]} />);

    const pill = await screen.findByTestId("paused-pill");

    expect(pill).toHaveTextContent(expected);
    await waitFor(() => expect(screen.getByText(shown)).toBeInTheDocument());
  });

  it("restores the dashboard Active Dags filter and excludes paused and draining Dags", async () => {
    withDrainingDag();
    render(<AppWrapper initialEntries={["/dags?scheduling_state=active"]} />);

    await waitFor(() => expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument());
    expect(screen.getByTestId("paused-pill")).toHaveTextContent("stats.activeDags");
    expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();
    expect(screen.queryByText("draining_dag")).not.toBeInTheDocument();

    await selectPillOption("paused", "not_paused");
    await waitFor(() => expect(screen.getByTestId("paused-pill")).toHaveTextContent("filters.paused.active"));
    await waitFor(() => expect(screen.getByText("draining_dag")).toBeInTheDocument());
    expect(screen.queryByText("paused_dag")).not.toBeInTheDocument();

    await selectPillOption("paused", "active");
    await waitFor(() => expect(screen.getByTestId("paused-pill")).toHaveTextContent("stats.activeDags"));
    await waitFor(() => expect(screen.queryByText("draining_dag")).not.toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();

    fireEvent.click(screen.getByTestId("paused-pill-remove"));
    await waitFor(() => expect(screen.getByText("paused_dag")).toBeInTheDocument());
    expect(screen.getByText("draining_dag")).toBeInTheDocument();
  });
});

const withBrokenDag = () => server.use(dagsListHandler([...defaultDags, brokenDag]));

describe("Import errors filter", () => {
  it.each([
    { expected: "broken_dag", param: "true", unexpected: "tutorial_taskflow_api_success" },
    { expected: "tutorial_taskflow_api_success", param: "false", unexpected: "broken_dag" },
  ])("filters dags by has_import_errors=$param", async ({ expected, param, unexpected }) => {
    withBrokenDag();
    render(<AppWrapper initialEntries={[`/dags?has_import_errors=${param}`]} />);

    await waitFor(() => expect(screen.getByText(expected)).toBeInTheDocument());
    expect(screen.queryByText(unexpected)).not.toBeInTheDocument();
  });

  it("shows both when the filter is unset", async () => {
    withBrokenDag();
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("broken_dag")).toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();
  });
});

describe("Asset-based schedule filter", () => {
  it.each([
    {
      expected: ["asset_scheduled_dag"],
      param: "true",
      unexpected: ["tutorial_taskflow_api_success", "tutorial_taskflow_api_failed"],
    },
    {
      expected: ["tutorial_taskflow_api_success", "tutorial_taskflow_api_failed"],
      param: "false",
      unexpected: ["asset_scheduled_dag"],
    },
  ])("filters dags by has_asset_schedule=$param", async ({ expected, param, unexpected }) => {
    server.use(dagsListHandler([...defaultDags, assetScheduledDag]));
    render(<AppWrapper initialEntries={[`/dags?has_asset_schedule=${param}`]} />);

    await waitFor(() => {
      for (const dagId of expected) {
        expect(screen.getByText(dagId)).toBeInTheDocument();
      }
    });
    for (const dagId of unexpected) {
      expect(screen.queryByText(dagId)).not.toBeInTheDocument();
    }
    expect(screen.getByTestId("has_asset_schedule-pill")).toBeInTheDocument();
  });

  it.each([
    { hidden: "tutorial_taskflow_api_failed", option: "true", shown: "asset_scheduled_dag" },
    { hidden: "asset_scheduled_dag", option: "false", shown: "tutorial_taskflow_api_failed" },
  ])("filters dags after picking $option from the menu", async ({ hidden, option, shown }) => {
    server.use(dagsListHandler([...defaultDags, assetScheduledDag]));
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText(hidden)).toBeInTheDocument());

    await addFilter("has_asset_schedule");
    fireEvent.click(await screen.findByTestId(`has_asset_schedule-filter-${option}`));

    await waitFor(() => expect(screen.queryByText(hidden)).not.toBeInTheDocument());
    expect(screen.getByText(shown)).toBeInTheDocument();
  });

  it("shows asset, timetable and manual Dags when the filter is unset", async () => {
    server.use(dagsListHandler([...defaultDags, assetScheduledDag]));
    render(<AppWrapper initialEntries={["/dags"]} />);

    await waitFor(() => expect(screen.getByText("asset_scheduled_dag")).toBeInTheDocument());
    expect(screen.getByText("tutorial_taskflow_api_success")).toBeInTheDocument();
    expect(screen.getByText("tutorial_taskflow_api_failed")).toBeInTheDocument();
  });
});
