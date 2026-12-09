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
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import type { LightGridTaskInstanceSummary, TaskResponse } from "openapi/requests/types.gen";

import "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import { Details } from "./Details";

const RUN_VERSION = 2;
const latestTask = { pool: "latest_pool" } as TaskResponse;
const runVersionTask = { pool: "run_version_pool" } as TaskResponse;

const mockSummary = vi.fn<() => LightGridTaskInstanceSummary | undefined>();
const mockTaskQueryOptions = vi.fn<(options?: { enabled?: boolean }) => void>();

vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return {
    ...actual,
    useOutletContext: () => mockSummary(),
    useParams: () => ({ dagId: "test_dag", runId: "run_1", taskId: "mapped_task" }),
  };
});

vi.mock("openapi/queries", async () => {
  const actual = await vi.importActual("openapi/queries");

  return {
    ...actual,
    // Data comes back whatever `enabled` says: the breadcrumb caches the latest task under the
    // versionless key, and a disabled query still returns a cached entry.
    useTaskServiceGetTask: (
      { versionNumber }: { versionNumber?: number },
      _queryKey: unknown,
      options?: { enabled?: boolean },
    ) => {
      mockTaskQueryOptions(options);

      return { data: versionNumber === RUN_VERSION ? runVersionTask : latestTask };
    },
  };
});

const summary: LightGridTaskInstanceSummary = {
  child_states: { success: 2 },
  dag_version_number: RUN_VERSION,
  max_end_date: null,
  min_start_date: null,
  state: "success",
  task_display_name: "mapped_task",
  task_id: "mapped_task",
};

describe("Mapped task instance details", () => {
  it("shows the task as defined in the Dag version the run used", () => {
    mockSummary.mockReturnValue(summary);

    render(<Details />, { wrapper: Wrapper });

    expect(screen.getByText("run_version_pool")).toBeInTheDocument();
    expect(screen.queryByText("latest_pool")).not.toBeInTheDocument();
  });

  it("shows no task values until the run's summary names the version", () => {
    mockSummary.mockReturnValue(undefined);

    render(<Details />, { wrapper: Wrapper });

    expect(screen.queryByText("latest_pool")).not.toBeInTheDocument();
    expect(mockTaskQueryOptions).toHaveBeenLastCalledWith({ enabled: false });
  });
});
