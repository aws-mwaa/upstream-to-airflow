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
import { render, screen, within } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import i18n from "src/i18n/config";
import { Wrapper } from "src/utils/Wrapper";

import commonLocale from "../../../public/i18n/locales/en/common.json";
import { Details } from "./Details";

vi.mock("react-router-dom", async () => {
  const actual = await vi.importActual("react-router-dom");

  return {
    ...actual,
    useOutletContext: () => undefined,
    useParams: () => ({ dagId: "bound_dag", runId: "manual__1", taskId: "fan" }),
  };
});

const { getMappedTaskInstance, getMappedTaskInstances } = vi.hoisted(() => ({
  getMappedTaskInstance: vi.fn(),
  getMappedTaskInstances: vi.fn(),
}));

const REGION_ID = "0195c0de-0000-7000-8000-000000000001";
const sourceNote = () => i18n.t("common:task.boundFieldSource.param", { param: "p" });

vi.mock("openapi/queries", async () => {
  const actual = await vi.importActual("openapi/queries");

  return {
    ...actual,
    useTaskInstanceServiceGetMappedTaskInstance: (...args: Array<unknown>) => {
      getMappedTaskInstance(...args);

      return {
        data: {
          bound_fields: [{ field: "pool", param: "p", resolved_value: "wh_large", source: "param" }],
        },
      };
    },
    // The list endpoint leaves bound_fields null; a filled list here would hide a page reading it.
    useTaskInstanceServiceGetMappedTaskInstances: () => ({
      data: { task_instances: getMappedTaskInstances() as Array<unknown> },
    }),
    useTaskServiceGetTask: () => ({
      data: {
        bindings: [{ allowed_values: ["wh_small", "wh_large"], field: "pool", param: "p", source: "param" }],
        pool: "wh_small",
        pool_slots: 1,
        priority_weight: 1,
        queue: "default",
      },
    }),
  };
});

describe("mapped task instance details", () => {
  beforeEach(() => {
    i18n.addResourceBundle("en", "common", commonLocale, true, true);
    getMappedTaskInstance.mockClear();
    getMappedTaskInstances.mockReturnValue([
      {
        bound_fields: null,
        map_index: 3,
        pool: "wh_large",
        pool_slots: 4,
        priority_weight: 7,
        queue: "default",
        region_id: REGION_ID,
        region_index: 2,
      },
    ]);
  });

  it("reads the scheduling fields from a task instance of the run", () => {
    render(<Details />, { wrapper: Wrapper });

    const poolRow = screen.getByRole("row", {
      name: new RegExp(`^${i18n.t("common:taskInstance.pool")} wh_large`, "u"),
    });

    expect(within(poolRow).getByText("wh_large")).toBeInTheDocument();
    expect(within(poolRow).getByText('dag.param("p"): wh_small, wh_large')).toBeInTheDocument();
    expect(within(poolRow).getByText(sourceNote())).toBeInTheDocument();
    expect(
      screen.getByRole("row", { name: `${i18n.t("common:taskInstance.poolSlots")} 4` }),
    ).toBeInTheDocument();
    expect(getMappedTaskInstance).toHaveBeenCalledWith(
      {
        dagId: "bound_dag",
        dagRunId: "manual__1",
        mapIndex: 3,
        regionId: REGION_ID,
        regionIndex: 2,
        taskId: "fan",
      },
      undefined,
      { enabled: true },
    );
  });

  it("shows no source without a mapped task instance", () => {
    getMappedTaskInstances.mockReturnValue([]);

    render(<Details />, { wrapper: Wrapper });

    expect(getMappedTaskInstance).toHaveBeenCalledWith(
      expect.objectContaining({ mapIndex: -1, taskId: "fan" }),
      undefined,
      { enabled: false },
    );
    expect(screen.queryByText(sourceNote())).not.toBeInTheDocument();
  });
});
