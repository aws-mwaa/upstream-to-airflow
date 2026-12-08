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
import { describe, expect, it } from "vitest";

import type {
  TaskBindingResponse,
  TaskInstanceBoundFieldResponse,
  TaskResponse,
} from "openapi/requests/types.gen";

import { countParamBindings, describeBinding, getBoundFieldSourceNoteKey } from "./bindings";

const binding = (overrides: Partial<TaskBindingResponse>): TaskBindingResponse => ({
  allowed_values: [],
  field: "pool",
  maximum: null,
  minimum: null,
  param: null,
  run_types: null,
  source: "param",
  ...overrides,
});

const task = (bindings: Array<TaskBindingResponse>) => ({ bindings }) as unknown as TaskResponse;

describe("describeBinding", () => {
  it.each([
    {
      binding: binding({ allowed_values: ["wh_small", "wh_large"], param: "warehouse_pool" }),
      expected: 'dag.param("warehouse_pool"): wh_small, wh_large',
    },
    {
      binding: binding({ field: "pool_slots", maximum: 8, minimum: 1, param: "slots" }),
      expected: 'dag.param("slots"): 1..8',
    },
    {
      binding: binding({
        allowed_values: ["backfill_pool", "etl_pool"],
        run_types: { backfill: "backfill_pool", default: "etl_pool" },
        source: "run_type",
      }),
      expected: "by_run_type(backfill=backfill_pool, default=etl_pool): backfill_pool, etl_pool",
    },
    { binding: binding({ source: "cluster_policy" }), expected: "Fixed by cluster policy" },
  ])("describes $expected", ({ binding: given, expected }) => {
    expect(describeBinding(given, "Fixed by cluster policy")).toBe(expected);
  });
});

describe("countParamBindings", () => {
  it("counts the tasks each param sets a field of", () => {
    const tasks = [
      task([binding({ param: "warehouse_pool" }), binding({ field: "pool_slots", param: "slots" })]),
      task([binding({ param: "warehouse_pool" })]),
      task([binding({ source: "run_type" }), binding({ source: "cluster_policy" })]),
      task([]),
    ];

    expect(countParamBindings(tasks)).toEqual({ slots: { pool_slots: 1 }, warehouse_pool: { pool: 2 } });
  });
});

const boundField = (source: TaskInstanceBoundFieldResponse["source"]): TaskInstanceBoundFieldResponse => ({
  field: "pool",
  param: null,
  resolved_value: "wh_small",
  source,
});

describe("getBoundFieldSourceNoteKey", () => {
  it.each([
    { expected: "task.boundFieldSource.param", source: "param" },
    { expected: "task.boundFieldSource.runType", source: "run_type" },
    { expected: "task.boundFieldSource.fallback", source: "fallback" },
    { expected: "task.boundFieldSource.changed", source: "changed" },
    { expected: "task.fixedByClusterPolicy", source: "cluster_policy" },
  ] as const)("gives $expected for $source", ({ expected, source }) => {
    expect(getBoundFieldSourceNoteKey(boundField(source), binding({}))).toBe(expected);
  });

  it("leaves out a cluster policy note the binding already gives", () => {
    expect(
      getBoundFieldSourceNoteKey(boundField("cluster_policy"), binding({ source: "cluster_policy" })),
    ).toBeUndefined();
  });
});
