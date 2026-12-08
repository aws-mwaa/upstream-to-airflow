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
import type {
  TaskBindingResponse,
  TaskInstanceBoundFieldResponse,
  TaskResponse,
} from "openapi/requests/types.gen";

export const describeBinding = (binding: TaskBindingResponse, fixedByPolicy: string) => {
  if (binding.source === "cluster_policy") {
    return fixedByPolicy;
  }
  const allowed =
    binding.minimum === null || binding.minimum === undefined
      ? (binding.allowed_values ?? []).map(String).join(", ")
      : `${binding.minimum}..${String(binding.maximum)}`;
  const source =
    binding.source === "param"
      ? `dag.param("${binding.param ?? ""}")`
      : `by_run_type(${Object.entries(binding.run_types ?? {})
          .map(([runType, value]) => `${runType}=${String(value)}`)
          .join(", ")})`;

  return allowed === "" ? source : `${source}: ${allowed}`;
};

const SOURCE_NOTE_KEYS: Record<TaskInstanceBoundFieldResponse["source"], string> = {
  changed: "task.boundFieldSource.changed",
  cluster_policy: "task.fixedByClusterPolicy",
  fallback: "task.boundFieldSource.fallback",
  param: "task.boundFieldSource.param",
  run_type: "task.boundFieldSource.runType",
};

/**
 * The translation key of the note saying where a task instance's bound value came from, or
 * undefined when the binding already says the field is fixed by cluster policy.
 */
export const getBoundFieldSourceNoteKey = (
  boundField: TaskInstanceBoundFieldResponse,
  binding?: TaskBindingResponse,
) =>
  boundField.source === "cluster_policy" && binding?.source === "cluster_policy"
    ? undefined
    : SOURCE_NOTE_KEYS[boundField.source];

/** For each Dag param, how many tasks have each field bound to it. */
export const countParamBindings = (tasks: Array<TaskResponse>) => {
  const counts: Record<string, Record<string, number>> = {};

  tasks.forEach((task) => {
    (task.bindings ?? []).forEach((binding) => {
      if (binding.source === "param" && binding.param !== null && binding.param !== undefined) {
        const fields = counts[binding.param] ?? {};

        fields[binding.field] = (fields[binding.field] ?? 0) + 1;
        counts[binding.param] = fields;
      }
    });
  });

  return counts;
};
