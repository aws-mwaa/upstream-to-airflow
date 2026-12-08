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
import { useTranslation } from "react-i18next";

import { useTaskServiceGetTasks } from "openapi/queries";

import { countParamBindings } from "src/utils/bindings";

/** The trigger form note of each Dag param that sets task fields, such as "Sets `pool` for 18 tasks". */
export const useParamBindingNotes = (dagId: string, enabled: boolean = true) => {
  const { t: translate } = useTranslation("components");
  const { data } = useTaskServiceGetTasks({ dagId }, undefined, { enabled: enabled && dagId !== "" });

  return Object.fromEntries(
    Object.entries(countParamBindings(data?.tasks ?? [])).map(([param, fields]) => [
      param,
      Object.entries(fields).map(([field, count]) => translate("flexibleForm.bindingNote", { count, field })),
    ]),
  );
};
