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
import type { ReactNode } from "react";

import { Text, VStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import type { TaskBindingResponse, TaskInstanceBoundFieldResponse } from "openapi/requests/types.gen";

import { describeBinding, getBoundFieldSourceNoteKey } from "src/utils/bindings";

type Props = {
  readonly bindings?: Array<TaskBindingResponse>;
  readonly boundFields?: Array<TaskInstanceBoundFieldResponse> | null;
  readonly field: string;
  readonly value: ReactNode;
};

/**
 * A task instance field's value, with the binding that set it when the field is bound, and where
 * the task instance's value came from when `boundFields` reports it.
 */
export const BoundFieldValue = ({ bindings, boundFields, field, value }: Props) => {
  const { t: translate } = useTranslation();
  const binding = bindings?.find((item) => item.field === field);
  const boundField = boundFields?.find((item) => item.field === field);
  const noteKey = boundField === undefined ? undefined : getBoundFieldSourceNoteKey(boundField, binding);

  if (binding === undefined && noteKey === undefined) {
    return value;
  }

  return (
    <VStack alignItems="flex-start" gap={0}>
      <Text>{value}</Text>
      {binding === undefined ? undefined : (
        <Text color="fg.muted" fontSize="xs">
          {describeBinding(binding, translate("task.fixedByClusterPolicy"))}
        </Text>
      )}
      {noteKey === undefined ? undefined : (
        <Text color="fg.muted" fontSize="xs">
          {translate(noteKey, { param: boundField?.param ?? "" })}
        </Text>
      )}
    </VStack>
  );
};
