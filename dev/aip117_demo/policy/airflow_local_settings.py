# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""A cluster policy for the AIP-117 demo: it fixes the pool of three bound tasks."""

from __future__ import annotations


def task_policy(task):
    if task.dag_id == "aip117_decorated" and task.task_id == "load":
        task.pool = "wh_small"
    # One of 18 bound tasks, so the trigger form note counts the other 17.
    if task.dag_id == "aip117_regional_sync" and task.task_id == "us_west.load_orders":
        task.pool = "wh_small"
    # A mapped task keeps its fields in partial_kwargs. A write there replaces the binding when it
    # changes the value, so this one differs from the param default (wh_small).
    if task.dag_id == "aip117_fan_out" and task.task_id == "fan":
        task.partial_kwargs["pool"] = "etl_pool"
