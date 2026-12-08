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
"""
Parse the AIP-117 demo Dags with the demo cluster policy and print each task's bindings.

Run from the repository root: uv run --project airflow-core python dev/aip117_demo/check_policy.py
"""

from __future__ import annotations

import importlib.util
import pathlib
from unittest import mock

from airflow import settings
from airflow.api_fastapi.core_api.datamodels.tasks import TaskResponse
from airflow.dag_processing.dagbag import DagBag
from airflow.serialization.serialized_objects import DagSerialization

DEMO = pathlib.Path(__file__).parent


def load_policy():
    spec = importlib.util.spec_from_file_location(
        "aip117_policy", DEMO / "policy" / "airflow_local_settings.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.task_policy


with mock.patch.object(settings, "task_policy", load_policy()):
    bag = DagBag(dag_folder=str(DEMO / "dags"))

for path, error in bag.import_errors.items():
    print(f"import error in {path}: {error}")
for dag_id in ("aip117_decorated", "aip117_fan_out", "aip117_regional_sync"):
    dag = DagSerialization.deserialize_dag(DagSerialization.serialize_dag(bag.dags[dag_id]))
    for task in dag.tasks:
        for binding in TaskResponse.model_validate(task).bindings:
            print(dag_id, task.task_id, task.pool, binding.model_dump(exclude_none=True))
            break
