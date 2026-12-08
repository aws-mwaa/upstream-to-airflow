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
Rejected at parse time: a bound priority_weight in a Dag that uses a custom weight strategy.

The strategy reads the serialized tasks, so it would not see the run's value.
"""

from __future__ import annotations

import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

with DAG(
    "aip117_custom_weight_strategy",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    params={"priority": Param(1, type="integer", minimum=1, maximum=100)},
    tags=["aip-117"],
) as dag:
    BashOperator(task_id="urgent", bash_command="true", priority_weight=dag.param("priority"))
    # Stands for a PriorityWeightStrategy that a plugin registers.
    BashOperator(task_id="report", bash_command="true", weight_rule="my_company.weights.ByDeadline")
