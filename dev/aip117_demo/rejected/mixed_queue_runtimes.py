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
Rejected at parse time when [sdk] queue_to_coordinator routes "java" to a language SDK coordinator.

A bound queue cannot send the task to a different coordinator than its default queue does.
"""

from __future__ import annotations

import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

with DAG(
    "aip117_mixed_queue_runtimes",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    params={"worker_queue": Param("default", enum=["default", "java"])},
    tags=["aip-117"],
) as dag:
    BashOperator(task_id="t", bash_command="true", queue=dag.param("worker_queue"))
