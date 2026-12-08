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
AIP-117 demo: a newer Dag version narrows a bound param. See dev/aip117_demo/README.md.

After a run with warehouse_pool=wh_large, change the enum to ["wh_small"] and clear the task onto
the new Dag version: it gets wh_small, and an audit log event says why.
"""

from __future__ import annotations

import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

with DAG(
    "aip117_version_fallback",
    schedule=None,
    start_date=datetime.datetime(2026, 1, 1),
    params={"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_large"])},
    tags=["aip-117"],
) as dag:
    BashOperator(task_id="load", bash_command="sleep 5", pool=dag.param("warehouse_pool"))
