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
"""AIP-117 demo Dags. See dev/aip117_demo/README.md."""

from __future__ import annotations

import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, TaskGroup, by_run_type, dag

START = datetime.datetime(2026, 1, 1)
REGIONS = ["us_east", "us_west", "eu_central", "eu_west", "ap_south", "ap_east"]

# 1. Choose capacity at trigger time. The trigger form shows the enum param as a dropdown.
with DAG(
    "aip117_regional_sync",
    schedule=None,
    start_date=START,
    params={
        "warehouse_pool": Param(
            "wh_small",
            # demo.sh setup does not create wh_xlarge, so a run that asks for it is rejected.
            enum=["wh_small", "wh_large", "wh_xlarge"],
            description="Warehouse capacity for this run",
        ),
    },
    tags=["aip-117"],
) as regional_sync:
    # dag.param() needs the Dag, so it is set here and not in the default_args passed to DAG().
    regional_sync.default_args["pool"] = regional_sync.param("warehouse_pool")
    for region in REGIONS:
        with TaskGroup(region):
            for table in ("orders", "customers", "events"):
                BashOperator(task_id=f"load_{table}", bash_command="sleep 30")

# 2. Keep backfills from starving daily runs.
with DAG(
    "aip117_daily_load",
    schedule="@daily",
    start_date=datetime.datetime(2026, 10, 1),
    catchup=False,
    default_args={"pool": by_run_type(backfill="backfill_pool", default="etl_pool")},
    tags=["aip-117"],
):
    for i in range(4):
        BashOperator(task_id=f"load_{i}", bash_command="sleep 15")

# 3. Mapped tasks: every mapped task instance gets the run's value.
with DAG(
    "aip117_fan_out",
    schedule=None,
    start_date=START,
    params={"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_large"])},
    tags=["aip-117"],
) as fan_out:
    BashOperator.partial(task_id="fan", pool=fan_out.param("warehouse_pool")).expand(
        bash_command=["sleep 10", "sleep 11", "sleep 12"]
    )


# 4. An @dag function: its arguments are already params, and the bound goes on the argument.
@dag(schedule=None, start_date=START, tags=["aip-117"])
def aip117_decorated(warehouse_pool=Param("wh_small", enum=["wh_small", "wh_large"])):  # noqa: B008
    BashOperator(task_id="load", bash_command="sleep 10", pool=warehouse_pool)


aip117_decorated()

# 5. priority_weight goes through weight_rule. Under the default downstream rule, extract and
# transform add load's weight to their own, so they change with the param though they bind nothing.
with DAG(
    "aip117_priority",
    schedule=None,
    start_date=START,
    params={"priority": Param(1, type="integer", minimum=1, maximum=100, description="Priority of load")},
    tags=["aip-117"],
) as priority:
    extract = BashOperator(task_id="extract", bash_command="sleep 5")
    transform = BashOperator(task_id="transform", bash_command="sleep 5")
    load = BashOperator(task_id="load", bash_command="sleep 5", priority_weight=priority.param("priority"))
    extract >> transform >> load

# 6. A backfill that reprocesses an existing run checks it as the backfill run it becomes. A run
# triggered with wh_small would ask for 4 slots of that 2-slot pool, so the backfill skips it.
with DAG(
    "aip117_backfill_slots",
    schedule="@daily",
    start_date=datetime.datetime(2026, 10, 1),
    catchup=False,
    params={"warehouse_pool": Param("wh_large", enum=["wh_small", "wh_large"])},
    tags=["aip-117"],
) as backfill_slots:
    BashOperator(
        task_id="load",
        bash_command="sleep 5",
        pool=backfill_slots.param("warehouse_pool"),
        pool_slots=by_run_type(backfill=4, default=1),
    )
