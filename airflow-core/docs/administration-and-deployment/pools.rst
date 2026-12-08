 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _concepts:pool:

Pools
=====

Some systems can get overwhelmed when too many processes hit them at the same time. Airflow pools can be used to
**limit the execution parallelism** on arbitrary sets of tasks. The list of pools is managed in the UI
(``Menu -> Admin -> Pools``) by giving the pools a name and assigning it a number of worker slots. There you can also decide whether the pool should include :doc:`deferred tasks </authoring-and-scheduling/deferring>` in its calculation of occupied slots.

Tasks can then be associated with one of the existing pools by using the ``pool`` parameter when creating tasks:

.. code-block:: python

    aggregate_db_message_job = BashOperator(
        task_id="aggregate_db_message_job",
        execution_timeout=timedelta(hours=3),
        pool="ep_data_pipeline_db_msg_agg",
        bash_command=aggregate_db_message_job_cmd,
        dag=dag,
    )
    aggregate_db_message_job.set_upstream(wait_for_empty_queue)


Tasks will be scheduled as usual while the slots fill up. The number of slots occupied by a task can be configured by
``pool_slots`` (see section below). Once capacity is reached, runnable tasks stay in the ``scheduled`` state.
As slots free up, they get queued based on the :ref:`concepts:priority-weight` of the task and its
descendants.

A pool with ``-1`` slots is unlimited, and a pool with ``0`` slots keeps its tasks in the ``scheduled`` state.

Note that if tasks are not given a pool (or ``pool=None``), they are assigned to a default pool ``default_pool``, which is
initialized with 128 slots and can be modified through the UI or CLI (but cannot be removed).

Using multiple pool slots
-------------------------

Airflow tasks will each occupy a single pool slot by default, but they can be configured to occupy more with the ``pool_slots`` argument if required.
This is particularly useful when several tasks that belong to the same pool don't carry the same "computational weight".

For instance, consider a pool with 2 slots, ``Pool(pool='maintenance', slots=2)``, and the following tasks:

.. code-block:: python

    BashOperator(
        task_id="heavy_task",
        bash_command="bash backup_data.sh",
        pool_slots=2,
        pool="maintenance",
    )

    BashOperator(
        task_id="light_task1",
        bash_command="bash check_files.sh",
        pool_slots=1,
        pool="maintenance",
    )

    BashOperator(
        task_id="light_task2",
        bash_command="bash remove_files.sh",
        pool_slots=1,
        pool="maintenance",
    )

Since the heavy task is configured to use 2 pool slots, it depletes the pool when running. Therefore, any of the light tasks must queue and wait
for the heavy task to complete before they are executed. Here, in terms of resource usage, the heavy task is equivalent to two light tasks running concurrently.

This implementation can prevent overwhelming system resources, which (in this example) could occur when a heavy and a light task are running concurrently.
On the other hand, both light tasks can run concurrently since they only occupy one pool slot each, while the heavy task would have to wait for two pool
slots to become available before getting executed.

.. _concepts:pool-per-run:

Choosing a pool per run
-----------------------

``pool`` and ``pool_slots`` can be bound to a Dag param or to the run type, so that each run picks its pool:

.. code-block:: python

    with DAG(
        "regional_sync",
        params={"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_large"])},
    ) as dag:
        LoadOperator(task_id="load", pool=dag.param("warehouse_pool"))
        MergeOperator(task_id="merge", pool=by_run_type(backfill="backfill_pool", default="etl_pool"))

See :ref:`concepts:params-scheduling-fields` for what the param needs and how the value is applied.

A run created by a request (the UI, the REST API, the CLI, ``TriggerDagRunOperator``, a backfill or an asset
materialization) is rejected when a bound value, the default included, names a pool that does not exist or belongs
to another team, or asks for more ``pool_slots`` than the pool has. The REST API returns 400, or 422 for a backfill,
and no run is created. Scheduled and asset-triggered runs are not checked: their task instances wait, as with a
literal pool that does not exist. ``dag.test()`` and ``airflow tasks test`` do not wait for pool slots, so they skip
this check; the param's bound still applies.

An existing run that a backfill reprocesses gets the same check, with the backfill's run type and the conf the run
will have. A run that fails it is skipped and listed in the backfill with the reason ``invalid for backfill``; the
other runs of the backfill go ahead.

In a team's bundle, a bound value of ``default_pool`` becomes the team's default pool, as a literal does.
