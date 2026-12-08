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
from __future__ import annotations

import json

import pytest

from airflow.exceptions import SerializationError
from airflow.sdk import DAG, BaseOperator, Param, by_run_type, task
from airflow.serialization.definitions.lookup import decode_lookup
from airflow.serialization.definitions.notset import NOTSET
from airflow.serialization.enums import Encoding
from airflow.serialization.serialized_objects import DagSerialization


def _make_dag(**kwargs) -> DAG:
    return DAG("d", schedule=None, params={"slots": Param(1, enum=[1, 4])}, **kwargs)


def test_round_trip():
    with _make_dag() as dag:
        BaseOperator(
            task_id="t",
            pool=by_run_type(backfill="bf", default="etl"),
            pool_slots=dag.param("slots"),
        )
    ser = DagSerialization.to_dict(dag)
    encoded = ser["dag"]["tasks"][0][Encoding.VAR]
    assert encoded["scheduling_lookups"] == {
        "pool": {"sources": [{"kind": "run_type", "mapping": {"backfill": "bf"}}], "default": "etl"},
        "pool_slots": {"sources": [{"kind": "param", "name": "slots"}]},
    }
    # The plain field holds the value a run without conf gets.
    assert encoded["pool"] == "etl"

    task = DagSerialization.from_dict(ser).task_dict["t"]
    assert task.pool == "etl"
    lookups = task.scheduling_lookups
    assert lookups["pool"].resolve("pool", params={}, run_type="backfill") == "bf"
    assert lookups["pool"].resolve("pool", params={}, run_type="manual") == "etl"
    assert lookups["pool_slots"].resolve("pool_slots", params={"slots": 4}, run_type="manual") == 4


def test_mapped_operator_round_trip():
    with _make_dag() as dag:
        BaseOperator.partial(task_id="t", pool_slots=dag.param("slots")).expand(doc=["a", "b"])
    ser = DagSerialization.to_dict(dag)
    encoded = ser["dag"]["tasks"][0][Encoding.VAR]
    assert encoded["scheduling_lookups"] == {"pool_slots": {"sources": [{"kind": "param", "name": "slots"}]}}

    task = DagSerialization.from_dict(ser).task_dict["t"]
    assert task.is_mapped
    assert task.pool_slots == 1
    assert (
        task.scheduling_lookups["pool_slots"].resolve("pool_slots", params={"slots": 4}, run_type="manual")
        == 4
    )


def test_dag_default_args_store_plain_values():
    with _make_dag(default_args={"queue": by_run_type(backfill="slow", default="fast")}) as dag:
        dag.default_args["pool_slots"] = dag.param("slots")
        BaseOperator(task_id="t")
    ser = DagSerialization.to_dict(dag)
    assert ser["dag"]["default_args"][Encoding.VAR] == {"pool_slots": 1, "queue": "fast"}
    json.dumps(ser)


def test_task_without_lookups_serializes_as_before():
    with _make_dag() as dag:
        BaseOperator(task_id="t", pool="p")
        BaseOperator.partial(task_id="mapped", pool="p").expand(doc=["a", "b"])
    for encoded in DagSerialization.to_dict(dag)["dag"]["tasks"]:
        assert "scheduling_lookups" not in encoded[Encoding.VAR]


# The SDK rejects these arguments when the task is created, so they are assigned afterwards.
def _assign_in_op_kwargs():
    with _make_dag() as dag:

        @task
        def work(region):
            pass

        work(region="us").operator.op_kwargs = {"region": by_run_type(backfill="eu", default="us")}
    return dag


def _assign_in_executor_config():
    with _make_dag() as dag:
        BaseOperator(task_id="t").executor_config = {"pod": by_run_type(backfill="big", default="small")}
    return dag


def _set_in_dag_default_args_no_task_takes():
    with _make_dag(default_args={"region": by_run_type(backfill="eu", default="us")}) as dag:
        BaseOperator(task_id="t")
    return dag


@pytest.mark.parametrize(
    ("build", "match"),
    [
        pytest.param(
            _assign_in_op_kwargs, "Task 'work' passes by_run_type\\(\\) in 'op_kwargs'", id="op-kwargs"
        ),
        pytest.param(
            _assign_in_executor_config,
            "by_run_type\\(backfill='big', default='small'\\) is used outside a task's pool",
            id="executor-config",
        ),
        pytest.param(
            _set_in_dag_default_args_no_task_takes,
            "by_run_type\\(backfill='eu', default='us'\\) is used outside a task's pool",
            id="dag-default-args",
        ),
    ],
)
def test_by_run_type_elsewhere_fails_serialization(build, match):
    dag = build()
    with pytest.raises(SerializationError, match=match):
        DagSerialization.to_dict(dag)


@pytest.mark.parametrize(
    ("data", "match"),
    [
        pytest.param(
            {"sources": [{"kind": "class", "name": "os.system"}]},
            "Unknown binding source kind 'class'",
            id="unknown-kind",
        ),
        pytest.param(
            {"sources": [{"kind": "param", "name": 3}]}, "Malformed 'param' binding source", id="param"
        ),
        pytest.param(
            {"sources": [{"kind": "run_type", "mapping": ["backfill"]}]},
            "Malformed 'run_type' binding source",
            id="run-type",
        ),
        pytest.param(
            {"sources": [{"kind": "param", "name": "x"}], "renames": {"default_pool": 3}},
            "Malformed binding renames",
            id="renames",
        ),
    ],
)
def test_decode_rejects_malformed_data(data, match):
    with pytest.raises(ValueError, match=match):
        decode_lookup(data)


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        pytest.param("pool_slots", True, NOTSET, id="bool-is-not-int"),
        pytest.param("pool_slots", 0, NOTSET, id="zero-slots"),
        pytest.param("pool", "", NOTSET, id="empty-pool"),
        pytest.param("priority_weight", 2**40, 2147483647, id="weight-clamped"),
        pytest.param("pool_slots", 4.0, 4, id="integral-float"),
        pytest.param("pool_slots", 4.5, NOTSET, id="fractional-float"),
    ],
)
def test_resolve_coerces_values(field, value, expected):
    lookup = decode_lookup({"sources": [{"kind": "param", "name": "x"}]})
    assert lookup.resolve(field, params={"x": value}, run_type="manual") == expected


@pytest.mark.parametrize(
    ("field", "params", "binding", "expected"),
    [
        pytest.param(
            "pool",
            {"p": Param("default_pool", enum=["default_pool", "wh_large"])},
            lambda dag: dag.param("p"),
            ["default_pool_team_a", "wh_large"],
            id="enum-then-default",
        ),
        pytest.param(
            "pool",
            {},
            lambda dag: by_run_type(backfill="wh_large", manual="default_pool", default="wh_large"),
            ["wh_large", "default_pool_team_a"],
            id="run-type-then-default",
        ),
        pytest.param(
            "pool",
            {"p": Param("wh_const", const="wh_const")},
            lambda dag: dag.param("p"),
            ["wh_const"],
            id="const",
        ),
        pytest.param(
            "pool_slots",
            {"p": Param(2, type="integer", minimum=1, maximum=8)},
            lambda dag: dag.param("p"),
            [2],
            id="integer-range-gives-only-default",
        ),
        pytest.param(
            "priority_weight",
            {"p": Param(1, enum=[2**40, 1])},
            lambda dag: dag.param("p"),
            [2147483647, 1],
            id="weight-clamped",
        ),
    ],
)
def test_get_possible_values(field, params, binding, expected):
    with DAG("d", schedule=None, params=params) as dag:
        task = BaseOperator(task_id="t", **{field: binding(dag)})
    dag.validate()
    if field == "pool":
        # As the Dag processor does for a Dag of a team.
        task.scheduling_lookups["pool"] = task.scheduling_lookups["pool"].rename_value(
            "default_pool", "default_pool_team_a"
        )
    serialized_dag = DagSerialization.from_dict(json.loads(json.dumps(DagSerialization.to_dict(dag))))

    lookup = serialized_dag.task_dict["t"].scheduling_lookups[field]
    assert lookup.get_possible_values(field, serialized_dag) == expected
