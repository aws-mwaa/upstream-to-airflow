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

from airflow.sdk import (
    DAG,
    BaseOperator,
    Param,
    TaskGroup,
    WeightRule,
    by_run_type,
    dag as dag_decorator,
    task,
)
from airflow.sdk.definitions.lookup import LOOKUP_FIELDS, apply_policy_writes
from airflow.sdk.definitions.param import DagParam
from airflow.task.priority_strategy import (
    _AbsolutePriorityWeightStrategy,
    _DownstreamPriorityWeightStrategy,
)

from tests_common.test_utils.config import conf_vars

PARAM_LOOKUP = {"sources": [{"kind": "param", "name": "warehouse_pool"}]}


def pool_params() -> dict[str, Param]:
    # A new Param each time: dag.param(name, default) changes the Param it is given.
    return {"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_large"])}


class FanOperator(BaseOperator):
    template_fields = ("x",)

    def __init__(self, x=None, **kwargs):
        super().__init__(**kwargs)
        self.x = x


def _serialize_lookups(operator) -> dict:
    return {field: lookup.serialize() for field, lookup in operator.scheduling_lookups.items()}


class TestByRunType:
    def test_serializes_run_types_and_default(self):
        lookup = by_run_type(backfill="backfill_pool", asset_triggered="asset_pool", default="etl_pool")
        assert lookup.serialize() == {
            "sources": [
                {
                    "kind": "run_type",
                    "mapping": {"backfill": "backfill_pool", "asset_triggered": "asset_pool"},
                }
            ],
            "default": "etl_pool",
        }

    def test_unknown_run_type_rejected(self):
        with pytest.raises(ValueError, match="unknown run types \\['nightly'\\]"):
            by_run_type(nightly="p", default="etl_pool")

    def test_default_is_required(self):
        with pytest.raises(TypeError, match="default"):
            by_run_type(backfill="backfill_pool")

    def test_needs_a_run_type(self):
        with pytest.raises(ValueError, match="at least one run type"):
            by_run_type(default="etl_pool")

    @pytest.mark.parametrize(
        ("field", "lookup"),
        [
            pytest.param("pool_slots", by_run_type(backfill="many", default=1), id="value"),
            pytest.param("pool_slots", by_run_type(backfill=2, default=0), id="default-below-one-slot"),
            pytest.param("queue", by_run_type(backfill="slow", default=None), id="default"),
            pytest.param("priority_weight", by_run_type(manual=True, default=1), id="bool"),
        ],
    )
    def test_value_of_wrong_type_rejected(self, field, lookup):
        with pytest.raises(ValueError, match="which is not valid here"):
            BaseOperator(task_id="t", **{field: lookup})


class TestParseTimeValue:
    def test_dag_param_field_holds_param_default(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            op = BaseOperator(task_id="t", pool=dag.param("warehouse_pool"))
        dag.validate()
        assert op.pool == "wh_small"
        assert dag.params["warehouse_pool"] == "wh_small"
        assert _serialize_lookups(op) == {"pool": PARAM_LOOKUP}

    def test_by_run_type_field_holds_default(self):
        with DAG("d", schedule=None) as dag:
            op = BaseOperator(task_id="t", queue=by_run_type(backfill="slow", default="fast"))
        dag.validate()
        assert op.queue == "fast"

    def test_task_created_before_it_joins_the_dag(self):
        dag = DAG("d", schedule=None, params=pool_params())
        op = BaseOperator(task_id="t", pool=dag.param("warehouse_pool"))
        assert op.pool == "wh_small"
        dag.add_task(op)
        dag.validate()
        assert op.pool == "wh_small"

    def test_assigned_after_the_task_was_created(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            op = BaseOperator(task_id="t")
            op.pool = dag.param("warehouse_pool")
        dag.validate()
        assert op.pool == "wh_small"
        assert _serialize_lookups(op) == {"pool": PARAM_LOOKUP}

    @pytest.mark.parametrize("mapped", [False, True], ids=["task", "mapped-task"])
    @pytest.mark.parametrize("from_default_args", [False, True], ids=["argument", "default-args"])
    def test_literal_assigned_after_binding_replaces_it(self, mapped, from_default_args):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            binding = {} if from_default_args else {"pool": dag.param("warehouse_pool")}
            if from_default_args:
                dag.default_args["pool"] = dag.param("warehouse_pool")
            if mapped:
                op = FanOperator.partial(task_id="t", **binding).expand(x=[1, 2])
            else:
                op = BaseOperator(task_id="t", **binding)
            op.pool = "literal_pool"
        dag.validate()
        assert op.pool == "literal_pool"
        assert op.scheduling_lookups == {}

    def test_dag_default_args_set_inside_with_block(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            before = BaseOperator(task_id="before")
            dag.default_args["pool"] = dag.param("warehouse_pool")
            after = BaseOperator(task_id="after")
        dag.validate()
        assert before.pool == "default_pool"
        assert before.scheduling_lookups == {}
        assert after.pool == "wh_small"
        assert _serialize_lookups(after) == {"pool": PARAM_LOOKUP}
        assert dag.default_args["pool"] == "wh_small"

    def test_task_group_default_args(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            with TaskGroup("given", default_args={"pool": dag.param("warehouse_pool")}) as given:
                in_given = BaseOperator(task_id="t")
            with TaskGroup("mutated") as mutated:
                before = BaseOperator(task_id="before")
                mutated.default_args["priority_weight"] = by_run_type(manual=9, default=2)
                after = BaseOperator(task_id="after")
        assert given.default_args["pool"].current_dag is dag
        dag.validate()
        assert given.default_args["pool"] == "wh_small"
        assert in_given.pool == "wh_small"
        assert _serialize_lookups(in_given) == {"pool": PARAM_LOOKUP}
        assert before.scheduling_lookups == {}
        assert after.priority_weight == 2
        assert set(after.scheduling_lookups) == {"priority_weight"}
        assert mutated.default_args["priority_weight"] == 2

    def test_decorated_task(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:

            @task(pool=dag.param("warehouse_pool"))
            def work():
                pass

            work()
        dag.validate()
        assert dag.get_task("work").pool == "wh_small"
        assert _serialize_lookups(dag.get_task("work")) == {"pool": PARAM_LOOKUP}

    def test_decorated_task_default_args(self):
        with DAG("d", schedule=None) as dag:

            @task(default_args={"pool": by_run_type(backfill="bf", default="etl")})
            def work():
                pass

            work()
        dag.validate()
        assert dag.get_task("work").pool == "etl"
        assert set(dag.get_task("work").scheduling_lookups) == {"pool"}

    def test_dag_default_args_at_construction(self):
        with DAG("d", schedule=None, default_args={"pool": by_run_type(backfill="bf", default="etl")}) as dag:
            op = BaseOperator(task_id="t")
        dag.validate()
        assert op.pool == "etl"
        assert set(op.scheduling_lookups) == {"pool"}
        assert dag.default_args["pool"] == "etl"

    def test_templated_field_keeps_dag_param(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            op = FanOperator(task_id="t", x=dag.param("warehouse_pool"))
        dag.validate()
        assert isinstance(op.x, DagParam)
        assert op.scheduling_lookups == {}


class TestDagDecorator:
    def test_bound_on_the_argument(self):
        @dag_decorator
        def regional_sync(warehouse_pool=Param(default="wh_small", enum=["wh_small", "wh_large"])):  # noqa: B008
            BaseOperator(task_id="load", pool=warehouse_pool)

        dag = regional_sync()
        dag.validate()
        assert dag.get_task("load").pool == "wh_small"
        assert dag.params["warehouse_pool"] == "wh_small"
        assert _serialize_lookups(dag.get_task("load")) == {"pool": PARAM_LOOKUP}

    def test_plain_default_with_bound_in_params(self):
        @dag_decorator(schedule=None, params=pool_params())
        def regional_sync(warehouse_pool="wh_large"):
            BaseOperator(task_id="load", pool=warehouse_pool)

        dag = regional_sync()
        dag.validate()
        # The function's default replaces the one in params.
        assert dag.get_task("load").pool == "wh_large"
        assert dag.params["warehouse_pool"] == "wh_large"
        assert _serialize_lookups(dag.get_task("load")) == {"pool": PARAM_LOOKUP}

    @pytest.mark.parametrize(
        ("argument", "match"),
        [
            pytest.param("wh_small", "must be bounded by a top-level enum or const", id="plain-default"),
            pytest.param(Param(enum=["wh_small", "wh_large"]), "has no default", id="bound-without-default"),
        ],
    )
    def test_rejected(self, argument, match):
        @dag_decorator(schedule=None)
        def regional_sync(warehouse_pool=argument):
            BaseOperator(task_id="load", pool=warehouse_pool)

        dag = regional_sync()
        with pytest.raises(ValueError, match=match):
            dag.validate()


class TestPartial:
    def test_partial_holds_plain_value_and_lookup(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            fan = FanOperator.partial(
                task_id="fan",
                pool=dag.param("warehouse_pool"),
                pool_slots=by_run_type(backfill=2, default=1),
            ).expand(x=[1, 2, 3])
        dag.validate()
        assert fan.pool == "wh_small"
        assert fan.partial_kwargs["pool"] == "wh_small"
        assert fan.partial_kwargs["pool_slots"] == 1
        assert set(fan.scheduling_lookups) == {"pool", "pool_slots"}
        assert fan.scheduling_lookups["pool"].serialize() == PARAM_LOOKUP

    def test_partial_takes_dag_default_args(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            dag.default_args["pool"] = dag.param("warehouse_pool")
            fan = FanOperator.partial(task_id="fan").expand(x=[1, 2, 3])
        dag.validate()
        assert fan.pool == "wh_small"
        assert _serialize_lookups(fan) == {"pool": PARAM_LOOKUP}

    def test_decorated_task_expand(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:

            @task(pool=dag.param("warehouse_pool"))
            def work(x):
                pass

            work.expand(x=[1, 2, 3])
        dag.validate()
        assert dag.get_task("work").partial_kwargs["pool"] == "wh_small"
        assert _serialize_lookups(dag.get_task("work")) == {"pool": PARAM_LOOKUP}

    def test_unmapped_task_gets_plain_value(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            fan = FanOperator.partial(task_id="fan", pool=dag.param("warehouse_pool")).expand(x=[1, 2])
        dag.validate()
        assert fan.unmap({"x": 1}).pool == "wh_small"

    @pytest.mark.parametrize(
        "make_binding",
        [
            pytest.param(lambda dag: dag.param("warehouse_pool"), id="param"),
            pytest.param(lambda dag: by_run_type(backfill="bf", default="etl"), id="by-run-type"),
        ],
    )
    @pytest.mark.parametrize(
        "expand",
        [
            pytest.param(lambda partial, binding: partial.expand(x=[1], pool=[binding]), id="expand"),
            pytest.param(
                lambda partial, binding: partial.expand_kwargs([{"x": 1, "pool": binding}]),
                id="expand-kwargs",
            ),
        ],
    )
    def test_binding_given_to_expand_rejected(self, make_binding, expand):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            partial = FanOperator.partial(task_id="fan")
            with pytest.raises(ValueError, match="FanOperator cannot map 'pool' over dag.param\\(\\)"):
                expand(partial, make_binding(dag))


class TestDagParamDefault:
    def test_default_inside_enum_accepted(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            op = BaseOperator(task_id="t", pool=dag.param("warehouse_pool", "wh_large"))
        dag.validate()
        assert op.pool == "wh_large"
        assert dag.params["warehouse_pool"] == "wh_large"

    def test_undeclared_param_rejected(self):
        with DAG("d", schedule=None) as dag:
            BaseOperator(task_id="t", pool=dag.param("free_text", "anything"))
        with pytest.raises(ValueError, match="must be bounded by a top-level enum or const of strings"):
            dag.validate()

    def test_default_replaced_by_a_later_call_rejected(self):
        with DAG("d", schedule=None, params=pool_params()) as dag:
            BaseOperator(task_id="first", pool=dag.param("warehouse_pool", "wh_small"))
            BaseOperator(task_id="second", pool=dag.param("warehouse_pool", "wh_large"))
        with pytest.raises(ValueError, match="task 'first'.*default 'wh_small'.*is now 'wh_large'"):
            dag.validate()


class TestValidation:
    STRING_BOUND = "must be bounded by a top-level enum or const of strings"
    INT_BOUND = (
        "must be bounded by a top-level enum of integers, or by type 'integer' with minimum and maximum"
    )
    COMBINED = "anyOf, oneOf, allOf, not and nullable types are not accepted"

    @pytest.mark.parametrize(
        ("params", "field", "name", "match"),
        [
            pytest.param({}, "pool", "missing", "does not declare in params", id="missing-param"),
            pytest.param({"p": Param("a", type="string")}, "pool", "p", STRING_BOUND, id="unbounded"),
            pytest.param(
                {"p": Param("a", type="array", items={"enum": ["a", "b"]})},
                "pool",
                "p",
                STRING_BOUND,
                id="nested-enum",
            ),
            pytest.param(
                {"n": Param(2, type="integer", minimum=1)},
                "pool_slots",
                "n",
                INT_BOUND,
                id="half-bounded-int",
            ),
            pytest.param(
                {"n": Param(2, type="number", minimum=1, maximum=8)},
                "pool_slots",
                "n",
                INT_BOUND,
                id="range-of-numbers",
            ),
            pytest.param({"n": Param(2, const=2)}, "priority_weight", "n", INT_BOUND, id="int-const"),
            pytest.param(
                {"n": Param(2, type=["integer", "null"], minimum=1, maximum=8)},
                "priority_weight",
                "n",
                COMBINED,
                id="nullable-int",
            ),
            pytest.param(
                {"p": Param("a", enum=["a", "b"], type=["string", "null"])},
                "queue",
                "p",
                COMBINED,
                id="nullable-string",
            ),
            pytest.param(
                {"p": Param("a", anyOf=[{"enum": ["a"]}, {"enum": ["b"]}])},
                "pool",
                "p",
                COMBINED,
                id="any-of",
            ),
            pytest.param(
                {"p": Param("a", oneOf=[{"const": "a"}, {"const": "b"}])}, "pool", "p", COMBINED, id="one-of"
            ),
            pytest.param(
                {"p": Param("a", enum=["a", "b"], allOf=[{"type": "string"}])},
                "pool",
                "p",
                COMBINED,
                id="all-of",
            ),
            pytest.param(
                {"p": Param("a", schema={"enum": ["a", "b"], "not": {"const": "b"}})},
                "pool",
                "p",
                COMBINED,
                id="not",
            ),
            pytest.param(
                {"n": Param(1, type="integer", minimum=0, maximum=4)},
                "pool_slots",
                "n",
                "minimum is below 1",
                id="zero-slots-in-range",
            ),
            pytest.param(
                {"n": Param(1, enum=[0, 1])}, "pool_slots", "n", "choices \\[0\\]", id="zero-slots-in-enum"
            ),
            pytest.param({"n": Param(1, enum=[1, 2])}, "pool", "n", "choices \\[1, 2\\]", id="wrong-type"),
            pytest.param(
                {"p": Param("a", enum=["a", None])}, "queue", "p", "choices \\[None\\]", id="nullable-enum"
            ),
            pytest.param({"p": Param(enum=["a", "b"])}, "pool", "p", "has no default", id="no-default"),
            pytest.param(
                {"p": Param("c", enum=["a", "b"])},
                "pool",
                "p",
                "whose default 'c' fails the param's own schema",
                id="default-outside-enum",
            ),
            pytest.param(
                {"n": Param(9, type="integer", minimum=1, maximum=8)},
                "priority_weight",
                "n",
                "whose default 9 fails the param's own schema",
                id="default-outside-range",
            ),
            pytest.param(
                {"n": Param(5.0, type="integer", minimum=1, maximum=8)},
                "priority_weight",
                "n",
                "whose default 5.0 is not valid here",
                id="float-default-in-range",
            ),
        ],
    )
    def test_rejected(self, params, field, name, match):
        with DAG("d", schedule=None, params=params) as dag:
            BaseOperator(task_id="t", **{field: dag.param(name)})
        with pytest.raises(ValueError, match=match):
            dag.validate()

    @pytest.mark.parametrize(
        ("params", "field", "name", "expected"),
        [
            pytest.param(pool_params(), "pool", "warehouse_pool", "wh_small", id="enum"),
            pytest.param({"q": Param("gpu", const="gpu")}, "queue", "q", "gpu", id="const"),
            pytest.param({"n": Param(2, enum=[1, 2, 4])}, "pool_slots", "n", 2, id="int-enum"),
            pytest.param(
                {"n": Param(5, type="integer", minimum=1, maximum=100)},
                "priority_weight",
                "n",
                5,
                id="int-range",
            ),
        ],
    )
    def test_accepted(self, params, field, name, expected):
        with DAG("d", schedule=None, params=params) as dag:
            op = BaseOperator(task_id="t", **{field: dag.param(name)})
        dag.validate()
        assert getattr(op, field) == expected

    def test_dag_param_of_another_dag_rejected(self):
        other = DAG("other", schedule=None, params=pool_params())
        with DAG("d", schedule=None, params=pool_params()) as dag:
            BaseOperator(task_id="t", pool=other.param("warehouse_pool"))
        with pytest.raises(ValueError, match="of Dag 'other', but the task is in Dag 'd'"):
            dag.validate()


def _pass_to_operator():
    BaseOperator(task_id="t", retries=by_run_type(manual=1, default=0))


def _pass_to_subclass():
    FanOperator(task_id="t", x=by_run_type(manual="a", default="b"))


def _set_in_dag_default_args():
    with DAG("d", schedule=None, default_args={"retries": by_run_type(manual=1, default=0)}):
        BaseOperator(task_id="t")


def _set_in_task_group_default_args():
    with DAG("d", schedule=None):
        with TaskGroup("g", default_args={"retries": by_run_type(manual=1, default=0)}):
            BaseOperator(task_id="t")


def _nest_in_dict():
    BaseOperator(task_id="t", executor_config={"pod": by_run_type(manual="big", default="small")})


def _nest_in_list():
    FanOperator(task_id="t", x=[by_run_type(manual="a", default="b")])


def _pass_to_partial():
    with DAG("d", schedule=None):
        FanOperator.partial(task_id="t", retries=by_run_type(manual=1, default=0)).expand(x=[1, 2])


class RegionOperator(BaseOperator):
    def __init__(self, region=None, x=None, **kwargs):
        super().__init__(**kwargs)
        self.region = region
        self.x = x


def _set_in_task_group_default_args_of_partial():
    with DAG("d", schedule=None) as dag:
        with TaskGroup("g", default_args={"region": by_run_type(manual="eu", default="us")}):
            RegionOperator.partial(task_id="t").expand(x=[1, 2])
    dag.validate()


def _pass_to_task_decorator():
    @task(retries=by_run_type(manual=1, default=0))
    def work():
        pass


def _set_in_default_args_of_mapped_decorated_task():
    with DAG("d", schedule=None, default_args={"retries": by_run_type(manual=1, default=0)}):

        @task
        def work(x):
            pass

        work.expand(x=[1, 2])


class TestByRunTypeOnOtherFields:
    @pytest.mark.parametrize(
        ("build", "name"),
        [
            pytest.param(_pass_to_operator, "retries", id="operator-argument"),
            pytest.param(_pass_to_subclass, "x", id="subclass-argument"),
            pytest.param(_nest_in_dict, "executor_config", id="nested-in-dict"),
            pytest.param(_nest_in_list, "x", id="nested-in-list"),
            pytest.param(_set_in_dag_default_args, "retries", id="dag-default-args"),
            pytest.param(_set_in_task_group_default_args, "retries", id="task-group-default-args"),
            pytest.param(_pass_to_partial, "retries", id="partial"),
            pytest.param(
                _set_in_task_group_default_args_of_partial, "region", id="task-group-default-args-partial"
            ),
            pytest.param(_pass_to_task_decorator, "retries", id="task-decorator"),
            pytest.param(
                _set_in_default_args_of_mapped_decorated_task, "retries", id="mapped-task-decorator"
            ),
        ],
    )
    def test_rejected(self, build, name):
        with pytest.raises(ValueError, match=f"passes by_run_type\\(\\) as {name!r}, but it only sets pool"):
            build()


class CustomWeightStrategy:
    def get_weight(self, ti):
        return 1


class TestWeightRule:
    @pytest.mark.parametrize(
        "weight_rule",
        [
            pytest.param("my_company.CustomWeightStrategy", id="import-path"),
            pytest.param(CustomWeightStrategy(), id="instance"),
        ],
    )
    def test_custom_strategy_with_bound_priority_weight_rejected(self, weight_rule):
        with DAG("d", schedule=None) as dag:
            BaseOperator(task_id="bound", priority_weight=by_run_type(backfill=1, default=5))
            BaseOperator(task_id="custom", weight_rule=weight_rule)
        with pytest.raises(
            ValueError,
            match="Task 'bound' binds priority_weight, but task 'custom' uses the custom weight strategy",
        ):
            dag.validate()

    @pytest.mark.parametrize(
        ("field", "weight_rule"),
        [
            pytest.param("priority_weight", WeightRule.UPSTREAM, id="enum"),
            pytest.param("priority_weight", "absolute", id="string"),
            pytest.param(
                "priority_weight",
                "airflow.task.priority_strategy._DownstreamPriorityWeightStrategy",
                id="builtin-import-path",
            ),
            pytest.param("priority_weight", _AbsolutePriorityWeightStrategy, id="builtin-class"),
            pytest.param("priority_weight", _DownstreamPriorityWeightStrategy, id="builtin-class-downstream"),
            pytest.param("pool_slots", "my_company.CustomWeightStrategy", id="custom-without-bound-weight"),
        ],
    )
    def test_accepted(self, field, weight_rule):
        with DAG("d", schedule=None) as dag:
            BaseOperator(task_id="bound", **{field: by_run_type(backfill=1, default=5)})
            BaseOperator(task_id="other", weight_rule=weight_rule)
        dag.validate()


QUEUE_ROUTES = json.dumps({"java": "jdk-17", "java_big": "jdk-17"})


def _queue_params() -> dict[str, Param]:
    return {
        "python_or_java": Param("default", enum=["default", "java"]),
        "java_only": Param("java", enum=["java", "java_big"]),
    }


def _bind_queue(make_queue):
    with DAG("d", schedule=None, params=_queue_params()) as dag:
        BaseOperator(task_id="t", queue=make_queue(dag))
    dag.validate()


class TestQueueRuntime:
    @pytest.mark.parametrize(
        "make_queue",
        [
            pytest.param(lambda dag: dag.param("python_or_java"), id="param"),
            pytest.param(lambda dag: by_run_type(backfill="java", default="default"), id="by-run-type"),
        ],
    )
    @conf_vars({("sdk", "queue_to_coordinator"): QUEUE_ROUTES})
    def test_mixed_runtimes_rejected(self, make_queue):
        with pytest.raises(
            ValueError,
            match=(
                "queues \\['java'\\] route to a different coordinator than the default 'default' "
                "under \\[sdk\\] queue_to_coordinator; bind only queues of the same coordinator"
            ),
        ):
            _bind_queue(make_queue)

    @pytest.mark.parametrize(
        ("routes", "make_queue"),
        [
            pytest.param(QUEUE_ROUTES, lambda dag: dag.param("java_only"), id="param-one-runtime"),
            pytest.param(
                QUEUE_ROUTES,
                lambda dag: by_run_type(backfill="java_big", default="java"),
                id="by-run-type-one-runtime",
            ),
            pytest.param(None, lambda dag: dag.param("python_or_java"), id="option-unset"),
        ],
    )
    def test_accepted(self, routes, make_queue):
        with conf_vars({("sdk", "queue_to_coordinator"): routes}):
            _bind_queue(make_queue)


def _make_bound_task(mapped, fields=tuple(LOOKUP_FIELDS)):
    with DAG("d", schedule=None, params=pool_params()) as dag:
        bindings = {
            "pool": dag.param("warehouse_pool"),
            "pool_slots": by_run_type(backfill=2, default=1),
            "priority_weight": by_run_type(backfill=1, default=5),
            "queue": by_run_type(backfill="slow", default="fast"),
        }
        kwargs = {field: bindings[field] for field in fields}
        if mapped:
            op = FanOperator.partial(task_id="t", **kwargs).expand(x=[1, 2])
        else:
            op = BaseOperator(task_id="t", **kwargs)
    dag.validate()
    return op


def _read_inside(op):
    with apply_policy_writes(op.dag):
        for field in LOOKUP_FIELDS:
            getattr(op, field)


def _assign_outside(op):
    op.pool = "wh_large"
    with apply_policy_writes(op.dag):
        pass


def _fail_in_policy(op):
    with apply_policy_writes(op.dag):
        op.pool = "wh_large"
        raise RuntimeError


def _assign_then_raise(op):
    with pytest.raises(RuntimeError):
        _fail_in_policy(op)


@pytest.mark.parametrize("mapped", [False, True], ids=["task", "mapped-task"])
class TestApplyPolicyWrites:
    @pytest.mark.parametrize(
        ("field", "value"),
        [
            pytest.param("pool", "wh_large", id="pool"),
            pytest.param("pool", "wh_small", id="pool-same-value"),
            pytest.param("pool_slots", 3, id="pool-slots"),
            pytest.param("priority_weight", 7, id="priority-weight"),
            pytest.param("queue", "slow", id="queue"),
        ],
    )
    def test_assignment_replaces_binding(self, mapped, field, value):
        op = _make_bound_task(mapped)
        with apply_policy_writes(op.dag):
            setattr(op, field, value)
        assert getattr(op, field) == value
        assert set(op.scheduling_lookups) == set(LOOKUP_FIELDS) - {field}
        assert op.policy_fixed_fields == [field]

    @pytest.mark.parametrize(
        "act",
        [
            pytest.param(_read_inside, id="read"),
            pytest.param(_assign_outside, id="assigned-outside"),
            pytest.param(_assign_then_raise, id="body-raises"),
        ],
    )
    def test_binding_kept(self, mapped, act):
        op = _make_bound_task(mapped)
        act(op)
        assert set(op.scheduling_lookups) == set(LOOKUP_FIELDS)
        assert op.policy_fixed_fields == ()

    def test_unbound_field_not_marked(self, mapped):
        op = _make_bound_task(mapped, fields=("pool",))
        with apply_policy_writes(op.dag):
            op.queue = "slow"
        assert op.queue == "slow"
        assert set(op.scheduling_lookups) == {"pool"}
        assert op.policy_fixed_fields == ()

    def test_fields_accumulate_per_task(self, mapped):
        first, second = _make_bound_task(mapped), _make_bound_task(mapped)
        with apply_policy_writes(first.dag):
            first.queue = "slow"
            second.pool = "wh_large"
        with apply_policy_writes(first.dag):
            first.pool = "wh_large"
        assert first.policy_fixed_fields == ["pool", "queue"]
        assert second.policy_fixed_fields == ["pool"]

    @pytest.mark.parametrize(
        "make_binding",
        [
            pytest.param(lambda op: op.dag.param("warehouse_pool"), id="dag-param"),
            pytest.param(lambda op: by_run_type(backfill="wh_large", default="wh_small"), id="by-run-type"),
        ],
    )
    def test_policy_assigning_a_binding_is_rejected(self, mapped, make_binding):
        op = _make_bound_task(mapped, fields=("queue",))
        with pytest.raises(ValueError, match="a policy can only set a plain value"):
            with apply_policy_writes(op.dag):
                op.pool = make_binding(op)


def test_task_created_inside_policy_keeps_its_binding():
    op = _make_bound_task(False, fields=("queue",))
    with apply_policy_writes(op.dag):
        created = BaseOperator(task_id="created", dag=op.dag, pool=op.dag.param("warehouse_pool"))
    assert set(created.scheduling_lookups) == {"pool"}
    assert created.policy_fixed_fields == ()


def _set_item(field, value):
    def write(op):
        op.partial_kwargs[field] = value

    return write


def _replace_dict(field, value):
    def write(op):
        op.partial_kwargs = {**op.partial_kwargs, field: value}

    return write


def _remove_item(field):
    def write(op):
        del op.partial_kwargs[field]

    return write


class TestApplyPolicyWritesToPartialKwargs:
    @pytest.mark.parametrize(
        ("write", "field", "expected"),
        [
            pytest.param(_set_item("pool", "wh_large"), "pool", "wh_large", id="item-pool"),
            pytest.param(_set_item("pool_slots", 3), "pool_slots", 3, id="item-pool-slots"),
            pytest.param(_set_item("priority_weight", 7), "priority_weight", 7, id="item-priority-weight"),
            pytest.param(_set_item("queue", "slow"), "queue", "slow", id="item-queue"),
            pytest.param(_replace_dict("pool", "wh_large"), "pool", "wh_large", id="replace-dict"),
            pytest.param(_remove_item("pool"), "pool", "default_pool", id="remove-item"),
        ],
    )
    def test_changed_value_replaces_binding(self, write, field, expected):
        op = _make_bound_task(True)
        with apply_policy_writes(op.dag):
            write(op)
        assert getattr(op, field) == expected
        assert set(op.scheduling_lookups) == set(LOOKUP_FIELDS) - {field}
        assert op.policy_fixed_fields == [field]

    @pytest.mark.parametrize(
        "write",
        [
            pytest.param(_set_item("pool", "wh_small"), id="item"),
            pytest.param(_replace_dict("pool", "wh_small"), id="replace-dict"),
        ],
    )
    def test_same_value_keeps_binding(self, write):
        op = _make_bound_task(True)
        with apply_policy_writes(op.dag):
            write(op)
        assert set(op.scheduling_lookups) == set(LOOKUP_FIELDS)
        assert op.policy_fixed_fields == ()

    @pytest.mark.parametrize(
        "make_binding",
        [
            pytest.param(lambda op: op.dag.param("warehouse_pool"), id="dag-param"),
            pytest.param(lambda op: by_run_type(backfill="wh_large", default="wh_small"), id="by-run-type"),
        ],
    )
    def test_binding_assigned_is_rejected(self, make_binding):
        op = _make_bound_task(True, fields=("queue",))
        with pytest.raises(ValueError, match="a policy can only set a plain value"):
            with apply_policy_writes(op.dag):
                op.partial_kwargs["pool"] = make_binding(op)
