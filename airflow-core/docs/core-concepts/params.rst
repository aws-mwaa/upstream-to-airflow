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

.. _concepts:params:

Params
======

Params enable you to provide runtime configuration to tasks. You can configure default Params in your Dag
code and supply additional Params, or overwrite Param values, at runtime when you trigger a Dag.
:class:`~airflow.sdk.definitions.param.Param` values are validated with JSON Schema. For scheduled Dag runs,
default :class:`~airflow.sdk.definitions.param.Param` values are used.

Also defined Params are used to render a nice UI when triggering manually.
When you trigger a Dag manually, you can modify its Params before the Dag run starts.
If the user-supplied values don't pass validation, Airflow shows a warning instead of creating the Dag run.

Dag-level Params
----------------

To add Params to a :class:`~airflow.sdk.DAG`, initialize it with the ``params`` kwarg.
Use a dictionary that maps Param names to either a :class:`~airflow.sdk.definitions.param.Param` or an object indicating the parameter's default value.

.. code-block::
   :emphasize-lines: 7-10

    from airflow.sdk import DAG, task, Param, get_current_context
    import logging

    with DAG(
        "the_dag",
        params={
            "x": Param(5, type="integer", minimum=3),
            "my_int_param": 6
        },
    ) as dag:

        @task.python
        def example_task():
            ctx = get_current_context()
            logger = logging.getLogger("airflow.task")

            # This will print the default value, 6:
            logger.info(ctx["dag"].params["my_int_param"])

            # This will print the manually-provided value, 42:
            logger.info(ctx["params"]["my_int_param"])

            # This will print the default value, 5, since it wasn't provided manually:
            logger.info(ctx["params"]["x"])

        example_task()

    if __name__ == "__main__":
        dag.test(
            run_conf={"my_int_param": 42}
        )

.. note::

   Dag-level parameters are the default values passed on to tasks. These should not be confused with values manually
   provided through the UI form or CLI, which exist solely within the context of a :class:`~airflow.models.dagrun.DagRun`
   and a :class:`~airflow.models.taskinstance.TaskInstance`. This distinction is crucial for TaskFlow Dags, which may
   include logic within the ``with DAG(...) as dag:`` block. In such cases, users might try to access the manually-provided
   parameter values using the ``dag`` object, but this will only ever contain the default values. To ensure that the
   manually-provided values are accessed, use a template variable such as ``params`` or ``ti`` within your task.

Task-level Params
-----------------

You can also add Params to individual tasks.

.. code-block::

    def print_my_int_param(params):
      print(params.my_int_param)

    PythonOperator(
        task_id="print_my_int_param",
        params={"my_int_param": 10},
        python_callable=print_my_int_param,
    )

Task-level params take precedence over Dag-level params, and user-supplied params (when triggering the Dag)
take precedence over task-level params.

Referencing Params in a Task
----------------------------

Params can be referenced in :ref:`templated strings <templates-ref>` under ``params``. For example:

.. code-block::
   :emphasize-lines: 4

    PythonOperator(
        task_id="from_template",
        op_args=[
            "{{ params.my_int_param + 10 }}",
        ],
        python_callable=(
            lambda my_int_param: print(my_int_param)
        ),
    )

Even though Params can use a variety of types, the default behavior of templates is to provide your task with a string.
You can change this by setting ``render_template_as_native_obj=True`` while initializing the :class:`~airflow.sdk.DAG`.

.. code-block::
   :emphasize-lines: 4

    with DAG(
        "the_dag",
        params={"my_int_param": Param(5, type="integer", minimum=3)},
        render_template_as_native_obj=True
    ):


This way, the :class:`~airflow.sdk.definitions.param.Param`'s type is respected when it's provided to your task:

.. code-block::

    # prints <class 'str'> by default
    # prints <class 'int'> if render_template_as_native_obj=True
    PythonOperator(
        task_id="template_type",
        op_args=[
            "{{ params.my_int_param }}",
        ],
        python_callable=(
            lambda my_int_param: print(type(my_int_param))
        ),
    )

Because ``render_template_as_native_obj=True`` uses Jinja's native rendering, values that look like
Python literals can also be converted. For example, a string value of ``"42"`` may be rendered as the
integer ``42``. Leave native rendering disabled, use a callable template field, or quote the value
explicitly when the task must receive a string.

Another way to access your param is via a task's ``context`` kwarg.

.. code-block::
   :emphasize-lines: 1,2

    def print_my_int_param(**context):
        print(context["params"]["my_int_param"])

    PythonOperator(
        task_id="print_my_int_param",
        python_callable=print_my_int_param,
        params={"my_int_param": 12345},
    )

JSON Schema Validation
----------------------

:class:`~airflow.sdk.definitions.param.Param` makes use of `JSON Schema <https://json-schema.org/>`_, so you can use the full JSON Schema specifications mentioned at https://json-schema.org/draft/2020-12/json-schema-validation.html to define ``Param`` objects.

.. code-block::

    with DAG(
        "my_dag",
        params={
            # an int with a default value
            "my_int_param": Param(10, type="integer", minimum=0, maximum=20),

            # a required param which can be of multiple types
            # a param must have a default value
            "multi_type_param": Param(5, type=["null", "number", "string"]),

            # an enum param, must be one of three values
            "enum_param": Param("foo", enum=["foo", "bar", 42]),

            # a param which uses json-schema formatting
            "email": Param(
                default="example@example.com",
                type="string",
                format="idn-email",
                minLength=5,
                maxLength=255,
            ),
        },
    ):

.. note::
    If ``schedule`` is defined for a Dag, params with defaults must be valid. This is validated during Dag parsing.
    If ``schedule=None`` then params are not validated during Dag parsing but before triggering a Dag.
    This is useful in cases where the Dag author does not want to provide defaults but wants to force users provide valid parameters
    at time of trigger.

.. note::
    As of now, for security reasons, one can not use :class:`~airflow.sdk.definitions.param.Param` objects derived out of custom classes. We are
    planning to have a registration system for custom :class:`~airflow.sdk.definitions.param.Param` classes, just like we've for Operator ExtraLinks.

Use Params to Provide a Trigger UI Form
---------------------------------------

.. versionadded:: 2.6.0

:class:`~airflow.sdk.DAG` level params are used to render a user friendly trigger form.
This form is provided when a user clicks on the "Trigger Dag" button.

The Trigger UI Form is rendered based on the pre-defined Dag Params. If the Dag has no params defined, the trigger form is skipped.
The form elements can be defined with the :class:`~airflow.sdk.definitions.param.Param` class and attributes define how a form field is displayed.

The following features are supported in the Trigger UI Form:

- Direct scalar values (boolean, int, string, lists, dicts) from top-level Dag params are auto-boxed into :class:`~airflow.sdk.definitions.param.Param` objects.
  From the native Python data type the ``type`` attribute is auto detected. So these simple types render to a corresponding field type.
  The name of the parameter is used as label and no further validation is made, all values are treated as optional.
- If you use the :class:`~airflow.sdk.definitions.param.Param` class as definition of the parameter value, the following attributes can be added:

  - The :class:`~airflow.sdk.definitions.param.Param` attribute ``title`` is used to render the form field label of the entry box.
    If no ``title`` is defined the parameter name/key is used instead.
  - The :class:`~airflow.sdk.definitions.param.Param` attribute ``description`` is rendered below an entry field as help text in gray color.
    If you want to provide special formatting or links you need to use the Param attribute
    ``description_md``. See tutorial Dag :ref:`Params UI example Dag <params-ui-tutorial>` for an example.
  - The :class:`~airflow.sdk.definitions.param.Param` attribute ``type`` influences how a field is rendered. The following types are supported:

      .. list-table::
        :header-rows: 1

        * - Param type
          - Form element type
          - Additional supported attributes
          - Example

        * - ``string``
          - Generates a single-line text box or a text area to edit text.
          - * ``minLength``: Minimum text length
            * ``maxLength``: Maximum text length
            * | ``format="date"``: Generate a date-picker
              | with calendar pop-up
            * | ``format="date-time"``: Generate a date and
              | time-picker with calendar pop-up. Values should be
              | RFC 3339 strings with a timezone offset, e.g.
              | ``2024-01-01T00:00:00+00:00``. Other ISO 8601
              | date-times are deprecated. Only the Task SDK
              | warns about them, when it validates the value in
              | Dag parsing or at task start. The API server and
              | the scheduler accept them without a warning.
              | Anything else is rejected.
            * ``format="time"``: Generate a time-picker
            * | ``format="duration"``: Generate a duration
              | input field accepting ISO 8601 duration
              | strings (e.g. ``P1D``, ``PT15M``, ``PT2H``)
            * ``format="multiline"``: Generate a multi-line textarea
            * | ``enum=["a", "b", "c"]``: Generates a
              | drop-down select list for scalar values.
              | If the choices come from an external config file,
              | read that file while the Dag is parsed and pass the
              | resulting list to ``enum``; the trigger form reads
              | the serialized Dag Params and does not call dynamic
              | choice providers when the form opens.
              | As of JSON validation, a value must be
              | selected or the field must be marked as
              | optional explicit. See also details inside
              | the  `JSON Schema Description for Enum <https://json-schema.org/understanding-json-schema/reference/generic.html#enumerated-values>`_.
            * | ``values_display={"a": "Alpha", "b": "Beta"}``:
              | For select drop-downs generated via
              | ``enum`` you can add the attribute
              | ``values_display`` with a dict and map data
              | values to display labels.
            * | ``examples=["One", "Two", "Three"]``: If you
              | want to present proposals for values
              | (not restricting the user to a fixed ``enum``
              | as above) you can make use of ``examples``
              | which is a list of items.

            | Also see
            | `further JSON Schema string type validation options <https://json-schema.org/understanding-json-schema/reference/string.html>`_
            | which are checked before Dag trigger in the backend.
          - ``Param("default", type="string", maxLength=10)``

            ``Param(f"{datetime.date.today()}", type="string", format="date")``

        * - ``number`` or

            ``integer``
          - | Generates a field which restricts adding
            | numeric values only. The HTML browser
            | typically also adds a spinner on the
            | right side to increase or decrease the
            | value. ``integer`` only permits int
            | numbers, ``number`` allows also
            | fractional values.
          - * ``minimum``: Minimum number value
            * ``maximum``: Maximum number value

            | Also see
            | `further JSON Schema numeric type validation options <https://json-schema.org/understanding-json-schema/reference/numeric.html>`_
            | which are checked before Dag trigger in the backend.
          - ``Param(42, type="integer", minimum=14, multipleOf=7)``

        * - ``boolean``
          - | Generates a toggle button to be used
            | as ``True`` or ``False``.
          - none.
          - ``Param(True, type="boolean")``

        * - ``array``
          - | Generates a HTML multi line text field,
            | every line edited will be made into a
            | string array as value.
          - * | If you add the attribute ``examples``
              | with a list, a multi-value select option
              | will be generated instead of a free text field.
            * | ``values_display={"a": "Alpha", "b": "Beta"}``:
              | For multi-value selects ``examples`` you can add
              | the attribute ``values_display`` with a dict and
              | map data values to display labels.
            * | If you add the attribute ``items`` with a
              | dictionary that contains a field ``type``
              | with a value other than "string", a JSON entry
              | field will be generated for more array types and
              | additional type validation as described in
              | `JSON Schema Array Items <https://json-schema.org/understanding-json-schema/reference/array.html#items>`_.
          - ``Param(["a", "b", "c"], type="array")``

            ``Param(["two", "three"], type="array", examples=["one", "two", "three", "four", "five"])``

            ``Param(["one@example.com", "two@example.com"], type="array", items={"type": "string", "format": "idn-email"})``

        * - ``object``
          - | Generates a JSON entry field with
            | text validation.
          - * | The HTML form does only validate the syntax of the
              | JSON input. In order to validate the content for
              | specific structures take a look to the
              | `JSON Schema Object details <https://json-schema.org/understanding-json-schema/reference/object.html>`_.
            * | ``enum=[{"name": "dev"}, {"name": "prod"}]``:
              | Generates a drop-down select list of objects;
              | the selected object is passed as-is.
            * | ``values_display={json.dumps({"name": "dev"}): "Development"}``:
              | Labels for object choices are keyed by the
              | JSON text of the object. Spacing and key
              | order do not matter, so ``json.dumps()`` of
              | the enum entry is the easiest way to write
              | the key.
          - ``Param({"key": "value"}, type=["object", "null"])``

            ``Param({"name": "dev"}, type="object", enum=[{"name": "dev"}, {"name": "prod"}])``

        * - ``null``
          - | Specifies that no content is expected.
            | Standalone this does not make much sense
            | but it is useful for type combinations
            | like ``type=["null", "string"]`` as the
            | type attribute also accepts a list of
            | types.

            | Per default if you specify a type, a
            | field will be made required with
            | input - because of JSON validation.
            | If you want to have a field value being
            | added optional only, you must allow
            | the null type in the JSON schema
            | validation.
          -
          - ``Param(None, type=["null", "string"])``

        * - Multiple non-null types

            e.g. ``["string", "object"]``,
            ``["integer", "string"]``
          - | Generates a plain multi-line textarea.
            | The stored value type is resolved at
            | input time: the input is first parsed as
            | JSON; if the parsed type matches one of
            | the declared schema types it is stored as
            | that type, otherwise the raw string is
            | stored. This means:
            |
            | * ``"nightly"`` → always stored as a string
            |   (JSON parse fails).
            | * ``"45"`` with ``["string", "object"]`` →
            |   stored as the string ``"45"`` (number is
            |   not in the schema).
            | * ``"45"`` with ``["integer", "string"]`` →
            |   stored as the integer ``45`` (number
            |   matches ``"integer"``).
            | * ``'{"key": "val"}'`` with
            |   ``["string", "object"]`` → stored as an
            |   object.

            .. note::

               If the schema also defines ``enum`` or
               ``examples``, the normal dropdown or
               multi-select widget is used instead of
               the textarea, because the set of valid
               values is already constrained.
          - none.
          - ``Param("nightly", type=["string", "object"])``

            ``Param(5, type=["integer", "string"])``

- If a form field is left empty, it is passed as ``None`` value to the params dict.
- Form fields are rendered in the order of definition of ``params`` in the Dag.
- If you want to add sections to the Form, add the attribute ``section`` to each field. The text will be used as section label.
  Fields w/o ``section`` will be rendered in the default area.
  Additional sections will be collapsed per default.
- If you want to have params not being displayed, use the ``const`` attribute. These Params will be submitted but hidden in the Form.
  The ``const`` value must match the default value to pass `JSON Schema validation <https://json-schema.org/understanding-json-schema/reference/generic.html#constant-values>`_.
- On the bottom of the form the generated JSON configuration can be expanded.
  If you want to change values manually, the JSON configuration can be adjusted. Changes in the JSON will be reflected in the form fields.
- Fields can be required or optional. Typed fields are required by default to ensure they pass JSON schema validation. To make typed fields optional, you must allow the "null" type.

.. note::
    If the field is required the default value must be valid according to the schema as well. If the Dag is defined with
    ``schedule=None`` the parameter value validation is made at time of trigger.

For examples, please take a look at the two example dags provided: :ref:`Params trigger example Dag <params-trigger-ui>` and :ref:`Params UI example Dag <params-ui-tutorial>`.

.. _params-trigger-ui:
.. exampleinclude:: /../src/airflow/example_dags/example_params_trigger_ui.py
    :language: python
    :start-after: [START params_trigger]
    :end-before: [END params_trigger]


.. _params-ui-tutorial:
.. exampleinclude:: /../src/airflow/example_dags/example_params_ui_tutorial.py
    :language: python
    :start-after: [START section_1]
    :end-before: [END section_1]

.. exampleinclude:: /../src/airflow/example_dags/example_params_ui_tutorial.py
    :language: python
    :start-after: [START section_2]
    :end-before: [END section_2]

.. exampleinclude:: /../src/airflow/example_dags/example_params_ui_tutorial.py
    :language: python
    :start-after: [START section_3]
    :end-before: [END section_3]

The Params UI Tutorial is rendered in 4 sections with the most common examples. The first section shows the basic usage without
``Param`` class.

.. image:: ../img/ui-dark/trigger-dag-tutorial-form-1.png

The second section shows how to use the ``Param`` class to define more attributes.

.. image:: ../img/ui-dark/trigger-dag-tutorial-form-2.png

The third section shows how to model selection lists and drop-downs.

.. image:: ../img/ui-dark/trigger-dag-tutorial-form-3.png

Finally the fourth section shows advanced form elements.

.. image:: ../img/ui-dark/trigger-dag-tutorial-form-4.png

.. versionchanged:: 3.0.0
    By default custom HTML is not allowed to prevent injection of scripts or other malicious HTML code. The previous field named
    ``description_html`` is now superseded with the attribute ``description_md``. ``description_html`` is not supported anymore.
    Custom form elements using the attribute ``custom_html_form`` was deprecated in version 2.8.0 and support was removed in 3.0.0.

.. _concepts:params-scheduling-fields:

Params that set where and how tasks run
---------------------------------------

A task's ``pool``, ``pool_slots``, ``priority_weight`` and ``queue`` can be bound to a Dag param with
``dag.param()``, or to the run type with ``airflow.sdk.by_run_type()``. Whoever triggers a run then picks
among the values the Dag author listed, and backfills can get their own values without anyone passing one.

.. code-block:: python

    from airflow.sdk import DAG, Param, by_run_type

    with DAG(
        "regional_sync",
        params={"warehouse_pool": Param("wh_small", enum=["wh_small", "wh_large"])},
    ) as dag:
        dag.default_args["pool"] = dag.param("warehouse_pool")  # tasks created after this line
        load = LoadOperator(task_id="load")
        merge = MergeOperator(task_id="merge", pool=by_run_type(backfill="backfill_pool", default="etl_pool"))

In a ``@dag`` function the arguments are already param references, so the bound goes on the argument:

.. code-block:: python

    @dag(schedule="@daily")
    def nightly_sync(warehouse_pool=Param("wh_small", enum=["wh_small", "wh_large"])):
        LoadOperator(task_id="load", pool=warehouse_pool)

Bindings work in task arguments, ``@task(...)``, ``.partial()``, TaskGroup ``default_args`` and Dag
``default_args``. ``dag.param()`` needs the Dag object, so set it in ``dag.default_args`` inside the ``with``
block instead of the ``default_args`` passed to ``DAG(...)``; ``by_run_type()`` works in both. A binding cannot
be passed to ``.expand()`` or ``.expand_kwargs()``.

The Dag processor rejects a Dag whose binding has no bound or no default:

- the param of a bound ``pool`` or ``queue`` needs a top-level ``enum`` or ``const`` of strings;
- the param of a bound ``pool_slots`` or ``priority_weight`` needs a top-level ``enum`` of integers, or type
  ``integer`` with ``minimum`` and ``maximum``;
- the param needs a default that fits its schema and the field: it is the value of scheduled runs and of runs without
  conf;
- ``by_run_type()`` takes the run types ``backfill``, ``scheduled``, ``manual``, ``operator_triggered``,
  ``asset_triggered`` and ``asset_materialization``, and needs ``default=``;
- a Dag that binds ``priority_weight`` cannot use a custom weight strategy on any task;
- every queue of a bound ``queue`` must route to the same coordinator as the default queue under
  ``[sdk] queue_to_coordinator``.

While the Dag is parsed, reading ``task.pool`` gives the default, so cluster policies and Dag code see a plain
value.

In a task run by a worker, a bound ``queue`` reads as the task instance's queue. A bound ``pool``, ``pool_slots``
and ``priority_weight`` read as the param's default or ``by_run_type()``'s ``default``, whatever the run's conf or
run type, and never as a binding object. The run's values of those three are stored on the task instance, where
the scheduler uses them and the UI and REST API show them; task code cannot read them. ``dag.test()`` runs tasks
without this step, so there a bound ``queue`` also reads as the default.

These fields are not templated, and ``dag.param()`` on them differs from ``{{ params.x }}`` or ``dag.param()`` on a
templated field:

- The scheduler writes the value into the task instance whenever it writes the task instance's fields: at creation,
  mapped expansion, clear and retry. The task instance API and the UI show the value the task instance got.
- The value comes from the run's Dag-level params after its conf is merged and validated. A task-level
  ``params={...}`` does not change it, and with ``[core] dag_run_conf_overrides_params = False`` every run gets the
  defaults.
- The value is resolved against the Dag version the task instance is written from. When a newer version narrows the
  bound and a task instance of an older run is cleared onto it, a conf value outside the new bound gives the task
  instance that version's default, and an audit log event ``bound value fallback`` records the field, the param, the
  value used and the reason. A templated field still renders the conf value.
- A bound ``priority_weight`` is the task's declared weight, and its ``weight_rule`` applies as usual.

The two REST API endpoints that return a single task instance (by task ID, and by task ID and map index) return
``bound_fields``: one entry for each field the task binds, and for each field whose binding a cluster policy
replaced, with ``field``, ``source``, ``param`` and ``resolved_value``. The API server works it out when the task
instance is read: it resolves the binding against the run's conf, the run's type and the task instance's Dag
version, then compares the result with the value stored on the task instance. Nothing extra is stored, and reading
writes no audit log event. List, batch, clear and patch responses, and other endpoints that embed a task instance,
do not work it out and return ``bound_fields`` as ``null``; get the task instance on its own to see where a value
came from.
``source`` is one of:

- ``param``: the value is what the Dag param gives this run, either the conf value or the param's default.
  ``param`` names the param.
- ``run_type``: the value is what ``by_run_type()`` gives this run's type, or its ``default``.
- ``fallback``: the run's conf value is outside the param's bound in the task instance's Dag version, so that
  version's default was used. The ``bound value fallback`` audit log event has the details.
- ``cluster_policy``: a ``task_policy`` or ``dag_policy`` replaced the binding with a literal while the Dag was
  parsed.
- ``changed``: the stored value differs from what the binding gives now. Either ``task_instance_mutation_hook``
  changed it, or it was written under an earlier Dag version (unfinished task instances that move to a new version
  of a bundle without versions keep their values). The two cases cannot be told apart.

``resolved_value`` is what the binding gives now. For ``priority_weight`` it is the weight after the task's weight
rule, which is what the task instance stores; for a ``priority_weight`` that a cluster policy fixed on a task with
a custom weight strategy it is the stored weight, because the API server cannot compute a custom strategy. From
the two single task instance endpoints the list is empty for a task without bindings and when the task instance's
Dag version cannot be loaded.

The trigger form shows a bound param like any other, with a note of what it sets, such as "Sets ``pool`` for 18
tasks". The task and task instance pages show which fields are bound and to what. Under each bound value, the task
instance page also notes where the value of the latest try came from, such as "From param warehouse_pool" or
"Fixed by cluster policy"; the mapped task instance page shows the note of the first mapped task instance. A run
whose bound value names a pool that cannot be used is rejected; see :ref:`concepts:pool-per-run`.

Disabling Runtime Param Modification
------------------------------------

The ability to update params while triggering a Dag depends on the flag ``core.dag_run_conf_overrides_params``.
Setting this config to ``False`` will effectively turn your default params into constants.
