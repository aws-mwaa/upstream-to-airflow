#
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
Stop SQLite from reusing trigger ids.

Revision ID: 76c7ebbe3b3a
Revises: feb8b1e719ee
Create Date: 2026-12-05 10:00:00.000000

"""

from __future__ import annotations

from alembic import op

from airflow.migrations.utils import disable_sqlite_fkeys

revision = "76c7ebbe3b3a"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def _rebuild_trigger_table(*, autoincrement: bool) -> None:
    if op.get_bind().dialect.name != "sqlite":
        return
    with disable_sqlite_fkeys(op):
        with op.batch_alter_table(
            "trigger", recreate="always", table_kwargs={"sqlite_autoincrement": autoincrement}
        ):
            pass


def upgrade():
    """Rebuild the SQLite trigger table with AUTOINCREMENT, so a deleted trigger's id is not given out again."""
    _rebuild_trigger_table(autoincrement=True)


def downgrade():
    """Rebuild the SQLite trigger table without AUTOINCREMENT."""
    _rebuild_trigger_table(autoincrement=False)
