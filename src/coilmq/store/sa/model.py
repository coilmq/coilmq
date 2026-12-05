"""Definition of the data model required for SA storage backend."""

from __future__ import annotations

from sqlalchemy import BigInteger, Column, DateTime, PickleType, String, Table
from sqlalchemy.sql import func

from coilmq.store.sa import meta

__authors__ = ['"Hans Lellelid" <hans@xmpl.org>']
__copyright__ = "Copyright 2009 Hans Lellelid"
__license__ = """Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

  https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License."""

#: The :class:`sqlalchemy.Table` set by :func:`setup_tables`
frames_table: Table | None = None


def setup_tables(create: bool = True, drop: bool = False) -> None:
    """Binds the model classes to registered metadata and engine and (potentially)
    creates the db tables.

    This function expects that you have assigned `coilmq.store.sa.meta.engine` and
    `coilmq.store.sa.meta.metadata`.

    :param create: Whether to create the tables (if they do not exist).
    :param drop: Whether to drop the tables (if they exist).

    """
    global frames_table
    frames_table = Table(
        "frames",
        meta.metadata,
        Column("message_id", String(255), primary_key=True),
        Column("sequence", BigInteger, primary_key=False, autoincrement=True),
        Column("destination", String(255), index=True),
        Column("frame", PickleType),
        Column("queued", DateTime, default=func.now()),
    )

    if drop:
        meta.metadata.drop_all()

    if drop or create:
        meta.metadata.create_all()
