"""Queue storage module that uses SQLAlchemy to access queue information and frames in a database."""

from __future__ import annotations

from typing import TYPE_CHECKING

import sqlalchemy
from sqlalchemy import MetaData, engine_from_config
from sqlalchemy.orm import scoped_session, sessionmaker
from sqlalchemy.sql import distinct, func, select

from coilmq.config import CONFIG
from coilmq.store import QueueStore
from coilmq.store.sa import meta, model

if TYPE_CHECKING:
    from coilmq.util.frames import Frame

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


def make_sa() -> SAQueue:
    """Factory to creates a SQLAlchemy queue store, pulling config values from the CoilMQ configuration."""
    configuration = dict(CONFIG.items("coilmq"))
    engine = engine_from_config(configuration, "qstore.sqlalchemy.")
    init_model(engine)
    store = SAQueue()
    return store


def init_model(
    engine: sqlalchemy.engine.Engine, create: bool = True, drop: bool = False
) -> None:
    """Initializes the shared SQLAlchemy state in the :mod:`coilmq.store.sa.model` module.

    :param engine: The SQLAlchemy engine instance.
    :param create: Whether to create the tables (if they do not exist).
    :param drop: Whether to drop the tables (if they exist).

    """
    meta.engine = engine
    meta.metadata = MetaData(bind=meta.engine)
    meta.Session = scoped_session(sessionmaker(bind=meta.engine))
    model.setup_tables(create=create, drop=drop)


class SAQueue(QueueStore):
    """A QueueStore implementation that stores messages in a database and uses SQLAlchemy to interface
    with the database.

    Note that this implementation does not actually use the ORM capabilities of SQLAlchemy, but simply
    uses SQLAlchemy for the DB abstraction for SQL building and DDL (table creation).

    This :func:`coilmq.store.sa.model.setup_tables` function is used to actually define (& create) the
    database tables.  This class also depends on the :func:`init_model` method has been called to
    initialize the variables in :mod:`coilmq.store.sa.meta`.

    Finally, this class does not explicitly use shared data (db connections); a new Session is created
    in each method.  The actual implementation is handled using SQLAlchemy scoped sessions, which provide
    thread-local Session class-like callables. As a result of deferring that to the SA layer, we don't
    need to use synchronization locks to guard calls to the methods in this store implementation.
    """

    def enqueue(self, destination: str, frame: Frame) -> None:
        session = meta.Session()
        message_id = frame.headers.get("message-id")
        if not message_id:
            raise ValueError("Cannot queue a frame without message-id set.")
        ins = model.frames_table.insert().values(
            message_id=message_id, destination=destination, frame=frame
        )
        session.execute(ins)
        session.commit()

    def dequeue(self, destination: str) -> Frame | None:
        session = meta.Session()

        try:
            selstmt = select([
                model.frames_table.c.message_id,
                model.frames_table.c.frame,
            ])
            selstmt = selstmt.where(model.frames_table.c.destination == destination)
            selstmt = selstmt.order_by(
                model.frames_table.c.queued, model.frames_table.c.sequence
            )

            result = session.execute(selstmt)

            first = result.fetchone()
            if not first:
                return None

            delstmt = model.frames_table.delete().where(
                model.frames_table.c.message_id
                == first[model.frames_table.c.message_id]
            )
            session.execute(delstmt)

            frame = first[model.frames_table.c.frame]

        except:
            session.rollback()
            raise
        else:
            session.commit()
            return frame

    def has_frames(self, destination: str) -> bool:
        session = meta.Session()
        sel = select([model.frames_table.c.message_id]).where(
            model.frames_table.c.destination == destination
        )
        result = session.execute(sel)

        first = result.fetchone()
        return first is not None

    def size(self, destination: str) -> int:
        session = meta.Session()
        sel = select([func.count(model.frames_table.c.message_id)]).where(
            model.frames_table.c.destination == destination
        )
        result = session.execute(sel)
        first = result.fetchone()
        if not first:
            return 0
        else:
            return int(first[0])

    def destinations(self) -> set[str]:
        session = meta.Session()
        sel = select([distinct(model.frames_table.c.destination)])
        result = session.execute(sel)
        return {r[0] for r in result.fetchall()}

    def close(self) -> None:
        """Close databases and flush unsaved changes."""
        meta.Session.remove()
