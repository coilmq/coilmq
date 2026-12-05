"""Module to hold shared SQLAlchemy state.

These objects are set by the :func:`coilmq.store.sa.init_model` function.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import sqlalchemy
    import sqlalchemy.engine
    import sqlalchemy.orm

engine: sqlalchemy.engine.Engine | None = None
"""The SQLAlchemy engine."""

Session: sqlalchemy.orm.scoped_session | None = None
"""The SQLAlchemy Session or Session-like callable."""

metadata: sqlalchemy.MetaData | None = None
"""The SQLAlchemy metadata instance bound to the engine."""
