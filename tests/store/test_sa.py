"""Test SQLAlchemy storage."""

from __future__ import annotations

import datetime
from typing import TYPE_CHECKING, Generator

import pytest
from sqlalchemy import create_engine

from coilmq.store.sa import SAQueue, init_model, meta, model
from coilmq.util import frames
from coilmq.util.frames import Frame
from tests.store import BaseQueueTests

if TYPE_CHECKING:
    from coilmq.store import QueueStore

__authors__ = ['"Hans Lellelid" <hans@xmpl.org>']
__copyright__ = "Copyright 2009 Hans Lellelid"
__license__ = """Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License."""


pytestmark = pytest.mark.xdist_group(name="sqlalchemy")


@pytest.fixture
def store() -> Generator[SAQueue, None, None]:
    engine = create_engine("sqlite:///:memory:", echo=True)
    init_model(engine)
    store = SAQueue()
    try:
        yield store
    finally:
        store.close()


class TestSAQueue(BaseQueueTests):
    def test_dequeue_order(self, store: QueueStore) -> None:
        """Test the order that frames are returned by dequeue() method."""
        dest = "/queue/foo"

        frame1 = Frame(
            frames.MESSAGE, headers={"message-id": "id-1"}, body=b"message-1"
        )
        store.enqueue(dest, frame1)

        frame2 = Frame(
            frames.MESSAGE, headers={"message-id": "id-2"}, body=b"message-2"
        )
        store.enqueue(dest, frame2)

        frame3 = Frame(
            frames.MESSAGE, headers={"message-id": "id-3"}, body=b"message-3"
        )
        store.enqueue(dest, frame3)

        assert store.has_frames(dest)
        assert store.size(dest) == 3

        # Perform some updates to change the expected order.

        sess = meta.Session()
        sess.execute(
            model.frames_table
            .update()
            .where(model.frames_table.c.message_id == "id-1")
            .values(queued=datetime.datetime(2010, 1, 1))
        )
        sess.execute(
            model.frames_table
            .update()
            .where(model.frames_table.c.message_id == "id-2")
            .values(queued=datetime.datetime(2009, 1, 1))
        )
        sess.execute(
            model.frames_table
            .update()
            .where(model.frames_table.c.message_id == "id-3")
            .values(queued=datetime.datetime(2004, 1, 1))
        )
        sess.commit()

        rframe1 = store.dequeue(dest)
        assert frame3 == rframe1

        rframe2 = store.dequeue(dest)
        assert frame2 == rframe2

        rframe3 = store.dequeue(dest)
        assert frame1 == rframe3

        assert store.has_frames(dest) == False
        assert store.size(dest) == 0
