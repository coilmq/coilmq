"""Tests for topic-related functionality."""

from __future__ import annotations

from datetime import datetime

import pytest

from coilmq.server import StompConnection
from coilmq.topic import TopicManager
from coilmq.util import frames
from coilmq.util.frames import Frame
from tests.mock import MockConnection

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


class TestTopicManager:
    """Test :class:`TopicManager`."""

    @pytest.mark.parametrize(
        ["id"],
        [
            (None,),
            ("0",),
        ],
    )
    def test_subscribe_with_id(self, id: str | None) -> None:
        """Test subscribing a connection to the topic."""
        tm = TopicManager()
        conn = MockConnection()

        dest = "/topic/dest"

        tm.subscribe(conn, dest, id=id)
        f = Frame(frames.MESSAGE, headers={"destination": dest}, body=b"Empty")
        tm.send(f)

        assert len(conn.frames) == 1
        subscription = conn.frames[0].headers.pop("subscription", None)
        assert subscription == id
        assert conn.frames[0] == f

    @pytest.mark.parametrize(
        ["id"],
        [
            (None,),
            ("0",),
        ],
    )
    def test_unsubscribe(self, id: str | None) -> None:
        """Test unsubscribing a connection from the queue."""
        tm = TopicManager()
        conn = MockConnection()

        dest = "/topic/dest"

        tm.subscribe(conn, dest, id=id)
        f = Frame(frames.MESSAGE, headers={"destination": dest}, body=b"Empty")
        tm.send(f)

        assert len(conn.frames) == 1
        subscription = conn.frames[0].headers.pop("subscription", None)
        assert subscription == id
        assert conn.frames[0] == f

        tm.unsubscribe(conn, dest, id=id)
        f = Frame(frames.MESSAGE, headers={"destination": dest}, body=b"Empty")
        tm.send(f)

        assert len(conn.frames) == 1

    def test_send_simple(self) -> None:
        """Test a basic send command."""
        tm = TopicManager()

        dest = "/topic/dest"

        f = Frame(frames.SEND, headers={"destination": dest}, body=b"Empty")
        tm.send(f)

        # Assert some side-effects
        assert "message-id" in f.headers
        assert f.cmd == frames.MESSAGE

    @pytest.mark.parametrize(
        ["rel_sub_id", "unrel_sub_id"],
        [
            (None, None),
            (None, "0"),
            ("0", None),
            ("0", "0"),
            ("1", "0"),
        ],
    )
    def test_send_subscriber_timeout(
        self, rel_sub_id: str | None, unrel_sub_id: str | None
    ) -> None:
        """Test a send command when one subscriber errs out."""
        tm = TopicManager()
        conn = MockConnection()

        class TimeoutConnection(StompConnection):
            reliable_subscriber = False

            @property
            def last_data(self) -> datetime:
                return datetime.min

            def send_frame(self, frame: Frame) -> None:
                raise TimeoutError("timed out")

            def send_heartbeat(self) -> None: ...

        dest = "/topic/dest"

        bad_client = TimeoutConnection()

        # Subscribe both a good client and a bad client.
        tm.subscribe(bad_client, dest, id=unrel_sub_id)
        tm.subscribe(conn, dest, id=rel_sub_id)

        f = Frame(frames.MESSAGE, headers={"destination": dest}, body=b"Empty")
        tm.send(f)

        # Make sure out good client got the message.
        assert len(conn.frames) == 1
        subscription = conn.frames[0].headers.pop("subscription", None)
        assert subscription == rel_sub_id
        assert conn.frames[0] == f

        # Make sure our bad client got disconnected
        # (This might be a bit too intimate.)
        connections = {s.connection for s in tm._subscriptions.subscribers(dest)}
        assert bad_client not in connections
