from __future__ import annotations

import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

import pytest

from coilmq.protocol import STOMP11
from coilmq.util import frames
from coilmq.util.frames import ErrorFrame, Frame

if TYPE_CHECKING:
    from coilmq.engine import StompEngine
    from tests.mock import MockConnection


@pytest.fixture
def protocol() -> type[STOMP11]:
    """Returns the :func:`engine` fixture's ``protocol`` argument."""
    return STOMP11


class TestSTOMP11:
    def test_heartbeat_from_server(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.process_frame(
            Frame(
                frames.CONNECT,
                headers={"heart-beat": "0,100", "accept-version": "1.1"},
            )
        )
        time.sleep(0.401)
        assert abs(connection.heartbeat_count - 5) < 1

    def test_no_heartbeat_from_client(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        # Narrow the type of `engine.protocol` to `STOMP11` so the type checker won't
        # flag the `receive_heartbeat_interval` access with `missing-attribute`.  This is
        # necessary because it's not possible to pass arguments to the protocol
        # constructor; see #64.
        assert isinstance(engine.protocol, STOMP11)
        engine.protocol.receive_heartbeat_interval = timedelta(milliseconds=50)
        connection._last_data = datetime.now()
        engine.process_frame(
            Frame(
                frames.CONNECT,
                headers={"heart-beat": "50,50", "accept-version": "1.1"},
            )
        )
        assert engine.connected
        assert isinstance(engine.protocol, STOMP11)
        assert engine.protocol.timer.is_running
        time.sleep(0.101)
        assert not engine.connected

    def test_no_heartbeat(self, engine: StompEngine) -> None:
        engine.process_frame(
            Frame(
                frames.CONNECT,
                headers={"heart-beat": "0,0", "accept-version": "1.1"},
            )
        )
        assert engine.connected
        assert isinstance(engine.protocol, STOMP11)
        assert not engine.protocol.timer.is_running

    def test_malformed_heartbeat(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.process_frame(
            Frame(
                frames.CONNECT,
                headers={"heart-beat": "1.0,100", "accept-version": "1.1"},
            ),
        )
        assert connection.frames[-1].cmd == frames.ERROR
        assert connection.frames[-1].headers["message"] == "Malformed 'heart-beat'"

    def test_protocol_version_common_exists(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.process_frame(
            Frame(
                frames.CONNECT, headers={"heart-beat": "0,0", "accept-version": "1.1"}
            )
        )
        assert connection.frames[-1].cmd == frames.CONNECTED
        assert "version" in connection.frames[-1].headers

    def test_nack_valid_frame(self, engine: StompEngine) -> None:
        engine.connected = True
        engine.process_frame(
            Frame(frames.NACK, headers={"message-id": "1", "subscription": "foo"})
        )

    def test_nack_invalid_frame(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.connected = True

        engine.process_frame(Frame(frames.NACK, headers={"subscription": "foo"}))
        assert isinstance(connection.frames[-1], ErrorFrame)
        engine.process_frame(Frame(frames.NACK, headers={"message-id": "1"}))
        assert isinstance(connection.frames[-1], ErrorFrame)

    def test_rejects_multiple_connect(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.process_frame(Frame(frames.CONNECT, headers={"accept-version": "1.1"}))
        assert engine.connected
        assert connection.frames[0].cmd == frames.CONNECTED
        engine.process_frame(Frame(frames.CONNECT, headers={"accept-version": "1.1"}))
        assert connection.frames[1].cmd == frames.ERROR
        assert connection.frames[1].headers["message"] == "Already connected"

    def test_rejects_multiple_stomp(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.process_frame(Frame(frames.STOMP, headers={"accept-version": "1.1"}))
        assert engine.connected
        assert connection.frames[0].cmd == frames.CONNECTED
        engine.process_frame(Frame(frames.STOMP, headers={"accept-version": "1.1"}))
        assert connection.frames[1].cmd == frames.ERROR
        assert connection.frames[1].headers["message"] == "Already connected"
