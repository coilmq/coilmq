from __future__ import annotations

import socket
from typing import TYPE_CHECKING

import pytest

from coilmq.protocol import STOMP12
from coilmq.util import frames
from coilmq.util.frames import Frame

if TYPE_CHECKING:
    from coilmq.engine import StompEngine
    from tests.mock import MockConnection


@pytest.fixture
def protocol() -> type[STOMP12]:
    """Returns the :func:`engine` fixture's ``protocol`` argument."""
    return STOMP12


class TestSTOMP12:
    def test_host_valid(self, connection: MockConnection, engine: StompEngine) -> None:
        engine.process_frame(
            Frame(
                frames.CONNECT,
                {
                    "host": socket.getfqdn(),
                    "accept-version": "1.2",
                },
            )
        )
        assert connection.frames[-1].cmd == frames.CONNECTED

    def test_host_invalid(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.process_frame(
            Frame(
                frames.CONNECT,
                {
                    "host": "nothing.nowhere.com",
                    "accept-version": "1.2",
                },
            )
        )
        assert connection.frames[-1].cmd == frames.ERROR
        assert (
            connection.frames[-1].headers["message"]
            == "Virtual hosting is not supported or host is unknown"
        )

    def test_no_host_header(
        self, connection: MockConnection, engine: StompEngine
    ) -> None:
        engine.process_frame(
            Frame(
                frames.CONNECT,
                {"accept-version": "1.2"},
            )
        )
        assert connection.frames[-1].cmd == frames.ERROR
        assert connection.frames[-1].headers["message"] == '"host" header is required'
