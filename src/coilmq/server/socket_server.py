"""The default/recommended SocketServer-based server implementation."""

from __future__ import annotations

import logging
import socket
import threading
from datetime import datetime
from itertools import chain
from socketserver import BaseRequestHandler, TCPServer, ThreadingMixIn
from typing import TYPE_CHECKING, Generator

from coilmq.engine import StompEngine
from coilmq.exception import AuthError, ProtocolError
from coilmq.protocol import protocol_class_from_first_frame
from coilmq.server import StompConnection
from coilmq.util.frames import ErrorFrame, FrameBuffer

if TYPE_CHECKING:
    from coilmq.auth import Authenticator
    from coilmq.queue import QueueManager
    from coilmq.topic import TopicManager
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


class StompRequestHandler(BaseRequestHandler, StompConnection):
    """Handle a connection from a single STOMP client."""

    server: StompServer  # ty: ignore[incompatible-mutable-override]
    """The server that delegated the connection to this handler."""

    request: socket.socket
    """The TCP socket connected to the client."""

    last_data: datetime
    """The time at which data was last read from the socket."""

    def setup(self) -> None:
        self.debug = False
        self.request.settimeout(self.server.timeout)
        self.log = logging.getLogger(f"{self.__module__}.{self.__class__.__name__}")
        self.buffer = FrameBuffer()
        self.last_data = datetime.min
        self.encoding: str | None = None

    def handle(self) -> None:
        iframes = self.iter_frames()

        # Determine the protocol version to use from the first frame.
        try:
            first = next(iframes)
        except StopIteration:
            self.log.debug("First frame did not arrive")
            return

        try:
            protocol_class = protocol_class_from_first_frame(first)
        except ProtocolError as err:
            self.log.debug("Failed to determine protocol from first frame")
            self.send_frame(ErrorFrame(err.args[0]))
            return

        # Instantiate the engine.
        engine = StompEngine(
            connection=self,
            authenticator=self.server.authenticator,
            queue_manager=self.server.queue_manager,
            topic_manager=self.server.topic_manager,
            protocol=protocol_class,
        )

        self.encoding = engine.protocol.encoding

        # Process frames forever, starting with the first frame acquired above.
        try:
            for frame in chain([first], iframes):
                engine.process_frame(frame)
        except AuthError:
            self.log.debug("Authentication error, discontinuing read loop.")
        except ProtocolError:
            self.log.debug("Protocol error, discontinuing read loop.")
        finally:
            engine.unbind()

    def iter_frames(self) -> Generator[Frame]:
        """Return a generator that yields frames.

        This generator runs until the server shuts down or the client disconnects.

        """
        while not self.server.shutdown_requested.is_set():
            try:
                data = self.request.recv(4096)
            except (socket.timeout, TimeoutError):
                continue

            if not data:
                break

            self.last_data = datetime.now()

            self.log.debug("RECV: %r", data)

            self.buffer.append(data)

            yield from self.buffer

    def send_frame(self, frame: Frame) -> None:
        """Sends a frame to connected socket client.

        :param frame: The frame to send.

        """
        packed = frame.pack(self.encoding)
        if self.debug:  # pragma: no cover
            self.log.debug("SEND: %r", packed)
        self.request.sendall(packed)

    def send_heartbeat(self) -> None:
        """Sends an EOL to connected socket client."""
        heartbeat = b"\n"
        if self.debug:  # pragma: no cover
            self.log.debug("SEND: %r", heartbeat)
        self.request.sendall(heartbeat)


class StompServer(TCPServer):
    """Handle connections from STOMP clients.

    :param server_address: The address and port on which to listen for incoming
        connections.
    :param queue_manager: The object to use for routing messages sent to ``/queue``
        destinations.
    :param topic_manager: The object to use for routing messages sent to ``/topic``
        destinations.
    :param authenticator: The object to use for authenticating new connections.
    :param timeout: The timeout for the underlying socket.

    """

    timeout: float  # ty: ignore[incompatible-mutable-override]
    """The underlying socket timeout in seconds."""

    shutdown_requested: threading.Event
    """Request handlers stop when this event is set."""

    # This causes the SO_REUSEADDR option to be set on the socket, allowing
    # server to rebind to the same address (w/o waiting for connections to
    # leave TIME_WAIT after unclean disconnect).
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        queue_manager: QueueManager,
        topic_manager: TopicManager,
        authenticator: Authenticator | None = None,
        timeout: float = 3.0,
    ) -> None:
        self.log = logging.getLogger(f"{self.__module__}.{self.__class__.__name__}")
        self.timeout = timeout
        self.authenticator = authenticator
        self.queue_manager = queue_manager
        self.topic_manager = topic_manager
        self.shutdown_requested = threading.Event()
        super().__init__(server_address, StompRequestHandler)

    def server_close(self) -> None:
        self.queue_manager.close()
        self.topic_manager.close()
        if self.authenticator:
            self.authenticator.close()
        super().server_close()

    def shutdown(self) -> None:
        self.shutdown_requested.set()
        super().shutdown()


class ThreadedStompServer(ThreadingMixIn, StompServer):
    pass
