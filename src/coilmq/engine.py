"""
Core STOMP server logic, abstracted from socket transport implementation.

While this is abstracted from the socket transport implementation, it does
operate on the assumption that there is an available connection to send response
frames.

We're also making some simplified assumptions here which may make this engine
impractical for [high-performance] use in specifically asynchronous frameworks.
More specifically, this class was not explicitly designed around async patterns,
meaning that it would likely be problematic to use with a framework like Twisted
if the underlying storage implementations were processor intensive (e.g. database
access).  For the default memory storage engines, this shouldn't be a problem.

This code is inspired by the design of the Ruby stompserver project, by
Patrick Hurley and Lionel Bouton.  See https://stompserver.rubyforge.org/
"""

from __future__ import annotations

import logging
from collections import defaultdict
from typing import TYPE_CHECKING

from coilmq.util.frames import ErrorFrame

if TYPE_CHECKING:
    from coilmq.auth import Authenticator
    from coilmq.protocol import AbstractSTOMP
    from coilmq.queue import QueueManager
    from coilmq.server import StompConnection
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


class StompEngine:
    """The engine provides the core business logic that we use to respond to STOMP protocol
    messages.

    This class is transport-agnostic; it exposes methods that expect STOMP frames and
    uses the attached connection to send frames to connected clients.

    :param connection: The STOMP connection backing this engine.
    :param authenticator: The object to use for authenticating new connections.
    :param queue_manager: The object to use for routing messages sent to ``/queue``
        destinations.
    :param topic_manager: The object to use for routing messages sent to ``/topic``
        destinations.
    :param protocol: The object to use to adapt a particular version of STOMP to
        CoilMQ's internal machinery.

    """

    def __init__(
        self,
        connection: StompConnection,
        authenticator: Authenticator | None,
        queue_manager: QueueManager,
        topic_manager: TopicManager,
        protocol: type[AbstractSTOMP],
    ) -> None:
        self.log = logging.getLogger(
            f"{self.__class__.__module__}.{self.__class__.__name__}"
        )
        self.connection = connection
        self.authenticator = authenticator
        self.queue_manager = queue_manager
        self.topic_manager = topic_manager
        self.connected = False
        self.transactions = defaultdict(list)

        self.protocol = protocol(self)

    def process_frame(self, frame: Frame) -> None:
        """Handle a message from a client.

        :param frame: The message from the client.

        """
        self.log.debug("Processing frame: %s", frame)
        try:
            self.protocol.process_frame(frame)
        except Exception as err:
            self.log.exception("Error processing STOMP frame")
            try:
                self.connection.send_frame(ErrorFrame(str(err), str(err).encode()))
            except Exception:  # pragma: no cover
                self.log.exception("Could not send error frame")

    def unbind(self) -> None:
        """Remove subscriptions and free resources associated with the connection."""
        self.connected = False
        self.queue_manager.disconnect(self.connection)
        self.topic_manager.disconnect(self.connection)
        self.protocol.close()
