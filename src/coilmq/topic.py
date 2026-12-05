"""Non-durable topic support functionality.

This code is inspired by the design of the Ruby stompserver project, by
Patrick Hurley and Lionel Bouton.  See http://stompserver.rubyforge.org/
"""

from __future__ import annotations

import logging
import uuid
from copy import deepcopy
from typing import TYPE_CHECKING

import wrapt

from coilmq.subscription import SubscriptionManager
from coilmq.util import frames

if TYPE_CHECKING:
    from coilmq.server import StompConnection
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


class TopicManager:
    """Class that manages distribution of messages to topic subscribers.

    :var _subscriptions: A dict of registered topics, keyed by destination.
    :vartype _subscriptions: dict[str, set[coilmq.server.StompConnection]]
    """

    def __init__(self) -> None:
        self.log = logging.getLogger(f"{__name__}.{self.__class__.__name__}")
        self._subscriptions = SubscriptionManager()

    @wrapt.synchronized
    def close(self) -> None:
        """Close the topic manager."""
        # Currently, this is simply here for API conformity with
        # coilmq.queue.QueueManager.
        self.log.info("Shutting down topic manager.")

    @wrapt.synchronized
    def subscribe(
        self,
        connection: StompConnection,
        destination: str,
        id: str | None = None,
    ) -> None:
        """Subscribes a connection to the specified topic destination.

        :param connection: The client connection to subscribe.
        :param destination: The name of the topic.
        :param id: Subscription identifier.

        """
        self.log.debug("Subscribing %s to %s", connection, destination)
        self._subscriptions.subscribe(connection, destination, id=id)

    @wrapt.synchronized
    def unsubscribe(
        self,
        connection: StompConnection,
        destination: str,
        id: str | None = None,
    ) -> None:
        """Unsubscribes a connection from the specified topic destination.

        :param connection: The client connection to unsubscribe.
        :param destination: The name of the topic.
        :param id: Subscription identifier.

        """
        self.log.debug("Unsubscribing %s from %s", connection, destination)
        self._subscriptions.unsubscribe(connection, destination, id=id)

    @wrapt.synchronized
    def disconnect(self, connection: StompConnection) -> None:
        """Removes a subscriber connection.

        :param connection: The client connection to disconnect.

        """
        self.log.debug("Disconnecting %s", connection)
        self._subscriptions.disconnect(connection)

    @wrapt.synchronized
    def send(self, message: Frame) -> None:
        """Sends a frame to all connections subscribed to its destination.

        The frame will be modified to set command to ``MESSAGE`` and add a
        ``message-id`` header.

        :param message: The frame to send.

        """
        dest = message.headers.get("destination")
        if not dest:
            raise ValueError(f"Cannot send frame with no destination: {message}")

        message.cmd = frames.MESSAGE

        message.headers.setdefault("message-id", str(uuid.uuid4()))

        bad_subscribers = set()
        for subscriber in self._subscriptions.subscribers(dest):
            frame = deepcopy(message)
            if subscriber.id is not None:
                frame.headers["subscription"] = subscriber.id
            try:
                subscriber.connection.send_frame(frame)
            except:  # noqa: E722
                self.log.exception(
                    "Error delivering message to subscriber %s; client will be disconnected.",
                    subscriber,
                )
                # We queue for deletion so we are not modifying the topics dict
                # while iterating over it.
                bad_subscribers.add(subscriber)

        for s in bad_subscribers:
            self.unsubscribe(s.connection, dest, id=s.id)
