"""Queue manager, queue implementation, and supporting classes.

This code is inspired by the design of the Ruby stompserver project, by
Patrick Hurley and Lionel Bouton.  See http://stompserver.rubyforge.org/
"""

from __future__ import annotations

import logging
import uuid
from collections import defaultdict
from typing import TYPE_CHECKING

import wrapt

from coilmq.scheduler import (
    FavorReliableSubscriberScheduler,
    QueuePriorityScheduler,
    RandomQueueScheduler,
    SubscriberPriorityScheduler,
)
from coilmq.subscription import Subscription, SubscriptionManager
from coilmq.util.frames import MESSAGE, Frame

if TYPE_CHECKING:
    from coilmq.server import StompConnection
    from coilmq.store import QueueStore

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


class QueueManager:
    """Class that manages distribution of messages to queue subscribers.

    :param store: The queue storage backend.
    :param subscriber_scheduler: The scheduler that chooses which subscriber to send
        messages to; if `None`, use
        `~coilmq.scheduler.FavorReliableSubscriberScheduler`.
    :param queue_scheduler: The scheduler that chooses which queue to select for sending
        backlogs for a single connection; if `None`, use
        `~coilmq.scheduler.RandomQueueScheduler`

    """

    store: QueueStore
    subscriber_scheduler: SubscriberPriorityScheduler
    queue_scheduler: QueuePriorityScheduler

    def __init__(
        self,
        store: QueueStore,
        subscriber_scheduler: SubscriberPriorityScheduler | None = None,
        queue_scheduler: QueuePriorityScheduler | None = None,
    ) -> None:
        self.log = logging.getLogger(f"{__name__}.{self.__class__.__name__}")

        # Use default schedulers, if they're not specified
        if subscriber_scheduler is None:
            subscriber_scheduler = FavorReliableSubscriberScheduler()

        if queue_scheduler is None:
            queue_scheduler = RandomQueueScheduler()

        self.store = store
        self.subscriber_scheduler = subscriber_scheduler
        self.queue_scheduler = queue_scheduler

        self._subscriptions = SubscriptionManager()
        self._transaction_frames = defaultdict(lambda: defaultdict(list))
        self._pending = {}

    @wrapt.synchronized
    def close(self) -> None:
        """Closes all resources/backends associated with this queue manager."""
        self.log.info("Shutting down queue manager.")
        if hasattr(self.store, "close"):
            self.store.close()

        if hasattr(self.subscriber_scheduler, "close"):
            self.subscriber_scheduler.close()

        if hasattr(self.queue_scheduler, "close"):
            self.queue_scheduler.close()

    @wrapt.synchronized
    def subscriber_count(self, destination: str | None = None) -> int:
        """Returns a count of the number of subscribers.

        If destination is specified then it only returns count of subscribers
        for that specific destination.

        :param destination: The name of the queue.

        :returns: The number of subscribers.

        """
        return self._subscriptions.subscriber_count(destination=destination)

    @wrapt.synchronized
    def subscribe(
        self,
        connection: StompConnection,
        destination: str,
        id: str | None = None,
    ) -> None:
        """Subscribes a connection to the specified destination (topic or queue).

        :param connection: The connection to subscribe.
        :param destination: The name of the queue.
        :param id: The subscription identifier.

        """
        self.log.debug("Subscribing %s to %s", connection, destination)
        subscription = self._subscriptions.subscribe(connection, destination, id=id)
        self._send_backlog(subscription, destination)

    @wrapt.synchronized
    def unsubscribe(
        self,
        connection: StompConnection,
        destination: str,
        id: str | None = None,
    ) -> None:
        """Unsubscribes a connection from a destination (topic or queue).

        :param connection: The client connection to unsubscribe.
        :param destination: The name of the queue.
        :param id: The subscription identifier.

        """
        self.log.debug("Unsubscribing %s from %s", connection, destination)
        self._subscriptions.unsubscribe(connection, destination, id=id)

    @wrapt.synchronized
    def disconnect(self, connection: StompConnection) -> None:
        """Removes a subscriber connection, ensuring that any pending commands get requeued.

        :param connection: The client connection to unsubscribe.

        """
        self.log.debug("Disconnecting %s", connection)
        for subscription, pending_frame in list(self._pending.items()):
            if subscription.connection == connection:
                self.store.requeue(
                    pending_frame.headers.get("destination"), pending_frame
                )
                del self._pending[subscription]
        self._subscriptions.disconnect(connection)

    @wrapt.synchronized
    def send(self, message: Frame) -> None:
        """Sends a ``MESSAGE`` frame to an eligible subscriber connection.

        Note that this method will modify the incoming message object to
        add a message-id header (if not present) and to change the command
        to ``MESSAGE`` (if it is not).

        :param message: The message frame.

        """
        dest = message.headers.get("destination")
        if not dest:
            raise ValueError(f"Cannot send frame with no destination: {message}")

        message.cmd = MESSAGE

        message.headers.setdefault("message-id", str(uuid.uuid4()))

        # Grab all subscribers for this destination that do not have pending
        # frames
        subscribers = [
            s for s in self._subscriptions.subscribers(dest) if s not in self._pending
        ]

        if not subscribers:
            self.log.debug(
                "No eligible subscribers; adding message %s to queue %s", message, dest
            )
            self.store.enqueue(dest, message)
        else:
            selected = self.subscriber_scheduler.choice(subscribers, message)
            self.log.debug("Delivering message %s to subscriber %s", message, selected)
            self._send_frame(selected, message)

    @wrapt.synchronized
    def ack(
        self,
        connection: StompConnection,
        frame: Frame,
        transaction: str | None = None,
        id: str | None = None,
    ) -> None:
        """Acknowledge receipt of a message.

        If ``transaction`` is not `None`, the frame being ack'd will be queued
        so that it can be requeued if the transaction is rolled back.

        :param connection: The connection that is acknowledging the frame.
        :param frame: The frame being acknowledged.
        :param transaction: The transaction identifier.
        :param id: The subscription identifier.

        """
        self.log.debug("ACK %s for %s", frame, connection)

        subscription = Subscription(connection=connection, id=id)
        pending_frame = self._pending.get(subscription, None)

        if pending_frame is not None:
            # Make sure that the frame being acknowledged matches
            # the expected frame
            message_id = frame.headers.get("message-id")
            if pending_frame.headers.get("message-id") != message_id:
                self.log.warning("Got a ACK for unexpected message-id: %s", message_id)
                self.store.requeue(pending_frame.destination, pending_frame)
                # (The pending frame will be removed further down)

            if transaction is not None:
                self._transaction_frames[subscription][transaction].append(
                    pending_frame
                )

            self._pending.pop(subscription)
            self._send_backlog(subscription)
        else:
            self.log.debug("No pending messages for %s", subscription)

    @wrapt.synchronized
    def resend_transaction_frames(
        self,
        connection: StompConnection,
        transaction: str,
    ) -> None:
        """Resend the messages that were ACK'd in specified transaction.

        This is called by the engine when there is an abort command.

        :param connection: The client connection that aborted the transaction.
        :param transaction: The transaction id (which was aborted).

        """
        for subscription, frames in self._transaction_frames.items():
            if subscription.connection == connection:
                for frame in frames[transaction]:
                    self.send(frame)

    @wrapt.synchronized
    def clear_transaction_frames(
        self,
        connection: StompConnection,
        transaction: str,
    ) -> None:
        """Clears out the queued ACK frames for specified transaction.

        This is called by the engine when there is a commit command.

        :param connection: The client connection that committed the transaction.
        :param transaction: The transaction id (which was committed).

        """
        for subscription, frames in self._transaction_frames.items():
            if subscription.connection == connection:
                try:
                    del frames[transaction]
                except KeyError:
                    # There may not have been any ACK frames for this transaction.
                    pass

    def _send_backlog(
        self,
        subscription: Subscription,
        destination: str | None = None,
    ) -> None:
        """Sends any queued-up messages for the (optionally) specified destination to subscription.

        If the destination is not provided, a destination is chosen using the
        :meth:`QueueManager.queue_scheduler` scheduler algorithm.

        (This method assumes it is being called from within a lock-guarded public
        method.)

        :param subscription: The client subscription.
        :param destination: The name of the queue.

        :raises Exception: if the underlying connection object raises an error,
            the message will be re-queued and the error will be re-raised.

        """
        if destination is None:
            # Find all destinations that have frames and that contain this subscription.
            eligible_subscriptions = {
                dest: s
                for (dest, s) in self._subscriptions.all_subscribers()
                if subscription in s and self.store.has_frames(dest)
            }
            destination = self.queue_scheduler.choice(
                eligible_subscriptions, subscription.connection
            )
            if destination is None:
                self.log.debug(
                    "No eligible queues (with frames) for subscriber %s", subscription
                )
                return

        self.log.debug(
            "Sending backlog to %s for destination %s", subscription, destination
        )
        if subscription.connection.reliable_subscriber:
            # only send one message (waiting for ack)
            frame = self.store.dequeue(destination)
            if frame:
                try:
                    self._send_frame(subscription, frame)
                except Exception:
                    self.log.exception("Error sending message %s (requeueing)", frame)
                    self.store.requeue(destination, frame)
                    raise
        else:
            for frame in self.store.frames(destination):
                try:
                    self._send_frame(subscription, frame)
                except Exception:
                    self.log.exception("Error sending message %s (requeueing)", frame)
                    self.store.requeue(destination, frame)
                    raise

    def _send_frame(self, subscription: Subscription, frame: Frame) -> None:
        """Sends a frame to a specific subscription.

        (This method assumes it is being called from within a lock-guarded public
        method.)

        :param subscription: The client subscription.
        :param frame: The frame to send.

        """
        assert subscription is not None
        assert frame is not None

        if frame.cmd == MESSAGE and subscription.id is not None:
            frame.headers["subscription"] = subscription.id

        self.log.debug("Delivering frame %s to subscription %s", frame, subscription)

        if subscription.connection.reliable_subscriber:
            if subscription in self._pending:
                raise RuntimeError("Connection already has a pending frame.")
            self.log.debug(
                "Tracking frame %s as pending for subscription %s", frame, subscription
            )
            self._pending[subscription] = frame

        subscription.connection.send_frame(frame)
