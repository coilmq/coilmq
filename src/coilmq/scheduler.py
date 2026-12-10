"""Classes that provide delivery scheduler implementations.

The default implementation used by the system for determining which subscriber
(connection) should receive a message is simply a random choice but favoring
reliable subscribers.  Developers can write their own delivery schedulers, which
should implement the methods defined in :class:`QueuePriorityScheduler` if they would
like to customize the behavior.
"""

from __future__ import annotations

import abc
import random
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from coilmq.server import StompConnection
    from coilmq.subscription import Subscription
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


class SubscriberPriorityScheduler(abc.ABC):
    """Abstract base class for choosing which recipient (subscriber) should receive a message."""

    @abc.abstractmethod
    def choice(
        self,
        subscribers: list[Subscription],
        frame: Frame,
    ) -> Subscription | None:
        """Chooses which subscriber (from list) should receive specified message.

        :param subscribers: Collection of subscribed connections eligible to receive
            message.
        :param message: The message to be delivered.

        :returns: A selected subscriber from the list or None if no subscriber could be
            chosen (e.g. list is empty).

        """

    def close(self) -> None:  # ruff: ignore[empty-method-without-abstract-decorator]
        """Close the scheduler.

        The default implementation of this method does nothing.  Subclasses may override
        this method.

        """


class QueuePriorityScheduler(abc.ABC):
    """Abstract base class for objects that provide a way to prioritize the queues."""

    @abc.abstractmethod
    def choice(
        self,
        queues: dict[str, set[Subscription]],
        connection: StompConnection,
    ) -> str | None:
        """Choose which queue to select for messages to specified connection.

        :param queues: A :py:class:`dict` mapping queue name to queues (sets of frames)
            to which specified connection is subscribed.
        :param connection: The connection that is going to be delivered the frame(s).

        :returns: A selected queue destination (name) or None if queues :py:class:`dict`
            is empty.

        """

    def close(self) -> None:  # ruff: ignore[empty-method-without-abstract-decorator]
        """Close the scheduler.

        The default implementation of this method does nothing.  Subclasses may override
        this method.

        """


class RandomSubscriberScheduler(SubscriberPriorityScheduler):
    """A delivery scheduler that chooses a random subscriber for message recipient."""

    def choice(
        self,
        subscribers: list[Subscription],
        frame: Frame,
    ) -> Subscription | None:
        if not subscribers:
            return None
        return random.choice(subscribers)


class FavorReliableSubscriberScheduler(SubscriberPriorityScheduler):
    """A random delivery scheduler which prefers reliable subscribers."""

    def choice(
        self,
        subscribers: list[Subscription],
        frame: Frame,
    ) -> Subscription | None:
        if not subscribers:
            return None
        reliable_subscribers = [
            s for s in subscribers if s.connection.reliable_subscriber
        ]
        if reliable_subscribers:
            return random.choice(reliable_subscribers)
        else:
            return random.choice(subscribers)


class RandomQueueScheduler(QueuePriorityScheduler):
    """Implementation of :class:`QueuePriorityScheduler` that selects a random queue from the list."""

    def choice(
        self,
        queues: dict[str, set[Subscription]],
        connection: StompConnection,
    ) -> str | None:
        if not queues:
            return None
        return random.choice(list(queues.keys()))
