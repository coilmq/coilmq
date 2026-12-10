from __future__ import annotations

import itertools
from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Generator

if TYPE_CHECKING:
    from coilmq.server import StompConnection


@dataclass(frozen=True)
class Subscription:
    connection: StompConnection
    id: str | None = field(default=None)


class SubscriptionManager:
    """Manage subscriptions associated with connections."""

    def __init__(self) -> None:
        """:var _subscriptions: A dict of registered subscriptions, keyed by destination.
        :vartype _subscriptions: dict[str, set[coilmq.subscription.Subscription]].
        """
        self._subscriptions = defaultdict(set)

    def subscribe(
        self,
        connection: StompConnection,
        destination: str,
        id: str | None = None,
    ) -> Subscription:
        """Subscribes a connection to the specified destination.

        :param destination: The name of the queue or topic.
        :param connection: The connection to subscribe.
        :param id: Subscription identifier.

        :returns: The subscription.

        """
        subscription = Subscription(connection=connection, id=id)
        self._subscriptions[destination].add(subscription)
        return subscription

    def unsubscribe(
        self,
        connection: StompConnection,
        destination: str,
        id: str | None = None,
    ) -> None:
        """Unsubscribes a connection from a destination.

        :param connection: The client connection to unsubscribe.
        :param destination: The name of the queue or topic.
        :param id: Subscription identifier.

        """
        subscriptions = self._subscriptions.get(destination, None)
        if subscriptions is None:
            return
        subscription = Subscription(connection=connection, id=id)
        try:
            subscriptions.remove(subscription)
        except KeyError:
            pass
        if not subscriptions:
            del self._subscriptions[destination]

    def disconnect(self, connection: StompConnection) -> None:
        """Removes a client connection.

        :param connection: The client connection to disconnect.

        """
        for destination, subscriptions in list(self._subscriptions.items()):
            subscriptions = {
                subscription
                for subscription in subscriptions
                if subscription.connection != connection
            }
            if subscriptions:
                self._subscriptions[destination] = subscriptions
            else:
                del self._subscriptions[destination]

    def subscriber_count(self, destination: str | None = None) -> int:
        """Returns a count of the number of subscribers.

        If destination is specified, this method only returns the number of subscribers
        for that specific destination.

        :param destination: The name of the queue or topic.

        :returns: The number of subscribers.

        """
        if destination:
            return len(self._subscriptions.get(destination, set()))
        else:
            return sum(map(len, self._subscriptions.values()))

    def subscribers(self, destination: str) -> set[Subscription]:
        """Returns subscribers to a single destination.

        :param destination: The name of the queue or topic.

        :returns: The subscribers.

        """
        return self._subscriptions.get(destination, set())

    def all_subscribers(self) -> Generator[tuple[str, set[Subscription]], None, None]:
        """Yields all subscribers."""
        yield from itertools.chain(self._subscriptions.items())
