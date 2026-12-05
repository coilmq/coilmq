"""Classes to be used for mock objects."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import TYPE_CHECKING

from coilmq.auth import Authenticator
from coilmq.server import StompConnection

if TYPE_CHECKING:
    from coilmq.util.frames import Frame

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


class MockConnection(StompConnection):
    def __init__(self) -> None:
        self.frames: list[Frame] = []
        self.heartbeat_count: int = 0
        self.reliable_subscriber: bool = False
        self.last_data: datetime = datetime.min

    def send_frame(self, frame: Frame) -> None:
        self.frames.append(frame)

    def reset(self):
        self.frames = []
        self.heartbeat_count = 0

    def send_heartbeat(self) -> None:
        self.heartbeat_count += 1


class MockSubscription:
    def __init__(self) -> None:
        self.id = 0
        self.connection = MockConnection()


class MockAuthenticator(Authenticator):
    LOGIN = "foo"
    PASSCODE = "bar"

    def authenticate(self, login: str | None, passcode: str | None) -> bool:
        return login == self.LOGIN and passcode == self.PASSCODE


class MockQueueManager:
    def __init__(self) -> None:
        self.reset()

    def reset(self):
        self.queues: defaultdict[str, set[StompConnection]] = defaultdict(set)
        self.acks: list[str] = []
        self.messages: list[Frame] = []
        self.transaction_frames: defaultdict[
            StompConnection, defaultdict[str, list[Frame]]
        ] = defaultdict(lambda: defaultdict(list))

    def disconnect(self, connection: StompConnection) -> None:
        pass

    def subscribe(
        self, conn: StompConnection, dest: str, id: str | None = None
    ) -> None:
        self.queues[dest].add(conn)

    def unsubscribe(
        self, conn: StompConnection, dest: str, id: str | None = None
    ) -> None:
        if dest in self.queues:
            self.queues[dest].remove(conn)

    def send(self, message: Frame) -> None:
        self.messages.append(message)

    def ack(
        self, connection: StompConnection, frame: Frame, transaction: str | None = None
    ) -> None:

        if transaction:
            self.transaction_frames[connection][transaction].append(frame)

        self.acks.append(frame.headers["message-id"])

    def resend_transaction_frames(
        self, connection: StompConnection, transaction: str
    ) -> None:
        """Resend the messages that were ACK'd in specified transaction.

        :param connection: The client connection that aborted the transaction.
        :param transaction: The aborted transaction's id.

        """
        for frame in self.transaction_frames[connection][transaction]:
            self.send(frame)

    def clear_transaction_frames(
        self, connection: StompConnection, transaction: str
    ) -> None:
        """Clears out the queued ACK frames for specified transaction.

        :param connection: The client connection that committed the transaction.
        :param transaction: The committed transaction's id.

        """
        try:
            del self.transaction_frames[connection][transaction]
        except KeyError:
            pass


class MockTopicManager:
    def __init__(self) -> None:
        self.reset()

    def reset(self):
        self.topics: defaultdict[str, set[StompConnection]] = defaultdict(set)
        self.messages: list[Frame] = []

    def subscribe(
        self, conn: StompConnection, dest: str, id: str | None = None
    ) -> None:
        self.topics[dest].add(conn)

    def unsubscribe(
        self, conn: StompConnection, dest: str, id: str | None = None
    ) -> None:
        if dest in self.topics:
            self.topics[dest].remove(conn)

    def send(self, message: Frame) -> None:
        self.messages.append(message)

    def disconnect(self, connection: StompConnection) -> None:
        pass
