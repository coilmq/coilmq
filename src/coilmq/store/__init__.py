"""Storage containers for durable queues."""

from __future__ import annotations

import abc
import logging
from typing import TYPE_CHECKING

from typing_extensions import Self

if TYPE_CHECKING:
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


class QueueStore(abc.ABC):
    """Base class for queues backed by some kind of storage.

    Implementations of this class must be thread-safe.

    """

    def __init__(self) -> None:
        self.log = logging.getLogger(f"{self.__module__}.{self.__class__.__name__}")

    @abc.abstractmethod
    def enqueue(self, destination: str, frame: Frame) -> None:
        """Add a frame to a queue.

        :param destination: The name of the queue.
        :param frame: The message to enqueue.

        """

    @abc.abstractmethod
    def dequeue(self, destination: str) -> Frame | None:
        """Remove and return a frame from the queue.

        :param destination: The name of the queue.

        :returns: The first frame in the specified queue, or `None` if the queue
            contains no messages.

        """

    def requeue(self, destination: str, frame: Frame) -> None:
        """Requeue a frame.

        :param destination: The name of the queue.
        :param frame: The message to requeue.

        """
        self.enqueue(destination, frame)

    def size(self, destination: str) -> int:
        """Return the number of frames in a given queue.

        :param destination: The name of the queue.

        :returns: The number of frames in the queue.

        """
        raise NotImplementedError()

    def has_frames(self, destination: str) -> bool:
        """Return `True` if a queue has any queued frames.

        The default implementation uses `~QueueStore.size` to determine if there are any
        frames in the queue.  Subclasses may override this method.

        :param destination: The name of the queue.

        :returns: `True` if the queue contains at least one frame, otherwise `False`.

        """
        return self.size(destination) > 0

    def destinations(self) -> set[str]:
        """Return the names of all queues."""
        raise NotImplementedError

    def close(self) -> None:  # ruff: ignore[empty-method-without-abstract-decorator]
        """Close the store.

        The default implementation of this method does nothing.  Subclasses may override
        this method.

        """

    def frames(self, destination: str) -> QueueFrameIterator:
        """Returns an iterator for frames in the queue.

        :param destination: The name of the queue.

        """
        return QueueFrameIterator(self, destination)


class QueueFrameIterator:
    """Iterate over the frames from a single queue.

    The frames are returned in the reverse of the order they were enqueued.

    :param store: The queue store.
    :param destination: The name of the queue.

    """

    def __init__(self, store: QueueStore, destination: str) -> None:
        self.store = store
        self.destination = destination

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Frame:
        frame = self.store.dequeue(self.destination)
        if not frame:
            raise StopIteration()
        return frame

    def __len__(self) -> int:
        return self.store.size(self.destination)


class TopicStore:
    """Abstract base class for non-durable topic storage."""


class DurableTopicStore(TopicStore):
    """Abstract base class for durable topic storage."""
