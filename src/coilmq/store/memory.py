"""Queue storage module that uses thread-safe, in-memory data structures."""

from __future__ import annotations

from collections import defaultdict, deque
from typing import TYPE_CHECKING

import wrapt

from coilmq.store import QueueStore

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


class MemoryQueue(QueueStore):
    """A QueueStore implementation that stores messages in memory."""

    def __init__(self) -> None:
        QueueStore.__init__(self)
        self._messages = defaultdict(deque)

    @wrapt.synchronized
    def enqueue(self, destination: str, frame: Frame) -> None:
        self._messages[destination].appendleft(frame)

    @wrapt.synchronized
    def dequeue(self, destination: str) -> Frame | None:
        try:
            return self._messages[destination].pop()
        except IndexError:
            return None

    @wrapt.synchronized
    def size(self, destination: str) -> int:
        return len(self._messages[destination])

    @wrapt.synchronized
    def has_frames(self, destination: str) -> bool:
        return bool(self._messages[destination])

    @wrapt.synchronized
    def destinations(self) -> set[str]:
        return set(self._messages.keys())
