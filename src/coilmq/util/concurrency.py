"""Tools to facilitate developing thread-safe components."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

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


class CoilThreadingTimer:
    """Schedule multiple callbacks to run at fixed intervals."""

    def __init__(self) -> None:
        self.jobs: list[tuple[float, Callable[[], None]]] = []
        self.timers: list[RepeatThread] = []

    @property
    def is_running(self) -> bool:
        """Returns `True` if any jobs are pending."""
        return bool(self.timers) and any(
            not timer.finished.is_set() for timer in self.timers
        )

    def schedule(self, interval: float, callback: Callable[[], None]) -> None:
        """Add a job to the schedule.

        :param interval: The time, in seconds, between calls to ``callback``.
        :param callback: The function to call every ``interval`` seconds.

        :raises ValueError: if ``interval`` is less than or equal to 0.

        """
        if interval <= 0:
            msg = "expected positive, non-zero interval"
            raise ValueError(msg)

        self.jobs.append((interval, callback))

    def start(self) -> None:
        """Start executing jobs at their scheduled intervals.

        This method executes each job immediately (one time) and creates a thread to run
        each job at the scheduled interval.  Those threads will run until `stop` is
        called.

        :raises RuntimeError: if this method is called a second time without calling
            `stop` first.

        """
        # Avoid adding jobs if some are already running.
        if self.timers:
            msg = "already started"
            raise RuntimeError(msg)

        for interval, callback in self.jobs:
            # Call the callback to execute the first job as close to t=0 as possible.
            callback()

            # Create and start the RepeatThread to run the job every ``interval``
            # seconds.
            timer = RepeatThread(interval, callback)
            timer.start()

            self.timers.append(timer)

    def stop(self) -> None:
        """Stop executing jobs at their scheduled intervals."""
        for timer in self.timers:
            timer.cancel()
        self.timers.clear()


class RepeatThread(threading.Timer):
    """Call a function at a fixed interval."""

    def run(self) -> None:
        while not self.finished.wait(self.interval):
            self.function(*self.args, **self.kwargs)
