"""Tools to facilitate developing thread-safe components."""

import abc
import threading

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


class CoilTimerBase(abc.ABC):
    def __init__(self, *args, **kwargs):
        self.jobs = []

    def schedule(self, period, callback):
        self.jobs.append((period, callback))

    @abc.abstractmethod
    def run(self):
        raise NotImplementedError

    @abc.abstractmethod
    def start(self):
        raise NotImplementedError

    @abc.abstractmethod
    def stop(self):
        raise NotImplementedError

    def __enter__(self):
        self.start()

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()


# TODO: check against following notes
# <http://stackoverflow.com/questions/2124540/how-does-timer-in-python-work-regarding-mutlithreading>
# <http://stackoverflow.com/questions/12435211/python-threading-timer-repeat-function-every-n-seconds>
class CoilThreadingTimer(CoilTimerBase):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._running = False
        self._timers = []

    def _reset_timers(self):
        for timer in self._timers:
            if timer:
                timer.cancel()
        self._timers = [None] * len(self.jobs)

    def run(self):
        def run_job(index, interval, callback):
            if self._running:
                self._timers[index] = threading.Timer(
                    period, run_job, (index, interval, callback)
                ).start()
                callback()

        self._reset_timers()
        for job_index, (period, job) in enumerate(self.jobs):
            run_job(job_index, period, job)

    def start(self):
        self._running = True
        self.run()

    def stop(self):
        self._running = False
        self._reset_timers()


class RepeatThread(threading.Timer):
    """Call a function at a fixed interval."""

    def run(self) -> None:
        while not self.finished.wait(self.interval):
            self.function(*self.args, **self.kwargs)
