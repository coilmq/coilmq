"""Tests for the scheduler implementation."""

from coilmq.scheduler import FavorReliableSubscriberScheduler
from coilmq.subscription import Subscription
from coilmq.util.frames import MESSAGE, Frame
from tests.mock import MockConnection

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


class TestFavorReliableSubscriberScheduler:
    """Test :class:`FavorReliableSubscriberScheduler`."""

    def test_choice(self) -> None:
        """Test :meth:`FavorReliableSubscriberScheduler.choice`."""
        sched = FavorReliableSubscriberScheduler()

        sub1 = Subscription(MockConnection())
        sub1.connection.reliable_subscriber = True

        sub2 = Subscription(MockConnection())
        sub2.connection.reliable_subscriber = False

        choice = sched.choice([sub1, sub2], Frame(MESSAGE))

        assert choice is sub1, "Expected reliable connection to be selected."
