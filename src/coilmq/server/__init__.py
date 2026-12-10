"""Package of available server implementations and shared functionality/interfaces.

CoilMQ is designed for the Python StompServer reference socket server (specifically
multi-threaded); however, some alternative implementation examples are also provided.
"""

from __future__ import annotations

import abc
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from datetime import datetime

    from coilmq.util.frames import Frame

__authors__ = ['"Hans Lellelid" <hans@xmpl.org>']
__license__ = """Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License."""


class StompConnection(abc.ABC):
    """The base class for STOMP connection objects.

    This class serves primarily as a means to document the API that CoilMQ will expect
    the connection object to implement.

    :var reliable_subscriber: Whether this client will ACK all messages.
    :vartype reliable_subscriber: bool
    """

    reliable_subscriber = False

    @property
    @abc.abstractmethod
    def last_data(self) -> datetime:
        """Return the time at which data was last received from the client."""

    @abc.abstractmethod
    def send_frame(self, frame: Frame) -> None:
        """Send the frame to the client associated with this connection.

        :param frame: The STOMP frame to send.

        """

    @abc.abstractmethod
    def send_heartbeat(self) -> None:
        """Send an EOL to connected socket client."""
