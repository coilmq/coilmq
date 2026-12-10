from __future__ import annotations

import io
import logging
from collections import OrderedDict
from typing import TYPE_CHECKING, Final

from coilmq.exception import ProtocolError

if TYPE_CHECKING:
    from typing_extensions import Self


SEND = "SEND"
CONNECT = "CONNECT"
MESSAGE = "MESSAGE"
ERROR = "ERROR"
CONNECTED = "CONNECTED"
RECEIPT = "RECEIPT"
SUBSCRIBE = "SUBSCRIBE"
UNSUBSCRIBE = "UNSUBSCRIBE"
BEGIN = "BEGIN"
COMMIT = "COMMIT"
ABORT = "ABORT"
ACK = "ACK"
NACK = "NACK"
STOMP = "STOMP"
DISCONNECT = "DISCONNECT"


NULL: Final[bytes] = b"\x00"


class IncompleteFrame(Exception):
    """The frame has incomplete body."""


class BodyNotTerminated(Exception):
    """The frame's body is not terminated with the NULL character."""


class EmptyBuffer(Exception):
    """The buffer is empty."""


def parse_headers(
    buff: io.BytesIO, encoding: str | None = None
) -> tuple[str, OrderedDict[str, str]]:
    """Extract a frame's command name and headers.

    :param buff: The buffer from which to extract the command and headers
    :param encoding: The name of the encoding to use; if `None`, use `"stomp1.0"`.

    :returns: The command name and headers

    :raises EmptyBuffer: if the buffer does not contain at least a command name.

    """
    if encoding is None:
        encoding = "stomp1.0"

    line = buff.readline()
    trim: int = 2 if encoding == "stomp1.2" and line.endswith(b"\r\n") else 1
    command = line[:-trim].decode(encoding)
    if not command:
        raise EmptyBuffer()

    headers = OrderedDict()

    for line in iter(buff):
        trim = 2 if encoding == "stomp1.2" and line.endswith(b"\r\n") else 1
        header = line[:-trim]
        if not header:
            break

        name, sep, value = (part.decode(encoding) for part in header.partition(b":"))
        if not name or not sep or (encoding == "stomp1.0" and not value):
            msg = "malformed header"
            raise ProtocolError(msg)

        headers[name] = value

    return command, headers


def parse_body(buff: io.BytesIO, headers: dict[str, str]) -> bytes:
    r"""Extract the body portion of a STOMP frame from a buffer.

    On success, ``buff``\ 's stream position is at the first byte after the body's
    terminator octet.

    :param buff: A stream whose position is set to the start of a STOMP frame's body.
    :param headers: The headers parsed from this frame.

    :returns: The body portion of the frame.

    :raises IncompleteFrame: if ``headers`` contains a ``content-length`` header and
        ``buff`` contains fewer than ``content-length`` bytes.
    :raises BodyNotTerminated: if the NULL octet, ``b"\x00"``, does not appear
        immediately after the body.

    """
    content_length = int(headers.get("content-length", -1))
    body = buff.read(content_length)
    if content_length >= 0:
        if len(body) < content_length:
            raise IncompleteFrame()
        terminator = buff.read(len(NULL))
        if terminator != NULL:
            raise BodyNotTerminated()
    else:
        # no content length
        body, terminator, rest = body.partition(NULL)
        if terminator != NULL:
            raise BodyNotTerminated()
        buff.seek(-len(rest), 2)

    return body


class Frame:
    """A STOMP frame (or message).

    :param cmd: the protocol command
    :param headers: a map of headers for the frame
    :param body: the content of the frame.
    """

    def __init__(
        self,
        cmd: str,
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
    ) -> None:
        self.cmd = cmd
        self.headers = headers or {}
        self.body = body or b""

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({{cmd={self.cmd!r}, headers=[{self.headers!r}], body={self.body!r}}})"

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, Frame)
            and self.cmd == other.cmd
            and self.headers == other.headers
            and self.body == other.body
        )

    @classmethod
    def from_buffer(cls, buff: io.BytesIO, encoding: str | None = None) -> Self:
        """Construct a frame from the contents of ``buff``.

        :param buff: The buffer from which to read.
        :param encoding: The name of the header encoding; if `None`, use `"stomp1.0"`.

        :returns: A frame.

        """
        cmd, headers = parse_headers(buff, encoding)
        body = parse_body(buff, headers)
        return cls(cmd, headers=headers, body=body)

    def pack(self, encoding: str | None = None) -> bytes:
        """Create a binary representation from object state.

        :param encoding: The name of the header encoding; if `None`, use `"stomp1.0"`.
        :returns: The binary representation of this frame.

        """
        if encoding is None:
            encoding = "stomp1.0"

        self.headers.setdefault("content-length", str(len(self.body)))

        # See https://stomp.github.io/stomp-specification-1.2.html#Augmented_BNF
        return b"".join((
            # command EOL
            self.cmd.encode(encoding),
            b"\n",
            # *( header EOL )
            *(
                b"".join((
                    name.encode(encoding),
                    b":",
                    str(value).encode(encoding),
                    b"\n",
                ))
                for name, value in self.headers.items()
            ),
            # EOL
            b"\n",
            # *OCTET
            self.body,
            # NULL
            b"\x00",
        ))


class ConnectedFrame(Frame):
    """A ``CONNECTED`` server frame.

    This frame is sent in response to a ``CONNECT`` frame.

    :param session: The session id to include in response.
    :param extra_headers: Headers to include in the outgoing message.

    """

    def __init__(
        self,
        session: str,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(cmd=CONNECTED, headers=extra_headers)
        self.headers["session"] = session


class ErrorFrame(Frame):
    """An ``ERROR`` server frame.

    :param message: The text of an error message.
    :param body: An optional frame body.
    :param extra_headers: Headers to include in the outgoing message.

    """

    def __init__(
        self,
        message: str,
        body: bytes | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(cmd=ERROR, headers=extra_headers, body=body)
        self.headers["message"] = message

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__} message={self.headers['message']!r}>"


class ReceiptFrame(Frame):
    """A ``RECEIPT`` server frame.

    :param receipt: The receipt message id.
    :param extra_headers: Headers to include in the outgoing message.

    """

    def __init__(
        self,
        receipt: str,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(RECEIPT, headers=extra_headers)
        self.headers["receipt-id"] = receipt


class FrameBuffer:
    r"""Accumulate data and provide an iterator over frames.

    This class can be used to smooth over a transport that may provide partial
    frames or may provide multiple frames in one data buffer.

    """

    def __init__(self) -> None:
        self._buffer = io.BytesIO()
        self._pointer = 0
        self.debug = False
        self.log = logging.getLogger(f"{self.__module__}.{self.__class__.__name__}")

    def clear(self) -> None:
        """Clear the internal buffer."""
        self._buffer = io.BytesIO()

    def buffer_len(self) -> int:
        """Return the number of bytes in the internal buffer."""
        return self._buffer.getbuffer().nbytes

    def buffer_empty(self) -> bool:
        """Return `True` if the internal buffer is empty, `False` otherwise."""
        return self._buffer.getbuffer().nbytes > 0

    def append(self, data: bytes) -> None:
        """Append to the internal buffer.

        :param data: The content to append.

        """
        self._buffer.write(data)

    def extract_frame(self) -> Frame | None:
        """Return the next frame from the internal buffer.

        The buffer may contain more than one frame.  Users of this class should therefore
        call this method in a loop (or use the instance as an iterator) until no frames
        remain.

        :returns: The next frame from the buffer, or `None` if no frame is present.

        """
        self._buffer.seek(self._pointer, 0)
        try:
            f = Frame.from_buffer(self._buffer)
            self._pointer = self._buffer.tell()
        except (IncompleteFrame, EmptyBuffer):
            # Seek to the end of the buffer so the next call to
            # `append()` does not overwrite part of the frame.
            self._buffer.seek(0, 2)
            return None

        return f

    def __iter__(self) -> Self:
        """Returns an iterator object."""
        return self

    def __next__(self) -> Frame:
        """Return the next frame from the internal buffer."""
        frame = self.extract_frame()
        if frame is None:
            raise StopIteration()
        return frame
