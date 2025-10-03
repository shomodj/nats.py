from __future__ import annotations

import abc
import asyncio
import ssl
from typing import List, Optional, Union
from urllib.parse import ParseResult

import anyio
from anyio.streams.tls import TLSStream

try:
    import aiohttp
except ImportError:
    aiohttp = None  # type: ignore[assignment]

from nats.errors import ProtocolError


class Transport(abc.ABC):
    @abc.abstractmethod
    async def connect(self, uri: ParseResult, buffer_size: int, connect_timeout: int):
        """
        Connects to a server using the implemented transport. The uri passed is of type ParseResult that can be
        obtained calling urllib.parse.urlparse.
        """
        pass

    @abc.abstractmethod
    async def connect_tls(
        self,
        uri: Union[str, ParseResult],
        ssl_context: ssl.SSLContext,
        buffer_size: int,
        connect_timeout: int,
    ):
        """
        connect_tls is similar to connect except it tries to connect to a secure endpoint, using the provided ssl
        context. The uri can be provided as string in case the hostname differs from the uri hostname, in case it
        was provided as 'tls_hostname' on the options.
        """
        pass

    @abc.abstractmethod
    def write(self, payload: bytes):
        """
        Write bytes to underlying transport. Needs a call to drain() to be successfully written.
        """
        pass

    @abc.abstractmethod
    def writelines(self, payload: List[bytes]):
        """
        Writes a list of bytes, one by one, to the underlying transport. Needs a call to drain() to be successfully
        written.
        """
        pass

    @abc.abstractmethod
    async def read(self, buffer_size: int) -> bytes:
        """
        Reads a sequence of bytes from the underlying transport, up to buffer_size. The buffer_size is ignored in case
        the transport carries already frames entire messages (i.e. websocket).
        """
        pass

    @abc.abstractmethod
    async def readline(self) -> bytes:
        """
        Reads one whole frame of bytes (or message) from the underlying transport.
        """
        pass

    @abc.abstractmethod
    async def drain(self):
        """
        Flushes the bytes queued for transmission when calling write() and writelines().
        """
        pass

    @abc.abstractmethod
    async def wait_closed(self):
        """
        Waits until the connection is successfully closed.
        """
        pass

    @abc.abstractmethod
    def close(self):
        """
        Closes the underlying transport.
        """
        pass

    @abc.abstractmethod
    def at_eof(self) -> bool:
        """
        Returns if underlying transport is at eof.
        """
        pass

    @abc.abstractmethod
    def __bool__(self):
        """
        Returns if the transport was initialized, either by calling connect of connect_tls.
        """
        pass


class TcpTransport(Transport):
    def __init__(self):
        self._stream: Optional[anyio.abc.ByteStream] = None
        self._bare_stream: Optional[anyio.abc.ByteStream] = None
        self._write_buffer: bytearray = bytearray()

    async def connect(self, uri: ParseResult, buffer_size: int, connect_timeout: int):
        with anyio.fail_after(connect_timeout):
            stream = await anyio.connect_tcp(
                remote_host=uri.hostname,
                remote_port=uri.port,
            )
        # We keep a reference to the initial transport we used when
        # establishing the connection in case we later upgrade to TLS
        # after getting the first INFO message. This is in order to
        # prevent the GC closing the socket after we send CONNECT
        # and replace the transport.
        #
        # See https://github.com/nats-io/asyncio-nats/issues/43
        self._bare_stream = self._stream = stream

    async def connect_tls(
        self,
        uri: Union[str, ParseResult],
        ssl_context: ssl.SSLContext,
        buffer_size: int,
        connect_timeout: int,
    ) -> None:
        assert self._stream, f"{type(self).__name__}.connect must be called first"

        # Wrap the existing stream with TLS
        hostname = uri if isinstance(uri, str) else uri.hostname
        with anyio.fail_after(connect_timeout):
            self._stream = await TLSStream.wrap(
                self._stream,
                ssl_context=ssl_context,
                server_hostname=hostname,
                server_side=False,
            )

    def write(self, payload):
        self._write_buffer.extend(payload)

    def writelines(self, payload):
        for line in payload:
            self._write_buffer.extend(line)

    async def read(self, buffer_size: int):
        assert self._stream, f"{type(self).__name__}.connect must be called first"
        return await self._stream.receive(buffer_size)

    async def readline(self):
        # anyio doesn't have readline, so we need to read byte by byte until \n
        assert self._stream, f"{type(self).__name__}.connect must be called first"
        line = bytearray()
        while True:
            byte = await self._stream.receive(1)
            if not byte:
                break
            line.extend(byte)
            if byte == b"\n":
                break
        return bytes(line)

    async def drain(self):
        if self._write_buffer:
            await self._stream.send(bytes(self._write_buffer))
            self._write_buffer.clear()

    async def wait_closed(self):
        # anyio streams don't have explicit wait_closed
        pass

    def close(self):
        if self._stream:
            # anyio uses async aclose - schedule it as a background task
            asyncio.create_task(self._stream.aclose())

    def at_eof(self):
        # anyio doesn't have at_eof, we'll track this differently
        return self._stream is None

    def __bool__(self):
        return bool(self._stream)


class WebSocketTransport(Transport):
    def __init__(self):
        if not aiohttp:
            raise ImportError("Could not import aiohttp transport, please install it with `pip install aiohttp`")
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._client: aiohttp.ClientSession = aiohttp.ClientSession()
        self._pending: list = []
        self._close_event = anyio.Event()
        self._using_tls: Optional[bool] = None

    async def connect(self, uri: ParseResult, buffer_size: int, connect_timeout: int):
        # for websocket library, the uri must contain the scheme already
        self._ws = await self._client.ws_connect(uri.geturl(), timeout=connect_timeout)
        self._using_tls = False

    async def connect_tls(
        self,
        uri: Union[str, ParseResult],
        ssl_context: ssl.SSLContext,
        buffer_size: int,
        connect_timeout: int,
    ):
        if self._ws and not self._ws.closed:
            if self._using_tls:
                return
            raise ProtocolError("ws: cannot upgrade to TLS")

        self._ws = await self._client.ws_connect(
            uri if isinstance(uri, str) else uri.geturl(),
            ssl=ssl_context,
            timeout=connect_timeout,
        )
        self._using_tls = True

    def write(self, payload):
        self._pending.append(payload)

    def writelines(self, payload):
        for message in payload:
            self.write(message)

    async def read(self, buffer_size: int):
        return await self.readline()

    async def readline(self):
        data = await self._ws.receive()
        if data.type == aiohttp.WSMsgType.CLOSED:
            # if the connection terminated abruptly, return empty binary data to raise unexpected EOF
            return b""
        return data.data

    async def drain(self):
        # send all the messages pending
        while self._pending:
            message = self._pending.pop(0)
            await self._ws.send_bytes(message)

    async def wait_closed(self):
        await self._close_event.wait()
        await self._client.close()
        self._ws = self._client = None

    def close(self):
        if not self._ws:
            return

        # Schedule close in background
        async def _close():
            await self._ws.close()
            self._close_event.set()

        asyncio.create_task(_close())

    def at_eof(self):
        return self._ws.closed

    def __bool__(self):
        return bool(self._client)
