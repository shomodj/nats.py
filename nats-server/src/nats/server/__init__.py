"""Tools for managing NATS server instances programmatically.

This module provides a high-level interface for controlling NATS servers
in Python code. It handles process management, automatic port assignment,
and server readiness detection.

Example:
    >>> import asyncio
    >>> import nats.server
    >>>
    >>> async def main():
    ...     server = await nats.server.run(port=0)  # Auto port assignment
    ...     print(f"Server running on {server.host}:{server.port}")
    ...     await server.shutdown()
    >>> asyncio.run(main())
"""

from __future__ import annotations

import asyncio
import json
import logging
import re

from typing_extensions import Self

# Set up logging
logger = logging.getLogger(__name__)

# Regex patterns for parsing server output
READY_PATTERN = re.compile(r"Server is ready")
LISTENING_PATTERN = re.compile(
    r"Listening for client connections on ([^:]+):(\d+)"
)
FATAL_PATTERN = re.compile(r"\[FTL\]\s+(.*)")
INFO_PATTERN = re.compile(r"INFO\s+({.*})")


class ServerError(Exception):
    """Raised when a NATS server encounters an error during startup or operation."""


class Server:
    """Process controller for a NATS server instance."""

    def __init__(
        self,
        process: asyncio.subprocess.Process,
        *,
        host: str,
        port: int,
        jetstream: bool = False,
        connect_urls: list[str] | None = None,
    ):
        """Initialize a new NATS server instance.

        Args:
            process: The subprocess running the NATS server.
            host: The host the server is running on.
            port: The port the server is listening on.
            jetstream: Whether JetStream is enabled.
            connect_urls: List of additional server URLs that can be used for connection.
        """
        self._process = process
        self._host = host
        self._port = port
        self._jetstream = jetstream
        self._connect_urls = connect_urls or []
        self._is_running = True

    @property
    def host(self) -> str:
        """Get the host the server is running on."""
        return self._host

    @property
    def port(self) -> int:
        """Get the port the server is listening on."""
        return self._port

    @property
    def jetstream(self) -> bool:
        """Get whether JetStream is enabled."""
        return self._jetstream

    @property
    def client_url(self) -> str:
        """Get the client url for the server, this can be used to connect to the server.

        Returns:
            The connect URL as a string.
        """
        host = self._host
        if host == "0.0.0.0":
            host = "localhost"

        return f"nats://{host}:{self._port}"

    @property
    def connect_urls(self) -> list[str]:
        """Get the list of additional server URLs that can be used for connection."""
        return self._connect_urls.copy()

    @property
    def is_running(self) -> bool:
        """Get whether the server is currently running."""
        return self._process is not None and self._process.returncode is None

    async def shutdown(self) -> None:
        """Shutdown the NATS server.

        Attempts graceful termination with a 5-second timeout before
        forcing the process to exit.
        """
        if not self._process:
            return

        try:
            self._process.terminate()
            await asyncio.wait_for(self._process.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            self._process.kill()
            await self._process.wait()
        finally:
            self._process = None

    async def __aenter__(self) -> Self:
        """Context manager entry."""
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit, ensures server is stopped."""
        await self.shutdown()


async def run(
    *,
    host: str | None = None,
    port: int | None = None,
    debug: bool = False,
    jetstream: bool = False,
    store_dir: str | None = None,
    config_path: str | None = None,
    timeout: float = 10.0,
) -> Server:
    """Start a NATS server and wait for it to be ready.

    Args:
        host: Host to listen on. If None, use CLI default.
        port: Port to listen on. If 0, a random port will be chosen. If None, use CLI default.
        debug: Whether to enable debug logging.
        jetstream: Whether to enable JetStream.
        store_dir: Directory to use for JetStream storage. Only used when jetstream=True.
        config_path: Path to server config file.
        timeout: Maximum time to wait for server to start in seconds.

    Returns:
        A Server instance representing the running server.

    Raises:
        ServerError: If the server fails to start or become ready within the timeout.
    """
    # Start the server process
    cmd = ["nats-server"]
    if host:
        cmd.extend(["--host", host])

    if port == 0:
        port = -1

    if port is not None:
        cmd.extend(["--port", str(port)])

    if debug:
        cmd.append("--debug")

    if jetstream:
        cmd.append("--jetstream")

    if store_dir:
        cmd.extend(["--store_dir", store_dir])

    if config_path:
        cmd.extend(["--config", config_path])

    process = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    async def wait_ready() -> tuple[str, int]:
        host = None
        port = None
        error_lines = []

        while True:
            line = await process.stderr.readline()
            if not line:
                # EOF reached, process stderr for errors
                await process.wait()

                # If the process exited with an error code and we have stderr content
                if process.returncode != 0:
                    if error_lines:
                        raise ServerError("\n".join(error_lines))

                    msg = f"Server exited with code {process.returncode}"
                    raise ServerError(msg)

            line_str = line.decode()
            # Store all stderr lines for potential error reporting
            error_lines.append(line_str.strip())

            # Check for fatal errors
            if match := FATAL_PATTERN.search(line_str):
                raise ServerError(match.group(1))

            # Get host and port from listening message
            if match := LISTENING_PATTERN.search(line_str):
                host = match.group(1)
                port = int(match.group(2))

            # Check if server is ready
            if READY_PATTERN.search(line_str):
                error_lines.clear()
                return host, port

    assigned_host, assigned_port = await asyncio.wait_for(
        wait_ready(), timeout=timeout
    )

    if assigned_host == "0.0.0.0":
        assigned_host = "localhost"

    try:
        reader, writer = await asyncio.open_connection(
            host=assigned_host,
            port=assigned_port,
        )

        data = await reader.readline()
        info = json.loads(data[5:])

        writer.close()
        await writer.wait_closed()

        return Server(
            process,
            host=info["host"],
            port=info["port"],
            jetstream=info.get("jetstream", False),
            connect_urls=info.get("connect_urls"),
        )

    except (ConnectionRefusedError, OSError) as err:
        msg = f"Failed to connect to server: {err}"
        raise ServerError(msg) from err
