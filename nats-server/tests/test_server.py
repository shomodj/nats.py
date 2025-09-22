"""
Tests for the nats.server module.
"""

import asyncio
import os
from pathlib import Path
from urllib.parse import urlparse

import pytest
from nats.server import Server, ServerError, run


async def is_server_listening(url: str, timeout=1.0):
    """Check if a server is listening on the given URL.

    Args:
        url: The URL to connect to (e.g. nats://localhost:4222)
        timeout: Maximum time to wait for connection

    Returns:
        bool: True if server is listening, False otherwise
    """
    parsed_url = urlparse(url)

    try:
        conn_task = asyncio.open_connection(
            parsed_url.hostname, parsed_url.port
        )
        reader, writer = await asyncio.wait_for(conn_task, timeout=timeout)
        writer.close()
        await writer.wait_closed()
    except (ConnectionRefusedError, OSError, asyncio.TimeoutError):
        return False

    return True


async def test_run_with_default_port():
    """Test the run function with the default port (4222)."""
    # Start with default port (no port specified)
    server = await run()

    # Verify the server is using the default port
    assert server.port == 4222
    assert server.host == "0.0.0.0"
    assert server.is_running is True

    # Verify server is actually listening
    assert await is_server_listening(server.client_url)

    await server.shutdown()


async def test_run_with_available_port(available_port):
    """Test the basic usage of the run function with a specific port."""
    # Use the run function to start a server
    server = await run(port=available_port)

    # Verify the server is running
    assert isinstance(server, Server)
    assert server.is_running is True
    assert server.port == available_port
    assert server.host == "0.0.0.0"

    # Verify server is actually listening
    assert await is_server_listening(server.client_url)

    await server.shutdown()


async def test_run_with_dynamic_port():
    """Test the run function with dynamic port assignment."""
    # Use port=0 for dynamic port assignment
    server = await run(port=0)

    # Verify a port was assigned
    assert server.port > 0
    assert server.host == "0.0.0.0"
    assert server.is_running is True

    # Verify server is actually listening
    assert await is_server_listening(server.client_url)

    await server.shutdown()


async def test_run_with_conflicting_port():
    """Test the run function when the requested port is already in use."""
    # Start first server on the available port
    first_server = await run(port=0)
    assert first_server.is_running

    # Try to start second server on the same port
    with pytest.raises(ServerError) as exc_info:
        await run(port=first_server.port, timeout=2.0)

    assert "port" in str(exc_info.value)

    await first_server.shutdown()


@pytest.mark.parametrize("jetstream", [True, False])
async def test_run_with_jetstream(jetstream):
    """Test the run function with JetStream enabled and disabled."""
    # Start server with specified JetStream setting
    server = await run(port=0, jetstream=jetstream)

    # Verify JetStream setting matches what was requested
    assert server.jetstream is jetstream
    assert server.is_running is True
    assert server.port > 0
    assert server.host == "0.0.0.0"

    # Verify server is actually listening
    assert await is_server_listening(server.client_url)

    await server.shutdown()


async def test_run_with_port_from_config():
    """Test the run function with port specified in config file."""
    # Start server with config file that sets port to 4567
    server = await run(config_path="tests/configs/port.conf")

    # Verify the server is using the port from config
    assert server.port == 4567
    assert server.host == "0.0.0.0"
    assert server.is_running is True

    # Verify server is actually listening
    assert await is_server_listening(server.client_url)

    await server.shutdown()


async def test_run_with_jetstream_config():
    """Test the run function with JetStream enabled via config file."""
    # Start server with config file that enables jetstream
    server = await run(port=0, config_path="tests/configs/jetstream.conf")

    # Verify JetStream is enabled from config
    assert server.jetstream is True
    assert server.is_running is True
    assert server.port > 0
    assert server.host == "0.0.0.0"

    # Verify server is actually listening
    assert await is_server_listening(server.client_url)

    await server.shutdown()


async def test_run_with_invalid_config():
    """Test the run function with an invalid config file."""
    # Try to start server with invalid config
    with pytest.raises(ServerError) as exc_info:
        await run(config_path="tests/configs/invalid.conf")

    # Verify error message matches the actual nats-server output
    assert "Parse error" in str(exc_info.value)


async def test_run_with_jetstream_and_store_dir(tmp_path):
    """Test the run function with a custom store_dir."""

    # Create a directory path for testing
    store_dir = str(tmp_path / "jetstream_data")

    # Start server with JetStream enabled and custom store_dir
    server = await run(port=0, jetstream=True, store_dir=store_dir)

    try:
        # Verify server is running
        assert server.is_running is True
        assert server.jetstream is True
        assert server.port > 0
        assert server.host == "0.0.0.0"

        # Verify server is actually listening
        assert await is_server_listening(server.client_url)

        # Verify the store directory was created
        assert os.path.exists(store_dir)
        assert os.path.isdir(store_dir)

        # Give JetStream a moment to initialize the directory structure
        # This can take a little time on slower systems or CI environments
        max_attempts = 10
        wait_time = 0.5  # seconds per attempt

        for _ in range(max_attempts):
            dir_contents = list(Path(store_dir).iterdir())
            if len(dir_contents) > 0:
                break
            await asyncio.sleep(wait_time)

        # JetStream should have created some files or subdirectories in the store_dir
        assert len(list(Path(store_dir).iterdir())) > 0

    finally:
        # Always shutdown the server
        await server.shutdown()
