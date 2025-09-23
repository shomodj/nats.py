#!/usr/bin/env python3
"""JetStream consumer example using iterator pattern."""

import asyncio
import signal

from nats.client import ClientStatus, connect
from nats.jetstream import new as new_jetstream


async def endless_publish(nc, js):
    """Continuously publish messages to the stream."""
    i = 0
    while True:
        await asyncio.sleep(0.5)
        if nc.status != ClientStatus.CONNECTED:
            continue
        try:
            await js.publish("FOO.TEST1", f"msg {i}".encode())
        except Exception as err:
            print("pub error: ", err)
        i += 1


async def main():
    """Main function demonstrating iterator pattern."""
    nc = await connect("nats://127.0.0.1:4222")
    js = new_jetstream(nc)

    s = await js.create_stream(name="TEST_STREAM", subjects=["FOO.*"])

    cons = await s.upsert_consumer(
        name="TestConsumerIterator",
        durable_name="TestConsumerIterator",
        ack_policy="explicit"
    )

    publish_task = asyncio.create_task(endless_publish(nc, js))

    # Start consuming without a callback - this enables iterator pattern
    message_stream = await cons.consume()

    shutdown_event = asyncio.Event()

    def signal_handler(signum, frame):
        shutdown_event.set()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Use async iterator to consume messages
    async def consume_messages():
        try:
            async for msg in message_stream:
                print(f"Received: {msg.data().decode()}")
                await msg.ack()
        except Exception as e:
            print(f"Consumer error: {e}")

    # Start consumption task
    consume_task = asyncio.create_task(consume_messages())

    print("Consuming messages using iterator pattern. Press Ctrl+C to stop...")

    # Wait for shutdown signal
    await shutdown_event.wait()

    # Cleanup
    print("Shutting down...")

    consume_task.cancel()
    try:
        await consume_task
    except asyncio.CancelledError:
        pass

    publish_task.cancel()
    try:
        await publish_task
    except asyncio.CancelledError:
        pass

    if message_stream.is_active:
        await message_stream.stop()

    await nc.close()
    print("Shutdown complete.")


if __name__ == "__main__":
    asyncio.run(main())
