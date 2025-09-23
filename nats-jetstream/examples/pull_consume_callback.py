#!/usr/bin/env python3
"""JetStream consumer example using both callback and iterator patterns."""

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


async def consume_with_callback(cons):
    """Example using callback pattern."""
    print("Starting consumption with callback pattern...")

    async def consume_callback(msg):
        print(f"Received: {msg.data().decode()}")
        await msg.ack()

    # Pass callback to consume method
    cc = await cons.consume(consume_callback)
    return cc


async def main():
    """Main function demonstrating both patterns."""
    nc = await connect("nats://127.0.0.1:4222")
    js = new_jetstream(nc)

    s = await js.create_stream(name="TEST_STREAM", subjects=["FOO.*"])

    cons = await s.upsert_consumer(
        name="TestConsumerConsume",
        durable_name="TestConsumerConsume",
        ack_policy="explicit"
    )

    publish_task = asyncio.create_task(endless_publish(nc, js))

    # Choose consumption pattern based on argument
    cc = await consume_with_callback(cons)

    shutdown_event = asyncio.Event()

    def signal_handler(signum, frame):
        shutdown_event.set()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    await shutdown_event.wait()

    # Cleanup
    publish_task.cancel()
    try:
        await publish_task
    except asyncio.CancelledError:
        pass

    if cc.is_active:
        await cc.stop()

    await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
