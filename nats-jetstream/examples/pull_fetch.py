#!/usr/bin/env python3
"""JetStream fetch example using batch processing."""

import asyncio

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
    """Main function."""
    nc = await connect("nats://127.0.0.1:4222")
    js = new_jetstream(nc)

    s = await js.create_stream(name="TEST_STREAM", subjects=["FOO.*"])

    cons = await s.upsert_consumer(
        name="TestConsumerListener",
        durable_name="TestConsumerListener",
        ack_policy="explicit"
    )

    publish_task = asyncio.create_task(endless_publish(nc, js))
    try:
        while True:
            try:
                msgs = await cons.fetch(batch=100, max_wait=1.0)

                async for msg in msgs:
                    print(msg.data().decode())
                    await msg.ack()

            except Exception as err:
                print("Error fetching messages: ", err)

    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        publish_task.cancel()
        try:
            await publish_task
        except asyncio.CancelledError:
            pass
        await nc.close()


if __name__ == "__main__":
    asyncio.run(main())
