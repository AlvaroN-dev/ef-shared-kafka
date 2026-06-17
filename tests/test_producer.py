import pytest

from ef_shared_kafka import SafeProducer


@pytest.mark.asyncio
async def test_disabled_producer_never_raises_and_counts_drops():
    producer = SafeProducer("localhost:9092", enabled=False)
    await producer.start()  # no-op when disabled
    assert producer.connected is False

    delivered = await producer.emit("voice.ready", key="s", value={"x": 1})
    assert delivered is False
    assert producer.dropped == 1

    await producer.emit("vision.ready", key="s", value={"y": 2})
    assert producer.dropped == 2

    await producer.stop()  # safe even though never started


@pytest.mark.asyncio
async def test_emit_with_unreachable_broker_fails_open():
    # enabled but no broker on this port -> ensure it drops, never raises.
    producer = SafeProducer("127.0.0.1:65535", enabled=True)
    delivered = await producer.emit("voice.ready", key="s", value={"x": 1})
    assert delivered is False
    assert producer.dropped == 1
    await producer.stop()
