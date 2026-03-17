import pytest
from streaming_processor import (
    StreamEvent, InMemoryBroker, StreamConsumer,
    StreamProcessor, DeadLetterQueue
)


def test_stream_event_creation():
    evt = StreamEvent.create("content.published", {"id": 1})
    assert evt.topic == "content.published"
    assert evt.payload == {"id": 1}
    assert len(evt.event_id) > 0


def test_broker_publish_and_consume():
    broker = InMemoryBroker()
    broker.publish(StreamEvent.create("topic-a", "msg1"))
    broker.publish(StreamEvent.create("topic-a", "msg2"))
    messages = broker.consume("topic-a", "group-1", 10)
    assert len(messages) == 2
    assert messages[0].payload == "msg1"


def test_broker_consumer_offset_advances():
    broker = InMemoryBroker()
    for i in range(5):
        broker.publish(StreamEvent.create("t", i))
    broker.consume("t", "g1", 3)
    remaining = broker.consume("t", "g1", 10)
    assert len(remaining) == 2


def test_broker_consumer_lag():
    broker = InMemoryBroker()
    for i in range(10):
        broker.publish(StreamEvent.create("lag-topic", i))
    broker.consume("lag-topic", "g1", 4)
    assert broker.consumer_lag("lag-topic", "g1") == 6


def test_consumer_handler_called():
    broker = InMemoryBroker()
    broker.publish(StreamEvent.create("events", "hello"))
    received = []
    consumer = StreamConsumer(broker, "events", "grp")
    consumer.on_message(lambda e: received.append(e.payload))
    consumer.poll()
    assert received == ["hello"]


def test_consumer_error_tracking():
    broker = InMemoryBroker()
    broker.publish(StreamEvent.create("err-topic", "data"))

    def bad_handler(evt):
        raise RuntimeError("handler failed")

    consumer = StreamConsumer(broker, "err-topic", "grp")
    consumer.on_message(bad_handler)
    consumer.poll()
    assert consumer.errors == 1
    assert consumer.processed == 0


def test_stream_processor_windowing():
    proc = StreamProcessor(window_size=3)
    assert proc.ingest(1) is None
    assert proc.ingest(2) is None
    window = proc.ingest(3)
    assert window == [1, 2, 3]
    assert proc.windows_processed == 1


def test_stream_processor_flush():
    proc = StreamProcessor(window_size=10)
    proc.ingest(1)
    proc.ingest(2)
    remaining = proc.flush()
    assert remaining == [1, 2]
    assert proc.buffer_size == 0


def test_dead_letter_queue():
    dlq = DeadLetterQueue("dlq-1")
    evt = StreamEvent.create("topic", "bad-msg")
    dlq.put(evt, "parse error")
    assert dlq.size == 1
    drained = dlq.drain()
    assert len(drained) == 1
    assert drained[0]["reason"] == "parse error"
    assert dlq.size == 0
