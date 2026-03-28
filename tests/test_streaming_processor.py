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


def test_stream_event_has_unique_ids():
    e1 = StreamEvent.create("t", "a")
    e2 = StreamEvent.create("t", "b")
    assert e1.event_id != e2.event_id


def test_broker_multiple_topics_isolated():
    broker = InMemoryBroker()
    broker.publish(StreamEvent.create("topic-a", "msg-a"))
    broker.publish(StreamEvent.create("topic-b", "msg-b"))
    msgs_a = broker.consume("topic-a", "g1", 10)
    msgs_b = broker.consume("topic-b", "g1", 10)
    assert len(msgs_a) == 1
    assert len(msgs_b) == 1
    assert msgs_a[0].payload == "msg-a"
    assert msgs_b[0].payload == "msg-b"


def test_broker_empty_consume_returns_empty():
    broker = InMemoryBroker()
    msgs = broker.consume("nonexistent-topic", "g1", 10)
    assert msgs == []


def test_consumer_tracks_processed_count():
    broker = InMemoryBroker()
    for i in range(3):
        broker.publish(StreamEvent.create("t", i))
    consumer = StreamConsumer(broker, "t", "g")
    consumer.on_message(lambda e: None)
    consumer.poll()
    assert consumer.processed == 3


def test_stream_processor_second_window():
    proc = StreamProcessor(window_size=2)
    proc.ingest("a")
    w1 = proc.ingest("b")
    assert w1 == ["a", "b"]
    proc.ingest("c")
    w2 = proc.ingest("d")
    assert w2 == ["c", "d"]
    assert proc.windows_processed == 2


def test_dead_letter_queue_multiple_entries():
    dlq = DeadLetterQueue("dlq-multi")
    for i in range(5):
        dlq.put(StreamEvent.create("t", f"msg-{i}"), f"error-{i}")
    assert dlq.size == 5
    drained = dlq.drain()
    assert len(drained) == 5
